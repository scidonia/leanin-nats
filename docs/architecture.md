# Architecture

## What this is for

Lean processes speaking NATS, in two shapes:

- **next to a broker** — a service in a cluster talks plaintext TCP to a NATS server on
  `127.0.0.1`, which is a leaf or cluster member and owns any encryption;
- **from a dev machine** — the LeanIn carrier in
  `packages/transport-leanin`, which supplies `nats://`, `tls://`, `ws://` and
  `wss://` over LeanIn's pinned TCP carrier, the package's own verified TLS
  stream, and sc-http-lean's `WebSocketLeanin` connection layer
  (`packages/websocket-leanin` over `packages/transport-leanin`) for the
  WebSocket dial, HTTP Upgrade, RFC 6455 frame/message pump and Socket-pattern
  view, because dev machines move and may be a different machine every day. The
  peer's certificate, host name and cipher belong to the carrier that
  established the verified TLS stream; the core speaks no TLS in any case.

The protocol is one thing. The way its bytes move is several. This document fixes the
boundary between them.

## Layers

```mermaid
graph TD
  wire["Nats.Wire · bytes ⇄ frames"] --> machine["Nats.Connection · protocol state machine"]
  info["Nats.Info · INFO options"] --> machine
  auth["Nats.Auth · creds → CONNECT fields"] --> machine
  headers["Nats.Headers · HMSG header block"] --> msg["Nats.Msg · parsed delivery"]
  session["Nats.Client · pure session"]
  subject["Nats.Subject · names and inboxes"] --> session
  queue["Nats.Subscription · bounded queue"] --> session
  request["Nats.Request · settlement"] --> session
  machine --> session
  msg --> session
  js["Nats.JetStream · pure values and models, Delivery and Submit, Get, the KV, object, administration and snapshot/restore clients, the transport-neutral Runtime Push/Flow/Pull loops, and the Service binding with its Policy, not on the session path"]
  js -.-> adapters["examples/jetstream-kv, -object, -admin, -service · LeanIn adapters for the clients and the runtime loops"]
  sys["Nats.Sys · typed server/account monitoring, control, claims and user info over a transport-neutral Host/Client"]
  sys -.-> sys_adapters["examples/sys-plane · LeanIn host for the system-account requests and bounded broadcast collection"]
  wire --> svc["Nats.Service · contract, IO handler answer, pure responder session"]
  svc --> runtime["Nats.Service.Runtime · admits under the model mutex, forks the handler, completes, publishes"]
  svc --> micro["Nats.Service.Micro · ADR-32 discovery and endpoint counters over the responder session"]
  session --> leanin["packages/transport-leanin · the transport boundary: WebSocketLeanin over LeanIn TCP and package TLS, all four carriers"]
  cluster["Nats.Cluster · server pool and selection"] -.-> leanin
  leanin_tls["package Tls.lean · directly required sc_tls v0.9.0, verified peer"] -.-> leanin
  signer["packages/auth-nkey · Ed25519 signer"] -.-> auth
```

`Nats.Wire`, `Nats.Info`, `Nats.Auth`, `Nats.Connection`, `Nats.Cluster`,
`Nats.Headers`, `Nats.Headers.Builder` (`Nats/Headers/Builder.lean`), `Nats.Msg`, `Nats.Subject`, `Nats.Subscription`,
`Nats.Request` and `Nats.Client`
are pure: values in, values and effects out. `Nats.Service`'s contract and
responder session are pure on the same terms; a handler's `respond` and
`respondWithPublish` fields are the model's `IO`, and each returns its answer
with the proof that it keeps the contract. `Nats.JetStream`'s base layer is pure
on the same terms: policy values (including `PriorityPolicy`), stream and
consumer configuration JSON (including stream `subject_transform` and source
`subject_transforms`, and consumer `pause_until` and priority-group members), the
checked API root `Nats.JetStream.ApiPrefix` (default `$JS.API`; a domain builds
`$JS.<domain>.API` and any dotted-token root addresses an imported or remapped
prefix), administration and direct-get JSON (including the stream-purge,
consumer-pause, message-delete and `$JS.API.INFO` account-info exchanges, all
derived from that root while payloads and data subjects stay unchanged, and
`ConsumerInfo`'s typed `priority_groups`), acknowledgement subjects and bodies,
the shared `Nats.JetStream.Ttl` encoder, the
consumer's acknowledgement bookkeeping, the delivery engine, the
publish-acknowledgement and submit model (including optional `Nats-TTL` publish
headers), a pull request with its typed
statuses, the receive machine that counts one batch, and the message-get,
key-value and object-store models are values and functions, with no transport;
the object store's streaming chunk framer, incremental
SHA-256 state and transfer rules are pure, while its `Source` and `Sink` are
caller-supplied `IO` callbacks.
The four transport-neutral clients — `Kv.Client` for TTL writes, enumeration,
key revisions, history, the bucket lifecycle and status, bucket purge, key
existence and key, pattern and bucket watches; `Object.Client` for whole-buffer
and streamed content, object info with chunk listing, resumable uploads, links,
sealing, bucket lifecycle and the metadata watch; `Admin.Client` for the
closed eighteen-operation administration set over the `Api.Stream`,
`Api.Consumer`, `Api.Msg` and `Api.Account` request shapes and the
`Nats.JetStream.Get` leaf; and `Snapshot.Client` for chunked stream snapshot and
restore over a `Host` of a bounded request/reply exchange, a publish and a
subscribe returning a `Subscription` with a bounded `nextWithin` and an
`unsubscribe` — sequence an operation into parameters and hand them
to
caller-supplied callbacks, so they hold no transport; their `IO` is the caller's
callbacks and, in the object client, the identifier it mints for one put. Each
carries `apiPrefix : ApiPrefix := .default` (the object client's `create` takes
that trailing parameter), so a configured domain or remapped prefix moves only
JetStream API request subjects while KV `$KV.<bucket>...` and object
`$O.<bucket>...` data subjects, payloads, headers and server-returned snapshot
acknowledgement and restore-deliver subjects stay unchanged. The KV
host is one request and one bounded pull, the object `Broker` seam is a request, a
publish, an acknowledged `publishAck` and a bounded `pullBatch`, the
administration `Host` is one bounded request/reply exchange, and the snapshot
`Host` adds a publish and a bounded-receive subscription; a snapshot delivery
subscription must hold at least `Snapshot.maxSubscriptionCapacity` (`32769`)
queued messages — on nats-server v2.15.3 the server clamps `chunk_size` to
1 KiB..1 MiB and `window_size` to 1 KiB..32 MiB, sets `wndSize` to
`max(window_size, chunk_size)` and `maxInflight = wndSize / chunk_size` (at
most `32 MiB / 1 KiB = 32768`), sends at most `maxInflight` data chunks before
acknowledgements including a reply-less trailing partial chunk on a slot, and
sends the empty terminal message without a slot, so `maxInflight + 1` messages
can be offered (scoped to v2.15.3's clamps) — and the example LeanIn host sizes
each snapshot subscription to it; a listing pages by the
server-reported `offset + limit`. The transport-neutral runtime loops
`Runtime/Push`, `Runtime/Flow` and `Runtime/Pull` are the group's `IO`: they drive
delivery, flow-control and fetch operations their caller supplies and name no
concrete transport. `Nats.lean:29-30` imports the two administration leaves,
`Nats.lean:31` imports the snapshot/restore client, and `Nats.lean:32-37` imports
the group's axiom gate and the five top-level `Delivery`, `Submit`, `Get`, `Kv`
and `Object` modules; the administration leaves and the snapshot client bring
their configuration records, JSON, the shared API error object and the stream
snapshot/restore wire shapes into the closure, while the runtime loops, the KV,
object and administration clients, the message-delete and account-info leaves,
the direct-get leaf, and `Object.Meta`, `Object.Chunk` and `Object.Transfer` stay
outside the root's own list, and the examples under `examples/` supply the clients'
adapters and the service example's runtime operations. `Nats.JetStream.Service`
composes Push and Pull into one consumer binding; `Nats.JetStream.Service.Policy`
adds dedupe, retry and dead letter over that binding, with a pure `Model` and an
`Invariants` module built by name outside the default build; and
`Nats.Service.Micro` supplies the ADR-32 discovery surface over the responder
session. None of the three is imported by `Nats.lean`.
The system-plane layer `Nats/Sys/` is a separate transport-neutral module
group: typed nats-server v2.15.3 request/response models and exact option
writers for server and account monitoring, server control, account claims and
user info, strict decoders, a declared `Context` guard and typed `Error`
values. Its `Host`/`Client` take caller-supplied `IO` callbacks, with one
`Exchange` per request and one bounded `CollectExchange` per broadcast
returning partial responders by responder id; no module imports a transport,
and `Nats.lean:38` imports the `Nats.Sys` umbrella. The LeanIn host is
`examples/sys-plane/SysPlaneSupport.lean`.
Everything above the carrier is identical whichever transport is
underneath; the one carrier fact the machine consults — whether verified TLS was
established — changes only whether a server's TLS demand is answerable and what
`CONNECT` declares. The transport boundary is `packages/transport-leanin`, over
sc-http-lean's `WebSocketLeanin` connection layer (`packages/websocket-leanin`
over `packages/transport-leanin`), LeanIn's pinned TCP carrier and the package's
verified TLS stream. The responder runtime `Nats.Service.Runtime`
(`Nats/Service/Runtime.lean:1-459`) is where that handler work and a
transport's `IO` meet; `Nats.lean` does not import it. The package carries all
four schemes; its own `Tls.lean` over the directly required `sc_tls` v0.9.0
session's OpenSSL bridge verifies its `tls://` peer, and `wss://` maps its
`caFile`, client certificate/key pair and `serverName` override
(`tlsServerName`) into `WebSocketLeanin`'s `TransportLeanin`, which drives that
same shared `sc_tls` v0.9.0 session before the Upgrade. The carrier reports its
verified-TLS fact to the core, which then knows whether a server's TLS demand
can be answered and what `CONNECT` must declare. No certificate, key or cipher
reaches the core. See `packages/transport-leanin/README.md` for the package's
own interfaces and evidence.

## Packages

One Lake package per dependency boundary. A package is not a layer for its own sake; it is
the unit that decides what a consumer pulls in.

| package | contents | dependencies | why it is separate |
| --- | --- | --- | --- |
| `leanin-nats` (root) | `Wire`, `Info`, `Auth` parsing and encoding, `Connection`, the pure client model — `Headers` and its `Headers.Builder` construction/merge module, `Msg`, `Subject`, `Subscription`, `Request`, `Client` — the responder side, `Service`, the transport-neutral responder runtime `Nats/Service/Runtime.lean`, the transport-neutral system-account layer `Nats/Sys/` (typed monitoring, control, claims and user-info requests and decoders over a caller-supplied host), and the JetStream layer `Nats/JetStream/` with its checked API root `ApiPrefix`, pure delivery and submit models, stream/consumer/message/account administration, message-get, direct-get, key-value and object-store models, stream snapshot/restore wire shapes and client, transport-neutral KV, object, administration and snapshot/restore clients, the transport-neutral `Runtime/Push`, `Runtime/Flow` and `Runtime/Pull` loops, the JetStream service binding `Service` and its delivery policy `Service.Policy`, and the micro discovery surface `Service.Micro` | none | the part every consumer wants, and it builds in a sandbox with nothing fetched |
| `leanin-nats-auth` | the user/password and token credentials; no crypto | the core | these styles need no cryptography, so they stay independent of the crypto package |
| `leanin-nats-auth-nkey` | seed-only NKey, seeded `.creds` JWT and bearer JWT; Ed25519 via OpenSSL | the core, OpenSSL | crypto is a native dependency the pure core must not carry |
| `leanin-nats-transport` | the transport boundary: the LeanIn-backed byte channel for `nats://`, `tls://`, `ws://` and `wss://`, the WebSocket connection layer from sc-http-lean's `WebSocketLeanin` (`packages/websocket-leanin` over `packages/transport-leanin`: dial, HTTP Upgrade, RFC 6455 frame/message pump, Socket-pattern view) with this package's thin adapter, this package's TLS adapter over directly required `sc_tls` (`Tls.startOn`/`Tls.readPrefaceOn` over any `LeanIn.Net.Transport` handle plus unchanged `PinnedClient` wrappers; sc_tls's client `Tls.Session`/`Tls.Config`/`Tls.Error` unchanged, `Tls.Handshake` and `Tls.Server` available and not adopted; the package's own `Tls.Config` adds the client certificate/key pair, `serverName`, refused `insecureSkipVerify := true`, and `Tls.Facts`), the public worker-bound `Connection` owner started per worker with `Connection.startOn`, short-lived `Client` and `Service` handles created by `Connection.client`/`Connection.service` with independent per-handle defaults, the shared typed `ConnectionError` and the program-owned registry (`Connection.closeAll`/`drainAll`), the worker connection engine (one connection per worker: `tcp`/`tls` over the compiled `PinnedConn`-carried `connectionBody`/`connectionReader` machines and `Runtime.connectPinned`, `ws`/`wss` over the compiled non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` machines spawned on the worker lane with `DispatchRoute` awaits and a pinned `WebSocketLeanin` dial, with typed `PinnedBodyExit` retries) serving client operations and durable service registrations, the retained bounded `Handoff` with the `Episode`/`PullSubscription` facade, and the five service routes registered on a `Service` handle's worker connection over all four carriers — `tcp`, `tls`, `ws` and `wss` — through the per-worker connection engine and its socket view, with the compiled-machine `Capability` environment (`Service.capability`, lane-bound true-during `Capability.publish`, awaited `Capability.request`, supplied-pool `Capability.httpSend` with typed failures, and the IO routes' deferred FIFO `respondWithPublish` kept as compatibility fallback) | the core, LeanIn v0.36.0 (`02b5feb520ee03e2a33eef7cb38591c84be6e70a`; inherited `leanin-core` path package at `.lake/packages/leanin/leanin-core`; single `libleanin_LeanIn.so` loader; `sc_tls` v0.9.0 required directly at `d6496a88f9a08288b9fb418a40144095175deb86`; libuv and OpenSSL at the native layer), `sc-http-lean` v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (`http`, `«transport-leanin»` and `«websocket-leanin»`) | LeanIn supplies TCP and runtime; this package owns the TLS adapter over directly required `sc_tls` and the NATS adapter over `WebSocketLeanin`; `sc-http-lean` owns the WebSocket dial, Upgrade and RFC 6455 pump and view. The package's worker connection engine, service registrations, dispatch facade and JetStream runtime remain outside the pure core. |

The carrier's TLS is in the tree, and it does not change the boundary. The
LeanIn direct-TLS route reads the server's plaintext `INFO` first, upgrades the
same socket through its `Tls.lean` over the directly required `sc_tls` v0.9.0
session, and then sends `CONNECT` with `tls_required:true`. `wss://` performs
its verified TLS through `WebSocketLeanin`'s `TransportLeanin` over the same
`sc_tls` v0.9.0 library before sending the WebSocket Upgrade, mapping the
endpoint's `caFile`, `clientCertFile`/`clientKeyFile` and `serverName` override
(`tlsServerName`) into `TransportLeanin.Config`. Both secure routes validate `Tls.Config` before
any connection or TLS byte (typed refusals for `insecureSkipVerify := true`, an
unpaired client certificate/key, and an invalid `serverName`), verify the
effective server name (`serverName` when set, otherwise the endpoint host),
present a configured client certificate/key pair for mTLS, and read the
certificate, key and CA files when a new session is created — a new connection
or reconnect observes rotated files, while an established session keeps its
loaded identity. Verification is mandatory: pinned `sc_tls` v0.9.0 is
fail-closed and exposes no verification-off hook (sc-tls-lean #26). For
`wss://`, `Tls.Config.serverName` maps to `TransportLeanin.Config.tlsServerName`
(sc-http-lean #248's adopted server-name override), so TLS SNI,
verification and `tlsFacts` use the effective name while the URL authority,
Upgrade `Host` authority and resolver input stay the endpoint host with no
resolver mapping. `Channel.tlsFacts?` and
`Connection.tlsFacts?` expose `Tls.Facts { serverName, verified := true }` for
an attached verified `tls://`/`wss://` carrier (`verified` is derived from
mandatory-verification handshake completion, not an independently observed
flag; sc-tls-lean #27) and `none` for `tcp://`/`ws://`, while no TLS carrier is
attached and after terminal end; a reconnect replaces the value. A plain
`tcp://` or `ws://` carrier whose greeting sets `tls_required` is refused as
`ConnectionError.handshake .tlsRequired` with no `CONNECT` written (pinned by
the `tls-required` selector, C23). A direct TLS listener announces `tls_required:true`
in its `INFO`, and the client
accepts that greeting because its carrier verified the peer. A TLS-terminating
ingress in front of a plaintext listener (`no_tls: true`) passes an `INFO` that
announces `false`, while the client's `CONNECT` still declares `tls_required:true`,
because the hop the client actually made is verified either way. In both cases the
core holds one Boolean about its carrier and no certificate, key or cipher. A
credential that must sign with no signer supplied still refuses to handshake rather
than send an unsigned one (`Nats.Connection.noSigner`).

Each package is a sibling directory with its own `lakefile`, `lake-manifest.json` and
`lean-toolchain`; consumers outside this repository reach one with a git requirement and
`subDir`. Reservoir indexes one package per repository, so only the root package can be
published under this repository's own name — the other packages are consumable by git
reference, not by registry name.

Phase 1 filled in the `leanin-nats` row's `Wire`, `Info`, `Auth` and `Connection`.
Phase 2a adds the pure client model: `Headers` (with `Nats.Headers.Builder`),
`Msg`, `Subject`,
`Subscription`, `Request` and `Client`, and the responder side, `Nats.Service`,
which is pure on the same terms — a contract, a handler that returns its answer
with the proof that it keeps that contract, and the pure session that emits the
publish effect for that answer. The transport boundary is `packages/transport-leanin`, whose worker
`Connection` owns the transport loop and carrier I/O; the shared `Nats.Client.Recovery` decisions —
the retry, the wait and the replay order — govern its retry of an established
loss and replay of retained state, while bounded offline-writer admission
belongs to the shared `Nats.Client.Session`. It carries `nats://`, `tls://`,
`ws://` and `wss://` with sc-http-lean's `WebSocketLeanin` connection layer
(`packages/websocket-leanin` over `packages/transport-leanin`) over LeanIn's
runtime and pinned socket and its own verified TLS stream. Phase 3's
`packages/auth` supplies token and user/password credentials, and
`packages/auth-nkey` implements the signer seam with the NKey, seeded-JWT and
bearer-JWT credentials. Each NATS-using worker owns one connection:
`Connection.startOn` starts it on that worker's executor (`tcp`/`tls` through
`Runtime.connectPinned`, `ws`/`wss` through the worker-lane non-`PinnedConn`
machines with a pinned `WebSocketLeanin` dial) and returns the public
`Connection` handle; worker selection uses the public machine-awaitable
`Task.Async.currentOwnerLane?`
accessor directly (no shim), and the worker connection engine in `Dispatch.lean`
serves that worker's operations and durable handler registrations from it.
`Connection.client` and `Connection.service` create short-lived worker-bound
`Client` and `Service` handles with independent immutable defaults: `Client`
merges default headers by exact byte key through `Nats.Headers.Builder`,
applies a default request timeout, default subscription options and an optional
subject prefix, and `Service` carries client defaults, route subscription
options and a queue-group default; closing a handle releases only its own
subscriptions, registrations and in-flight callers while `Connection.close`
ends that worker connection and its registrations and the program-owned
registry's `Connection.closeAll`/`Connection.drainAll` end every live worker
connection. `Client.request`, `Client.fetch` and `Client.collect` are the
bounded client operations; `Client.collect` publishes one subject with a
`COLLECT.<inboxId>.<counter>` reply inbox and collects replies until its
deadline or empty terminator through `Connection.Internal.collect`, withdrawing
the inbox on every path. `ConnectionError` is the shared typed failure, including
`.workerUnbound`, `.wrongWorker`, `.connectionExists` and `.handleClosed`. Each
`tcp`/`tls` connection episode runs its long-lived `Runtime.connectPinned` body
as the compiled `PinnedConn`-carried `async def` `connectionBody` machine with a
spawned compiled `connectionReader`; reads and writes await
`PinnedConn.recvAsync` and `PinnedConn.sendAsync` through the machine-awaitable
forms, with direct TLS read by `Tls.readPrefaceOn`/`Tls.startOn` over the
episode's bridge and run over `Tls.Stream.transport`. Each `ws`/`wss` episode
instead runs the compiled non-`PinnedConn` `wsConnectionBody` owner and
`wsConnectionReader` reader spawned on the worker lane through `Task.Async.spawn`
from `runEpisode` with `DispatchRoute` captures, dialing the pinned
`WebSocketLeanin` client through `setupWebSocketChannel` (no
`Runtime.connectPinned` body, no bridge/stream-transport injection and no second
connection); the reader stays parked in the view read while connected so a
server WebSocket ping is answered on an active receive. The ws/wss channel uses
the adapter view for reads and writes, while the public `Channel` reads stay
message-level and its writes use the view; mixing the adapter's two read
surfaces is unsupported because the view's retained suffix is not drained by
`recv`/`recv?`. The lane pairing is pinned at the
`Task.Async.spawn` form and `DispatchRoute.capture`, not LeanIn internals.
`setupEpisodeChannel` handles only `tcp`/`tls` and refuses a WebSocket endpoint.
The local-dispatch loops — handler dispatch and publications, fetch receive and
drain, pull drain and pump, the effect walk, establishment, replacement replay
and `finishOwner` — are compiled `async def` machines, and the outer retry loop
consumes each episode's typed `PinnedBodyExit` `.done`/`.lost` outcome and
re-dials per episode. There is no hand-built writer child or custom owner-route
awaitable. A program-owned table keyed by the calling step's worker lane selects
the worker's connection; an unbound context fails with
`ConnectionError.workerUnbound`, a handle used from another worker is refused
with `ConnectionError.wrongWorker`, and a second live start on one worker is
refused with `ConnectionError.connectionExists`. `Tls.startOn` upgrades any
`LeanIn.Net.Transport` handle to the verified TLS stream and `Tls.readPrefaceOn`
reads the direct-TLS plaintext preface over the same handle and transport, with
`Tls.start`, `Tls.readPreface` and `Tls.readPrefaceUntil` kept as unchanged
`PinnedClient` wrappers. There is no `Channel.connect` or
`PinnedClient.transport` fallback. Pinned v0.36.0 `WebSocketLeanin` supplies W1
write admission, close fencing and `Config.closeTimeout`, W2's canonical
`Http.WebSocket.Session` core, and W3's additive client surface; the adapter
adopts one send mailbox per connection (`openMailbox`, `SendMailbox.offer`,
`flushMailbox`/`writtenSeq`, so a NATS `FLUSH`/PING buffer written after prior
`PUB` buffers is ordered at mailbox sequence and the pinned write slot; view
`write` and `sendBinary` payloads split at the effective chunk bound
`min(Config.socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte
bound is positive, the adapter tracks unflushed message count and payload
octets and flushes before an offer would exceed `maxQueuedMessages` or
`maxQueuedBytes` so payloads beyond the queue byte bound complete as
consecutive complete binary messages instead of parking, and `sendBinary`
stays one message within the bound and splits larger payloads the same way),
the
mapped `Config` knobs (`writeQueue`,
`outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes`
defaulting to `writeFrameBytes` 1 MiB with `0` falling back, and `closeTimeout`
default `none` with caller-set bounded budgets proved by focused `ws24`) and the
`Http.WebSocket.RetainedBuffer`/`ByteView` retained-suffix read representation,
keeps one `writeLock` across each whole write/send/flush operation and
`closeLock` then `writeLock` for close/abort, orders close stop-read → await
settlement → close, and deliberately does not adopt `Socket.readView?`/
`readWithView?` delegation or `Client.startPump`. WS2's exact Upgrade wording
derives from the pinned
`wrongStatus` text, the view-level `StreamError` carries no cleanup-cause
constructor, close-after-local-close TLS truncation is treated as
peer-terminated release, and an observed peer Close or abrupt view end is
ordinary end of stream for NATS reconnect while malformed frames stay protocol
failures.
Its five service entry points — `start`, `startMachine`, `startWildcard`,
`startQueueGroup` and `startMachineQueueGroup` — take a `Service` handle created
by `Connection.service` and register their durable subscriptions on that
handle's worker connection over all four carriers — `tcp`, `tls`, `ws` and
`wss` — through the per-worker connection engine and its socket view. A
Service handle exposes an internal `Client` handle through `Service.client`
and `Responder.client`; its `subscriptionOptions` and `queueGroup` defaults
apply to route registration (an explicit route group wins), the internal
client's subject prefix prefixes route subjects (including wildcard patterns)
and admission matches the prefixed pattern against the prefixed delivered
subject, queued `respondWithPublish` publications merge the client defaults'
headers and apply the subject prefix, and `Service.drain`/`Service.close`
release only that service's registrations, in-flight work and route fault
queues (closing each fault queue after its fence) while the connection keeps
serving. An accepted entry's ordered publication batch is written only while
the entry stays live: a `Service.close` or connection end that retires it
suppresses its remaining queued side publications without a publication fault
and writes no answer. That ordered deferred FIFO `respondWithPublish` batch on
the IO `start` and `startQueueGroup` routes remains as the compatibility
fallback. A compiled machine handler receives an opaque `Service.Capability`
environment in its `Env`, built with effectful `Service.capability` on the
service handle's worker lane (which verifies the handle and captures that
calling lane). `Capability.publish` and `Capability.request` step through the
capability's captured worker-lane context on the handler's worker-bound
`Service.client` connection: an awaited publish is written true-during the
handler's execution before its answer, a local submit refusal returns a typed
`ConnectionError` the handler can condition its answer on, and an awaited
request returns the peer reply or a typed outcome while the connection keeps
serving. `Capability.httpSend` runs one HTTP exchange through the
application-supplied `HttpPool` on its own carrier, returning the response or a
typed `HttpExchangeError`; continuation resumes on the worker lane and the
answer is written on the NATS worker connection. The focused `handler-publish`,
`handler-await` and `handler-http` selectors observe these capabilities against
one loopback `nats-server` 2.15.3 and, for HTTP, a loopback HTTP/1.1 peer on its
own `Runtime.Listener` reached over a direct LeanIn TCP connection (`C14`–`C16`
in `packages/transport-leanin/tests/L4-machine-handler.contract.md`); they are
not a general server, proxy or non-loopback claim.
No route dials a connection, starts an executor or carrier loop, or creates a
handler pool; route state and admissions run on the connection's worker, and
handler bodies run as non-blocking task children there, one in-flight delivery
per subscription in subscription order. Per-worker topology is the caller's choice
of per-worker registrations: queue-group instances share one NATS queue group
and the server picks one worker per message, separate no-group or wildcard
registrations receive every message (fan-out), and an ordered or stateful
service stays on one worker's connection; a stopped worker closes its
connection while the remaining workers keep serving. `Dispatch.lean` retains
the bounded `Handoff` primitive and exposes `Episode` and `PullSubscription` as
a facade over the worker connection engine; `PullSubscription.take`/`ack` are
`Task.EAsync Error` operations bound to the worker lane, and
`Error.cleanupFailed` wraps the primary setup failure with the cleanup failures
collected after it. Queue-group distribution is pinned by the dispatch `hq`
selector, fault scoping by `hf`, end-to-end per-subscription ordering by `hd`,
one connection per worker by the service `wconn` selector, and the service
topology by `topology`; handler publishing on the IO `start` and
`startQueueGroup` routes is covered by
`packages/transport-leanin/tests/L4-service.contract.md`, and the compiled
machine's awaited publish, request and supplied-pool HTTP exchange by the
service driver's focused `handler-publish`, `handler-await` and `handler-http`
selectors. Its JetStream adapter
and runtime are in the tree.

## The invariant

**A transport package supplies IO and no protocol.** The client seam is
`Nats.Client.Session.feed` for the server's bytes plus the ordered effect list the
session returns; the responder seam is the explicit operations record
`Nats.Service.Runtime.Ops` (`Nats/Service/Runtime.lean:87-105`). No transport package
reimplements the protocol: the subscription table, flush correlation, the phases and
the payload limit stay in the core, and a package carries the effects and reads the
values the core exposes.

Sid table, queue groups, flush correlation, `PING`/`PONG`, `max_payload`, `CONNECT`, error
transitions and reconnect replay all live in the machine. Replay is a transition over the
state the machine already retains, never a protocol a transport could reimplement. A
transport that grows protocol knowledge is a defect, because the next transport then has to
reimplement it and the two drift.

## The machine

States: awaiting `INFO`, connected, draining, closed, failed with a cause. Effects:
`Send bytes`, `Deliver message`, `Flush acknowledged`, `Report message`, `Closed cause`.

Before the greeting nothing may be sent: `CONNECT` has to be the client's first
command, so a publish, a subscribe or a flush in that phase is refused rather than
queued. `CONNECT` is built from the greeting: no `+OK` is asked for, `tls_required`
is true exactly when the carrier established verified TLS, `echo:false` is asked for
only when the server speaks protocol 1 or later, and `headers:true` with
`no_responders:true` only when the server announced header support. A greeting that
requires TLS over a carrier that established no verified TLS, or that requires
authentication with no credential supplied, ends the connection instead of producing
a command that cannot work. One predicate decides both halves — the refusal and the
`CONNECT` flag read the carrier's fact (`Nats.Connection.tlsDemandUnmet`,
`Nats/Connection.lean:437`) — so a verified `wss://` or direct `tls://` carrier
answers a demand a plaintext one refuses.

The subscription table is keyed by sid, and both it and the outbound policy — the
payload limit, the protocol generation, the header and echo decisions — are plain
state. Reconnect is a state, not a loop: replay is a transition over that retained
data rather than a rebuild. Phase 1 does not implement that transition, and it does
not buffer across a drop.

A delivery reaches the subscription its sid names and nothing else; a sid that is not
live is a protocol violation, because the two ends then disagree about the connection.
A flush is numbered, so each `PONG` settles exactly the flush it answers, in issue
order, while a server `PING` is answered with `PONG` and settles nothing.
`max_payload` is enforced by byte count — the payload alone for `PUB`, the encoded
header block plus the payload for `HPUB` — before a publish becomes bytes, and a refusal
returns no effect at all. A server `-ERR` is classified by the protocol's table:
`Invalid Subject` and the permission violations arrive as a `Report` effect and the
connection continues, and every other text closes the connection with the server's own
wording. A malformed frame, or a malformed `INFO`, ends the connection with its cause,
and retrying it cannot help. A later `INFO` is applied — it carries the current payload
limit and, when present, replaces the advertised `connect_urls` list the machine
holds as data (a frame omitting it keeps the last list). The machine never dials or
follows an advertised address; the transport decides what the list means.

A close is a transition of the same kind: with no flush outstanding it closes at once,
and with flushes outstanding it enters `draining`, where the machine keeps answering the
server's `PING` and delivering to live sids, refuses new caller commands, and closes
when the last correlated `PONG` arrives. Nothing is sent either way, because the protocol
has no close command.

The machine is data, which is why:

- behaviour is identical across transports, and one transport's fix is every transport's;
- it is testable with scripted bytes — `INFO`, `MSG`, `PING`, `+OK`, `-ERR`, a dropped
  connection — with no socket, no broker and no TLS;
- a new transport supplies IO over that seam, not a protocol. LeanIn provides its
  own TCP and verified TLS carriers, sc-http-lean's `WebSocketLeanin` supplies
  the WebSocket connection layer, and `packages/transport-leanin`
  now carries `nats://`, `tls://`, `ws://` and `wss://` over them through one
  public channel value and one connection per NATS-using worker, owned by
  `Connection` from `Connection.startOn` and run as compiled pinned-body,
  non-`PinnedConn` ws/wss owner/reader, and local-dispatch `async def` machines;
  the worker's connection serves its `Connection.client`/`Connection.service`
  handles and durable service registrations, the five service entry points
  register on a `Service` handle's worker connection over all four carriers —
  `tcp`, `tls`, `ws` and `wss` — through the per-worker connection engine and
  its socket view and serve the core exact-key and wildcard session transitions
  there, `Handoff`
  remains as a reusable bounded primitive behind the `Episode`/`PullSubscription`
  facade, and its JetStream adapter and runtime are in the tree.

## The pure client session

`Nats.Client.Session` sits above the machine and holds what a client keeps
across exchanges: the connection state, one `Interest` per client subscription
— its bounded queue together with the `Options` that bound it — a request
tracker, a phase (`open`, `draining`, `closed cause`) and the counter that
allocates client sids `s<n>`.

An input is one of:

- a command — publish, subscribe, unsubscribe, request, drain or close —
  returning `Except CommandError Outcome`; a refusal carries no outcome, so it
  cannot emit an effect;
- server bytes, through `feed`, returning `Except ConnectError Outcome`; a
  handshake this client cannot complete is the typed error, and every other
  failure is a `closed` effect carrying its cause;
- the caller's dequeue input, which hands over a subscription's FIFO head while
  the session is open; or
- one of the caller's two deadlines — a request instance's timeout and the
  drain deadline.

A deadline is the caller's event, not a timer: the model reads no clock. The
inbox id is the caller's too, because the model has no random source.

An `Outcome` is a state and one ordered `Effect` list: bytes to send, messages
for the subscriber a sid names, events (`report`, `slowConsumer`, `suspended`),
request settlements, and at most one close. A connection flush acknowledgement
is internal: the session issues a flush only for its own drain, so the `PONG`
that settles it completes the drain rather than reaching the caller.

**Two delivery routes.** A delivery whose subject is the exact inbox of a
pending request settles that instance and never enters a subscription queue.
Every other delivery is received into the queue of the sid the frame names,
whose policy decides whether it is kept, whether an older message leaves, or
whether `block` holds it outside the queue. A sid that is neither a pending
inbox nor a live client subscription is discarded without an effect: a request
inbox can have an answer in flight after its `UNSUB`, and that answer must not
end the connection.

**What reaches the caller, and when.** While open, a caller `dequeue sid`
emits that subscription's queue head and lets one blocked message enter the
freed slot. Inbound bytes queue non-request deliveries and settle request
inboxes. A clean close — drain completion, the drain deadline or the caller's
`close` — emits the queued prefix in subscription and FIFO order, counts each
message delivered, discards at most one pending `block` message as dropped,
settles every pending request with `RequestError.closed none`, and ends with
exactly one `closed none`. A fatal
close delivers no queued message, drops every queued and blocked message,
settles requests with `closed (some cause)`, and ends with that one
`closed (some cause)`. No close reports `slowConsumer`; only a drop at the
bound does, once per full episode.

**What `deliver` means here.** A `deliver` effect is the model handing a
message to its caller's code; it is not a statement that a broker delivered
something. The model has no socket, so it makes no delivery guarantee.

## The service side

`Nats.Service` is the responder half of request/reply, and its contract and
session are pure in the same sense as the client model: values in, values and
effects out. Its handler and session modules import `Nats.Wire`,
`Nats.Subject`, `Nats.Headers` and each other alone, so the
model holds no connection, no client session and no transport; only its audit module
imports anything further, and only for the gate command. A handler's `respond`
and `respondWithPublish` fields are the model's `IO` hooks: the work is the
handler author's, and it is not part of the transition.

The IO side is a separate module beside them. `Nats.Service.Runtime` takes an
explicit operations record (`Ops`, `Nats/Service/Runtime.lean:87-105`) and serves
subscriptions through one client. Admission runs under the model mutex: the
message becomes a `Request`, and `Session.step` stores the pending entry
(`serveOne`, `:231-255`). The handler's `respond` then runs in a task of its own
with that mutex released (`answerOne`, `:168-213`); the pure completion is applied
when it finishes, under the mutex again, and the model's response effects are
published after the mutex is released. A slow handler therefore delays only its
own request, and completions may reach the wire in an order other than arrival.
The model does not import the runtime: it is how a transport carries the model's
effects, not a change to the responder session's semantics.

**A handler is a contract plus the proof it keeps it.** A `Contract` has two
parts: `accepts`, a `Bool`-valued decision on a request payload, and `relates`, a
proposition saying which response header block and payload bytes satisfy the
contract for a request payload. Keeping them apart is deliberate, because turning
a request away and answering it wrongly are different failures. A `Handler` owns
one exact subject key, its contract, and `respond`: concrete `IO` work that takes
the payload, the inbound request's optional header block and the proof the contract
accepts the payload, and returns an `Answer` — a `Response` (an optional header
block and the bytes) together with the proof that it stands in the contract's
relation to that payload. `respondWithPublish` is that same work with a publisher
beside it, and defaults to `respond`. The inbound block is metadata the handler
may read; it is not an operand of `accepts` or `relates`. The proof travels in
the returned value, so a handler cannot produce an answer without its obligation,
and the session can emit the publish effect for that response without running
handler work or trusting a value computed elsewhere.
`Handler.answer_satisfies_contract` surfaces that proof for one payload.
`Service.handlerFor` is exact-key lookup, and
`handlerFor_is_keyed` says the handler returned for a key carries that key, so
routing cannot answer a subject with a handler that names a different one, and the
runtime subscribes once per distinct key it is handed. Beside that route sits a
wildcard-routing model, `Nats.Service.Wildcard` (`Nats/Service/Handler.lean:311-719`,
`Nats/Service/Session.lean:1439-2619`): `Service.handlersFor` returns every listed
handler whose pattern matches an arriving subject, and a pending entry stores the
subject the request arrived on together with the proof that its handler's pattern
matches it. Its fifteen results are audited with the exact-key model's in the
service gate (`Nats/Service/Invariants.lean`:
`:21,24,27,30,48,73,82,109,124,141,157,173,189,205,220`).
Neither pure model carries a subscription: matching is the model's own. The core
runtime's setup subscribes only the exact keys it is handed; the LeanIn
transport adds a separate route that subscribes supplied patterns (below).

The core responder runtime, `Nats.Service.Runtime.Ops`, is exact-key: it
subscribes one exact key and publishes one response per completion, and no
package currently uses it. The LeanIn transport serves the exact-key model and
the wildcard model through `Nats.Transport.LeanIn.Service.startWildcard`
— a no-group route with one subscription per distinct supplied pattern (its
signature has no queue-group parameter), registering on the service handle's
worker connection like its exact-key `start`: every matching handler runs once
per request, with overlapping copies delivered to other matching subscriptions
dropped by the earliest registered matching pattern. The model and
the core route are unchanged. The cover results under `Nats/Subject/` are retained
theory, used by the subject model and its proofs, with no runtime or transport
route using them.

**The session holds accepted work as data.** `Session.State` is a phase, the
request ids already accepted, and the pending entries still waiting for
completion, together with its own invariant: pending ids are unique and every one
of them is already a seen id. A `Pending` entry binds the request id, the reply
subject, the payload, the inbound header block, the handler that accepted it and
the proof of that acceptance, so an entry cannot exist for a payload its handler
would have refused, and a completion needs no second lookup to find the handler,
the payload
or the destination: it supplies the answer the handler returned for them.
`Session.Input` is a request arriving, a completion naming one id and the typed
`Response` that answers it (`none` releases the entry with no answer), a drain or a
close; an `Outcome` is the next state, an ordered `Effect` list, the pending
entry that an acceptance scheduled, and an optional refusal. An `Effect` is one
publish to a stored reply subject, carrying the response's optional header block
and bytes, with the request id as local correlation metadata rather than as an
extra wire field, or the terminal `closed`.

**What the transition guarantees.** Thirteen results, gated like the rest
([proof map](../code_map/proofs.md#the-service-results)), state the responder
side's contract and lifecycle:

- accepting a request appends exactly one pending entry carrying the stored
  handler, reply subject, payload, inbound header block and acceptance proof,
  reports that exact entry as `Outcome.scheduled`, records the id so it cannot be
  accepted again, and emits nothing;
- a completion publishes exactly one response carrying the supplied answer bytes,
  to the reply subject stored with that id, and a repeated
  completion publishes none; a completion carrying `none` releases the entry and
  publishes nothing;
- completing a pending entry with the `Answer` its handler returned publishes that
  answer's own bytes, and those bytes stand in that entry's own contract relation
  to the payload it stores; an `Answer` returned for a payload carries that proof
  independently of any session transition (`Handler.answer_satisfies_contract`);
- a request that names no reply subject publishes nothing, so a responder cannot
  invent a destination;
- two distinct pending requests completed one after the other each publish their
  own stored reply subject and answer; the witness completes the two in the order
  opposite to their acceptance, so acceptance order does not decide which answer
  is emitted;
- a drain from `open` with work outstanding moves to `draining`, keeps the pending
  list and emits nothing; completing the last pending request while draining
  publishes that response and then closes; an explicit close with work
  outstanding is refused as `outstanding` and leaves the state untouched, one
  with nothing pending closes with exactly one `closed` effect, and a request on
  a session that is not `open` emits nothing and is refused as `phase`.

The acceptance conditions are checked in a fixed order — `phase`, `stale`,
`unknownSubject`, `noReply`, then `rejected` — so a request that fails several is
refused by the first one reached. A refusal is returned in the `Outcome` beside
an empty effect list, so an input that could not be carried out emits nothing.

**Where the boundary is.** These are effects a service asks for, not a wire: no
module here encodes a response, subscribes to a subject, sends anything or reads a
clock, and a `complete` is an input naming a request id and the answer bytes it
publishes — or `none` — rather than a timer or a
server delivery. A `publish` effect is the responder's request that one response
be carried to a reply subject; it is not a statement that a broker delivered a
request or accepted an answer. The forked handler work is outside the model: a
handler's `IO` is not modelled, and no result here relates it to a clock, a
socket, or another request's progress.

**The micro discovery surface.** `Nats.Service.Micro` answers the ADR-32
discovery subjects under its configured `discoveryPrefix` (default `$SRV`,
honored verbatim including case) — `<prefix>.PING`, `<prefix>.INFO` and
`<prefix>.STATS` — from a `Definition` of endpoints, using exact-key
subscriptions only and an injectable `Clock`. `Definition` configures
`discoveryPrefix : String := "$SRV"` and `queueGroup : Option String := none`.
`build` validates the service name (1–64 characters from `[A-Za-z0-9_-]`), the
SemVer 2.0 version, the discovery prefix (a publish subject), the configured
queue group (a single NATS token), and the reserved and duplicate endpoint
subjects — returning typed `BuildError` values and deriving discovery keys under
the configured prefix — and refuses before reading the start time or creating a
responder; the four configuration refusals return before the instance id is
generated from the monotonic clock and eight random bytes.
`INFO` and `STATS` report the configured group for every endpoint and `""` when
unset; the example serving layer joins the configured group on endpoint subjects
while discovery subscriptions stay plain. A raising endpoint handler answers with
the ADR-32 error response (`formatErrorHeaders`, code `500`, empty payload via
`serviceErrorResponse`) under the error-tolerant responder contract instead of
propagating, and `Nats.Service.parseServiceError` parses a header block into a
typed `ServiceError` or `ServiceErrorParseError`. The endpoint counters
are fed in the handler the responder calls, at handler-return timing, under each
endpoint's own lock: only `in_flight` rises while the handler runs, while
`num_requests` and `processing_time` update on return and `num_errors` and
`last_error` update on an error return. `STATS` places in-flight work in
`data.in_flight` because ADR-32 defines no standard member. The module is outside
`Nats.lean` and states no gated result. The four areas deferred to ADR-32 part B
(dynamic groups and endpoints, stats reset, custom stats API, broader mutable
lifecycle) and their rationale are recorded in `examples/service-micro/README.md`
under `## Deferred to ADR-32 part B (decision record)`.

## Message bytes and ownership

The receive path is view-based, which is what lets a delivered message keep its
bytes once the transport stops holding the read it arrived in.

- **The read is a window over one array.** `Nats.Wire.Buffer` holds a byte array
  and the live window in it. Appending a read pushes onto the array when the
  window already ends it, and otherwise carries only the live suffix forward,
  so an accumulating frame is not copied again per read. The decoder scans
  `Buffer.view` as a `ByteSlice`.
- **The decoder scans spans.** `Nats.Wire.decodeSlice` finds the header line,
  the suffix and the fields as ranges of that view. An incomplete or malformed
  frame copies nothing, and a control frame carries no message fields; only an
  `-ERR` or `INFO` line becomes text, because the model carries those as a
  `String`. `decodeSlice_refines_decode` states that the view decoder accepts the
  same frame shapes as the reference `Nats.Wire.decode` and leaves the same
  remaining bytes.
- **One copy per completed message.** After the declared body and its
  terminating `\r\n` are confirmed, a completed `MSG` or `HMSG` copies its whole
  frame once (`Nats.Wire.ownFrame`). Its subject, sid, optional reply, header
  and payload are rebased onto that copy (`Nats.Wire.rebase`), which changes
  only their backing array and offsets, so no field is copied. The undecoded
  remainder stays a view of the read.
- **The header block is a range too.** The header view handed to
  `Nats.Headers.parseHeaders` is a range of the message's own frame, and its
  status description, keys and values are ranges of that header view; a status
  whose description is absent uses the empty default. The parse allocates no
  field.
- **The hand-over keeps the message.** `Nats.Connection.Delivery` carries those
  views unchanged, and `Nats.Client.Session.deliverTo` builds the `Msg` from
  them without copying. A delivery the subscription queue accepts is retained as
  that exact `Msg`, in its queue or in its one `block` slot, and a successful
  request settlement carries the same `Msg` in its `Nats.Client.Request.Settlement`.

The consequence for a later transport is exact: a completed message no longer
refers to the read buffer, so the transport does not have to keep a read alive
for the messages already handed over. The remainder is not copied, so the bytes
behind an unfinished frame must stay alive until that frame completes.

`Msg`'s derived `BEq` is not part of that path. It compares views by copying
each one to a byte array (`Std.Data.ByteSlice`'s `beq` goes through
`toByteArray`), so it exists for the byte-level checks and the kernel-checked
witnesses; nothing on the receive, delivery, queue or settlement path compares
messages.

None of this says anything about a server. It is a statement about this client's
decoder and the model's hand-over.

## The dev-machine transport

The `wss://` carrier is in the tree in `packages/transport-leanin`, and this
section states what it satisfies and what it still owes. `wss` over a public
ingress is not a variation on a local socket; it changes the requirements.

- **Assume the connection drops.** A laptop sleeps, changes networks, or is closed. For
  this transport, reconnect with subscription replay is part of the first release, not a
  later nicety. The `wss://` client implements it under the shared recovery policy: an
  established drop is retried, the replacement replays the retained subscriptions and
  then the publications accepted while offline, and a retry-eligible initial failure is
  retried only when the caller enables `retryOnFailedConnect`. The retry budget and the
  offline byte threshold bound what survives a drop; a server the client cannot reach
  again still ends the client with `noServers`.
- **Two heartbeats, not one.** NATS's `PING`/`PONG` and the WebSocket layer's own ping
  (server default `2m`) are independent. The carrier answers the WS one: the
  Dispatch worker engine keeps a compiled reader parked in the view read while
  connected, while the caller-driven `Channel` (no background receive) answers a
  server ping when its next receive starts, under the pinned `WebSocketLeanin`
  v0.36.0 behavior. The machine answers a server `PING` and issues a `PING` only
  as a flush, so no periodic NATS heartbeat is generated.
- **`INFO.connect_urls` are the server's advertised addresses.** The core parses the
  top-level array into `Nats.Connection.State.connectUrls` as data and never dials or
  follows an address. The LeanIn transport maintains a server pool from the configured
  seeds (`Connection.Config.seeds`, with `endpoint` first) and the latest advertised list
  (`Connection.serverPool` exposes the known endpoints in selection order and
  `Connection.currentEndpoint?` the attached carrier), and on an established loss or a
  retry-eligible failed attempt selects the next known server under the unchanged
  `Nats.Client.Recovery` policy; a caller's `close`/`drain` stays terminal with no
  failover. A tunnelled client that must not follow advertised internal addresses
  should account for this: the pool can include them. Advertised `connect_urls` are
  client TCP listener addresses and `ws_connect_urls` is not parsed, so a `ws`/`wss`
  route that dials an advertised `host:port` with the advertising route's shape may
  fail behind a ws/wss-only ingress or a distinct WS port, and the reconnect policy then
  falls through the known pool and the configured seeds. Deployments that cannot reach
  advertised addresses rely on the pool's seeds as the fallback; the live cluster
  contracts run over plaintext `tcp`.
- **Publishing across a drop is a policy.** Either buffer up to a bound and replay, or fail
  those publishes loudly. Both are defensible; silently dropping is not. This client
  buffers up to `Connection.Config.reconnectBufferBytes` (8 MiB of serialized wire bytes by default)
  and refuses a command beyond it with `ConnectionError.reconnectBufferExceeded`, and a drain
  asked for while reconnecting ends the client rather than pretending the drain finished.
- **Certificates stop at the carrier.** Core never sees a certificate, a hostname, or a
  proxy; the carrier that speaks `wss` owns all of it, and it hands the core one Boolean
  saying the peer was verified.
- **The server on the far side is an ordinary server.** Whether it is a cluster member or a
  leaf node dialling a hub is the server's business: the protocol reference puts it plainly,
  a machine behind a leaf "needs no leaf-specific configuration". Leaf and route links are
  provisioned in `nats-server`'s config, never in this client.

## Non-goals for the first release

TLS in core — the core names no TLS type and holds no certificate, key or cipher; a
carrier's TLS is the package's, and Lean's standard library still has no TLS client
(`Std.Async.TCP.SSL` is an open PR, #14066). The completion-paced JetStream runtime is
in the tree as three transport-neutral IO loops, `Runtime/Push`, `Runtime/Flow` and
`Runtime/Pull`; they drive caller-supplied operations and name no concrete transport,
and their evidence is the scripted checks plus the examples' scenario observations for
the push window (live PW1 and fake-transport PW1-CAP), the grouped route (JQ1, for an
explicit-acknowledgement consumer on the direct `Push.run` route, JSB3's typed
refusals for grouped non-explicit policies, and JSB4–JSB6's ungrouped and
`.working` settlement evidence) and the binding (JS1–JS5 and JSB3–JSB6, with the
focused JSB1/JSB2). Flow's external control signal still has no broker contract;
it inherits Push's pre-subscription refusals and keeps its flow-control
reply-header limitation. Those observations are scoped to the local `nats-server`
build they print rather than a delivery guarantee. The pure base layer in
`Nats/JetStream/` carries the API-prefix value, the shared `Ttl` encoder, the
delivery and submit models and the direct-get exchange model, the LeanIn package
adds `Client.fetch`, `publishWithAck` (with an optional trailing TTL) and a
submit adapter that validates the submission's header block and compiles and
drives the scripted-checked submit model, and the
key-value, object-store and administration models have transport-neutral clients
whose exchanges a caller's host performs; the value and model modules themselves run
no exchange and observe no broker. The leafnode protocol, which is a server-to-server link (a leaf dials its hub on
the hub's leafnode port, `7422` by default) and so can never be a client transport.
TLS termination on the server side.

## Phases

Four capability phases, each closed by something executable. The second has a
pure-model part and a transport part, which close separately. The phases are a
capability order rather than a gate on what may be built: the tree already holds
part of phase 2b's and phase 4's transport work while some of phase 2b's closure
conditions are still unobserved, and each phase's closure paragraph states the
evidence it still owes.

### 1. The protocol, with no socket

`Nats.Wire`, `Nats.Info`, and the credential data — the creds file's JWT and user NKey
seed, seed decoding, and the JWT's subject — together with the `CONNECT` field bindings a
credential produces, where the signature over the greeting's nonce comes from an injected
signer seam. Then `Nats.Connection`: the state machine, including its error paths and its
tolerance of `INFO` frames that arrive after the handshake (the protocol allows them at any
time: they carry `connect_urls`, which the core parses and carries as data without
following it, and `ldm` and `ws_connect_urls`, which are not parsed).

**Closed when** every state transition and every rejection is exercised by scripted bytes,
no test in this phase opens a socket, and the invariant bundles' theorems are checked, each
with its complete axiom set audited against `{propext, Classical.choice, Quot.sound}`. What
those theorems establish is bounded: PUB/HPUB body accounting, the decoder's read and slice
bounds, and frame completeness for the covered shapes (C11–C14); and, at the transition
boundary, the payload-limit, no-`Send`-after-fatal-error, live-sid, flush-ordering and
phase-legality invariants (C15–C19). Two further results close the splitter's end of the
malformed-input path over arbitrary bytes: every successful decode strictly consumes bytes,
which makes the frame splitter total (C32–C33), and `feed` applies exactly the frames a
decoding trace takes, so a `decode` error reaches `feed`'s failure branch after the frames
before it and adds no `Send` (C34). The receive path itself runs the view decoder,
and `decodeSlice_refines_decode` states that it accepts the reference decoder's
frame shapes and leaves the same remaining bytes. `takeFrames` remains private,
which bounds what a statement can name but not what the proof establishes. None
of these theorems says anything about a server.

### 2a. The pure client model

`Nats.Client`: `Headers`, `Msg`, `Subject`, `Subscription`/`Options`, `Request`
and `Session` above `Nats.Connection`. The session takes caller commands,
server bytes and the caller's two deadlines, and returns ordered sends,
deliveries, events, request settlements and at most one close. It adds no
transport: a caller supplies the `INFO` it read, the bytes it read and the
deadlines it observed, and carries out the effects itself. The model's invariant
bundles live in `Nats/Client/Invariants/` and are audited by the same gate; `C37`
(the pure boundary) and `C67` (the public names) are behavioural or structural, not
theorems, and `C46`'s one-head `dropOldest` condition is
`receive_dropOldest_atomic`.

**Closed when** every model transition and rejection is exercised by scripted
bytes, no check in this phase opens a socket, and the model's invariant bundles
are proved with their complete axiom sets audited against `{propext,
Classical.choice, Quot.sound}`. C37 fixes the boundary: the core's import graph adds no
driver, and the pure model names no `IO`. The tree also holds the responder runtime
`Nats/Service/Runtime.lean` — where a handler's `IO` work runs, outside `Nats.lean`'s
imports — and the driver in the LeanIn transport package, which is outside the core
package. What the evidence establishes is bounded: the header block's parse bounds and status-503
predicate (C38–C39); the inbound payload limit (C40–C41); the subject grammar
and inbox injectivity (C42–C44); the queue's bounds, policies, accounting, FIFO
order, closed state and blocked-arrival drops (C45–C49); one settlement per
request and the exact close settlement (C50–C56); the session's
failure-channel exclusivity, complete terminal accounting, local request
failures, drain and close (C57–C66); the public name surface (C67); and the
open-phase dequeue with its accounting, inertness and FIFO composition
(C68–C72). The ownership results state the byte boundary of that hand-over: a
completed `MSG`/`HMSG` owns its frame, and its field and header ranges are views
of that frame; the connection delivery, the subscription queue and a request
settlement retain that same message. The responder side is proved to the same
standard: thirteen audited results fix the handler's answer proof, the session's
acceptance with its scheduled entry, completion with an optional answer,
exactly-once completion, the carried answer's contract, no reply,
interleaving, and the drain, close and non-open lifecycle. None of them says
anything about a server: a `deliver` effect is the model's hand-over to the
caller.

### 2b. The LeanIn driver and carrier

The transport boundary is `packages/transport-leanin`: each NATS-using worker
owns one connection started with `Connection.startOn` on that worker's executor
(`tcp`/`tls` through `Runtime.connectPinned`, `ws`/`wss` through the worker-lane
compiled owner/reader machines with a pinned `WebSocketLeanin` dial); the returned `Connection` owner, its short-lived `Connection.client`/`Connection.service`
handles and its program-owned registry serve that worker's client operations and
durable service registrations over the shared `Nats.Client.Recovery` reconnect
decisions and retained-state replay. `Client.collect` and
`Connection.Internal.collect` add one bounded broadcast collection: one publish
with a `COLLECT.<inboxId>.<counter>` reply inbox, every reply received until the
deadline (or until the first empty-payload terminator with `stopOnEmpty`) and
the inbox withdrawn on every path; the request and fetch paths are unchanged.
Each `tcp`/`tls` connection episode runs its long-lived `Runtime.connectPinned`
body as the
compiled `PinnedConn`-carried `async def` `connectionBody` machine with a
spawned compiled `connectionReader`, awaiting `PinnedConn.recvAsync` and
`PinnedConn.sendAsync` through the machine-awaitable forms; local dispatch runs
as compiled `async def` machines, the outer retry loop consumes the typed
`PinnedBodyExit` `.done`/`.lost` outcomes and re-dials per episode, TLS runs
over `Tls.Stream.transport`, and no hand-built writer child, custom
owner-route awaitable, `Channel.connect` or `PinnedClient.transport` fallback
remains. It carries `nats://`, `tls://`, `ws://` and `wss://` through one
`Channel` value
and the worker connection engine. Its own `README.md`, `tests/` contracts and
driver selectors state the interfaces, TLS verification, reconnect evidence and
live observations; the protocol model above the carrier is unchanged. The
phase's remaining open item is real-server closure beyond these loopback
contracts: no remote-cluster `wss` observation and no general server, proxy or
trust-store claim; client certificates (mTLS), the server-name override, the
refused insecure switch, negotiated facts and per-session reload are covered
only by loopback contracts against `nats-server` 2.15.3 and controlled peers.

The package also maintains the server pool: `Connection.Config.seeds` adds seed
routes after `endpoint`, `Connection.serverPool` reports the known endpoints
(latest advertised `INFO.connect_urls` first, configured seeds appended as
fallback, deduplicated by host:port) and `Connection.currentEndpoint?` reports
the attached carrier's endpoint. The greeting, every later/async `INFO` and a
replacement greeting update the pool before a flush waiter settles; an invalid
advertised entry is skipped and a replacement greeting without `connect_urls`
falls back to the seeds. Recovery selects the cyclic next known server, preferring
a different server when one exists; failed replacement attempts select the next
before their retry delay; a caller's `close`/`drain` stays terminal. `Nats.Cluster`
holds the pure address parsing, ordered `Pool` and selection rules. The live
cluster contracts `cluster` (CD1–CD5,
`packages/transport-leanin/tests/L8-client-cluster-failover.contract.md`) cover
a two-node `nats-server` 2.15.3 cluster and controlled loopback peers over
plaintext `tcp`; advertised addresses are client TCP listener addresses, so
`ws_connect_urls` is not parsed and `ws`/`wss` failover may fail behind a
ws/wss-only ingress or distinct WS port.

### 3. Authentication

Authentication happening: `NatsAuthNKey.signer` implements the core's signer seam with
Ed25519 over `INFO`'s nonce through OpenSSL. `packages/auth` supplies token and
user/password; `packages/auth-nkey` supplies seed-only NKey, seeded `.creds` JWT and
bearer JWT credentials. Each is the core's `Nats.Connection.Credential`, and `CONNECT`
carries exactly `nkey`+`sig`, `jwt`+`sig` with no `nkey`, or `jwt` alone. Reading the
credentials and binding their `CONNECT` fields was phase 1.

**Closed** by the client routes' scenarios — the three fake-peer scenarios in
`examples/auth-nkey` (3/3) and the core and package checks — and six live observations
against local `nats-server v2.15.3` brokers, with credentials generated per run by
`natscli 0.5.1` `nats auth` in an isolated temporary store: NKey positive and wrong-seed
negative; seeded JWT positive and different-seed negative; bearer JWT positive with the
signer never called, and invalid-issuer-signature negative. Each negative ends with the
broker's fatal `Authorization Violation` and no delivery. These are observations of that
server version and those configurations — not a general server-acceptance guarantee and
not a contract about server acceptance. No live-broker or generated private credential
fixture is checked in; the literal JWT test values (`NatsTest/Auth.lean:481-503`) and the
witness seed (`:176-180`) are public deterministic test values, as are the RFC 8032 seed,
public-key and signature vectors (`packages/auth-nkey/NatsAuthNKeyTest/Signer.lean:19-45`).
The run's trap removes the generated operator, account, system-account, user, creds and
configs.

TLS client certificates are authentication and need a carrier that presents a
certificate of its own; the LeanIn package's `Tls.Config` exposes
`clientCertFile`/`clientKeyFile`, and the loopback mTLS contracts against
`nats-server` 2.15.3 and controlled `sc_tls` `Tls.Server` peers belong to phase
4's transport boundary rather than the authentication packages.

### 4. Transports beyond plain TCP

The transport boundary is `packages/transport-leanin`, which carries `nats://`,
`tls://`, `ws://` and `wss://` over LeanIn's pinned TCP carrier and sc-http-lean's
`WebSocketLeanin` connection layer (`packages/websocket-leanin` over
`packages/transport-leanin`), with its own `Tls.lean` over the directly required
`sc_tls` v0.9.0 session verifying direct-TLS peers (`Tls.startOn` upgrades and
`Tls.readPrefaceOn` reads the plaintext preface over a generic
`LeanIn.Net.Transport` handle, with the `PinnedClient` wrappers kept), and
`wss://` verified inside `WebSocketLeanin`'s `TransportLeanin` over the same
`sc_tls` v0.9.0 session before its Upgrade. The package's `Tls.Config` carries
`caFile`, the mTLS pair `clientCertFile`/`clientKeyFile`, `serverName` and the
refused `insecureSkipVerify := true`; `Channel.tlsFacts?` and
`Connection.tlsFacts?` expose the negotiated `Tls.Facts`, and the
certificate/key/CA files are read per new session.
`Connection.startOn` starts each worker's connection: `tcp`/`tls` episodes run
through `Runtime.connectPinned` as the compiled `PinnedConn`-carried connection
loop — the `connectionBody` and spawned `connectionReader` `async def` machines
over `PinnedConn.recvAsync`/`sendAsync` and `Tls.Stream.transport` — and
`ws`/`wss` episodes run the compiled non-`PinnedConn` `wsConnectionBody`/
`wsConnectionReader` machines spawned on the worker lane with `DispatchRoute`
awaits and a pinned `WebSocketLeanin` dial (no `Runtime.connectPinned` body and
no second connection); the five service routes register on a `Service` handle's
worker connection over all four carriers (`tcp`, `tls`, `ws` and `wss`). Its `README.md` and
`tests/` contracts state the interface, TLS verification, reconnect policy and
observed evidence; the protocol model above the carrier is unchanged. The phase
stays open for the same reasons: the cluster contracts are plaintext `tcp` only,
no remote-cluster `wss` observation exists, mTLS
covered only by loopback contracts against `nats-server` 2.15.3 and controlled
peers, and no general server, proxy or trust-store claim.

### The JetStream base layer and runtime

`Nats/JetStream/` holds the JetStream layer, its clients and its runtime, not a
fifth capability phase: the base layer supplies the values an exchange is made of
and closes nothing. Its API root is `Nats.JetStream.ApiPrefix`: `default` is
`$JS.API`, `ofDomain?` builds `$JS.<domain>.API` for a single subject token
(refusing an empty, dotted, whitespace or wildcard domain and leaving reserved
server domain names to the server), and `ofPrefix?` accepts a dotted-token root
for an imported or remapped prefix while refusing empty or malformed tokens;
every leaf subject and request builder takes an optional trailing `ApiPrefix`
defaulting to `$JS.API`, so the subjects named below are the default routes, a
configured prefix replaces only that root, and the default keeps every API
subject, request body and data subject byte-identical. It holds the eight policy
value sets (`RetentionPolicy`,
`StoragePolicy`, `DiscardPolicy`, `CompressionPolicy`, `AckPolicy`,
`DeliverPolicy`, `ReplayPolicy` and `PriorityPolicy`), the stream and consumer
configuration records with their `Lean.Data.Json` decoding and encoding (the
stream's mirror and sources, republish, subject transforms `subject_transform`
and `subject_transforms`, direct-access flags, metadata, placement and
compression; the consumer's backoff schedule, filter subjects, pull batch bound,
flow-control flag, idle heartbeat, `pause_until`, priority groups, priority
policy and pinned-client timeout), the `$JS.API.STREAM` and
`$JS.API.CONSUMER` administration subjects with typed success or error
envelopes, including the stream-purge and consumer-pause exchanges and
`ConsumerInfo`'s optional `paused` and `pause_remaining` fields and typed
`priority_groups` (`PriorityGroupState`) entries, the stream snapshot and
restore exchanges (`StreamSubject.snapshot?`/`restore?`,
`SnapshotRequest`/`RestoreRequest`, `SnapshotResult`/`RestoreResult` and
`StreamState.empty`/`toJson`), the
message-delete leaf's `$JS.API.STREAM.MSG.DELETE.<stream>` subject, request and
response (`Api.Msg`), the account-info leaf's `$JS.API.INFO` subject, usage,
limits, API statistics and response (`Api.Account`), the direct-get leaf's
`$JS.API.DIRECT.GET.<stream>` subject,
selector/body and raw response message decoder (`Api.Direct`), the ADR-37 v1/v2
acknowledgement-subject parser and the acknowledgement bodies, the shared
`Nats.JetStream.Ttl` encoder for the `Nats-TTL` header, the publish
acknowledgement, the consumer's acknowledgement-pending and redelivery transition,
a pull consumer's request options with their JSON body and typed 404/408/409/100
outcomes, and the pure receive state machine that decides which received messages
a batch retains, which status ends it and what a transport hands back. Beside
those sit the pure delivery engine (`Delivery`) — one consumer's pending set with
explicit time inputs, a pending bound, a delivered frontier and a cumulative
acknowledgement floor; an acknowledgement, a term or max-deliver exhaustion can
advance the floor over an unblocked settled prefix, while a negative
acknowledgement, a working acknowledgement and an ordinary expiry retain the
pending record and model redelivery — and the pure submit model (`Submit`) —
publish-acknowledgement classification, correlation of the stream's publish
acknowledgement and the application result on separate reply inboxes, a retry
that keeps the message id, and an optional per-message `Nats-TTL` carried by a
submission and rendered into ordered publish headers by `publishHeaders?`
(`Nats-Msg-Id` first, then the encoded `Nats-TTL`, with sub-second values
refused before any publish). The consumer transition's four audited results state its
well-formedness invariant, its explicit and cumulative settlement rules, and the
redelivery refresh (the transition settles `flow_control` like `all`, pinned by
scripted checks); the
receive transition's one states that a step never retains more messages than the
request's own batch counts; and the delivery engine's one states that every step
preserves the pending-set invariant and that its exact settlements advance the
floor over the settled prefix, each with a concrete witness
([proof map](../code_map/proofs.md#the-jetstream-model-results)). `Submit` has no
audited theorem; its classification, correlation and retry identity are established
by scripted checks.

A delivered JetStream message's `reply` subject is its acknowledgement subject
(`$JS.ACK...`, the subject `AckAddress.parse` reads), not the reply subject of
the publish request that stored the message: the acknowledgement is
published on the delivery's own `reply` subject. The publish request's
reply inbox is not part of the delivery: it receives the publish
acknowledgement, not the stored message. A request/reply exchange through a
stream therefore cannot use ordinary NATS reply semantics, because the caller's
inbox is not carried to the worker serving the consumer. The correlation route
is application-level: the caller subscribes its own inbox and carries that
inbox inside the payload; the worker publishes its answer on that payload
inbox; the acknowledgement is published separately on the delivery's own
`reply` subject. The other option is a second stream carrying the results: the
worker publishes the results to it and the caller reads them through a
consumer, though no example in this tree uses it. The examples divide as
follows: `examples/jetstream-echo/` (pull), `examples/jetstream-service/` (push
and pull) and `examples/jetstream-dlq/` (push) carry the caller's inbox in the
payload and answer there; `examples/jetstream-queue/` and
`examples/jetstream-push-window/` use the delivered `reply` only as settlement
address; `examples/jetstream-kv/` reads the stream sequence from the `$JS.ACK`
reply subject a delivery carries for a watch entry, while its ephemeral watch
consumer configures `ack_policy := .none`, so the watch publishes no
acknowledgement. The KV, object, administration and snapshot/restore clients' API
requests (addressed under each client's `apiPrefix`, `$JS.API` by default) are
ordinary NATS request/reply on API subjects, while the snapshot client's ack
publishes use the server's reply subject and its restore chunks the
server-returned deliver subject, and the object metadata watch
classifies its entries from the
metadata document's `deleted` member and reads no acknowledgement subject.

`Nats.lean:29-30` imports the stream and consumer administration leaves,
`Nats.lean:31` imports the snapshot/restore client, and `Nats.lean:32-37`
imports the group's axiom gate and the five top-level
`Delivery`, `Submit`, `Get`, `Kv` and `Object` modules. `Get` is the
`STREAM.MSG.GET` exchange — its selector, request body and typed response.
`Api.Stream` and `Api.Consumer` are the administration exchanges: the stream
create/info/update/delete and purge subjects and the consumer
create/info/delete/pause subjects with their
request bodies and typed responses, plus the `STREAM.LIST`/`STREAM.NAMES` and
`CONSUMER.LIST`/`CONSUMER.NAMES` requests and page responses; `Api.Stream` also
carries the stream snapshot and restore subjects, request bodies, response
decoders and `StreamState` encoder, and their
configuration imports put the configuration records in the closure too.
`Api.Msg` is the `$JS.API.STREAM.MSG.DELETE.<stream>` exchange, and
`Api.Account` is the `$JS.API.INFO` account-info exchange — the server has no
`$JS.API.ACCOUNT.INFO` or `$JS.API.ACCOUNT.LIMITS` subject on 2.15.3.
`Api.Direct` is the direct-get exchange — the `$JS.API.DIRECT.GET.<stream>`
subject, selector combinations and body, and raw response message decode with
typed `.success`/`.noMessageFound`/`.badRequest`/`.endOfBatch`/`.status`
outcomes. Every leaf subject and request builder takes an optional trailing
`ApiPrefix` defaulting to `$JS.API`, while `AccountSubject.accountSubject`
remains the default `$JS.API.INFO` literal. The `Api` umbrella re-exports
`Api.Error`, `Api.Stream`, `Api.Consumer`, `Api.Msg`, `Api.Account` and
`Api.Direct`; `Api.Msg`, `Api.Account` and `Api.Direct` are outside the root's
own import list, while the checks' coverage module compiles the umbrella.
`Kv` is the key-value mapping: the key and wildcard-filter grammar in `Kv.Key`, the bucket's stream
settings and `BucketStatus` in `Kv.Bucket`, the bucket-purge
request/response model in `Kv.Purge`, and the header block each put, create,
update, delete or purge publishes, including an optional `Nats-TTL`. `Object` holds
an object's metadata record, the fixed 128 KiB chunk boundary and the digest
encoding, and it imports nothing. Outside the root import graph sit the object's
`Meta`, `Chunk` and `Transfer` leaves, the direct-get leaf, the three runtime
loops, and the KV, object and administration clients; `Snapshot.Client` is
imported by `Nats.lean` at `:31`:
`Kv.Client` sequences bucket create, info/status, update, purge and delete, the
mutations with their optional TTL, get and key existence, history, keys and key
revisions, and the key, pattern and bucket watches through a `Host` of bounded
request/reply exchanges and bounded pulls, and it drives `Kv.Watch`'s pure watch
and key-state model; `Object.Client` sequences bucket lifecycle, whole-buffer and
streamed content, object info with chunk listing, resumable uploads, links,
sealing, metadata update and the metadata watch through a `Broker` of a request,
a publish, an acknowledged `publishAck` and a bounded `pullBatch`, with its
streaming `Source`/`Sink` callbacks held beside it;
`Admin.Client` sequences the closed eighteen-operation administration set over
the `Api.Stream`, `Api.Consumer`, `Api.Msg` and `Api.Account` request shapes and
the `Nats.JetStream.Get` leaf through a `Host` of one bounded request/reply exchange per
request, passes the expanded stream and consumer configurations through create,
info and update, wraps the `Nats.JetStream.Get` leaf for message get, and
aggregates a listing's pages from the server-reported
`offset + limit`; it adds no direct-get operation; `Snapshot.Client` sequences
chunked stream snapshot and restore through a `Host` of a bounded request/reply
exchange, a publish and a subscribe returning a `Subscription` with a bounded
`nextWithin` and an `unsubscribe`, acknowledges each reply-bearing snapshot chunk
on the exact server reply subject (a reply-less trailing partial chunk is valid
and unacknowledged), treats absent or `204` terminal status as success and any
other status as a typed protocol status, and streams restore chunks and the empty
terminator to the server-returned deliver subject. Its
`maxSubscriptionCapacity` (`32769`) is the server's worst-case offered burst
`maxInflight + 1` over nats-server v2.15.3's clamps (`32 MiB / 1 KiB + 1`), and
a host's delivery subscription must hold at least that many messages (or
otherwise guarantee no drop); the example LeanIn host sizes each snapshot
delivery subscription to it. Each client carries
`apiPrefix : ApiPrefix := .default` and passes it to every request builder, so
its API routes move together under a configured domain or custom prefix while
payloads, response decoding, the KV/object data subjects and server-returned
snapshot ack and restore-deliver subjects stay unchanged.
Each client is
transport-neutral and reports its own typed errors, and each example's LeanIn
bridge supplies the callbacks. The config umbrella re-exports the configuration
records and `ApiPrefix`; both umbrellas (`Nats/JetStream/Config.lean` and
`Nats/JetStream/Api.lean`) are compiled through the checks' coverage module
(`NatsTest/JetStream/Umbrellas.lean:11-20`), which adds no check.

The runtime loops are `Nats/JetStream/Runtime/Push.lean`, `Flow.lean` and
`Pull.lean`. Each is `IO` parameterized by an `Ops` record a caller supplies, so
it names no concrete transport. Push subscribes to a delivery subject, dispatches
each accepted delivery to a handler task, and makes every delivery-engine decision
and settlement under one coordinator mutex; a finite window publishes every
settlement — explicit acknowledgement, failure negative acknowledgement, `.term`,
`working`, cumulative `.all` acknowledgements once the completion frontier allows
them, and deferred retries — in consumer-delivery order, while an unbounded run
publishes in handler-completion order. Ungrouped push `.all` with
`maxAckPending := none` settles cumulatively through the local completion frontier,
`.none` is dispatch-only, and grouped non-explicit or finite-bound `.none` and
cumulative configurations are refused before subscribing as `.handler` failures
beginning `invalid Push config:`. Flow keeps Push's loop and adds flow-control
and idle-heartbeat replies, drain, a liveness bound and an ordered mode; it
inherits Push's refusals and keeps the flow-control reply-header limitation
below. Pull keeps one fetch in flight for a bounded completion-paced window,
fetches only free capacity, holds a window slot until its handler and settlement
have completed, and drains accepted work at its deadline or the transport's end;
the Service binding refuses a non-explicit pull policy before any fetch.
`Runtime/Flow` depends on `Runtime/Push`, and all three import the delivery
engine; `Nats.lean` imports none of the three. Push and Flow treat
`AckPolicy.flowControl` like `all` for settlement and admission; Flow's
`Ops.reply` publishes an empty body, so the server's `Nats-Last-Consumer` and
`Nats-Last-Stream` flow-control response headers are not expressed by that
surface, a documented runtime limitation. The service example under
`examples/jetstream-service/` supplies the LeanIn operations for the push and
pull service loops.

`Nats.JetStream.Service` binds one handler to one consumer: a `Spec` and a
`Mode` select push or pull, and `Binding.run` maps each handler `Outcome` to
that delivery's settlement and publishes an optional result on a caller inbox
before the settlement. The promise covers explicit acknowledgement and, for an
ungrouped push binding with `maxAckPending := none`, cumulative `.all`: `.ack` is
`+ACK`, a raised handler and a refused result publication are `-NAK`, `.working`
publishes `+WPI` on the delivery's exact raw reply after the handler and after
any answered result publication as a nonterminal settlement whose redelivery
reaches the handler again, and `.term` is `+TERM`. Under push `.all`, `.working`
and `.nak` leave a sequence nonterminal in the completion frontier and withhold
later cumulative acknowledgements until a redelivery decides terminally; `.term`
drains them. An ungrouped push `.none` binding with `maxAckPending := none` is
dispatch-only; a handler asking for `.working` under push `.none` is refused
before any result or settlement as `.unsupportedOutcome .working`. The binding
refuses grouped non-explicit policies, `.flowControl` push, a `.none` or `.all`
push binding with a finite `maxAckPending`, and a pull binding whose policy is not
`.explicit` as `invalidConfiguration` failures before any transport call; a
grouped explicit binding is supported. A raw `Msg.reply` publication or
`AckKind.inProgress` remains the escape hatch where the binding refuses and is
not library-managed there. The push mode requires a deliver subject, joins the
consumer's queue group only under explicit acknowledgement, and holds
`maxInFlight` — `none` unbounded, `some n` a slot before dispatch with every
settlement published in consumer-delivery order, and `some 0` refused before
subscribing. The pull mode drives its window and absolute deadline, and the
result-before-settlement order is per delivery.

`Nats.JetStream.Service.Policy` adds three decisions over one binding and
requires an explicit-acknowledgement binding, refusing any other policy before
any transport call as `.invalidConfiguration "the delivery policy requires
explicit acknowledgement"`: a recorded dedupe key settles without a second
handler invocation; a raised handler is `-NAK`ed after `delayMs` while the
attempt count is below `maxAttempts`; and at the bound the policy publishes a
`DeadLetter` on the dead-letter subject and then settles `+TERM`. A handler's
`.working` outcome passes through as a nonterminal `+WPI` and is not recorded,
so a redelivery with the same key reaches the handler again while a later
terminal `.ack` or `.term` records the decision; retry and dead-letter
accounting remains the acknowledgement address's delivery count, with the dead
letter published before `+TERM`. Eviction forgets the oldest decision without
rewriting a surviving one. The three log results are registered in
`Nats/JetStream/Service/Policy/Invariants.lean:165-168`, which the default build
does not import and which is built by name.

What it does not do: the runtime's checks observe no broker — `nats-test` drives
them through scripted operations and fakes, and no theorem establishes IO completion
or settlement. A client's `IO` is the caller's callbacks and, in the object client,
its per-put identifier. No check in the JetStream group contacts a broker:
`nats-test` drives the models and runtime loops with literal JSON, header blocks,
scripted states, operations and fakes.
The LeanIn package carries `Client.fetch`, `publishWithAck` and a submit adapter
(`NatsTransport/LeanIn/JetStream.lean`) that compiles and drives the
scripted-checked `Submit` model, with an optional per-message `Nats-TTL` on
`publishWithAck` and pre-exchange header validation in `submit`; `Client.fetch`
derives its
`CONSUMER.MSG.NEXT.<stream>.<consumer>` request subject from the handle's
`Client.Config.apiPrefix` (`$JS.API` by default, or a configured domain or
custom prefix); `Runtime.Pull` and the service binding's pull mode call
`Client.fetch` and inherit that handle prefix, while push delivery subjects and
raw acknowledgement reply subjects are unchanged. The application `subjectPrefix`
remains application-only
and never applies to JetStream protocol subjects; the adapter is unadvertised, and its `submit`
path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the service's
local `nats-server` v2.15.3 scenarios — service-composition coverage, not a
dedicated adapter-package broker contract. Flow has no broker contract for its
external control signal. The exchanges
observed in the tree are the examples' contract runs:
`examples/jetstream-echo/`'s three real-broker scenarios, the JetStream KV
example's fourteen bucket contracts (KV1–KV14; KV14 with a domain-configured
broker), the object example's fourteen contracts (JO1, JO3–JO11, JO13 and JO14
against a broker, with JO14 domain-configured; JO2 over a caller-supplied fake;
JO12's three broker cases — missing-prefix refusal, stored-prefix-at-index-0
refusal with its index-1 control, and the untouched-prefix control — and its
two fake-`Broker` cases — unsupported-response refusal and listed-prefix
control), the
administration example's twenty-two stream, consumer, message, account and
snapshot/restore contracts (AD1–AD22, including the domain-configured AD13, the
static explicit-accounts mapped/imported prefix AD14, the priority/pause
configuration, priority-group info, general publish `Nats-TTL` and stream
subject-transform scenarios AD15–AD18, the snapshot/restore round-trip,
typed-error and domain-prefix scenarios AD19–AD21, and the default-window
snapshot in-flight delivery and bounded-read scenario AD22), the
service example's five command-line real-broker scenarios (JS1 push completion
and acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4
pull failure exit, JS5 domain-configured service setup and push/pull fetch route)
and four binding scenarios (JSB3 grouped non-explicit refusals, JSB4 ungrouped
push `.none` dispatch and pull `.none` refusal, JSB5 ungrouped push `.all`
cumulative order and refusals, JSB6 `.working` exposure and refusal), the queue
example's grouped explicit-acknowledgement JQ1 (grouped non-explicit policies are
refused typed before transport by the binding and `Push.run`), the push-window
example's live PW1 and fake-transport PW1-CAP, the service-micro example's
SM1–SM17 (SM1–SM4, SM7 and SM10–SM16 against a broker; SM5, SM6, SM8, SM9 and
SM17 configuration-only), and
the dead-letter example's JDP1–JDP4 (selectors `duplicate`, `dead-letter`,
`eviction` and `policy-boundary`; JDP1 is sequential dedupe), the broker-backed
runs each against an isolated `nats-server` v2.15.3 with JetStream enabled —
observations of that build, not delivery guarantees. The domain-configured
server also accepts `$JS.API` on its default account, so the domain contracts
bind the configured connection's traced wire subjects and pair them with
same-run default-prefix controls; the explicit-accounts prefix case is static
configuration only (no operator-plane/JWT/resolver management), and the observed
domain pull/push acknowledgement replies parsed as the 9-token v1 `$JS.ACK...`
form, so no domain-token acknowledgement shape is claimed. JSB1 and JSB2 are
focused library-caller scenarios, not gate steps, while JSB3–JSB6 and JDP4 are
gate steps. Nothing here
measures an event rate. Consumer pause is modelled through the
`$JS.API.CONSUMER.PAUSE` exchange, the `paused`/`pause_remaining` fields on
`ConsumerInfo`, and the consumer configuration's own `pause_until` member.
Consumer priority groups are modeled by the configuration's `priority_groups`,
`priority_policy` (`none`, `overflow`, `pinned_client`, `prioritized`) and
`priority_timeout` members and by typed `priority_groups` (`PriorityGroupState`)
entries on `ConsumerInfo`; stream subject transforms are modeled by
`StreamConfig.subject_transform` and `StreamSource.subject_transforms`; both
pass through the existing create/info/update exchanges, and no separate
consumer-update operation is added. Per-message TTL uses the shared
`Nats.JetStream.Ttl` encoder (a one-second minimum): the KV bucket's
`allowMsgTtl` create flag maps to the shared stream `allow_msg_ttl` member and
KV writes carry the optional `Nats-TTL` header; the general publish path carries
a typed optional TTL through `Submit.publishHeaders?`, `Submission.ttlNs` and
the LeanIn `publishWithAck`/`submit` adapter, with sub-second values refused
before publishing and the server applying `allow_msg_ttl` and `max_age`. The
typed option carries a positive duration of at least one second; the server's
raw-header `never` sentinel stays a wire fact, not a modeled option. The
completion phase leaves **wss/TLS** to its own work.
Direct get (`$JS.API.DIRECT.GET.<stream>`) is modeled
by `Nats.JetStream.Api.Direct` for its request subject, selector/body and raw
response decode; the server's alternate subject-suffix form and its `max_bytes`,
`start_time`, `multi_last`, `up_to_seq`, `up_to_time` and `no_hdr` request
members stay unmodeled, and 2.15.3 has no `no_wait` member on direct get.
`STREAM.MSG.GET` remains the request/reply exchange `Object.Client` uses for
metadata and chunks (in `get`, `getToSink`, `info` and `resumeUpload`), and
`Admin.Client.getMessage` wraps the same leaf for a generic caller.
Reasoning about JetStream delivery therefore remains conditional:
a claim about messages is made under hypotheses named at the use
site, never assumed as an axiom. The base layer supplies values, models and pure
transitions, not a delivery claim.

## What a proof here can be about

Three kinds of claim are kept apart, because confusing them is how a client comes to
promise something no server agreed to.

- **A proof** is about this repository's own code: `Nats.Wire`'s encodings, the decoder's
  bounds, the machine's invariants, the client model's transitions. Such a theorem holds
  for every input, and the axioms of each one are audited. The bundles in
  `Nats/Connection/Invariants/` establish the wire's byte accounting, the decoder's read
  and slice bounds, frame completeness for the covered shapes, and the machine's C15–C19 at
  the transition boundary; those bundles do not themselves contain the splitter's
  `decode`-error link into `feed`. Separately,
  `Nats.Connection.feed_refines_decoded_frames` establishes that link at the code level
  (C34), over the total splitter of C32–C33 — a statement about this client's own decoder
  and splitter. The bundles in `Nats/Client/Invariants/` establish the client model's
  gated results — headers and payload limit, subjects, queues, requests, the session and
  dequeue (C38–C45, C47–C49, C51–C66, C68–C72): they quantify over this model's
  messages, queues, request instances and session states. The service results in
  `Nats/Service/Handler.lean` and `Nats/Service/Session.lean` add the responder
  side's contract and lifecycle: an accepted request is one pending entry carrying
  its handler, its inbound header block and acceptance proof, its completion emits
  exactly one stored response — its header block and bytes — to its own reply
  subject and a repeat emits none, a reply-less request emits nothing, distinct
  requests keep their own replies across completion order, and the drain, close
  and non-open cases hold over this session's states and effects.
  The JetStream gate's six results in `Nats/JetStream/Invariants/` add the pure
  acknowledgement-pending model's well-formedness invariant and its explicit,
  cumulative and redelivery rules — quantifying over that model's pending list,
  policy and input — the receive transition's batch bound, which quantifies over
  one fetch's state and event, and the delivery engine's pending-set invariant and
  settled-prefix floor advance — quantifying over that engine's pending list,
  delivered frontier, floor and event. `Submit` is model-only: it has no audited
  theorem.
  The message-ownership
  results in `Nats/Connection/Invariants/` and `Nats/Client/Invariants/` add the byte
  boundary of the hand-over: the frame copy, the field and header ranges, and their
  preservation through delivery, the subscription queue and request settlement. None
  of them says anything about a server.
- **An observation** is what a scenario saw a real `nats-server` do. Phase 2b and phase 3
  are made of these. They are evidence about that server build and that configuration,
  and they are not a delivery guarantee.
- **A hypothesis** is how a later phase will reason about something it cannot prove — a
  claim about JetStream delivery is made under hypotheses named at the use site, either a
  `Structure` of facts or `Prop` hypotheses, and every use site shows its assumptions. No
  hypothesis is introduced as an axiom about NATS. The register of falsifiable assumptions
  belongs to the JetStream phase, together with a protocol citation and an executable
  control for each entry.

### The LeanIn dependency and its audited model

The transport package builds on LeanIn pinned at `v0.36.0`
(`02b5feb520ee03e2a33eef7cb38591c84be6e70a`;
`packages/transport-leanin/lakefile.lean:67`, its `lake-manifest.json` and
`flake.lock`'s `leanin` node, read-back `narHash`
`sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=` and `lastModified`
`1798479674`; additive public API with no public API change to existing
run/spawn/spawnAwait signatures and no new classifier, effect-verb or
awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in `Pinned` computations with lexical restore, entry seeding from
firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts,
compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and
per-request keep-alive installation via `withLocal`; existing `Pinned`
signatures/awaitability unchanged; only non-test/non-doc source change
`LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/
`withLocal` and needs no source adaptation; compile-cone source-compatible).
LeanIn carries its own compile-failing axiom
audit, separate from this repository's gate: it checks 128 source theorems in
`LeanIn/Model/Cancel.lean` (62), `Cell.lean` (19), `OwnerLifetime.lean` (31) and
`Ordering.lean` (16) against `{propext, Classical.choice, Quot.sound}`
(`LeanIn/Test/AxiomAudit.lean:39-40,81-211`). Each manifest name must resolve to
a theorem, with unknown, non-theorem and duplicate names rejected, and any other
axiom fails elaboration (`:45-79`); the wrapper `LeanIn/Test/axiom-audit.sh`
compares the manifest with the four source inventories including
`protected`/`public` forms, seeds `axiom seeded_bad_axiom : False` with a
dependent theorem to confirm a failure naming the theorem and the offending
axiom, and runs inventory controls (`:10-19,86-239,244-468`). The audit is
explicit and not part of LeanIn's default `lake build`
(`LeanIn/Test/AxiomAudit.lean:25-28`), and landed in LeanIn v0.11.0 (LeanIn's
`docs/releases/0.11.0.md:32`). The 128-name manifest covers only `Cancel`,
`Cell`, `OwnerLifetime` and `Ordering`: the pool's laws (`Pool.Consistent` and
its step laws) and the `Multi` obligations are outside that compile-failing
audit. The `#print axioms` lines in the pool and `Multi` model files are
LeanIn's own printed reports, not the kernel-record `Lean.collectAxioms` check
this repository's core gate uses (`Nats/Connection/Invariants.lean:65`); the
pool block (`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves`, so this
page claims no axiom reading for that law, and the `Multi` obligations' lines
are `LeanIn/Model/Multi.lean:1834-1836`. This repository does not import the
audit module, run its wrapper, or re-check those `#print axioms` lines in its
gate; it records the pinned upstream audit and its manifest.

Those audited results are LeanIn's model evidence, not proofs of this package's
runtime. The audited families whose model results the transport's runtime
support draws on are cancellation/lifecycle, cell publication and reader
lifetime, owner-lifetime seal/drain/removal, and wake/pinned ordering; audited
results in those families include `pending_conservation`
(`LeanIn/Model/Cancel.lean:611`), `cancelled_settlement_waits` (:2321),
`close_registration_no_gap` (:1057), `publication_has_one_owner` (:3071),
`publication_permanent` (`LeanIn/Model/Cell.lean:309`),
`live_borrow_blocks_finalization` (:346),
`reader_outlives_socket_close_and_finalization` (:372),
`admitted_use_blocks_drain` (`LeanIn/Model/OwnerLifetime.lean:379`),
`drain_excludes_exact_record_credit` (:391),
`removal_requires_loop_retirement_and_quiescence` (:436),
`live_callback_blocks_removal` (:442), `owner_push_does_not_foreign_wake`
(`LeanIn/Model/Ordering.lean:317`), `both_enqueue_park_orders` (:344),
`owner_push_take_fifo_step` (:535) and `Pinned.foreign_push_take_fifo_step`
(:563). Each is a statement over LeanIn's model, audited in LeanIn, not a proof
about this runtime. Apart from cancellation's runtime correspondence, LeanIn's
D29 argued link (LeanIn's `docs/decisions.md:508-516,532`), this page states no
separate runtime correspondence for the other three families; D30's composition
below is a separate runtime-side assumption.

The LeanIn executor and worker lanes this package runs on rest on a pool→executor
composition recorded as a named assumption in LeanIn, D30: `Impl.op ⊑ Model.op`
is the refinement relation, each implementation operation related to its
pure-model counterpart, over the P-carrier executor composition — P LeanIn
worker carriers (not the four transport carriers `tcp`, `tls`, `ws` and `wss`
this package names), one `Model.Pool` per carrier, the shared `Model.Inject`
work list, and the parked-worker flags that `Model.Multi` describes — covering
`pushLocal`, `pushShared`, `flushLocal`, `stealInto`, `takeLocal`/`tick`, and
the places where LeanIn's executor `spawn` and `submit` place work (LeanIn's
executor operations, not this repository's JetStream `Submit` model; LeanIn's
`docs/decisions.md:520-522`; the notation is scoped to the projection
`Pool.toModel`). The model's own `Pool.Consistent`
(`p.inFlight + inj.length + p.taken = p.pushed`, defined at
`LeanIn/Model/Pool.lean:87`) and its step laws `take_conserves`,
`steal_conserves`, `submit_conserves` and `spawn_conserves`
(:274,297,331,463), together with the multi-carrier obligations
`Multi.reachable_live`, `reachable_consistent` and `reachable_bound`
(`LeanIn/Model/Multi.lean:1418,1436,1441`), are statements over the model, not
a refinement of the implementation. `Pool.Consistent` with its step laws, along
with the `Multi` obligations, are outside the four-module audit manifest; the
pool block (`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves` (this page
claims no axiom reading for that law), and D30 records the three obligations'
printed `#print axioms` lines as exactly `[propext, Quot.sound]`
(`LeanIn/Model/Multi.lean:1834-1836`; LeanIn's `docs/decisions.md:524`). The
composition also needs the serializability lemma of LeanIn's
`docs/primitive-theory.md` §4 — each critical section read as a transaction on
the model state — which is stated and not proved (`:84-90`); without it the
executor's critical sections cannot be read as transactions on the model state
and the per-operation lemmas cannot be assembled into the operation-level
relation, so D30 is argued, not proved, and not a LeanIn theorem or guarantee,
with its proof tracked at upstream `scidonia/leanin#114` and no proof funded
(LeanIn's `docs/decisions.md:526-530`). It is distinct from LeanIn's D15, the
separate argued service-level correspondence from LeanIn's `Model.Service` to
LeanIn's `Runtime.serveBounded`, which D30 neither proves nor discharges
(LeanIn's `docs/decisions.md:225-242,532`), and progress on P2 (eventual
completion) and P9 (fairness) remains conditional on A6's fairness hypothesis
because LeanIn's native-thread-creation axiom gives no scheduling guarantee
(LeanIn's `docs/decisions.md:532`; LeanIn's `docs/design/09-proofs.md:8`). This
package's multi-carrier serve and worker behaviour is observed by its
contracts, and `Nats/JetStream/Runtime/Flow.lean`'s liveness bound is a runtime
heartbeat-stall deadline (`:105-113,194-197`), not a LeanIn liveness or
composition theorem.

No theorem in this repository bridges to a LeanIn axiom or states a LeanIn
model result: the core package declares no LeanIn dependency (`lakefile.toml`;
`lake-manifest.json`), `Nats` and `NatsTest` import no LeanIn module, and
`#assert_core_axioms` (`Nats/Connection/Invariants.lean:48-81`) is not extended
— it still audits the 164 default-build core names (82 connection, 38 client,
38 service, 6 JetStream; three policy names sit in a fifth file outside the
default build). The transport package's two private helper theorems,
`lookupBundle_subject` and `wildcard_mem_handlers_of_handlersFor`
(`packages/transport-leanin/NatsTransport/LeanIn/Service.lean:666-678,794-799`),
state lookup and membership facts over this repository's handler lists; by
inspection their statements and proofs mention no LeanIn declaration. They are
not in the gate, so this is a source-level observation rather than an axiom
audit. The [proof
map](../code_map/proofs.md#the-leanin-dependency-and-its-audited-model) carries
the same audit and counting details.

## Tests

`scripts/check.sh` runs the gate; `nix flake check` sets
`NATS_LEAN_SANDBOX=1`, so its sandboxed run performs the gate's explicit build
steps and the pure checks and prints `skipped` for each live scenario; a live
step whose script builds its example (the KV, object and system-plane examples)
is skipped whole, and the workspace gate runs the live steps in the table below.
The check workflow (`.github/workflows/check.yml`) runs `sandbox`
(`nix flake check --print-build-logs`) and `live` (the workspace gate as
`env -u NATS_LEAN_SANDBOX nix develop -c bash scripts/check.sh`) in parallel;
the `live` job has no CI-only skip, uploads its teed `live-gate.log` as an
artifact, and fails if the log is missing or reports a `skipped` step. Both
jobs have `timeout-minutes` (120 and 180) and cache the Nix eval cache with
`actions/cache@v4`; `live` also caches `**/.lake/packages` under an exact key
only (no restore-key). Lean build objects are not cached across runs (no Cachix
cache; the dev shell sets `LAKE_NO_CACHE=1`), so cold compilation still occurs
in each job and the parallel jobs and timeouts bound the wall clock. The live
scripts share `scripts/lib/broker-harness.sh`: broker readiness is bounded to
30 s (`NATS_LEAN_BROKER_READY_TIMEOUT`), children run under
`timeout --kill-after=10`, and TERM/INT traps reap brokers and exit 130/143;
the Lean contract drivers retry a partial `.ports` file to 30 s and use a 2 s
TERM grace and 5 s post-KILL reap.

| subject | how |
| --- | --- |
| wire, `INFO` and credentials | byte strings, no socket |
| the machine | scripted byte sequences and effects, no socket and no broker |
| the pure client model | commands, scripted server bytes, literal deadlines and effects, no socket and no broker; `Nats.Client.Recovery`'s retry, wait, bounded-writer and replay-order decisions are checked the same way, as total functions of configuration and counts (`NatsTest/Recovery.lean`) |
| the JetStream base layer and runtime | literal JSON, acknowledgement subjects, header blocks, scripted consumer states, scripted fetch receive events, scripted delivery-engine transitions, scripted submit classification, publish headers and route states, stream snapshot/restore wire shapes and decoders, and the three runtime loops over scripted operations and fakes, no socket and no broker (`NatsTest/JetStream/`); the API-prefix value, leaf-builder subjects and bodies under default/domain/custom prefixes, and each client's configured-prefix routes are checked there over literals and deterministic fake hosts; the shared `Ttl` encoder, stream subject transforms, consumer priority/pause members and priority-group info, the KV client's TTL writes, wildcard-filter grammar, bucket-purge request/response classification, bucket-status projection, key-revision fold and key-existence mapping are checked in this group over deterministic fake hosts, the administration client's operation subjects, bodies, response mappings and `ConsumerInfo` pause and priority-group fields are checked over a deterministic fake `Host`, the snapshot/restore client's request, acknowledgement, restore and bounded-receive paths and exactly-once subscription release are checked over a deterministic fake `Snapshot.Host`, and the message-delete, account-info and purge/pause request/response models are checked there too, while the clients' live outcomes are carried by the example packages' contracts against a broker or a caller-supplied fake. `Submit` is model-only and the runtime checks do not establish IO completion or settlement |
| the JetStream KV example | fourteen contracts (KV1–KV14), each against an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store directory (`examples/jetstream-kv/scripts/test.sh`, run by `scripts/check.sh` as fourteen steps): the bucket's returned stream settings and a put's acknowledgement sequence; create-if-absent accepted then refused as the typed conflict; compare-and-update accepted then refused on a stale revision; a bucket watch delivering put, delete and purge in broker order; a key watch filtering another key's publish; history returning a key's revisions and its delete marker; a purge removing older revisions while history keeps its marker; a two-connection live watch over a bucket and a key, ending on a sentinel; keys enumeration excluding delete and purge markers, preserving dotted suffixes, and restoring a key after a later put; and the bucket lifecycle — paged info with per-key counts, history and max-age update, the observed v2.15.3 storage refusal leaving config and data unchanged, and delete; per-entry TTL with the `allow_msg_ttl` permission, immediate read and expiry to no-message while a control key survives; wildcard pattern watches `a.*` and `a.>` matching their keys in stream order and excluding siblings; and bucket purge returning the stored count, erasing both marker kinds while keeping the stream, config and consumer, and leaving keys reading as never written; and KV14's domain-configured bridge/KV client (`$JS.KV14DOM.API`) create/put/get/watch/watchNext/stopWatch with the traced fetch, data `$KV.KV14B.kv14key`, payloads, headers and parsed ACK, beside a same-run default-prefix `$JS.API` fetch control. Observations of that build, not delivery guarantees |
| the JetStream object example | fourteen contracts in `examples/jetstream-object/scripts/test.sh`, run by `scripts/check.sh` as fourteen steps. JO1 stores a 300 KiB object as chunks of 131072, 131072 and 45056 bytes, reads it back with its digest, lists it before deletion and nothing after, and deletes it — chunks removed and metadata tombstoned — against an isolated `nats-server` v2.15.3, with pre-delete controls for both absence detectors. JO3–JO11 and JO13 also run against that broker: the metadata watch delivering put and delete entries, bucket status/update/delete, object and bucket links, the sealed-bucket put refusal, metadata update preserving chunks and digest, link-chain get with bucket-link and cycle refusals, streamed put from a bounded source and get to a bounded sink, object info with its ordered stored-chunk listing, resumable upload completing by stored chunk index and per-chunk digest without duplicating the prefix, and a corrupted stored chunk refused as a typed digest mismatch (with a control object). JO14 runs a domain-configured bridge and object client (`$JS.JO14DOM.API`) through bucket lifecycle, object operations, metadata update, link and watch fetch, validating the traced API and fetch subjects and `$O` data subjects, payloads, digests and rollup headers with a same-run default-prefix control. JO12 observes `Error.resumeRefused` with no publication against that broker for a missing prefix and for a stored prefix at index 0 (whose index-1 control completes), with an untouched-prefix control, and for an unsupported response over a caller-supplied fake `Broker` (with its listed-prefix control). JO2 returns the typed purge failure when a delete's chunk purge fails after the tombstone is published, over a caller-supplied fake broker rather than a broker |
| the JetStream administration example | twenty-two contracts (AD1–AD22) in `examples/jetstream-admin/scripts/test.sh`, run by `scripts/check.sh` as twenty-two steps plus the build. AD1 creates, inspects, updates and deletes a stream; AD2 creates, inspects and deletes a consumer; AD3 pages the stream and consumer lists and names and confirms a deleted object disappears; AD4 round-trips the modeled stream configuration through public JSON and live create/info; AD5 round-trips the modeled consumer configuration and the `flow_control`/`last_per_subject` policy spellings; AD6 reads stored messages by sequence and last subject from an `allow_direct` stream through `Api.Direct` and reports the broker's `404 Message Not Found`; AD7 fetches a stored message by sequence through `Admin.Client.getMessage` with the raw header block parsed and `Nats-Msg-Id` bound, beside a 404/10037 missing-message control; AD8 deletes a stored message through `deleteMessage` and observes the 404/10037 read-back and the 400/10043 repeated-delete error; AD9 purges a stream by exclusive `seq` bound, `keep`, a refused `seq`+`keep`, and full purge with removed counts; AD10 purges by subject filter and leaves nonmatching messages; AD11 compares `accountInfo` and `accountLimits` with explicitly configured `APP` account limits over `$JS.API.INFO` (the server has no `$JS.API.ACCOUNT.INFO`/`ACCOUNT.LIMITS` on 2.15.3) with a raw same-run control; AD12 pauses and resumes a consumer with `pauseConsumer`/`resumeConsumer` and observes `ConsumerInfo`'s paused fields beside the preserved structured fields and a 404/10014 missing-consumer control; AD13 runs a domain-configured client (`$JS.AD13DOM.API`) across the administration set, direct get and acknowledged publish with paged listings and account domain bound, traced subjects/mapping bodies and a default-prefix control; AD14 runs static explicit accounts where account A's `$JS.MINE.API` is mapped and imported to account B's `$JS.API`, binds B's observations and payloads, proves an unmapped `$JS.OTHER.API` control fails with no B change, and uses no operator/JWT/resolver plane; AD15 round-trips consumer priority/pause configuration through public JSON and live create/info/pause/resume with typed broker refusals; AD16 decodes typed consumer priority-group info state and observes an unpinned group live; AD17 checks shared `Nats-TTL` encoding and general-publish headers, expires a 1 s TTL with a surviving control, binds a `max_age`-bounded TTL, and observes typed disabled-stream and malformed-header refusals; AD18 round-trips stream and source subject transforms and observes live transformed storage and a sourced stream; AD19 snapshots a header-bearing multi-chunk stream and restores the chunks into a fresh stream with matching config, state and stored records (the observed s2-compressed `NATSARC1` archive byte count is not the stream's stored byte count); AD20 binds unknown-stream and existing-stream API errors, corrupt and truncated restore errors with complete controls and deliver-subject reuse after release, and fake-host protocol-status, incomplete, malformed and release outcomes; AD21 runs a domain-configured snapshot and restore (`$JS.AD21DOM.API` mapped to `$JS.API`) with verbatim unprefixed server-returned ack and restore-deliver subjects and a default-prefix control; AD22 snapshots a stream over more than 64 1024-byte chunks at the server's default 8 MiB window with `snapshotHost` sizing the delivery subscription to `maxSubscriptionCapacity` (32769), matching chunks/terminal and config/state and restoring faithfully, and exercises the bridge `Subscription.nextWithin` timeout/recheck arm (`silent` then the exact payload published from a short-lived second connection because the transport sends `echo:false`). Each runs against an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store (AD11 from a temporary account-limits configuration, AD13 and AD21 domain-configured, AD14 static explicit accounts). Observations of that build, not delivery guarantees |
| the JetStream service example | eleven real-broker scenarios in `examples/jetstream-service/scripts/test.sh`, run by `scripts/check.sh` as nine gate steps — JS1 push completion and acknowledgement, JS2 the pull worker's bounded window, JS3 a failed-handler redelivery after a refused result publication, JS4 the pull server's failure exit, JS5 domain-configured service setup, push/pull bindings and fetch route with a default-prefix control, JSB3 grouped non-explicit refusals, JSB4 ungrouped push `.none` dispatch and pull `.none` refusal, JSB5 ungrouped push `.all` cumulative order and refusals, and JSB6 `.working` exposure and refusal — plus JSB1 and JSB2, focused library-caller scenarios that are not gate steps: JSB1 checks the binding's result-before-`+ACK` order for push and pull and its `.term` path, and JSB2 checks the grouped `SUB` and the bounded handler concurrency. Each real-broker run uses an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store, and JS4 additionally kills its broker with `SIGKILL`. Observations of that build, not delivery guarantees |
| the JetStream queue example | one grouped explicit-acknowledgement scenario (JQ1) in `examples/jetstream-queue/scripts/test.sh`, run by `scripts/check.sh` as a step against two isolated `nats-server` v2.15.3 brokers, one grouped and one ungrouped control: the traced `SUB` carries the group only on the grouped phase, each published payload is delivered to and handled by one worker, and exactly one `+ACK` lands on that delivery's raw reply. Grouped non-explicit policies are refused typed before transport by the Service binding and `Push.run` (JSB3); the flow runtime is outside JQ1 |
| the JetStream push-window example | PW1, run by `scripts/check.sh` against an isolated `nats-server` v2.15.3: a capped run publishes `+ACK`, `+ACK` and `-NAK` in delivery order; an omitted `maxInFlight` is unbounded and peaks above the cap; and `some 0` is refused before a `SUB`. PW1-CAP runs no broker and caps handler concurrency at two over a fake `Push.Ops`, with an unbounded control in the same run |
| the service micro example | SM1–SM17 in `examples/service-micro/scripts/test.sh`, run by `scripts/check.sh` as steps: live SM1–SM4 (`$SRV.PING`, `$SRV.INFO`, post-error `STATS`, held in-flight and return-time `num_requests`), SM7 JSON escaping, SM10 configured discovery prefix, SM11–SM15 configured queue-group `INFO`/`STATS` reporting, plain discovery across instances, shared endpoint handler and group-name membership, and SM16 emitted ADR-32 error response; configuration-only SM5/SM6 reserved/duplicate refusal, SM8/SM9 name/SemVer validation, and SM17 typed service-error parser; the broker-backed runs against an isolated `nats-server` v2.15.3 |
| the JetStream dead-letter example | JDP1–JDP4 in `examples/jetstream-dlq/scripts/test.sh`, run by `scripts/check.sh` under the selectors `duplicate`, `dead-letter`, `eviction` and `policy-boundary`: a duplicate key settles without a second handler invocation; an exhausted delivery is retried, dead-lettered once and terminated; the dedupe store evicts at its bound without disturbing a settlement; and the delivery policy refuses non-explicit acknowledgement before transport while passing `.working` without a dedupe record, against an isolated `nats-server` v2.15.3 |
| the pure service model | literal header blocks and payloads through the responder session's transition, no socket and no broker |
| the system-plane layer and example | the pure `Nats/Sys/` checks in `NatsTest/Sys/` (23 shared, 44 server monitoring, 28 account monitoring and 20 control/claims/user) over literal nats-server v2.15.3-shaped JSON and fake hosts, no socket; and `examples/sys-plane/scripts/test.sh` SP5–SP9 against loopback `nats-server` v2.15.3 brokers (SP5, SP6, SP7 and SP9 on the static system-account broker; SP8 on a generated operator + FULL directory resolver broker): SP5 server monitoring and a bounded filter-mismatch collection, SP6 account monitoring with `PING` and `NSUBS`, SP7 `RELOAD`/`LDM`/`KICK`, SP8 claims list/update/lookup/pack and malformed-payload rejection, SP9 user info. The live-versus-pure coverage and limitations — pure-only `ROUTEZ`/`GATEWAYZ`/`LEAFZ` and nonzero-duration `PROFILEZ`, empty `Connz` `connections: null`, pure-only `CLAIMS.DELETE` and valid-absent-key lookup, and direct targeted `$SYS.REQ.USER.<user>.INFO` empty identity — are in `examples/sys-plane/README.md` and `examples/sys-plane/tests/SP5`–`SP9` |
| the JetStream echo | three scenarios, each against an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store directory (`examples/jetstream-echo/scripts/test.sh`, run by `scripts/check.sh`): the round trip's echo arrives on the inbox the published payload named with that payload's body; a malformed item is settled with an exact `+TERM` on its own delivery's reply-to, without exceeding a settled redelivery baseline, before a following valid item is echoed; and a failed echo publication is `-NAK`ed so the one stored item is delivered twice and the retry echoed before settlement. Each prints the broker version and one `PASS` line; observations of that server build, not delivery guarantees |
| the LeanIn carrier and client | thirty-four contract files over one real loopback `nats-server` 2.15.3 and controlled loopback peers, run from `packages/transport-leanin` by its non-default `nats-transport-leanin-contract-channel`, `-client`, `-service`, `-dispatch`, `-jetstream` and standalone `-cluster` drivers: the four channel schemes, the direct-TLS preface and handshake, typed chain, name, preface and Upgrade refusals, the client TLS configuration (`clientCertFile`/`clientKeyFile` mTLS, `serverName` override, refused `insecureSkipVerify := true`), the per-session certificate/CA reload, the negotiated `Tls.Facts` accessors, the `tls_required` plaintext refusal, the `wsf` raw framing-tolerance probe, cancelable reads, idempotent close, the Connection owner's startup, registry close/drain and durable registrations, the Client and Service handle defaults, exact-byte header merge, subject prefix, close/drain isolation, subscription, request, flush, retry/replay, initial-retry controls, exhausted replacement deadlines and typed terminal paths (including ported TLS2/3/5/8/9 relations), the pre-dial `ws3` target refusal, the `ws18`–`ws25` adapter contracts (`ws1`, `ws2`, `ws4`, `ws18`–`ws25`, `wsf`, `wss1`–`wss3`, `wss-server-name` and `wss-mtls`; `ws23`/`ws24`/`ws25` focused non-default), the default `connection-handle`, `client-handle` and `service-handle` selectors, the focused `worker-local`, `worker-reconnect` and `worker-carriers` selectors for one connection per worker, worker identity and
refusal, per-worker reconnect and the worker's own `tls://`/`wss://` carriers, the standalone cluster driver's `cluster` selector (CD1–CD5: pool and current server from `INFO.connect_urls` on a live two-node cluster, `SIGTERM` failover with subscription delivery, multi-seed order, later-`INFO` update and invalid/omitted member, caller close/drain no failover; plaintext `tcp` and controlled loopback peers), the service selectors `service` (51), `machine` (13), `drain` (27),
`failure` (25), `wildcard` (9), `overlap` (9), `handler-publish` (7),
`handler-await` (10), `handler-http` (9), `tls`, `c2`, `service-without-hp4`,
`wconn` and `topology` (the `failure` selector also carries C13, the five
service routes over a loopback `ws://` websocket listener, and the slow `tls`
selector also carries WS2, the same five routes over a loopback `wss://` TLS
websocket listener), and the dispatch driver's `ar` (6), `ha` (5), `hc` (2), `hb` (3), `hw` (4), `hf` (5), `hq` (4), `hd` (3) and `ec` (4) selectors (selector counts are PASS rows, relations plus the result row) plus the focused `hoff`, `shared`, `worker-source`, `pull-worker`, `hoff-owner`, `hoff-destroy`, `pull-close`, `return-queued`, `compiled-loop` and `compiled-local` selectors (`packages/transport-leanin/tests/`, run by `scripts/check.sh` for the plain TCP, WebSocket, connection/client/service handle, service and dispatch selectors and by `scripts/check-slow.sh` for the TLS, `wss://`, cluster, service `tls` and `wsf` selectors; the client's `worker-local`, `worker-reconnect`, `worker-carriers`, `reconnect-replay` and
`reconnect-controls`, the service's `wildcard`, `overlap`, `c2`, `service-without-hp4`, `wconn`, `topology`,
`handler-publish`, `handler-await` and `handler-http` (`C14`–`C16` in `tests/L4-machine-handler.contract.md`), and the
focused dispatch selectors are run directly rather than by either gate); this selector summary is partial, and
`scripts/check.sh:86-137,384-416` carries the gate-driven list; observations of that build and those peers |

M7 of `packages/transport-leanin/tests/L0-pin-migration.contract.md` pins the
three sc-http-lean requirements (`http`, `«transport-leanin»` and
`«websocket-leanin»` at rev `fa1034d2…`) together with `leanin` and `sc_tls`,
the package and twelve example manifests, both `flake.nix` `package-overrides.json`
blocks and the `stage_leanin_deps` destinations; M2–M5 retain their selector
accounting, and the focused `ws3`/`ws18`–`ws25` selectors
(`ws23`/`ws24`/`ws25` focused non-default) do not enter the default gate
counts.

The service side's pure model has its own check group, `NatsTest/Service.lean`,
registering 22 checks: it drives the transition with literal header blocks and
payloads — an accepted exact or wildcard request copying its block into the
pending entry, the handler receiving it, completion projecting the answer's typed
response, a response relation accepting its block and rejecting every near miss,
wildcard fulfillment and completion preserving each typed response, and the
service error formatter binding the description and the signed decimal code with
no status line and no other field — and adds name/SemVer/discovery-prefix/queue-group
build validation and refusal order, default and configured `queue_group` encoding,
typed `parseServiceError` positive and negative controls,
`formatErrorHeaders`/`serviceErrorResponse`/`errorResponse` binding, and
error-tolerant counters at handler return including the `respondWithPublish`
path. Every audited service result also has a witness
beside it, and its theorems are audited by the default build. The core
responder runtime is transport-neutral and no package currently drives it; the
LeanIn package serves the same core session models through its own service
routes, whose driver observes request/reply, repeated subject keys, handler
failures, drain, wildcard patterns, overlapping matches and the compiled
machine's C14–C16 capability scenarios (true-during publish and typed refusal,
awaited request and lane locality, supplied-pool HTTP exchange with typed
failures, and two-worker drain). Those observations
are of their own transport against one server build or one loopback peer; they
do not establish the model's semantics, a broker's delivery, or every
interleaving.

## Open decisions

- What a service does when its connection drops: exit for a supervisor to restart, or stay
  up and resume.

Auth material is not an open decision: `packages/auth-nkey` supplies `creds` (the file's
text), `nkeyFromSeed` (the canonical seed text) and `bearerJwt` (the token). Reading a
path or a seed file is the caller's, and the transport's `Connection.Config` carries the
resulting `Credential` and `Signer`.

The transport's WebSocket connection layer is settled: `sc-http-lean` v0.36.0's
`WebSocketLeanin` (`packages/websocket-leanin` over `packages/transport-leanin`,
required as `http`, `«transport-leanin»` and `«websocket-leanin»` at peeled rev
`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, annotated tag object
`2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` read-back `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified`
`1798588924`) owns the dial through
`TransportLeanin`, the HTTP Upgrade, the RFC 6455 frame/message pump and the
Socket-pattern view, with verified TLS from the directly required shared
`sc_tls` v0.9.0 library (`sc-tls-lean-v09` flake input; `flake.lock` read-back `narHash`
`sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`, `lastModified`
`1798128037`); the package's adapter keeps the NATS-visible error
mapping, pre-dial target validation, its write path through one send mailbox
(`openMailbox`, `offer`, `flushMailbox`/`writtenSeq`, with view `write` and
`sendBinary` payloads split at the effective chunk bound
`min(socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte bound is
positive and flush-before-offer at `maxQueuedMessages`/`maxQueuedBytes` bounds
so payloads beyond the queue bound complete as consecutive binary messages),
the mapped Config knobs
(`writeQueue`, `outboundFragmentBytes`, `maxOutboundMessageBytes`,
`socketWriteChunkBytes` default `writeFrameBytes` 1 MiB, `closeTimeout` default
`none`), its ordered close and `Http.WebSocket.RetainedBuffer`/`ByteView`
retained-suffix read representation, text refusal and the message/fragment
bounds, and sc-http-lean owns the RFC 6455 contracts (`Http/WebSocket/*`,
`packages/websocket-leanin/check/*`, `tests/websocket/*`). Pinned v0.36.0
supplies write admission, close fencing and `Config.closeTimeout` plus the
canonical `Http.WebSocket.Session` core and W3's additive client surface; the
adapter keeps one `writeLock` across each whole write/send/flush operation and
`closeLock` then `writeLock` for close/abort, orders close stop-read → await
settlement → close, and does not adopt `Socket.readView?`/`readWithView?`
delegation (pinned text-to-UTF-8 and abrupt-end `.protocol` semantics) or
`Client.startPump` (read-admission ownership `.busy` and persistent-reader
duplication). Both pin moves are compile-cone source-compatible with no source
migration and no compatibility shim, leaving the `WebSocketLeanin` and
`TransportLeanin.Config`/`Error` client API and sc_tls's client `Tls.Session`/
`Tls.Config`/`Tls.Error`/`Tls.Handshake` API unchanged: LeanIn v0.36.0 is an
additive public API release with no public API change to existing
run/spawn/spawnAwait signatures and no new classifier, effect-verb or
awaitability row — #334 adds `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in `Pinned` computations with lexical restore, entry seeding from
firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts,
compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and
per-request keep-alive installation via `withLocal`; existing `Pinned`
signatures/awaitability unchanged; only non-test/non-doc source change
`LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/
`withLocal` and needs no source adaptation; compile-cone source-compatible;
and sc-http-lean v0.36.0 moves the pin compile-cone source-compatible with no
compatibility shim, no production source adaptation and no nats-relevant API
change (sc_tls v0.9.0 unchanged); it carries the earlier HTTP-client/H2 and
W3/adapter surfaces and adds #260's server H2 start/complete telemetry and
`HttpOtel.ServerH2StartAdapter`, #261's client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262's
unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
client-facade surfaces not adopted here (no feature adoption). It carries
#251's end-to-end HTTP/3 client
benchmark (loopback-only), #252's explicit client protocol policy (auto
negotiation never selects or probes H3; H3 is opt-in) and #254's
`TransportQuic` congestion-write retry and congestion-refusal retry, carrying
#248's `tlsServerName` server-name override, adopted here as the
`Tls.Config.serverName` mapping with the URL authority, Upgrade `Host` and
resolver input staying the endpoint host and no resolver mapping, and fixes
#253's `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted
here); its carried HTTP-client/H2 surface is:
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes`
on retaining HTTP/2 streaming, the async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed
`Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; sc_tls v0.9.0 remains unchanged. Available and
not adopted, deferred migrations: sc-http-lean's H2 non-retaining client
streaming (#240, `TransportLeanin` client streaming with `retainBody := false`),
adaptive HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238,
`packages/http-server-leanin`), the H1 streaming-sink `Expect: 100-continue`
policy (#242, `packages/http-server-leanin`) and standalone HTTP/3 (#249,
`packages/transport-quic`), and sc_tls v0.9.0's
`Tls.Server` server-mode record session (`AlpnPolicy`, `Config`, `Error`,
opaque `Context`/`Session` and their operations, re-exported by `Tls`).
