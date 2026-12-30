# leanin-nats-transport

The LeanIn-backed transport for the core's pure client. The core is the
repository root; this package owns the socket, the LeanIn runtime surface, and
the place where the client's effects land. The core never imports anything from
here, and this package changes no core module.

One package carries all four NATS carriers — `nats://`, `tls://`, `ws://` and
`wss://`. LeanIn supplies the pinned TCP carrier, this package's own TLS adapter
supplies the verified stream over it, and the WebSocket connection layer comes
from `sc-http-lean`'s `WebSocketLeanin` (`packages/websocket-leanin` over
`packages/transport-leanin`): it owns the dial, the HTTP Upgrade, the RFC 6455
frame/message pump (masking, fragmentation, ping/pong, close handshake and close
code/reason) and the `Socket`-pattern byte-stream view over `TransportLeanin`.
This package keeps the NATS protocol/session/subscription/reconnect/queue and
heartbeat logic and only a thin adapter over that layer, mapping the endpoint
and TLS configuration and its W3 Config knobs, routing writes through one send
mailbox, keeping the ordered close, validating the target before any dial,
refusing text frames on the binary route, and keeping the
NATS-visible typed failures. There is one channel value and one connection
engine per worker, not four implementations. The five service routes serve all
four carriers — `tcp`, `tls`, `ws` and `wss` — on a `Service` handle's worker
connection through the per-worker connection engine and its socket view. The
`Connection` owner accepts additional seeds in `Connection.Config.seeds` and
maintains the server pool from the configured seeds and `INFO.connect_urls`
(`Connection.serverPool`, `Connection.currentEndpoint?`), following it for
failover on an established loss or a retry-eligible failed attempt while a
caller's `close`/`drain` stays terminal.

## Files

| file | what it is |
|---|---|
| `NatsTransport/LeanIn/Channel.lean` | the one socket value: `Endpoint`, `connect`, `read?`, the cancelable `readCancelable?`, `write`, `close` and the negotiated-TLS-facts accessor `tlsFacts?` over the pinned LeanIn TCP client, this package's verified TLS stream and the WebSocket adapter backed by `WebSocketLeanin` |
| `NatsTransport/LeanIn/WebSocket.lean` | the thin adapter over `WebSocketLeanin.Client` and its `Socket` view: maps the endpoint/TLS configuration (including the W3 `writeQueue`, `outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes` and `closeTimeout` knobs) and the worker's hooks, clock and stop onto `TransportLeanin.Controls`, builds one connection with one `SendMailbox` for writes and flushes, keeps `Http.WebSocket.RetainedBuffer` for its retained read suffix, refuses text frames on the binary route, and exposes the whole-message (`recv`, `recv?`, `sendBinary`) and Socket-pattern (`read?`, `readWith?`, `write`, `flush`, `close`, `peerCloseInfo?`, `stream`) surfaces; it contains no RFC 6455 codec |
| `NatsTransport/LeanIn/Connection.lean` | the public worker connection owner: `Connection.Config` (including `seeds`), `ConnectionError`, `ReconnectStatus`/`ReconnectEvent`, `startOn`, lifecycle operations, the lane-free `tlsFacts?`, `serverPool` and `currentEndpoint?` accessors, `Connection.Testing`, the program-owned registry (`closeAll`/`drainAll`), the internal `fetch` route carrying an optional `ApiPrefix`, the internal `collect` bounded collection route, and the transport-internal bridge for the handles |
| `NatsTransport/LeanIn/Client.lean` | the short-lived worker-bound client handle: `Client.Config` defaults (including `apiPrefix`), `Connection.client`, the sealed `Client` and `Subscription` types, forwarded operations with default merge/prefix/timeout/options, `fetch` deriving `CONSUMER.MSG.NEXT` from the handle's `apiPrefix`, `collect` publishing with a `COLLECT.<inboxId>.<counter>` reply inbox and collecting replies until its deadline or empty terminator, and per-handle close isolation |
| `NatsTransport/LeanIn/Service.lean` | the short-lived worker-bound service handle: `Service.Config`, `Connection.service`, the five routes taking a `Service`, registration and queued-publication defaults, `Service.capability`, `Service.drain`/`Service.close`, and the sealed `Responder` |
| `NatsTransport/LeanIn/Handler.lean` | the service handler values: `Reply`/`ioHandler`, the opaque `Capability` environment with read-only accessors `push`/`client`/`http`/`clock` and awaitable lane-bound operations `publish`/`request`/`httpSend`/`currentOwnerLane?`, the supplied `HttpPool` seam and typed `HttpExchangeError`, and the compiled-machine adapter `Machine`/`MachineHandler`/`machineHandler` |
| `NatsTransport/LeanIn/Dispatch.lean` | the worker connection engine: one connection per worker, with `tcp`/`tls` episodes run as the compiled `PinnedConn`-carried `connectionBody`/`connectionReader` machines over `Runtime.connectPinned` and `ws`/`wss` episodes run as compiled non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` machines spawned on the worker lane with `DispatchRoute` awaits and a pinned `WebSocketLeanin` dial; compiled local-dispatch `async def` machines, the bounded `collect` command (a separate `COLLECT.<inboxId>.<counter>` inbox counter, subscribe-before-publish in one owner transition, a monotone-deadline receive loop with a `stopOnEmpty` terminator and deadline drain, and inbox withdrawal on every path), session state, the server pool (configured seeds plus latest advertised `connect_urls`, route slot, pool observation and next-server failover selection), reconnect and handler runtime; the retained bounded `Handoff` primitive; and the `Episode`/`PullSubscription` facade with read-only subscription observation |
| `NatsTransportLeanInTest/` | the loopback TCP smoke, the controlled peers and fixtures, and the six non-default contract drivers: channel, client, service, dispatch, JetStream and standalone cluster |
| `tests/` | the channel, client, service, dispatch, JetStream and cluster contracts, one file per carrier or lifecycle family where it applies |

The package declares the `NatsTransportLeanIn` library, whose globs compile
the umbrella root `NatsTransportLeanIn.lean` and everything under
`NatsTransport/`, and the `NatsTransportLeanInTest` library, whose globs
compile its umbrella root `NatsTransportLeanInTest.lean` and the eleven peer and
fixture modules under `NatsTransportLeanInTest/`. Both libraries set
`precompileModules := true` because LeanIn's module files carry `@[extern]`
opaques whose native implementations resolve only through precompilation. The
two umbrella root modules are the libraries' roots: a precompiled consumer
loads a library's lib-level dynlib as a plugin and calls its library
initializer, which exists only when the library has a root module in its module
set. The default executable is the
loopback TCP smoke `nats-transport-leanin-smoke`; the channel, client,
service, dispatch, JetStream and standalone cluster contract drivers are
non-default executables built by target name, and each compiles its own root module. The executables name
`-luv`, `-lssl` and
`-lcrypto`: `-luv` is the libuv that LeanIn's `netuv` extern library wraps, and
`-lssl -lcrypto` are the OpenSSL libraries the directly required `sc_tls` v0.9.0
`openssl` bridge wraps. LeanIn builds the `netuv` archive; `sc_tls` builds the
`openssl` archive.

## The pinned LeanIn source

LeanIn is a git pin, not a vendored tree, at the `v0.36.0` release:

`02b5feb520ee03e2a33eef7cb38591c84be6e70a`
(`https://github.com/scidonia/leanin`; `flake.lock` node read-back holds
`narHash` `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=` and
`lastModified` `1798479674`; additive public API with no public API change to
existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or
awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in `Pinned` computations with lexical restore, entry seeding from
firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts,
compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and
per-request keep-alive installation via `withLocal`; existing `Pinned`
signatures/awaitability unchanged; only non-test/non-doc source change
`LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/
`withLocal` and needs no source adaptation; compile-cone source-compatible)

The package's Lake `require` names that commit (`lakefile.lean:67`) and
`lake-manifest.json` records the same resolution. LeanIn v0.36.0 splits its core
into the package-relative `leanin-core` package, which resolves as an inherited
path dependency at `.lake/packages/leanin/leanin-core` (the manifest's inherited
`«leanin-core»` path entry) without an explicit downstream require. Its native
`sync_core` and `file_core` archives fold into the main library, so a Lean
interpreter run loads the single `libleanin_LeanIn.so`; `stream_job` is added to
that same library. Outside Nix, Lake fetches the pin into this package's own
`.lake/packages` directory.

The root flake's `leanin`, `sc-http-lean` and `sc-tls-lean-v09` source inputs
and their `flake.lock` entries are distinct from the package's Lake
dependencies: the flake pins its own source trees, while the package's Lake
`require` and manifest resolve the package's dependencies. A change to one does
not move the other. The sandbox check stages the flake's full `sc-http-lean`
tree once at the package's `.lake/packages/sc-http-lean` path (so the
sub-packages' sibling path requirements resolve inside it), stages `leanin` and
`sc-tls-lean-v09` at `.lake/packages/leanin` and `.lake/packages/sc_tls`, and
writes `package-overrides.json` entries for `http` → `.lake/packages/sc-http-lean`,
`«transport-leanin»` → `.lake/packages/sc-http-lean/packages/transport-leanin`,
`«websocket-leanin»` → `.lake/packages/sc-http-lean/packages/websocket-leanin`,
`leanin` and `sc_tls`; each example's `stage_leanin_deps` applies the same
staging and overrides, clearing the destination first. The package's Lake pins
and the flake inputs are separate declarations and resolutions; the roadmap
pages record the earlier release pin as history.

LeanIn v0.36.0 declares no `sc_tls` dependency of its own. This package therefore
requires `sc_tls` v0.9.0 directly, recorded in `lake-manifest.json` at revision
`d6496a88f9a08288b9fb418a40144095175deb86` (input rev `v0.9.0`); `flake.lock`'s
`sc-tls-lean-v09` node read-back holds `narHash`
`sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=` and `lastModified`
`1798128037`. The verified TLS
session is that package's `Tls` library, which this package's adapter drives for
direct `tls://` over the pinned connection it keeps, and `WebSocketLeanin`'s
`TransportLeanin` drives the same library for `wss://` before the Upgrade.
`sc_tls` v0.9.0 keeps the client `Tls.Session`, `Tls.Config` and `Tls.Error`
unchanged, keeps `Tls.Handshake` (the record-free TLS 1.3 handshake surface
re-exported by `Tls`) available and not adopted, and adds `Tls.Server`, the
server-mode record session re-exported by `Tls`, available and not adopted.

LeanIn supplies the native runtime below this package: the pinned TCP client
`LeanIn.Net.Tcp.PinnedClient` for sockets and `LeanIn.Task`/`LeanIn.Runtime` for
the async surface. Verified TLS is this package's own
`NatsTransport/LeanIn/Tls.lean`, which drives the directly required `sc_tls`
v0.9.0 `Tls` library over the connected pinned handle. Upstream LeanIn
v0.18.0 removed `LeanIn.Net.Tls` entirely, so this package neither imports nor
re-exports it. This package adds no executor, no `IO` client facade and no
`Std.Async` socket reactor.

Upstream LeanIn v0.18.0 moved its `Http.*` modules to `sc-http-lean`. This
package's TLS route is its own direct `sc_tls` adapter over the pinned handle,
and its WebSocket routes use sc-http-lean's `WebSocketLeanin` client through the
thin adapter in `NatsTransport/LeanIn/WebSocket.lean`.
The root `Nats` lean_lib carries `globs = ["Nats.*"]`, so its shared library
holds every core module and exports the initializers a precompiled consumer's
plugin load names. The adapter in `NatsTransport/LeanIn/WebSocket.lean` exposes
the Socket-pattern byte-stream view on the same `WebSocketLeanin.Client` that
carries the message-level surface: `read?` and `readWith?` (stop and deadline
controls over `ReceiveControls`/`receiveWith?`, draining the retained suffix
first and leaving message boundaries invisible; a zero size asks for at most
65,536 octets; the suffix lives in `Http.WebSocket.RetainedBuffer` and is
sliced with `takeView?`/`ByteView.toByteArray` without a suffix copy), `write`
(splitting at the effective chunk bound
`min(Config.socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when
`maxQueuedBytes` is positive, default `writeFrameBytes` 1 MiB with `0` falling
back, into complete masked binary messages in order; the adapter tracks
unflushed message count and payload octets and flushes the mailbox before an
offer would exceed `writeQueue.maxQueuedMessages` or
`writeQueue.maxQueuedBytes`, so payloads beyond the queue byte bound complete
as consecutive complete binary messages instead of parking; each chunk enters
the connection's `SendMailbox` and completes once `flushMailbox`'s
`writtenSeq` covers it; an empty write sends no frame),
`flush` (drains pending mailbox entries and refuses a closed session as
`.transport .closed`),
`close`, `peerCloseInfo?` (the peer's validated close code and reason once the
session has observed it), and `stream : ConnectedStream` delegating to them. An
observed peer close is ordinary, sticky end of stream for view reads, while view
writes and flushes after it fail with `.transport .closed`; a local close or a
closed session that did not observe the peer's close refuses view reads with
`.transport .closed`, and the message-level `recv?`/`recv` keep whole-message
behavior while `sendBinary` stays one message within the effective chunk bound
and splits larger payloads into consecutive complete binary messages through
the same mailbox protocol; all refuse after an observed peer close with
`.transport .closed`. The channel's `ws`/`wss` writes run on that view while its
reads stay message-level. The adapter's message-level reads and its view reads
keep separate read state: octets retained in the view's retained suffix are
not drained by a message-level `recv`/`recv?`. No production path mixes
the two read surfaces: `Channel` uses message-level reads with view writes, and
the worker connection engine's `ws`/`wss` channel uses the view for reads. A
caller that reaches the adapter directly must use one read surface
consistently. The TLS stream exposes `Stream.connectedStream`, with LeanIn's
`BufReader`-class surfaces wrapping those views where adopted; the channel's
byte routes keep their own chunk and suffix semantics.

## The pinned sc-http-lean source

The WebSocket connection layer is `WebSocketLeanin` from `sc-http-lean`'s
sibling `packages/websocket-leanin` package over `packages/transport-leanin`,
all pinned by this package's Lake requirements at revision
`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object
`2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`, the `v0.36.0` release commit) and
resolved in `lake-manifest.json`:

- `http` from `https://github.com/scidonia/sc-http-lean.git` at that revision
  (the root pure library);
- `«transport-leanin»` from that same URL and revision with sub-directory
  `packages/transport-leanin`;
- `«websocket-leanin»` from that same URL and revision with sub-directory
  `packages/websocket-leanin`.

The pin read-backs agree on that resolution: `flake.lock`'s `sc-http-lean`
node carries `rev`/`original.rev` `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`
with `narHash` `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=` and
`lastModified` `1798588924`; the three Lake `require` lines and
`lake-manifest.json` entries carry the same commit as `rev`/`inputRev` with
their sub-directories, and all twelve `examples/*/lake-manifest.json` carry
the same three inherited entries with the same `leanin`, `sc_tls` v0.9.0 and
`«leanin-core»` pins as the package manifest.

`WebSocketLeanin.Client.connect` dials the carrier through `TransportLeanin`,
renders and validates the HTTP Upgrade, and owns the RFC 6455 frame/message
pump: masking, fragmentation, message reassembly and UTF-8 checks, ping/pong,
the close handshake, and close code/reason parsing. `WebSocketLeanin.Socket`
supplies the Socket-pattern byte-stream view. sc-http-lean owns those RFC 6455
contracts in `Http/WebSocket/*`, `packages/websocket-leanin/check/*` and
`tests/websocket/*` at the pinned revision. This package owns no framing,
handshake, reassembly, ping/pong or close-code code; it keeps `Http.Wire`'s
response-head parsing and the `Http.WebSocket.CloseInfo` type used by the test
peers and `peerCloseInfo?`. The dependency contract
`tests/L0-pin-migration.contract.md` M7 pins these five git requirements (the
three sc-http-lean packages at the pinned rev and sub-directories, plus `leanin`
and `sc_tls`), the package and twelve example manifests, both `flake.nix`
`package-overrides.json` blocks and the `stage_leanin_deps` destinations;
M2–M5 remain unchanged, and the focused `ws3`/`ws18`–`ws25` selectors (`ws23`,
`ws24` and `ws25` are focused non-default Config-knob, closeTimeout and
queue-bounded write/send scenarios)
leave the default gate's selector PASS-row accounting unchanged.

## Adopted and preserved surfaces

LeanIn v0.36.0 is an additive public API release with no public API change to
existing run/spawn/spawnAwait signatures, no new classifier, effect-verb or
awaitability row, and no production source changes in this repository: the
compile cone kept its source spellings, and the package's Lake requirements,
manifest and flake staging moved to the new revision. #334 adds `Pinned.local`/`Pinned.withLocal`
for ambient `Task.Local` in `Pinned` computations with lexical restore, entry
seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived
contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`,
and per-request keep-alive installation via `withLocal`; existing `Pinned`
signatures/awaitability unchanged; only non-test/non-doc source change
`LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/
`withLocal` and needs no source adaptation; compile-cone source-compatible. The adopted compiled
lowering shape is visible in `NatsTransport/LeanIn/Dispatch.lean`:
`carrierRecv`'s awaited `PinnedConn.recvAsync` now compiles to
`PinnedConn.awaitEagerRecvAsync` (the source spelling is unchanged; the
dispatch driver's compiled relation and `tests/L7-dispatch-model.contract.md`
CL2 observe that lowered shape). Native `sync_core` and `file_core` fold into
`libleanin_LeanIn.so`, and `stream_job` joins that library, so the example
loader lists name the single `libleanin_LeanIn.so`. The `leanin-core` package
resolves as the inherited path package at `.lake/packages/leanin/leanin-core`.

Surfaces this package consumes stay preserved: `Runtime.connectPinned`,
`PinnedConn.recvAsync`/`sendAsync`/`sendAllAsync` source API, `Task.Async`/
`Task.EAsync`, `Task.Async.currentOwnerLane?` worker ownership,
`Machine.Awaitable`, `Sched.Executor` and `Ctx`, `Task.Sync`,
`Net.Tcp`/`Net.Transport`, and `ReadSlot`. Available and not adopted:
`ConnectedStream.finish?`/`PinnedStream.finish?`/`BufferedWriter.finish` (the
defaults are `none`/`.unsupported` on this package's views), `Runtime.Io.driveOnce`'s
optional `idleWaitMs`, `BlockingToken` cooperative cancellation, `IoSource`
pollable fd, `PinnedConn.readEvent`/`state`/`observeReadiness`, `Submitted`
cancel/drain, `StreamJob`/`OwnerSession`, the `LeanIn.FS` async file and
namespace bridge, and new public streaming exchange types. Behavior changes
under unchanged signatures travel with the pin: targeted wakes and owner-lane
delivery, the `Pinned.finally` teardown cleanup fix, readiness and lookahead,
blocking-pool `Deque` FIFO, `Io.shutdown` join/finish semantics, eager fast
paths and async lowering; the selector counts and gates remain preserved.

sc-http-lean v0.36.0 moves the pin for `http`,
`«transport-leanin»` and `«websocket-leanin»` with the compile cone
source-compatible and no nats-relevant API change, with no compatibility shim
and no production source adaptation (sc_tls v0.9.0 unchanged); it carries the
earlier HTTP-client/H2 and W3/adapter surfaces and adds #260's server H2
start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261's client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262's
unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
client-facade surfaces not adopted here (no feature adoption). It carries
#251's end-to-end
HTTP/3 client benchmark (loopback-only), #252's explicit client protocol policy
(auto negotiation never selects or probes H3; H3 is opt-in) and #254's
`TransportQuic` congestion-write retry and congestion-refusal retry, carries
#248's `tlsServerName` server-name override, adopted by this adapter, and
fixes #253's `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted
here); its carried HTTP-client/H2 surface is
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on
retaining HTTP/2 streaming, the async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed
`Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; `sc_tls` v0.9.0 remains unchanged. `WebSocketLeanin`'s
client surface is preserved: W1's write admission, close fencing,
`Config.closeTimeout` and deferred-pong close fixes; W2's canonical
`Http.WebSocket.Session` core; W3's long-lived WebSocket API and the public
`WebSocketLeanin` API (every pre-existing function and error constructor
remains unchanged, and `Config`/`Socket` gain defaulted fields).
This adapter adopts W3's client surface where it fits the binary NATS route:

- **One send mailbox and `writtenSeq`.** `connect` opens one
  `SendMailbox` with `WebSocketLeanin.openMailbox` using
  `Config.writeQueue`. Both view `write` and `sendBinary` payloads enter as
  distinct `.binary` `OutboundMessage`s through `SendMailbox.offer` (bounded,
  awaitable FIFO) and complete only after `Client.flushMailbox` reports
  `FlushResult.writtenSeq` covering the last accepted sequence with
  `closed == false`. A NATS `FLUSH`/PING buffer written through the same
  mailbox after prior `PUB` buffers is therefore ordered after them at both the
  mailbox sequence and the pinned client's write slot. Both split at the
  effective chunk bound: `Config.socketWriteChunkBytes` (default
  `writeFrameBytes`, 1 MiB; `0` falls back), capped by a positive
  `writeQueue.maxQueuedBytes` so one chunk fits an empty queue. Before each
  offer the adapter flushes the mailbox when the next chunk would exceed
  `writeQueue.maxQueuedMessages` or `writeQueue.maxQueuedBytes`, tracking
  unflushed message count and payload octets and resetting both after the
  flush, so a buffer larger than the queue byte bound (for example more than
  the default 1 MiB) completes as consecutive complete binary messages rather
  than parking; `sendBinary` stays one message when its payload is within the
  bound (for example 512 bytes, or WS23's 8 bytes) and splits larger payloads
  the same way. `writeQueue.coalesce` batches wire frames into one carrier
  write without merging messages or messages' payloads.
  `maxOutboundMessageBytes` is checked before an offer so an oversized message
  returns the typed non-fatal `.messageLimit` refusal and leaves the mailbox
  and session usable. `flush` drains pending mailbox entries and refuses a
  closed session.
- **Config knobs.** The adapter maps `writeQueue`, `outboundFragmentBytes`,
  `maxOutboundMessageBytes`, `socketWriteChunkBytes` and `closeTimeout` into
  `WebSocketLeanin.Config` with defaults that preserve the prior behavior
  (`{}`, `0` (one frame per message), `none` (unbounded outbound),
  `writeFrameBytes` and `none` respectively). A caller may set
  `closeTimeout` to a bounded span such as `some 5000 ms`; focused `ws24`
  proves a withholding peer then ends close with the typed transport deadline
  at the configured budget and the carrier is released, while the default
  `none` preserves the unbounded wait.
- **Read representation.** The receive loop stays on
  `WebSocketLeanin.receiveWith?` with `ReceiveControls` wiring, text refusal as
  non-fatal `.protocol`, and abrupt carrier end as ordinary sticky view EOF;
  the retained suffix is an immutable `Http.WebSocket.RetainedBuffer` sliced
  with `RetainedBuffer.takeView?`/`ByteView.toByteArray`, so no suffix copy is
  made (only the taken extent is copied into the public `ByteArray`).
  `Socket.readView?`/`readWithView?` are deliberately not delegated to: the
  pinned view converts a text message to UTF-8 octets and maps an abrupt
  carrier end to `.protocol`, contrary to this route's non-fatal text refusal
  and sticky-EOF reconnect semantics.
- **`startPump` not adopted.** The pinned client's pump takes ownership of
  read admission (direct receives and close become `.busy`), requires awaits on
  its owner worker, and would duplicate the persistent `wsConnectionReader` on
  the worker lane, the channel stop and the NATS reconnect/heartbeat policy; the
  existing persistent reader and ownership stay.

Workaround simplification and what remains: writes, sends and flushes no longer
serialize on the adapter's former `ioLock`, since the one mailbox FIFO and the
pinned write slot cover single-writer discipline. The adapter retains one
`writeLock` across each whole `write`/`sendBinary`/`flush` operation (enqueue
plus the `flushMailbox` loop) because pinned `flushMailbox` does not reserve
pending application writes and reports `closed := true` on a busy write slot
even on an open session; that lock also keeps a caller's consecutive chunks
contiguous in mailbox sequence order and orders every flush before a close.
Close and abort take `closeLock` then `writeLock`, so an in-flight write
finishes before the close fence and overlapping closes stay ordered. Close
still stops a parked read, awaits its settlement and then calls `Socket.close`,
because pinned close admission still refuses an active read as `.busy`; the
persistent reader and worker-lane ownership are unchanged.

W3's additive surface, adopted where named above and not adopted elsewhere:
`WebSocketLeanin.Config` fields `writeQueue`, `outboundFragmentBytes`,
`maxOutboundMessageBytes`, `socketWriteChunkBytes` and `closeTimeout`; aliases
and types `SendQueueConfig`, `OutboundKind`, `OutboundMessage`, `EnqueueOutcome`,
`FlushResult`, `SendMailbox`, `PumpConfig`, `PumpTerminal` and `Pump`;
functions `openMailbox`, `SendMailbox.tryEnqueue`/`offer`/`pending`/
`queuedBytes`/`nextSeq`/`flush`, `flushMailbox`, `sendBatch`, `sendPing`,
`socketWriteChunkBytes`, `receiveBatch?`/`With?`, `receiveView?`/`With?`,
`startPump`, and `Pump.maxBatch`/`terminal?`/`next?`/`nextBatch?`/`stop`/
`close`; `Socket.readView?`/`readWithView?` and `Socket.retained`; and the pure
`Http.WebSocket.ByteView` (`ByteView`, `RetainedBuffer`, `MessageView`,
`Message.payloadView?`) and pure `Http.WebSocket.SendQueue` (`SendQueueConfig`,
`tryEnqueue`, queue and state operations and `fragmentOutbound`).
`sendBatch`, `sendPing`, the receive-batch and view-receive functions,
`startPump` and the `Pump` operations, `Socket.readView?`/`readWithView?`,
`Socket.retained`, `Tls.Handshake` and `finish?` are available and not adopted
behaviorally. Preserved NATS-visible surfaces include the message-level and
view read separation with unsupported mixing, target validation before dial,
text-frame `.protocol` refusal, typed error mapping and the message and
fragment bounds.

`sc_tls` v0.9.0 moves the pin with the compile cone source-compatible and no
source migration: the client `Tls.Session`, `Tls.Config` and `Tls.Error` keep
their public API and session behavior, `Tls.Handshake` (the record-free TLS 1.3
handshake surface re-exported by `Tls`) remains available and not adopted, and
v0.9.0 adds `Tls.Server`, the server-mode record session (`AlpnPolicy` with
`allowNone`/`require`, `Config` with
`serverCertFile`/`serverKeyFile`/`caFile`/`requireClientCert`/`alpn`/
`alpnPolicy`, `Error`, opaque `Context`/`Session` and `Context.new`/`free`,
`Session.new`/`handshake`/`feed`/`inputEof`/`takeOutput`/`read`/`write`/
`shutdown`/`selectedAlpn`/`failure?`/`peerSubject?`/`free`, re-exported by
`Tls` via `public import Tls.Server`), available and not adopted. This
package's `Tls.lean` still drives `Tls.Session` for `tls://`, and
`WebSocketLeanin`/`TransportLeanin` drives the same session for `wss://`.
Available in sc-http-lean v0.36.0 and not adopted (deferred migrations): H2
non-retaining client streaming (#240, `TransportLeanin` client streaming with
`retainBody := false`), the adaptive HTTPS `.negotiate` ALPN backend (#241),
server-side TLS (#238, `packages/http-server-leanin`), the H1 streaming-sink
`Expect: 100-continue` policy (#242, `packages/http-server-leanin`) and
standalone HTTP/3 (#249, `packages/transport-quic`).

## The channel and its four carriers

`Nats.Transport.LeanIn.Channel` is the package's only socket value. An
`Endpoint` states where and how to connect; `Channel.connect` returns a
`Channel` only after that connection is established, and the connected value
carries bytes.

| endpoint | scheme | how it is established |
|---|---|---|
| `.tcp host port readSize` | `nats://` | one `LeanIn.Net.Tcp.PinnedClient`; no framing is added, every read is the carrier's chunk and every write is one whole buffer |
| `.tls host port config readSize` | `tls://` | validate the `Tls.Config` before any dial, connect TCP, read the server's plaintext `INFO` greeting with this package's `Tls.readPreface`, then upgrade that same handle with `Tls.start` using the effective server name |
| `.ws host port target readSize` | `ws://` | validate the origin-form `target` before any byte is written, then dial the owner-lane pinned carrier through `WebSocketLeanin.Client.connect` with no TLS stage and carry binary messages on that connection |
| `.wss host port config target readSize` | `wss://` | validate the target and the `Tls.Config` before any dial, then dial through the same pinned `WebSocketLeanin` client with the endpoint's `Config` as trust anchor and client identity, `Tls.Config.serverName` mapped to `TransportLeanin.Config.tlsServerName` while the URL authority, Upgrade `Host` and resolver input stay the endpoint host with no resolver mapping; TLS verification (chain, effective name, handshake) completes before any Upgrade byte is sent, then the Upgrade and session run inside the verified connection |

`readSize` defaults to `65536` on every endpoint. On a byte route it bounds one
public read — the carrier's cancelable read owns its own size and the channel
trims the result, holding the suffix for the next read; on a WebSocket route a
message payload is delivered whole and `readSize` does not bound the layer's
internal reads. `target` defaults to `/`.

### Client TLS configuration

`Endpoint.tls` and `Endpoint.wss` carry the same `Tls.Config`:

```lean
structure Config where
  caFile : Option System.FilePath := none
  clientCertFile : Option System.FilePath := none
  clientKeyFile : Option System.FilePath := none
  serverName : Option String := none
  insecureSkipVerify : Bool := false
```

`Config.validate` refuses an unusable shape before any connection, resolver call
or TLS byte, in fixed order: `insecureSkipVerify := true` →
`Tls.Error.insecureSkipVerify`; exactly one of `clientCertFile`/`clientKeyFile`
supplied → `Tls.Error.clientIdentityPair`; a `serverName` that is empty or
contains whitespace or a control character → `Tls.Error.invalidServerName`. The
refusal wording is `Tls.Error.message`'s: `the insecure-skip-verify switch is not
supported: the pinned TLS session always verifies the server certificate and
name`, `the TLS client certificate and private key must be supplied together`,
and `the TLS server-name override must not be empty or contain whitespace or
control characters`. `Channel.connect` validates before dialing a `.tls`/`.wss`
endpoint, `Connection.startOn` validates the endpoint before claiming the lane
or starting an episode (`ConnectionError.tls`), and `Tls.start`/`Tls.startOn`
validate before opening a session (the refused handle is closed with no TLS
byte). Malformed, unreadable or mismatched client files are left to `sc_tls`'s
existing typed setup refusals and their client-certificate/key/key-check
wording.

`caFile` stays an additional PEM anchor beside the platform store, with
OpenSSL's `SSL_CERT_FILE`/`SSL_CERT_DIR` override semantics unchanged.
`clientCertFile`/`clientKeyFile` are supplied as a pair and presented when the
peer asks for a client certificate. `Tls.Config.effectiveServerName host` is
`serverName.getD host`: direct TLS dials and reads the greeting on `host` and
verifies and sends SNI for the effective name. For `wss://`, `Tls.Config.serverName`
maps to `TransportLeanin.Config.tlsServerName` (sc-http-lean #248's adopted
server-name override), so TLS SNI, certificate verification and `tlsFacts`
use the effective name while the URL authority, Upgrade `Host` authority and
resolver input stay the endpoint host and port with no resolver mapping; the
default resolver stays. TLS failure wording names the effective server name,
including the host-name mismatch message.

Verification is mandatory. `insecureSkipVerify` defaults to `false`; setting it
`true` is refused typed before any connection or TLS byte because pinned
`sc_tls` v0.9.0 is fail-closed and exposes no verification-off hook
(sc-tls-lean #26 tracks the client verification-policy hook), and no
configuration path disables verification. `clientCertFile`, `clientKeyFile`
and `caFile` are read when a new `sc_tls` session is created: a new connection
or reconnect — and each `wss://` dial through `TransportLeanin` — observes
rotated files, while an established session keeps the identity it loaded until
closed; there is no in-place reload daemon. Observed facts are
`Tls.Facts { serverName, verified }` from `Channel.tlsFacts?` and
`Connection.tlsFacts?`: `some` with the effective server name and
`verified := true` for an attached `tls://`/`wss://` carrier, `none` for
`tcp://`/`ws://`, while no TLS carrier is attached (including during recovery),
and after the connection's terminal end; a reconnect replaces the value.
`verified = true` is derived from mandatory-verification `sc_tls` handshake
completion rather than an independently observed flag (`sc_tls` v0.9.0 exposes
no verified query; sc-tls-lean #27 tracks client negotiated TLS facts).

The adapter maps its configuration onto `WebSocketLeanin.Config` and its
`TransportLeanin.Config`: the carrier is always `clientKind := .pinned`;
`caFile`, `clientCertFile` and `clientKeyFile` come from the endpoint's
`Tls.Config` for `wss://` and are `none` for `ws://` (mapped to
`TransportLeanin.Config.caFile`, `tlsClientCertFile` and `tlsClientKeyFile`),
with `Tls.Config.serverName` mapped to `TransportLeanin.Config.tlsServerName`
(`none` for `ws://` or no override) while the URL authority, Upgrade `Host`
and resolver input stay the endpoint host; a `.wss`
configuration that `Tls.Config.validate` refuses surfaces as `ConnectError.tls`
before any dial; the message bound is
8 MiB (`maxMessageBytes := 8 * 1024 * 1024`); the fragment bound is 65,536
(`maxMessageFragments := 65536`); `connectTimeout` is the endpoint or
connection timeout passed in; and the W3 fields are `writeQueue` (default
`{}`), `outboundFragmentBytes` (`0`, one frame per message),
`maxOutboundMessageBytes` (`none`, unbounded; `some bound` refuses a larger
message typed non-fatal `.messageLimit` before an offer),
`socketWriteChunkBytes` (default `writeFrameBytes`, 1,048,576 octets; `0` falls
back) and `closeTimeout` (`none` by default, preserving the unbounded close
wait; a caller may set a bounded span such as `some 5000 ms`). The worker's
hooks, clock and stop token map onto `TransportLeanin.Controls`. The adapter
opens one client `SendMailbox` per connection, splits a view write and
`sendBinary` payload at the effective chunk bound
`min(socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte bound is
positive into distinct complete binary messages enqueued through
`SendMailbox.offer` (a `sendBinary` within the bound stays one message),
flushes before an offer that would exceed `writeQueue.maxQueuedMessages` or
`writeQueue.maxQueuedBytes` while tracking unflushed message count and payload
octets, completes a write/send/flush only after `flushMailbox`'s `writtenSeq`
covers the accepted entries, keeps one
`writeLock` across each whole `write`/`sendBinary`/`flush` operation and
`closeLock` then `writeLock` for close/abort, and makes no local frame pump.

The direct-TLS route follows the server's protocol order: the greeting is read
in plaintext on the accepted connection before the handshake, `Tls.start`
claims that same handle, and `read?` returns the exact greeting bytes — at most
`readSize` per call — before any TLS application byte. The preface is never
fed to TLS and never dropped. For `wss://` the TLS stage runs first and the
Upgrade request travels inside the verified session, so a peer the TLS stage
refuses never receives an Upgrade.

The public operations are:

- `connect : Endpoint → Option Nat → Task.EAsync Error Channel` — the option is
  an absolute monotonic-millisecond deadline for the direct-TLS plaintext
  preface; an expired preface closes the hidden TCP socket and reports the TLS
  layer's `.timeout`. A `.tls`/`.wss` `Tls.Config` refused by `Config.validate`
  returns `Error.tls` with the typed refusal before any dial. A `ws`/`wss`
  target that is not a valid origin-form path
  (for example `/bad%`, a malformed percent escape) is refused before any dial
  as `Error.websocket (.protocol …)`, opening no connection and sending no
  byte.
- `read? : Channel → Task.EAsync OperationError (Option ByteArray)` — the next
  chunk, one complete binary message payload on a WebSocket route (message-level
  receives in order; `readSize` never splits a message), or `none` at end of
  stream.
- `readCancelable? : Channel → Task.Task Unit → Option Std.Time.Millisecond.Offset →
  Task.EAsync OperationError (Option (Option ByteArray))` — outer `none` is the
  caller's stop, `some none` the end of stream, `some (some bytes)` data, and an
  expired deadline is the route's typed `.deadline`. On a byte route a stop or
  deadline consumes no byte; on a WebSocket route the message stays whole and a
  pending pong write stays with the layer.
- `write : Channel → ByteArray → Task.EAsync OperationError Unit` — one whole
  buffer. A plain or TLS route completes after the carrier accepted it; on a
  WebSocket route it runs on the layer's byte-stream view: an empty buffer sends
  no frame and completes without carrier work, a nonempty buffer is sent as
  consecutive complete masked binary messages of at most
  `WebSocket.writeFrameBytes` (1 MiB) in order and completes after the last one
  was accepted, and a write after the peer's close was observed or after the
  channel closed is refused with `.websocket (.transport .closed)`.
- `close : Channel → Task.EAsync OperationError Unit` — releases the
  connection. On a WebSocket route close first signals the channel stop so a
  parked view read wakes without consuming a byte, awaits that read's
  settlement, then runs the adapter's ordered close (stop any parked receive,
  await its settlement, then `Socket.close`); a second close after a successful
  one succeeds without closing again, so the peer observes one close exchange
  on every route.
- `tlsFacts? : Channel → Option Tls.Facts` — the negotiated facts the
  successful establishment recorded: `some { serverName := <effective server
  name>, verified := true }` for a verified `tls://` or `wss://` carrier and
  `none` for `tcp://` or `ws://`; no channel value exists for a failed
  establishment.

A pinned route belongs to the carrier loop that connected it. `Channel.connect`
must run on that loop, and every later read, write and close on the channel must
run there too: the pinned client binds at connect to the executor and worker
that ran it and refuses a step from any other carrier through
`LeanIn.Net.Error.io`, carrying the text
`PinnedClient: operation is not on its owning carrier`; the channel reports that
refusal unchanged, while a step on the owning carrier carries its bytes as on
any other route. A whole program under one `LeanIn.Runtime.run` call is on
that loop, and a channel that must outlive one call is opened under
`Runtime.withCarrierLoop` and used through `Runtime.runOn`. `Connection.startOn`
starts the calling worker's connection through the worker connection engine on
that worker's executor, so it carries the same pinned-lane precondition.

`Channel.Error` keeps establishment stages apart: `.connect` carries
`LeanIn.Net.Error`, `.tls` carries this package's `Tls.Error` (including the
three configuration refusals `insecureSkipVerify`, `clientIdentityPair` and
`invalidServerName` raised before any dial for `.tls`/`.wss`), and `.websocket`
carries `WebSocketError`. The adapter's `ConnectError` keeps the same three NATS
stages — TCP/DNS `.connect`, TLS verification/name/handshake `.tls` with the
existing wording (including the exact chain refusal), and Upgrade/protocol
`.websocket` — and maps the pinned `WebSocketLeanin.Error` and
`TransportLeanin.Error` causes onto them. `WebSocketError` keeps `.transport`
with the mapped `LeanIn.Net.Error` cause, `.protocol`, `.messageLimit`,
`.fragmentLimit`, `.busy` and `.releaseFailure`; a pinned
`WebSocketLeanin.Error.cleanupFailed` maps to `.releaseFailure` (or the
establishment error with the cleanup cause appended where no release-failure
wrapper applies). A read, write or close after establishment reports
`OperationError`, whose `.transport` carries the byte carrier's typed cause and
whose `.websocket` carries this package's `WebSocketError`, with its lower cause
still nested inside `.transport`. A text message on the binary route is refused
as non-fatal `.protocol` without delivering bytes, and the next receive
proceeds. No frozen message is parsed to recover a category.

Both `Channel.Error.websocket` and `OperationError.websocket` now carry this
package's `WebSocketError`, replacing the former `LeanIn.Net.WebSocket.Error`
payload. Callers matching that former type should match `WebSocketError`
instead; the outer `.websocket` category and typed protocol, transport, bounds,
busy and release-failure causes remain.

`Channel` also no longer re-exports `LeanIn.Net.Tcp` or `LeanIn.Runtime.Time`
(and LeanIn v0.18.0 no longer provides `LeanIn.Net.Tls` or
`LeanIn.Net.WebSocket`); downstream importers must import the modules they use
directly.

## Header blocks

`Nats.Headers` parses the `HMSG` header block into a `HeaderBlock` of an
optional status and ordered `key: value` pairs, and `HeaderBlock.encode` is the
canonical writer. The pure core module `Nats/Headers/Builder.lean` (exported by
`Nats.lean:17`) adds:

- `HeaderBlock.fromPairs : List (Nats.Wire.View × Nats.Wire.View) →
  Except Nats.Headers.HeaderError Nats.Headers.HeaderBlock` — validates every
  pair in order with the same rules and order as `HeaderBlock.encode` (an empty
  key is `.emptyKey`, a non-key byte in a key is `.invalidKey`, a non-value byte
  in a value is `.invalidValue`), and on success returns a statusless block at
  the given pairs with duplicates and declared order preserved and no wire bytes
  produced.
- `HeaderBlock.mergeFields (defaults call : HeaderBlock) : HeaderBlock` — keeps
  every default field whose key does not equal any call key byte for byte, in
  declared order with duplicates preserved, appends every call field in call
  order with duplicates included, and keeps the call block's status. The
  comparison is on exact view bytes: no trimming and no case folding.
- `Nats.Headers.mergeHeaders (defaults call : Option HeaderBlock) :
  Option HeaderBlock` — `none` with `none` stays `none`; a call block without
  defaults is kept; a default block without a call is dropped when it is empty
  and statusless and kept otherwise; two blocks are merged field-wise with the
  call's status kept.

The builder module is pure and performs no IO. The core suite carries 19 header
checks in `NatsTest/Client/Headers.lean`, five of them for the builder and merge
surface, inside the 816 registered `nats-test` checks.

## The connection, Client and Service handles

### The connection

`Connection` is the public worker-bound owner of a worker's one connection.
`Connection.startOn` starts it on the supplied
`LeanIn.Runtime.Executor` through the worker connection engine and returns the
public connection handle over it. `Connection.Config` holds the endpoint, an
optional credential, the signer, the request-inbox token, the connect deadline
and the reconnect policy fields:

```lean
structure Config where
  endpoint : Endpoint := .tcp "127.0.0.1" 4222
  seeds : List Endpoint := []
  credential : Option Nats.Connection.Credential := none
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  inboxId : String := "transport"
  connectTimeoutMs : Nat := 5000
  allowReconnect : Bool := true
  retryOnFailedConnect : Bool := false
  maxReconnect : Int := 60
  reconnectWaitMs : Nat := 2000
  reconnectJitterMs : Nat := 100
  reconnectJitterTlsMs : Nat := 1000
  reconnectBufferBytes : Nat := 8 * 1024 * 1024
```

The endpoint is the channel's own value, so host, port, read size and the TLS
configuration (`caFile`, `clientCertFile`, `clientKeyFile`, `serverName`,
`insecureSkipVerify`) are stated once. There is no URL parser and no second copy
of those fields. `seeds` adds further seed routes after `endpoint`: the effective
seeds are `endpoint :: seeds`, deduplicated by host:port with the first
configured `Endpoint` shape kept.

**The server pool and failover.** The pool holds the configured seeds and the
latest advertised `INFO.connect_urls` list. An advertised `host:port` parses to an
`Address` and resolves to an `Endpoint` derived from the advertising route's
scheme, TLS configuration, target and read size; an address matching a configured
seed keeps that seed's `Endpoint` shape, and an invalid advertised entry is
skipped. The greeting, every later or asynchronous `INFO`, and a replacement
greeting update the pool (and publish it) before a flush waiter settles; a later
`INFO` omitting `connect_urls` keeps the last advertised list, while a replacement
greeting without `connect_urls` falls back to the advertised membership being
empty (the seeds stay known). `Connection.serverPool` returns the known endpoints
in selection order — latest advertised entries first, configured seeds appended
as fallback, deduplicated by host:port — initialized from the configured seeds and
retained after a carrier loss and after the terminal end.
`Connection.currentEndpoint?` returns the attached carrier's endpoint: `some`
after the initial establishment and after a replacement carrier attaches, and
`none` before attach, while reconnecting between carriers, after a failed attempt
and after the terminal end. The initial attempt dials the first effective seed
(`endpoint`); a retry-eligible initial failure selects the next configured seed;
an established carrier or peer loss selects the cyclic next known server,
preferring a different server when one exists; and each failed replacement
attempt selects the next known server before its retry delay. Selection runs under
the unchanged `Nats.Client.Recovery` budget and delay policy. A caller's
`Connection.close` and `Connection.drain` are terminal requests: no replacement
is dialed, `currentEndpoint?` becomes `none`, and `serverPool` remains readable;
the server- or peer-initiated loss is the recovery case.

`Connection.startOn` validates a `.tls`/`.wss` endpoint's `Tls.Config` before
claiming the lane or starting an episode, returning `ConnectionError.tls` with
the typed refusal. It then reads the server's `INFO`, feeds it to the session,
writes the `CONNECT` the session produced, and then issues one connection
flush: the `PING` follows `CONNECT` on the same socket and the server's `PONG`
proves it parsed the handshake. A successful start means the peer answered,
not merely that the socket took bytes. A plain `tcp://` or `ws://` connection
whose server's `INFO` sets `tls_required` is refused on the unchanged core path
as `ConnectionError.handshake .tlsRequired` (`the server requires TLS, but the
endpoint did not establish it`) with no `CONNECT` written; the `tls-required`
selector keeps that refusal contract live. The greeting wait is bounded by
`connectTimeoutMs`; a listener that accepts and never speaks is closed rather
than left half-open.
The calling step must run on a worker lane of the supplied executor; worker
selection uses the public machine-awaitable `Task.Async.currentOwnerLane?`
accessor directly (no shim). An unbound context fails with
`ConnectionError.workerUnbound`, a handle used from another worker is refused
with `ConnectionError.wrongWorker`, and a worker with a live connection refuses
a second start with `ConnectionError.connectionExists`. The live connection is
registered in the program-owned registry until its terminal result latches.

Once the handshake completes, the worker connection engine owns the live
connection: the session state, mailboxes, pending request/reply and flush
waiters, fetch counter, recoverable events, reconnect state, drain, terminal
latch and offline publish buffer live in that engine
(`NatsTransport/LeanIn/Dispatch.lean`), and every public operation forwards to
it. Its `tcp://` and `tls://` connection episodes run their long-lived
`Runtime.connectPinned` body as the compiled `PinnedConn`-carried
`async def` `connectionBody` machine with a spawned compiled `connectionReader`,
awaiting `PinnedConn.recvAsync` and `PinnedConn.sendAsync` through the
machine-awaitable forms, with direct TLS over `Tls.Stream.transport` and the
direct-TLS preface read by `Tls.readPrefaceOn` over the episode's bridge. Its
`ws://` and `wss://` episodes instead spawn the compiled non-`PinnedConn`
`wsConnectionBody` owner machine and `wsConnectionReader` reader on the worker
lane through `Task.Async.spawn` from `runEpisode`, capture a `DispatchRoute` for
their awaits, and dial the pinned `WebSocketLeanin` connection through
`setupWebSocketChannel` (no `Runtime.connectPinned` body for `ws`/`wss`, no
bridge or stream-transport injection and no second connection). The `ws`/`wss`
channel reads on the adapter's Socket-pattern view (`WebSocket.readWith?`) and
writes through the same view; `setupEpisodeChannel` handles only `tcp`/`tls` and
refuses a WebSocket endpoint. The `ws` reader is spawned before the greeting
wait and stays parked in the view read while connected, so a server WebSocket
ping is answered on an active receive; each replacement episode spawns its own
reader. On teardown a failed establishment or redial uses `Channel.abort` /
`WebSocket.abort` (direct carrier release without a WebSocket Close handshake),
while a normal exit uses ordered `Channel.close` / `WebSocket.close`. The
worker-lane pairing for the `ws`/`wss` machines is pinned at the
`Task.Async.spawn` call form and `DispatchRoute.capture` route, not at LeanIn's
internal scheduler. Local dispatch runs as compiled `async def` machines, and
the outer retry loop consumes the typed `PinnedBodyExit` `.done`/`.lost` outcome
per episode and re-dials on a loss. A write is written whole before that
transition's next effect, and no second writer can appear between them.
Deliveries go to the mailbox of the sid
they name; session reports go to one event mailbox; both are unbounded FIFOs.
A program-owned table keyed by the calling step's worker lane stores the
worker's live connection handle and selects it for client operations that
resolve through the current lane: `submitCommand` and `verifyLane` run the
table-backed `ensureLane` check before the operation proceeds. An unbound
context fails with `ConnectionError.workerUnbound`, a handle used from another
worker is refused with `ConnectionError.wrongWorker`, and a worker with a live
connection refuses a second start with `ConnectionError.connectionExists`.
Subscription `next`/`tryNext` and pull take/ack check the calling lane against
the subscription or registration's owning lane through `requireLane`, refusing
an unbound or foreign context with the typed worker errors.
`Connection.nextReconnectEvent?` is a lane-free observation read of the latest
event slot.

An established carrier's read or write failure is a loss, not an end. The
worker connection engine records the cause, resets only the connection-local
state through `Nats.Client.Session.onLoss`, and asks the shared
`Nats.Client.Recovery` policy whether the loss is retried, which attempt comes
next, how long its wait may take, whether a pending publish still fits the
offline writer, and in what order a replacement replays retained state. A retry
on the same worker lane waits the fixed wait plus a jitter sample — the `tls`
bound on the direct-TLS and `wss://` carriers — dials the selected pool endpoint
(the next known server after the lost or failed one, or the first seed initially),
answers the replacement's `INFO` and updates the pool from it, replays the retained
subscriptions, then writes the publications accepted while offline, then
re-arms the flushes the caller queued — the replay order the shared
`Nats.Client.Recovery` policy states. This package keeps the dialling, timers,
LeanIn task scheduling, I/O and carrier error mapping.

Not every end is a loss. A parser refusal of a malformed frame remainder, a
WebSocket protocol/text/bounds refusal, a greeting that demands a credential none
was supplied for (`.handshake .authRequired`), a command refusal, and a failed
caller effect stay terminal. An observed WebSocket peer Close or an abrupt
carrier end without a peer Close is ordinary end of stream on the view and is
classified as a carrier loss by the NATS reconnect policy, not as a protocol
failure; malformed frames, text refusals and message/fragment bounds stay typed
`.protocol` failures. A caller's `Connection.close` or `Connection.drain` is a
deliberate terminal request and never fails over to another known server: it
leaves `currentEndpoint?` as `none` and retains `serverPool`, while server or
peer loss follows the recovery policy and pool selection above. Other initial
establishment/greeting failures are
retry-eligible when `Connection.Config.retryOnFailedConnect := true`. A drain
asked for while reconnecting ends the connection with
`ConnectionError.reconnecting` rather than a completed drain,
`Connection.Config.allowReconnect := false` reports the loss's own cause, and
an exhausted budget reports `ConnectionError.noServers` with the attempt count.
The lifecycle is reported apart from `nextEvent`:
`Connection.nextReconnectEvent?` pops at most one latest `ReconnectEvent` —
`.reconnecting attempt cause`, `.reconnected`, or the terminal
`.closed cause attempts` — and unread events coalesce into that slot instead of
stalling retries. `retryOnFailedConnect` defaults false, so an ordinary
`startOn` reports a failed first attempt; when it is true, a retry-eligible
failure returns a live connection that reports attempt one and retries to a
successful initial session. `Connection.Config.reconnectBufferBytes` is a
pre-append threshold of 8 MiB of serialized wire bytes by default, so an
admitted command is appended whole. Advertised `connect_urls` are client TCP
listener addresses and `ws_connect_urls` is not parsed, so a `ws`/`wss` route
that dials an advertised address with the advertising route's shape may fail
behind a ws/wss-only ingress or a distinct WS port and then fall through the
known pool and seeds.

`ConnectionError` names the layer that failed: `.connect`, `.connectTimeout`,
`.tls`, `.handshake`, `.command`, `.transport`, `.protocol`, `.peerClosed` and
`.flushTimeout`, each carrying the lower typed value where one exists, plus the
reconnect causes `.noServers`, `.reconnecting`, `.flushConnectionClosed` and
`.reconnectBufferExceeded`, the worker refusals `.workerUnbound`,
`.wrongWorker` and `.connectionExists`, and `.handleClosed` for an operation on
a closed client or service handle whose connection remains open.
`ConnectionError.cleanupFailed primary failures` carries the primary typed
failure first and appends the cleanup failures collected after a setup error.
`.fetchRequest` reports a pull refused before anything was sent — a stream or
consumer name that is not a single subject token, or a request the encoder will
not write. `.unsupportedScheme` is declared at `Connection.lean:80` and matched
by `ConnectionError.message` (`Connection.lean:127`, whose text says the client
connects `tcp`, `tls`, `ws` and `wss` endpoints); the connection accepts all
four `Endpoint` constructors and parses no URL, and the service routes serve
all four carriers without constructing it.

The connection's public operations are:

- `Connection.startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)
  (config : Connection.Config := {})
  (greetingClockOverride : Option LeanIn.Runtime.Clock := none)` — starts the
  calling worker's one connection on the supplied worker executor and returns
  the `Connection` handle.
- `Connection.config connection` — the configuration the connection was built
  from, read-only and lane-free.
- `Connection.serverPool connection` — the known server endpoints in selection
  order (latest advertised `INFO.connect_urls` first, configured seeds appended as
  fallback, deduplicated by host:port), read-only and lane-free; initialized from
  the configured seeds and retained after a loss and after the terminal end.
- `Connection.currentEndpoint? connection` — the attached carrier's endpoint,
  read-only and lane-free: `some` after an initial or replacement attach, `none`
  before attach, while reconnecting, after a failed attempt and after the terminal
  end.
- `Connection.verifyWorker connection` — verifies that the calling step runs on
  the connection's owning worker lane, refusing `.workerUnbound` or
  `.wrongWorker`.
- `Connection.flush connection (timeoutMs : Nat := 5000)` — absorbs the
  connection's numbered flush into the session and completes only when its own
  `PONG` arrives; an expired deadline is `.flushTimeout` while the core's id
  stays pending.
- `Connection.drain connection (timeoutMs : Nat := 5000)` — enters the
  session's `draining` phase, waits for pending requests and its own flush, or
  closes cleanly at the drain deadline.
- `Connection.close connection` — abrupt: settles pending requests as `.closed`,
  hands over the queued prefix, ends that worker connection and its
  registrations and releases the connection; no drain `PING` is sent.
- `Connection.nextEvent connection` — the next recoverable session event, or
  `none` once the connection ended and the queued events were taken.
- `Connection.nextReconnectEvent? connection` — the latest connection-lifecycle
  observation, lane-free, or `none` once that stream is closed.
  `ReconnectStatus` is `.reconnecting attempt cause`, `.reconnected` or the
  terminal `.closed cause attempts`, and `ReconnectEvent` also carries how many
  unread events it coalesced. It is separate from `nextEvent`, so a caller that
  reads no lifecycle event does not stall retries.
- `Connection.tlsFacts? connection` — the attached carrier's negotiated TLS
  facts, read-only and lane-free: `some { serverName := <effective server
  name>, verified := true }` after a verified `tls://` or `wss://` carrier is
  attached, `none` for `tcp://` and `ws://`, while no TLS carrier is attached
  (including during recovery), and after the terminal end; a reconnect replaces
  the value with the replacement carrier's facts.
- `Connection.waitClosedDetailed connection` — the latched terminal cause,
  replayed to every later caller; `none` is a clean end.
- `Connection.onTerminal connection (hook : IO Unit)` — registers a callback to
  run once the connection's terminal result is latched, or immediately if it is
  already latched; synchronous and lane-free.
- `Connection.closeAll : LeanIn.Task.EAsync ConnectionError Unit` — closes every
  live connection in the program registry abruptly.
- `Connection.drainAll (timeoutMs : Nat := 5000) :
  LeanIn.Task.EAsync ConnectionError Unit` — drains every live connection in the
  program registry with the supplied timeout.

Every live connection started through `Connection.startOn` or a
`Connection.Testing` start is registered in a private program-owned registry
until its terminal result latches. `Connection.closeAll` and
`Connection.drainAll` snapshot the live entries, schedule each connection's
close or drain on the executor and worker lane that owns it, await every
scheduled task, ignore refusals that mean the connection had already ended, and
return the first other failure after every entry was attempted; an empty
registry succeeds.

`Connection.Testing.startWithFetchClock {cap : Nat}
(e : LeanIn.Runtime.Executor cap) (config : Connection.Config)
(fetchClock : LeanIn.Runtime.Clock)` and
`Connection.Testing.startWithRecoveryClock {cap : Nat}
(e : LeanIn.Runtime.Executor cap) (config : Connection.Config)
(recoveryClock : Connection.Testing.RecoveryClock)` are test-only seams that
install a fetch clock or a recovery clock (`nowMs`, `sleep`, `jitterBelow`, with
`RecoveryClock.ofClock` deriving one from a `LeanIn.Runtime.Clock`). Neither is
a second production configuration: `Connection.startOn` takes the worker
executor and an optional greeting-clock override, with no fetch or recovery
clock.

### The client handle

`Connection.client (connection : Connection) (config : Client.Config := {}) :
LeanIn.Task.EAsync ConnectionError Client` creates a cheap, short-lived,
worker-bound `Client` handle over the connection with the supplied immutable
defaults. The call checks the calling worker lane — refusing `.workerUnbound`
or `.wrongWorker` — allocates only handle state and issues no network or engine
command. Two handles over one connection keep independent defaults and
independent close state. `Client.Config` is:

```lean
structure Config where
  defaultHeaders : Nats.Headers.HeaderBlock := {}
  defaultRequestTimeoutMs : Nat := 5000
  defaultSubscriptionOptions : Nats.Options := {}
  subjectPrefix : Option String := none
  apiPrefix : Nats.JetStream.ApiPrefix := .default
```

Each default layers under a call on that handle: `defaultHeaders` is merged
under each publish and request header block by exact key bytes through
`Nats.Headers.mergeHeaders`, so a call entry wins, surviving defaults keep their
declared order and duplicates are preserved, and an empty statusless default
with no call headers yields no header block; `defaultRequestTimeoutMs` is used
when `Client.request` passes no timeout and `defaultSubscriptionOptions` when
`Client.subscribe` or `Client.registerHandler` passes no options;
`subjectPrefix`, when nonempty, turns application subject `s` into
`prefix ++ "." ++ s` for publish, request, subscribe and registerHandler.
`apiPrefix` is the JetStream API root that protocol requests such as `fetch`
address (`$JS.API` by default, or a domain/custom prefix from
`Nats.JetStream.ApiPrefix`); the application `subjectPrefix` is never applied
to JetStream protocol subjects, and a configured `apiPrefix` changes only the
JetStream API/fetch request root, leaving payloads and data/ACK subjects
unchanged and keeping the default `$JS.API...` request subjects byte-identical.
`Runtime.Pull` and the service binding's pull mode call `Client.fetch` and
inherit that handle prefix, while push delivery and raw ACK reply subjects are
unchanged. `Nats.JetStream.ApiPrefix` builds `$JS.<domain>.API` with
`ofDomain?` (one subject token; reserved server names are a server refusal) and
accepts any dotted-token imported/remapped root with `ofPrefix?`. The live
domain and prefix scenarios are the JetStream examples' runs against
`nats-server` v2.15.3: the explicit-accounts case is static configuration only
(no operator/JWT/resolver plane), a domain-configured server also accepts
`$JS.API` on its default account so the contracts bind the observed configured
wire subjects with same-run default-prefix controls, and observed domain ACK
replies parsed as the 9-token v1 `$JS.ACK...` form so no domain-token ACK
shape is claimed.

Every handle operation verifies the calling lane against the connection and the
handle's open state: `.wrongWorker` refuses a foreign worker, `.workerUnbound`
an unbound context, and `.handleClosed` a closed handle while the connection
remains open. The handle's public operations are:

- `Client.config client` and `Client.connection client` — read-only, lane-free
  reads of the handle's defaults and connection.
- `Client.publish client subject payload
  (headers : Option Nats.Headers.HeaderBlock := none)` — applies the prefix and
  default-header merge, then emits a `PUB` when the effective `headers` is
  `none` and an `HPUB` when it is `some`, preserving the transition's effect
  order.
- `Client.request client subject payload (timeoutMs : Option Nat := none)
  (headers : Option Nats.Headers.HeaderBlock := none)` — applies the prefix,
  default timeout when `timeoutMs` is `none` and default-header merge; allocates
  a request inbox and handle and returns the core's `Nats.RequestResult`: an
  answer, `.timeout`, `.noResponders`, or `.closed` with the close's cause.
- `Client.subscribe client subject (options : Option Nats.Options := none)
  (queueGroup : Option String := none)` — applies the prefix and default
  options when `options` is `none`; returns a `Subscription` tracked by the
  handle. `queueGroup` names the queue group the session writes beside the
  subject in `SUB`; `none` is an ordinary subscription. A group that is not one
  subject token is refused with the session's typed `queueGroup` cause before
  any effect exists; subscriptions with the same subject and group share that
  subject's deliveries, so a message reaches one of them rather than each.
- `Client.unsubscribe client subscription` — sends `UNSUB`, removes the sid
  from delivery routing and from the handle's tracked list, and ends that
  subscription's mailbox after its queued prefix.
- `Client.fetch client stream consumer
  (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000)` —
  one-shot JetStream pull: publishes the consumer-next request on
  `apiPrefix.subject "CONSUMER.MSG.NEXT.<stream>.<consumer>"` (the default
  `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>`, or the configured domain or
  custom prefix), with its reply on one `FETCH.<inboxId>.<counter>` inbox that
  the application `subjectPrefix` does not prefix, returns the bounded
  `Nats.JetStream.Fetch.Batch` with the status that ended it, and withdraws the
  inbox on every completion, refusal and deadline path. A deadline keeps the
  partial prefix; an inbox this open client refuses to withdraw is returned as
  that refusal rather than the batch.
- `Client.collect client subject payload (timeoutMs : Nat := 5000)
  (stopOnEmpty : Bool := false)` — one bounded broadcast collection: applies
  the application `subjectPrefix` to `subject` and publishes it with a reply
  inbox in the handle's own `COLLECT.<inboxId>.<counter>` namespace (never
  prefixed, distinct from the `INBOX.` request and `FETCH.` namespaces), then
  returns every message delivered to that inbox in arrival order until
  `timeoutMs` elapses on the client's fetch clock, or — when `stopOnEmpty` is
  set — until the first empty-payload message, returned as the last entry. The
  deadline drains messages already handed over; idle receive sleeps in bounded
  quanta on the same clock and blocks no carrier step. The inbox is subscribed
  before publication and withdrawn on every completion, refusal and deadline
  path; a withdrawn-inbox refusal is returned as that failure rather than as
  the replies, and a client that ends under the collect reports its terminal
  cause. `Connection.Internal.collect` forwards the same command to the worker
  engine on the worker lane. The request and fetch paths are unchanged.
- `Client.registerHandler client subject
  (handler : WorkerEngine.HandlerCallback) (queueGroup : Option String := none)
  (options : Option Nats.Options := none)` and `Client.unregisterHandler client
  (registration : WorkerEngine.HandlerRegistration)` — the low-level durable
  registration surface, now tracked by the handle; registration applies the
  prefix and default options and returns the `WorkerEngine.HandlerRegistration`.
- `Client.close client` — owning lane only; marks the handle closed, resolves
  its close latch so every in-flight operation settles with `.handleClosed`,
  withdraws each subscription and durable registration the handle tracked, and
  returns the first other withdrawal failure after every withdrawal was
  attempted; refusals that only mean the connection had already ended are
  ignored, while any other refusal keeps its resource tracked on the closed
  handle so a later owning-lane close retries it and reports a refusal that
  persists. It never closes or drains the connection; a second close on the
  owning lane succeeds once nothing remains tracked, and a foreign-worker close
  is refused before any state changes.

`Subscription` is an opaque type built from a sealed private spec; only
`Client.subscribe` constructs one. It exposes `Subscription.subject` (the
effective subscribed subject with any prefix applied), `Subscription.sid`,
`Subscription.next : Subscription → LeanIn.Task.EAsync ConnectionError
(Option Nats.Msg)` and `Subscription.tryNext : Subscription →
LeanIn.Task.EAsync ConnectionError TryNextResult`, where `TryNextResult` is
`.message message`, `.empty` (open, nothing queued now) or `.ended`. Deliveries
already handed over stay takeable in order before the end after `unsubscribe`,
handle close or connection end, and a parked `next` wakes on the end.

### The service handle

`Connection.service (connection : Connection)
(config : Service.Config := {}) : LeanIn.Task.EAsync ConnectionError Service`
creates a cheap, short-lived, worker-bound `Service` handle over the
connection. The call checks the calling worker lane — refusing `.workerUnbound`
or `.wrongWorker` — constructs the handle's internal `Client` handle with
`config.clientDefaults`, allocates only handle state and issues no network or
engine command. `Service.Config` is:

```lean
structure Config where
  clientDefaults : Client.Config := {}
  subscriptionOptions : Nats.Options := {}
  queueGroup : Option String := none
```

Defaults are immutable per handle; two service handles over one connection keep
independent defaults, routes and close state. `Service.config` and
`Service.client` are lane-free read-only observations of the handle's
configuration and its internal `Client` handle; `Responder.client` returns that
same internal `Client` handle, whose defaults apply to the service's
handler-side outbound operations.

The five service entry points are below. Each takes the `Service` handle,
checks the calling lane and handle open state before registering, uses the
handle's `subscriptionOptions` for its durable registrations and the handle's
`queueGroup` default for the no-group routes (the grouped routes use their
explicit `queueGroup` argument instead), and returns a sealed `Responder`
exposing `Responder.client`, `Responder.drain` and `Responder.nextFault`.
Queued `respondWithPublish` publications carry the service handle's client
defaults: a nonempty `subjectPrefix` prefixes the side-publication subject, and
the default header block is merged over no call headers by exact byte name
(empty statusless defaults yield no header block); answer publications keep
their core-session answer block and unprefixed reply subject. Route
registrations use that same internal `Client` handle, so a nonempty
`subjectPrefix` also prefixes each route's registered subject, including a
wildcard pattern, and admission matches the effective prefixed pattern against
the prefixed delivered subject: the core service's exact handler keys or
wildcard patterns name those effective prefixed subjects. The five routes
serve all four endpoints — `tcp://`, `tls://`, `ws://` and `wss://` — through
the worker connection engine and its socket view. The connection supplies the endpoint, TLS
trust configuration, credential, signer, inbox id, reconnect policy and
timeouts from `Connection.Config`; the responder's subscriptions and
publications live on that service handle's worker connection.

`Service.drain` and `Service.close` both run on the owning worker lane, refuse
an unbound, foreign-worker or closed handle with `.workerUnbound`,
`.wrongWorker` or `.handleClosed` before changing state, seal new starts and
route admission, and leave the `Connection` serving. `Service.drain` waits
every accepted entry's handler, publication and completion units and the fault
fence, closes each route's fault queue after the fence, withdraws the handle's
registrations and closes its internal `Client` handle; a second drain or any
start after it is refused with `.handleClosed`. `Service.close` abruptly
retires live accepted entries, settles their outstanding units, closes each
route's fault queue after its fault fence, withdraws the registrations and
closes its internal `Client` handle; a repeated owning-lane `Service.close`
succeeds. Closing a route's fault queue ends it after any already queued
faults: a parked `Responder.nextFault` read on an empty queue resolves to
`none`, and a drained or empty queue's later read returns `none`. After
either, starting a route on the closed service handle returns
`.handleClosed`. An abrupt `Connection.close` ends the
connection's registrations and retires the service's live entries through the
connection's terminal hook; a later `Responder.drain` returns without waiting
for a held handler.

`Connection`, `Client`, `Service`, `Subscription` and `Responder` are abstract
types built from private specs: `Connection.startOn` and its test-only clock
seams construct a `Connection`; `Connection.client`, `Connection.service`,
`Client.subscribe` and the service entry points construct the other types. A
caller cannot build them, reach the connection state, delivery queues or
terminal cells, or fabricate a sid. The sealed `Subscription` exposes subject,
sid and take operations; the sealed `Responder` exposes only `Responder.client`,
`Responder.drain` and `Responder.nextFault`.

A terminal end is latched once: the first typed cause is recorded, pending
requests and flushes settle, the mailboxes end, and the connection is released.
Later cleanup never replaces the recorded cause, and other public commands after
that end are refused with the session's typed phase refusal before they write; a
later `Connection.close` replays a stored release failure instead.

A caller runs the program with `LeanIn.Runtime.run` on an executor it created
and passes that executor to `Connection.startOn`; this package owns no executor.
Every public connection, client and service operation that submits a command or
reads delivered work on the worker connection returns `LeanIn.Task.EAsync` on
the typed `ConnectionError` channel and checks the owning worker lane. The
synchronous lane-free observations are `Connection.config`,
`Connection.onTerminal : Connection → (IO Unit) → IO Unit` and
`Connection.nextReconnectEvent? : Connection → IO (Option ReconnectEvent)`,
plus the pure reads `Client.config`, `Client.connection`, `Service.config`,
`Service.client` and `Subscription.subject`/`sid`; other surfaces, such as the
dispatch `Handoff` operations, expose their own `BaseIO`/`IO` signatures and
synchronous accessors.

## Service runtime, the dispatch facade and machine handlers

A service route registers on a `Service` handle's worker connection and returns
a sealed `Responder` whose public surface is `Responder.client`,
`Responder.drain` and `Responder.nextFault`. The route takes the `Service`
handle created by `Connection.service`; `Responder.client` returns the service
handle's internal `Client` handle, whose `clientDefaults` apply to the service's
handler-side outbound operations, and the responder's subscriptions and answer
publications live on the service handle's worker connection, not on a separate
episode connection. Each route checks that the calling lane owns the service
handle, registers its durable subscriptions with
the service handle's `subscriptionOptions` and queue-group default, and flushes
them before returning, so a caller that already holds a started connection finds
the interest at the broker. No route dials a connection, starts an executor or
carrier loop, or creates a handler pool. The service handle's registrations and
publications share the worker connection, so an abrupt `Connection.close` ends
them: the connection's terminal hook retires every live accepted entry and
settles its outstanding unit, the fault queue closes once the fault fence
settles, and a later `Responder.drain` returns without waiting for a held
handler; a handler that finishes after the connection ended finds its entry no
longer live and writes no answer. Per-worker topology: each worker calls the
route for its own connection; queue-group registrations share one NATS queue
group and the server picks one worker per message; separate no-group or
wildcard registrations receive every message (fan-out); and an ordered or
stateful service is registered only on one worker's connection. A stopped worker
closes its connection while the remaining workers keep serving. Because a
LeanIn connection negotiates `echo:false` with a protocol-1 server, a caller
must request on a different connection (and the service contracts start
responder and caller on distinct workers).

**The dispatch facade.** `Nats.Transport.LeanIn.Dispatch.start {cap : Nat}
(e : LeanIn.Runtime.Executor cap) (config : Config) : LeanIn.Task.EAsync Error
Episode` (and `startWithHooks`) ensures the supplied executor's worker's one
connection through the worker connection engine and returns an opaque `Episode`
handle over it. Every operation on the handle — subscription registration,
pull take and acknowledge, unsubscribe, observation, publish, return
publication and completion, flush, close and terminal wait — is forwarded to
that engine on the connection's worker. An operation from the wrong worker or
with no worker-lane identity is refused by the engine, and a worker that
already owns a live connection refuses a second start. The engine owns one
connection per worker. For `tcp://` and `tls://` the episode runs the
compiled `PinnedConn`-carried `connectionBody` and spawned `connectionReader`
machines over `Runtime.connectPinned`, awaiting `PinnedConn.recvAsync` and
`PinnedConn.sendAsync` through the machine-awaitable forms, with direct TLS over
`Tls.Stream.transport`; `setupEpisodeChannel` handles those two schemes and
refuses a WebSocket endpoint. For `ws://` and `wss://` the episode runs the
compiled non-`PinnedConn` `wsConnectionBody` owner and `wsConnectionReader`
reader spawned on the worker lane via `Task.Async.spawn` from `runEpisode`,
with `DispatchRoute` awaits and a pinned `WebSocketLeanin` dial through
`setupWebSocketChannel` (`WebSocket.connect wsConfig setup.hooks setup.clock
wireStop`), with no `Runtime.connectPinned` body and no second connection. The
ws/wss channel reads on the adapter view (`WebSocket.readWith?`) and writes
through that view; `Channel.abort` releases a failed or redialled episode
without a WebSocket Close handshake and `Channel.close` runs the ordered close
on normal exit. The engine also holds the session state, pending request/reply
state, subscription queues and reconnect through the typed `PinnedBodyExit`
exit; there is no separate per-episode `ByteTransport`, hand-written owner
loop, subscription home pool or cross-lane return/control handoff machinery,
and no hand-built writer child (`bridgeWriter`, `WriterQueue`, `BridgeCommand`)
or custom owner-route awaitable (`ownerIO`, `PinnedConn.awaitLeaf`). Local
dispatch — handler dispatch and publications, fetch receive and drain, pull
drain and pump, the effect walk, establishment, replacement replay and
`finishOwner` — runs as compiled `async def` machines. The spawned compiled
reader feeds read outcomes to `Session.feed` in arrival order; a transport loss
or a protocol/feed failure ends the episode and the outer retry loop consumes
the typed `PinnedBodyExit` `.done`/`.lost` outcome and re-dials per episode.

**The bounded handoff surface.** The retained public opaque
`Nats.Transport.LeanIn.Dispatch.Handoff (α γ : Type)` is a bounded data/control
handoff over `LeanIn.Runtime.LaneHandoff.Mpsc` with operations `new`,
`attachOwner`, `tryOffer`, `offer`, `tryOfferControl`, `offerControl`,
`awaitOwner`, `takeDataBatch`, `takeControl`, `settleInFlight`, `sealData`,
`sealControl`, `finish`, `drainSettled`, `destroy`, `phase`, `dataCount`,
`controlCount` and `inFlight`. Its representation is private, and its owner wake
route is strict: `attachOwner` accepts only a target carrying an owner push,
refuses a duplicate attach or a missing route, and never stores or invokes a
shared fallback; `awaitOwner` reports `.work`, `.sealed` or `.closed`. A take
charges the taken data batch or control item to the in-flight count until
`settleInFlight` accounts for it; sealing a cut refuses later offers on that
cut as `.closed` while accepted items remain drainable; `drainSettled` holds
only when both cuts are sealed and the data, control and in-flight counts are
all zero, and `destroy` closes admission, releases residual ready payloads and
settles parked producers as `.closed`. The worker connection engine does not
route its episode work through per-episode control/return handoffs or
subscription homes; the facade forwards operations to the engine directly.

The generic subscription surfaces on an episode are:

```lean
Episode.subscribeWithHandler (episode : Episode) (subject : String)
  (handler : DeliveryHandler) (affinity : SubscriptionAffinity := .bound)
  (queueGroup : Option String := none) (options : Nats.Options := {}) :
  LeanIn.Task.EAsync Error String
Episode.subscribePull (episode : Episode) (subject : String)
  (queueGroup : Option String := none) (options : Nats.Options := {}) :
  LeanIn.Task.EAsync Error PullSubscription
PullSubscription.take (subscription : PullSubscription) :
  LeanIn.Task.EAsync Error (Option Nats.Msg)
PullSubscription.ack (subscription : PullSubscription) :
  LeanIn.Task.EAsync Error Unit
Episode.observeSubscription (episode : Episode) (sid : String) :
  LeanIn.Task.EAsync Error (Option SubscriptionObservation)
```

`SubscriptionAffinity` is `.bound` (the default) or `.shared`; both deliver the
handler on the connection's worker as a non-blocking task child, one in-flight
delivery per subscription in subscription order. A parked handler yields the
worker; a synchronously blocking handler occupies its own worker and that
worker's other work while another worker's connection continues.
`subscribePull` registers a caller-owned pull subscription on the worker's
session: the caller's first `take` announces readiness and parks until one head
is available, and `ack` releases the subscription for its next queued head.
`take` and `ack` are worker-bound: an unbound calling context fails with
`Error.workerUnbound` and a caller on another worker is refused with
`Error.wrongWorker` before the mailbox or subscription state is touched.
Unsubscribe and episode teardown seal admission so an already accepted message
remains readable by `take` before a later `take` reports `none`. `options` is
the subscribe-time `Nats.Options` queue policy carried to the core session's
interest and applied by the core `Queue.receive`: capacity and byte-cap drops
are counted by the core `dropped` counter with its edge-triggered
`slowConsumer` reports, and the core subscription queue is the only FIFO/drop
store. `block` is a compatibility policy only (one pending message outside the
queue, later arrivals counted as drops), not per-subscription backpressure, and
whole-connection read withholding is not offered by this transport. Handler
results travel through the connection's ordered publication and completion
path: queued publications are written in order before the core completion
transition, answer publications after it, and one handler or publication
failure is reported once. A handler computation that fails (on its first step
or after an await) reports one typed fault scoped to its subscription; the
subscription keeps serving (keep-serving, not unsubscribed) while siblings and
the connection continue. Pull `take`/`ack` failures are reported on their typed
error channel to the caller's computation.

`Episode.observeSubscription` returns a read-only snapshot on the connection's
worker: `SubscriptionObservation` has fields `sid`, `queued`, `blocked`,
`received`, `delivered`, `dropped`, `slowConsumer`, `slowConsumerReports`,
`inFlight`, `faults` and `lastFault : Option SubscriptionFault`, where
`SubscriptionFault` has `sid` and `message`. A handler failure is scoped to its
subscription as one of these faults, a pull registration reports its in-flight
bit, and observation changes no runtime decision. The retired bound-worker
cleanup-fault ledger and its `Episode.takeWorkerCleanupFaults` accessor are not
part of the facade; `Episode.waitClosed` reports the connection's terminal
typed cause: `bodyEnded` for a clean local close, `connectionLost` for a peer
close or carrier loss, and `protocolFailure` for a terminal protocol input.

**Handler bodies.** A `DeliveryHandler` is
`Nats.Msg → LeanIn.Task.Async Unit`. Handler bodies execute on the connection's
worker as non-blocking task children: service handlers run on the service
handle's connection worker, and both push-handler affinities run on the
connection's worker, one in-flight delivery per subscription in subscription
order. Handler bodies must still park or await through LeanIn's task awaits and
joins rather than block inline; a parked handler yields its worker, while a
synchronous blocking call occupies that worker and its same-worker siblings,
never another worker's connection, so sibling workers' connections keep
progressing while that worker is occupied.

The five entry points, all in `Nats.Transport.LeanIn.Service`, are:

```lean
Service.start (handle : Service) (service : Nats.Service.Service)
  (subjects : List String) : LeanIn.Task.EAsync ConnectionError Responder
Service.startMachine {Env : Type} (handle : Service) (env : Env)
  (bundles : List (MachineHandler Env)) (subjects : List String) :
  LeanIn.Task.EAsync ConnectionError Responder
Service.startWildcard (handle : Service)
  (service : Nats.Service.Wildcard.Service) (subjects : List String) :
  LeanIn.Task.EAsync ConnectionError Responder
Service.startQueueGroup (handle : Service) (service : Nats.Service.Service)
  (subjects : List String) (queueGroup : String) :
  LeanIn.Task.EAsync ConnectionError Responder
Service.startMachineQueueGroup {Env : Type} (handle : Service) (env : Env)
  (bundles : List (MachineHandler Env)) (subjects : List String)
  (queueGroup : String) : LeanIn.Task.EAsync ConnectionError Responder
```

`startWildcard` is the third no-group route and takes no queue-group parameter
at all. It serves `Nats.Service.Wildcard.Service` through the same worker
connection registration path, subscribing one effective subscription per
distinct supplied pattern (prefixed when the internal client sets a nonempty
`subjectPrefix`); it uses the service handle's `queueGroup` default when it is
set. Each
handler whose pattern matches an arriving subject runs once per request even
when registered patterns overlap: the earliest registered matching pattern
(`owningPattern`) owns the concrete subject, and copies delivered to the other
matching subscriptions are dropped. The five service routes serve all four
endpoints — `tcp://`, `tls://`, `ws://` and `wss://` — through the worker
connection engine and its socket view. The connection behind the service
handle supplies the endpoint, TLS trust configuration, credential, signer,
inbox id, reconnect policy and timeouts from `Connection.Config`; the
responder's subscriptions and publications live on that service handle's worker
connection.

The ordinary pair (`start`, `startMachine`) has no queue-group parameter and
uses the service handle's `queueGroup` default; the grouped pair
(`startQueueGroup`, `startMachineQueueGroup`) adds `queueGroup : String` as its
last parameter and uses that explicit group.

`start` and `startQueueGroup` run `Handler.respondWithPublish` through the
`exactIoRoute` handler computation. The handler receives
`publish(subject, payload)`, which queues that subject and payload locally and
returns; the accepted entry's result carries that ordered list as one ordered
batch. The connection's engine writes each queued publication in order
and awaits its completion before applying the core completion transition
(`Nats.Service.Session.completeWith` on the exact routes) and writing the
answer; the peer therefore sees queued publications before the answer. Each
queued publication carries the service handle's client defaults — a nonempty
`subjectPrefix` prefixes its subject and the default header block is merged by
exact byte key — while the answer keeps its core-session block and unprefixed
reply subject. Each
call to the publisher must finish before `respondWithPublish` returns;
retaining or forking it for post-return use is unsupported and has no
publication or drain guarantee. A failed queued publish stops the tail,
retires the request without an answer, and reports one typed publication fault;
drain waits asynchronously for queued publishing and its fault callback while
the connection stays open and subscribed. Each queued publication is written
only while its accepted entry is live: the connection engine re-checks the
batch's publication predicate (`HandlerBatch.publicationAllowed`)
synchronously immediately before every write, so a `Service.close` or abrupt
connection end that retires the entry before or during its handler batch
suppresses its remaining queued publications without a publication fault, the
completion transition then finds the entry no longer live and writes no answer,
and the entry settles. The IO routes `start`
and `startQueueGroup` are the only ones that invoke `respondWithPublish`; the
core `Nats.Service.Runtime` runs `respond` alone, so work placed only in
`respondWithPublish` is inert there, and a handler that defines only `respond`
is unaffected because the field defaults to it.

`startMachine` serves compiled `async def` machines through
`Handler.machineHandler` and `LeanIn.Async.Completion`; the machine's
completion is rewritten along the handler equality and the core `respond` is not
called on that route. Both exact-key machine routes subscribe exact subject
keys only and refuse a wildcard or malformed key before subscribing. Admission
and completion use the core `Nats.Service.Session.step` and `completeWith` (or
the wildcard session's own completion transition) unchanged. The `machine`
selector's topology scenario drives `startMachineQueueGroup` with one explicit
group over two distinct subjects and reads each `SUB`'s group from the broker
trace.

**The machine's capability environment.** A compiled machine receives its
application-supplied `Env` on the existing `(Unit) → push → Env → payload →
headers → accepted → Completion → IO Unit` shape. `Service.Capability` is an
opaque wrapper over a private implementation, with read-only accessors
`Capability.push`, `Capability.client`, `Capability.http` and `Capability.clock`
and the binding primitive `Capability.bind`; applications construct one through
effectful `Service.capability (handle : Service)
(push : LeanIn.Task.Item → BaseIO Unit) (clock : LeanIn.Runtime.Clock)
(http : HttpPool := HttpPool.unavailable) : LeanIn.Task.EAsync ConnectionError
Capability`, which verifies the calling worker lane against the handle's
connection and refuses a closed handle before binding the handle's
`Service.client` handle, the supplied push, clock and HTTP pool, and the calling
worker-lane context. An unbound or foreign lane or a closed handle returns the
typed `ConnectionError` before any capability exists. `Capability.publish`,
`Capability.request`, `Capability.httpSend` and `Capability.currentOwnerLane?`
are awaited through `LeanIn.Async.awaitOp cap.push`; each steps its operation
under a fresh context derived from the captured worker-lane context (owner-lane
identity restored, fresh cancellation token, empty local state), so
`Client.ensureOpen` and the connection's worker check see the service worker
lane; without a captured lane the typed refusal (`ConnectionError.workerUnbound`
for publish/request, `HttpExchangeError.unavailable` for HTTP, `none` for the
lane probe) is returned instead of stepping the operation. `HttpPool` is the
application-supplied seam `send : Http.Request → LeanIn.Task.EAsync
HttpExchangeError Http.Response`; `HttpPool.unavailable` refuses with
`HttpExchangeError.unavailable`, and `HttpExchangeError` carries `.unavailable`,
`.transport detail` and `.protocol detail`.

`Capability.publish` and `Capability.request` run on the service handle's worker
connection through `Service.client`, so a handler-side publication or request
uses the same responder connection as the service registration and makes no
cross-worker hop. A publish awaited by the handler is true during handler
execution: the write is awaited before the handler returns its `Answer`, so a
peer observes the published bytes while the handler is still held, and the
answer is written afterwards by the route's existing ordered completion; a
local submit refusal returns a typed `ConnectionError` value that can condition
the handler's answer while the connection keeps serving. An awaited request
returns the peer's reply or a typed `ConnectionError`/`Nats.RequestResult`
outcome to the handler, and a handler that raises after an await reports one
fault on the route's fault queue, read through `Responder.nextFault` with the
handler error's text, `the service handler failed: <error>`, while the
subscription and connection keep serving. `Capability.httpSend` routes one HTTP
request through the supplied `HttpPool` on the application's own HTTP carrier,
independent of the NATS connection; its continuation resumes on the handler's
worker lane and the answer is written on the NATS worker connection. The
focused `handler-publish`, `handler-await` and `handler-http` selectors pin
these behaviors against one real loopback `nats-server` 2.15.3, and the HTTP
selector additionally observes a real `sc-http-lean` `Http.H1`/`Http.Wire`
exchange over a direct LeanIn TCP connection (`LeanIn.Net.Tcp.connectHost` and
`Runtime.Conn.send`/`recv`) against a loopback HTTP/1.1 peer on its own
`Runtime.Listener` — not a general HTTP server claim. The IO routes' `respondWithPublish` deferred FIFO (`PublishQueue`,
`PublishingReply`, `exactIoRoute.takeQueued`) remains unchanged as the
compatibility fallback, while the machine route's `exactMachineRoute.takeQueued`
remains empty; `Capability.publish` is the machine route's true-during
publication path, with no second publication model.

Handler-publish behavior for the IO `start` and `startQueueGroup` routes is
covered by `L4-service.contract.md`; wildcard routing and overlap by the
`wildcard` and `overlap` selectors, service direct TLS by the slow `tls`
selector, one connection per worker with the registration on it by `wconn`, and
queue-group, fan-out, ordered-service and stopped-worker topology by `topology`.
The `failure` selector also carries C13, the five service routes over a
loopback `ws://` websocket listener, and the slow `tls` selector also carries
WS2, the same five routes over a loopback `wss://` TLS websocket listener,
beside the unchanged TLS7 rows.
The service driver's selectors are `service`, `machine`, `drain`, `failure`,
`wildcard`, `overlap`, `service-handle`, `tls`, `c2`, `service-without-hp4`,
`wconn`, `topology`, `handler-publish`, `handler-await` and `handler-http`;
`service-without-hp4` runs the service relations without HP4;
`service-handle` drives the SH1 and SH2 Service-handle scenarios, and the three
`handler-*` selectors drive C14–C16 in
`tests/L4-machine-handler.contract.md`. The
dispatch driver's selectors are `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd`
and `ec`; they cover ordered delivery across wake boundaries, worker-local
handler execution and sibling progress, pull queue observation and ordering,
per-subscription fault scoping, queue-group distribution, end-to-end
per-subscription ordering over a real broker, and the distinct connection exit
causes. The dispatch driver's focused additional selectors are `hoff`, `shared`,
`worker-source`, `hoff-owner`, `hoff-destroy`, `pull-close`, `pull-worker`,
`return-queued`, `compiled-loop` and `compiled-local`: they cover the public
bounded `Handoff` surface, shared-affinity delivery on the connection's worker,
the source-level absence of the retired scaffolding, pull readability after
close, worker-bound pull take/ack refusal, queued return processing while an
engine batch is held, the compiled pinned-body connection loop and the compiled
local-dispatch machines. `compiled-loop` evaluates ten relations over the
elaborated `NatsTransport.LeanIn.Dispatch` module environment — its constant
table, declaration kinds, types and expression terms — rather than source text:
the compiled `async def` families' entry, `.St`, `.step` and `.run` for both the
`PinnedConn`-carried `connectionBody`/`connectionReader` pair and the
non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` pair with
`DispatchRoute` types, pinned `recvAsync`/`sendAsync` awaits, `runEpisode`'s
`Task.Async.spawn`/`DispatchRoute.capture` form and absence of a
`Runtime.connectPinned` body for `wsConnectionBody`, the typed `PinnedBodyExit`
exit, carrier and TLS links, the `setupWebSocketChannel` adapter-config anchor,
retired absence and detector controls; `compiled-local` evaluates eight
relations over `Dispatch.lean` source: the compiled local-dispatch machines,
their call bindings, the retired owner-path CPS partial definitions' absence,
the compiled `wsConnectionBody`/`wsConnectionReader`/`setupWebSocketChannel`
anchors, the old bridge setup's absence from `setupEpisodeChannel`, and retained
controls. `scripts/check.sh`
builds all six drivers and runs the dispatch selectors `ar`, `ha`, `hc`, `hb`,
`hw`, `hf`, `hq`, `hd` and `ec`, the client `connection-handle` and
`client-handle` selectors, and the service `service`, `machine`, `drain`,
`failure` and `service-handle` selectors by default; `tls`, the channel and
client TLS selectors and the standalone cluster driver's `cluster` selector are
in the slow set.
The ten focused
dispatch selectors above are available as named commands on the dispatch driver
and are not wired into that default selector list.

A JetStream transport adapter is present at
`NatsTransport/LeanIn/JetStream.lean`: `publishWithAck` publishes one message
with a `Nats-Msg-Id` header and an optional trailing per-message `Nats-TTL`
(encoded by the shared `Nats.JetStream.Ttl` module through
`Submit.publishHeaders?`) and returns the stream's classified
acknowledgement, and `submit` subscribes the caller's application inbox,
validates the submission's header block (including any TTL) through
`Submission.headers?` before subscribing or publishing, publishes the
submission's work request, and joins the acknowledgement with the
application's result under one absolute deadline; a retry keeps the submission
and its TTL. The adapter is not an
advertised route. It establishes no object route of its own, and this package
exposes no reusable key-value or object host or builder.

This package exercises the core key-value and object clients only through
test-local integrations: `NatsTransportLeanInTest/ContractJetStream.lean`
installs a host and broker whose request, publish and acknowledged publish are
the public client operations, and its `kv` and `object` contracts drive the core
`Nats.JetStream.Kv.Client` and `Nats.JetStream.Object.Client` against a real
loopback `nats-server` 2.15.3 with JetStream. The `object` contract stores a
300,000-byte object as chunks of 131,072, 131,072 and 37,856 bytes and reads it
back intact. Those
hosts and brokers live in the test tree and are not package APIs. The current
package carries ordinary publish, subscribe, request, `collect`, flush, drain
and close, plus the four channel carriers. `Client.collect` is exercised live
by `examples/sys-plane` through `SysPlaneSupport.host` and
`TransportBridge.Client.collect`: the SP5–SP9 contracts drive the
transport-neutral `Nats.Sys` client over this host against loopback
`nats-server` v2.15.3 brokers, including the bounded `collectionTimeout` on an
excluded server filter and the `stopOnEmpty` pack stream (see
`examples/sys-plane/README.md`).

## Contract commands

The channel, client, service, dispatch, JetStream and standalone cluster drivers
are non-default targets. Build a driver by target name, then run one selector.
These are the commands from the contracts' own `Focused runs` blocks, run from
the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp1'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client lifecycle'
```

The channel driver's selectors, each from a contract's `Focused runs` block:

| selector | what it drives |
|---|---|
| `tcp1`, `tcp2` | plaintext TCP delivery and a typed connect refusal |
| `tcp3` | one channel: a write from its owning carrier succeeds and is the peer's whole stream, while a write from a second carrier is refused with the typed pinned client cause |
| `tls1` … `tls8` | direct TLS: greeting before the exchange, one-connection handshake, preface refusal, chain and name refusals, handshake bound, plaintext tail refusal, truncation, typed read failure |
| `ws1`, `ws2` | plaintext WebSocket delivery and a refused Upgrade |
| `ws3` | pre-dial target validation: `/bad%` is refused as `Error.websocket (.protocol "the websocket target has a malformed percent escape")` with zero accepted peer connections and zero peer bytes, while a same-run `/` control upgrades and exchanges bytes |
| `ws4` | a malformed server frame refuses the read as `OperationError.websocket (.protocol _)` and makes the later write fail `.websocket (.transport .closed)`; a text refusal stays non-fatal |
| `ws18` | a peer Close carrying code 1008 and its reason surfaces through `peerCloseInfo?` after sticky view end of stream, and later view reads stay ended |
| `ws19` | concurrent adapter writes on one client are serialized into intact complete binary frames, every caller buffer appearing exactly once |
| `ws20` | a parked view read stops with no byte consumed and `close` then completes once without `.busy`; a second close is idempotent and one Close frame is sent; the adapter default leaves `Config.closeTimeout` at `none` with no local timer while exposing the field for callers |
| `ws21` | a text frame is refused as non-fatal `.protocol` on both the message-level and view surfaces without delivering bytes, and the next binary read succeeds |
| `ws22` | `ConnectError` and `WebSocketError` mapping: refused TCP connect, rejected Upgrade `400`, untrusted TLS chain wording, `messageLimit 8388608`, `fragmentLimit 65536`, concurrent-read `.busy` and the `.releaseFailure` mapping are kept typed |
| `ws23` | focused non-default: configured `socketWriteChunkBytes` 16 split a 24-byte write into two distinct binary messages, `outboundFragmentBytes` 8 split the first into binary plus continuation frames, a 41-byte `sendBinary` under `maxOutboundMessageBytes := some 40` returned typed non-fatal `.messageLimit 40` leaving the session usable, and `writeQueue := { maxQueuedMessages := 1 }` bounded the mailbox |
| `ws24` | focused non-default: `closeTimeout := some 5000 ms` bounded a peer withholding its close reply on the harness clock, ending close with typed `WebSocketError.transport .deadline` at exactly 5000 ms, one Close frame exchanged and the carrier released |
| `ws25` | focused non-default: queue-bounded writes and `sendBinary` payloads larger than `writeQueue.maxQueuedBytes` flush before an offer would exceed `maxQueuedMessages` or `maxQueuedBytes` and complete as consecutive complete binary messages instead of parking, while a small `sendBinary` stays one complete binary message |
| `wsf` | raw WebSocket framing tolerance against a plaintext broker listener: a PUB protocol header or payload split across two binary WebSocket messages stays one MSG, and a batched PUB plus PING answers MSG before PONG |
| `wss1`, `wss2`, `wss3` | verified WebSocket delivery, untrusted chain, nested failure after TLS and Upgrade |
| `tls-mtls` | TLS10/TLS11: direct-TLS mTLS accepted with a client certificate and the absent-certificate control refused; pair-only config refused before any accepted connection, and malformed/mismatched client files refused with the exact client-certificate/key/key-check wording and no `ClientHello` |
| `tls-server-name` | TLS12: direct-TLS `serverName` override accepted against an SAN-only leaf, default and wrong-override host-mismatch refusals naming the effective name |
| `tls-insecure-refused` | TLS13: `insecureSkipVerify := true` refused as `Error.tls .insecureSkipVerify` with zero accepted connections and no TLS byte; default and untrusted-chain controls |
| `tls-facts` | TLS14: `Channel.tlsFacts?` returns `some { serverName, verified := true }` for `tls`/`wss` including a `serverName` override, and `none` for `tcp`/`ws` |
| `tls-reload` | TLS15: rotated client certificate/key and `caFile` are read by a new session while an existing session keeps its identity |
| `wss-server-name` | WSS8: `wss://` `serverName` override verified via `tlsServerName` while the endpoint host is reached directly with the URL authority and Upgrade `Host` as the endpoint host and no resolver mapping; default and wrong-override refusals and the controlled peer's Upgrade `Host` authority observation |
| `wss-mtls` | WSS9: `wss://` mTLS accepted and absent-certificate refused; pair, insecure and invalid-server-name preflight refusals before any accepted connection |
| `can5` | two sequential closes succeed with one peer close exchange |
| `lbc1tcp`, `lbc1tls`, `lbc1ws`, `lbc1wss` | a stop ends a pending read and consumes no byte |
| `lbc2tcp`, `lbc2tls`, `lbc2ws`, `lbc2wss` | an expired deadline ends a pending read and consumes no byte |
| `lbc4ws`, `lbc4wss` | a caller deadline crosses a pending WebSocket ping/pong |
| `l1c1`–`l1c4` | public read admission on all four routes: overlapping reads refuse while the first reader keeps the peer bytes, stop and deadline recovery, end-of-stream release and operation-error release |

With no selector the channel driver runs only the four success contracts —
`tcp1`, `tls1`, `ws1` and `wss1` — and prints a summary line for each. It is
not a fifth scenario and does not run the failure or cancellation selectors.

**Pruned and retained WebSocket contracts.** `ws5`–`ws17` and the scripted
adapter contract files `L1-ws-adapter-close-serialization.contract.md`,
`L1-ws-adapter-fatal-release-failure.contract.md`,
`L1-ws-adapter-head-suffix.contract.md`,
`L1-ws-adapter-pong-cancellation.contract.md`,
`L1-ws-adapter-upgrade-release-failure.contract.md` and
`L1-channel-ws-extension-refusal.contract.md`, together with the WS14/WS16 rows
of `L1-channel-ws.contract.md`, were pruned: they pinned the hand-written RFC
6455 pump and scripted-transport adapter internals that now belong to
sc-http-lean at the pinned revision (`Http/WebSocket/*`,
`packages/websocket-leanin/check/*`, `tests/websocket/*`). `ws3` was
re-expressed as the pre-dial target refusal and the eight contracts
`ws18`–`ws25` (`tests/L1-ws-adapter-contracts.contract.md`) keep the
NATS-visible adapter outcomes: peer Close 1008 code/reason with sticky EOF,
concurrent-write serialization through the one mailbox, parked-read stop then
ordered close with the default `closeTimeout := none`, text refusal on both
surfaces, the
typed `ConnectError`/`WebSocketError` mapping, and the focused Config-knob,
explicit bounded `closeTimeout` and queue-bounded write/send scenarios
`ws23`/`ws24`/`ws25`. The kept
NATS-over-WebSocket selectors are `ws1`, `ws2`, `ws4`, `wsf`,
all `lbc*ws`/`lbc*wss`, `l1c1`–`l1c4`, `can5`, `wss1`–`wss3`, the public-client
`ws`/`wss`/`tls`/`errors` selectors including the new `tls-required`,
`connection-tls-facts`, `client-tls-config` and `client-wss-config` selectors,
and the service `failure`/`tls` ws and wss
rows; no NATS-level assertion was weakened. `ws3` and `ws18`–`ws25` are focused
selectors not wired into the default gate loops, with `ws23`/`ws24`/`ws25`
outside the default gate counts.

The client driver's selectors:

| selector | what it drives |
|---|---|
| `tcp` | the accepted plaintext route, the handshake `CONNECT`, the greeting deadline, effect ordering, subscriptions and request/reply, plus grouped delivery: two public clients subscribe to one subject with the same explicit queue group, and one request reaches exactly one of them |
| `tls` | the accepted direct-TLS route, the gated handshake, the preface deadline, the TLS2/TLS3/TLS5/TLS8/TLS9 refusal and termination relations, and the real broker's per-subscription deliveries over direct TLS |
| `lifecycle` | unsubscribe, events, request deadlines, no-responders, close, numbered flush, drain and abrupt close |
| `errors` | typed establishment, transport, protocol and terminal failures, including the latched terminal result |
| `connection-handle` | CN1/CN2 connection owner contracts: one connection per worker, a second live start refused with `.connectionExists`, `Connection.close` ending only that worker's connection and registrations while a sibling serves, and `Connection.closeAll`/`Connection.drainAll` ending two worker connections with an empty-registry closeAll success |
| `client-handle` | CH1–CH3 Client-handle contracts: per-handle defaults (exact-byte default-header merge, request timeout, subscription options, subject prefix) layered over calls and independent between handles, worker-bound creation and operations, and close isolation for subscriptions, registrations and in-flight callers while the connection and sibling handles serve |
| `ws` | the plaintext WebSocket route through the public client |
| `wss` | the verified WebSocket route and its typed establishment failures |
| `tls-required` | C23: a plain `tcp://` connection to a `tls_required` broker is refused as `ConnectionError.handshake .tlsRequired` with no `CONNECT`, while a direct-TLS control on the same listener succeeds |
| `connection-tls-facts` | C24: `Connection.tlsFacts?` for `tls`/`wss` including `serverName` overrides, `none` for `tcp`/`ws`, while connected and after close |
| `client-tls-config` | C25: public client direct-TLS configuration: mTLS accepted with absent-certificate refused, server-name override accepted with mismatch refused, insecure-skip-verify refusal with zero accepted connections, custom-root and untrusted-chain controls |
| `client-wss-config` | C26: public client WSS configuration: mTLS accepted with absent-certificate refused, server-name override accepted with mismatch refused, insecure-skip-verify and pair-only refusals with zero accepted connections, custom-root control |
| `fetch` | public `Client.fetch` against a controlled loopback peer: the default `$JS.API.CONSUMER.MSG.NEXT` request subject, the `FETCH` inbox, the bounded batch and terminal status, the local deadline's partial prefix and inbox withdrawal; it reaches no broker |
| `cross-call` | one client opened under a carrier loop, with two requests issued through separate `Runtime.runOn` calls each returning its own answer |
| `released-loop` | a client whose owning carrier loop was released: a public publish and a public close report the typed closed cause |
| `worker-local` | WC2 worker identity: one connection per worker, a second live start refused with `.connectionExists`, off-worker and unbound operations refused with `.wrongWorker`/`.workerUnbound`, and the executor-taking start and typed refusal vocabulary; two worker lanes against a controlled loopback peer, reaching no broker |
| `worker-reconnect` | WC4 per-worker reconnect through the typed episode exit: retained subscription and publication replay on the replacement, a second live start refused while reconnecting, and a closed worker restarting; controlled loopback `tcp` peer |
| `worker-carriers` | WC8: the `tls://` and `wss://` carriers on the worker's own connection, with retained replay; `tls://` source anchors bind the bridge over `Runtime.connectPinned` (`Tls.readPrefaceOn`/`Tls.startOn` over `bridgeTransport`), `wss://` anchors bind `setupWebSocketChannel`, `WebSocket.connect`, `WebSocket.Config`, `wsConnectionBody`/`wsConnectionReader` and `Task.Async.spawn` with the old bridge `WebSocket.connect` forms absent, plus the additive generic `Tls` surface; controlled loopback TLS and TLS+WebSocket peers |
| `reconnect-replay` | one established loss on each of `tcp`, `tls`, `ws` and `wss`, with the first replacement ending before its greeting and a later one greeting; the publication accepted after the loss is replayed on the replacement after the retained `SUB`, on that same connection, and the final flush is acknowledged |
| `reconnect-controls` | the initial-retry controls on plaintext `tcp`: the default reports a retry-eligible failed start after one attempt, an explicit opt-in announces attempt one and retries to a usable session across a replacement, a non-retryable authentication refusal stays terminal, and two replacement attempts that each miss their greeting deadline end with exactly `.closed (some .noServers) 2` after three accepted connections |

With no selector the client driver runs only `tcp`, `tls`, `lifecycle` and
`errors`; `ws`, `wss`, `fetch`, `cross-call`, `released-loop`,
`connection-handle`, `client-handle`, `worker-local`, `worker-reconnect`,
`worker-carriers`, `reconnect-replay`, `reconnect-controls`, `tls-required`,
`connection-tls-facts`, `client-tls-config` and `client-wss-config` are named
selectors of their own, and
`reconnect-controls` takes `l6`, `l7` or both. The `tcp` contract's
`Focused runs` block also unsets the test-only `NATS_LEANIN_C4_TEST_MODE` seam
before building and running.

The standalone cluster driver `nats-transport-leanin-contract-cluster`
(`NatsTransportLeanInTest/ContractCluster.lean`) has selector `cluster` (CD1–CD5
in order) plus focused `cluster cd1`–`cluster cd5` selectors; each prints
`CLUSTER|<scenario>|<relation>|PASS|<detail>` or `|FAIL|<detail>` rows, each
scenario ends with `CLUSTER|result|PASS|CD<n>`, and the run ends with
`CLUSTER|result|PASS|cluster` (or `cluster cd<n>` for a focused selector). Exit
`0` is all relations passing, `1` a relation failure, `2` a setup failure
(including a `nats-server` report other than exactly `nats-server: v2.15.3`), and
`3` an unknown selector; no arguments behaves like `cluster`. CD1 and CD2 run two
isolated loopback `nats-server` 2.15.3 nodes on one cluster (CD1 pool and current
server from `INFO.connect_urls`; CD2 stops the first with `SIGTERM` and requires
failover to the second with subscription delivery); CD3–CD5 use controlled
loopback peers (multi-seed order, later-`INFO` pool update and invalid/omitted
member, caller close/drain no failover). The contract is
`tests/L8-client-cluster-failover.contract.md`. Build and run it:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster'
```

The driver is built in the package build step (`scripts/check.sh:94`) and its
`cluster` selector runs in the slow block (`scripts/check.sh:404`,
sandbox-skipped); the default selector loops are unchanged.

The service driver's selectors are `service`, `machine`, `drain`, `failure`,
`wildcard`, `overlap`, `service-handle`, `tls`, `c2`, `service-without-hp4`,
`wconn`, `topology`, `handler-publish`, `handler-await` and `handler-http`.
The `service-handle` selector drives the SH1 and SH2
Service-handle scenarios: per-handle defaults, registration options and
queue-group default, queued-publication defaults, worker-bound creation and
operations, one connection per worker, and `Service.drain`/`Service.close`
isolation. The `handler-publish`, `handler-await` and `handler-http` selectors
drive C14–C16 in `tests/L4-machine-handler.contract.md`: true-during
`Capability.publish` and typed submit refusal, awaited `Capability.request`
with lane locality and two-worker drain, and a real `sc-http-lean` exchange
through the supplied `HttpPool` with typed exchange failures. The `failure`
selector drives the handler-failure and publication-failure scenarios plus C13,
the five service routes over a loopback `ws://` websocket listener; the `tls`
selector drives public `Service.start`, `Client.request`,
`Responder.drain` and `Connection.close` over verified direct TLS against a
run-generated certificate (TLS7), plus WS2, the same five routes over a loopback
`wss://` TLS websocket listener; `wconn` drives WC1 (one connection per worker
with the registration on it) and `topology` drives WC3a–WC3d (queue-group load
balancing, fan-out, an ordered service on one worker, and one stopped worker
leaving the other serving). With no selector it runs `service`. `Focused runs`
commands, from the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service service'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service machine'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-publish'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-await'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-http'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service drain'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service failure'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service service-handle'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls'
```

The dispatch driver's selectors are `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`,
`hd` and `ec`; all nine run in `scripts/check.sh`'s default
`leanin-nats-transport` gate. Its focused additions are `hoff`, `shared`,
`worker-source`, `pull-worker`, `hoff-owner`, `hoff-destroy`, `pull-close`,
`return-queued`, `compiled-loop` and `compiled-local`; they are named commands
on the same driver, are not wired into
`scripts/check.sh`, and have their focused commands in
`tests/L7-dispatch-model.contract.md`. `compiled-loop` checks ten relations over
the elaborated `NatsTransport.LeanIn.Dispatch` module environment and
`compiled-local` checks eight relations over `Dispatch.lean` source. The former `hoff-source` and
`cleanup-fault` selectors are not part of the driver. With no selector it
reports the unknown-selector usage error and exits 2; every scenario is named.
`Focused runs` commands, from the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch ec'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hd'
```

The JetStream driver's `kv` selector runs the key-value contract: the core
`Nats.JetStream.Kv.Client.createBucket`, `put` and `get` over a test-local host
using public `Client.request` for create/put/get and mapping the host's pull
callback through public `Client.fetch`; the contract does not exercise pulls.
`Focused runs` commands, from the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" kv'
```

The JetStream driver's `object` selector runs the object-store contract: the
core `Nats.JetStream.Object.Client.createBucket`, `put` and `get` over a
test-local broker using public `Client.request` for create, put and get; the
object is 300,000 bytes, so the put stores chunks of 131,072, 131,072 and
37,856 bytes and the get reassembles them. `Focused runs` commands:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" object'
```

The relative `./.lake/build/bin/…` path works with `lake env` from this
package; the JetStream examples use `$PWD/.lake/build/bin/…` for the same
executable. The selector
prints one `JETSTREAM|<relation>|PASS|…` or `JETSTREAM|<relation>|FAIL|…` line
per relation and ends with `JETSTREAM|result|PASS|<selector>` or
`JETSTREAM|result|FAIL|<selector>`. Exit `2` means the run could not reach its
observations, such as a missing or unpinned `nats-server` 2.15.3.

Every driver exits `0` when every relation holds, `1` when a relation fails,
and `2` when it could not reach its observations — a missing broker,
certificate, child process or peer event.

## Evidence

The contracts drive a real loopback `nats-server` 2.15.3 or test-controlled
loopback peers; no scenario reaches a network outside loopback, and no broker,
peer or certificate outlives the invocation that created it. The real broker's
debug/trace log is parsed for the accepted connection, any TLS handshake and the
commands it parsed, so a `CONNECT` is observed where the server read it rather
than inferred from the caller's bytes. The controlled peers live in
`NatsTransportLeanInTest/ChannelPeers.lean` and `ClientPeers.lean` and record an
ordered event log at the site each event was learned.

The direct-TLS fixtures generate certificates with the shell's `openssl`; the
controlled TLS peers relay their accepted socket to a pinned `openssl s_server`
child (OpenSSL 3.5.9) and record the greeting, handshake and application
exchange against the same connection id. The mTLS and reload contracts add a
controlled loopback `sc_tls` `Tls.Server` peer that requires a client
certificate and records the accepted subject per connection, plus a counting
loopback listener for pre-dial refusals. The `wss://` fixtures generate a
run-local authority and peer certificates the same way; a `nats-server` 2.15.3
WebSocket TLS listener emits no TLS-handshake or Upgrade trace row, so WSS
broker evidence binds the secure listener line and `Client connection
created`/connection id before parsed `CONNECT`/`PUB`/`PONG`.

The package's contract files under `tests/` are observations of that broker
build, those peer behaviors, the test-defined transports and those fixture
certificates — not a promise about another server version, a proxy or a trust
store this repository does not run. The cluster contracts CD1–CD5
(`tests/L8-client-cluster-failover.contract.md`) run CD1 and CD2 over two isolated
loopback `nats-server` 2.15.3 nodes on one cluster (CD2 sends `SIGTERM` to the
first node) and CD3–CD5 over controlled loopback listeners; advertised
`connect_urls` are the nodes' TCP client listener addresses, `ws_connect_urls` is
not parsed, and no remote-cluster `wss` observation exists.

The package's TLS boundary coverage observed on this pin is the channel
`tls1`–`tls8`, `ws1`, `ws2`, `ws4`, `ws18`–`ws25` and `wss1`–`wss3` selectors,
the channel `wsf` framing probe, the new channel `tls-mtls` (TLS10–TLS11),
`tls-server-name` (TLS12), `tls-insecure-refused` (TLS13), `tls-facts`
(TLS14), `tls-reload` (TLS15), `wss-server-name` (WSS8) and `wss-mtls` (WSS9)
selectors, the public-client `tls` and `wss` selectors, the new client
`client-tls-config` (C25), `client-wss-config` (C26), `tls-required` (C23) and
`connection-tls-facts` (C24) selectors, and the public-client WSS1–WSS4
contracts. Channel WSS2 (C11) passes with the exact TLS
refusal `the server's certificate chain did not verify`; the untrusted
connection receives no Upgrade. The client `tls` selector carries the
TLS2/TLS3/TLS5 ports
(an unrelated authority's exact chain refusal, a leaf naming another address's
exact host mismatch, and a plaintext tail refused as `ConnectionError.tls (.connect
_)`) and the TLS8/TLS9 ports (a pending flush and an idle passive close each
reporting `ConnectionError.transport (.transport (.io _))` rather than the removed
TCP carrier's `.tls (.io _)`), while the service `tls` selector carries the
TLS7 direct-TLS drain and close beside WS2, the five service routes over a
loopback `wss://` TLS websocket listener whose generated certificate the
connections trust. No broader TLS or server claim follows from
these selectors.

## Trusted, not proven

The core's proofs are the core's evidence. This package adds no axiom-audited theorem.
It trusts LeanIn's native layer: libuv and LeanIn's `netuv` shim for socket
connect, send, receive and shutdown; this package's `Tls.lean` driving the
directly required `sc_tls` v0.9.0 session and its `openssl` bridge for the
verified direct `tls://` route; sc-http-lean's `WebSocketLeanin` over
`TransportLeanin` (which drives the same `sc_tls` v0.9.0 session with the
mapped `caFile`, `clientCertFile`/`clientKeyFile` and `tlsServerName` override
for `wss://`) at pinned rev `fa1034d2…` for the WebSocket dial, HTTP
Upgrade, RFC 6455 framing and message reassembly, message/fragment bounds,
ping/pong, close handshake and close-code parsing. OpenSSL makes the trust,
chain and host-name decisions, and the contracts observe the refusals and the
accepted connections rather than proving that a peer was verified.

No TLS decision on this path is attributed to the core; the one OpenSSL session
library is the directly required `sc_tls` v0.9.0 library, reached for direct TLS
through this package's `Tls.lean` and for `wss://` through
`WebSocketLeanin`'s `TransportLeanin`, which maps its `TransportLeanin.Config`
`caFile`, `tlsClientCertFile` and `tlsClientKeyFile` from the endpoint
configuration (and `tlsServerName` for a `serverName` override) and dials with
`clientKind := .pinned`. The effective server name (`Tls.Config.serverName` when
set, otherwise the endpoint host) is the name the certificate must carry,
`Tls.Config.caFile` is an additional PEM trust anchor, and verification is
mandatory: `insecureSkipVerify := true` is refused typed before any connection
or TLS byte because pinned `sc_tls` v0.9.0 exposes no verification-off hook
(sc-tls-lean #26). `Tls.Facts.verified` is derived from mandatory-verification
handshake completion rather than an independently observed flag (sc-tls-lean
#27); the contracts observe the refusals and the accepted connections rather
than proving OpenSSL verified a peer. sc-http-lean's own contracts
(`Http/WebSocket/*`, `packages/websocket-leanin/check/*`, `tests/websocket/*`)
own the RFC 6455 handshake, frame/message and Socket-view guarantees at the
pinned revision.

The runtime support this package builds on is LeanIn's, pinned at `v0.36.0`
(`02b5feb520ee03e2a33eef7cb38591c84be6e70a`; `lakefile.lean:67`, with
`lake-manifest.json` and the flake input at the same revision). LeanIn carries
its own compile-failing axiom audit (`LeanIn/Test/AxiomAudit.lean`; wrapper
`LeanIn/Test/axiom-audit.sh`) over 128 source theorems in
`LeanIn/Model/Cancel.lean` (62), `Cell.lean` (19), `OwnerLifetime.lean` (31)
and `Ordering.lean` (16) (`LeanIn/Test/AxiomAudit.lean:39-40,81-211`), against
`{propext, Classical.choice, Quot.sound}`. The wrapper compares the manifest
with the four source inventories including `protected`/`public` theorem forms,
seeds `axiom seeded_bad_axiom : False` with a dependent theorem to confirm a
failure naming the theorem and the offending axiom, and runs inventory controls
(`LeanIn/Test/axiom-audit.sh:10-19,86-239,244-468`). The audit is explicit and
not part of LeanIn's default `lake build` (`LeanIn/Test/AxiomAudit.lean:25-28`),
and landed in LeanIn v0.11.0 (LeanIn's `docs/releases/0.11.0.md:32`). The
128-name manifest covers only `Cancel`, `Cell`, `OwnerLifetime` and `Ordering`
(`LeanIn/Test/AxiomAudit.lean:17-23`): the pool's laws (`Pool.Consistent` and
its step laws) and the `Multi` obligations are outside that compile-failing
audit. The `#print axioms` lines in the pool and `Multi` model files are
LeanIn's own printed reports, not the kernel-record `Lean.collectAxioms` check
this repository's core gate uses (`Nats/Connection/Invariants.lean:65`); the
pool block (`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves`, so this
page claims no axiom reading for that law, and the `Multi` obligations' lines
are `LeanIn/Model/Multi.lean:1834-1836`. This repository does not import the
audit module, run its wrapper, or re-check those `#print axioms` lines in its
gate; it records the pinned upstream audit and its manifest.

The audited families whose model results this package's runtime support draws
on are cancellation/lifecycle, cell publication and reader lifetime,
owner-lifetime seal/drain/removal, and wake/pinned ordering; audited results in
those families include `pending_conservation`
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
`owner_push_take_fifo_step` (:535) and
`Pinned.foreign_push_take_fifo_step` (:563). They are LeanIn's model results,
audited in LeanIn's model; none is a proof about this package's runtime. Apart
from cancellation's runtime correspondence, LeanIn's D29 argued link (LeanIn's
`docs/decisions.md:508-516,532`), this page states no separate runtime
correspondence for the other three families; D30's composition below is a
separate runtime-side assumption.

The LeanIn executor and the worker lanes this package runs on rest on a
pool→executor composition that none of those results proves; LeanIn records it
as the named assumption D30: `Impl.op ⊑ Model.op` is the refinement relation,
each implementation operation related to its pure-model counterpart, over the
P-carrier executor composition — P LeanIn worker carriers (not the four
transport carriers `tcp`, `tls`, `ws` and `wss` this package names), one
`Model.Pool` per carrier, the shared `Model.Inject` work list, and the
parked-worker flags that `Model.Multi` describes — covering `pushLocal`,
`pushShared`, `flushLocal`, `stealInto`, `takeLocal`/`tick`, and the places where
LeanIn's executor `spawn` and `submit` place work (LeanIn's executor operations,
not this repository's JetStream `Submit` model; LeanIn's
`docs/decisions.md:520-522`; the notation is scoped to the projection
`Pool.toModel`). The model's own `Pool.Consistent`
(`p.inFlight + inj.length + p.taken = p.pushed`, defined at
`LeanIn/Model/Pool.lean:87`) and its step laws `take_conserves`,
`steal_conserves`, `submit_conserves` and `spawn_conserves`
(:274,297,331,463), together with the three multi-carrier obligations
`Multi.reachable_live`, `reachable_consistent` and `reachable_bound`
(`LeanIn/Model/Multi.lean:1418,1436,1441`), are statements over the model, not
a refinement of the implementation; `Pool.Consistent` with its step laws, along
with the `Multi` obligations, are outside the audit manifest; the pool block
(`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves` (this page claims no
axiom reading for that law), and D30 records the three obligations' printed
`#print axioms` lines as exactly `[propext, Quot.sound]`
(`LeanIn/Model/Multi.lean:1834-1836`; LeanIn's `docs/decisions.md:524`). None
states that the implementation refines the model. LeanIn's
`docs/primitive-theory.md` §4 states the missing serializability lemma — each
critical section read as a transaction on the model state — without proving it
(`:84-90`); without it the executor's critical sections cannot be read as
transactions on the model state and the per-operation lemmas cannot be
assembled into the operation-level relation, so the composition is argued, not
proved, and is not a LeanIn theorem or guarantee, with its proof tracked at
upstream `scidonia/leanin#114` and no proof funded (LeanIn's
`docs/decisions.md:526-530`). D30 does not prove or discharge LeanIn's D15, the
separate argued service-level correspondence from LeanIn's `Model.Service` to
LeanIn's `Runtime.serveBounded` (LeanIn's `docs/decisions.md:225-242,532`), and
progress on P2 (eventual completion) and P9 (fairness) remains conditional on
A6's fairness hypothesis because LeanIn's native-thread-creation axiom gives no
scheduling guarantee (LeanIn's `docs/decisions.md:532`; LeanIn's
`docs/design/09-proofs.md:8`). This package's multi-carrier serve and worker
behaviour is therefore observed by its contracts, not proved. The core's
`Nats/JetStream/Runtime/Flow.lean` liveness bound is a runtime heartbeat-stall
deadline, not a LeanIn liveness or composition theorem — awaiting a message is
bounded only when `Config.heartbeatTimeoutMs` is configured, each received
message refreshes the monotonic deadline, and an elapsed deadline stops the
reading loop and the run returns the typed `.stalled` failure
(`:105-113,194-197,232,583-608,648-650`).

No theorem in this repository bridges to a LeanIn axiom or states a LeanIn
model result, so the core gate is not extended for LeanIn. The core package
declares no LeanIn dependency (`lakefile.toml`; `lake-manifest.json`), `Nats`
and `NatsTest` import no LeanIn module, and `#assert_core_axioms`
(`Nats/Connection/Invariants.lean:48-81`) still audits only the 164
default-build core names (82 connection, 38 client, 38 service, 6 JetStream; the
three policy names are registered in a fifth file outside the default build).
This package's two private helper theorems — `lookupBundle_subject`
(`NatsTransport/LeanIn/Service.lean:666-678`) and
`wildcard_mem_handlers_of_handlersFor` (:794-799) — state lookup and membership
facts over this repository's handler lists; by inspection their statements and
proofs mention no LeanIn declaration. They are not in the gate, so this is a
source-level observation rather than an axiom audit.

## Limits

- **Pinned `WebSocketLeanin` v0.36.0 interface constraints.** The pinned client
  supplies W1 write admission, close fencing and `Config.closeTimeout`, W2's
  canonical `Http.WebSocket.Session` core and W3's additive client surface; the
  adapter adopts one send mailbox per connection (`openMailbox`,
  `SendMailbox.offer`, `flushMailbox`/`writtenSeq`), the mapped `Config` knobs
  (`writeQueue`, `outboundFragmentBytes`, `maxOutboundMessageBytes`,
  `socketWriteChunkBytes`, and `closeTimeout` defaulting to `none`), and the
  `Http.WebSocket.RetainedBuffer`/`ByteView` retained-suffix representation.
  Both view `write` and `sendBinary` payloads split at the effective chunk bound
  `min(socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte bound is
  positive (`sendBinary` stays one message within the bound), and the adapter
  tracks unflushed message count and payload octets and flushes before an offer
  would exceed `maxQueuedMessages` or `maxQueuedBytes`, so payloads beyond the
  queue byte bound complete as consecutive complete binary messages instead of
  parking. It
  keeps its separate message/view read state and one `writeLock` across each
  whole write/send/flush operation (pinned `flushMailbox` reports `closed :=
  true` on a busy write slot even when open), `closeLock` then `writeLock` for
  close/abort, and the stop-read → await-settlement → `Socket.close` ordering,
  with no polling loop and no local pump; the Dispatch `ws`/`wss` reader stays
  parked in the view read while connected so a server WebSocket ping is answered
  on an active receive, while a caller-driven `Channel` answers an idle server
  ping only when the next receive starts (no background receive is added there).
  `Socket.readView?`/`readWithView?` delegation and `Client.startPump` are
  available and not adopted: the pinned view converts text to UTF-8 and maps
  abrupt carrier end to `.protocol`, and the pump takes read admission (direct
  receive and close `.busy`), requires owner-worker awaits, and would duplicate
  the persistent reader and NATS reconnect/heartbeat policy.
- **Documented interface couplings and residual gaps.** The exact `ws://`
  non-101 Upgrade refusal wording (`the WebSocket upgrade returned HTTP <code>`)
  is derived from the pinned layer's `wrongStatus` message by
  `wrongStatusCode?`/`refineUpgradeMessage`; a change to that upstream text
  fails the WS2 contract loudly rather than being silently accepted. The
  view-level `WebSocketLeanin.StreamError` carries no cleanup-cause constructor,
  so a close-time cleanup failure on the `Socket` path is reported through the
  stream error constructors it has (the message-level `.cleanupFailed` path
  maps to `.releaseFailure` or appends the cleanup cause). When a peer's Close
  turns a TLS stream into `.tlsFailed .truncated` after this side has started
  its close, the adapter treats that as a peer-terminated release and marks the
  session closed. An observed peer Close or abrupt carrier end without a peer
  Close is ordinary view end of stream, leaving NATS reconnect policy to
  classify the loss, while malformed frames, text refusals and
  message/fragment bounds remain typed protocol failures. Mixing the adapter's
  message-level reads with its view reads is unsupported: the view's retained
  suffix is not drained by `recv`/`recv?`, and no production
  path mixes them. The worker-lane pairing of the `ws`/`wss` owner and reader
  machines is pinned at the `Task.Async.spawn` form and
  `DispatchRoute.capture` route, not at LeanIn's internal scheduler.
- An established connection that drops is retried on every carrier —
  `nats://`, `tls://`, `ws://` and `wss://` — through the shared
  `Nats.Client.Recovery` policy: the replacement replays the retained
  subscriptions, then the publications accepted while offline (bounded by
  `Connection.Config.reconnectBufferBytes`), then the flushes the caller queued.
  `Connection.Config.allowReconnect := false` keeps the loss terminal at its
  typed cause, `Connection.Config.retryOnFailedConnect` defaults false, so an
  ordinary `startOn` reports a failed first attempt. When enabled, other initial
  establishment/greeting failures
  are retry-eligible; among greeting failures, only a greeting that demands a
  credential none was supplied for (`.handshake .authRequired`) remains terminal.
  A malformed frame remainder, a WebSocket protocol/text/bounds refusal, a command
  refusal, a failed caller effect, and a clean close or drain are not retried.
  Caller `close`/`drain` therefore never fail over to another known server: no
  replacement dial is made, `currentEndpoint?` becomes `none`, and `serverPool`
  is retained. The evidence for the reconnect policy is the `reconnect-replay`
  selector's controlled loopback peers and run-generated certificates — one
  established loss on each of `tcp`, `tls`, `ws` and `wss` — together with the
  `reconnect-controls` selector's controlled plaintext `tcp` peer, which covers
  the initial-retry controls and the exhausted replacement deadlines on that one
  carrier and claims no carrier coverage of its own: not a broker, a proxy, a
  remote cluster, an mTLS handshake, or a periodic heartbeat. The separate cluster
  contracts CD1–CD5 cover the pool and failover over a live two-node plaintext
  `tcp` cluster and controlled peers; advertised `connect_urls` are TCP client
  listener addresses and `ws_connect_urls` is not parsed, so a `ws`/`wss` route
  that dials an advertised address may fail behind a ws/wss-only ingress or a
  distinct WS port and fall through the pool and seeds.
- `Client.publish client subject payload (headers : Option Nats.Headers.HeaderBlock := none)`
  applies the handle's subject prefix and default-header merge, then emits a
  `PUB` for `none` and an `HPUB` carrying the block for `some`.
- The five service entry points are present: `start`, `startMachine` and
  `startWildcard` for the no-group routes, and `startQueueGroup` and
  `startMachineQueueGroup` for the queue-group routes. Each route takes a
  `Service` handle created by `Connection.service` and registers its durable
  subscriptions on that handle's worker connection over all four carriers —
  `tcp`, `tls`, `ws` and `wss` — through the per-worker connection engine and
  its socket view — and each route registers through the worker's one connection,
  where `tcp`/`tls` episodes use the `Runtime.connectPinned`/`PinnedConn`
  machines and `ws`/`wss` episodes use the non-`PinnedConn` compiled owner/reader
  machines with the pinned `WebSocketLeanin` dial. `start` and `startMachine`
  subscribe exact subject keys only, and `startWildcard` subscribes the supplied patterns
  (prefixed when the service configures a subject prefix) with no explicit
  queue-group parameter; the no-group routes use the service handle's
  `queueGroup` default when set. Handler publishing on the IO `start`
  and `startQueueGroup` routes is covered by `L4-service.contract.md`; the
  compatibility fallback for those IO routes is their deferred FIFO
  `respondWithPublish`, while a compiled machine handler publishes true-during
  through `Capability.publish` on its worker-bound `Service.client` handle,
  awaits `Capability.request` on the same connection, and runs a supplied
  `HttpPool` exchange through `Capability.httpSend` (C14–C16 in
  `tests/L4-machine-handler.contract.md`); one
  connection per worker and the service topology are pinned by the service
  driver's `wconn` and `topology` selectors, and fault scoping, queue-group
  distribution and end-to-end per-subscription ordering by the dispatch driver's
  `hf`, `hq` and `hd` selectors. The retained lane-handoff primitive, shared
  delivery, replaced-scaffolding absence, worker-bound pull take/ack refusal,
  pull close and queued return are pinned by the dispatch driver's focused
  `hoff`, `shared`, `worker-source`, `pull-worker`, `pull-close`, `hoff-owner`,
  `hoff-destroy`, `return-queued`, `compiled-loop` and `compiled-local`
  selectors; `compiled-loop` evaluates ten relations over the elaborated
  dispatch module environment and `compiled-local` eight relations over
  `Dispatch.lean` source. The service driver's selectors
  are `service`, `machine`, `drain`, `failure`, `wildcard`, `overlap`,
  `service-handle`, `tls`, `c2`, `service-without-hp4`, `wconn`, `topology`,
  `handler-publish`, `handler-await` and `handler-http`; the gate runs
  `service`, `machine`, `drain`, `failure` and `service-handle` by default and
  `tls` in the slow set. `wconn`, `topology`, `wildcard`, `overlap`, `c2`,
  `service-without-hp4` and the three `handler-*` selectors are focused
  additions not in that default list. The dispatch driver's selectors `ar`,
  `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec` run by default; the ten
  focused additions above are not wired into that default list. The JetStream
  transport adapter (`NatsTransport/LeanIn/JetStream.lean`) provides
  `publishWithAck` (with an optional trailing per-message TTL) and `submit`
  (validating the submission's header block, including any TTL, before
  publishing). Key-value and object/object-chunk are reached
  only through the test-local hosts and brokers in
  `NatsTransportLeanInTest/ContractJetStream.lean`, not through a package host,
  broker or route. A compiled machine handler's `Capability.publish`,
  `Capability.request` and `Capability.httpSend` are observed by the focused
  `handler-publish`, `handler-await` and `handler-http` selectors against one
  loopback `nats-server` 2.15.3 and, for the HTTP exchange, a loopback HTTP/1.1
  peer on its own `Runtime.Listener` reached over a direct LeanIn TCP
  connection; they are not a claim about another broker, a general HTTP server,
  a proxy or a network outside loopback.
- `scripts/check.sh` builds the six contract drivers and runs the plain TCP
  and WebSocket channel selectors (`tcp1`, `tcp2`, `ws1`, `ws2`, the `lbc*`
  stop/deadline family, `l1c1`–`l1c4`, `can5`; the focused `ws3`, `ws4` and
  `ws18`–`ws25` channel selectors are run by name, with `ws23`/`ws24`/`ws25`
  focused non-default and outside the counts), the client's `tcp`, `ws`, `lifecycle`,
  `errors`, `cross-call`, `released-loop`, `connection-handle` and
  `client-handle` selectors plus the `fetch` run, the service `service`,
  `machine`, `drain`, `failure` and `service-handle` selectors, the dispatch
  driver's `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec` selectors,
  and the broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`,
  `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`); the
  channel TLS/`wss://` selectors (including `tls-mtls`, `tls-server-name`,
  `tls-insecure-refused`, `tls-facts`, `tls-reload`, `wss-server-name` and
  `wss-mtls`) and `wsf` probe, the client `tls`/`wss` selectors (including
  `tls-required`, `connection-tls-facts`, `client-tls-config` and
  `client-wss-config`), the standalone cluster driver's `cluster` selector
  (CD1–CD5) and the service `tls` selector are in the slow set
  (`scripts/check-slow.sh` or `NATS_LEAN_SLOW=1`). The client's
  `reconnect-replay` and `reconnect-controls` selectors are not in that list, so
  the gate does not run the recovery or the retry-control contracts; their
  focused `Running` commands are in
  `tests/L5-client-reconnect-replay.contract.md` and
  `tests/L6-client-reconnect-controls.contract.md`. The client's `worker-local`,
  `worker-reconnect` and `worker-carriers` selectors and the service's `wconn`,
  `topology`, `wildcard`, `overlap`, `c2`, `service-without-hp4`,
  `handler-publish`, `handler-await` and `handler-http` selectors
  are also focused additions not in that default list, with focused commands in
  `tests/L2-client-tcp.contract.md`, `tests/L5-client-reconnect-replay.contract.md`,
  `tests/L2-client-tls.contract.md`, `tests/L4-service.contract.md` and
  `tests/L4-machine-handler.contract.md`. The
  dispatch driver's focused `hoff`,
  `shared`, `worker-source`, `pull-worker`, `hoff-owner`, `hoff-destroy`,
  `pull-close`, `return-queued`, `compiled-loop` and `compiled-local` selectors
  are also focused additions not in
  that default list, with focused commands in `tests/L7-dispatch-model.contract.md`.
- The test-only `Connection.Testing.startWithFetchClock` and
  `Connection.Testing.startWithRecoveryClock` constructors take the worker
  executor and a clock; neither is a second production configuration, and
  `Connection.startOn` takes the worker executor and an optional greeting-clock
  override, with no fetch or recovery clock.
- The WebSocket route has no claim beyond the pinned sc-http-lean revision
  `fa1034d2…`: the tests observe loopback brokers and controlled peers, not a
  remote server, a proxy, a trust store or another `WebSocketLeanin` revision.
