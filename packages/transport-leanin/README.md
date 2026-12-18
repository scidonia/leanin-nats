# leanin-nats-transport

The LeanIn-backed transport for the core's pure client. The core is the
repository root; this package owns the socket, the LeanIn runtime surface, and
the place where the client's effects land. The core never imports anything from
here, and this package changes no core module.

One package carries all four NATS carriers — `nats://`, `tls://`, `ws://` and
`wss://`. LeanIn supplies the pinned TCP carrier, this package's own TLS adapter
supplies the verified stream over it, and the WebSocket upgrade and message
layer come from the shared `sc-http-lean` package. There is one channel value
and one client engine, not four implementations. The dispatch episode that
serves the five service routes uses `tcp` and `tls`; `ws` and `wss` are refused
there and deferred for the service routes (the public channel and client still
accept all four).

## Files

| file | what it is |
|---|---|
| `NatsTransport/LeanIn/Channel.lean` | the one socket value: `Endpoint`, `connect`, `read?`, the cancelable `readCancelable?`, `write` and `close` over the pinned LeanIn TCP client, this package's verified TLS stream and the shared WebSocket layer |
| `NatsTransport/LeanIn/WebSocket.lean` | the WebSocket session over a LeanIn transport: the shared handshake, response-head parsing, frames, message reassembly and bounds, and the Socket-pattern byte-stream view (`read?`, `readWith?`, `write`, `flush`, `peerCloseInfo?`, `stream`) over the same client |
| `NatsTransport/LeanIn/Client.lean` | the public client: `Config`, `start`, the greeting and `CONNECT` handshake, the serialized effect executor, the subscription and event mailboxes, and the caller's commands |
| `NatsTransport/LeanIn/Dispatch.lean` | the dispatch episode: the `ByteTransport` abstraction over `Tcp.PinnedClient` (plain TCP) or `Tls.Stream` (direct TLS), the unified `Task`/`IO` owner loop, owner-only session state, subscription homes, the bounded lane-handoff control and return queues (`Handoff`) and read-only subscription observation |
| `NatsTransportLeanInTest/` | the loopback TCP smoke, the controlled peers and fixtures, and the five non-default contract drivers: channel, client, service, dispatch and JetStream |
| `tests/` | the channel, client, service, dispatch and JetStream contracts, one file per carrier or lifecycle family where it applies |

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
service, dispatch and JetStream contract drivers are non-default executables
built by target name, and each compiles its own root module. The executables name
`-luv`, `-lssl` and
`-lcrypto`: `-luv` is the libuv that LeanIn's `netuv` extern library wraps, and
`-lssl -lcrypto` are the OpenSSL libraries the directly required `sc_tls` v0.7.0
`openssl` bridge wraps. LeanIn builds the `netuv` archive; `sc_tls` builds the
`openssl` archive.

## The pinned LeanIn source

LeanIn is a git pin, not a vendored tree, at the `v0.22.1` release:

`cc6a4c3987580e1473dd51e3fe70974e92933d1b`
(`https://github.com/scidonia/leanin`)

The package's Lake `require` names that commit (`lakefile.lean:34`) and
`lake-manifest.json` records the same resolution. Outside Nix, Lake fetches the
pin into this package's own `.lake/packages` directory.

The root flake's `leanin`, `sc-http-lean` and `sc-tls-lean-v07` source inputs
and their `flake.lock` entries are distinct from the package's Lake
dependencies: the flake pins its own source trees, while the package's Lake
`require` and manifest resolve the package's dependencies. A change to one does
not move the other. The sandbox check stages the flake's `http`, `leanin` and
`sc-tls-lean-v07` sources at this package's `.lake/packages/http`,
`.lake/packages/leanin` and `.lake/packages/sc_tls` paths, which the Lake
override uses to resolve those dependencies without a network fetch. The
package's Lake pins and the flake inputs are separate declarations and
resolutions; the roadmap pages record the earlier release pin as history.

LeanIn v0.22.1 declares no `sc_tls` dependency of its own. This package therefore
requires `sc_tls` v0.7.0 directly, recorded in `lake-manifest.json` at revision
`bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472`. The verified TLS session is that
package's `Tls` library, which this package's adapter drives over the pinned
connection it keeps.

LeanIn supplies the native runtime below this package: the pinned TCP client
`LeanIn.Net.Tcp.PinnedClient` for sockets and `LeanIn.Task`/`LeanIn.Runtime` for
the async surface. Verified TLS is this package's own
`NatsTransport/LeanIn/Tls.lean`, which drives the directly required `sc_tls`
v0.7.0 `Tls` library over the connected pinned handle. Upstream LeanIn
v0.18.0 removed `LeanIn.Net.Tls` entirely, so this package neither imports nor
re-exports it. This package adds no executor, no `IO` client facade and no
`Std.Async` socket reactor.

Upstream LeanIn v0.18.0 moved its `Http.*` modules to `sc-http-lean`. This
package's TLS route is its own direct `sc_tls` adapter over the pinned handle,
and its WebSocket routes use the downstream `sc-http-lean` layer.
The root `Nats` lean_lib carries `globs = ["Nats.*"]`, so its shared library
holds every core module and exports the initializers a precompiled consumer's
plugin load names. The WebSocket layer in `NatsTransport/LeanIn/WebSocket.lean`
exposes the Socket-pattern byte-stream view on the same `WebSocket.Client` that
carries the message-level surface: `read?` and `readWith?` (stop and deadline
controls, draining the retained suffix first and leaving message boundaries
invisible; a zero size asks for at most 65,536 octets), `write` (splitting at
`writeFrameBytes`, 1 MiB, into complete masked binary messages in order; an
empty write sends no frame), `flush` (no native work on an open session),
`close`, `peerCloseInfo?` (the peer's validated close code and reason once the
session has observed it), and `stream : ConnectedStream` delegating to them. An
observed peer close is ordinary, sticky end of stream for view reads, while view
writes and flushes after it fail with `.transport .closed`; a local close or a
closed session that did not observe the peer's close refuses view reads with
`.transport .closed`, and the message-level `recv?`/`recv`/`sendBinary` keep
whole-message behavior and refuse after an observed peer close with
`.transport .closed`. The channel's `ws`/`wss` writes run on that view while its
reads stay message-level. The TLS stream exposes `Stream.connectedStream`, with
LeanIn's `BufReader`-class surfaces wrapping those views where adopted; the
channel's byte routes keep their own chunk and suffix semantics.

## The pinned sc-http source

The runtime-free WebSocket and HTTP values are the `sc-http-lean` package's,
pinned by this package's Lake `require` at the `v0.23.0` release, revision
`84b2c85`, and resolved to
`84b2c855746914d58543e95ca89f1c6f6847e543` in `lake-manifest.json`.
`Http.WebSocket.Handshake` renders and validates the Upgrade,
`Http.Wire.parseResponseHead` reads the response head,
and `Http.WebSocket.Frame` and `Http.WebSocket.Message` own frame coding and
message reassembly. The package is a pure library: it owns no socket and this
package still carries its bytes on LeanIn.

## The channel and its four carriers

`Nats.Transport.LeanIn.Channel` is the package's only socket value. An
`Endpoint` states where and how to connect; `Channel.connect` returns a
`Channel` only after that connection is established, and the connected value
carries bytes.

| endpoint | scheme | how it is established |
|---|---|---|
| `.tcp host port readSize` | `nats://` | one `LeanIn.Net.Tcp.PinnedClient`; no framing is added, every read is the carrier's chunk and every write is one whole buffer |
| `.tls host port config readSize` | `tls://` | connect TCP, read the server's plaintext `INFO` greeting with this package's `Tls.readPreface`, then upgrade that same handle with `Tls.start` |
| `.ws host port target readSize` | `ws://` | connect TCP, render the Upgrade with `Http.WebSocket.Handshake.renderRequest`, parse and validate the `101` response, and carry masked frames over that client to `target` |
| `.wss host port config target readSize` | `wss://` | connect TCP, complete verified TLS with `Tls.start`, then run the same Upgrade and frame session inside the verified stream |

`readSize` defaults to `65536` on every endpoint. On a byte route it bounds one
public read — the carrier's cancelable read owns its own size and the channel
trims the result, holding the suffix for the next read; on a WebSocket route a
message payload is delivered whole and `readSize` does not bound the layer's
internal reads. `target` defaults to `/`.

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
  layer's `.timeout`.
- `read? : Channel → Task.EAsync OperationError (Option ByteArray)` — the next
  chunk, one binary message payload on a WebSocket route, or `none` at end of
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
  connection. A second close after a successful one succeeds without closing
  again, so the peer observes one close exchange on every route.

A pinned route belongs to the carrier loop that connected it. `Channel.connect`
must run on that loop, and every later read, write and close on the channel must
run there too: the pinned client binds at connect to the executor and worker
that ran it and refuses a step from any other carrier through
`LeanIn.Net.Error.io`, carrying the text
`PinnedClient: operation is not on its owning carrier`; the channel reports that
refusal unchanged, while a step on the owning carrier carries its bytes as on
any other route. A whole program under one `LeanIn.Runtime.run` call is on
that loop, and a channel that must outlive one call is opened under
`Runtime.withCarrierLoop` and used through `Runtime.runOn`. `Client.start` opens
one channel, so it carries the same precondition.

`Channel.Error` keeps establishment stages apart: `.connect` carries
`LeanIn.Net.Error`, `.tls` carries this package's `Tls.Error`, and `.websocket`
carries `WebSocketError`. A read, write or close after establishment reports
`OperationError`, whose `.transport` carries the byte carrier's typed cause and
whose `.websocket` carries the WebSocket layer's `WebSocketError`, with its
lower cause still nested inside `.transport`. No frozen message is parsed to
recover a category.

Both `Channel.Error.websocket` and `OperationError.websocket` now carry this
package's `WebSocketError`, replacing the former `LeanIn.Net.WebSocket.Error`
payload. Callers matching that former type should match `WebSocketError`
instead; the outer `.websocket` category and typed protocol, transport, bounds,
busy and release-failure causes remain.

`Channel` also no longer re-exports `LeanIn.Net.Tcp` or `LeanIn.Runtime.Time`
(and LeanIn v0.18.0 no longer provides `LeanIn.Net.Tls` or
`LeanIn.Net.WebSocket`); downstream importers must import the modules they use
directly.

## The client

`Nats.Transport.LeanIn.Client.start` opens one `Channel` and drives one
`Nats.Client.Session` over it. `Config` holds the endpoint, an optional
credential, the signer, the request-inbox token, the connect deadline and the
reconnect policy fields:

```lean
structure Config where
  endpoint : Endpoint := .tcp "127.0.0.1" 4222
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
trust configuration are stated once. There is no URL parser and no second copy
of those fields.

`start` reads the server's `INFO`, feeds it to the session, writes the
`CONNECT` the session produced, and then issues one connection flush: the
`PING` follows `CONNECT` on the same socket and the server's `PONG` proves it
parsed the handshake. A successful `start` means the peer answered, not merely
that the socket took bytes. The greeting wait is bounded by
`connectTimeoutMs`; a listener that accepts and never speaks is closed rather
than left half-open.

Once the handshake completes, one reader drives the channel and every
transition — a caller command or a read — runs under one LeanIn-task gate with
its effects in order. A write is written whole before that transition's next
effect, and no second writer can appear between them. Deliveries go to the
mailbox of the sid they name; session reports go to one event mailbox; both are
unbounded FIFOs. The client runs on the caller's carrier loop rather than an
executor or a second engine gate: the caller runs that loop with
`LeanIn.Runtime.run`, and the package's one reader and owner queue serialize
the session's transitions on it.

An established carrier's read or write failure is a loss, not an end. The
package records the cause, resets only the connection-local state through
`Nats.Client.Session.onLoss`, and asks the shared `Nats.Client.Recovery` policy
whether the loss is retried, which attempt comes next, how long its wait may
take, whether a pending publish still fits the offline writer, and in what order
a replacement replays retained state. A retry waits the fixed wait plus a jitter
sample — the `tls` bound on the direct-TLS and `wss://` carriers — dials the
retained `Endpoint`, answers the replacement's `INFO`, replays the retained
subscriptions, then writes the publications accepted while offline, then
re-arms the flushes the caller queued — the replay order the shared
`Nats.Client.Recovery` policy states. This
package keeps the dialling, timers, LeanIn task scheduling, I/O and carrier error
mapping.

Not every end is a loss. A parser refusal of a malformed frame remainder, a
WebSocket protocol/text/bounds refusal, a greeting that demands a credential none
was supplied for (`.handshake .authRequired`), a command refusal, and a failed
caller effect stay terminal. Other initial establishment/greeting failures are
retry-eligible when `Config.retryOnFailedConnect := true`. A drain asked for while
reconnecting ends the client with `ClientError.reconnecting` rather than a
completed drain,
`Config.allowReconnect := false` reports the loss's own cause, and an exhausted
budget reports `ClientError.noServers` with the attempt count. The lifecycle is
reported apart from `nextEvent`: `Client.nextReconnectEvent?` pops at most one
latest `ReconnectEvent` — `.reconnecting attempt cause`, `.reconnected`, or the
terminal `.closed cause attempts` — and unread events coalesce into that slot
instead of stalling retries. `retryOnFailedConnect` defaults false, so an
ordinary `start` reports a failed first attempt; when it is true, a
retry-eligible failure returns a live client that reports attempt one and
retries to a successful initial session. `Config.reconnectBufferBytes` is a
pre-append threshold of 8 MiB of serialized wire bytes by default, so an
admitted command is appended whole.

`ClientError` names the layer that failed: `.connect`, `.connectTimeout`,
`.tls`, `.handshake`, `.command`, `.transport`, `.protocol`, `.peerClosed` and
`.flushTimeout`, each carrying the lower typed value where one exists, plus the
reconnect causes `.noServers`, `.reconnecting`, `.flushConnectionClosed` and
`.reconnectBufferExceeded`. `.fetchRequest`
reports a pull refused before anything was sent — a stream or consumer name that
is not a single subject token, or a request the encoder will not write.
`.unsupportedScheme` is declared (`Client.lean:205`) and matched by
`ClientError.message` (`Client.lean:241-242`, whose text says the client
connects `tcp`, `tls`, `ws` and `wss` endpoints) but never constructed at this
revision. It promises no scheme-rejection route: the client accepts the four
`Endpoint` constructors and parses no URL.

The public operations are:

- `Client.start` (the configuration above; the `Client.Testing` constructors
  supply a fetch or recovery clock for tests)
- `Client.publish client subject payload (headers : Option Nats.Headers.HeaderBlock := none)`
  emits a `PUB` when `headers` is `none` and an `HPUB` when the block is `some`,
  preserving the transition's effect order.
- `Client.subscribe client subject (options : Nats.Options := {})
  (queueGroup : Option String := none)` — returns a `Subscription` whose
  `Subscription.next` takes the oldest message, then `none` after
  `unsubscribe` or the client's end. `options` bounds its queue; `queueGroup`
  names the queue group the session writes beside the subject in `SUB`, and
  `none` is an ordinary subscription that receives every message on the
  subject. A group that is not one subject token is refused with the session's
  typed `queueGroup` cause before any effect exists; subscriptions with the same
  subject and group share that subject's deliveries, so a message reaches one
  of them rather than each.
- `Client.unsubscribe client subscription` — sends `UNSUB`, removes the sid
  from delivery routing and ends that subscription's mailbox after its queued
  prefix.
- `Client.request client subject payload timeoutMs headers?` — allocates a
  request inbox and handle, settles on its own handle, and returns the core's
  `Nats.RequestResult`: an answer, `.timeout`, `.noResponders`, or `.closed`
  with the close's cause. An optional `Nats.Headers.HeaderBlock` travels on the
  request's own publish.
- `Client.flush client timeoutMs?` — absorbs the connection's numbered flush
  into the session and completes only when its own `PONG` arrives; an expired
  deadline is `.flushTimeout` while the core's id stays pending.
- `Client.drain client timeoutMs?` — enters the session's `draining` phase,
  waits for pending requests and its own flush, or closes cleanly at the drain
  deadline.
- `Client.close client` — abrupt: settles pending requests as `.closed`, hands
  over the queued prefix and releases the channel; no drain `PING` is sent.
- `Client.fetch client stream consumer
  (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000)` —
  one-shot JetStream pull: publishes the consumer-next request on one
  `FETCH.<inboxId>.<counter>` inbox, returns the bounded
  `Nats.JetStream.Fetch.Batch` with the status that ended it, and withdraws the
  inbox on every completion, refusal and deadline path. A deadline keeps the
  partial prefix; an inbox this open client refuses to withdraw is returned as
  that refusal rather than the batch.
- `Client.nextEvent client` — the next recoverable session event, or `none`
  once the client ended and the queued events were taken.
- `Client.nextReconnectEvent? client` — the latest connection-lifecycle
  observation, or `none` once that stream is closed. `ReconnectStatus` is
  `.reconnecting attempt cause`, `.reconnected` or the terminal
  `.closed cause attempts`, and `ReconnectEvent` also carries how many unread
  events it coalesced. It is separate from `nextEvent`, so a caller that reads
  no lifecycle event does not stall retries.
- `Client.waitClosedDetailed client` — the latched terminal cause, replayed to
  every later caller; `none` is a clean end.

`Client` and `Subscription` are abstract types built from private specs: only
`Client.start` constructs a `Client`, and only `Client.subscribe` constructs a
`Subscription`. A caller cannot build either value, reach the carrier queue,
the mailboxes or the terminal cells, or fabricate a sid; it can call the named
operations, read `Subscription.subject` and `Subscription.sid`, and take
deliveries. The responder type is sealed the same way: only the service entry
points make one, and it exposes only `Responder.client`, `Responder.drain` and
`Responder.nextFault`.

A terminal end is latched once: the first typed cause is recorded, pending
requests and flushes settle, the mailboxes end, and the channel is released.
Later cleanup never replaces the recorded cause, and other public commands after
that end are refused with the session's typed phase refusal before they write; a
later `Client.close` replays a stored release failure instead.

A caller runs the client program with `LeanIn.Runtime.run` on an executor it
created; this package owns no executor, and every public computation is
`LeanIn.Task.EAsync` on a typed error channel.

## Service runtime, dispatch episodes and machine handlers

A service invocation dials its own `Nats.Transport.LeanIn.Dispatch` episode
from the caller-supplied `Client`'s connection configuration and returns a
sealed `Responder` whose public surface is `Responder.client`,
`Responder.drain` and `Responder.nextFault`. The supplied `Client` is the
caller-side handle and `Responder.client` returns that same value; the
responder's subscriptions and answer publications live on the episode's own
connection, not on the supplied client's connection. The episode observes the
supplied client's terminal state through `Client.waitClosedDetailed`, so an
abrupt `Client.close` ends the responder; the client's terminal hook waits for
the episode teardown to finish before the close returns (unless it already runs
on the responder's thread). Several invocations may serve one process, each
with its own episode and dedicated carrier loop. Because a LeanIn client
negotiates `echo:false` with a protocol-1 server, a caller must request on a
different client.

**The dispatch episode.** One episode is owned by one carrier from birth over a
`ByteTransport`. Plain TCP dials `LeanIn.Net.Tcp.PinnedClient` and uses
`PinnedClient.transport`; direct TLS dials the same client, reads the plaintext
`INFO` preface with `Tls.readPrefaceUntil`, upgrades the same handle with
`Tls.start`, and uses `Tls.Stream.transport`. The unified `Task`/`IO` owner loop
on that carrier is the sole reader and sole writer of the connection. The core
`Nats.Client.Session.State` and the service session state are owner-only values
advanced only in the owner lane - there is no service model mutex - and control
items (subscribe, unsubscribe, publish, flush, close, observation), home ready
and done events, read-outcome wakes, return-item wakes and batch-completion
signals ride the control ring of a bounded `Handoff Unit Control` (data ring
capacity one, control ring capacity 64), drained in a bounded prefix per owner
turn without parking and with each taken item charged to its in-flight count
until settled. A persistent reader feeds read outcomes to `Session.feed` in
arrival order; transport loss or a protocol/feed failure ends the episode
through the typed retry path and closes all subscription homes with it.

**The bounded handoff surface.** The episode's queues are built on the public
opaque `Nats.Transport.LeanIn.Dispatch.Handoff (α γ : Type)`, a bounded
data/control handoff over `LeanIn.Runtime.LaneHandoff.Mpsc` with operations
`new`, `attachOwner`, `tryOffer`, `offer`, `tryOfferControl`, `offerControl`,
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
settles parked producers as `.closed`.

The two episode handoffs are `controls : Handoff Unit Control` (data capacity
one, control capacity 64) and `returns : Handoff ReturnItem Unit` (data capacity
16, unused control capacity one). The owner attaches its strict `SharedWake`
owner wake route to `controls` with `attachOwner`/`awaitOwner`; `returns` has no
owner wake route, and an accepted return offers `Control.wake` on the controls
lane so the owner sees it. Terminal teardown seals both admission cuts, fails
queued control callers, discards residual return items, settles every taken
in-flight count, destroys both handoffs and closes the `SharedWake` owner
registration last.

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
  LeanIn.Task.Async (Option Nats.Msg)
PullSubscription.ack (subscription : PullSubscription) :
  LeanIn.Task.Async Unit
Episode.observeSubscription (episode : Episode) (sid : String) :
  LeanIn.Task.EAsync Error (Option SubscriptionObservation)
Episode.takeWorkerCleanupFaults (episode : Episode) :
  LeanIn.Task.Async (List SubscriptionFault)
```

`SubscriptionAffinity` is `.bound` (the default: one owner-created per-home
`ExternalWorker` running handler bodies off the connection owner lane) or
`.shared` (the fixed pool of four capacity-one `ParkedLane.Home` handler lane
homes, each attached to its own fixed single-worker handler executor lane; no
per-subscription order promise). A bound home accepts at most one unacknowledged
delivery at a time, and each bound or shared delivery runs under a fresh
per-delivery fault token. `subscribePull` creates a caller-owned pull home over
one capacity-one `Handoff Nats.Msg Unit`: the caller's first `take` attaches a
strict owner wake route built from its calling context, announces home
readiness, awaits owner work on the handoff and takes one data batch of one
message, and `ack` announces home completion and settles the taken item's
in-flight count. Unsubscribe and episode teardown seal both admission cuts so an
already accepted message remains readable by `take` before a later `take`
observes closure and returns `none`. `options` is the subscribe-time
`Nats.Options` queue policy carried to the core session's interest and applied
by the core `Queue.receive`: capacity and byte-cap drops are counted by the core
`dropped` counter with its edge-triggered `slowConsumer` reports, and the core
subscription queue is the only FIFO/drop store. `block` is a compatibility
policy only (one pending message outside the queue, later arrivals counted as
drops), not per-subscription backpressure, and whole-connection read
withholding is not offered by this transport. Handler results travel on the
data ring of the episode's bounded `Handoff ReturnItem Unit` with a single owner
receiver; an accepted return signals `Control.wake` on the controls lane, and
the owner takes one return item with `takeDataBatch 1` only when no control is
queued and no batch is active, settling the taken item's in-flight count once it
is applied or handed to the batch. An ack or scoped home/worker fault releases
the home or worker inline, while a service completion or pending-id fault runs
as one owner-lane batch that writes queued publications in order, then applies
the core completion transition and writes the answer. A handler computation that
fails (on its first step or after an await) reports one typed fault scoped to its
home/worker; the subscription keeps serving (keep-serving, not unsubscribed)
while siblings and the connection continue. Pull `take`/`ack` failures belong to
the caller's computation.

`Episode.observeSubscription` returns an owner-lane read-only snapshot:
`SubscriptionObservation` has fields `sid`, `queued`, `blocked`, `received`,
`delivered`, `dropped`, `slowConsumer`, `slowConsumerReports`, `inFlight`,
`faults` and `lastFault : Option SubscriptionFault`, where `SubscriptionFault`
has `sid` and `message`. Live bound-worker cleanup failures reach this
observation; a failure that arrives after the control lane closes, or that is
still undrained at terminal close, is retained and drained once by
`Episode.takeWorkerCleanupFaults`, whose read-only ledger survives close and
returns only new faults per call. `Episode.waitClosed` stays non-blocking: it
does not wait for pending background bound-worker shutdown tasks and surfaces
only an already-completed terminal-scan failure (as `Error.protocol` with the
`worker cleanup failed` text); late failures remain retrievable through
`takeWorkerCleanupFaults`. Observation changes no runtime decision.

**Handler bodies.** A `DeliveryHandler` is
`Nats.Msg → LeanIn.Task.Async Unit`. Handler bodies execute off the connection
owner lane: service handlers are spawned through `runHandlerTask` on one of the
responder's `ServiceHandlerPool` executors, bound push handlers run on their
subscription home's dedicated `ExternalWorker` thread, and shared push handlers
run on the episode's fixed pool of four `ParkedLane.Home` handler lanes, each
on its own single-worker executor. Handler bodies must still park or await
through LeanIn's task awaits and joins rather than block inline; a synchronous
blocking call occupies only the worker running it (the bound home's worker or
one shared handler-lane worker), never the owner lane, so sibling homes and the
connection keep progressing while that worker is occupied.

The five entry points, all in `Nats.Transport.LeanIn.Service`, are:

```lean
Service.start (client : Client) (service : Nats.Service.Service)
  (subjects : List String) : LeanIn.Task.EAsync ClientError Responder
Service.startMachine {Env : Type} (client : Client) (env : Env)
  (bundles : List (MachineHandler Env)) (subjects : List String) :
  LeanIn.Task.EAsync ClientError Responder
Service.startWildcard (client : Client)
  (service : Nats.Service.Wildcard.Service) (subjects : List String) :
  LeanIn.Task.EAsync ClientError Responder
Service.startQueueGroup (client : Client) (service : Nats.Service.Service)
  (subjects : List String) (queueGroup : String) :
  LeanIn.Task.EAsync ClientError Responder
Service.startMachineQueueGroup {Env : Type} (client : Client) (env : Env)
  (bundles : List (MachineHandler Env)) (subjects : List String)
  (queueGroup : String) : LeanIn.Task.EAsync ClientError Responder
```

`startWildcard` is the third no-group route and takes no queue-group parameter
at all. It serves `Nats.Service.Wildcard.Service` through the same dispatch
episode model, subscribing one subscription per distinct supplied pattern with
no queue group. Each handler whose pattern matches an arriving subject runs once
per request even when registered patterns overlap: the earliest registered
matching pattern (`owningPattern`) owns the concrete subject, and copies
delivered to the other matching subscriptions are dropped. The five service
routes serve `tcp://` and `tls://` endpoints; `ws://` and `wss://` return
`ClientError.unsupportedScheme` and remain deferred for the service routes.
The supplied client supplies the endpoint, TLS trust configuration, credential,
signer, inbox id, reconnect policy and timeouts; the responder connection is
the episode.

The ordinary pair (`start`, `startMachine`) has no queue-group parameter; the
grouped pair (`startQueueGroup`, `startMachineQueueGroup`) adds
`queueGroup : String` as its last parameter.

`start` and `startQueueGroup` run `Handler.respondWithPublish` through the
`exactIoRoute` handler computation. The handler receives
`publish(subject, payload)`, which queues that subject and payload locally and
returns; the accepted entry's result carries that ordered list as one typed
return item. The owner batch writes each queued publication in order and awaits
its completion before applying the core completion transition
(`Nats.Service.Session.completeWith` on the exact routes) and writing the
answer; the peer therefore sees queued publications before the answer. Each
call to the publisher must finish before `respondWithPublish` returns;
retaining or forking it for post-return use is unsupported and has no
publication or drain guarantee. A failed queued publish stops the tail,
retires the request without an answer, and reports one typed publication fault;
drain waits asynchronously for queued publishing and its fault callback while
the owner loop keeps draining controls and return items. The IO routes `start`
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

Handler-publish behavior for the IO `start` and `startQueueGroup` routes is
covered by `L4-service.contract.md`; wildcard routing and overlap by the
`wildcard` and `overlap` selectors, and service direct TLS by the slow `tls`
selector. The service driver's selectors are `service`, `machine`, `drain`,
`failure`, `wildcard`, `overlap`, `tls`, `c2` and `service-without-hp4`;
`service-without-hp4` runs the service relations without HP4. The dispatch
driver's selectors are `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec`;
they cover ordered delivery across wake boundaries, handler execution and
sibling progress, pull-home affinity and bounded-queue observation, per-home
fault scoping, queue-group distribution, end-to-end per-subscription ordering
over a real broker, and the distinct connection exit causes. The dispatch
driver's focused additional selectors are `hoff`, `shared`, `hoff-source`,
`cleanup-fault`, `hoff-owner`, `hoff-destroy`, `pull-close` and `return-queued`:
they cover the public bounded `Handoff` surface, shared-affinity delivery, the
source-level absence of the replaced handoff scaffolding, retained bound-worker
cleanup-fault observation, pull-home readability after close, and queued return
processing while an owner batch is held. `scripts/check.sh` builds all five
drivers and runs the dispatch selectors `ar`, `ha`, `hc`, `hb`, `hw`, `hf`,
`hq`, `hd` and `ec` and the service `service`, `machine`, `drain` and `failure`
selectors by default; `tls` is in the slow set. The eight focused dispatch
selectors above are available as named commands on the dispatch driver and are
not wired into that default selector list.

A JetStream transport adapter is present at
`NatsTransport/LeanIn/JetStream.lean`: `publishWithAck` publishes one message
with a `Nats-Msg-Id` header and returns the stream's classified
acknowledgement, and `submit` subscribes the caller's application inbox,
publishes the submission's work request, and joins the acknowledgement with the
application's result under one absolute deadline. The adapter is not an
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
package carries ordinary publish, subscribe, request, flush, drain and close,
plus the four channel carriers.

## Contract commands

The channel, client, service, dispatch and JetStream drivers are non-default
targets. Build a driver by target name, then run one selector. These are the
commands from the contracts' own `Focused runs` blocks, run from the repository
root:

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
| `ws3`–`ws5` | a malformed target is refused before the Upgrade with no peer bytes, a malformed server frame refuses the read and closes the channel for writes while a text refusal stays non-fatal, and a selected extension that was not offered is refused before the session starts |
| `ws6`–`ws8` | adapter head-suffix acceptance, failed-Upgrade release-failure reporting and fatal-session release-failure reporting |
| `ws9`–`ws11` | a closing adapter session fences overlapping closes, receives and writes |
| `ws12`, `ws13` | a cancelled WebSocket receive retains its pending pong, before the write and during an in-flight send |
| `ws14`, `ws16` | the adapter's byte-stream view: mixed message-level and view reads deliver contiguous non-duplicated octets with the retained suffix bounded by the request, and view writes fragment into ordered complete masked binary messages at `writeFrameBytes` with an empty write adding no frame |
| `ws15`, `ws17` | the adapter's byte-stream view close: an observed peer Close is ordinary sticky end of stream while post-close view writes and flushes fail `.transport .closed` without emitting a frame, and `peerCloseInfo?` reports the validated peer close code and reason |
| `wsf` | raw WebSocket framing tolerance against a plaintext broker listener: a PUB protocol header or payload split across two binary WebSocket messages stays one MSG, and a batched PUB plus PING answers MSG before PONG |
| `wss1`, `wss2`, `wss3` | verified WebSocket delivery, untrusted chain, nested failure after TLS and Upgrade |
| `can5` | two sequential closes succeed with one peer close exchange |
| `lbc1tcp`, `lbc1tls`, `lbc1ws`, `lbc1wss` | a stop ends a pending read and consumes no byte |
| `lbc2tcp`, `lbc2tls`, `lbc2ws`, `lbc2wss` | an expired deadline ends a pending read and consumes no byte |
| `lbc4ws`, `lbc4wss` | a caller deadline crosses a pending WebSocket ping/pong |
| `l1c1`–`l1c4` | public read admission on all four routes: overlapping reads refuse while the first reader keeps the peer bytes, stop and deadline recovery, end-of-stream release and operation-error release |

With no selector the channel driver runs only the four success contracts —
`tcp1`, `tls1`, `ws1` and `wss1` — and prints a summary line for each. It is
not a fifth scenario and does not run the failure or cancellation selectors.

The client driver's selectors:

| selector | what it drives |
|---|---|
| `tcp` | the accepted plaintext route, the handshake `CONNECT`, the greeting deadline, effect ordering, subscriptions and request/reply, plus grouped delivery: two public clients subscribe to one subject with the same explicit queue group, and one request reaches exactly one of them |
| `tls` | the accepted direct-TLS route, the gated handshake, the preface deadline, the TLS2/TLS3/TLS5/TLS8/TLS9 refusal and termination relations, and the real broker's per-subscription deliveries over direct TLS |
| `lifecycle` | unsubscribe, events, request deadlines, no-responders, close, numbered flush, drain and abrupt close |
| `errors` | typed establishment, transport, protocol and terminal failures, including the latched terminal result |
| `ws` | the plaintext WebSocket route through the public client |
| `wss` | the verified WebSocket route and its typed establishment failures |
| `fetch` | public `Client.fetch` against a controlled loopback peer: the `FETCH` inbox, the bounded batch and terminal status, the local deadline's partial prefix and inbox withdrawal; it reaches no broker |
| `cross-call` | one client opened under a carrier loop, with two requests issued through separate `Runtime.runOn` calls each returning its own answer |
| `released-loop` | a client whose owning carrier loop was released: a public publish and a public close report the typed closed cause |
| `reconnect-replay` | one established loss on each of `tcp`, `tls`, `ws` and `wss`, with the first replacement ending before its greeting and a later one greeting; the publication accepted after the loss is replayed on the replacement after the retained `SUB`, on that same connection, and the final flush is acknowledged |
| `reconnect-controls` | the initial-retry controls on plaintext `tcp`: the default reports a retry-eligible failed start after one attempt, an explicit opt-in announces attempt one and retries to a usable session across a replacement, a non-retryable authentication refusal stays terminal, and two replacement attempts that each miss their greeting deadline end with exactly `.closed (some .noServers) 2` after three accepted connections |

With no selector the client driver runs only `tcp`, `tls`, `lifecycle` and
`errors`; `ws`, `wss`, `fetch`, `cross-call`, `released-loop`,
`reconnect-replay` and `reconnect-controls` are named selectors of their own,
and `reconnect-controls` takes `l6`, `l7` or both. The `tcp` contract's
`Focused runs` block also unsets the test-only `NATS_LEANIN_C4_TEST_MODE` seam
before building and running.

The service driver's selectors are `service`, `machine`, `drain`, `failure`,
`wildcard`, `overlap`, `tls`, `c2` and `service-without-hp4`. The `tls` selector
drives public `Service.start`, `Client.request`, `Responder.drain` and
`Client.close` over verified direct TLS against a run-generated certificate
(TLS7). With no selector it runs `service`. `Focused runs` commands, from the
repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service service'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service machine'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service drain'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service failure'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls'
```

The dispatch driver's selectors are `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`,
`hd` and `ec`; all nine run in `scripts/check.sh`'s default
`leanin-nats-transport` gate. Its focused additions are `hoff`, `shared`,
`hoff-source`, `cleanup-fault`, `hoff-owner`, `hoff-destroy`, `pull-close` and
`return-queued`; they are named commands on the same driver, are not wired into
`scripts/check.sh`, and have their focused commands in
`tests/L7-dispatch-model.contract.md`. With no selector it reports the
unknown-selector usage error and exits 2; every scenario is named. `Focused
runs` commands, from the repository root:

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
exchange against the same connection id. The `wss://` fixtures generate a
run-local authority and peer certificates the same way.

The package's thirty-five contract files under `tests/` are observations of that
broker build, those peer behaviors, the test-defined transports and those
fixture certificates — not a promise about another server version, a proxy or a
trust store this repository does not run.

The package's TLS boundary coverage observed on this pin is the channel
`tls1`–`tls8` and `wss1`–`wss3` selectors, the channel `wsf` framing probe, the
public-client `tls` selector, and the public-client WSS1–WSS4 contracts. Channel
WSS2 (C11) passes with the exact TLS refusal
`the server's certificate chain did not verify`; the untrusted connection
receives no Upgrade. The client `tls` selector carries the TLS2/TLS3/TLS5 ports
(an unrelated authority's exact chain refusal, a leaf naming another address's
exact host mismatch, and a plaintext tail refused as `ClientError.tls (.connect
_)`) and the TLS8/TLS9 ports (a pending flush and an idle passive close each
reporting `ClientError.transport (.transport (.io _))` rather than the removed
TCP carrier's `.tls (.io _)`), while the service `tls` selector carries the
TLS7 direct-TLS drain and close. No broader TLS or server claim follows from
these selectors.

## Trusted, not proven

The core's proofs are the core's evidence. This package adds no theorem.
It trusts LeanIn's native layer: libuv and LeanIn's `netuv` shim for socket
connect, send, receive and shutdown; this package's `Tls.lean` driving the
directly required `sc_tls` v0.7.0 session and its `openssl` bridge for the
verified `tls://` and `wss://` routes; and
`Http.WebSocket.Frame` and `Http.WebSocket.Message` for framing, reassembly and
the message bounds. OpenSSL makes the trust, chain and host-name decisions, and
the contracts observe the refusals and the accepted connections rather than
proving that a peer was verified.

No TLS decision on this path is attributed to the core; the one OpenSSL session
is the directly required `sc_tls` v0.7.0 library's, reached through this
package's `Tls.lean`. The caller's host is the name the certificate must carry,
`Tls.Config.caFile` is an additional PEM trust anchor, and there is no setting
that skips verification.

## Limits

- An established connection that drops is retried on every carrier —
  `nats://`, `tls://`, `ws://` and `wss://` — through the shared
  `Nats.Client.Recovery` policy: the replacement replays the retained
  subscriptions, then the publications accepted while offline (bounded by
  `Config.reconnectBufferBytes`), then the flushes the caller queued.
  `Config.allowReconnect := false` keeps the loss terminal at its typed cause,
  `Config.retryOnFailedConnect` defaults false, so an ordinary `start` reports a
  failed first attempt. When enabled, other initial establishment/greeting failures
  are retry-eligible; among greeting failures, only a greeting that demands a
  credential none was supplied for (`.handshake .authRequired`) remains terminal.
  A malformed frame remainder, a WebSocket protocol/text/bounds refusal, a command
  refusal, a failed caller effect, and a clean close or drain are not retried. Its
  evidence is the
  `reconnect-replay` selector's controlled loopback peers and run-generated
  certificates — one established loss on each of `tcp`, `tls`, `ws` and `wss` —
  together with the `reconnect-controls` selector's controlled plaintext `tcp`
  peer, which covers the initial-retry controls and the exhausted replacement
  deadlines on that one carrier and claims no carrier coverage of its own: not
  a broker, a proxy, a remote cluster, a client certificate, or a periodic
  heartbeat, none of which this recovery adds.
- `Client.publish client subject payload (headers : Option Nats.Headers.HeaderBlock := none)`
  emits a `PUB` for `none` and an `HPUB` carrying the block for `some`.
- The five service entry points are present: `start`, `startMachine` and
  `startWildcard` for the no-group routes, and `startQueueGroup` and
  `startMachineQueueGroup` for the queue-group routes. Each route dials a
  dispatch episode over `tcp` or `tls` from the supplied client's connection
  configuration; `ws` and `wss` are refused with `.unsupportedScheme` and remain
  deferred for service routes. `start` and `startMachine` subscribe exact
  subject keys only, and `startWildcard` subscribes the supplied patterns with
  no queue-group parameter. Handler publishing on the IO `start` and
  `startQueueGroup` routes is covered by `L4-service.contract.md`; the
  per-home fault scoping, queue-group distribution, and end-to-end per
  subscription ordering contracts are pinned by the dispatch driver's `hf`,
  `hq` and `hd` selectors, and the lane-handoff queues, shared delivery,
  replaced-scaffolding absence, retained cleanup-fault route, pull close and
  queued return by its focused `hoff`, `shared`, `hoff-source`, `cleanup-fault`,
  `hoff-owner`, `hoff-destroy`, `pull-close` and `return-queued` selectors. The
  service driver's selectors are `service`, `machine`, `drain`, `failure`,
  `wildcard`, `overlap`, `tls`, `c2` and `service-without-hp4`; the gate runs
  `service`, `machine`, `drain` and `failure` by default and `tls` in the slow
  set. The dispatch driver's selectors `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`,
  `hd` and `ec` run by default; the eight focused additions above are not wired
  into that default list. The JetStream transport adapter
  (`NatsTransport/LeanIn/JetStream.lean`) provides `publishWithAck` and
  `submit`. Key-value and object/object-chunk are reached only through the
  test-local hosts and brokers in
  `NatsTransportLeanInTest/ContractJetStream.lean`, not through a package host,
  broker or route. Handler request/reply remains unclaimed on this pin, tracked
  by leanin#73.
- `scripts/check.sh` builds the five contract drivers and runs the plain TCP
  and WebSocket channel selectors, the client's `tcp`, `ws`, `lifecycle`,
  `errors`, `cross-call` and `released-loop` selectors plus the `fetch` run, the
  service `service`, `machine`, `drain` and `failure` selectors, the dispatch
  driver's `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec` selectors,
  and the broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`,
  `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`); the
  channel TLS/`wss://` selectors and `wsf` probe, the client `tls`/`wss`
  selectors and the service `tls` selector are in the slow set
  (`scripts/check-slow.sh` or `NATS_LEAN_SLOW=1`). The client's
  `reconnect-replay` and `reconnect-controls` selectors are not in that list, so
  the gate does not run the recovery or the retry-control contracts; their
  focused `Running` commands are in
  `tests/L5-client-reconnect-replay.contract.md` and
  `tests/L6-client-reconnect-controls.contract.md`. The dispatch driver's
  focused `hoff`, `shared`, `hoff-source`, `cleanup-fault`, `hoff-owner`,
  `hoff-destroy`, `pull-close` and `return-queued` selectors are also focused
  additions not in that default list, with focused commands in
  `tests/L7-dispatch-model.contract.md`.
- The test-only `Client.Testing.startWithFetchClock` and
  `Client.Testing.startWithRecoveryClock` constructors take a clock; neither is a
  second production configuration, and `Client.start` takes no clock argument.
