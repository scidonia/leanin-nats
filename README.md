# leanin-nats

A NATS client written in Lean 4.

## Status

The client protocol and the client model above it are implemented as pure data,
and checked against byte strings; the service side's contract and responder
session are pure data too, with a handler's `IO` work in its `respond` and
`respondWithPublish` fields, and that side's evidence is its audited theorems
and their witnesses:

- `Nats.Wire` encodes the commands a client sends and decodes the frames a
  server sends, incrementally. The receive path grows one buffer and scans it
  as byte views, so an incomplete or malformed frame copies nothing and a control
  frame carries no message fields; a completed `MSG` or `HMSG` copies its whole
  frame once, and every message field is a view of that copy.
- `Nats.Info` reads the options object a server sends first: the fields a client
  has to respect, with unknown members skipped whole rather than searched for.
  It also reads the top-level `connect_urls` array as data — a list of
  `"host:port"` strings, or `none` when the member is absent — refusing a
  wrong-typed or malformed member; the core never dials or follows an advertised
  address.
- `Nats.Auth` reads a credentials file's JWT and user NKey seed, validates the
  seed's base32 encoding and its CRC16 checksum, extracts the JWT's user
  subject for the file, encodes a 32-byte user public key as the canonical NKey
  text, and binds a token, a user and password, an NKey (`nkey` and `sig`) or a
  JWT (`jwt` and `sig` when seeded, `jwt` alone when bearer) to the
  authentication fields `CONNECT` carries. The signature over the server's
  nonce comes from an injected signer; this module has no cryptography.
- `Nats.Connection` is the protocol machine: it consumes scripted server bytes
  and caller commands and returns the next state together with the effects a
  transport would carry out — bytes to send, a message to deliver, a flush
  acknowledged, a recoverable server error reported, the connection closed —
  with the subscription table, the flush correlation, the payload limit, the
  phase itself, the carrier's verified-TLS fact held as data, and the latest
  `INFO.connect_urls` list carried as data: the greeting sets it, a later `INFO`
  replaces it when the member is present and keeps the last list when it is
  omitted, and a disconnect clears it. That TLS fact decides whether a greeting's
  TLS demand is answerable and whether `CONNECT` declares `tls_required`
  (`Nats/Connection.lean:437`); the machine never dials or follows an advertised
  address.
- `Nats.Cluster` is the pure server pool a transport uses: `Address` parsing for
  `host:port` and bracketed IPv6, an ordered deduplicated `Pool` over advertised
  addresses and configured seeds, and cyclic next-server selection that prefers
  another known server when one exists. It names no `IO` and holds no socket.
- `Nats.Headers` and `Nats.Msg` read and write the header block an `HMSG` carries — the
  `NATS/1.0` line, an optional three-digit status and ordered `key: value`
  fields — keeping exact bytes and duplicate order, refusing a malformed or
  truncated block with `Nats.Headers.HeaderError`, and recognizing status 503 as
  `noResponders`. The status description and every field pair are
  ranges of the header view, which is itself a range of the message's own frame,
  so the parse copies no field. `HeaderBlock.encode` is the canonical writer: it
  emits exactly the `encodedSize` bytes, or refuses a block the parser could not
  have produced, so a caller supplies the typed value rather than wire bytes.
  `Nats.Headers.Builder` (exported by `Nats.lean`) adds the checked
  `HeaderBlock.fromPairs` constructor and the exact-byte-key
  `HeaderBlock.mergeFields`/`Nats.Headers.mergeHeaders` default-merge helpers. A
  delivered `Nats.Msg` carries the parsed block beside the payload, and every
  byte range in it lies within the message's frame.
- `Nats.Subject` is the name grammar: a publish subject is nonempty tokens with
  no wildcard, a subscription allows `*` as any whole token and `>` only as the
  last, a queue group and an inbox id are one token, and an inbox is
  `INBOX.<id>.<counter>`.
- `Nats.Subscription` and `Nats.Options` are a subscription's bounded delivery
  state: a FIFO with an item capacity (default 64), an optional encoded-byte cap
  and one of `dropNewest`, `dropOldest` or `block`. Every drop is counted,
  `block` holds at most one message outside the queue, and a full episode
  reports `slowConsumer` once.
- `Nats.Request` declares a request's outcome, `Except RequestError Msg`: an
  answer, the caller's deadline, status 503 or the close that ended it. The
  request instances themselves are tracked in `Nats.Client.Request`.
- `Nats.Client.Session` composes those above `Nats.Connection`: caller
  commands, server bytes and the caller's two deadlines go in; ordered sends,
  deliveries, events, request settlements and at most one close come out. A
  request answer is matched by its exact inbox; every other delivery enters its
  subscription's bounded queue. A caller `dequeue` hands over a queue head
  while the session is open, and a clean close hands over the remaining queued
  messages in FIFO order. A delivery reaches its subscription queue or a
  request settlement as the same `Msg` the decoder built, so the hand-over
  copies no message field.
- `Nats.Client` is the model's public entry point, with `Nats.Event` as the
  event type the session reports.
- `Nats.JetStream` is the JetStream layer. Its pure base layer carries the
  eight closed policy value sets (`RetentionPolicy`, `StoragePolicy`,
  `DiscardPolicy`, `CompressionPolicy`, `AckPolicy`, `DeliverPolicy`,
  `ReplayPolicy` and `PriorityPolicy`), the stream and consumer configuration
  JSON — including the stream's mirror and sources, republish, subject
  transforms (`subject_transform` on the stream and `subject_transforms` on
  its mirror and sources), direct-access flags, metadata, placement and
  compression, and the consumer's backoff schedule, filter subjects, pull
  batch bound, flow-control flag, idle heartbeat, `pause_until`, priority
  groups, priority policy and pinned-client timeout — the
  `$JS.API.STREAM` and `$JS.API.CONSUMER` administration subjects with their
  request bodies and typed success-or-error responses — including the stream
  purge, consumer pause and message-delete exchanges and the `$JS.API.INFO`
  account-info exchange — all derived from the checked API root
  `Nats.JetStream.ApiPrefix` (default `$JS.API`; a domain builds
  `$JS.<domain>.API` and an account-local mapped prefix any dotted-token root,
  while payloads and data subjects stay unchanged) — the ADR-37
  acknowledgement-subject parser and the acknowledgement bodies, the shared
  `Nats.JetStream.Ttl` encoder for the `Nats-TTL` header, the publish
  acknowledgement, a consumer's acknowledgement-pending and redelivery
  bookkeeping, a pull consumer's request options with their JSON body and typed
  statuses, and the pure receive machine that counts one fetch's batch. Beside
  those values sit the three merged modules: `Nats.JetStream.Get` (the
  `STREAM.MSG.GET` selector, request body and typed response),
  `Nats.JetStream.Kv` (the key and wildcard-filter grammar, the bucket mapping
  with `allow_msg_ttl`, the bucket-purge request/response model and the header
  block each mutation carries, including an optional `Nats-TTL` encoded by the
  shared `Ttl` module, beside the
  transport-neutral `Kv.Client` — bucket create, info/status, update, purge and
  delete, the put/create-if-absent/compare-and-update/delete/purge mutations,
  get and key existence, history, keys and key revisions, and the key, pattern
  and bucket watch — and the pure `Kv.Watch` model with its key state), and
  `Nats.JetStream.Object` (the metadata record,
  chunk layout and digest, beside `Object.Meta`, `Object.Chunk` with its
  incremental SHA-256 and streaming chunk framing, `Object.Transfer` with the
  streaming and resumable-upload values and pure rules, and the transport-neutral
  `Object.Client` — bucket create, status, update, seal and delete, whole-buffer
  and streamed put, whole-buffer and streamed get, object info with a chunk
  listing, resumable upload with its typed refusal, list and delete, object and
  bucket links, metadata update, and the metadata watch). The administration
  leaves, `Nats.JetStream.Api.Stream`
  and `Api.Consumer`, hold the administration exchanges those requests are built
  from, including the `STREAM.LIST`/`STREAM.NAMES` and
  `CONSUMER.LIST`/`CONSUMER.NAMES` page builders, the stream-purge exchange and
  the consumer pause exchange with `ConsumerInfo`'s optional `paused`,
  `pause_remaining` and typed `priority_groups` (`PriorityGroupState`) fields;
  `Nats.JetStream.Api.Msg` holds the
  `$JS.API.STREAM.MSG.DELETE.<stream>` subject, request and typed response, and
  `Nats.JetStream.Api.Account` holds the `$JS.API.INFO` subject, `AccountLimits`,
  `AccountInfo` and typed response (2.15.3 has no `$JS.API.ACCOUNT.INFO` or
  `$JS.API.ACCOUNT.LIMITS` subject); `Nats.JetStream.Api.Direct`
  holds the pure direct-get leaf — the `$JS.API.DIRECT.GET.<stream>` subject,
  selector validation and body, and raw response message decoder with typed
  `.success`/`.noMessageFound`/`.badRequest`/`.endOfBatch`/`.status` outcomes —
  and the `Api` umbrella re-exports the error object and every leaf. `Api.Stream`
  also carries the stream snapshot and restore exchanges: `StreamSubject.snapshot?`
  and `restore?`, `SnapshotRequest` and `RestoreRequest` with their checked
  bodies, `SnapshotResult` and `RestoreResult`, and `StreamState.empty` and
  `StreamState.toJson`; `Nats.JetStream.Snapshot` is the transport-neutral
  snapshot/restore client over them. Every leaf
  subject and request builder takes an optional trailing `ApiPrefix` defaulting
  to `.default`, so the `$JS.API...` subjects shown here are the default routes
  and a configured prefix replaces only that root; the default keeps every API
  subject, request body and data subject byte-identical. `ApiPrefix` is
  re-exported by `Nats.JetStream.Config`, refuses a non-token domain or a
  malformed/empty/wildcard prefix, and leaves reserved server domain names
  (`ACK`, `FC`, `EVENT`, `SNAPSHOT`) to the server.
  `Nats.JetStream.Admin.Client` is the transport-neutral client over those
  leaves and the `Nats.JetStream.Get` leaf: eighteen operations — stream
  create, info, update, delete, purge, list and names; consumer create, info,
  delete, pause, resume, list and names; account info and limits; and message
  get and delete — where each request is one bounded request/reply exchange and
  a listing aggregates the server-reported pages. Like the KV and object
  clients, it carries `apiPrefix : ApiPrefix := .default` (the object client's
  `create` takes that trailing parameter); the prefix addresses only JetStream
  API requests, so KV `$KV.<bucket>...` and object `$O.<bucket>...` data
  subjects, payloads and headers stay unchanged. The group's six audited results are the consumer
  model's well-formedness invariant and its settlement and redelivery rules, the
  receive transition's batch bound, and the delivery engine's pending-set
  invariant with its settled-prefix floor advance (`Nats/JetStream/Invariants.lean`).
  The value and model modules run no JetStream exchange; the delivery engine and
  the publish-acknowledgement and submit model are pure
  transitions with explicit time, answer and close inputs, and `Submit` has no
  audited theorem — its classification, correlation and retry identity are
  established by scripted checks. A submission carries an optional per-message
  `Nats-TTL` (`Submission.ttlNs`); `Submit.publishHeaders?` writes `Nats-Msg-Id`
  first and appends the encoded `Nats-TTL` from the shared `Nats.JetStream.Ttl`
  module, a retry keeps the submission and its TTL, and `Submission.headers?`
  refuses a sub-second TTL before any publish; the server still decides whether
  the stream allows per-message TTLs (`allow_msg_ttl`) and applies the TTL
  against `max_age`. The object store's chunk framer, incremental
  SHA-256 and transfer rules are pure, while its streaming `Source` and `Sink`
  are caller-supplied `IO` callbacks. The four clients sequence an operation into
  caller-supplied callbacks and hold no transport; the object client's `Broker`
  seam is a request, a publish, an acknowledged `publishAck` and a bounded
  `pullBatch`, the administration client's `Host` is one bounded request/reply
  exchange, and the snapshot/restore client's `Host` adds a publish and a
  subscribe with a bounded receive, `nextWithin`, and an `unsubscribe`; a
  host's snapshot delivery subscription must hold at least
  `Nats.JetStream.Snapshot.maxSubscriptionCapacity` (`32769`) queued messages,
  the worst-case `maxInflight + 1` offered by nats-server v2.15.3's clamps
  (`32 MiB / 1 KiB + 1`), and the example LeanIn host sizes each snapshot
  subscription to it. The root
  names the group's axiom gate, `Delivery`, `Submit`, `Get`, `Kv` and `Object`
  (`Nats.lean:32-37`) and imports the two administration leaves
  (`Nats.lean:29-30`) and the snapshot/restore client (`Nats.lean:31`); `Get`,
  `Api.Stream`, `Api.Consumer`, `Api.Msg`, `Api.Account`, `Api.Direct` and
  `Snapshot` are the JSON-bearing modules, and `Api.Stream`/`Api.Consumer` bring
  their configuration
  records into the closure while `Api.Msg`, `Api.Account` and `Api.Direct` are
  compiled through the `Api` umbrella by the checks' coverage module. The root
  does not import the KV, object and administration clients, the object metadata,
  chunk and transfer modules, or the transport-neutral runtime loops under
  `Nats/JetStream/Runtime/`.
  `Runtime.Push` carries the consumer's queue group in `Config.deliverGroup`,
  hands it to `Ops.subscribeWithQueue` (whose default ignores the group and
  delegates to `subscribe`), and bounds concurrent handler invocations with
  `Config.maxInFlight`: `none` is unbounded and publishes each settlement when
  its handler completes, `some n` takes a slot before dispatch and publishes
  every settlement — the explicit acknowledgement, failure negative
  acknowledgement, `.term`, `working`, cumulative `.all` acknowledgements once
  the completion frontier allows them, and deferred retries — in
  consumer-delivery order, and `some 0` is refused before subscribing with
  `invalid Push config: maxInFlight must be positive`. Ungrouped push `.all`
  with `maxAckPending := none` settles cumulatively through that frontier, while
  `.none` is dispatch-only and publishes no settlement; grouped non-explicit
  policies and `.none` or cumulative policies with a finite `maxAckPending` are
  refused before subscribing as `.handler` failures beginning
  `invalid Push config:`. Raw `Push.run` retains `.flowControl` accounting like
  `.all`.
- `Nats.Service` is the responder side. Apart from its gate module, it depends on
  `Nats.Wire`, `Nats.Subject` and `Nats.Headers` alone. A subject key routes to a
  `Handler` that carries the contract its answers uphold: `accepts` says which
  request payloads it takes at all, `relates` says which response header block and
  bytes satisfy it for a given request payload, and `respond` is concrete `IO`
  work receiving the inbound request's optional header block and returning an
  `Answer` — a typed `Response` (an optional header block and the bytes) together
  with the proof that it stands in the contract's relation to the request. A
  handler can do the work its answer needs and read request headers while doing
  it. It may instead define `respondWithPublish`, an IO callback receiving a
  publisher with the same request inputs; that field defaults to `respond`. Both
  callbacks run in `IO`, while acceptance and relation remain pure. Inbound
  request headers are metadata, not operands of `accepts` or `relates`.
- `Nats.Service.Session` models accepted handler work behind the service's
  exact-key routing as a pure responder session: it holds the pending entries,
  enforces the lifecycle, and emits the publish effect. Accepting a request
  stores one pending entry binding its id, reply subject, payload, inbound header
  block, handler and the handler's acceptance proof, and reports exactly that
  entry as `Outcome.scheduled`; a completion supplies the response — its optional
  header block and bytes — the handler returned, or `none` for no answer, emits a
  publish effect carrying exactly that response to that entry's own reply
  subject, and removes the entry, and a repeated completion emits nothing. The
  session runs no handler work: `completeWith` emits the publish effect for the
  returned `Answer`'s own response, and the answer's proof is what ties it to the
  entry's contract. A request
  with no reply subject is refused rather than answered somewhere else, and two
  distinct requests completed one after the other keep their own reply subjects
  and
  answers. The lifecycle is a fence: a drain stops
  acceptance while the outstanding requests complete, the completion of the last
  one publishes its response and then closes, a close with work outstanding is
  refused as `outstanding`, and a request on a session that is not `open` is
  refused as `phase`.

`Nats.JetStream.Service` binds one handler to one JetStream consumer: a `Spec`
and `Mode` select push or pull, and `Binding.run` maps each handler `Outcome` to
that delivery's settlement and publishes an optional result on a caller inbox
before the settlement. Its promise covers explicit acknowledgement and, for an
ungrouped push binding with `maxAckPending := none`, cumulative `.all`: `.ack`
publishes `+ACK`, a raised handler or refused result publication settles
`-NAK`, `.working` publishes `+WPI` on the delivery's exact raw reply after the
handler and after any answered result publication succeeded, as a nonterminal
settlement whose redelivery reaches the handler again, and `.term` publishes
`+TERM`. Under push `.all`, `.working` and `.nak` keep a sequence nonterminal in
the completion frontier and withhold later cumulative acknowledgements until a
redelivery decides terminally; `.term` drains them. An ungrouped push `.none`
binding with `maxAckPending := none` is dispatch-only and settles nothing; a
handler asking for `.working` under push `.none` is refused before any result or
settlement as `.error (.unsupportedOutcome .working)`. The binding refuses
grouped non-explicit policies, `.flowControl` push, a `.none` or `.all` push
binding with a finite `maxAckPending`, and a pull binding whose policy is not
`.explicit` as `invalidConfiguration` failures before any transport call; a
grouped explicit binding remains supported. A raw `Msg.reply` publication or
`AckKind.inProgress` remains the escape hatch where the binding refuses and is
not library-managed there. The push mode requires a deliver subject, holds
`maxInFlight` and publishes every settlement in consumer-delivery order under a
finite window and in handler-completion order unbounded; the pull mode drives its
window and absolute deadline. The result-before-settlement promise is per
delivery, not across deliveries, and the binding is outside `Nats.lean`'s import
graph.

`Nats.Service.Micro` answers the ADR-32 discovery subjects under the configured
discovery prefix (default `$SRV`, honored verbatim including case),
`<prefix>.PING`, `<prefix>.INFO` and `<prefix>.STATS`, from a service
definition. `Definition` configures `discoveryPrefix : String := "$SRV"` and
`queueGroup : Option String := none`; `INFO` and `STATS` report the configured
group for every endpoint and `""` when unset, and the example serving layer
joins the configured group on endpoint subjects while discovery subscriptions
stay plain. `Micro.build` validates the service name (1–64 characters from
`[A-Za-z0-9_-]`), the SemVer 2.0 version, the discovery prefix (a publish
subject), the configured queue group (a single NATS token), and the reserved
and duplicate endpoint subjects, returning typed `BuildError` values and
refusing before reading the start time or creating a responder (the four
configuration refusals return before id generation). A raising
endpoint handler answers with the ADR-32 error response (`formatErrorHeaders`,
code `500`, empty payload) instead of propagating; `formatErrorHeaders` and the
typed `parseServiceError` live in `Nats/Service/Handler.lean`. Request and error
counters update at handler return — only `in_flight` rises while the handler
runs, and `num_errors` and `last_error` update on an error return — and the
in-flight count is reported as `data.in_flight` because ADR-32 defines no
in-flight member; the module is outside `Nats.lean` and states no gated result.

`Nats.JetStream.Service.Policy` adds a bounded dedupe store, a bounded retry
with a delay, and dead-letter publication to one binding: it requires an
explicit-acknowledgement binding and refuses any other policy before any
transport call as `.invalidConfiguration "the delivery policy requires explicit
acknowledgement"`. A recorded key settles without a second handler invocation, a
raised handler is `-NAK`ed after `delayMs` while the attempt count is below
`maxAttempts`, and at the bound the policy publishes a `DeadLetter` and then
settles `+TERM`. A handler's `.working` outcome passes through as a nonterminal
`+WPI` and is not recorded: a redelivery with the same key reaches the handler
again, while a later terminal `.ack` or `.term` records the decision; retry and
dead-letter accounting remains the acknowledgement address's delivery count,
with the dead letter published before `+TERM`. `.nak` and `.working` are not
recorded, and eviction forgets the oldest decision without rewriting a
surviving one. Its pure log model is `Nats.JetStream.Service.Policy.Model`, and
its three results — `Log.record_bounded`, `Log.record_lookup_self` and
`Log.record_lookup_other` — are registered with `#assert_core_axioms` at
`Nats/JetStream/Service/Policy/Invariants.lean:165-168`; that module is outside
the default build and is built by name (`nix develop -c lake build
Nats.JetStream.Service.Policy.Invariants`), so the default build's 164 does not
audit them.

**The core opens no socket.** `Nats.Client.Session`'s `connect` takes an `INFO`
the caller has already read, and its `feed` applies bytes the caller hands it;
neither reads from a socket, and a `deliver` effect is a message the model has
accepted and left for the caller, not a broker-delivery guarantee. The driver that carries those effects is the optional package
`packages/transport-leanin`: one `Channel` selects `nats://`, `tls://`, `ws://`
or `wss://` over LeanIn's pinned TCP carrier, this package's TLS layer, and
sc-http-lean's `WebSocketLeanin` (`packages/websocket-leanin` over
`packages/transport-leanin`), which owns the WebSocket dial, HTTP Upgrade,
RFC 6455 frame/message pump (masking, fragmentation, reassembly and UTF-8
checks, ping/pong, close handshake and close code/reason) and Socket-pattern
view; its pinned RFC 6455 contracts are sc-http-lean's `Http/WebSocket/*`,
`packages/websocket-leanin/check/*` and `tests/websocket/*`. The direct-TLS
route reads the server's plaintext `INFO` and upgrades that same socket, and
`wss://` verifies TLS before sending its Upgrade. `NatsTransport/LeanIn/WebSocket.lean`
is a thin adapter: it validates a `.wss` endpoint's `Tls.Config` before any dial
(a refusal is `ConnectError.tls` with the typed `Tls.Error`), maps the
endpoint/TLS configuration onto `WebSocketLeanin.Config` and its
`TransportLeanin.Config` (`clientKind := .pinned`; `caFile`, `clientCertFile`
and `clientKeyFile` from the endpoint mapped to `caFile`,
`tlsClientCertFile` and `tlsClientKeyFile`; `Tls.Config.serverName` mapped to
`TransportLeanin.Config.tlsServerName` for sc-http-lean #248's adopted
server-name override (`none` for `ws://` or no override), so TLS SNI,
verification and `tlsFacts` use the effective server name while the URL
authority, Upgrade `Host` and resolver input stay the endpoint host with no
resolver mapping; 8 MiB message bound, 65,536 fragments,
and the W3 knobs `writeQueue`,
`outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes`
defaulting to `writeFrameBytes` 1 MiB with `0` falling back, and `closeTimeout`
defaulting to `none`), validates the target before any dial, opens one
`SendMailbox` per connection and routes view `write` and `sendBinary` payloads
through `SendMailbox.offer` plus `Client.flushMailbox`/`FlushResult.writtenSeq`
coverage (both split at the effective chunk bound
`min(Config.socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when
`maxQueuedBytes` is positive, with default `writeFrameBytes` 1 MiB and `0`
falling back; the adapter tracks unflushed message count and payload octets and
flushes before an offer would exceed `writeQueue.maxQueuedMessages` or
`writeQueue.maxQueuedBytes`, so payloads beyond the queue byte bound complete
as consecutive complete binary messages instead of parking; `sendBinary` stays
one message within the bound and splits larger payloads the same way; a NATS
`FLUSH`/PING buffer written after prior `PUB` buffers is ordered after them at
mailbox sequence and the pinned write slot; chunks stay
distinct complete binary messages; `writeQueue.coalesce`
only batches wire frames in one carrier write; `maxOutboundMessageBytes` yields
the typed non-fatal `.messageLimit` refusal before an offer), holds one
`writeLock` across each whole `write`/`sendBinary`/`flush` enqueue-and-flush
loop and `closeLock` then `writeLock` for close/abort, reads through
`ReceiveControls`/`receiveWith?` with `Http.WebSocket.RetainedBuffer` and
`takeView?`/`ByteView.toByteArray` for the retained suffix (no suffix copy),
orders close stop-read → await settlement → `Socket.close`, and refuses text
frames on the binary route as non-fatal `.protocol`. The
direct-TLS route's decisions are the package's `Tls.lean` over the directly
required `sc_tls` v0.9.0 session's OpenSSL bridge, and `wss://` maps its
`caFile`, client certificate/key pair and `serverName` override
(`tlsServerName`) into `WebSocketLeanin`/`TransportLeanin`, which drives the
same shared `sc_tls` v0.9.0 session; no carrier keeps a second OpenSSL bridge.
Each NATS-using worker owns one connection: `Connection.startOn` starts it on
that worker's executor (`tcp`/`tls` through `Runtime.connectPinned`, `ws`/`wss`
through the worker-lane compiled owner/reader machines with a pinned
`WebSocketLeanin` dial) and returns the public `Connection` handle; worker
selection uses the public machine-awaitable `Task.Async.currentOwnerLane?`
accessor directly (no shim).
The worker connection engine in `NatsTransport/LeanIn/Dispatch.lean` serves
that worker's client operations and durable handler registrations from it.
`Connection.client (connection : Connection) (config : Client.Config := {}) :
LeanIn.Task.EAsync ConnectionError Client` and `Connection.service
(connection : Connection) (config : Service.Config := {}) :
LeanIn.Task.EAsync ConnectionError Service` create short-lived worker-bound
`Client` and `Service` handles with independent immutable defaults (default
header merge by exact byte key, request timeout, subscription options and
optional subject prefix on `Client`; client defaults, subscription options and
queue group on `Service`); closing a handle releases only its own
subscriptions, registrations and in-flight callers while `Connection.close`
ends that worker connection and its registrations, and the program-owned
registry's `Connection.closeAll`/`Connection.drainAll` end every live worker
connection. `ConnectionError` is the shared typed failure, including
`.workerUnbound`, `.wrongWorker`, `.connectionExists` and `.handleClosed`.
Each `tcp`/`tls` connection episode runs its long-lived `Runtime.connectPinned`
body as the compiled `PinnedConn`-carried pinned-body `async def`
`connectionBody` machine with a spawned compiled `connectionReader`, awaiting
`PinnedConn.recvAsync` and `PinnedConn.sendAsync` through the machine-awaitable
forms, with direct TLS over `Tls.Stream.transport`. Each `ws`/`wss` episode
instead runs compiled non-`PinnedConn` `wsConnectionBody` and
`wsConnectionReader` machines spawned on the worker lane through
`Task.Async.spawn` from `runEpisode` with `DispatchRoute` awaits and a pinned
`WebSocketLeanin` dial through `setupWebSocketChannel` (no `Runtime.connectPinned`
body, no bridge/stream-transport injection and no second connection; the reader
stays parked in the view read so a server WebSocket ping is answered while
connected). The lane pairing is pinned at the `Task.Async.spawn` form and
`DispatchRoute.capture`, not LeanIn's internal scheduler. Local dispatch runs
as compiled `async def` machines, and the outer retry loop consumes the typed
`PinnedBodyExit` `.done`/`.lost` outcomes and re-dials per episode. There is no
hand-built writer child or custom owner-route awaitable, and no `Channel.connect`
or `PinnedClient.transport` fallback. A program-owned table keyed by the calling
worker's lane selects the connection. The public `Channel` reads stay
message-level while its writes use the view; the engine's `ws`/`wss` channel
uses the view for reads, and mixing the adapter's message-level and view reads
is unsupported because the view's retained suffix is not drained by
`recv`/`recv?`. `Tls.startOn` upgrades a generic `LeanIn.Net.Transport` handle to
the verified TLS stream and `Tls.readPrefaceOn` reads the direct-TLS plaintext
preface over the same handle and transport, while `Tls.start`,
`Tls.readPreface` and `Tls.readPrefaceUntil` stay `PinnedClient` wrappers.
`Tls.Config` carries `caFile` (an additional PEM trust anchor beside the system
roots), `clientCertFile` and `clientKeyFile` (an optional certificate/key pair
presented for mTLS when the peer asks), `serverName` (the identity verified and
sent as SNI, defaulting to the endpoint host) and `insecureSkipVerify := false`.
`Config.validate` refuses `insecureSkipVerify := true`, an unpaired client
certificate/key, or an empty/whitespace/control `serverName` with typed
`Tls.Error` constructors before any connection or TLS byte. Verification is
mandatory: pinned `sc_tls` v0.9.0 is fail-closed and exposes no verification-off
hook (sc-tls-lean #26 tracks the client verification-policy hook), and no
configuration path disables verification. The certificate, key and CA files are
read when a new `sc_tls` session is created, so a new connection or reconnect
(and each `wss://` dial through `TransportLeanin`) observes rotated files while
an established session keeps its loaded identity. `Channel.tlsFacts?` and
`Connection.tlsFacts?` report `Tls.Facts { serverName, verified := true }` for
an attached verified `tls://`/`wss://` carrier and `none` for `tcp://`/`ws://`,
while no TLS carrier is attached (including during recovery) and after the
connection's terminal end; `verified` is derived from mandatory-verification
`sc_tls` handshake completion rather than an independently observed flag
(sc-tls-lean #27). A plain `tcp://` connection whose server's `INFO` sets
`tls_required` is refused as `ConnectionError.handshake .tlsRequired` on the
core's existing path, with no `CONNECT` written (pinned by the `tls-required`
selector, C23).
The core itself speaks no TLS. It records the carrier's verified-TLS fact and
refuses a server `INFO` that demands TLS only when the carrier did not
establish it (`Nats/Connection.lean:437`), so a direct TLS listener and a
TLS-terminating ingress in front of a plaintext listener are both reachable
while the core holds no certificate or cipher. The LeanIn client retries an
established loss and replays retained state from the same decisions, which the
core states as the pure `Nats.Client.Recovery`: it decides whether a loss is
retried, which attempt comes next, the wait, jitter and deadline, and the
replay order, while the adapter classifies its failure and drives its own
transport. Bounded offline-writer admission is the shared
`Nats.Client.Session.publishWhileReconnecting`; the LeanIn loop owns
carrier-specific I/O and effects. `allowReconnect` defaults true and
`retryOnFailedConnect` defaults false, so an established loss is retried and an
ordinary `startOn` reports a failed first attempt. The pure model stays
transport-free: `Nats.Client.Session.onLoss` and `replayOnRecovery` are the loss
and replay operations, no publish bytes are retained in the core — the
transport's bounded writer holds them — and nothing there opens a socket or
reads a clock. The package's observed broker evidence is the channel, client,
service, dispatch, JetStream and standalone cluster drivers over a loopback
`nats-server` 2.15.3 and controlled loopback peers. The transport accepts
additional seeds in `Connection.Config.seeds` and maintains the server pool
from configured seeds and `INFO.connect_urls`: `Connection.serverPool` returns
the known endpoints in selection order (latest advertised addresses first,
configured seeds appended as fallback, deduplicated) and
`Connection.currentEndpoint?` reports the attached carrier's endpoint. On an
established carrier loss or a retry-eligible failed attempt the client selects
the next known server under the unchanged `Nats.Client.Recovery` budget and
delay, while a caller's `Connection.close` or `Connection.drain` stays terminal
with no failover. Advertised `connect_urls` are client TCP listener addresses
and `ws_connect_urls` is not parsed: a `ws`/`wss` route that dials an advertised
address may fail behind a ws/wss-only ingress or a distinct WS port and then
falls through the known pool and seeds; the live cluster contracts run over
plaintext `tcp`. Its slow set adds the channel direct-TLS and
`wss://` selectors (including `tls-mtls`, `tls-server-name`,
`tls-insecure-refused`, `tls-facts`, `tls-reload`, `wss-server-name` and
`wss-mtls`), the client `tls`/`wss` selectors including the ported
TLS2/3/5/8/9 relations and the new `tls-required`, `connection-tls-facts`,
`client-tls-config` and `client-wss-config` selectors, the client cluster
discovery and failover selector (`cluster`, CD1–CD5), the service `tls`
selector and the channel `wsf` framing probe; these are observations of that
build, those peers and those fixtures, not a promise about other versions,
proxies or trust stores. In the
core package, the responder's serving `IO` lives in a transport-neutral runtime
`Nats/Service/Runtime.lean:1-459` and in a handler's `respond` field; that
runtime is outside `Nats.lean`'s import graph (`Nats.lean:10-38`). No package
currently imports it. `packages/transport-leanin` serves the core's service
session models through its `Nats.Transport.LeanIn.Service` routes with five
entry points — `start` and `startMachine` for exact subject keys,
`startWildcard` for wildcard patterns, and the queue-group variants
`startQueueGroup` and `startMachineQueueGroup`. Each route takes a `Service`
handle created by `Connection.service` and registers its durable subscriptions
on that handle's worker connection over all four carriers — `tcp`, `tls`, `ws`
and `wss` — through the per-worker connection engine and its socket view,
returning a sealed `Responder` exposing `Responder.client` (the service handle's
internal `Client` handle), `Responder.drain` and `Responder.nextFault`.
Service handles carry `clientDefaults`, `subscriptionOptions` and `queueGroup`
defaults; route registrations (including wildcard patterns) and queued
`respondWithPublish` publications use the internal client's subject prefix,
with the core service's exact handler keys or wildcard patterns naming the
effective prefixed subjects, queued publications merge the client defaults'
headers, and `Service.drain`/`Service.close` release only that service's
registrations, in-flight work and route fault queues (closing each fault queue
after its fence) while the connection keeps serving; a `Service.close` or
connection end that retires an accepted entry suppresses its remaining queued
side publications without a publication fault and writes no answer. An
operation from another worker or an unbound
context is refused with the typed worker error, and a second live start on one
worker is refused with `ConnectionError.connectionExists`. Service
registrations are per-worker instances: queue-group registrations share one
NATS queue group and the server picks one worker per message, separate
no-group or wildcard registrations receive every message (fan-out), an ordered
or stateful service is registered on one worker's connection, and a stopped
worker closes its connection while the remaining workers keep serving. Because
the worker connection negotiates `echo:false`, a caller must send its requests
on a different connection (the service contracts place responder and caller on
distinct workers). The four
exact-key routes refuse a wildcard or malformed subject token before
subscribing; `startWildcard` has no queue-group parameter and subscribes one
effective subscription per distinct supplied pattern (prefixed when
configured), with the earliest registered matching pattern admitting each
matching handler once per request. Handler
publishing on the IO `start` and `startQueueGroup` routes is covered by
`packages/transport-leanin/tests/L4-service.contract.md`; one connection per
worker and the service topology are pinned by the service driver's `wconn` and
`topology` selectors, and fault scoping, queue-group distribution and
end-to-end per-subscription ordering by the dispatch `hf`, `hq` and `hd`
selectors.
`Nats.JetStream` holds the JetStream layer and its transport-neutral runtime. A
pure base layer — configuration values, administration request and response
shapes, acknowledgement subjects and bodies, the publish acknowledgement, the
consumer's acknowledgement-pending model, a pull request with its typed statuses,
the receive machine that counts a batch, and the merged message-get, key-value
and object-store models (including the object store's streaming chunk framer,
incremental SHA-256 and transfer rules) — sits beside the pure delivery engine
(`Delivery`) and the publish-acknowledgement and submit model (`Submit`), plus
four transport-neutral clients — the KV client, the object client (with its
caller-supplied streaming `Source` and `Sink`), the administration client and
the snapshot/restore client.
The runtime modules `Nats/JetStream/Runtime/Push.lean`,
`Flow.lean` and `Pull.lean` are IO loops over caller-supplied operations: Push
dispatches handler tasks while serializing delivery-engine decisions and
settlements, Flow adds
flow-control and idle-heartbeat replies, drain, a heartbeat bound and an ordered
mode over Push, and Pull keeps a bounded completion-paced window, fetches free
capacity, settles after handler completion and drains accepted work. They name
no concrete transport and `Nats.lean` does not import them; the core embeds no
transport.
The LeanIn package carries the one-shot primitives of the core's JetStream
clients: `Client.fetch`, which pulls one batch from one pull consumer and
returns it with the status that ended it, and
`Nats.Transport.LeanIn.JetStream`'s `publishWithAck` and `submit` adapter, where
`publishWithAck` takes an optional trailing per-message TTL and `submit`
validates the submission's header block (including any TTL) before subscribing
or publishing. A
fetch whose reply inbox its still-open client refuses to withdraw returns that
refusal instead of the batch, so a cleanup failure is never reported as a
successful fetch. Fetch requests derive their
`CONSUMER.MSG.NEXT.<stream>.<consumer>` subject from the handle's
`Client.Config.apiPrefix` (`$JS.API` by default, or a configured domain or
custom prefix); `Runtime.Pull` and the service binding's pull mode call
`Client.fetch` and inherit that handle prefix, while push delivery subjects and
raw acknowledgement reply subjects are unchanged. The application `subjectPrefix`
remains application-only and never applies to JetStream protocol subjects. The
submit adapter module compiles, the core `Submit` model
it drives is checked by scripted checks, and it is not an advertised route. Its
`submit` path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the
service's local `nats-server` v2.15.3 scenarios — service-composition coverage,
not a dedicated adapter-package broker contract. The core sequences each KV,
object, administration or snapshot/restore operation and hands it to
caller-supplied callbacks;
the examples under `examples/` supply the LeanIn hosts through their local
bridges. The runtime IO checks drive scripted operations and fakes, not a
broker, and no theorem establishes IO completion or settlement; Flow has no
broker contract for its external control signal either.
The system-account plane is a separate transport-neutral layer: `Nats/Sys/`
holds typed request/response models, exact option writers, strict decoders, a
declared `Context` guard, typed errors and a `Host`/`Client` with one request
exchange and one bounded broadcast collection for nats-server v2.15.3's server
and account monitoring, server control, account claims and user info. It
imports no transport and `Nats.lean` imports `Nats.Sys`; the LeanIn host lives
in `examples/sys-plane/`.
The core observes no broker; the listed broker evidence is limited to a local
`nats-server` v2.15.3. The JetStream exchanges observed here are
`examples/jetstream-echo/`'s three real-broker scenarios (the round trip,
terminal malformed work, and a failed echo publication recovered by redelivery),
`examples/jetstream-kv/`'s fourteen bucket contracts (KV1–KV14; KV14 with a
domain-configured broker), `examples/jetstream-object/`'s fourteen object
contracts (JO1, JO3–JO11, JO13 and JO14 against a broker, with JO14
domain-configured; JO2 over a caller-supplied fake; JO12's three broker cases —
missing-prefix refusal, stored-prefix-at-index-0 refusal with its index-1
control, and the untouched-prefix control — and its two fake-`Broker` cases —
unsupported-response refusal and listed-prefix control),
`examples/jetstream-admin/`'s twenty-two administration and snapshot/restore
contracts (AD1–AD22: stream and consumer lifecycle, list and names, stream and
consumer configuration breadth, direct get, message get and delete, stream purge
by bounds and by subject filter, account info and limits, consumer pause/resume
with structured consumer info, the consumer priority/pause configuration round
trip AD15 with typed broker refusals, the typed priority-group info state AD16,
the general-publish `Nats-TTL` expiry, `max_age` and refusal observations AD17,
stream subject transforms with live transformed storage AD18, the multi-chunk
snapshot and restore round trip AD19, the typed snapshot/restore errors and
subscription release AD20, the domain-configured snapshot/restore prefix
with server-returned chunk subjects AD21, the default-window snapshot
in-flight delivery and bounded subscription read AD22, the domain-configured round trip AD13
and the static explicit-accounts mapped/imported prefix AD14 — no
operator-plane, JWT or resolver management is claimed), and
`examples/jetstream-service/`'s five command-line service scenarios (JS1 push
completion and acknowledgement, JS2 pull bounded window, JS3 failed-handler
redelivery, JS4 pull failure exit, JS5 domain-configured push/pull and fetch
route) and four binding scenarios (JSB3 grouped non-explicit refusals, JSB4
ungrouped push `.none` dispatch and pull `.none` refusal, JSB5 ungrouped push
`.all` cumulative order and refusals, JSB6 `.working` exposure and refusal),
`examples/jetstream-queue/`'s grouped explicit-acknowledgement scenario (JQ1),
`examples/jetstream-push-window/`'s capped-order, omitted-default and
zero-window scenario (PW1) and its finite-cap scenario over a caller-supplied
fake (PW1-CAP), `examples/service-micro/`'s seventeen scenarios (SM1–SM4, SM7 and SM10–SM16
against a broker; SM5, SM6, SM8, SM9 and SM17 configuration-only, with no broker), and
`examples/jetstream-dlq/`'s four scenarios (JDP1–JDP4, selectors `duplicate`,
`dead-letter`, `eviction` and `policy-boundary`), and
`examples/sys-plane/`'s five live system-plane scenarios (SP5 server
monitoring and bounded filter-mismatch collection, SP6 account monitoring and
`PING`/`NSUBS`, SP7 `RELOAD`/`LDM`/`KICK`, SP8 claims list/update/lookup/pack
against an operator + FULL directory resolver broker, SP9 user info), the
broker-backed runs against that local `nats-server` v2.15.3; an operator/JWT
or resolver plane is exercised only by the SP8 fixture and no operator
administration helper is claimed; the system-plane coverage record in
`examples/sys-plane/README.md` and `examples/sys-plane/tests/SP5`–`SP9`
states that the `ROUTEZ`, `GATEWAYZ`, `LEAFZ` and nonzero-duration `PROFILEZ`
server endpoints are pure-decode only, that empty `Connz` replies with
`connections: null` are refused by the strict decoder, that `CLAIMS.DELETE` is
pure-only without a generic JWT mint, and that direct targeted
`$SYS.REQ.USER.<user>.INFO` answers an empty identity; the object example's
purge-failure scenario (JO2) runs over a caller-supplied fake rather than a
broker, and JS4 kills its broker with `SIGKILL`. JQ1 verifies a grouped
explicit-acknowledgement consumer
on the direct `Push.run` route; grouped non-explicit policies are refused typed
before transport by the binding and `Push.run` (JSB3), and the raw flow runtime
retains inherited Push validation and its reply-header limitation. JSB3–JSB6
are gate steps, while JSB1/JSB2 in the service example are focused
library-caller scenarios of the binding and the grouped and bounded push
window, not gate steps (see [Layout](#layout) and [Roadmap](#roadmap)). These
are scenario
observations, not rate measurements: no
redelivery, breach, or hang rates are measured, and every broker claim is scoped
to the observed `nats-server` v2.15.3 rather than to another version or a
cluster. A domain-configured server also accepts `$JS.API` on its default
account, so the domain contracts bind the configured connection's traced wire
subjects and pair them with same-run default-prefix controls; the explicit-account
prefix case uses static configuration only, and the observed domain pull/push
acknowledgement replies parsed as the 9-token v1 `$JS.ACK...` form, so no
domain-token acknowledgement shape is claimed. A `publish` effect from `Nats.Service.Session` remains the
responder asking for one response to be carried to a reply subject; the transport
that carries it is the package's business. See [Roadmap](#roadmap).

The optional auth packages split by dependency: `packages/auth` (`leanin-nats-auth`)
supplies token and user/password and no cryptography; `packages/auth-nkey`
(`leanin-nats-auth-nkey`) supplies the OpenSSL Ed25519 signer and the seed-only NKey,
seeded `.creds` JWT and bearer JWT constructors. `CONNECT` carries `nkey` and
`sig` for an NKey, `jwt` and `sig` for a seeded JWT (no `nkey`), or `jwt` alone
for a bearer JWT. The live observations of those styles are the six results
recorded in `packages/auth-nkey/README.md`; the client routes are covered by the
core and package checks and the fake-peer scenarios.

The axiom gate audits 164 theorem names in the default build — thirteen of them the service model's
contract and lifecycle results, fifteen the wildcard-routing model's, eight the
message-ownership results of the receive and hand-over path, six the carrier-TLS
handshake results, four the wildcard-cover results, four the JetStream consumer
model's, one the fetch receiver's batch bound, and one the delivery engine's
pending-set invariant and exact-settlement rule — and `nats-test` runs 816
checks, 355 of them in the JetStream group and 115 of them in the system-plane
group. The six JetStream names are registered at
`Nats/JetStream/Invariants.lean:21-27`; the delivery theorem also has an audit
beside its own model (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so a
build reports it twice while the 164 counts it once. None of the six uses
`Classical.choice`. The gate runs during
the default `Nats` build, so a broken proof fails `lake build`.
The test library and the test executable are default targets, so `lake build`
also compiles the checks, but it does not run them: a check whose assertion
fails is reported when `nats-test` runs, which `scripts/packages-build.sh` and
`nix flake check` make it do. Those 816 checks cover the protocol, the machine,
the cluster pool (address parsing, ordered deduplication, latest-advertisement
replacement and next-server selection), the client model (including the 19
header checks with the builder and merge helpers), the recovery policy, the
auth handshake, the service model and the system-plane group's 115 checks (23
shared, 44 server monitoring, 28 account monitoring and 20 control/claims/user
in `NatsTest/Sys/`),
and the JetStream group's twenty-four run modules (twenty-five imports including
the compile-only `Umbrellas`): the API-prefix checks `ApiPrefix` (19), the
original eleven model modules, now `StreamConfig` (21), `ConsumerConfig` (19),
`Ack` (14), `StreamApi` (23), `ConsumerApi` (17), `Consumer` (12), `Fetch` (13),
`FetchReceive` (7), `Get` (6), `Kv` (21) and `Object` (15), plus the
message-delete model `Msg` (7), the account-info model `Account` (8), the
administration client's fake-host checks `Admin` (28), the direct-get model
`Direct` (7), `Delivery` (14), `Submit` (7), the three scripted runtime checks —
`RuntimePush` (14), `RuntimeFlow` (11) and `RuntimePull` (19) — the binding
module `Service` (16), the snapshot/restore wire checks `SnapshotApi` (16) and
the snapshot/restore client's fake-host checks `SnapshotClient` (21). The
service model's group drives the
pure transition with literal header
blocks and payloads, and each audited service result also has a witness beside it.
The KV, object, administration and snapshot/restore clients' LeanIn bridges are
not among them:
their exchanges are exercised by the example packages' contracts, which run
against a broker or a caller-supplied fake; the administration client's
operation mappings are also checked over a deterministic fake `Host` in
`Admin` (28), and the snapshot/restore client's request, acknowledgement,
restore and bounded-receive paths are checked over a deterministic fake
`Snapshot.Host` in `SnapshotClient` (21); `ApiPrefix` and each client's
configured-prefix check pin the prefix derivation over literal values and fake
hosts.
The 816 and 355 figures are the registered check counts (`nix develop -c lake
build nats-test`, then `nix develop -c .lake/build/bin/nats-test` prints one
line per check), the 115 is the system-plane group's 23 shared, 44 server
monitoring, 28 account monitoring and 20 control/claims/user checks, and the
JetStream subtotal is the sum of that group's twenty-four check modules; the 164
names are counted from the four `#assert_core_axioms` registration files rather
than read from a build summary, and `code_map/boundaries.md` prints the counting
command. The policy log's three results are registered in a fifth file that the
default build does not import; they are audited only when
`Nats.JetStream.Service.Policy.Invariants` is built by name, so the 164 is the
four-file default-build count.

The core gate's 164 names are this repository's own theorems, separate from
LeanIn's explicit axiom audit, which covers only its four model modules
(`Cancel`, `Cell`, `OwnerLifetime`, `Ordering`; 128 source theorems at the
pinned LeanIn v0.36.0). No theorem in this repository bridges to a LeanIn axiom
or states a LeanIn model result: the core package declares no LeanIn
dependency, `Nats` and `NatsTest` import no LeanIn module, and the transport
package's two private helper theorems, `lookupBundle_subject` and
`wildcard_mem_handlers_of_handlersFor`, state lookup and membership facts over
this repository's handler lists; by inspection their statements and proofs
mention no LeanIn declaration. They are not in the gate, so this is a
source-level observation rather than an axiom audit. `#assert_core_axioms` is
not extended. The pool→executor composition over LeanIn's P worker carriers
(not the transport's four carriers) is LeanIn's named assumption D30, argued and
not proved (upstream `scidonia/leanin#114`), and none of LeanIn's model results
is a proof of this repository's runtime. See [the architecture
note](docs/architecture.md#the-leanin-dependency-and-its-audited-model), [the
proof map](code_map/proofs.md#the-leanin-dependency-and-its-audited-model) and
the transport's [Trusted, not
proven](packages/transport-leanin/README.md#trusted-not-proven).

The wildcard-routing model is served by the LeanIn transport's
`Nats.Transport.LeanIn.Service.startWildcard`, which has no queue-group
parameter, subscribes one subscription per distinct supplied pattern on the
service handle's worker connection and runs every matching handler once per
request, with overlapping copies admitted only by the earliest registered
matching pattern.
The core `Nats.Service.Runtime` remains exact-key — `Nats.Service.Runtime.Ops`
subscribes one exact key and publishes one response per completion — and no
package currently drives that runtime; the LeanIn transport serves both the
exact-key and wildcard models. The subject-cover
results remain unserved: the cover functions are used by the subject model and
its proofs, and no runtime or transport route calls them.

## Building and testing

The toolchain comes from the flake. `lean-toolchain` names the same Lean version
the flake's `leanPackages.lean4` carries — the two move together, because a
mismatch gives a `lake` that tries to fetch a toolchain of its own.

```bash
nix develop -c lake build                          # library, test library and test executable
nix develop -c .lake/build/bin/nats-test           # run the checks
nix develop -c bash scripts/check.sh               # the workspace gate; steps in its header
nix develop -c bash scripts/check-slow.sh          # the gate plus the slow TLS/WSS contracts
nix flake check                                    # builds + pure checks in a sandbox; live examples: workspace gate
```

`scripts/check.sh` runs the core suite, the LeanIn package's six contract
drivers and default selectors, `packages/auth/scripts/test.sh` (pure and live),
the auth-nkey pure checks, flow contract and live script, the echo and JetStream
echo builds, the JetStream echo's three live scenarios — the round trip,
terminal malformed work, and a failed echo publication recovered by redelivery
— the JetStream KV example's fourteen contracts (KV1–KV14; KV14 with a
domain-configured broker), the object example's fourteen (JO1, JO3–JO11, JO13
and JO14 against an isolated broker, with JO14 domain-configured; JO2 over a
caller-supplied fake; JO12's three broker cases — missing-prefix refusal,
stored-prefix-at-index-0 refusal with its index-1 control, and the
untouched-prefix control — and its two fake-`Broker` cases —
unsupported-response refusal and listed-prefix control), the administration
example's build and twenty-two contracts (AD1–AD22, including the
domain-configured AD13, the static explicit-accounts mapped/imported prefix
AD14, the priority/pause configuration, priority-group info, general publish
`Nats-TTL` and stream subject-transform scenarios AD15–AD18, the
snapshot/restore round-trip, typed-error, domain-prefix and default-window
in-flight/bounded-read scenarios AD19–AD22),
the service example's build and nine live scenarios (JS1 push completion
and acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4
pull failure exit, JS5 domain-configured service setup and push/pull fetch
route, JSB3 grouped non-explicit refusals, JSB4 ungrouped push `.none` dispatch
and pull `.none` refusal, JSB5 ungrouped push `.all` cumulative order and
refusals, JSB6 `.working` exposure and refusal), the queue,
push-window, service-micro and dead-letter examples' builds and their twenty-four
live steps (JQ1; PW1 and PW1-CAP; SM1–SM17; and JDP1–JDP4, selectors
`duplicate`, `dead-letter`, `eviction` and `policy-boundary`), and the
system-plane example's build and five live scenarios (SP5 server monitoring,
SP6 account monitoring, SP7 server control, SP8 account claims, SP9 user info,
each against a loopback `nats-server` v2.15.3 with the SP8 operator + FULL
resolver fixture; see `examples/sys-plane/README.md`). `nix flake
check` sets `NATS_LEAN_SANDBOX=1`: its sandboxed run performs the gate's
explicit build steps and the pure checks and prints `skipped` for each live
step, while the workspace gate runs those steps. A live step whose script
builds its example is therefore skipped whole.
The `leanin-nats-transport` package is explicit in the script: it builds its six
contract drivers (channel, client, service, dispatch, JetStream and standalone
cluster) and names their selectors, so its plain TCP and WebSocket
channel selectors, its client selectors (`tcp`, `ws`, `lifecycle`, `errors`,
`cross-call`, `released-loop`, `connection-handle` and `client-handle`, plus
the `fetch` run), the service `service`, `machine`, `drain`, `failure` and
`service-handle` selectors, the dispatch `ar`, `ha`, `hc`, `hb`, `hw`, `hf`,
`hq`, `hd` and `ec`
selectors, and the broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`,
`c7b`, `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`,
`broker`) run by default; the standalone cluster driver's `cluster` selector
(CD1–CD5) runs in the slow set. The service rows stay at `service` 51, `machine` 13,
`drain` 27, `failure` 25, `wildcard` 9 and `overlap` 9 (relations plus the
result row), and the dispatch rows at `ar` 6, `ha` 5, `hc` 2, `hb` 3, `hw` 4,
`hf` 5, `hq` 4, `hd` 3 and `ec` 4. The new handle selectors
`connection-handle`, `client-handle` and `service-handle` are in those default
loops and add their own relation rows. Beyond the default list, the client driver
has focused selectors `reconnect-replay` (one established loss on each of the
four carriers), `reconnect-controls` (initial-retry controls and exhausted
replacement deadlines on plaintext `tcp`), `worker-local`, `worker-reconnect`
and `worker-carriers`; the service driver has `wildcard`, `overlap`, `c2`,
`service-without-hp4`, `wconn` and `topology`; and the dispatch driver has
`hoff`, `shared`, `worker-source`, `pull-worker`, `hoff-owner`, `hoff-destroy`,
`pull-close`, `return-queued`, `compiled-loop` and `compiled-local`, and the
cluster driver has focused `cluster cd1`–`cluster cd5` selectors.
`compiled-loop` evaluates ten relations over the elaborated
`NatsTransport.LeanIn.Dispatch` module environment rather than source text
(including the compiled `wsConnectionBody`/`wsConnectionReader` machines and the
spawn form), and `compiled-local` evaluates eight relations over `Dispatch.lean`
source (including the new ws/wss anchors and the old bridge setup's absence).
The former `hoff-source` and `cleanup-fault` dispatch selectors are not part of the driver.
The dependency contract `packages/transport-leanin/tests/L0-pin-migration.contract.md`
M7 pins the three sc-http-lean requirements (at peeled rev
`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, resolving the v0.36.0 release
(annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`);
`flake.lock` node read-back holds `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=` and `lastModified`
`1798588924`, the three Lake requirements carry that rev as `rev`/`inputRev`,
and the package and twelve example manifests inherit the same three entries)
plus `leanin` (v0.36.0 at
`02b5feb520ee03e2a33eef7cb38591c84be6e70a`; `flake.lock` node read-back
`narHash` `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=` and
`lastModified` `1798479674`) and `sc_tls` (v0.9.0 at
`d6496a88f9a08288b9fb418a40144095175deb86`; `flake.lock` node read-back
`narHash` `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=` and
`lastModified` `1798128037`), the renamed flake input and staging
`sc-tls-lean-v09`, the
package and twelve example manifests, both `flake.nix` `package-overrides.json`
blocks and the `stage_leanin_deps` destinations; M2–M5 retain their selector
accounting and the focused `ws3`/`ws18`–`ws25` selectors (`ws23`, `ws24` and
`ws25` are focused non-default Config-knob, closeTimeout and queue-bounded
write/send scenarios) do not enter the default gate counts.
The slow set under
`scripts/check-slow.sh` (`NATS_LEAN_SLOW=1`) is LeanIn's channel and client TLS
and `wss://` selectors, including the channel `tls-mtls`, `tls-server-name`,
`tls-insecure-refused`, `tls-facts`, `tls-reload`, `wss-server-name` and
`wss-mtls` selectors and the client `tls-required`, `connection-tls-facts`,
`client-tls-config` and `client-wss-config` selectors, the client cluster
discovery and failover selector (`cluster`: pool contents and current server,
live two-node failover with subscription delivery, multi-seed order,
later-`INFO` pool update and caller close/drain, CD1–CD5), the service `tls`
selector and the channel `wsf` framing probe. The service `failure` selector also carries
C13, the five service routes over a loopback `ws://` websocket listener, and the
slow `tls` selector carries WS2, the same five routes over a loopback `wss://`
TLS websocket listener, beside the unchanged TLS7 rows. The LeanIn boundary's
observed coverage is the channel `tls1`–`tls8`, `wss1`–`wss3` and `wsf`
selectors, the channel `tls-mtls` (TLS10–TLS11), `tls-server-name` (TLS12),
`tls-insecure-refused` (TLS13), `tls-facts` (TLS14), `tls-reload` (TLS15),
`wss-server-name` (WSS8) and `wss-mtls` (WSS9) selectors, the client
`tls`/`wss` selectors including the ported TLS2/3/5/8/9 relations and the new
`client-tls-config` (C25), `client-wss-config` (C26), `tls-required` (C23) and
`connection-tls-facts` (C24) selectors, and the service `tls` selector; channel
WSS2 passes with the exact TLS refusal `the server's certificate chain did not
verify`, and the untrusted connection receives no Upgrade. TLS2/3/5 are kept-as
and ported, TLS7 is ported to the service driver, and TLS8/9 are ported with the
`.transport` nested-cause category rename. The default gate and `nix flake
check` skip the slow set.

The sandboxed `nix flake check` runs the gate's explicit build steps and the
pure checks and prints `skipped` for each live step; the live example scenarios
above run in `scripts/check.sh`. The check workflow (`.github/workflows/check.yml`)
runs two parallel jobs: `sandbox` runs `nix flake check --print-build-logs`, and
`live` runs the full workspace gate as
`env -u NATS_LEAN_SANDBOX nix develop -c bash scripts/check.sh` with no CI-only
skip, so the auth-nkey flow contract and live script run there too. Both jobs
tee their output to a log (`sandbox-check.log` and `live-gate.log`) and upload
it with `actions/upload-artifact@v4`; the `live` job's guard fails when the log
is missing or contains a `skipped` line, and a step summary carries the failure
tail and annotation. Each job has its own `timeout-minutes` bound (120 for
`sandbox`, 180 for `live`), and both jobs cache the Nix eval cache
(`~/.cache/nix`) under the exact `flake.lock` key, with only the `live` job
adding a restore-key; the `live` job also caches materialized
`**/.lake/packages` under an exact key only (no restore-key, so a changed
manifest never reuses stale pinned dependencies). Lean build
objects are not cached across runs — no Cachix cache is configured and the dev
shell sets `LAKE_NO_CACHE=1` — so each job still compiles cold; the parallel jobs
and per-job timeouts bound the wall clock instead. The live harnesses share
`scripts/lib/broker-harness.sh`: broker readiness is bounded (30 s default,
`NATS_LEAN_BROKER_READY_TIMEOUT`, partial-log safe, broker exit detected early,
log dumped on failure), drivers, `nats auth` calls and whole live steps run
under `timeout --kill-after=10`, and INT/TERM traps reap the brokers and exit
130/143. The Lean contract drivers likewise retry a partially written `.ports`
file up to 30 s, include the ports file and broker log in timeout errors, and
allow 2 s after SIGTERM and 5 s after SIGKILL when reaping a broker.

`lake build` compiles the tests too: `NatsTest` and `nats-test` are default
targets, so `lake build` compiles the test library and the executable. It does
not run them, so a check whose assertion fails is reported only by `nats-test` —
the run `nix flake check` and `scripts/packages-build.sh` perform. A check that
does not elaborate fails `lake build`, because that is a compilation failure.

## Layout

| Path | Contents |
| --- | --- |
| `flake.nix`, `flake.lock` | Lean 4.35.0 from nixpkgs, a C compiler, OpenSSL for the auth-nkey signer bridge and the directly required `sc_tls` v0.9.0 OpenSSL bridge, libuv for LeanIn's `netuv`, `nats-server` and `natscli` for the transport broker checks and the live auth checks, and the three pinned source inputs — `sc-http-lean` v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` `narHash` `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified` `1798588924`), the `sc-tls-lean-v09` source (`sc_tls` v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86`; `flake.lock` `narHash` `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`, `lastModified` `1798128037`) and `leanin` v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (`flake.lock` `narHash` `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`, `lastModified` `1798479674`) |
| `lakefile.toml` | package `leanin-nats`: library `Nats`, test library `NatsTest`, executable `nats-test` |
| `Nats/Wire.lean` | the protocol's byte format: `ClientCommand` encoding, the reference `ServerMessage` decoder, the view decoder and the grown receive buffer |
| `Nats/Info.lean` | the `INFO` options object: nonce, payload limit, protocol generation, the advertised `connect_urls` array carried as data, and the flags a client refuses to ignore |
| `Nats/Auth.lean` | a credentials file: the JWT, the user NKey seed, their validation, the canonical user public NKey encoding, and the `CONNECT` authentication fields (token, user/password, nkey+sig, seeded jwt+sig, bearer jwt) |
| `Nats/Connection.lean` | the protocol machine: phases, subscription table, flush correlation, payload limit, the carried `connect_urls` list, error classification, view deliveries |
| `Nats/Cluster.lean` | the pure cluster pool: `Address` parsing for `host:port` and bracketed IPv6, the deduplicated `Pool` over advertised addresses and configured seeds, and cyclic next-server selection |
| `Nats/Headers.lean`, `Nats/Headers/Builder.lean` | the `HMSG` header block as ranges of the header view, with its canonical encoder: `NATS/1.0`, optional status, ordered fields, `HeaderError`, status 503; the pure checked `HeaderBlock.fromPairs` and exact-byte merge helpers are in `Nats/Headers/Builder.lean` |
| `Nats/Msg.lean` | a delivered message: subject, reply, parsed header block and payload, every byte field a view of the message's own frame |
| `Nats/Subject.lean` | the name grammar: publish and subscription subjects, queue groups, inboxes |
| `Nats/Subscription.lean` | `Options`, the three queue policies, and a subscription's bounded queue and counters |
| `Nats/Request.lean` | `RequestError` and the `RequestResult` outcome of a request |
| `Nats/Client.lean`, `Nats/Client/` | the pure client session: inbound limit, queues, request tracker, session, and `Nats.Event` |
| `Nats/JetStream/` | the JetStream base layer, its clients and its runtime: the checked API root `Nats.JetStream.ApiPrefix` (default `$JS.API`, domain `$JS.<domain>.API`, or any dotted-token imported/remapped prefix; every API subject builder and the four clients' `apiPrefix` field derive from it while payloads, KV `$KV...`/object `$O...` data subjects and server-returned snapshot ack/restore-deliver subjects stay unchanged), policy values (including `PriorityPolicy`), stream and consumer configuration JSON (including stream `subject_transform` and source `subject_transforms`, and consumer `pause_until` and priority-group members), stream, consumer, message and account administration subjects and typed responses (including the LIST/NAMES page builders, the purge and pause exchanges with `ConsumerInfo`'s optional `paused`/`pause_remaining` and typed `priority_groups`, `STREAM.MSG.DELETE`, the `$JS.API.INFO` default account-info exchange, and the snapshot and restore exchanges with `SnapshotRequest`/`RestoreRequest`, `SnapshotResult`/`RestoreResult` and `StreamState.empty`/`toJson`), the direct-get subject, selector/body and raw response decoder (`Api.Direct`), acknowledgement subjects and bodies, the shared `Nats.JetStream.Ttl` encoder, the publish acknowledgement, the consumer's ack-pending bookkeeping, the pure `Delivery` engine, the pure `Submit` classification, retry and typed `Nats-TTL` publish-header model, a pull request with its JSON body and typed statuses, the receive machine that counts a batch, the transport-neutral `Runtime/Push`, `Runtime/Flow` and `Runtime/Pull` IO loops over caller-supplied operations, and the merged `Get` exchange and `Kv`/`Object` models with their transport-neutral clients (the object store's streaming chunk framer, incremental SHA-256, transfer values and pure rules, whole-buffer and streamed content, object info with chunk listing, resumable uploads and their typed refusal), beside the transport-neutral administration client over the closed eighteen-operation administration set and the snapshot/restore client over the chunked `Snapshot.Host` of a bounded request/reply exchange, a publish and a bounded-receive subscription whose queue must hold `Snapshot.maxSubscriptionCapacity` (`32769`) messages for nats-server v2.15.3's worst-case `maxInflight + 1` offered burst (`32 MiB / 1 KiB + 1`, the clamps being `chunk_size` 1 KiB..1 MiB and `window_size` 1 KiB..32 MiB); the value and model modules are pure (the object transfer seam's `Source` and `Sink` are caller-supplied callbacks), the runtime loops name no concrete transport, the clients hold no transport, and `Nats.lean` imports the two administration leaves (`:29-30`), the snapshot/restore client (`:31`), the group's axiom gate and `Delivery`, `Submit`, `Get`, `Kv` and `Object` (`:32-37`) while the runtime loops, the KV, object and administration clients, the object metadata, chunk and transfer modules, the message-delete and account-info leaves and the direct-get leaf stay outside its closure (the `Api` umbrella compiles those three leaves through the checks' coverage module); the `Service` binding (`Nats/JetStream/Service.lean`) and its `Policy` (`Nats/JetStream/Service/Policy.lean`, with the pure `Model` and the by-name `Invariants`) are outside it too; `Get`, `Api.Stream`, `Api.Consumer`, `Api.Msg`, `Api.Account`, `Api.Direct` and `Snapshot` are the JSON-bearing ones |
| `Nats/Sys/` | the system-account request/reply layer: typed request/response models, exact option writers, strict decoders, the `Context` guard, the typed `Error` and the transport-neutral `Host`/`Client` with one request exchange and one bounded broadcast collection (`Nats/Sys/Common.lean`, `Nats/Sys/Server/Monitor.lean`, `Nats/Sys/Server/Control.lean`, `Nats/Sys/Account/Monitor.lean`, `Nats/Sys/Claims.lean`, `Nats/Sys/User.lean`); `Nats.lean` imports `Nats.Sys`, and no module imports a transport |
| `Nats/Service/` | the responder side: the contract, the handler whose `respond` work is `IO` and returns its answer with its proof and whose module carries the ADR-32 error-header formatter, typed service-error parser and error-response helpers, the pure responder session with its state invariants and total transition, the service gate blocks, and `Micro` — the ADR-32 discovery surface under a configurable prefix (default `$SRV`) with build validation returning typed `BuildError` values, error responses and return-time endpoint counters, outside `Nats.lean` and with no gated result |
| `Nats/Service/Runtime.lean` | the transport-neutral responder runtime: the explicit transport operations and serving loops for a transport that supplies them; no package currently imports it, and it is not imported by `Nats.lean` |
| `NatsTest/` | the checks and their harness; `NatsTest/Main.lean` is the executable's entry point |
| `packages/` | one Lake package per dependency boundary: `auth` (token/user-password), `auth-nkey` (NKey, seeded JWT and bearer JWT via OpenSSL), and `leanin-nats-transport` — the transport boundary, carrying all four schemes over LeanIn v0.36.0's pinned TCP carrier (with its core inherited as the `leanin-core` package), its own `Tls.lean` over the directly required `sc_tls` v0.9.0 session's OpenSSL bridge, and sc-http-lean v0.36.0's `WebSocketLeanin` (`http`, `«transport-leanin»` and `«websocket-leanin»` sub-package requirements at `fa1034d2…`) for the WebSocket dial, Upgrade, RFC 6455 pump and Socket view; its two libraries set `precompileModules := true` for LeanIn's `@[extern]` opaques and carry umbrella root modules for the lib-level dynlib plugin initializers precompiled consumers load; see `packages/README.md` |
| `code_map/` | the module, proof and boundary maps for the code in the tree |
| `docs/architecture.md` | the layering: pure protocol core, protocol machine, pure client model, one package per dependency boundary |
| `examples/echo/` | a runnable echo service and client: a complete service — its contract, handler and proof — served over the LeanIn transport |
| `examples/jetstream-echo/` | a runnable worker and client over a JetStream stream and durable pull consumer: the client submits work with its reply inbox in the payload, the worker echoes there and acknowledges the delivery. Its `scripts/test.sh` runs the round trip by default and the terminal-malformed-work and failed-publication contracts by selector, each against an isolated `nats-server` v2.15.3 with JetStream enabled; its non-default `jetstream-echo-fault-server` is the same worker with a first echo publication that fails, so the redelivery is observable |
| `examples/jetstream-kv/` | the LeanIn host for the core KV client and fourteen live contracts: put/get/delete, create-if-absent, compare-and-update, the bucket and key watches in order, history, key purge with its marker, a two-connection live watch, keys enumeration, bucket info/update/storage-refusal/delete, per-entry TTL, wildcard pattern watches, bucket purge with its tombstone policy, and the domain-configured API/fetch prefix round trip with a default-prefix control (KV14). Its `scripts/test.sh` runs one scenario per selector (KV1–KV14), each against an isolated `nats-server` v2.15.3 with JetStream enabled; see `examples/jetstream-kv/README.md` |
| `examples/jetstream-object/` | the LeanIn adapter for the core object client and fourteen contracts: the multi-chunk lifecycle (JO1), a delete whose chunk purge fails after the tombstone (JO2, over a caller-supplied fake), the metadata watch (JO3), bucket lifecycle (JO4), links (JO5), seal refusal (JO6), metadata update (JO7), link-chain get with bucket-link and cycle refusals (JO8), streamed put from a source and get to a sink (JO9), object info with its stored-chunk listing (JO10), resumable upload by index and per-chunk digest (JO11), resume refusal for a missing, stored-at-index-0 or unexposed stored prefix (JO12), typed digest mismatch on a corrupted stored chunk (JO13), and the domain-configured API and watch-fetch prefix round trip with a default-prefix control (JO14). Its `scripts/test.sh` runs one contract per selector; see `examples/jetstream-object/README.md` |
| `examples/jetstream-admin/` | the LeanIn host for the transport-neutral administration and snapshot/restore clients and twenty-two contracts: stream create/info/update/delete (AD1), consumer create/info/delete (AD2), the stream/consumer list and names pages (AD3), stream and consumer config breadth round trips (AD4, AD5), direct get by sequence and last subject (AD6), message get with parsed headers (AD7), message delete with the typed missing-sequence error (AD8), stream purge by sequence/keep bounds and full purge (AD9), purge by subject filter (AD10), account info and limits against configured account limits (AD11), consumer pause/resume with structured info (AD12), the domain-configured admin/direct-get/publish round trip with a default-prefix control (AD13), the static explicit-accounts mapped/imported prefix with an unmapped refusal and default control (AD14), consumer priority/pause configuration round trip with typed broker refusals (AD15), typed consumer priority-group info state (AD16), general-publish `Nats-TTL` expiry, `max_age` bound and typed refusals (AD17), stream subject transforms config with live transformed storage (AD18), the multi-chunk snapshot and restore round trip with headers and stored times (AD19), snapshot/restore typed errors with subscription release and complete controls (AD20), the domain-configured snapshot/restore API prefix with verbatim server-returned chunk subjects and a default-prefix control (AD21), and the default-window snapshot in-flight delivery over more than 64 chunks with `snapshotHost` sizing the delivery subscription to `maxSubscriptionCapacity` and a bounded-read silent-then-message leg (AD22), each against an isolated `nats-server` v2.15.3 with JetStream enabled (AD11 with an explicit account-limits config, AD13 and AD21 with a domain configuration, AD14 with static explicit accounts only); see `examples/jetstream-admin/README.md` |
| `examples/sys-plane/` | the LeanIn host (`SysPlaneSupport.lean`, `TransportBridge.lean`) for the transport-neutral system-plane client and five live scenarios against nats-server v2.15.3: SP5 server monitoring and bounded filter-mismatch collection, SP6 account monitoring with `PING`/`NSUBS`, SP7 `RELOAD`/`LDM`/`KICK`, SP8 claims against an operator + FULL directory resolver broker, and SP9 user info. Its `tests/` holds the ADR-32 contract documents `SP1`–`SP9`, and `examples/sys-plane/README.md` records the live versus pure-only endpoint coverage and the empty-`Connz`, `CLAIMS.DELETE`, lookup and targeted-user-info limitations |
| `examples/jetstream-service/` | a caller, two workers and the service binding over one JetStream stream and two durable consumers: the push server runs `Nats.JetStream.Service`'s push mode over `Runtime.Push`, the pull server runs its pull mode over the completion-paced `Nats.JetStream.Runtime.Pull`, and the binding publishes the handler's result before that delivery's settlement, while the caller submits with `Nats.JetStream.Submit` over the LeanIn submit adapter. Its `scripts/test.sh` runs one real-broker scenario per gate selector — JS1 push completion and acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit, JS5 domain-configured service setup and push/pull fetch route with a default-prefix control, JSB3 grouped non-explicit refusals, JSB4 ungrouped push `none` dispatch and pull `none` refusal, JSB5 ungrouped push `all` cumulative order and refusals, and JSB6 working exposure and refusal — each against an isolated `nats-server` v2.15.3 with JetStream enabled, except that JS4 kills its broker with `SIGKILL`; JSB1 (binding result-before-settlement) and JSB2 (grouped and bounded push) are focused library-caller scenarios and not gate steps; see `examples/jetstream-service/README.md` |
| `examples/jetstream-queue/` | a worker over a durable explicit-acknowledgement push consumer, and the JQ1 driver, which builds `Push.Config` with `deliver_group = some "s2-workers"` and supplies its own `Push.Ops`. Its `scripts/test.sh` runs JQ1 as a gate step against two isolated `nats-server` v2.15.3 brokers, one grouped and one ungrouped control, and verifies the traced `SUB` queue field and one `+ACK` per delivery; grouped non-explicit policies are refused typed before transport by the Service binding and `Push.run` (JSB3), and the flow runtime is outside JQ1 |
| `examples/jetstream-push-window/` | the finite push-window driver: PW1 (gate step) runs over a real `nats-server` v2.15.3 for capped settlement order, the omitted default's unbounded burst, and a zero window refused before subscribing; PW1-CAP (gate step) runs no broker and caps handler concurrency over a fake `Push.Ops` |
| `examples/service-micro/` | the ADR-32 micro service: `micro-server` builds and serves a definition, `micro-client` discovers it from another connection, and `scripts/test.sh` runs SM1–SM17 as gate steps — SM1–SM4, SM7 and SM10–SM16 against an isolated broker (including configured-prefix/queue-group route, emitted error response and live counters), SM5/SM6/SM8/SM9 configuration-only and SM17 the typed parser, with no broker |
| `examples/jetstream-dlq/` | a caller and a worker under `Nats.JetStream.Service.Policy`: `scripts/test.sh` runs JDP1 (a duplicate key settles without a second handler invocation), JDP2 (an exhausted delivery is dead-lettered once and terminated), JDP3 (the dedupe store evicts at its bound without disturbing a settlement) and JDP4 (the policy refuses non-explicit acknowledgement before transport and passes working without a dedupe record) as gate steps, with selectors `duplicate`, `dead-letter`, `eviction` and `policy-boundary` |
| `examples/auth-nkey/` | the fake-peer client-route scenarios and the live NKey/seeded/bearer broker checks |

## Protocol coverage

| Client command | Encoded | Server frame | Decoded |
| --- | --- | --- | --- |
| `CONNECT` | yes | `INFO` | yes |
| `PUB` | yes | `MSG` | yes |
| `HPUB` | yes | `HMSG` | yes |
| `SUB` | yes | `+OK` | yes |
| `UNSUB` | yes | `-ERR` | yes |
| `PING` | yes | `PING` | yes |
| `PONG` | yes | `PONG` | yes |

The format is the one documented at
<https://docs.nats.io/reference/reference-protocols/nats-protocol>.

## Design notes

- **Payload lengths are byte counts.** A payload may contain `\r\n`, so a body is
  taken by its declared length and only then checked for its terminating `\r\n`.
  A decoder that scanned for the delimiter inside the body would corrupt any
  message whose payload contains one.
- **Decoding has three outcomes, not two.** `decode` returns `some (frame, rest)`
  for a whole frame, `none` when the buffer may still become one once more bytes
  arrive, and an error when the front of the buffer cannot be a frame at all.
  Retrying an error cannot help; the transport must fail loudly rather than
  re-read.
- **No maximum body size.** The declared length comes from the peer, so bounding
  the buffer belongs to the transport that reads it, not to the codec.
- **`CONNECT` and `INFO` carry JSON as text**, and `Nats.Info` is a reader of
  that one object rather than a JSON parser. A member the client does not know
  is skipped whole — an unknown array member and a nested object are legal — so
  a search for `"max_payload"` cannot read another member's number.
  `connect_urls` is a known top-level member read as data: an array of JSON
  strings, with absent `none`, empty `some []`, and a wrong type, wrong element,
  escaped entry, trailing comma or unterminated array refused as a malformed
  `INFO`. A known member with the wrong type is an error rather than a default:
  putting a wrong limit in `CONNECT` is worse than refusing the server.
- **The machine is data, not a loop over a socket.** `Nats.Connection` takes a
  state and either server bytes or a caller command and returns the next state
  and the effects a transport would carry out. Only a transport blocks, which
  is why every ordering rule — `CONNECT` before any other command, one `PONG`
  per flush, a message delivered only to a live sid — is checked from byte
  literals.
- **`CONNECT` states what the client can do, not what it would like to.**
  `verbose:false` because the machine asks for no `+OK`; `pedantic:false`;
  `tls_required` true exactly when the carrier established verified TLS, because
  the machine itself speaks no TLS and the flag states what the carrier provides;
  `echo:false` only when the
  server speaks protocol 1, because the option does not exist before that; and
  `headers:true` with `no_responders:true` only when the server announced
  headers, which is safe because an `HMSG` is routed to the subscription its
  sid names. `no_responders` is what makes a server answer a request to a
  subject nobody subscribes to with a status-503 header on the request's
  inbox, which `Request` settles as `noResponders`; a request a live subscriber
  receives but does not answer still settles as `timeout`. The LeanIn transport
  observes both outcomes against a real server.
- **A later `INFO` is normal traffic.** The protocol lets a server re-send it
  whenever something changes, so the machine applies the payload limit it
  carries instead of failing. When the frame carries `connect_urls` the machine
  replaces the advertised address list it holds as data; a frame omitting the
  member keeps the last list, and a disconnect clears it. The core never dials
  or follows an advertised address: the LeanIn transport builds a server pool
  from configured seeds and these advertisements, selects the next known server
  on an established loss or a retry-eligible failed attempt, and leaves caller
  `close`/`drain` terminal. `ws_connect_urls` and `ldm` are not read. Advertised
  `connect_urls` are client TCP listener addresses, so a `ws`/`wss` route dialing
  one may fail behind a ws/wss-only ingress or a distinct WS port and fall
  through the known pool and seeds; the live cluster contracts cover `tcp`.
- **A close waits for the flushes it is owed.** With a flush outstanding,
  `close` enters `draining` rather than tearing down: the machine keeps
  answering the server and delivering to live sids, refuses new commands, and
  closes when the last correlated `PONG` arrives. With none outstanding it
  closes at once. Nothing is sent either way, because the protocol has no close
  command.
- **A recoverable server error is reported, not fatal.** `Invalid Subject` and
  the subscription and publish permission violations reach the caller as a
  `Report` effect with the connection still usable; every other `-ERR` text ends
  the connection carrying the server's own wording, and an error this client
  does not classify is treated as fatal rather than guessed at.
- **A header block is parsed from the exact segment the frame cut.** The
  `NATS/1.0` line, an optional three-digit status and each `key: value` line are
  bounded by the bytes the `HMSG` header size names, so a block that never ends
  cannot make the scan outrun the buffer. The status description and each key and
  value are ranges of that header view, not copies. Duplicate keys keep their wire order
  and exact bytes; a malformed or truncated block ends the session rather than
  becoming a partially trusted `Msg`.
- **A slow consumer is accounted for, not guessed at.** A subscription's queue
  is bounded by an item capacity and an optional encoded-byte cap, with no
  unbounded policy. `dropNewest` counts the arrival, `dropOldest` removes one
  head only when the arrival then fits, and `block` holds one message outside
  the queue; every transition keeps `received = delivered + dropped + queued +
  blocked`, and the `slowConsumer` event is the rising edge of one full episode.
- **A request is an instance, settled once.** The tracker allocates the handle,
  the `INBOX.<id>.<counter>` reply subject and the sid, and removes the pending
  instance at settlement, so a late answer is discarded and a late deadline is a
  no-op. The tracker pairs each settlement with one unsubscribe of its inbox;
  a live settlement sends that `UNSUB`, and a fatal close suppresses it because
  there is no live connection. Closing settles every pending instance with the
  close's cause; status 503 settles its own instance as `noResponders`.
- **A handler carries its proof in its answer.** `respond` is concrete `IO` and
  returns an `Answer` for an accepted payload: the `Response` to publish — an
  optional header block and the bytes — and the proof that it stands in the
  contract's relation to that payload. So
  `Handler.answer_satisfies_contract` is the answer's own field surfaced for one
  payload, and the session can emit the publish effect for the answer's response
  without running handler work or trusting a response computed elsewhere.
  `accepts` decides in `Bool` and `relates` is a `Prop` on purpose: refusing a
  request and answering it wrongly are different failures, and the relation names
  the second without folding it into the first.
- **A pending request holds the inputs of its own answer.** A completion does not
  look the handler or the payload up: the pending entry stores the handler, the
  payload that handler accepted, the inbound header block, the reply subject and
  the acceptance proof, and the completion supplies the response that handler
  returned; so the emitted response is that handler's answer to that payload,
  addressed to that request's inbox. Pending ids are unique and already among the
  seen ids by the state's own invariant, so a completion removes exactly the
  selected entry and a repeat publishes nothing — the entry is gone, so the
  second completion finds no pending id and is refused as `stale`, or as `phase`
  once the session has closed. The
  request id in the effect is local correlation metadata, not an extra wire field.
- **The responder's lifecycle is a fence, and a refusal is not an effect.** A drain
  stops acceptance and lets the outstanding requests finish; the completion of the
  last one publishes its response before the terminal close; a close with work
  outstanding is refused with the typed `outstanding` refusal instead of
  discarding or answering it, and one with nothing pending closes cleanly. A
  request on a session that is not `open` is refused as `phase`, the acceptance
  conditions are checked in a fixed order — `phase`, `stale`, `unknownSubject`,
  `noReply`, `rejected` — so a request that fails several is refused by the first
  one reached, and every refusal comes back in `Outcome` beside an empty effect
  list.
- **A dequeue is a caller input, not a read loop.** While the session is open,
  `dequeue sid` emits the queue head and lets one blocked message enter the
  freed slot; a draining or closed session, an unknown or closed subscription
  and an empty queue all leave the state unchanged and emit nothing. Inbound
  bytes queue non-request deliveries and settle request inboxes; the caller
  decides when to take a queued message.
- **The receive path copies a message frame once.** A read is appended to a
  grown buffer (`Nats.Wire.Buffer`), and the view decoder scans that buffer as
  spans: the header line, the body, the remainder and every field are ranges,
  so an incomplete or malformed frame copies nothing and a control frame carries
  no message fields. A completed `MSG` or `HMSG` copies its whole frame once,
  after the body and its terminating `\r\n` are confirmed, and rebases its
  subject, sid, reply, header and payload onto that copy; moving them there copies
  no field. The undecoded remainder stays a view of the read, so a message no
  longer needs the read it came from while the bytes behind an unfinished frame
  still do.
- **Ownership survives the hand-over.** The connection's `Delivery` carries the
  decoder's views unchanged; a delivery the subscription queue accepts is retained
  as that exact `Msg`, in its queue or in its one `block` slot; and a settled
  request carries the same `Msg` in its settlement. Equality of `Msg` is a
  check-suite and witness facility — the derived instance copies each view it
  compares — and no receive, delivery, queue or settlement path compares messages.

## Roadmap

`docs/architecture.md` fixes the layering — a pure protocol core, a connection state
machine, a pure client session, and a carrier boundary the LeanIn transport
package implements — and the four capability phases, with phase 2 split into a pure-model part
and a transport part.
They are a capability order: each phase is something a client has to be able to do, and
the later ones build on the earlier ones.

1. **The protocol, with no socket** — the byte format, the `INFO` options, the
   credential data (creds file, seed decoding, JWT subject) and `CONNECT`'s
   authentication fields, then `Nats.Connection` as data. This phase is
   complete: the modules are pure, and the checks drive them from scripted
   bytes. The invariants of this code are proved — about this code only, never
   about a server — with their complete axiom sets audited against `{propext,
   Classical.choice, Quot.sound}`: the wire's byte accounting, the decoder's
   read and slice bounds, frame completeness for the covered shapes, and the
   machine's C15–C19 at the transition boundary. Also proven at the code level:
   every successful decode strictly consumes bytes, which makes the frame
   splitter total (C32–C33), and `feed` applies exactly the frames a decoding
   trace takes, so a decoder error reaches `feed`'s failure branch after the
   frames before it, with no `Send` after it (C34). The view decoder the
   receive path runs is separately proven to agree with the reference decoder
   shape by shape (`decodeSlice_refines_decode`), and the one frame copy it
   makes for a completed message is the subject of the ownership results. The
   splitter stays private, which is an implementation choice rather than a gap
   in that proof. What none of the theorems establish is anything about a
   server: malformed-input detection is proven against this client's own
   decoder and splitter, not against what a server sends.
2a. **The pure client model** — `Nats.Headers`, `Nats.Msg`, `Nats.Subject`,
   `Nats.Subscription`/`Nats.Options`, `Nats.Request` and `Nats.Client.Session`
   above the machine: bounded queues and their accounting, request instances and
   their settlement, two delivery routes, an open-phase caller `dequeue`, drain
   and close. The pure model is complete, with the shared retry and replay policy
   in `Nats.Client.Recovery` beside it, and authentication on the existing route
   is complete (phase 3), while phase 2b's remaining real-server closure
   observations are listed under its section. The model reads no clock,
   opens no socket and starts no thread: a deadline is an input, an inbox id is
   the caller's, and a transport that carries the effects belongs to phase 2b.
   It closes with every model transition and rejection exercised by scripted
   bytes, no check opening a socket, and the model's gated invariants proved and
   audit-clean; C37 and C67 are the pure boundary and the public name surface rather
   than theorems, and C46's one-head `dropOldest` condition is proved. The responder side,
   `Nats.Service`, is proved to the same standard: its thirteen audited results
   fix the handler's answer proof and the responder session's pure acceptance,
   completion of each typed response (header block and bytes) or of no answer,
   interleaving and lifecycle. Its `IO` callbacks are a handler's `respond` and
   `respondWithPublish` (defaulting to `respond`), which runtimes outside
   `Nats.lean`'s imports run; the model itself adds no transport. The
   message-ownership results connect the view decoder to the
   model's hand-over:
   a completed message owns its frame, and its field and header ranges are views
   of that frame; the connection delivery, the subscription queue and a
   request settlement retain that same message. What it does not establish is a
   server: a `deliver` effect is the model's acceptance of a message, not a
   broker's delivery.
2b. **LeanIn driver and carrier** — `packages/transport-leanin` supplies the
   driver that couples the session to a carrier over LeanIn's pinned TCP loop.
   Each NATS-using worker owns one connection started by `Connection.startOn` on
   that worker's executor (`tcp`/`tls` through `Runtime.connectPinned`, `ws`/`wss`
   through the worker-lane compiled owner/reader machines and a pinned
   `WebSocketLeanin` dial); the returned `Connection` is the connection owner,
   and short-lived
   `Connection.client`/`Connection.service` handles carry that worker's client
   operations and durable service registrations, with a program-owned registry
   ending all live connections; worker selection uses the public machine-awaitable
   `Task.Async.currentOwnerLane?` accessor directly. Reconnect is per worker
   connection through the typed episode exit. The `Connection.Config` carries an
   optional credential and signer, so an
   unauthenticated `CONNECT` is one configuration rather than the only one. The
   client advertises `no_responders` in `CONNECT` whenever the server announced
   headers, so a request to a subject nobody subscribes to settles as
   `noResponders` on the server's status-503 header, and a request a live
   subscriber receives but does not answer still settles as `timeout`. The
   direct-TLS route reads the server's plaintext `INFO` first, upgrades the same
   socket through the package's `Tls.lean` over the shared `sc_tls` v0.9.0
   session, and only then sends `CONNECT` with `tls_required:true`. The client
   retries an established loss and replays retained subscriptions before the
   publications it accepted while offline, bounded by its reconnect
   configuration; its `reconnect-replay` and `reconnect-controls` selectors
   observe one established loss on each of the four carriers and the
   initial-retry and exhausted-replacement controls. The core's session supplies
   the loss and replay operations (`Nats.Client.Session.onLoss`,
   `replayOnRecovery`), and `Nats.Client.Recovery` states the policy the client
   follows. Scenarios against a real `nats-server` observe delivery,
   request/reply, flush ordering, drain and close, and their evidence is an
   observation of that server build, not a proof of a delivery guarantee; this
   client claims none. The current auth live observations — the NKey,
   seeded-JWT and bearer flows plus the carried token/user-password flows — do
   observe their own SUB/PUB flush acknowledgements and their fatal
   `Authorization Violation` refusals, but they do not cover the broader
   phase-2b closure scenarios: queue-group delivery, request/reply,
   reconnect/replay, or a generic protocol-error path. This phase remains open.
3. **Authentication** — complete. `packages/auth` (`leanin-nats-auth`) supplies token
   and user/password; `packages/auth-nkey` (`leanin-nats-auth-nkey`) supplies the
   OpenSSL Ed25519 signer and the seed-only NKey, seeded `.creds` JWT and
   bearer JWT constructors behind the existing `Nats.Auth.Signer` seam. The
   client routes are covered by the core and package checks and the fake-peer
   scenarios; the live observations against local `nats-server v2.15.3`
   brokers, with credentials generated by `natscli 0.5.1` `nats auth`, are the
   six results recorded in `packages/auth-nkey/README.md`. They are
   observations of that setup, not a general server-acceptance guarantee.
   Reading credentials and binding `CONNECT` fields was phase 1.
4. **Transports beyond plain TCP** — `ws://` and verified `wss://`, each
   supplying only a carrier, plus verified direct `tls://`, are all carried by
   `packages/transport-leanin`. It builds over LeanIn's TCP carrier, pinned to
   the `v0.36.0` release (`02b5feb520ee03e2a33eef7cb38591c84be6e70a`;
   `flake.lock` reads back `narHash`
   `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`, `lastModified`
   `1798479674`), with its
   own `Tls.lean` over the directly required `sc_tls` v0.9.0 session for direct
   `tls://`, and `wss://` maps its `caFile`, client certificate/key pair and
   `serverName` override (`tlsServerName`) to sc-http-lean's `TransportLeanin`,
   which drives the same shared `sc_tls` v0.9.0 session
   (`flake.lock` reads back `narHash`
   `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`, `lastModified`
   `1798128037`); its
   WebSocket connection layer is sc-http-lean
   v0.36.0's `WebSocketLeanin` (`packages/websocket-leanin` over
   `packages/transport-leanin`), required at peeled rev
   `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object
   `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`) together with the root `http`
   package as `http`, `«transport-leanin»` and `«websocket-leanin»`
   (`flake.lock` reads back `narHash`
   `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified`
   `1798588924`; the three Lake requirements and the package and twelve
   example manifests carry the same rev/inputRev). Its two
   libraries set `precompileModules := true` because LeanIn's module files carry
   `@[extern]` opaques resolved only through precompilation, and their umbrella
   root modules supply the library initializers precompiled consumers load as
   lib-level dynlib plugins; `Connection.startOn` starts each worker's
   connection, with `tcp`/`tls` episodes over `Runtime.connectPinned` and its
   `PinnedConn`-carried machines and `ws`/`wss` episodes over the compiled
   non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` machines spawned on
   the worker lane with the pinned `WebSocketLeanin` dial; `Connection.client`
   and `Connection.service` create the worker-bound `Client` and `Service`
   handles, and the five service routes register on a `Service` handle's worker
   connection over all four carriers (`tcp`, `tls`, `ws` and `wss`) through the
   per-worker connection engine and its socket view;
   the package's Lake manifest and the root flake's inputs are separate
   declarations and resolutions, and the earlier release pin is history.
   The adapter's `Channel` reads stay message-level while its writes use the
   view, and the engine's `ws`/`wss` channel uses the view for reads; mixing the
   adapter's message-level and view reads is unsupported because the view's
   retained suffix is not drained by    `recv`/`recv?`. Pinned v0.36.0 supplies
   write admission, close fencing and `Config.closeTimeout` plus the
   `Http.WebSocket.Session` core and W3's additive client surface: the adapter
   adopts one send mailbox per connection (`openMailbox`, `offer`,
   `flushMailbox`/`writtenSeq` ordering NATS `FLUSH`/PING buffers after prior
   `PUB`s at mailbox sequence and the pinned write slot; view `write` and
   `sendBinary` payloads split at the effective chunk bound
   `min(Config.socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte
   bound is positive, and the adapter tracks unflushed message count and payload
   octets and flushes before an offer would exceed `maxQueuedMessages` or
   `maxQueuedBytes`, so payloads beyond the queue byte bound complete as
   consecutive complete binary messages without parking), maps `writeQueue`,
   `outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes`
   (default `writeFrameBytes`, 1 MiB; `0` falls back) and `closeTimeout`
   (default `none`; a caller may set a bounded span such as `some 5000 ms`),
   and uses `Http.WebSocket.RetainedBuffer`/`ByteView` for the retained read
   suffix; it keeps one `writeLock` across each whole
   `write`/`sendBinary`/`flush`, `closeLock` then `writeLock` for close/abort,
   and orders close stop-read → await settlement → `Socket.close`, while
   `Socket.readView?`/`readWithView?` delegation and `Client.startPump` are
   deliberately not adopted. WS2's
   exact Upgrade wording derives from the pinned
   `wrongStatus` text, the view-level `StreamError` has no cleanup-cause
   constructor, close-after-local-close TLS truncation is treated as
   peer-terminated release, and an observed peer Close or abrupt view end is
   ordinary end of stream for NATS reconnect while malformed frames stay
   protocol failures. Both pin moves are compile-cone source-compatible with no
   compatibility shim and no nats-relevant API change, leaving the
   `WebSocketLeanin` and `TransportLeanin.Config`/`Error` client API and
   sc_tls's client `Tls.Session`/`Tls.Config`/`Tls.Error`/`Tls.Handshake` API
   unchanged: LeanIn v0.36.0 is an additive public API release with no public
   API change to existing run/spawn/spawnAwait signatures and no new
   classifier, effect-verb or awaitability row — #334 adds
   `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned`
   computations with lexical restore, entry seeding from firing `Task.Ctx.local`,
   propagation through `Pinned` ops/derived contexts, compiled/hand-written
   `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
   installation via `withLocal`; existing `Pinned` signatures/awaitability
   unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`;
   this repository does not call `Pinned.local`/`withLocal` and needs no source
   adaptation; compile-cone source-compatible; sc-http-lean
   v0.36.0 moves the pin compile-cone source-compatible with no compatibility
   shim, no production source adaptation and no nats-relevant API change (sc_tls
   v0.9.0 unchanged), carrying the earlier HTTP-client/H2 and W3/adapter
   surfaces and adding #260's server H2 start/complete telemetry and
   `HttpOtel.ServerH2StartAdapter`, #261's client
   `CallOptions`/parenting/lifecycle token/destination-role redaction, and
   #262's unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
   client-facade surfaces not adopted here (no feature adoption). Its carried
   HTTP-client/H2 surface is:
   `Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes`
   on retaining HTTP/2 streaming, the async shared-Executor helpers
   `Client.runOn`/`openStreamOn`/`closeAsync`,
   `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`,
   typed `Error.streamProtocol`, `Error.unprocessedFor?` and
   `StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
   mixed H2/H1 benchmark, with package code adapted where hand-written
   `runWithAbort` wrappers exist; sc_tls v0.9.0 remains unchanged. Carried
   earlier sc-http-lean releases add #251's end-to-end HTTP/3 client benchmark
   (loopback-only), #252's explicit client protocol policy (auto negotiation
   never selects or probes H3; H3 is opt-in) and #254's `TransportQuic`
   congestion-write retry and congestion-refusal retry, carry #248's
   `tlsServerName` server-name override (adopted here: `Tls.Config.serverName`
   maps to `TransportLeanin.Config.tlsServerName`, while the URL authority,
   Upgrade `Host` and resolver input stay the endpoint host with no resolver
   mapping), and fixes #253's `TransportStd` HTTPS `BodySource` upload across TLS
   records (not adopted here). Available and not
   adopted, deferred migrations: H2
   non-retaining client streaming (#240, `TransportLeanin` client streaming
   with `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend
   (#241), server-side TLS (#238, `packages/http-server-leanin`), the H1
   streaming-sink `Expect: 100-continue` policy (#242,
   `packages/http-server-leanin`) and standalone HTTP/3 (#249,
   `packages/transport-quic`), and sc_tls v0.9.0's `Tls.Server` server-mode
   record session (`AlpnPolicy`, `Config`, `Error`, opaque `Context`/`Session`
   and their operations, re-exported by `Tls`).
   The WebSocket RFC 6455 contracts belong to sc-http-lean
   (`Http/WebSocket/*`, `packages/websocket-leanin/check/*`,
   `tests/websocket/*`); the NATS-visible adapter contracts are `ws1`, `ws2`,
   `ws4`, `ws18`–`ws25` (`ws23`/`ws24`/`ws25` focused non-default), `wsf`,
   `lbc*ws/wss`, `l1c1`–`l1c4`, `can5`, `wss1`–`wss3`, `wss-server-name`,
   `wss-mtls` and the client/service ws/wss selectors.
   `Tls.Config` adds the client identity pair and the `serverName` override to
   `caFile`; verification is mandatory, and `insecureSkipVerify := true` is
   refused typed before any connection or TLS byte (pinned `sc_tls` v0.9.0
   exposes no verification-off hook; sc-tls-lean #26). `Tls.Facts` reports the
   effective server name and `verified := true` for attached `tls://`/`wss://`
   carriers (`verified` derived from mandatory-verification handshake completion,
   sc-tls-lean #27); the certificate, key and CA files are read per new session.
   A listener that requires TLS announces
   `tls_required:true` in its `INFO`; the client accepts that greeting because
   its carrier is verified, and its `CONNECT` declares `tls_required:true`. A
   plaintext carrier that meets that greeting is refused as
   `ConnectionError.handshake .tlsRequired` (the `tls-required` selector, C23).
   The slow evidence covers the channel `tls1`–`tls8` and `wss1`–`wss3`
   selectors, `wsf`, the new channel `tls-mtls`, `tls-server-name`,
   `tls-insecure-refused`, `tls-facts`, `tls-reload`, `wss-server-name` and
   `wss-mtls` selectors, the client `tls`/`wss` selectors with the ported
   TLS2/3/5/8/9 relations and the new `tls-required`, `connection-tls-facts`,
   `client-tls-config` and `client-wss-config` selectors, the client cluster
   discovery and failover selector (`cluster`, CD1–CD5), and the service `tls`
   selector (TLS7 plus the WS2 wss service routes). TLS2/3/5 are kept-as
   and ported, TLS7 is ported to the service driver, and TLS8/9 are ported with
   the `.transport` nested-cause category rename. The repository's
   `scripts/check.sh` builds its six contract drivers (channel, client, service,
   dispatch, JetStream and standalone cluster) and runs a partial
   selector list (full list: `scripts/check.sh:86-137,384-416`), keeping those
   TLS and `wss://` selectors in the slow set. The channel driver's WebSocket
   adapter contracts are `ws3` and the eight `ws18`–`ws25` contracts (focused,
   run by name; `ws23`, `ws24` and `ws25` stay outside the default gate counts)
   after
   the old scripted adapter selectors `ws5`–`ws17` and their
   `L1-ws-adapter-*.md`/`L1-channel-ws-extension-refusal.contract.md` files were
   pruned with the hand-written RFC 6455 pump. The LeanIn client retries an
   established loss and replays retained state on every carrier it builds, and
   its `reconnect-replay` selector covers all four of its carriers. The phase is
   not closed: the cluster pool and failover contracts CD1–CD5 run over plaintext
   `tcp` (a live two-node cluster and controlled peers), no dev machine has
   reached a cluster through `wss`, and no direct-TLS or `wss://` observation
   covers a general server, proxy or trust store; client certificates (mTLS) are
   covered by loopback contracts against `nats-server` 2.15.3 and controlled
   peers, not beyond them.

The JetStream runtime is built on plain NATS, after these four phases rather than
as a replacement for them: a client has to carry ordinary messages first.
The JetStream base layer is in the tree — `Nats.JetStream`'s policy values, stream and
consumer configuration JSON (including mirror/sources/republish, direct-access
flags, metadata, placement, compression, backoff, filter subjects, flow control
and idle heartbeat), administration request and response shapes including the
stream-purge, consumer-pause, message-delete and `$JS.API.INFO` account-info
exchanges, the message-get and direct-get request/response models (`Get`,
`Api.Direct`), acknowledgement subjects and
bodies, publish acknowledgement, consumer acknowledgement-pending model, the
pure `Delivery` engine, the pure `Submit` classification and retry model, a pull
request with its typed statuses, and the receive machine that counts a batch —
and the LeanIn package adds the one-shot
`Client.fetch` and `publishWithAck` primitives over them. Every API route
derives from the checked `Nats.JetStream.ApiPrefix` (default `$JS.API`, domain
`$JS.<domain>.API` or any imported/remapped dotted-token prefix) on the four
clients and from the LeanIn `Client.Config.apiPrefix` for fetch; only API and
fetch request subjects move, while payloads, `$KV`/`$O` data subjects and
server-returned snapshot acknowledgement and restore-deliver subjects stay
unchanged. The
key-value, object-store, administration and snapshot/restore surfaces with their
transport-neutral clients are in the tree too:
`Nats.JetStream.Kv` maps a bucket's keys, stream settings and mutation
headers and drives key enumeration and the bucket lifecycle through `Kv.Client`;
`Nats.JetStream.Object` holds an object's metadata, chunk layout and digest —
with its incremental SHA-256, streaming chunk framing and transport-neutral
streaming and resumable-upload rules — and drives bucket lifecycle, whole-buffer
and streamed content, object info with chunk listing, resumable uploads, links,
sealing, metadata update and the metadata watch through `Object.Client`;
`Nats.JetStream.Api.Direct` models the direct-get
request subject, selector/body and raw response decode, without adding an
administration client operation; and `Nats.JetStream.Admin.Client` drives the
closed eighteen-operation administration set over the `Api.Stream`,
`Api.Consumer`, `Api.Msg` and `Api.Account` request shapes and the
`Nats.JetStream.Get` leaf, with `ListRequest`/`NamesRequest` in the stream and
consumer leaves and listings paged by the server-reported `offset + limit`;
`Nats.JetStream.Snapshot` holds the snapshot/restore client `Snapshot.Client`
over a `Host` of a bounded request/reply exchange, a publish and a subscribe
with a bounded `nextWithin` and an `unsubscribe`, driving `Api.Stream`'s
snapshot and restore shapes and using server-returned acknowledgement and
deliver subjects verbatim. A snapshot's delivery subscription must be able to
queue at least `Nats.JetStream.Snapshot.maxSubscriptionCapacity` (`32769`)
messages: on nats-server v2.15.3 the server clamps `chunk_size` to
1 KiB..1 MiB and `window_size` to 1 KiB..32 MiB, sets `wndSize` to
`max(window_size, chunk_size)` and `maxInflight = wndSize / chunk_size` (at
most `32 MiB / 1 KiB = 32768`), sends at most `maxInflight` data chunks before
acknowledgements including a reply-less trailing partial chunk on a slot, and
sends the empty terminal message without a slot, so `maxInflight + 1` messages
can be offered; the bound is scoped to nats-server v2.15.3's clamps and the
example LeanIn host sizes each snapshot delivery subscription to it. Each client
sequences each operation through caller-supplied callbacks, and the examples
under `examples/` supply the LeanIn hosts through their local bridges. The
completion-paced runtime is the three transport-neutral IO loops under
`Nats/JetStream/Runtime/` — `Push`, `Flow` and `Pull` — and
`examples/jetstream-service/` runs the push and pull loops over the LeanIn
transport through the service binding. Their evidence is the scripted runtime
checks and fakes, not a broker contract, and Flow has no broker contract for its
external control signal; the LeanIn `Submit` adapter compiles and drives the
scripted-checked pure model, and it is not an advertised route. Its `submit`
path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the
service's local `nats-server` v2.15.3 scenarios — service-composition coverage,
not a dedicated adapter-package broker contract. The core embeds no
concrete transport. The listed broker evidence is limited to a local
`nats-server` v2.15.3. The JetStream
exchanges observed
are `examples/jetstream-echo/`'s three real-broker scenarios (the round trip,
terminal malformed work, and a failed echo publication recovered by redelivery),
`examples/jetstream-kv/`'s fourteen bucket contracts (KV1–KV14),
`examples/jetstream-object/`'s fourteen object contracts (JO1, JO3–JO11, JO13
and JO14 against a broker; JO2 over a caller-supplied fake; JO12's three broker
cases — missing-prefix refusal, stored-prefix-at-index-0 refusal with its
index-1 control, and the untouched-prefix control — and its two fake-`Broker`
cases — unsupported-response refusal and listed-prefix control),
`examples/jetstream-admin/`'s twenty-two
administration and snapshot/restore contracts (AD1–AD22), and
`examples/jetstream-service/`'s five service scenarios (JS1 push completion and
acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull
failure exit, JS5 domain-configured push/pull and fetch route) and four binding
scenarios (JSB3–JSB6), and the queue, push-window and dead-letter examples' JQ1,
PW1/PW1-CAP and JDP1–JDP4, with the service-micro example's SM1–SM17 (SM5, SM6,
SM8, SM9 and SM17 configuration-only), the broker-backed runs against that local
`nats-server` v2.15.3, which is an observation
of that build rather than a delivery guarantee; the object example's purge-failure
contract (JO2) runs over a caller-supplied fake and is not a broker observation,
and JS4 kills its broker with `SIGKILL`. These are scenario observations, not rate
measurements: no redelivery, breach, or hang rates are measured. The leafnode
protocol is not on this list at all — it is a server-to-server link, where a leaf dials
its hub on the hub's leafnode port, and a local client always speaks the ordinary
client protocol to the server nearest to it.

Consumer pause is modelled through the `$JS.API.CONSUMER.PAUSE` exchange (its
default prefix; a configured `ApiPrefix` prefixes the route), the
`paused`/`pause_remaining` fields on `ConsumerInfo`, and the consumer
configuration's own `pause_until` member. Consumer priority groups are modeled
by the configuration's `priority_groups`, `priority_policy` (`none`, `overflow`,
`pinned_client`, `prioritized`) and `priority_timeout` members and by typed
`priority_groups` (`PriorityGroupState`) entries on `ConsumerInfo`; stream
subject transforms are modeled by `StreamConfig.subject_transform` and
`StreamSource.subject_transforms`; both pass through the existing
create/info/update exchanges, and no separate consumer-update operation is
added. Per-message TTL uses the shared `Nats.JetStream.Ttl` encoder (a
one-second minimum): the KV bucket's `allowMsgTtl` create flag maps to the
stream's `allow_msg_ttl` member and KV writes carry the optional `Nats-TTL`
header; the general publish path carries a typed optional TTL through
`Submit.publishHeaders?`, `Submission.ttlNs` and the LeanIn
`publishWithAck`/`submit` adapter, with sub-second values refused before
publishing and the server applying `allow_msg_ttl` and `max_age`. The typed
option carries a positive duration of at least one second; the server's
raw-header `never` sentinel stays a wire fact, not a modeled option. Out of this
completion phase remains **wss/TLS work**, which is tracked elsewhere. Direct get
(`$JS.API.DIRECT.GET.<stream>` by default; the leaf takes an optional
`ApiPrefix`) is modeled by `Nats.JetStream.Api.Direct` for
its request subject, selector/body and raw response decode with typed missing and
status outcomes; the server's alternate subject-suffix form and its `max_bytes`,
`start_time`, `multi_last`, `up_to_seq`, `up_to_time` and `no_hdr` members stay
unmodeled, and 2.15.3 has no `no_wait` member on direct get. The request/reply
`STREAM.MSG.GET` that `Object.Client` uses to read metadata and chunks (in `get`,
`getToSink`, `info` and `resumeUpload`) is unchanged, and `Admin.Client.getMessage`
now wraps the same leaf for a generic caller; `Api.Msg`/`Admin.Client.deleteMessage`
model `STREAM.MSG.DELETE`. The completion phase also makes no theorem claim about the new clients:
they are `IO`, their pure request builders carry the shipped checks, and no rate
or delivery guarantee is claimed.

Reasoning about JetStream delivery belongs to that later phase, and it will be
conditional: a claim about messages is made under hypotheses named at the use site —
a `Structure` of facts or explicit `Prop` hypotheses — never assumed as an axiom. The
register of falsifiable assumptions comes with that phase.

Another transport remains possible: Lean bindings to `libnats-c`, which nixpkgs
carries. It would trade the protocol in Lean, where it is checkable, for
`nats.c`'s reconnection and TLS.
