# nats-lean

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
  phase itself, and the carrier's verified-TLS fact held as data. That fact
  decides whether a greeting's TLS demand is answerable and whether `CONNECT`
  declares `tls_required` (`Nats/Connection.lean:361`).
- `Nats.Headers` and `Nats.Msg` read and write the header block an `HMSG` carries — the
  `NATS/1.0` line, an optional three-digit status and ordered `key: value`
  fields — keeping exact bytes and duplicate order, refusing a malformed or
  truncated block with `Nats.Headers.HeaderError`, and recognizing status 503 as
  `noResponders`. The status description and every field pair are
  ranges of the header view, which is itself a range of the message's own frame,
  so the parse copies no field. `HeaderBlock.encode` is the canonical writer: it
  emits exactly the `encodedSize` bytes, or refuses a block the parser could not
  have produced, so a caller supplies the typed value rather than wire bytes. A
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
  policy values a stream or consumer configuration holds, the stream and
  consumer configuration JSON, the
  `$JS.API.STREAM` and `$JS.API.CONSUMER` administration subjects with their
  request bodies and typed success-or-error responses, the ADR-37
  acknowledgement-subject parser and the acknowledgement bodies, the publish
  acknowledgement, a consumer's acknowledgement-pending and redelivery
  bookkeeping, a pull consumer's request options with their JSON body and typed
  statuses, and the pure receive machine that counts one fetch's batch. Beside
  those values sit the three merged modules: `Nats.JetStream.Get` (the
  `STREAM.MSG.GET` selector, request body and typed response),
  `Nats.JetStream.Kv` (the key grammar, the bucket mapping and the header block
  each mutation carries, beside the transport-neutral `Kv.Client` — bucket
  create, info, update and delete, the put/create-if-absent/compare-and-update/
  delete/purge mutations, get, history, keys enumeration, and the watch — and
  the pure `Kv.Watch` model), and `Nats.JetStream.Object` (the metadata record,
  chunk layout and digest, beside `Object.Meta`, `Object.Chunk` and the
  transport-neutral `Object.Client` — bucket create, status, update, seal and
  delete, put, get, list and delete, object and bucket links, metadata update,
  and the metadata watch). The two administration leaves, `Nats.JetStream.Api.Stream`
  and `Api.Consumer`, hold the closed administration operation set those
  requests are built from, including the `STREAM.LIST`/`STREAM.NAMES` and
  `CONSUMER.LIST`/`CONSUMER.NAMES` page builders, and `Nats.JetStream.Admin.Client`
  is the transport-neutral client over them: eleven operations — stream create,
  info, update, delete, list and names, consumer create, info, delete, list and
  names — where each request is one bounded request/reply exchange and a
  listing aggregates the server-reported pages. The group's six audited results are the consumer
  model's well-formedness invariant and its settlement and redelivery rules, the
  receive transition's batch bound, and the delivery engine's pending-set
  invariant with its settled-prefix floor advance (`Nats/JetStream/Invariants.lean`).
  The value and model modules run no JetStream exchange and name no `IO`; the
  delivery engine and the publish-acknowledgement and submit model are pure
  transitions with explicit time, answer and close inputs, and `Submit` has no
  audited theorem — its classification, correlation and retry identity are
  established by scripted checks. The three clients sequence an operation into
  caller-supplied callbacks and hold no transport; the object client's `Broker`
  seam is a request, a publish, an acknowledged `publishAck` and a bounded
  `pullBatch`, and the administration client's `Host` is one bounded
  request/reply exchange. The root names the group's axiom gate, `Delivery`,
  `Submit`, `Get`, `Kv` and `Object` (`Nats.lean:28-33`) and imports the two
  administration leaves (`Nats.lean:26-27`); `Get`, `Api.Stream` and
  `Api.Consumer` are the JSON-bearing modules, and `Api.Stream`/`Api.Consumer`
  bring their configuration records into the closure. The root does not import
  the three clients, the object metadata and chunk modules, or the
  transport-neutral runtime loops under `Nats/JetStream/Runtime/`.
  `Runtime.Push` carries the consumer's queue group in `Config.deliverGroup`,
  hands it to `Ops.subscribeWithQueue` (whose default ignores the group and
  delegates to `subscribe`), and bounds concurrent handler invocations with
  `Config.maxInFlight`: `none` is unbounded and publishes each settlement when
  its handler completes, `some n` takes a slot before dispatch and publishes the
  explicit acknowledgement and failure negative acknowledgement in
  consumer-delivery order, and `some 0` is refused before subscribing with
  `invalid Push config: maxInFlight must be positive`.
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
before the settlement. Its explicit-acknowledgement promise is `.ack` → `+ACK`,
a raised handler → `-NAK`, a refused result publication → `-NAK`, and `.term` →
`+TERM`; `.working` is passed through as `+WPI` unpromised, and `.all`/`.none`
are passed to the runtime unpromised. The push mode requires a deliver subject,
joins the consumer's queue group when it names one, and holds `maxInFlight`; the
pull mode drives its window and absolute deadline. The result-before-settlement
promise is per delivery, not across deliveries, and the binding is outside
`Nats.lean`'s import graph.

`Nats.Service.Micro` answers the ADR-32 discovery subjects `$SRV.PING`,
`$SRV.INFO` and `$SRV.STATS` from a service definition, counts the work each
exact-key endpoint accepts and reports it in `STATS`, and generates the instance
id at build. An endpoint reports an empty `queue_group` because the exact-key
responder exposes no queue-group argument, and the in-flight count is reported
as `data.in_flight` because ADR-32 defines no in-flight member; the module is
outside `Nats.lean` and states no gated result.

`Nats.JetStream.Service.Policy` adds a bounded dedupe store, a bounded retry
with a delay, and dead-letter publication to one binding: a recorded key settles
without a second handler invocation, a raised handler is `-NAK`ed after
`delayMs` while the attempt count is below `maxAttempts`, and at the bound the
policy publishes a `DeadLetter` and then settles `+TERM`. `.nak` and `.working`
are not recorded, and eviction forgets the oldest decision without rewriting a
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
accepted and left for the caller, not a broker-delivery guarantee. The drivers
that carry those effects are optional packages under `packages/`: a TCP
transport over Lean's `Std.Async` (`packages/transport-tcp`), which carries
plaintext `nats://` by default and verified `tls://` when `Config.tls` is
supplied (`NatsTransport/Client.lean:88`), and a WebSocket transport over
`WebSocketStd` from `sc-http-lean` v0.15.0 (`packages/transport-ws`;
`NatsTransport/WS/Channel.lean`, and `start` is
`NatsTransport/WS/Client.lean:769-770`). That client owns resolution, TCP, the
verified TLS session (the shared `sc_tls` v0.6.0 library this package requires
directly), the upgrade, and the RFC 6455
frame and message layer. A third driver,
`packages/transport-leanin`, carries the same four schemes with the shared
`Http.WebSocket` codecs over LeanIn's pinned TCP carrier and the package's own
TLS adapter: one `Channel` selects `nats://`, `tls://`, `ws://`
or `wss://`, the direct-TLS route reads the server's plaintext `INFO` and
upgrades that same socket, and `wss://` runs its Upgrade inside the verified
session. Its TLS decisions are the package's `Tls.lean` over the inherited
`sc_tls` v0.6.0 session's OpenSSL bridge. The
TCP package's verified direct `tls://` uses `Nats.Transport.TLS` in
`packages/transport-tcp`: it drives the same shared `sc_tls` v0.6.0 session
over the socket the transport already owns, and no carrier keeps a second
OpenSSL bridge. The WebSocket package carries `ws://` by
default and verified `wss://` through the shared `sc_tls` v0.6.0 session; the TCP
package carries `tls://` when configured. `Config.caFile` adds a PEM trust anchor to the system roots, the
caller's host is the name the certificate must carry, and no configuration
skips verification. The core itself speaks no TLS. It records the carrier's
verified-TLS fact and refuses a server `INFO` that demands TLS only when the
carrier did not establish it (`Nats/Connection.lean:361`), so a direct TLS
listener and a TLS-terminating ingress in front of a plaintext listener are both
reachable while the core holds no certificate or cipher. All three client
packages retry an established loss and replay retained state from the same
decisions, which the core states as the pure `Nats.Client.Recovery`: it decides
whether a loss is retried, which attempt comes next, the wait, jitter and
deadline, and the replay order, while each adapter classifies its failure and
each package drives its own transport. Bounded offline-writer admission is the
shared `Nats.Client.Session.publishWhileReconnecting`; the TCP loop owns
carrier-specific I/O and effects. `allowReconnect` defaults true and
`retryOnFailedConnect` defaults false, so an established loss is retried and an
ordinary `start` reports a failed first attempt. The pure model stays
transport-free: `Nats.Client.Session.onLoss` and `replayOnRecovery` are the loss
and replay operations, no publish bytes are retained in the core — the
transport's bounded writer holds them — and nothing there opens a socket or
reads a clock. The WebSocket package's nineteen checks pass —
eleven against a `nats-server` v2.15.3 WebSocket listener and eight against a
loopback peer — and five `wss://` contract scenarios run on four slow executables
against real listeners and test-controlled peers: six Channel cases, a direct
`wss://` client against the TLS listener, a pre-terminated listener behind a
test-only TLS terminator, the typed TLS errors of a refused chain, a refused name,
a handshake deadline and a truncated stream, and an established `wss://` drop
retried after a failed first replacement and replayed on a later one. The TCP package's fifteen checks cover the plaintext carrier,
and nine further contracts drive direct `tls://` against a loopback
`nats-server` 2.15.3 TLS listener and two test-controlled peers: verified TLS
before `CONNECT`, chain and name refusals, a bounded handshake, a refused
plaintext tail, subscription delivery, service request/reply and drain, a typed
TLS stream failure, and an idle client's typed passive close. The default gate
also drives six contracts per package over deterministic loopback peers: a
publish and a request carrying the caller's
typed header block, whose peer-parsed `HPUB` holds the block's canonical bytes
and whose request's `HMSG` answer keeps its own block; a service round trip that
answers with the value its handler read from the request's block; a
reply-capable publish, whose parsed `PUB` carries the caller's reply subject
beside an ordinary publish that carries none; a pull fetch, whose batch arrives
on the one `FETCH.<inboxId>.<counter>` inbox the request named, with its
zero-batch and bad-name refusals, its locally expired partial batch, a server
408 kept apart from that expiry, a pending fetch ended by the client's own
close, and a live inbox-withdrawal refusal returned as its typed error instead
of the batch; and the typed outcomes of statuses 404, 408, 409, 100 and an
unrecognized one, where 100 is an idle heartbeat that fills no slot. These are
observations of that build, those peers and those fixtures, not a promise about
other versions, proxies or trust stores. In the core package, the responder's
serving `IO` lives in the transport-neutral runtime
`Nats/Service/Runtime.lean:1-459` and in a handler's
`respond` field; that runtime is outside `Nats.lean`'s
import graph (`Nats.lean:10-33`) and the TCP and WebSocket packages import it
directly. `packages/transport-leanin` does not import it; its own service
runtime has five entry points over the core's service session models — `start`
and `startMachine` for exact subject keys, `startWildcard` for wildcard
patterns, plus the queue-group variants `startQueueGroup` and
`startMachineQueueGroup` (`NatsTransport/LeanIn/Service.lean:1807,1833,1845,1856,
1877`). Each invocation
builds its own responder shell and subscriptions over the `Client` it is
handed; because that client negotiates `echo:false`, a caller must send its
requests on a different client. The four exact-key routes refuse a wildcard or
malformed subject token before subscribing; `startWildcard` subscribes one
subscription per distinct supplied pattern and serves every matching handler
once. The queue-group routes exist
in the tree; handler publishing on the IO `startQueueGroup` route is covered by
`packages/transport-leanin/tests/L4-service.contract.md`. Their group-filled
subscription and delivery behavior is not claimed here, and the service topology
outcomes C1, C2, C3, C5, C6 and C9 remain open.
`Nats.JetStream` holds the JetStream layer and its transport-neutral runtime. A
pure base layer — configuration values, administration request and response
shapes, acknowledgement subjects and bodies, the publish acknowledgement, the
consumer's acknowledgement-pending model, a pull request with its typed statuses,
the receive machine that counts a batch, and the merged message-get, key-value
and object-store models — sits beside the pure delivery engine (`Delivery`) and
the publish-acknowledgement and submit model (`Submit`), plus three
transport-neutral clients — the KV client, the object client and the
administration client. The runtime modules `Nats/JetStream/Runtime/Push.lean`,
`Flow.lean` and `Pull.lean` are IO loops over caller-supplied operations: Push
dispatches handler tasks while serializing delivery-engine decisions and
settlements, Flow adds
flow-control and idle-heartbeat replies, drain, a heartbeat bound and an ordered
mode over Push, and Pull keeps a bounded completion-paced window, fetches free
capacity, settles after handler completion and drains accepted work. They name
no concrete transport and `Nats.lean` does not import them; the core embeds no
transport.
The TCP and WebSocket packages
carry two one-shot primitives of their own: `Client.publishWithReply`, which sends the
reply field an ordinary publish leaves out, and `Client.fetch`, which pulls one
batch from one pull consumer and returns it with the status that ended it. A
fetch whose reply inbox its still-open client refuses to withdraw returns that
refusal instead of the batch, so a cleanup failure is never reported as a
successful fetch. Each also carries a submit adapter,
`NatsTransport/JetStream.lean` and `NatsTransport/WS/JetStream.lean`; each
adapter module compiles, the core `Submit` model it drives is checked by scripted
checks, and neither adapter is an advertised route. The TCP adapter's `submit`
path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the service's
local `nats-server` v2.15.3 scenarios — service-composition coverage, not a
dedicated adapter-package broker contract — while the WebSocket adapter has no
broker contract. The
core sequences each KV, object
or administration operation and hands it to caller-supplied callbacks; the
examples under `examples/` supply the TCP hosts. The runtime IO checks drive scripted operations
and fakes, not a broker, and no theorem establishes IO completion or settlement;
Flow has no broker contract for its external control signal either.
The core observes no broker; the listed broker evidence is limited to a local
`nats-server` v2.15.3. The JetStream exchanges observed here are
`examples/jetstream-echo/`'s three real-broker scenarios (the round trip,
terminal malformed work, and a failed echo publication recovered by redelivery),
`examples/jetstream-kv/`'s ten bucket contracts (KV1–KV10),
`examples/jetstream-object/`'s eight object contracts (JO1 and JO3–JO8 against a
broker; JO2 over a caller-supplied fake), `examples/jetstream-admin/`'s three
administration contracts (AD1–AD3), and
`examples/jetstream-service/`'s four service scenarios (JS1 push completion and
acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull
failure exit), `examples/jetstream-queue/`'s grouped explicit-acknowledgement
scenario (JQ1), `examples/jetstream-push-window/`'s capped-order,
omitted-default and zero-window scenario (PW1) and its finite-cap scenario over a
caller-supplied fake (PW1-CAP), `examples/service-micro/`'s seven scenarios
(SM1–SM4 and SM7 against a broker; SM5 and SM6 configuration-only, with no
broker), and `examples/jetstream-dlq/`'s three scenarios (JDP1–JDP3, selectors
`duplicate`, `dead-letter` and `eviction`), the broker-backed runs against that
local `nats-server` v2.15.3; the object example's
purge-failure scenario (JO2) runs over a caller-supplied fake rather than a
broker, and JS4 kills its broker with `SIGKILL`; JQ1 verifies only a grouped
explicit-acknowledgement consumer on the direct `Push.run` route, so grouped
`ack_policy=all`/`.none` and the flow runtime's grouped behaviour are
unpromised, and JSB1/JSB2 in the service example are focused library-caller
scenarios of the binding and the grouped and bounded push window, not gate
steps (see [Layout](#layout) and [Roadmap](#roadmap)). These are scenario
observations, not rate measurements: no
redelivery, breach, or hang rates are measured, and every broker claim is scoped
to the observed `nats-server` v2.15.3 rather than to another version or a
cluster. A `publish` effect from `Nats.Service.Session` remains the
responder asking for one response to be carried to a reply subject; the transport
that carries it is the package's business. See [Roadmap](#roadmap).

The optional auth packages split by dependency: `packages/auth` (`nats-auth`)
supplies token and user/password and no cryptography; `packages/auth-nkey`
(`nats-auth-nkey`) supplies the OpenSSL Ed25519 signer and the seed-only NKey,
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
pending-set invariant and exact-settlement rule — and `nats-test` runs 467
checks, 173 of them in the JetStream group. The six JetStream names are registered at
`Nats/JetStream/Invariants.lean:21-27`; the delivery theorem also has an audit
beside its own model (`Nats/JetStream/Invariants/Delivery.lean:947-948`), so a
build reports it twice while the 164 counts it once. None of the six uses
`Classical.choice`. The gate runs during
the default `Nats` build, so a broken proof fails `lake build`.
The test library and the test executable are default targets, so `lake build`
also compiles the checks, but it does not run them: a check whose assertion
fails is reported when `nats-test` runs, which `scripts/packages-build.sh` and
`nix flake check` make it do. Those 467 checks cover the protocol, the machine,
the client model, the recovery policy, the auth handshake and the service model,
and the JetStream group's sixteen run modules (seventeen imports including the
compile-only `Umbrellas`): the original eleven model checks plus `Delivery` (13), `Submit` (6)
and the three scripted runtime checks — `RuntimePush` (9), `RuntimeFlow` (10) and
`RuntimePull` (19). The service model's group drives the
pure transition with literal header
blocks and payloads, and each audited service result also has a witness beside it.
The KV, object and administration clients are not among them: their TCP adapters
are built and exercised by the example packages' contracts, which run against a
broker or a caller-supplied fake.
The 467 and 173 figures are the rebuilt runner's tally
(`nix develop -c lake build nats-test`, then
`nix develop -c .lake/build/bin/nats-test`: `467 checks passed`), and the
JetStream subtotal is the sum of that group's sixteen check modules; the 164
names are counted from the four `#assert_core_axioms` registration files rather
than read from a build summary, and `code_map/boundaries.md` prints the counting
command. The policy log's three results are registered in a fifth file that the
default build does not import; they are audited only when
`Nats.JetStream.Service.Policy.Invariants` is built by name, so the 164 is the
four-file default-build count.

The wildcard-routing model is served by the LeanIn transport's
`Nats.Transport.LeanIn.Service.startWildcard`, which subscribes one subscription
per distinct supplied pattern and runs every matching handler once per request.
The core `Nats.Service.Runtime` remains exact-key — `Nats.Service.Runtime.Ops`
subscribes one exact key and publishes one response per completion — so the TCP
and WebSocket transports serve the exact-key model only. The subject-cover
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

`scripts/check.sh` runs the core suite, the transport and auth package suites
(the auth suites and the auth-nkey live script start their own brokers), the
auth-nkey flow contract, the echo and JetStream echo builds, the JetStream echo's
three live scenarios — the round trip, terminal malformed work, and a failed echo
publication recovered by redelivery — the JetStream KV example's ten
contracts (KV1–KV10), the object example's eight (JO1 and JO3–JO8 against an
isolated broker, JO2 over a caller-supplied fake), the administration example's
build and three contracts (AD1–AD3), the service example's build and four live
scenarios (JS1 push completion and acknowledgement, JS2 pull bounded window, JS3
failed-handler redelivery, JS4 pull failure exit), the queue, push-window,
service-micro and dead-letter examples' builds and their thirteen live steps
(JQ1; PW1 and PW1-CAP; SM1–SM7; and JDP1–JDP3, selectors `duplicate`,
`dead-letter` and `eviction`), and the TCP and WebSocket packages' scenario
drivers. `nix flake check` sets `NATS_LEAN_SANDBOX=1`: its sandboxed run
performs the gate's explicit build steps and the pure checks and prints
`skipped` for each live step, while the workspace gate runs those steps. A live
step whose script builds its example (the KV and object examples) is therefore
skipped whole.
Each of those two driver lists is derived from its own `tests/*.md` contract
files — TCP from `packages/transport-tcp/tests/`, WebSocket from
`packages/transport-ws/tests/` — so a new scenario is added there rather than in
the script. The `transport-leanin` package is explicit instead: the script
builds its four contract drivers and names their selectors, so its channel
selectors, its client selectors (including `fetch`, `cross-call` and
`released-loop`), the service, machine, drain and failure selectors, and the
broker-backed JetStream driver's selectors
(`c1`–`c6`, `c7a`, `c7b`, `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`,
`push`, `broker`) run by default. The client's `reconnect-replay` and
`reconnect-controls` selectors are focused and non-default: the former covers
one established loss on each of the four carriers, and the latter the
initial-retry controls and the exhausted replacement deadlines on plaintext
`tcp`. The slow set under
`scripts/check-slow.sh` (`NATS_LEAN_SLOW=1`) is LeanIn's channel and client TLS
and `wss://` selectors together with the four `wss://` and nine direct-TLS
contract executables — the direct-TLS set includes `transport-tcp`'s TLS9,
which is cross-package and not a LeanIn route. The LeanIn boundary's observed
coverage is the channel `tls1`–`tls8` and `wss1`–`wss3` selectors plus the
public-client WSS1–WSS4 contracts; channel WSS2 passes with the exact TLS
refusal `the server's certificate chain did not verify`, and the untrusted
connection receives no Upgrade. The default gate and `nix flake check` skip the slow set.

The sandboxed `nix flake check` runs the gate's explicit build steps and the
pure checks and prints `skipped` for each live step; the live example scenarios
above run in `scripts/check.sh`, and the check workflow runs that gate in a
separate step.

`lake build` compiles the tests too: `NatsTest` and `nats-test` are default
targets, so `lake build` compiles the test library and the executable. It does
not run them, so a check whose assertion fails is reported only by `nats-test` —
the run `nix flake check` and `scripts/packages-build.sh` perform. A check that
does not elaborate fails `lake build`, because that is a compilation failure.

## Layout

| Path | Contents |
| --- | --- |
| `flake.nix`, `flake.lock` | Lean 4.35.0 from nixpkgs, a C compiler, OpenSSL for the auth-nkey signer bridge and the shared `sc_tls` v0.6.0 OpenSSL bridge, libuv for LeanIn's `netuv`, `nats-server` and `natscli` for the transport broker checks and the live auth checks, and the three pinned source inputs — `sc-http-lean` v0.15.0, the `sc-tls-lean-v06` source (`sc_tls` v0.6.0 at `de0adf131e4ee262e2ec9777b2f5fe9084857970`) and `leanin` v0.10.1 at `ec6b1f40544c9cc85df16b66decbe06ea97eab35` |
| `lakefile.toml` | package `nats`: library `Nats`, test library `NatsTest`, executable `nats-test` |
| `Nats/Wire.lean` | the protocol's byte format: `ClientCommand` encoding, the reference `ServerMessage` decoder, the view decoder and the grown receive buffer |
| `Nats/Info.lean` | the `INFO` options object: nonce, payload limit, protocol generation, and the flags a client refuses to ignore |
| `Nats/Auth.lean` | a credentials file: the JWT, the user NKey seed, their validation, the canonical user public NKey encoding, and the `CONNECT` authentication fields (token, user/password, nkey+sig, seeded jwt+sig, bearer jwt) |
| `Nats/Connection.lean` | the protocol machine: phases, subscription table, flush correlation, payload limit, error classification, view deliveries |
| `Nats/Headers.lean` | the `HMSG` header block as ranges of the header view, with its canonical encoder: `NATS/1.0`, optional status, ordered fields, `HeaderError`, status 503 |
| `Nats/Msg.lean` | a delivered message: subject, reply, parsed header block and payload, every byte field a view of the message's own frame |
| `Nats/Subject.lean` | the name grammar: publish and subscription subjects, queue groups, inboxes |
| `Nats/Subscription.lean` | `Options`, the three queue policies, and a subscription's bounded queue and counters |
| `Nats/Request.lean` | `RequestError` and the `RequestResult` outcome of a request |
| `Nats/Client.lean`, `Nats/Client/` | the pure client session: inbound limit, queues, request tracker, session, and `Nats.Event` |
| `Nats/JetStream/` | the JetStream base layer, its clients and its runtime: policy values, stream and consumer configuration JSON, stream and consumer administration subjects and typed responses (including the LIST/NAMES page builders), acknowledgement subjects and bodies, the publish acknowledgement, the consumer's ack-pending bookkeeping, the pure `Delivery` engine, the pure `Submit` classification and retry model, a pull request with its JSON body and typed statuses, the receive machine that counts a batch, the transport-neutral `Runtime/Push`, `Runtime/Flow` and `Runtime/Pull` IO loops over caller-supplied operations, and the merged `Get` exchange and `Kv`/`Object` models with their transport-neutral clients, beside the transport-neutral administration client; the value and model modules are pure, the runtime loops name no concrete transport, the clients hold no transport, and `Nats.lean` imports the two administration leaves (`:26-27`), the group's axiom gate and `Delivery`, `Submit`, `Get`, `Kv` and `Object` (`:28-33`) while the runtime loops, the three clients, the object metadata and chunk modules stay outside its closure; the `Service` binding (`Nats/JetStream/Service.lean`) and its `Policy` (`Nats/JetStream/Service/Policy.lean`, with the pure `Model` and the by-name `Invariants`) are outside it too; `Get` and the administration leaves are the JSON-bearing ones |
| `Nats/Service/` | the responder side: the contract, the handler whose `respond` work is `IO` and returns its answer with its proof, the pure responder session with its state invariants and total transition, the service gate blocks, and `Micro` — the ADR-32 discovery surface `$SRV.PING`/`INFO`/`STATS` with its endpoint counters, outside `Nats.lean` and with no gated result |
| `Nats/Service/Runtime.lean` | the transport-neutral responder runtime: the explicit transport operations and the serving loops the TCP and WebSocket packages drive; not imported by `Nats.lean` |
| `NatsTest/` | the checks and their harness; `NatsTest/Main.lean` is the executable's entry point |
| `packages/` | one Lake package per dependency boundary: `auth` (token/user-password), `auth-nkey` (NKey, seeded JWT and bearer JWT via OpenSSL), `transport-tcp` (plaintext TCP and verified `tls://` through the shared `sc_tls` v0.6.0 session), `transport-ws` (`ws://` and verified `wss://` over `WebSocketStd` from `sc-http-lean` v0.15.0, with a direct `sc_tls` v0.6.0 requirement as its TLS session) and `transport-leanin` (all four schemes with the `Http.WebSocket` codecs over LeanIn v0.10.1's pinned TCP carrier, with the package's own `Tls.lean` over the inherited `sc_tls` v0.6.0 session's OpenSSL bridge as its TLS boundary); see `packages/README.md` |
| `code_map/` | the module, proof and boundary maps for the code in the tree |
| `docs/architecture.md` | the layering: pure protocol core, protocol machine, pure client model, one package per dependency boundary |
| `examples/echo/` | a runnable echo service and client: a complete service — its contract, handler and proof — served over the TCP transport |
| `examples/jetstream-echo/` | a runnable worker and client over a JetStream stream and durable pull consumer: the client submits work with its reply inbox in the payload, the worker echoes there and acknowledges the delivery. Its `scripts/test.sh` runs the round trip by default and the terminal-malformed-work and failed-publication contracts by selector, each against an isolated `nats-server` v2.15.3 with JetStream enabled; its non-default `jetstream-echo-fault-server` is the same worker with a first echo publication that fails, so the redelivery is observable |
| `examples/jetstream-kv/` | the TCP host for the core KV client and ten live contracts: put/get/delete, create-if-absent, compare-and-update, the bucket and key watches in order, history, purge with its marker, a two-connection live watch, keys enumeration, and bucket info/update/storage-refusal/delete. Its `scripts/test.sh` runs one scenario per selector (KV1–KV10), each against an isolated `nats-server` v2.15.3 with JetStream enabled; see `examples/jetstream-kv/README.md` |
| `examples/jetstream-object/` | the TCP adapter for the core object client and eight contracts: the multi-chunk lifecycle (JO1), a delete whose chunk purge fails after the tombstone (JO2, over a caller-supplied fake), the metadata watch (JO3), bucket lifecycle (JO4), links (JO5), seal refusal (JO6), metadata update (JO7), and link-chain get with bucket-link and cycle refusals (JO8). Its `scripts/test.sh` runs one contract per selector; see `examples/jetstream-object/README.md` |
| `examples/jetstream-admin/` | the TCP host for the transport-neutral administration client and three contracts: stream create/info/update/delete (AD1), consumer create/info/delete (AD2), and the stream/consumer list and names pages (AD3), each against an isolated `nats-server` v2.15.3 with JetStream enabled; see `examples/jetstream-admin/README.md` |
| `examples/jetstream-service/` | a caller, two workers and the service binding over one JetStream stream and two durable consumers: the push server runs `Nats.JetStream.Service`'s push mode over `Runtime.Push`, the pull server runs its pull mode over the completion-paced `Nats.JetStream.Runtime.Pull`, and the binding publishes the handler's result before that delivery's settlement, while the caller submits with `Nats.JetStream.Submit` over the TCP adapter. Its `scripts/test.sh` runs one real-broker scenario per gate selector (JS1 push completion and acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit), each against an isolated `nats-server` v2.15.3 with JetStream enabled, except that JS4 kills its broker with `SIGKILL`; JSB1 (binding result-before-settlement) and JSB2 (grouped and bounded push) are focused library-caller scenarios and not gate steps; see `examples/jetstream-service/README.md` |
| `examples/jetstream-queue/` | a worker over a durable explicit-acknowledgement push consumer, and the JQ1 driver, which builds `Push.Config` with `deliver_group = some "s2-workers"` and supplies its own `Push.Ops`. Its `scripts/test.sh` runs JQ1 as a gate step against two isolated `nats-server` v2.15.3 brokers, one grouped and one ungrouped control, and verifies the traced `SUB` queue field and one `+ACK` per delivery; grouped `ack_policy=all`/`.none` and the flow runtime are outside JQ1 |
| `examples/jetstream-push-window/` | the finite push-window driver: PW1 (gate step) runs over a real `nats-server` v2.15.3 for capped settlement order, the omitted default's unbounded burst, and a zero window refused before subscribing; PW1-CAP (gate step) runs no broker and caps handler concurrency over a fake `Push.Ops` |
| `examples/service-micro/` | the ADR-32 micro service: `micro-server` builds and serves a definition, `micro-client` discovers it from another connection, and `scripts/test.sh` runs SM1–SM7 as gate steps — SM1–SM4 and SM7 against an isolated broker, SM5 and SM6 refusing a definition before any broker call |
| `examples/jetstream-dlq/` | a caller and a worker under `Nats.JetStream.Service.Policy`: `scripts/test.sh` runs JDP1 (a duplicate key settles without a second handler invocation), JDP2 (an exhausted delivery is dead-lettered once and terminated) and JDP3 (the dedupe store evicts at its bound without disturbing a settlement) as gate steps, with selectors `duplicate`, `dead-letter` and `eviction` |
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
  is skipped whole — `connect_urls` is an array, and a nested object is legal —
  so a search for `"max_payload"` cannot read another member's number. A known
  member with the wrong type is an error rather than a default: putting a wrong
  limit in `CONNECT` is worse than refusing the server.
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
  receives but does not answer still settles as `timeout`. The TCP and WebSocket
  transports observe both outcomes against a real server.
- **A later `INFO` is normal traffic.** The protocol lets a server re-send it
  whenever something changes, so the machine applies the payload limit it
  carries instead of failing. It never follows an advertised address: the URL
  members are not read at all.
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
machine, a pure client session, and a carrier boundary the transport packages
implement — and the four capability phases, with phase 2 split into a pure-model part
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
2b. **Plain TCP driver and carrier** — `packages/transport-tcp` supplies the
   driver that couples the session to a carrier, the `Std.Async.TCP` carrier and
   the `IO`/async loop. The transport `Config` carries an optional credential and
   signer, so an unauthenticated `CONNECT` is one configuration rather than the
   only one. The client advertises `no_responders` in `CONNECT` whenever the
   server announced headers, so a request to a subject nobody subscribes to
   settles as `noResponders` on the server's status-503 header, and a request a
   live subscriber receives but does not answer still settles as `timeout`; both
   transports observe both outcomes against a real server. The same `Config`
   also selects verified direct TLS with `Config.tls`: the server's plaintext
   `INFO` is read first, the same socket is upgraded through the
   `packages/transport-tcp`'s `Nats.Transport.TLS` stream over the shared
   `sc_tls` v0.6.0 session, and only then is `CONNECT` sent with
   `tls_required:true`. The client retries an established loss and replays the
   retained subscriptions before the publications it accepted while offline,
   bounded by its reconnect configuration; its own contracts (`TCP10`–`TCP30a`)
   observe the retry, the replay, the lifecycle events and the terminal cases
   against scripted loopback peers. The core's session supplies the loss and
   replay operations (`Nats.Client.Session.onLoss`, `replayOnRecovery`), and
   `Nats.Client.Recovery` states the policy the TCP, WebSocket and LeanIn
   clients share. Scenarios against a real `nats-server` observe delivery,
   request/reply, flush ordering, drain and close, and their evidence is an
   observation of that server build, not a proof of a delivery guarantee; this
   client claims none. The current auth live
   observations — the NKey, seeded-JWT and bearer flows plus the carried
   token/user-password flows — do observe their own SUB/PUB flush
   acknowledgements and their fatal `Authorization Violation` refusals, but they
   do not cover the broader phase-2b closure scenarios: queue-group delivery,
   request/reply, reconnect/replay, or a generic protocol-error path. This phase
   remains open.
3. **Authentication** — complete. `packages/auth` (`nats-auth`) supplies token
   and user/password; `packages/auth-nkey` (`nats-auth-nkey`) supplies the
   OpenSSL Ed25519 signer and the seed-only NKey, seeded `.creds` JWT and
   bearer JWT constructors behind the existing `Nats.Auth.Signer` seam. The
   client routes are covered by the core and package checks and the fake-peer
   scenarios; the live observations against local `nats-server v2.15.3`
   brokers, with credentials generated by `natscli 0.5.1` `nats auth`, are the
   six results recorded in `packages/auth-nkey/README.md`. They are
   observations of that setup, not a general server-acceptance guarantee.
   Reading credentials and binding `CONNECT` fields was phase 1.
4. **Transports beyond plain TCP** — `ws://` and verified `wss://`, each
   supplying only a carrier, plus verified direct `tls://` in the TCP package.
   The WebSocket carriers are in `packages/transport-ws` over `WebSocketStd`
   from `sc-http-lean` v0.15.0 (commit
   `2124189bc88689db7ae9b40f71579b0c6db29cd8`), with its verified `wss://` TLS
   session from the shared `sc_tls` v0.6.0 library (commit
   `de0adf131e4ee262e2ec9777b2f5fe9084857970`): `Config.scheme` selects the
   plaintext upgrade or the same upgrade
   over a TLS connection whose peer chain and host name are verified first, with
   `Config.caFile` adding a PEM trust anchor to the system roots and no way to
   skip verification. A listener that requires TLS announces `tls_required:true`
   in its `INFO`; the client accepts that greeting because its carrier is
   verified, and its `CONNECT` declares `tls_required:true`. A plaintext listener
   (`no_tls: true`) behind a TLS-terminating ingress announces `false` while the
   client's `CONNECT` still declares `true`, because the client-to-carrier hop is
   verified either way. The `wss://` evidence is five contract scenarios on four
   slow executables against local listeners and test-controlled peers: six
   Channel cases including certificate and host-name refusals, a direct `.wss`
   client against that listener, the pre-terminated case through a test-only TLS
   terminator, the typed TLS errors of a refused chain, a refused name, a
   handshake deadline and a truncated stream, and an established `wss://` drop
   whose first replacement fails and whose later replacement receives the
   replayed subscription before the buffered publication. Direct
   `tls://` is
   `TCP.Config.tls`: the client reads the server's plaintext `INFO`, upgrades the
   same socket through `Nats.Transport.TLS` over the shared `sc_tls` v0.6.0
   session, and sends
   `CONNECT` with `tls_required:true`; nine contracts observe the verified
   handshake, chain and name refusals, a bounded handshake, a refused plaintext
   tail, subscription delivery, service request/reply and drain, a typed TLS
   stream failure, and an idle client's typed passive close against a loopback
   `nats-server` 2.15.3 TLS listener and two test-controlled peers.
   `packages/transport-leanin` carries the same four schemes with the shared
   `Http.WebSocket` codecs over LeanIn's TCP carrier, pinned to the `v0.10.1`
   release (`ec6b1f40544c9cc85df16b66decbe06ea97eab35`) with its own
   `Tls.lean` over the inherited `sc_tls` v0.6.0 session as its verified TLS
   boundary; the package's Lake
   manifest and the root flake's `leanin` input are separate declarations and
   resolutions, and the earlier release pin is history. The repository's
   `scripts/check.sh` builds its four contract drivers and runs a partial
   selector list (full list: `scripts/check.sh:131-162,452-466`), keeping its TLS
   and `wss://` selectors in the slow set. Its five service entry points,
   machine handlers, JetStream adapter and JetStream runtime are in the tree
   (`NatsTransport/LeanIn/Service.lean`, `JetStream.lean`, `JetStreamRuntime.lean`).
   The WebSocket and LeanIn clients retry an established loss and replay retained
   state on every carrier they build, and the LeanIn client's `reconnect-replay`
   selector covers all four of its carriers. The phase is not closed: no dev machine
   has reached a cluster through `wss`, client certificates (mTLS) are not in the
   tree, and no direct-TLS or `wss://` observation covers a general server, proxy or
   trust store.

The JetStream runtime is built on plain NATS, after these four phases rather than
as a replacement for them: a client has to carry ordinary messages first.
The JetStream base layer is in the tree — `Nats.JetStream`'s policy values, stream and
consumer configuration JSON, administration request and response shapes,
acknowledgement subjects and bodies, publish acknowledgement, consumer
acknowledgement-pending model, the pure `Delivery` engine, the pure `Submit`
classification and retry model, a pull request with its typed statuses, and the
receive machine that counts a batch — and the TCP and WebSocket packages add two one-shot
primitives over it: `Client.publishWithReply` and `Client.fetch`. The
key-value, object-store and administration surfaces with their transport-neutral
clients are in the tree too:
`Nats.JetStream.Kv` maps a bucket's keys, stream settings and mutation
headers and drives key enumeration and the bucket lifecycle through `Kv.Client`;
`Nats.JetStream.Object` holds an object's metadata, chunk layout and digest and
drives bucket lifecycle, links, sealing, metadata update and the metadata watch
through `Object.Client`; and `Nats.JetStream.Admin.Client` drives the closed
eleven-operation stream and consumer administration set over the `Api.Stream`
and `Api.Consumer` request shapes, with `ListRequest`/`NamesRequest` in both
leaves and listings paged by the server-reported `offset + limit`. Each client
sequences each operation through caller-supplied callbacks, and the examples
under `examples/` supply the TCP adapters. The completion-paced runtime is the three transport-neutral IO loops
under `Nats/JetStream/Runtime/` — `Push`, `Flow` and `Pull` — and
`examples/jetstream-service/` runs the push and pull loops over TCP through the
service binding. Their evidence is the scripted
runtime checks and fakes, not a broker contract, and Flow has no broker contract
for its external control signal; the TCP and WebSocket `Submit` adapters compile
and drive the scripted-checked pure model, and neither is an advertised route. The
TCP adapter's `submit` path is exercised by JS1–JS3 through
`JetStreamServiceCaller` under the service's local `nats-server` v2.15.3
scenarios — service-composition coverage, not a dedicated adapter-package broker
contract — while the WebSocket adapter has no broker contract. The core embeds no
concrete transport. The listed broker evidence is limited to a local
`nats-server` v2.15.3. The JetStream
exchanges observed
are `examples/jetstream-echo/`'s three real-broker scenarios (the round trip,
terminal malformed work, and a failed echo publication recovered by redelivery),
`examples/jetstream-kv/`'s ten bucket contracts (KV1–KV10),
`examples/jetstream-object/`'s eight object contracts (JO1 and JO3–JO8 against a
broker; JO2 over a caller-supplied fake), `examples/jetstream-admin/`'s three
administration contracts (AD1–AD3), and
`examples/jetstream-service/`'s four service scenarios (JS1 push completion and
acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull
failure exit), and the queue, push-window and dead-letter examples' JQ1,
PW1/PW1-CAP and JDP1–JDP3, with the service-micro example's SM1–SM7 (SM5 and
SM6 configuration-only), the broker-backed runs against that local
`nats-server` v2.15.3, which is an observation
of that build rather than a delivery guarantee; the object example's purge-failure
contract (JO2) runs over a caller-supplied fake and is not a broker observation,
and JS4 kills its broker with `SIGKILL`. These are scenario observations, not rate
measurements: no redelivery, breach, or hang rates are measured. The leafnode
protocol is not on this list at all — it is a server-to-server link, where a leaf dials
its hub on the hub's leafnode port, and a local client always speaks the ordinary
client protocol to the server nearest to it.

Deliberately out of this completion phase: **wss/TLS work**, which is tracked
elsewhere; the NATS 2.11 features — consumer priority groups, consumer pause,
per-message TTL and subject transforms — which no client surface here models; and
the direct `STREAM.MSG.GET` API, which is distinct from the request/reply
`STREAM.MSG.GET` that `Object.Client.get` already uses to read metadata and
chunks. The completion phase also makes no theorem claim about the new clients:
they are `IO`, their pure request builders carry the shipped checks, and no rate
or delivery guarantee is claimed.

Reasoning about JetStream delivery belongs to that later phase, and it will be
conditional: a claim about messages is made under hypotheses named at the use site —
a `Structure` of facts or explicit `Prop` hypotheses — never assumed as an axiom. The
register of falsifiable assumptions comes with that phase.

Another transport remains possible: Lean bindings to `libnats-c`, which nixpkgs
carries. It would trade the protocol in Lean, where it is checkable, for
`nats.c`'s reconnection and TLS.
