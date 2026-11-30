# Boundaries

This page says what the evidence in the tree does and does not cover. It is the page to
read before repeating a claim from the [proof map](proofs.md) or the
[module map](modules.md): each kind of evidence establishes its own kind of thing, and
none of them establishes anything about a server.

## 1. What is proven

154 theorems are audited by the gate: 74 in `Nats/Connection/Invariants.lean:85-207`,
38 in `Nats/Client/Invariants.lean:24-94`, 37 in
`Nats/Service/Invariants.lean:17-268` and 5 in
`Nats/JetStream/Invariants.lean:20-25`. What they establish, and where each statement
stops:

**Wire accounting (C11, C12).** `encode` produces exactly the bytes a separate
specification-side renderer says a `PUB` or `HPUB` frame must be, with the payload
count equal to `payload.size` and the `HPUB` total equal to header plus payload
(`Nats/Connection/Invariants/Wire.lean:78-168`). The renderer is written in the bundle,
not shared with the encoder, so this is not the encoder compared with itself. It is
still a statement about this code's bytes, not about what a server accepts.

**Decoder bounds and completeness (C13, C14).** Every successful scan, slice and body
take is bounded by the bytes present (`:198-275`). Every complete allowed frame decodes
to that frame and exactly the bytes after it (`:786-1054`).

The completeness theorems are conditional on the header line's grammar: `HeaderShape`
(`:637`) says the header bytes are the line's UTF-8 text with no CR in it, and
`BodyLine` (`:768`) says the line splits into the named fields and is not also a
control frame. Those are hypotheses because Lean 4.35's core has no lemmas for
`String.splitOn` or for the `String.fromUTF8?`/`toUTF8` round trip (`:19-26`). The nine
concrete witnesses discharge them from literal frames, and the wire checks decode the
same frame shapes independently (`NatsTest/Wire.lean:97-211`). So "every protocol-allowed
frame" means "every frame satisfying those grammar hypotheses", and the gap between the
two is bridged by witnesses and checks, not by a theorem.

**Strict consumption, total splitter, refinement (C32–C34).** A successful `decode`
leaves strictly fewer bytes than it read (`:324`). The size bound the view decoder
returns with its own suffix is what makes the private splitter `takeFrames`
(`Nats/Connection.lean:561`) a total definition and not a `partial` one.
`feed_refines_decoded_frames`
(`:843`) says that for arbitrary bytes on a nonterminal connection, the frames `feed`
applies are exactly the frames a `DecodeTrace` takes, that an unfinished suffix stays
in the state's buffer, and that a malformed tail appends the close after the valid
prefix's effects and adds no `Send`.

Three limits of that result are worth stating, because a reader could otherwise infer
more:

- It is about **this client's** decoder and splitter. It does not say what a server
  sends or how a server will react to what this client sends.
- `takeFrames` stays private. A statement can name its frames only through
  `DecodeTrace` (`:718`), which is why the refinement is phrased over that relation.
  Privacy is an implementation choice, not an unproved part: totality is checked by
  Lean's termination checker and the refinement is proved over arbitrary bytes.
- The no-`Send` conclusion covers the effects the malformed tail *appends*. The frames
  before the malformed one keep the effects they produced, including a `PONG` send.

**Machine invariants (C15–C19).** These are stated over `Step`
(`Nats/Connection/Invariants/Machine.lean:61`), whose constructors are the accepted
caller commands, one decoded server frame, and one read's bytes; a refused command has
no transition. So the statements cover every operation that can change state or emit an
effect:

- a successful publish is within a known `max_payload` (`:404`, `:416`);
- a non-recoverable `-ERR` leaves a terminal state and no later transition sends
  (`:1572-1779`), and a feed outcome is the frames' effects or those followed by one
  close (`:1725`);
- a delivery names a sid live in the source state's table (`:1315`, `:1377`);
- each `PONG` settles the oldest outstanding flush, at most once, and only a `PONG`
  settles one (`:844`, `:862`, `:1467`, `:1475`, `:1492`); the queue invariant is
  preserved by frames, batches and feeds (`:998`, `:1033`, `:1046`);
- a command that emits bytes succeeds only in `connected` (`:377-727`, `:1939`), each
  refusal's exact error text is stated (`:350-375`, `:508-531`, `:600-623`, `:653-672`,
  `:711-724`), and a terminal state ignores frames and refuses feeds (`:744`, `:752`,
  `:1636`).

**Replacement results (C26–C30).** Every successful seeded `jwtAuth` binds the exact
input JWT and the signer's nonempty result into `[jwt, sig]`
(`Nats/Auth.lean:529`); every successful bearer `jwtAuth` binds exactly `[jwt]` for any
nonce and signer (`:570`); every structurally valid user seed with a bad CRC is refused
with a reason containing `checksum`, stated as an append decomposition (`:608`); every
recoverable `-ERR` reports its exact text and stays connected
(`Nats/Connection/Invariants/Machine.lean:1609`); each `MSG`/`HMSG` delivery carries the
frame's live sid (`:1418`, `:1431`); a later `INFO` replaces the carried payload limit
(`:464`), witnessed by the literal step from a carried `4` to the fixed frame's `8`
(`Nats/Connection/Invariants/InfoWitness.lean:75`).

**The pure client model (C37–C72).** The bundles in `Nats/Client/Invariants/` establish
the model's own claims. A successful header parse is `WellFormed` and its field count is
at most the supplied segment (`Nats/Client/Invariants/Headers.lean:215`), and status 503
is exactly `noResponders` (`:282`). Every delivered payload is within the limit its
frame carried, and an over-limit payload is one fatal close with no later effect
(`Nats/Client/Invariants/Payload.lean:442`, `:539`). Accepted subscription subjects have
valid tokens with wildcards only in their protocol positions, publish subjects have
none, and unequal inbox counters give unequal inboxes
(`Nats/Client/Invariants/Subject.lean:100`, `:114`, `:132`). A queue that starts within
valid item and byte bounds stays within them across a trace
(`Nats/Client/Invariants/Queue.lean:183`), its accounting equation is conserved
(`Nats/Client/Queue.lean:421`), deliveries are a FIFO subsequence of accepted messages
(`Nats/Client/Invariants/Queue.lean:256`), the slow-consumer event is one rising edge per
episode (`:574`), a closed subscription delivers nothing (`:639`), and an arrival behind
an occupied `block` slot is a counted drop (`:651`). A request
instance settles at most once, a late answer or deadline does nothing, a 503 is
`noResponders`, closing settles every pending instance, and each settlement is paired
with one inbox unsubscribe in the tracker's effects
(`Nats/Client/Invariants/Request.lean:328-419`). A live settlement sends that `UNSUB`;
a fatal close suppresses it because there is no live connection. The session keeps one
failure channel per input (`Nats/Client/Invariants/Session.lean:2829`), completes its
terminal accounting (`:3983`), refuses invalid commands with no effect (`:2627`), types
the handshake refusals (`:2657`), preserves phase on reports and drops (`:4006`), keeps
request failures local (`:2701`), refuses new interest while draining (`:2717`), hands
over queued messages and closes once on a drain, a deadline or a caller close (`:2529`,
`:2568`), and sends and delivers nothing after a terminal close (`:2758`). The
open-phase dequeue delivers the FIFO head, keeps accounting, is inert where unavailable,
leaves the frame alone, and composes with a clean close (`:4098-4284`).

`C37` is the boundary rather than a theorem: the core's import graph adds no driver, its
pure client model names no `IO`, and the core's serving `IO` lives in a handler's
`respond` field and in the transport-neutral `Nats/Service/Runtime.lean`, which
`Nats.lean` does not import. `C46`'s one-head `dropOldest` condition is
`receive_dropOldest_atomic` (`Nats/Client/Invariants/Queue.lean:688`), with its literal
full-queue witness (`:863`). `C67` is the compiled public name surface. None of these statements says what a server sends or accepts.

**The service model.** The thirteen service results
([proof map](proofs.md#the-service-results)) establish the responder side's contract
and lifecycle: a handler's returned `Answer` carries the proof that its bytes stand in
that handler's contract relation to the payload it answers, independently of any
transition; an accepted request is one pending entry carrying its handler, reply
subject, payload and acceptance proof, reported as `Outcome.scheduled`; a completion
publishes the supplied answer bytes to exactly that reply subject, those bytes stand in
the entry's own contract relation when the completion is the returned `Answer`
(`completeWith_publishes`), and a repeat publishes none; a completion carrying `none`
releases the entry without publishing; a reply-less
request publishes nothing; two distinct requests keep their own replies across
completion order; a drain waits for outstanding work, the last completion publishes
before the close, a close with work outstanding is refused as `outstanding` with the
state untouched, a close with nothing pending completes with one `closed`, and a
request that is not on an `open` session is refused as `phase`. The contract is
opaque: `accepts` and `relates` are whatever a service supplies, so the results say
the relation holds, not that it is the right relation for a particular subject. The
effects also stop at the session: no result says a transport carried a publish or
that a server delivered a request, and the handler's `IO` work is outside the model —
no result relates it to a clock, a socket, or another request's progress.

**The rest of the service gate.** The same module audits the wildcard-routing model
(`Nats.Service.Wildcard`, `Nats/Service/Handler.lean:103-430` and
`Nats/Service/Session.lean:1171-2060`) with fourteen results, the six subject results in
`Nats/Subject.lean` — `subjectPatternsOverlap_iff` (`:539`), `moreSpecific_irrefl`
(`:1231`), `moreSpecific_trans` (`:1247`), `moreSpecific_total` (`:1433`),
`exactPattern_moreSpecific_than_other` (`:1501`) and `splitTokens_joinTokens_of_valid`
(`:2264`) — and the four wildcard-cover results, audited at
`Nats/Service/Invariants.lean:259,262,265,268`: `Nats.coverFuseAll_sorted`
(`Nats/Subject/CoverFuseAllSorted.lean:10`) keeps a sorted valid pairwise-disjoint
interest list sorted through bounded fusion; `Nats.coverSorted_fuse_detected`
(`Nats/Subject/CoverSortedFuseDetected.lean:10`) says a fusable pair in a sorted list is
detected by the one-step scan; `Nats.interest_contains_pattern_of_cover`
(`Nats/Subject/InterestContainsPatternOfCover.lean:563`) places each source interest in
one member of an equal sorted fusion-normal cover; and
`Nats.coverNormalForm_eq_of_same_language`
(`Nats/Subject/CoverNormalFormEqOfSameLanguage.lean:14`) gives two valid
pairwise-disjoint covers of one publish-subject language the same normal form.

Neither the wildcard-routing model nor the cover results has a runtime route: the
responder runtime's `Ops` is exact-key and one response per completion. The cover
functions are used by the subject model and its proofs, and no runtime or
transport route uses them; their proofs and witnesses stand on their own, and the
served service is the exact-key model.

**The JetStream models.** Five gated results state two pure JetStream models. Four
([proof map](proofs.md#the-jetstream-model-results)) are the acknowledgement-pending
bookkeeping
(`Nats/JetStream/Consumer.lean:67`): every transition preserves the invariant that no
two pending records share a stream sequence; an `explicit` acknowledgement leaves
exactly the pre-state records whose sequence differs from the acknowledged one; an
`all` acknowledgement leaves exactly those strictly later; and, under `explicit`, a
delivery for an already pending sequence refreshes that one record — its count and
acknowledgement subject change, its position does not — so the sequence stays
represented once. The fifth
([the fetch receive result](proofs.md#the-fetch-receive-result)) is the pull
consumer's receive bound, `FetchReceive.step_preserves_batchBound`
(`Nats/JetStream/Invariants/FetchReceive.lean:99`): a state holding no more messages
than its request's batch counts holds no more than that after one receive step, over
`Fetch.Receive.step` (`Nats/JetStream/Fetch/Receive.lean:97`). Each has a concrete
witness. They stop at the model: a delivery, an acknowledgement and a received
message are inputs, a redelivery is a value rather than a timer, and no result says a
server redelivered a message, accepted an acknowledgement, agreed with the pending
count, or sent no more than the batch the caller asked for.

**Message ownership.** Eight further gated results state the byte boundary of the
receive and hand-over path, and they are not C-numbered. The one frame copy
(`OwnFrame.ownFrame_copies_exact_prefix`, `Nats/Connection/Invariants/OwnFrame.lean:10`)
and the field move onto it (`Rebase.rebase_owner_and_frame_offsets`, `Rebase.lean:10`)
are what the two decode results build on: a decoded `MSG` or `HMSG` has its subject,
sid, optional reply, header and payload backed by that copy within the frame's bounds,
and returns the read after the frame as a range
(`DecodeSliceMsgOwnership.lean:191`, `DecodeSliceHMsgOwnership.lean:216`).
`HeaderViewOwnership.parseHeaders_views_within_raw` (`HeaderViewOwnership.lean:170`)
says a successful parse keeps its status description, keys and values as ranges of the
header view it was handed. The last three carry those same views through the model:
`DeliveryOwnership.deliver_emits_exact_views_after_sub_lookup`
(`DeliveryOwnership.lean:9`), `QueueOwnership.deliverTo_queue_retains_exact_msg`
(`Nats/Client/Invariants/QueueOwnership.lean:37`) and
`RequestOwnership.deliverTo_request_settlement_preserves_msg`
(`Nats/Client/Invariants/RequestOwnership.lean:29`). Each has a concrete witness. What
none of them states is when a transport may release a read: the undecoded remainder is
still a view of the read, so the bytes behind an unfinished frame stay the transport's
to keep.

**The gate itself (C20).** A theorem that rests on `sorryAx` or on any axiom outside
`{propext, Classical.choice, Quot.sound}` cannot pass compilation, and each theorem's
actual set is printed. A clean audit bounds what a theorem rests on; it does not make
the theorem state the property a reader had in mind.

## 2. What is checked

327 checks are registered across seven groups and run by `nats-test`
(`NatsTest/Main.lean:19-31`): 31 wire (`NatsTest/Wire.lean:303`), 14 `INFO`
(`NatsTest/Info.lean:113`), 66 credentials (`NatsTest/Auth.lean:694`), 76 machine
(`NatsTest/Connection.lean:1020`), 44 client-model checks
(`NatsTest/Client.lean:17-24`) — 7 headers, 3 inbound, 5 subject, 6 queue, 7 request
and 16 session — 94 JetStream checks (`NatsTest/JetStream.lean:7-14`) — 14 stream
config, 9 consumer config, 14 acknowledgement, 14 stream administration, 12 consumer
administration, 11 consumer transitions, 13 pull request and status, and 7 fetch
receive — and 2 JWT handshake checks
(`NatsTest/JwtHandshake.lean:98`). Each drives a public function with literal bytes,
JSON or a scripted state and asserts on the exact value or the ordered effects; none
opens a socket, reads a file or consults a clock.

The service model has no group here. Its concrete evidence is the witness beside each
of its thirteen theorems, and the gate audits those theorems during the default build; no
check in `NatsTest` drives `Nats.Service.Session` from the public side. The transport
packages' `service` checks drive it through `Nats.Service.Runtime` against a broker or a
loopback peer; those are observations of a transport, not additions to this suite.

Checking establishes a different thing from proving. A check covers the bytes it
passes; a theorem covers every input its statement quantifies over. The two are kept
for what each does best:

- exact command bytes for `CONNECT` composition (`NatsTest/Connection.lean:205-334`) and
  the greeting checks, refusal and verified-carrier acceptance (`:300-334`);
- the frame shapes and incomplete-versus-malformed distinction (`NatsTest/Wire.lean:97-211`);
- the `INFO` reader's treatment of unknown members, nested decoys and wrong types
  (`NatsTest/Info.lean:38-111`);
- the credentials parser's block structure, base32/CRC refusals, JWT subject rules and
  the public NKey encoder vectors (`NatsTest/Auth.lean:298-690`);
- the machine's whole caller flows: handshake, delivery routing, flush order, every
  `-ERR` class, close and drain (`NatsTest/Connection.lean:146-1019`);
- the client model's header block and refusals, exact-limit and over-limit payloads with
  a same-run control for the suppressed trailing `PING`, the three queue policies, the
  byte-cap boundary, request matching, late answers, 503 and close settlements
  (`NatsTest/Client/Headers.lean:32-101`, `NatsTest/Client/Inbound.lean:58-121`,
  `NatsTest/Client/Queue.lean:37-348`, `NatsTest/Client/Request.lean:49-207`);
- the session's invalid-command refusals, typed handshake refusals, malformed and fatal
  frames, reports and drops, drain and deadline, caller close, dequeue and the four
  frames behind an occupied `block` slot (`NatsTest/Client/Session.lean:108-577`);
- the ownership boundary from the public side: a literal three-frame read whose fields
  are the expected ranges of each message's frame (`decodeSliceOwnsMessages`,
  `NatsTest/Wire.lean:243`), a delivery keeping the decoded frame's bytes
  (`aDeliveryKeepsTheDecodedFramesBytes`, `NatsTest/Connection.lean:973`), and a
  message followed into a queue and a request settlement
  (`queuedAndSettledMessagesKeepTheirFrames`, `NatsTest/Client/Session.lean:585`).

The escaping in `escapeJson` (`Nats/Connection.lean:192-208`) is covered by
`connectEscapesQuotesAndBackslashesInAuthValues` (`NatsTest/Connection.lean:268`): a
token holding a quote and a backslash must produce the exact `CONNECT` effect carrying
`\"` and `\\` and leave the connection connected (`:270-276`).

Every universal theorem in the map now has a concrete witness; a fixed-input
evaluation is its own instance. The [proof map](proofs.md) resolves each path to its
declarations.

## 3. What is absent from the tree

None of the identifiers this map tracks is absent. C30's concrete witness is the literal
step at `Nats/Connection/Invariants/InfoWitness.lean:75`; C35 is the fixed member list
and member fold at `InfoWitness.jwt_payload_members`/`jwt_payload_of_members`
(`:54`, `:63`); C36 is the fixed `{"max_payload":8}` parse at
`InfoWitness.info_parse_max_payload_eight` (`:41`); all three are gated
(`Nats/Connection/Invariants.lean:169-172`). C46 is
`Queue.receive_dropOldest_atomic` (`Nats/Client/Invariants/Queue.lean:688`) with its
literal witness (`:863`).

C16 needs no gap entry. Its malformed-read example
(`Nats/Connection/Invariants/Machine.lean:1802`) applies `feed_outcome_accounted`
to `PING\r\nBOGUS\r\n` and shows the ping's effects followed by exactly one close,
so its witness set is 3 of 3.

C33 is a definition rather than a proposition, so it has no witness to instantiate; its
totality is the accepted termination proof of `takeFrames` (`Nats/Connection.lean:561`).
The concrete evidence for what the splitter does with complete, incomplete and malformed
reads is the C34 witnesses (`:1049-1086`) and the connection checks.

## 4. What the core does not provide

The core library does not provide these, and no theorem is about them:

- **A transport and a driver in the core.** The core library has no socket, no read
  loop, no carrier and no async/`IO` driver: the pure client model takes the `INFO` a
  caller read, the bytes a caller read and the deadlines a caller observed, and returns
  effects for the caller to carry out (`README.md`, "Status";
  `Nats/Client/Session.lean:1-74`). A `deliver` effect is the model's hand-over to its
  caller, not a broker-delivery guarantee. The drivers are the optional packages —
  `packages/transport-tcp` over `Std.Async.TCP`, which `examples/echo/` uses and the
  auth live checks run through, and `packages/transport-ws` over the pinned `leanws` —
  and neither adds reconnect or subscription replay. Both carriers' verified TLS is
  the single `packages/transport-tls` stream, which depends on neither the core nor
  `leanws`; direct `tls://` and `wss://` are its two adopters.
- **Reconnect and replay.** The subscription table and the outbound policy are retained
  as state so a later reconnect can be a transition over them, but no such transition
  exists, and no publish is buffered across a drop (`Nats/Connection.lean:12-17,80-84`).
- **Request/reply through a connection.** The `Nats.Connection` caller commands are
  exactly `publish`, `subscribe`, `unsubscribe`, `flush` and `close`
  (`Nats/Connection.lean:616-689`). A request is a pure model instance above the
  connection (`Nats/Client/Request.lean`), matched by its exact inbox. `CONNECT`
  advertises `no_responders` whenever the server announced headers (`:23-29`,
  `:252-258`), so a request to a subject nobody subscribes to settles as
  `noResponders` on the server's status-503 header, while a request a live
  subscriber receives but does not answer settles as `timeout`. The checks observe
  both outcomes against a real server.
- **TLS.** An `INFO` requiring TLS ends the connection with a cause only when the
  carrier established no verified TLS (`Nats.Connection.tlsDemandUnmet`,
  `Nats/Connection.lean:360`); a verified `wss://` or direct `tls://` carrier answers
  the same greeting, and `CONNECT` then declares `tls_required:true`. A plaintext
  carrier declares `tls_required:false`, and the core itself holds no certificate, key
  or cipher. The verified stream is `packages/transport-tls`, the one OpenSSL
  implementation both carriers use; its trust, chain and host-name decisions are
  OpenSSL's, so no theorem here covers them. The direct route's startup boundary is the
  TCP package's: `TCP.Config.tls` selects it, the server's first plaintext `INFO` is
  read and bounded on the raw socket, that same socket is upgraded to TLS and verified,
  and only then is `CONNECT` sent over the stream. Nothing here proves a server sends
  `INFO` before its TLS handshake, or that a peer's certificate was valid; the TLS1–TLS9
  contracts observe that sequence against a loopback `nats-server` 2.15.3 TLS listener
  and two test-controlled peers.
- **Cryptography and authentication happening.** `Nats.Auth` assembles the `CONNECT`
  fields and encodes a user public NKey; it does not verify a JWT signature, derive a
  key from a seed, or sign anything. `packages/auth-nkey` supplies the OpenSSL Ed25519
  signer and the seed-only NKey, seeded JWT and bearer JWT credentials; `sig` is
  whatever the injected signer returns for a seeded or NKey credential, while a bearer
  JWT sends none and needs no signer. A signing credential with no signer refuses rather
  than send an empty signature (`Nats/Connection.lean:272-285`).
- **A JetStream runtime and exchange.** The pure base layer under `Nats/JetStream/`
  holds the stream and consumer configuration values, the stream and consumer
  administration subjects, request bodies and typed responses, the acknowledgement
  subject parser and acknowledgement bodies, the publish acknowledgement, the
  consumer's acknowledgement-pending bookkeeping, the pull request with its typed
  statuses, and the receive machine that counts one batch. It does not hold a
  completion-paced JetStream service runtime (push or pull), a client publish-with-ack
  wrapper or submit-and-wait composition, KV or blob, or any transport or `IO` in these
  modules. No check in the group contacts a broker; the transport packages carry the
  two one-shot primitives (`Client.publishWithReply`, `Client.fetch`) and drive them
  against deterministic loopback peers, and the JetStream exchanges observed in the
  tree are `examples/jetstream-echo/`'s three real-broker scenarios — the round trip,
  terminal malformed work, and a failed echo publication recovered by redelivery —
  against a local `nats-server` v2.15.3. The `INFO` reader does
  parse the `jetstream` flag (`Nats/Info.lean:320,402`), but neither `Nats.Connection`,
  the client model nor the JetStream base layer reads it. The completion-paced
  JetStream runtime, the client publish-with-ack wrapper and submit-and-wait
  composition, and KV/blob are later milestones built on plain NATS (`README.md`,
  "Roadmap"; `docs/architecture.md`, "Phases"); the base layer itself is present and
  runs no exchange of its own.
- **Leafnode.** The leafnode protocol is a server-to-server link, not a client
  transport, so it is not on the client's route at all (`README.md`, "Roadmap";
  `docs/architecture.md`, "Phases").
- **A carrier for a responder's effects in the model.** `Nats.Service.Session` returns
  `publish` and `closed` effects and carries no transport of its own
  (`Nats/Service/Session.lean:211`). The core's `Nats.Service.Runtime` takes an explicit
  operations record and carries those effects to whatever client it is given
  (`Nats/Service/Runtime.lean:86-103,428-454`); the socket itself belongs to the transport
  package. No theorem here says a request arrived or a response left the process.
- **A completion from a clock or a server.** A `complete` is an input naming a request
  id, so the service session has no timer and no scheduler; the request id in an effect
  is local correlation metadata rather than a wire field, and routing is exact-key only,
  with no wildcard matching and no server-side subscription
  (`Nats/Service/Session.lean:1-36`, `:152-182`).

The phases that own these are phase 2b (plaintext TCP and real-server scenarios, whose
driver and TCP carrier are in `packages/transport-tcp`, without reconnect or replay),
phase 3 (the auth packages with the real signer and the observed server modes) and
phase 4 (other transports: `packages/transport-ws` carries `ws://` and verified
`wss://`, and `packages/transport-tcp` carries direct `tls://`, both over the shared
`packages/transport-tls`; reconnect, replay and client-certificate authentication are
not in the tree) (`docs/architecture.md`, "Phases").

## 5. What no theorem here says

A theorem in these bundles quantifies over this repository's values: bytes, states,
effects. None of them says that a server accepts a command, that a publish arrives, that
a subscription receives a message, or that a broker behaves as documented. A scripted
check establishes what the client emits for the bytes it was given, not what a server
does with them. The service results are in the same position: they say the session's
effect list and state are what each statement names, not that a transport carried a
response or that a broker delivered a request. The JetStream results say the pure
transition's pending list, settlement rule and retained batch are what each statement
names, not that a server redelivered a message, accepted an acknowledgement, agreed
with a pending count, or sent no more messages than a batch requested.

The ownership results are in the same position. They say that a completed message owns
its frame, that its field and header ranges are backed by that copy, and that the model
carries that same message into a queue or a settlement. They do not say when a transport
may release or reuse a read: the undecoded remainder is a view of the read, and keeping
those bytes alive is the transport's obligation.

That is the same split `docs/architecture.md` ("What a proof here can be about") draws
between a proof, an observation and a hypothesis: a proof is about the code, an
observation is what a scenario saw a server do, and a hypothesis is a named assumption a
later phase reasons under. The tree has proofs and checks: the connection bundles and
the client-model bundles, whose observations are of their own scripted bytes. The
transport packages' broker checks are observations of one server build and
configuration — delivery, request/reply, flush, drain and close against
`nats-server v2.15.3` — and not guarantees, and the example's three JetStream
scenarios are observations of that build and its temporary store. Their TLS
contracts add chain and name refusals, a bounded handshake and a typed stream
failure against that build, two test-controlled peers and fixture certificates;
none of them says anything about another server version, a proxy or a trust store.

## 6. Re-deriving this page

- Counts come from source: the connection gate's twelve lists
  (`Nats/Connection/Invariants.lean:85-207`) name 74 theorems, the client gate's nine
  blocks (`Nats/Client/Invariants.lean:24-94`) name 38, the service gate's 37 blocks
  (`Nats/Service/Invariants.lean:17-268`) name 37, the JetStream gate's one block
  (`Nats/JetStream/Invariants.lean:20-25`) names 5, and the seven `run` groups name
  327 checks (`NatsTest/Main.lean:19-31`, `NatsTest/Client.lean:17-24`,
  `NatsTest/JetStream.lean:7-14`).
- Rows in section 3 are re-checked by searching for the identifier's declaration and for
  an `example` beside it; a new witness would make a row stale.
- The gate runs on `nix develop -c lake build`; the checks run on
  `nix develop -c .lake/build/bin/nats-test` (`AGENTS.md:5-11`).
