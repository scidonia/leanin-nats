# Boundaries

This page says what the evidence in the tree does and does not cover. It is the page to
read before repeating a claim from the [proof map](proofs.md) or the
[module map](modules.md): each kind of evidence establishes its own kind of thing, and
none of them establishes anything about a server.

## 1. What is proven

164 theorems are audited by the gate in the default build: 82 in `Nats/Connection/Invariants.lean:85-219`,
38 in `Nats/Client/Invariants.lean:24-94`, 38 in
`Nats/Service/Invariants.lean:17-281` and 6 in
`Nats/JetStream/Invariants.lean:21-27`. The delivery theorem is also audited beside
its own model (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so a build reports
it twice while this count includes it once. What they establish, and where each
statement stops:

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
(`Nats/Connection.lean:732`) a total definition and not a `partial` one.
`feed_refines_decoded_frames`
(`:870`) says that for arbitrary bytes on a nonterminal connection, the frames `feed`
applies are exactly the frames a `DecodeTrace` takes, that an unfinished suffix stays
in the state's buffer, and that a malformed tail appends the close after the valid
prefix's effects and adds no `Send`.

Three limits of that result are worth stating, because a reader could otherwise infer
more:

- It is about **this client's** decoder and splitter. It does not say what a server
  sends or how a server will react to what this client sends.
- `takeFrames` stays private. A statement can name its frames only through
  `DecodeTrace` (`:745`), which is why the refinement is phrased over that relation.
  Privacy is an implementation choice, not an unproved part: totality is checked by
  Lean's termination checker and the refinement is proved over arbitrary bytes.
- The no-`Send` conclusion covers the effects the malformed tail *appends*. The frames
  before the malformed one keep the effects they produced, including a `PONG` send.

**Machine invariants (C15–C19).** These are stated over `Step`
(`Nats/Connection/Invariants/Machine.lean:64`), whose constructors are the accepted
caller commands, one decoded server frame, and one read's bytes; a refused command has
no transition. So the statements cover every operation that can change state or emit an
effect:

- a successful publish is within a known `max_payload` (`:412`, `:424`);
- a header-bearing publish is accepted only in `connected`, only when the server
  advertised header support, only when its encoded block plus payload fits the
  limit, and only when the encoder accepts the block; an accepted one emits
  exactly the `HPUB` frame and leaves the state unchanged
  (`publish_hpub_*` and `publish_with_headers_state_eq`, `:474-605`);
- a non-recoverable `-ERR` leaves a terminal state and no later transition sends
  (`:1844-2009`), and a feed outcome is the frames' effects or those followed by one
  close (`:2009`);
- a delivery names a sid live in the source state's table (`:1587`, `:1649`);
- each `PONG` settles the oldest outstanding flush, at most once, and only a `PONG`
  settles one (`:1113`, `:1131`, `:1739`, `:1747`, `:1764`); the queue invariant is
  preserved by frames, batches and feeds (`:1267`, `:1302`, `:1315`);
- a command that emits bytes succeeds only in `connected` (`:328-1013`, `:2224`), each
  refusal's exact error text is stated (`:328-378`, `:751-796`, `:822-888`, `:913-938`,
  `:962-990`), and a terminal state ignores frames and refuses feeds (`:1013`, `:1021`,
  `:1908`).

**Replacement results (C26–C30).** Every successful seeded `jwtAuth` binds the exact
input JWT and the signer's nonempty result into `[jwt, sig]`
(`Nats/Auth.lean:529`); every successful bearer `jwtAuth` binds exactly `[jwt]` for any
nonce and signer (`:570`); every structurally valid user seed with a bad CRC is refused
with a reason containing `checksum`, stated as an append decomposition (`:608`); every
recoverable `-ERR` reports its exact text and stays connected
(`Nats/Connection/Invariants/Machine.lean:1881`); each `MSG`/`HMSG` delivery carries the
frame's live sid (`:1690`, `:1703`); a later `INFO` replaces the carried payload limit
(`:733`), witnessed by the literal step from a carried `4` to the fixed frame's `8`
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
(`Nats/Client/Invariants/Request.lean:373-466`). A live settlement sends that `UNSUB`;
a fatal close suppresses it because there is no live connection. The session keeps one
failure channel per input (`Nats/Client/Invariants/Session.lean:2917`), completes its
terminal accounting (`:4157`), refuses invalid commands with no effect (`:2715`), types
the handshake refusals (`:2745`), preserves phase on reports and drops (`:4180`), keeps
request failures local (`:2789`), refuses new interest while draining (`:2805`), hands
over queued messages and closes once on a drain, a deadline or a caller close (`:2617`,
`:2656`), and sends and delivers nothing after a terminal close (`:2846`). The
open-phase dequeue delivers the FIFO head, keeps accounting, is inert where unavailable,
leaves the frame alone, and composes with a clean close (`:4272-4458`).

`C37` is the boundary rather than a theorem: the core's import graph adds no driver, its
pure client model names no `IO`, and the core's serving `IO` lives in a handler's
`respond` field and in the transport-neutral `Nats/Service/Runtime.lean` and
`Nats/JetStream/Runtime/`, neither of which `Nats.lean` imports. `C46`'s one-head `dropOldest` condition is
`receive_dropOldest_atomic` (`Nats/Client/Invariants/Queue.lean:688`), with its literal
full-queue witness (`:863`). `C67` is the compiled public name surface. None of these statements says what a server sends or accepts.

**The service model.** The thirteen service results
([proof map](proofs.md#the-service-results)) establish the responder side's contract
and lifecycle: a handler's returned `Answer` carries the proof that its response —
the optional header block and the bytes — stands in that handler's contract relation
to the payload it answers, independently of any transition; an accepted request is
one pending entry carrying its handler, reply subject, payload, inbound header block
and acceptance proof, reported as `Outcome.scheduled`; a completion publishes the
supplied answer's response to exactly that reply subject, and that block and those
bytes stand in the entry's own contract relation when the completion is the returned
`Answer` (`completeWith_publishes`), while a repeat publishes none; a completion
carrying `none`
releases the entry without publishing; a reply-less
request publishes nothing; two distinct requests keep their own replies across
completion order; a drain waits for outstanding work, the last completion publishes
before the close, a close with work outstanding is refused as `outstanding` with the
state untouched, a close with nothing pending completes with one `closed`, and a
request that is not on an `open` session is refused as `phase`. The contract is
opaque: `accepts` and `relates` are whatever a service supplies, so the results say
the relation holds, not that it is the right relation for a particular subject.
The inbound request header block is stored on the pending entry and passed to the
handler as metadata; it is not an operand of `accepts` or `relates`, so no result
constrains it. The effects also stop at the session: no result says a transport
carried a publish or that a server delivered a request, and the handler's `IO` work
is outside the model — no result relates it to a clock, a socket, or another
request's progress.

**The rest of the service gate.** The same module audits the wildcard-routing model
(`Nats.Service.Wildcard`, `Nats/Service/Handler.lean:311-719` and
`Nats/Service/Session.lean:1439-2619`) with fifteen results, including the
header-aware completion projection `Session.completionPublishes`
(`Nats/Service/Session.lean:1940`), the six subject results in
`Nats/Subject.lean` — `subjectPatternsOverlap_iff` (`:539`), `moreSpecific_irrefl`
(`:1231`), `moreSpecific_trans` (`:1247`), `moreSpecific_total` (`:1433`),
`exactPattern_moreSpecific_than_other` (`:1501`) and `splitTokens_joinTokens_of_valid`
(`:2264`) — and the four wildcard-cover results, audited at
`Nats/Service/Invariants.lean:272,275,278,281`: `Nats.coverFuseAll_sorted`
(`Nats/Subject/CoverFuseAllSorted.lean:10`) keeps a sorted valid pairwise-disjoint
interest list sorted through bounded fusion; `Nats.coverSorted_fuse_detected`
(`Nats/Subject/CoverSortedFuseDetected.lean:10`) says a fusable pair in a sorted list is
detected by the one-step scan; `Nats.interest_contains_pattern_of_cover`
(`Nats/Subject/InterestContainsPatternOfCover.lean:563`) places each source interest in
one member of an equal sorted fusion-normal cover; and
`Nats.coverNormalForm_eq_of_same_language`
(`Nats/Subject/CoverNormalFormEqOfSameLanguage.lean:14`) gives two valid
pairwise-disjoint covers of one publish-subject language the same normal form.

The wildcard-routing model is served by the LeanIn transport's
`Nats.Transport.LeanIn.Service.startWildcard`; the core responder runtime's `Ops`
remains exact-key and one response per completion, and no package currently
drives that runtime. The LeanIn transport serves both the exact-key and wildcard
models. The cover results remain unserved: the
cover functions are used by the subject model and its proofs, and no runtime or
transport route calls them; their proofs and witnesses stand on their own.

**The JetStream models.** Six gated results state three pure JetStream models. Four
([proof map](proofs.md#the-jetstream-model-results)) are the acknowledgement-pending
bookkeeping
(`Nats/JetStream/Consumer.lean:78`): every transition preserves the invariant that no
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
`Fetch.Receive.step` (`Nats/JetStream/Fetch/Receive.lean:97`). The sixth
([the delivery-engine result](proofs.md#the-delivery-engine-result)) is
`Delivery.step_preserves_delivery_invariant_and_exact_settlements_advance_floor`
(`Nats/JetStream/Invariants/Delivery.lean:778`): every event preserves the engine's
pending-set invariant, under `AckPolicy.none` it leaves the state unchanged, an
`explicit` or `all` acknowledgement or a `term` settles its addressed delivery and
advances the floor over the unblocked settled prefix, and a negative or working
acknowledgement leaves the floor and frontier in place. Each has a concrete
witness. They stop at the model: a delivery, an acknowledgement and a received
message are inputs, a redelivery is a value rather than a timer, and no result says a
server redelivered a message, accepted an acknowledgement, agreed with the pending
count, or sent no more than the batch the caller asked for. `Submit` has no theorem:
its classification, route correlation and retry identity are model-checked only.

`Consumer.Delivery.ackSubject` is a subject text in the `Consumer` bookkeeping
model and `Delivery.Pending.ackAddress` is an `AckAddress` in the `Delivery`
engine; they are fields of two distinct models, and binding a delivered
message's `reply` subject to an acknowledgement address is the runtime/parser
boundary, not a theorem. The runtime push and pull loops
(`Nats/JetStream/Runtime/Push.lean:282-288` and
`Nats/JetStream/Runtime/Pull.lean:279-290`) read the delivered message's `reply`
subject, parse its text with `AckAddress.parse?` (push, yielding an optional
address) or `AckAddress.parse` (pull) (`Nats/JetStream/Ack/Protocol.lean:126`,
scripted-checked in `NatsTest/JetStream/Ack.lean`), and pass the parsed
`AckAddress` into `Delivery` when one is produced. No theorem says the reply
subject of the publish request that stored the message reaches the consumer on
the delivery. The correlation route is the payload or a second result stream:
the payload route
is taken by `examples/jetstream-echo/` (pull), `examples/jetstream-service/`
(push and pull) and `examples/jetstream-dlq/` (push); `examples/jetstream-queue/`
and `examples/jetstream-push-window/` use the delivered `reply` only as
settlement address; `examples/jetstream-kv/` reads the stream sequence from the
`$JS.ACK` reply subject its deliveries carry for a watch entry, while the
watch's ephemeral consumer configures `ack_policy := .none`, so the watch
publishes no acknowledgement.

**The policy log.** Three further results, outside the default build, state the
service delivery policy's pure dedupe log
(`Nats/JetStream/Service/Policy/Invariants.lean`): `Log.record_bounded` (`:96`)
keeps a recorded log's entry list at most `capacity` long; `Log.record_lookup_self`
(`:103`) has a positive-capacity log answer for the key it just recorded with the
recorded outcome; and `Log.record_lookup_other` (`:114`) says recording one key
never changes another key's surviving settlement. Their witnesses are two
eviction-branch examples after the statements. The module is imported by nothing,
and the policy module deliberately does not import it, so these three are
registered with `#assert_core_axioms` at `:165-168` but audited only when it is
built by name; the default build's 164 stays the four-file count. The limits are
the model's: a recorded decision is a value, and no result says a delivery was
deduped, a handler ran, or a broker redelivered.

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

816 checks are registered across eleven groups and run by `nats-test`
(`NatsTest/Main.lean:23-36`): 31 wire (`NatsTest/Wire.lean:303`), 32 `INFO`
(`NatsTest/Info.lean:202`), 66 credentials (`NatsTest/Auth.lean:694`), 87 machine
(`NatsTest/Connection.lean:1161`), 13 cluster (`NatsTest/Cluster.lean:157`),
65 client-model checks
(`NatsTest/Client.lean:17-24`) — 19 headers, 3 inbound, 5 subject, 6 queue, 8 request
and 24 session — 28 recovery checks (`NatsTest/Recovery.lean:194`) — 355 JetStream
checks (`NatsTest/JetStream.lean:7-64`) — 21 stream config, 19 consumer config, 19
API prefix, 14 acknowledgement, 23 stream administration, 17 consumer
administration, 12 consumer transitions, 13 pull request and status, 7 fetch
receive, 6 message get, 7 stream message delete, 8 account info, 28 administration
client, the snapshot/restore wire checks `SnapshotApi` (16), the snapshot/restore
client's fake-host checks `SnapshotClient` (21), 7 direct get, 21 KV, 15 object,
14 delivery, 7 submit, 14
runtime push, 11 runtime flow, 19 runtime pull and 16 service binding — 2 JWT
handshake checks (`NatsTest/JwtHandshake.lean:98`), 22 service checks
(`NatsTest/Service.lean:961`) and 115 system-plane checks
(`NatsTest/Sys.lean:7-20`) — 23 shared, 44 server monitoring, 28 account
monitoring and 20 control/claims/user.
Each drives a public function with literal bytes, JSON or a scripted state and
asserts on the exact value or the ordered effects; none opens a socket, reads a
file or consults a wall clock, and the runtime checks use check-supplied operations,
fakes and clocks rather than a broker. The per-group entries above are their
registered counts, totaling 816 in eleven groups, including the `NatsTest.Recovery`
group's 28 checks and the system-plane group's 115.

The service model now has its own group. `NatsTest/Service.lean` drives the pure
`Nats.Service.Session` from the public side with literal header blocks and payloads:
an accepted exact or wildcard request copies its block into the pending entry, the
handler callback receives it, `completeWith` publishes the answer's typed response,
a no-answer completion publishes nothing, a response relation accepts its required
block and rejects every near miss beside it, wildcard fulfillment and completion
preserve each typed response, and the service error formatter binds exactly its
two fields with no status line and no other field. It also covers the
second group area: build validation of the service name, SemVer version,
discovery prefix and queue group with typed `BuildError` refusals and their
order, default and configured `queue_group` encoding, typed `parseServiceError`
positive and negative controls, `formatErrorHeaders`/`serviceErrorResponse`/
`errorResponse` binding, and error-tolerant counters at handler return including
the `respondWithPublish` path. Those are model checks, not transport observations;
the LeanIn package's service driver observes its own service routes over the same
core session models against a broker or a loopback peer.

The system-plane layer has its own group. `NatsTest/Sys/Common.lean` (23 checks),
`NatsTest/Sys/ServerMonitor.lean` (44), `NatsTest/Sys/AccountMonitor.lean` (28)
and `NatsTest/Sys/ControlClaimsUser.lean` (20) drive the public `Nats.Sys`
models, option writers, strict decoders, context guards, error taxonomy and
request/broadcast operations over literal nats-server v2.15.3-shaped JSON and
deterministic fake `Host` values. Its live evidence is the example
`examples/sys-plane`: `scripts/test.sh` SP5–SP9 run five native drivers against
loopback nats-server v2.15.3 brokers (four on the static system-account broker;
SP8 on a generated operator + FULL directory resolver broker), recorded in
`examples/sys-plane/tests/SP5`–`SP9`. The live-versus-pure coverage in
`examples/sys-plane/README.md` states what is not claimed live: targeted
`ROUTEZ`/`GATEWAYZ`/`LEAFZ` and nonzero-duration `PROFILEZ` server endpoints
are pure-decode/option checks; an empty `Connz` whose Go nil slice marshals as
`connections: null` is refused by the strict decoder, so `PING.CONNZ` is live
only from the connected APP account; `CLAIMS.DELETE` is pure-only because the
fixture mints no self-signed generic JWT, and lookup `none` requires a valid
absent account public key; and a direct targeted `$SYS.REQ.USER.<user>.INFO`
from the system account returns the observed v2.15.3 empty identity while a
non-system account has no interest.

Checking establishes a different thing from proving. A check covers the bytes it
passes; a theorem covers every input its statement quantifies over. The two are kept
for what each does best:

- exact command bytes for `CONNECT` composition (`NatsTest/Connection.lean:220-327`) and
  the greeting checks, refusal and verified-carrier acceptance (`:328-363`);
- the frame shapes and incomplete-versus-malformed distinction (`NatsTest/Wire.lean:97-211`);
- the `INFO` reader's treatment of unknown members, nested decoys and wrong types,
  and `connect_urls` read as a string list with absent/empty/whitespace cases and
  wrong-type, escape, trailing-comma and unterminated refusals
  (`NatsTest/Info.lean:38-200`);
- the cluster pool's address parsing (plain `host:port` and bracketed IPv6),
  malformed refusals, ordered deduplication, advertised-before-seeds known order,
  latest-advertisement replacement and cyclic next-server selection
  (`NatsTest/Cluster.lean:21-154`);
- the credentials parser's block structure, base32/CRC refusals, JWT subject rules and
  the public NKey encoder vectors (`NatsTest/Auth.lean:298-690`);
- the machine's whole caller flows: handshake, delivery routing, flush order, every
  `-ERR` class, close and drain, and header-bearing publishes (the exact `HPUB`, the
  missing-capability refusal, the combined header-plus-payload limit at and over the
  boundary, and the encoder refusal) (`NatsTest/Connection.lean:146-1158`);
- the client model's header block and refusals, its canonical encoder (statusless and
  statused forms, an empty description, empty values, invalid status/fields, parse round
  trip and `encodedSize` agreement), the checked from-pairs builder in
  `Nats/Headers/Builder.lean` (valid pairs and
  duplicates in order, empty-key/invalid-key/invalid-value refusals and canonical
  round trip) and exact-byte default merge (call entries win, surviving defaults keep
  order and duplicates, call status kept), exact-limit and over-limit payloads with a
  same-run control for the suppressed trailing `PING`, the three queue policies, the
  byte-cap boundary, request matching including the header-bearing opening's
  `SUB`-then-`HPUB` order, late answers, 503 and close settlements
  (`NatsTest/Client/Headers.lean:32-416`, `NatsTest/Client/Inbound.lean:58-121`,
  `NatsTest/Client/Queue.lean:37-348`, `NatsTest/Client/Request.lean:49-232`);
- the session's invalid-command refusals, typed handshake refusals, malformed and fatal
  frames, reports and drops, drain and deadline, caller close, dequeue, the four frames
  behind an occupied `block` slot, a header-bearing publish and request as exact `HPUB`,
  and a header answer settling on the request's inbox
  (`NatsTest/Client/Session.lean:108-849`);
- the ownership boundary from the public side: a literal three-frame read whose fields
  are the expected ranges of each message's frame (`decodeSliceOwnsMessages`,
  `NatsTest/Wire.lean:243`), a delivery keeping the decoded frame's bytes
  (`aDeliveryKeepsTheDecodedFramesBytes`, `NatsTest/Connection.lean:1114`), and a
  message followed into a queue and a request settlement
  (`queuedAndSettledMessagesKeepTheirFrames`, `NatsTest/Client/Session.lean:778`).

The escaping in `escapeJson` (`Nats/Connection.lean:239-255`) is covered by
`connectEscapesQuotesAndBackslashesInAuthValues` (`NatsTest/Connection.lean:283`): a
token holding a quote and a backslash must produce the exact `CONNECT` effect carrying
`\"` and `\\` and leave the connection connected (`:288-292`).

Every universal theorem in the map now has a concrete witness; a fixed-input
evaluation is its own instance. The [proof map](proofs.md) resolves each path to its
declarations.

## 3. What is absent from the tree

None of the identifiers this map tracks is absent. C30's concrete witness is the literal
step at `Nats/Connection/Invariants/InfoWitness.lean:75`; C35 is the fixed member list
and member fold at `InfoWitness.jwt_payload_members`/`jwt_payload_of_members`
(`:54`, `:63`); C36 is the fixed `{"max_payload":8}` parse at
`InfoWitness.info_parse_max_payload_eight` (`:41`); all three are gated
(`Nats/Connection/Invariants.lean:181-183`). C46 is
`Queue.receive_dropOldest_atomic` (`Nats/Client/Invariants/Queue.lean:688`) with its
literal witness (`:863`).

C16 needs no gap entry. Its malformed-read example
(`Nats/Connection/Invariants/Machine.lean:2086`) applies `feed_outcome_accounted`
to `PING\r\nBOGUS\r\n` and shows the ping's effects followed by exactly one close,
so its witness set is 3 of 3.

C33 is a definition rather than a proposition, so it has no witness to instantiate; its
totality is the accepted termination proof of `takeFrames` (`Nats/Connection.lean:732`).
The concrete evidence for what the splitter does with complete, incomplete and malformed
reads is the C34 witnesses (`:1271-1308`) and the connection checks.

## 4. What the core does not provide

The core library does not provide these, and no theorem is about them:

- **A transport and a driver in the core.** The core library has no socket, no read
  loop, no carrier and no async/`IO` driver: the pure client model takes the `INFO` a
  caller read, the bytes a caller read and the deadlines a caller observed, and returns
  effects for the caller to carry out (`README.md`, "Status";
  `Nats/Client/Session.lean:1-78`). A `deliver` effect is the model's hand-over to its
  caller, not a broker-delivery guarantee. The driver is the optional package
  `packages/transport-leanin`, over sc-http-lean's `WebSocketLeanin` connection
  layer (`packages/websocket-leanin` over `packages/transport-leanin`, pinned
  at rev `fa1034d2…`: dial through `TransportLeanin`, HTTP Upgrade, RFC 6455
  frame/message pump and Socket-pattern view, with its RFC 6455 contracts in
  `Http/WebSocket/*`, `packages/websocket-leanin/check/*` and
  `tests/websocket/*`), LeanIn's pinned TCP carrier and the package's verified
  TLS stream. Its thin adapter validates a `.wss` `Tls.Config` before any dial and
  maps the endpoint/TLS configuration
  (`clientKind := .pinned`; `caFile`, `clientCertFile` and `clientKeyFile` to
  `TransportLeanin.Config`'s `caFile`, `tlsClientCertFile` and
  `tlsClientKeyFile`; `Tls.Config.serverName` mapped to
  `TransportLeanin.Config.tlsServerName` (sc-http-lean #248's adopted
  server-name override, `none` for `ws://` or no override), so TLS SNI,
  verification and `tlsFacts` use the effective server name while the URL
  authority, Upgrade `Host` and resolver input stay the endpoint host with no
  resolver mapping; 8 MiB message bound, 65,536 fragments,
  plus the W3 `writeQueue`, `outboundFragmentBytes`, `maxOutboundMessageBytes`,
  `socketWriteChunkBytes` defaulting to `writeFrameBytes` 1 MiB with `0` falling
  back, and `closeTimeout` defaulting to `none`), validates the target before
  any dial, writes and flushes through one send mailbox
  (`openMailbox`/`SendMailbox.offer` + `flushMailbox`/`writtenSeq`, ordering a
  NATS `FLUSH`/PING buffer after prior `PUB` buffers at mailbox sequence and the
  pinned write slot; view `write` and `sendBinary` payloads split at the
  effective chunk bound `min(socketWriteChunkBytes, writeQueue.maxQueuedBytes)`
  when the byte bound is positive, the adapter tracks unflushed message count
  and payload octets and flushes before an offer would exceed `maxQueuedMessages`
  or `maxQueuedBytes` so payloads beyond the queue byte bound complete as
  consecutive complete binary messages instead of parking, and `sendBinary`
  stays one message within the bound), keeps
  `Http.WebSocket.RetainedBuffer`/`ByteView` for its retained read suffix, holds
  one `writeLock` across each whole write/send/flush operation and `closeLock`
  then `writeLock` for close/abort, refuses text on the binary route and keeps
  the typed error mapping; sc-http-lean owns
  the protocol code. Each NATS-using worker owns one connection started by
  `Connection.startOn` on that worker's executor, returned as the public
  `Connection` handle; its `Connection.client` and `Connection.service` handles
  carry that worker's client operations and durable handler registrations with
  independent per-handle defaults, a program-owned registry provides
  `Connection.closeAll`/`Connection.drainAll`, and worker selection uses the
  public machine-awaitable `Task.Async.currentOwnerLane?` accessor directly
  (no shim); a lost carrier is retried and retained state replayed using the
  shared pure `Nats.Client.Recovery` decisions. Each `tcp`/`tls` episode runs
  its long-lived `Runtime.connectPinned` body as the compiled
  `PinnedConn`-carried `async def` `connectionBody` machine with a spawned
  compiled `connectionReader`, awaiting `PinnedConn.recvAsync` and
  `PinnedConn.sendAsync` through the machine-awaitable forms, with direct TLS
  over `Tls.Stream.transport`; a `ws`/`wss` episode instead runs the compiled
  non-`PinnedConn` `wsConnectionBody` owner and `wsConnectionReader` reader
  spawned on the worker lane through `Task.Async.spawn` from `runEpisode` with
  `DispatchRoute` captures and a pinned `WebSocketLeanin` dial through
  `setupWebSocketChannel` (no `Runtime.connectPinned` body, no bridge or
  stream-transport injection and no second connection); `setupEpisodeChannel`
  handles only `tcp`/`tls` and refuses a WebSocket endpoint. The lane pairing
  is pinned at the `Task.Async.spawn` form and `DispatchRoute.capture`, not
  LeanIn internals. The ws/wss channel uses the adapter view for reads and
  writes; the public `Channel` reads stay message-level while its writes use the
  view, and mixing the adapter's two read surfaces is unsupported because the
  view's retained suffix is not drained by `recv`/`recv?`.
  Local dispatch runs as compiled `async def` machines, and the outer retry
  loop consumes the typed `PinnedBodyExit` `.done`/`.lost` outcomes and re-dials
  per episode, with no hand-built writer child or custom owner-route awaitable
  and no `Channel.connect` or `PinnedClient.transport` fallback.
  Pinned v0.36.0 `WebSocketLeanin` supplies write admission, close fencing and
  `Config.closeTimeout` plus the `Http.WebSocket.Session` core and W3's
  additive client surface; the adapter adopts the one-mailbox write path and
  mapped Config knobs, orders close stop-read → await settlement → close, and
  does not adopt `Socket.readView?`/`readWithView?` delegation or
  `Client.startPump`. WS2's
  exact Upgrade wording derives from the pinned `wrongStatus` message, the
  view-level `StreamError` has no cleanup-cause constructor,
  close-after-local-close TLS truncation is treated as peer-terminated release,
  and an observed peer Close or abrupt view end is ordinary end of stream for
  NATS reconnect while malformed frames stay protocol failures.
  None of that is in the core, which has no
  socket, timer or retry loop. Its `tls://` route runs over
  `Tls.Stream.transport` and is verified by the package's own `Tls.lean` over
  the directly required `sc_tls` v0.9.0 session's OpenSSL bridge, while
  `wss://` is verified inside `WebSocketLeanin`'s `TransportLeanin` over that
  same `sc_tls` v0.9.0 session with the endpoint's `caFile`, client
  certificate/key pair and `tlsServerName` override mapped into
  `TransportLeanin.Config`; `Tls.startOn` and `Tls.readPrefaceOn` accept any
  `LeanIn.Net.Transport` handle, while `Tls.start`, `Tls.readPreface` and
  `Tls.readPrefaceUntil` stay `PinnedClient` wrappers. The package supplies the
  carrier and adds no second protocol or service model. Its client handle's
  bounded `Client.collect` (with `Connection.Internal.collect` forwarding to
  the worker engine) publishes one request with a `COLLECT.<inboxId>.<counter>`
  reply inbox and collects replies until the deadline or an empty-payload
  terminator, withdrawing the inbox on every path. Its five service entry
  points — `Nats.Transport.LeanIn.Service.start`, `startWildcard`,
  `startMachine`, `startQueueGroup` and `startMachineQueueGroup` — take a
  `Service` handle created by `Connection.service` and register durable
  subscriptions on that handle's worker connection over all four carriers —
  `tcp`, `tls`, `ws` and `wss`; they
  dial no connection, start no per-responder executor or carrier loop, and
  create no handler pool. A Service handle's `subscriptionOptions` and
  `queueGroup` defaults apply to registration (an explicit route group wins),
  its internal `Client` handle is exposed through `Service.client` and
  `Responder.client`, the internal client's subject prefix prefixes route
  subjects (including wildcard patterns) and admission matches the prefixed
  pattern against the prefixed delivered subject, queued `respondWithPublish`
  publications merge the client defaults' headers and apply the subject prefix,
  and `Service.drain`/`Service.close` release only that service's
  registrations, in-flight work and route fault queues (closing each fault
  queue after its fence) while the connection keeps serving. Route state and
  handler execution run on the connection's worker as non-blocking tasks, one
  in-flight delivery per subscription in subscription order, and an ordered
  publication batch writes queued publications before the core completion
  transition and the answer only while its accepted entry stays live: a
  `Service.close` or connection end that retires the entry first suppresses its
  remaining queued publications without a publication fault and writes no
  answer.
  All four carriers — `tcp`, `tls`, `ws` and `wss` — are served on that worker
  connection through the per-worker connection engine and its socket view.
  Per-worker topology: queue-group registrations share one NATS queue group and
  the server picks one worker per message, separate no-group or wildcard
  registrations receive every message (fan-out), an ordered or stateful service
  stays on one worker's connection, and a stopped worker closes its connection
  while the remaining workers keep serving. `startWildcard` has no queue-group
  parameter. The worker connection engine stores each worker's live connection
  in a program-owned table keyed by the calling step's worker lane
  (through the public machine-awaitable `Task.Async.currentOwnerLane?`
  accessor over `Ctx.currentOwnerLane?`);
  `ConnectionError.workerUnbound`, `wrongWorker`, `connectionExists` and
  `handleClosed` refuse an unbound context, an off-worker handle, a second live
  start and an operation on a closed client or service handle; the dispatch
  facade carries `Error.workerUnbound` and `Error.wrongWorker` and maps a second
  live start to `Error.connect` carrying the connection-exists message.
  `cleanupFailed` wraps a primary setup failure
  with the cleanup failures collected after it. `PullSubscription.take`/`ack` are
  `Task.EAsync Error` operations bound to the worker lane. The public bounded
  `Handoff` primitive is retained, while `Episode` and `PullSubscription` are a
  facade over the worker connection engine; the single-owner dispatch engine,
  per-home `ExternalWorker`/`ParkedLane` homes, return channel and
  per-responder dedicated loop are retired, as are the hand-built writer child
  and custom owner-route awaitable (`bridgeWriter`, `WriterQueue`,
  `BridgeCommand`, `ownerIO`, `PinnedConn.awaitLeaf`), and the former
  `Episode.takeWorkerCleanupFaults` accessor and bound-worker cleanup fixture
  are not part of the surface. Selector evidence: the client driver's
  `connection-handle` and `client-handle` selectors and the service driver's
  `service-handle` selector run in the default gate loops; the service driver's
  `service` (51), `machine` (13), `drain` (27), `failure` (25), `wildcard`
  (9), `overlap` (9), `service-handle`, `tls`, `c2`, `service-without-hp4`,
  `wconn`, `topology`, `handler-publish` (7), `handler-await` (10) and
  `handler-http` (9); the dispatch driver's `ar` (6), `ha` (5), `hc` (2), `hb` (3),
  `hw` (4), `hf` (5), `hq` (4), `hd` (3) and `ec` (4) default selectors
  (selector counts are PASS rows, relations plus the result row) plus
  the focused `hoff`, `shared`, `worker-source`, `pull-worker`, `hoff-owner`,
  `hoff-destroy`, `pull-close`, `return-queued`, `compiled-loop` and
  `compiled-local` selectors. `compiled-loop` evaluates ten relations over the
  elaborated `NatsTransport.LeanIn.Dispatch` module environment — its constant
  table, declaration kinds, types and expression terms — rather than source
  text: the compiled `async def` families' entry, `.St`, `.step` and `.run` for
  both the `PinnedConn`-carried `connectionBody`/`connectionReader` pair and the
  non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` pair with
  `DispatchRoute` types, `runEpisode`'s `Task.Async.spawn`/`DispatchRoute.capture`
  form and absence of a `Runtime.connectPinned` body for `wsConnectionBody`,
  pinned `recvAsync`/`sendAsync` awaits, `setupWebSocketChannel`'s adapter-config
  anchor, the typed `PinnedBodyExit` exit, carrier and TLS links, retired absence
  and detector controls; `compiled-local` evaluates eight relations over
  `Dispatch.lean` source: the compiled local-dispatch machines and their call
  bindings, the retired owner-path CPS partial definitions' absence, the
  compiled ws/wss owner/reader/setup anchors, the old bridge setup's absence from
  `setupEpisodeChannel`, and retained controls. Queue-group
  distribution is pinned by `hq`, fault scoping by `hf`, end-to-end
  per-subscription ordering by `hd`, one connection per worker by `wconn`,
  service topology by `topology`, and worker-bound pull take/ack refusal by
  `pull-worker`; the former `hoff-source` and `cleanup-fault` selectors are not
  part of the driver. The focused selectors are available by name; the default
  gate keeps the nine default dispatch selectors unchanged and adds
  `connection-handle`, `client-handle` and `service-handle` to the client and
  service loops. Handler publishing on the IO
  `start` and `startQueueGroup` routes is covered by
  `packages/transport-leanin/tests/L4-service.contract.md`; the compiled
  machine's `Capability.publish`, `Capability.request` and
  `Capability.httpSend` capabilities are covered by the focused
  `handler-publish`, `handler-await` and `handler-http` selectors and C14–C16
  in `packages/transport-leanin/tests/L4-machine-handler.contract.md`; the client
  driver's focused `worker-local`, `worker-reconnect` and `worker-carriers`
  selectors pin the worker identity, per-worker reconnect and the worker's own
  `tls://`/`wss://` carriers. Its JetStream adapter/runtime are in the tree
  over the core session models. The standalone cluster driver's `cluster`
  selector (CD1–CD5) runs in the slow set and covers the pool and current server
  from `INFO.connect_urls`, a live two-node failover with subscription delivery,
  multi-seed order, later-`INFO` pool update and caller close/drain no failover
  (`packages/transport-leanin/tests/L8-client-cluster-failover.contract.md`); its
  focused `cluster cd1`–`cluster cd5` selectors run one scenario each.
- **Reconnect and replay's runtime.** The core supplies the model, not the loop: the
  machine retains the subscription table, outbound policy and the advertised
  `connect_urls` list as state (`Nats/Connection.lean:346-377`), and the client
  session supplies the loss,
  offline-command and replay operations the carrier clients perform — `onLoss` resets the
  connection-local state and reports `.reconnect`, `publishWhileReconnecting` and
  `requestWhileReconnecting` admit an offline command at the pending threshold or refuse
  it, and `replayOnRecovery` with `resendFlushesOnRecovery` orders the retained
  interests, the buffered publications and the queued flushes. `Nats.Client.Recovery`
  states the retry, wait, pending-writer and replay-order decisions. What the core does
  not contain is the runtime: no socket, timer, carrier write or retry loop, and the
  buffered bytes themselves live in the transport that will carry them.
- **Cluster pool maintenance and failover.** The core parses `INFO.connect_urls`
  into `Nats.Info.Info.connectUrls : Option (List String)` (`Nats/Info.lean:391`)
  and carries the latest list in `Nats.Connection.State.connectUrls`
  (`Nats/Connection.lean:377`, set by `handshake` and `update` and cleared by
  `disconnect`); `Nats.Cluster` supplies the pure address parsing, ordered `Pool`
  and `nextAfter` selection, and the core never dials or follows an advertised
  address. The core holds no theorem or new axiom over these values: the parser
  and pool are covered by pure checks in `NatsTest/Info.lean`,
  `NatsTest/Connection.lean` and `NatsTest/Cluster.lean`. The LeanIn transport
  owns the runtime: `Connection.Config.seeds`
  (`packages/transport-leanin/NatsTransport/LeanIn/Connection.lean:267`), the
  lane-free `Connection.serverPool` (`:395`) and `Connection.currentEndpoint?`
  (`:404`), pool observation from the greeting, every later/async `INFO` and a
  replacement greeting, selection of the next known server on initial retry, an
  established loss and a failed replacement attempt under the unchanged
  `Nats.Client.Recovery` policy, and terminal caller `close`/`drain` with no
  failover. Advertised `connect_urls` are client TCP listener addresses and
  `ws_connect_urls` is not parsed, so a `ws`/`wss` route that dials an advertised
  address may fail behind a ws/wss-only ingress or a distinct WS port and fall
  through the pool and seeds. The live contracts CD1–CD5
  (`packages/transport-leanin/tests/L8-client-cluster-failover.contract.md`,
  `cluster` selector over a two-node `nats-server` 2.15.3 cluster and controlled
  loopback peers, `tcp` only) are the boundary evidence; `scripts/check.sh:94`
  builds the standalone cluster driver and `scripts/check.sh:404` runs its
  `cluster` selector in the slow block.
- **Request/reply through a connection.** The `Nats.Connection` caller commands are
  exactly `publish`, `subscribe`, `unsubscribe`, `flush` and `close`
  (`Nats/Connection.lean:798-923`). A request is a pure model instance above the
  connection (`Nats/Client/Request.lean`), matched by its exact inbox or its sid. `CONNECT`
  advertises `no_responders` whenever the server announced headers (`:23-29`,
  `:252-258`), so a request to a subject nobody subscribes to settles as
  `noResponders` on the server's status-503 header, while a request a live
  subscriber receives but does not answer settles as `timeout`. The checks observe
  both outcomes against a real server.
- **TLS.** An `INFO` requiring TLS ends the connection with a cause only when the
  carrier established no verified TLS (`Nats.Connection.tlsDemandUnmet`,
  `Nats/Connection.lean:437`); a verified `wss://` or direct `tls://` carrier answers
  the same greeting, and `CONNECT` then declares `tls_required:true`. A plaintext
  carrier declares `tls_required:false`, and the core itself holds no certificate, key
  or cipher. A plaintext carrier whose greeting sets `tls_required` is refused
  as `ConnectionError.handshake .tlsRequired` with no `CONNECT` written; the
  `tls-required` selector (C23) keeps that refusal live. The LeanIn `tls://`
  route uses the package's own `Tls.lean` over the directly required `sc_tls`
  v0.9.0 session's OpenSSL bridge, and `wss://` uses `WebSocketLeanin`'s
  `TransportLeanin` over that same `sc_tls` v0.9.0 session, mapping the
  endpoint's `caFile`, `clientCertFile`/`clientKeyFile` and `tlsServerName`
  override into `TransportLeanin.Config`. Both secure routes validate `Tls.Config` before
  any connection or TLS byte (typed refusals for `insecureSkipVerify := true`, an
  unpaired client certificate/key and an invalid `serverName`), verify the
  effective server name (`serverName` when set, otherwise the endpoint host),
  present a configured client certificate/key pair for mTLS, and read the
  certificate, key and CA files per new session; verification is mandatory
  because pinned `sc_tls` v0.9.0 exposes no verification-off hook (sc-tls-lean
  #26), and `Tls.Facts.verified` is derived from mandatory-verification
  handshake completion rather than an independently observed flag (sc-tls-lean
  #27). Trust, chain and host-name decisions are OpenSSL's, so no theorem here
  covers them. The LeanIn channel contracts observed on the current pin are
  `tls1`–`tls8`, `tls-mtls`, `tls-server-name`, `tls-insecure-refused`,
  `tls-facts`, `tls-reload`, `ws1`, `ws2`, `ws4`, `ws18`–`ws25`, `wss1`–`wss3`,
  `wss-server-name`, `wss-mtls` and `wsf`; the client `tls`/`wss` selectors
  include the ported TLS2/3/5/8/9 relations and the new `tls-required` (C23),
  `connection-tls-facts` (C24), `client-tls-config` (C25) and
  `client-wss-config` (C26) selectors, and the service driver has its `tls`
  selector. Channel WSS2 (C11) passes with the exact refusal `the server's
  certificate chain did not verify`; the untrusted connection receives no
  Upgrade. The direct route's startup boundary is the LeanIn endpoint: the
  server's first plaintext `INFO` is read and bounded on the raw socket, that
  same socket is upgraded to TLS and verified, and only then is `CONNECT` sent
  over the stream. Nothing here proves a server sends `INFO` before its TLS
  handshake, or that a peer's certificate was valid; the LeanIn TLS contracts
  observe that sequence against loopback `nats-server` 2.15.3 listeners and
  test-controlled peers.
- **Cryptography and authentication happening.** `Nats.Auth` assembles the `CONNECT`
  fields and encodes a user public NKey; it does not verify a JWT signature, derive a
  key from a seed, or sign anything. `packages/auth-nkey` supplies the OpenSSL Ed25519
  signer and the seed-only NKey, seeded JWT and bearer JWT credentials; `sig` is
  whatever the injected signer returns for a seeded or NKey credential, while a bearer
  JWT sends none and needs no signer. A signing credential with no signer refuses rather
  than send an empty signature (`Nats/Connection.lean:316-333`).
- **A dedicated adapter-package broker contract.** The JetStream
  layer under `Nats/JetStream/`
  holds the checked API root `Nats.JetStream.ApiPrefix` (default `$JS.API`,
  `ofDomain?` `$JS.<domain>.API` for one subject token with reserved server names
  left to the server, `ofPrefix?` any dotted-token imported/remapped root; every
  leaf subject/request builder takes an optional trailing `ApiPrefix`), the
  stream and consumer configuration values (including the stream's
  mirror/sources, republish, subject transforms, direct-access flags, metadata,
  placement and compression; the consumer's backoff, filter subjects, batch
  bound, flow-control flag, idle heartbeat, `pause_until`, priority groups,
  priority policy and pinned-client timeout; and the eight closed policy value
  sets), the stream, consumer, message and account administration subjects,
  request bodies and typed responses — including stream purge and consumer pause
  with `ConsumerInfo`'s optional `paused`/`pause_remaining` fields and typed
  `priority_groups` entries, `STREAM.MSG.DELETE`, and the
  `$JS.API.INFO` account-info exchange (2.15.3 has no `$JS.API.ACCOUNT.INFO` or
  `$JS.API.ACCOUNT.LIMITS` subject), the stream snapshot and restore exchanges —
  `StreamSubject.snapshot?`/`restore?`, `SnapshotRequest`/`RestoreRequest`,
  `SnapshotResult`/`RestoreResult` and `StreamState.empty`/`toJson` — the
  direct-get request subject,
  selector/body and raw response decoder, the
  acknowledgement subject parser and acknowledgement bodies, the shared
  `Nats.JetStream.Ttl` encoder, the publish acknowledgement, the consumer's
  acknowledgement-pending bookkeeping, the pure
  delivery engine, the pure submit model (classification, retry and typed
  `Nats-TTL` publish headers), the pull request with its typed
  statuses, the receive machine that counts one batch, and the message-get,
  key-value and object-store models — the object store's `Chunk` leaf adds the
  streaming chunk framer, incremental SHA-256 and per-chunk digest, and its
  `Transfer` leaf adds the `Source`/`Sink` seam and the pure upload-record,
  resume-selection and chunk-info rules. The runtime modules `Runtime/Push.lean`,
  `Flow.lean` and `Pull.lean` are transport-neutral IO loops over caller-supplied
  operations; they name no concrete transport, and `Nats.lean` does not import
  them. The four clients — `Kv.Client`, `Object.Client`, `Admin.Client` and
  `Snapshot.Client` — sequence an operation into caller-supplied callbacks and
  import no transport;
  the KV client covers the bucket lifecycle and status, per-entry TTL writes,
  wildcard pattern watches, bucket purge, key existence and key revisions beside
  enumeration and history; the object client's `Broker` seam is a request, a
  publish, an acknowledged `publishAck` and a bounded `pullBatch` (with its
  streaming `Source`/`Sink` callbacks beside it); the
  administration client's `Host` is one bounded request/reply exchange per
  request, with a listing's pages
  aggregated from the server-reported `offset + limit`, and its operation subjects,
  bodies, response mappings and error separation are checked in the group over a
  deterministic fake `Host`, with its live outcomes carried by the example
  contracts; and the snapshot/restore client's `Host` is a bounded request/reply
  exchange, a publish and a subscribe returning a `Subscription` with a bounded
  `nextWithin` and an `unsubscribe`, with its request, acknowledgement, restore,
  bounded-receive, error-separation and exactly-once-release paths checked over a
  deterministic fake `Snapshot.Host` and its live outcomes carried by AD19–AD22.
  A host must size a snapshot delivery subscription to at least
  `Snapshot.maxSubscriptionCapacity` (`32769` messages: on nats-server v2.15.3
  `chunk_size` is clamped to 1 KiB..1 MiB and `window_size` to 1 KiB..32 MiB,
  `maxInflight = wndSize / chunk_size ≤ 32768`, and the server sends at most
  `maxInflight` data chunks including a reply-less trailing partial chunk on a
  slot plus the terminal message without a slot), or otherwise guarantee no
  drop; the example LeanIn host sizes each snapshot subscription to it.
  Each of the four clients carries `apiPrefix : ApiPrefix := .default`
  (the object client's `create` takes that trailing parameter), and the LeanIn
  `Client.Config` carries the same field for `Client.fetch`; configured prefixes
  change only JetStream API/fetch request subjects, while KV `$KV...`/object
  `$O...` data subjects, payloads, headers, acknowledgement handling and
  server-returned snapshot ack/restore-deliver subjects stay unchanged. The
  snapshot/restore client and its example adapter add no change to
  `packages/transport-leanin`: the bounded receive runs on the example bridge's
  existing subscription runtime. The runtime's checks drive scripted operations and fakes rather
  than a broker, and no theorem establishes its IO completion or settlement;
  `Submit` has no theorem. No check in the group contacts a broker; the LeanIn
  package carries `Client.fetch`, `publishWithAck` and the submit adapter
  (`NatsTransport/LeanIn/JetStream.lean`) that compiles and drives the pure
  `Submit` model, including an optional per-message `Nats-TTL` on
  `publishWithAck` and pre-exchange header validation in `submit`. The adapter
  is unadvertised. Its public boundary is covered by
  its own dedicated broker and peer contract,
  `packages/transport-leanin/tests/L6-jetstream-submit.contract.md`, nine contracts
  against a loopback `nats-server` 2.15.3 and controlled peers, and its optional
  TTL path is exercised by AD17; its `submit` path
  is also exercised by JS1–JS3 through `JetStreamServiceCaller` under the
  service's local `nats-server` v2.15.3 scenarios — service-composition coverage,
  not a dedicated adapter-package broker contract — and Flow has no broker
  contract for its external control signal. The
  LeanIn package also carries a runtime adapter
  (`NatsTransport/LeanIn/JetStreamRuntime.lean`): its public `Push`, `Flow` and
  `Pull` entrypoints run the core loops unchanged over a caller-owned runtime
  handle, blocking pool and client, and its boundary is covered by
  `packages/transport-leanin/tests/L6-jetstream-runtime.contract.md` —
  controlled loopback peers for Flow, Pull, Push and a nonblocking subscription
  read, plus one broker-backed Flow/Pull/Push run against a loopback
  `nats-server` 2.15.3 with JetStream that asserts its scripted
  result-before-settlement, fetch-binding, redelivery and acknowledgement-floor
  relations. It asserts no FlowControl reply and claims nothing for another
  version, a cluster, accounts or TLS. The
  JetStream
  exchanges observed in the
  tree are the example contracts: the echo example's three real-broker scenarios
  (the round trip, terminal malformed work, and a failed echo publication
  recovered by redelivery), the KV example's fourteen bucket contracts
  (KV1–KV14; KV14 with a domain-configured broker),
  the object example's fourteen contracts (JO1, JO3–JO11, JO13 and JO14 against a
  broker, with JO14 domain-configured; JO2 over a caller-supplied fake; JO12's
  three broker cases — missing-prefix refusal, stored-prefix-at-index-0 refusal
  with its index-1 control, and the untouched-prefix control — and its two
  fake-`Broker` cases — unsupported-response refusal and listed-prefix control;
  object resume over generic filtered `STREAM.INFO` and `STREAM.MSG.GET` since
  the observed server has no dedicated object-store resume endpoint), the
  administration example's twenty-two contracts (AD1–AD22: stream and consumer
  lifecycle, list and names, stream and consumer configuration breadth, direct
  get, message get and delete, stream purge by bounds and by subject filter,
  account info and limits, consumer pause/resume with structured consumer info,
  the consumer priority/pause configuration round trip AD15 with typed broker
  refusals, the typed priority-group info state AD16, the general-publish
  `Nats-TTL` expiry, `max_age` and refusal observations AD17, stream subject
  transforms with live transformed storage AD18, the multi-chunk snapshot and
  restore round trip AD19, the typed snapshot/restore errors and subscription
  release AD20, the domain-configured snapshot/restore prefix with
  verbatim server-returned chunk subjects AD21, the default-window snapshot
  in-flight delivery and bounded-read scenario AD22, the domain-configured round
  trip AD13 and the static explicit-accounts mapped/imported prefix AD14 — no
  operator-plane, JWT or resolver management is claimed), the service example's
  five command-line scenarios (JS1 push
  completion and acknowledgement, JS2 pull bounded window, JS3 failed-handler
  redelivery, JS4 pull failure exit, JS5 domain-configured service setup and
  push/pull fetch route) and four binding scenarios (JSB3 grouped non-explicit
  refusals, JSB4 ungrouped push `.none` dispatch and pull `.none` refusal, JSB5
  ungrouped push `.all` cumulative order and refusals, JSB6 `.working` exposure
  and refusal), the queue example's JQ1 (a grouped explicit-acknowledgement
  consumer on the direct `Push.run` route; grouped non-explicit policies are
  refused typed before transport by the binding and `Push.run`), the push-window
  example's PW1 (live order, omitted default and zero window) and PW1-CAP (the
  finite cap over a caller-supplied fake), the service-micro example's SM1–SM17
  (SM1–SM4, SM7 and SM10–SM16 against a broker; SM5, SM6, SM8, SM9 and SM17
  configuration-only, with SM17 the typed parser), and the dead-letter example's
  JDP1–JDP4 (selectors `duplicate`,
  `dead-letter`, `eviction` and `policy-boundary`; JDP1 is sequential dedupe, so
  concurrent same-key deliveries are a documented boundary), against a local
  `nats-server` v2.15.3; JO2 is not a broker observation, and JS4 kills its
  broker with `SIGKILL`. A domain-configured server also accepts `$JS.API` on its
  default account, so the domain contracts bind the configured connection's
  traced wire subjects and pair them with same-run default-prefix controls; the
  explicit-accounts prefix case uses static configuration only (no operator,
  JWT or resolver plane), and the observed domain pull/push acknowledgement
  replies parsed as the 9-token v1 `$JS.ACK...` form, so no domain-token
  acknowledgement shape is claimed. JSB1 and JSB2 are focused library-caller
  scenarios of the binding and the grouped and bounded push window; they are
  not gate steps, while JSB3–JSB6 and JDP4 are gate steps.
  The `INFO` reader
  does parse the `jetstream` flag (`Nats/Info.lean:386,474`), but neither
  `Nats.Connection`, the client model nor the JetStream value and model modules
  read it. The core supplies the JetStream models and the transport-neutral
  `Push`, `Flow` and `Pull` loops; the LeanIn package supplies the `Submit`
  adapter. JS1–JS3 exercise that adapter only through `JetStreamServiceCaller`
  service composition against a local `nats-server` v2.15.3, not as a dedicated
  adapter-package broker contract. The scripted runtime checks are not broker
  contracts, and Flow's external control signal also lacks one. Reasoning about
  JetStream delivery remains conditional, and the value and model modules run no
  exchange of their own.
- **NATS 2.11 JetStream features.** Consumer priority groups and stream subject
  transforms are modeled. `ConsumerConfig` carries `priority_groups`,
  `priority_policy` (`none`, `overflow`, `pinned_client`, `prioritized`) and
  `priority_timeout`, and `ConsumerInfo` carries typed `priority_groups` entries
  (`PriorityGroupState`); consumer pause is modelled through the
  `$JS.API.CONSUMER.PAUSE` exchange (`Admin.Client.pauseConsumer`/`resumeConsumer`),
  the `paused`/`pause_remaining` fields on `ConsumerInfo`, and the configuration's
  own `pause_until` member. `StreamConfig` carries `subject_transform` and
  `StreamSource` carries `subject_transforms`, passed through create, info and
  update; `Admin.Client` still has no separate update-consumer operation.
  Per-message TTL is modelled by the shared `Nats.JetStream.Ttl` encoder (a
  one-second minimum): the KV bucket's `allowMsgTtl` create flag maps to the
  shared stream `allow_msg_ttl` member and KV writes carry the optional
  `Nats-TTL` header; the general publish path carries a typed optional TTL
  through `Submit.publishHeaders?`, `Submission.ttlNs` and the LeanIn
  `publishWithAck`/`submit` adapter, with sub-second values refused before
  publishing and the server applying `allow_msg_ttl` and `max_age`. The typed
  option carries a positive duration of at least one second; the server's
  raw-header `never` sentinel stays a wire fact, not a modeled option. Direct get
  (`$JS.API.DIRECT.GET.<stream>`) is modeled by `Nats.JetStream.Api.Direct` as a
  pure request subject, selector/body and raw response decoder with typed
  success/missing/bad-request/end-of-batch/status outcomes; it adds no
  administration client operation, and the server's alternate subject-suffix form
  plus its `max_bytes`, `start_time`, `multi_last`, `up_to_seq`, `up_to_time` and
  `no_hdr` request members stay unmodeled (2.15.3 has no `no_wait` member). The
  request/reply `STREAM.MSG.GET` that `Object.Client` uses to read metadata and
  chunks (in `get`, `getToSink`, `resumeUpload` and `info`;
  `Nats/JetStream/Object/Client.lean:1039`, `:1091`, `:1269`, `:1364`) is unchanged;
  `Admin.Client.getMessage` wraps the same leaf, and `Api.Msg`/`Admin.Client.deleteMessage`
  model `STREAM.MSG.DELETE`. `wss://` and TLS
  work is tracked outside this completion phase. No event rate is measured
  anywhere in this tree.
- **Leafnode.** The leafnode protocol is a server-to-server link, not a client
  transport, so it is not on the client's route at all (`README.md`, "Roadmap";
  `docs/architecture.md`, "Phases").
- **A carrier for a responder's effects in the model.** `Nats.Service.Session` returns
  `publish` and `closed` effects and carries no transport of its own
  (`Nats/Service/Session.lean:187`). The core's `Nats.Service.Runtime` takes an explicit
  operations record and carries those effects to whatever client it is given
  (`Nats/Service/Runtime.lean:87-103,433-459`); the socket itself belongs to the transport
  package. No theorem here says a request arrived or a response left the process. The
  LeanIn package's service runtime and machine handlers are in the tree and its
  service and machine selectors run in `scripts/check.sh`, but this map's limit
  still applies to that carrier: no theorem here covers a service route over it.
- **A completion from a clock or a server.** A `complete` is an input naming a request
  id, so the service session has no timer and no scheduler; the request id in an effect
  is local correlation metadata rather than a wire field, and routing is exact-key only,
  with no wildcard matching and no server-side subscription
  (`Nats/Service/Session.lean:1-36`, `:165-190`).

The phases that own these are phase 2b (the carrier boundary in
`packages/transport-leanin`, whose client retries an established loss and
replays retained state), phase 3 (the auth packages with the real signer and the
observed server modes) and phase 4 (`packages/transport-leanin` carries all four
schemes over LeanIn v0.36.0's pinned TCP carrier
(`02b5feb520ee03e2a33eef7cb38591c84be6e70a`, its core inherited as the
`leanin-core` path package under `.lake/packages/leanin/leanin-core`; additive
public API with no public API change to existing run/spawn/spawnAwait
signatures and no new classifier, effect-verb or awaitability row; #334 adds
`Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned`
computations with lexical restore, entry seeding from firing `Task.Ctx.local`,
propagation through `Pinned` ops/derived contexts, compiled/hand-written
`Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
installation via `withLocal`; existing `Pinned` signatures/awaitability
unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this
repository does not call `Pinned.local`/`withLocal` and needs no source
adaptation), with
sc-http-lean v0.36.0's `WebSocketLeanin` connection layer
(`packages/websocket-leanin` over `packages/transport-leanin`, pinned at rev
`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, annotated tag object
`2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` read-back `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified`
`1798588924`; with #248's `tlsServerName` server-name override adopted here as
the `Tls.Config.serverName` mapping, URL authority, Upgrade `Host` and resolver
input staying the endpoint host with no resolver mapping) and the package's
own `Tls.lean` over the directly required `sc_tls` v0.9.0 session's OpenSSL
bridge (`d6496a88f9a08288b9fb418a40144095175deb86`) for direct `tls://` (with
`wss://` verified by `TransportLeanin` over that same `sc_tls` v0.9.0 session,
which remains unchanged); both pin moves are compile-cone source-compatible
and leave the client API unchanged; sc-http-lean v0.36.0 moves the pin
compile-cone source-compatible with no compatibility shim, no production source
adaptation and no nats-relevant API change (sc_tls v0.9.0 unchanged); it
carries the earlier HTTP-client/H2 and W3/adapter surfaces and adds #260's
server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261's
client `CallOptions`/parenting/lifecycle token/destination-role redaction, and
#262's unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
client-facade surfaces not adopted here (no feature adoption). It carries
#251 end-to-end HTTP/3 client
benchmark (loopback-only), #252 explicit client protocol policy (auto
negotiation never selects or probes H3; H3 opt-in), #254 `TransportQuic`
congestion-write retry and congestion-refusal retry, and fixes #253
`TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here);
its carried HTTP-client/H2 surface is `Http.H2.ReceiveWindowSettings`/
`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming,
the async shared-Executor helpers `Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed
`Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; available
and not adopted, deferred migrations:
H2 non-retaining client streaming (#240, `TransportLeanin` client streaming with
`retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241),
server-side TLS (#238, `packages/http-server-leanin`), the H1 streaming-sink
`Expect: 100-continue` policy (#242, `packages/http-server-leanin`), standalone
HTTP/3 (#249, `packages/transport-quic`) and `Tls.Server`;
the LeanIn client retries an
established loss and replays retained state through the shared
`Nats.Client.Recovery` decisions, while client-certificate authentication (mTLS)
is in the tree through the package's `Tls.Config` client identity pair and its
loopback contracts, not beyond them)
(`docs/architecture.md`, "Phases").
- **A system-plane broker or operator implementation.** `Nats/Sys/` supplies
  the transport-neutral client and typed models for nats-server v2.15.3's
  system-account request/reply plane; it does not implement the server's
  handlers, mint or sign a JWT, manage an operator, account or resolver store,
  or subscribe to advisory events (`$SYS.ACCOUNT.*.CONNECT`/`DISCONNECT` or
  similar). `CLAIMS.DELETE` accepts a caller-supplied signed generic JWT and
  mints none; the example fixture generates operator and account material with
  `nats auth` under a temporary directory and removes it. The SP5–SP9 live
  scenarios and contract documents record the observed nats-server v2.15.3
  behavior and the live/pure-only split, including the empty-`Connz`
  `connections: null` refusal, the valid-absent-key lookup requirement and the
  direct targeted user-info empty-identity behavior; no theorem covers the
  system-plane modules.

## 5. What no theorem here says

A theorem in these bundles quantifies over this repository's values: bytes, states,
effects. None of them says that a server accepts a command, that a publish arrives, that
a subscription receives a message, or that a broker behaves as documented. A scripted
check establishes what the client emits for the bytes it was given, not what a server
does with them. The service results are in the same position: they say the session's
effect list and state are what each statement names, not that a transport carried a
response or that a broker delivered a request. The JetStream results say the pure
transition's pending list, settlement rule, floor advance and retained batch are what
each statement names, not that a server redelivered a message, accepted an
acknowledgement, agreed with a pending count, or sent no more messages than a batch
requested. `Submit` has no theorem, and none of the runtime checks says an operation
completed or a settlement reached a server.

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
transport package's broker checks are observations of one server build and
configuration — delivery, request/reply, flush, drain and close against
`nats-server v2.15.3` — and not guarantees, and the examples' JetStream contract
runs are observations of that build and its temporary store. Their TLS
contracts add chain and name refusals, a bounded handshake, a typed stream
failure, mTLS acceptance/refusal, server-name overrides, the refused insecure
switch, negotiated facts, the `tls_required` plaintext refusal and per-session
reload against that build, test-controlled loopback peers (including an
`sc_tls` `Tls.Server` mTLS peer and a counting listener for pre-dial refusals)
and fixture certificates; none of them says anything about another server
version, a proxy or a trust store.

No theorem in this repository bridges to a LeanIn axiom or states a LeanIn model
result: the core package declares no LeanIn dependency, `Nats` and `NatsTest`
import no LeanIn module, and the transport package's two private helper
theorems state lookup and membership facts over this repository's handler lists;
by inspection their statements and proofs mention no LeanIn declaration. They
are not in the gate, so this is a source-level observation rather than an axiom
audit. The transport package builds on LeanIn pinned at `v0.36.0`
(`02b5feb520ee03e2a33eef7cb38591c84be6e70a`;
`packages/transport-leanin/lakefile.lean:67`), and the four audited LeanIn model
modules — `Cancel`, `Cell`, `OwnerLifetime` and `Ordering`, 128 source theorems
checked by LeanIn's own explicit, compile-failing audit
(`LeanIn/Test/AxiomAudit.lean:39-40,81-211`; `LeanIn/Test/axiom-audit.sh`) — are
LeanIn's evidence, not ours. `Pool.Consistent` with its step laws, along with
the `Multi` obligations, are outside that audit. The `#print axioms` lines in the
pool and `Multi` model files are LeanIn's own printed reports, not the
kernel-record `Lean.collectAxioms` check this repository's core gate uses
(`Nats/Connection/Invariants.lean:65`); the pool block
(`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves`, so this page claims
no axiom reading for that law, and the `Multi` obligations' lines are
`LeanIn/Model/Multi.lean:1834-1836`. D30 records the three obligations' printed
`#print axioms` lines as exactly `[propext, Quot.sound]` (LeanIn's
`docs/decisions.md:524`), and this repository does not import the audit module,
run its wrapper, or re-check those lines. The multi-carrier pool→executor
composition over LeanIn's P worker carriers (not the transport's four carriers
`tcp`, `tls`, `ws` and `wss`) is LeanIn's named assumption D30, argued rather
than proved and tracked at upstream `scidonia/leanin#114` (LeanIn's
`docs/decisions.md:520-530`), and `Nats/JetStream/Runtime/Flow.lean`'s liveness
bound in this tree is a runtime heartbeat-stall deadline
(`:105-113,194-197`). Our transport contracts observe runtime behaviour against the
pinned sources and a broker build; they do not prove executor liveness or a
model-to-runtime composition.

## 6. Re-deriving this page

- Counts come from source: the connection gate's thirteen lists
  (`Nats/Connection/Invariants.lean:85-219`) name 82 theorems, the client gate's nine
  blocks (`Nats/Client/Invariants.lean:24-94`) name 38, the service gate's 38 blocks
  (`Nats/Service/Invariants.lean:17-281`) name 38, and the JetStream gate's one block
  (`Nats/JetStream/Invariants.lean:21-27`) names 6 — 164 unique names in total, from
  the four files' `#assert_core_axioms` registrations rather than a build-output
  summary; the delivery theorem is registered a second time beside its model
  (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so the four-file count names
  it once while a build reports it twice. The
  check counts are the registered checks under `NatsTest/`: 31 wire, 32 `INFO`,
  66 credentials, 87 machine, 13 cluster, 65 client-model, 28 recovery, 355
  JetStream, 2 JWT handshake, 22 service and 115 system-plane, totaling 816
  across eleven groups (the 115 split 23 shared, 44 server monitoring, 28
  account monitoring and 20 control/claims/user)
  (`nix develop -c lake build nats-test`, then `nix develop -c
  .lake/build/bin/nats-test` prints one line per check); the
  JetStream subtotal of 355 is the number the twenty-four run modules under
  `NatsTest/JetStream/` register (twenty-five imports including the compile-only
  `Umbrellas`) — `ApiPrefix` contributes 19 and the original eleven contribute 21,
  19, 14, 23, 17, 12, 13, 7, 6, 21 and 15, `SnapshotApi` and `SnapshotClient`
  contribute 16 and 21, `Msg`, `Account`, `Admin`, `Direct`, `Delivery`,
  `Submit`, `RuntimePush`, `RuntimeFlow` and `RuntimePull` contribute 7, 8, 28,
  7, 14, 7, 14, 11 and 19, and `Service` contributes 16 —
  and it matches the contiguous JetStream block of that run's output.
- Rows in section 3 are re-checked by searching for the identifier's declaration and for
  an `example` beside it; a new witness would make a row stale.
- The 164 is a source count, not a build-output summary. A registration is one name
  line at one indent inside a `#assert_core_axioms` block, so the four gate files
  count with:

  ```bash
  sed -n '/^#assert_core_axioms/{:a;n;/^  [A-Za-z]/{p;ba}}' \
    Nats/Connection/Invariants.lean Nats/Client/Invariants.lean \
    Nats/Service/Invariants.lean Nats/JetStream/Invariants.lean | wc -l
  ```

  which prints `164` (82 + 38 + 38 + 6). The policy log's three results are
  registered in a fifth file,
  `Nats/JetStream/Service/Policy/Invariants.lean:165-168`, which the default
  build does not import; the four-file command above therefore still prints
  `164`, and the three are audited only when that module is built by name.
- The gate runs on `nix develop -c lake build`; the checks run on
  `nix develop -c .lake/build/bin/nats-test` (`AGENTS.md:5-11`).
