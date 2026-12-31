# Proof map

Each invariant identifier resolves here to the declaration that carries it, the module
it lives in, and whether a concrete witness instantiates it. The identifiers are the
ones `README.md` and `docs/architecture.md` cite; the declarations are the ones the
axiom gate audits.

Four outcomes are defined below; no identifier currently sits in the last two.

- **Gated** — the declaration is named in one of the gate's registrations, so
  `lake build` collects its complete axiom set and fails on anything outside the
  allowlist (see [The axiom gate](#the-axiom-gate-c20)).
- **Witness** — an `example` in the same source file instantiates the theorem's
  hypotheses with literal values. A witness is what shows a universal statement is not
  vacuous.
- **Deferred witness** — the theorem is proved and gated, but no concrete `example`
  instantiates it. The statement stands for every input it quantifies over; only its
  non-vacuity rests on the checks that exercise the same path.
- **Absent theorem** — no declaration is in the tree, so there is no gate record either.
  The identifier is an open support criterion, not a proved result.

`C1`–`C9` are behavioural requirements, with `C8` structural, and `C21`–`C25` are
documentation and suite-structure requirements; their evidence is the code and checks
in the [module map](modules.md), not theorems. `C10` is this directory. `C37`–`C72`
are the client model's; of those, `C37` (the pure boundary) and `C67` (the public name
surface) are behavioural or structural, and the rest resolve to declarations below. The
message-ownership results and the service results are not C-numbered; each resolves in
its own section below.

Current dependency pins: LeanIn v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (additive public API with no public API change to existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned` computations with lexical restore, entry seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive installation via `withLocal`; existing `Pinned` signatures/awaitability unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/`withLocal` and needs no source adaptation), sc-http-lean v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` read-back `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified` `1798588924`; compile-cone source-compatible with no compatibility shim, no production source adaptation, carries
the earlier HTTP-client/H2 and W3/adapter surfaces and adds #260 server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261 client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262 unified H1/h2c and TLS H1/H2 streaming-sink routes as opt-in/inert or client-facade surfaces not adopted here, no feature adoption; its carried additions are
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming, async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`, `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed `Error.streamProtocol`,
`Error.unprocessedFor?` and `StreamHandle.unprocessed?`, non-retaining HTTPS H2 body-source, mixed H2/H1 benchmark, package code adapted where hand-written
`runWithAbort` wrappers exist, and no nats-relevant API change, sc_tls v0.9.0 unchanged), and sc_tls v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86` (unchanged); both pin moves are compile-cone source-compatible. Carried earlier sc-http-lean releases add #251 end-to-end HTTP/3 client benchmark (loopback-only), #252 explicit client protocol policy (auto negotiation never selects or probes H3; H3 opt-in), #254 `TransportQuic` congestion-write retry and congestion-refusal retry, and fixes #253 `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here). Adopted: sc-http-lean #248 `tlsServerName`. Available and not adopted, deferred migrations: H2 non-retaining client streaming (#240, `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238, `packages/http-server-leanin`), H1 streaming-sink `Expect: 100-continue` policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249, `packages/transport-quic`) and sc_tls `Tls.Server`.

## Wire results (C11–C14, C32)

| id | declarations | witness |
| --- | --- | --- |
| C11 | `Wire.pub_encoding_accounts_for_payload` (`Nats/Connection/Invariants/Wire.lean:78`), `Wire.pub_payload_block` (`:85`) | 2 examples, `:96`, `:103` |
| C12 | `Wire.hpub_encoding_accounts_for_header_and_payload` (`:125`), `Wire.hpub_header_block` (`:140`), `Wire.hpub_payload_block` (`:153`) | 3 examples, `:132`, `:170`, `:183` |
| C13 | `Wire.lineEnd?_go_bound` (`:198`), `Wire.lineEnd?_read_bound` (`:214`), `Wire.crlfAt_read_bound` (`:221`), `Wire.takeBody_slice_bounds` (`:227`), `Wire.decode_header_slice_bound` (`:243`), `Wire.decode_body_slice_bounds` (`:251`), `Wire.hmsg_body_cuts_in_bounds` (`:262`) | 7 examples, `:548-581` |
| C14 | `Wire.msg_frame_no_reply_decodes` (`:786`), `Wire.msg_frame_with_reply_decodes` (`:819`), `Wire.hmsg_frame_no_reply_decodes` (`:859`), `Wire.hmsg_frame_with_reply_decodes` (`:910`), `Wire.ping_frame_decodes` (`:959`), `Wire.pong_frame_decodes` (`:973`), `Wire.ok_frame_decodes` (`:988`), `Wire.info_frame_decodes` (`:1006`), `Wire.err_frame_decodes` (`:1030`) | 9 examples, `:1056-1184` |
| C32 | `Wire.decode_success_strictly_consumes` (`:324`) | 1 example, `:1286` |
| the view decoder | `Wire.decodeSlice_refines_decode` (`:2701`), over `SliceShape` (`:2587`) | the composed statement; the per-shape results at `:1755-2700` are its parts |

Every one of those 22 C-numbered declarations is gated
(`Nats/Connection/Invariants.lean:85-108`), and the same block's 23rd name is
`Wire.decodeSlice_refines_decode`. C11 and C12 compare `encode` against the bundle's
own renderers, `renderPub` (`:73`) and `renderHpub` (`:120`), so the comparison is not
the encoder against itself. C14's
theorems take the header grammar as hypotheses — `HeaderShape` (`:637`) and `BodyLine`
(`:768`) — because the core library has no `String.splitOn` lemmas; the witnesses
discharge those hypotheses from literal frames, and the byte checks cover the same
shapes independently (`NatsTest/Wire.lean:97-211`).

The view decoder is the one the receive path runs. `SliceShape` names the same frame
shapes, and `decodeSlice_refines_decode` states that `decodeSlice` decodes each of
them to the same frame kind and leaves the same remaining bytes as the reference
`Nats.Wire.decode`. It belongs to the receive path rather than to the byte-level
decoder, which is why it carries no C identifier of its own.

## Machine results (C15–C19)

All declarations are in `Nats/Connection/Invariants/Machine.lean`. The 28 names in the
gate's machine block (`Nats/Connection/Invariants.lean:112-140`) cover these results
except the C19 refusal theorems listed in its row, which are not separately registered.

| id | declarations | witness |
| --- | --- | --- |
| C15 | `publish_body_within_limit` (`:412`), `publish_step_within_limit` (`:424`) | 2 examples, `:443`, `:453` |
| C16 | `complaint_fatal_terminal` (`:1844`), `err_step_noSend` (`:1852`), `terminal_no_send` (`:1979`), `fatal_err_no_later_send` (`:1995`), `feed_outcome_accounted` (`:2009`) | 3 of 3: `:2069`, `:2077`, `:2086` |
| C17 | `deliver_names_live_sid` (`:1587`), `frame_step_deliver_live` (`:1649`) | 2 examples, `:1660`, `:1671` |
| C18 | `flush_ok` (`:913`), `flush_queue_ok` (`:1508`), `pong_settles_head` (`:1113`), `acknowledged_ack_is_head` (`:1131`), `step_ack_only_pong` (`:1739`), `step_ack_is_head` (`:1747`), `frame_step_ack` (`:1764`), `step_frame_queue` (`:1267`), `stepAll_queue` (`:1302`), `feed_queue` (`:1315`) | 9 examples, `:1774-1832` |
| C19 | `publish_ok_phase` (`:385`), `subscribe_ok_phase` (`:802`), `unsubscribe_ok_phase` (`:894`), `flush_ok_phase` (`:943`), `close_ok_phase` (`:996`), `command_step_connected` (`:2224`), `step_terminal` (`:1013`), `feed_terminal` (`:1021`), `terminal_step` (`:1908`), plus the refusal theorems `publish_*` (`:348-378`), `subscribe_*` (`:751-796`), `unsubscribe_*` (`:822-888`), `flush_*` (`:913-938`), `close_*` (`:962-990`) | 28 examples, `:2243-2384` |

**Header-bearing publish.** A separate eight-name block
(`Nats/Connection/Invariants.lean:144-152`) audits the outbound header path.
`publish_hpub_ok_phase` (`:474`) requires the connected phase;
`publish_hpub_connected_unlimited` (`:508`) and
`publish_hpub_connected_within_limit` (`:521`) give the exact `HPUB` send from the
encoder's block, the second under
`headers.encodedSize + payload.size ≤ limit`; `publish_hpub_unadvertised_headers`
(`:536`) is the missing-capability refusal, taken before the size or the encoding
is considered; `publish_hpub_oversize` (`:546`) refuses a combined body over the
limit and names both counts; `publish_hpub_invalid_header` (`:558`) returns the
encoder's diagnosis; `publish_hpub_step_within_limit` (`:575`) bounds every
accepted `Step` whose operation is a header-bearing publish; and
`publish_with_headers_state_eq` (`:605`) says an accepted header publish leaves
the state unchanged, so the frame is the only effect. Literal witnesses beside
them send `HPUB events reply.inbox 12 14\r\nNATS/1.0\r\n\r\nhi\r\n` and
exercise each refusal (`:652-722`).

C16's `feed_outcome_accounted` is proved and gated, and its statement is the machine's
answer to a splitter report: a feed outcome is either the frames' effects and phase, or
those effects followed by one `closed` with a cause, with a terminal state
(`:2009-2063`). The link from a decoder error to that branch is C34's, in
`Nats.Connection`; the module states that boundary at `:17-26`. The third example
(`:2086`) is the malformed-read witness: it takes `PING\r\nBOGUS\r\n`, obtains that
read's `DecodeTrace` and refined `feed` outcome from `feed_refines_decoded_frames`, and
applies `feed_outcome_accounted` to show the outcome's effects are the ping's
effects followed by exactly one close. The two earlier examples cover a fatal `-ERR`
followed by a frame.

**Carrier TLS at the handshake.** The block registered at
`Nats/Connection/Invariants.lean:160-166` states how a TLS demand is answered.
`handshake_tls_demand_met` (`:216`) says a successful handshake is not refused for TLS:
the connection's carrier met the demand. `handshake_tls_requires_verified_carrier`
(`:229`) says an accepted `tls_required:true` greeting implies
`carrierTlsEstablished`, so a plaintext carrier never emits that `CONNECT`.
`handshake_accepts_verified_carrier` (`:239`) is the concrete accepting case, down to the
`CONNECT` bytes with `tls_required:true`. The three revised handshake proofs —
`handshake_noAck`, `handshake_state` and `handshake_noDeliver` — take the first as their
premise. None of these says a peer was verified: the carrier makes that claim, and the
transport's contracts are the evidence for it.

## Client model results (C37–C72)

The declarations live in `Nats/Client/Invariants/`; the registrations are the nine
blocks of `Nats/Client/Invariants.lean:24-94`. `C37` and `C67` have no single
declaration: `C37` is the boundary and `C67` is the compiled public surface.

### Headers, message shape and surface (C38–C39, C67)

| id | declarations | witness |
| --- | --- | --- |
| C38 | `Headers.parseHeaders_sound_bounds` (`Nats/Client/Invariants/Headers.lean:215`) | 2 examples, `:298` (a 503 block) and `:314` (a statusless block with duplicate keys) |
| C39 | `Headers.isNoResponders_iff_status503` (`:282`), over `HeaderBlock.status` | 1 example, `:323`; the public check also distinguishes 200 and a statusless block |

`parseHeaders_sound_bounds` concludes `WellFormed raw h` — three-digit status,
nonempty printable keys, line-safe values, each key and value no longer than the
supplied segment — and `h.fields.length ≤ raw.size`. The `WellFormed` structure is
`Nats/Headers.lean:210`; the parse is `:371`. `C67` has no theorem: the names are
checked by compiling public uses (`NatsTest/Client/Session.lean:53-54`) and by the
separate declarations `Nats.Msg` (`Nats/Msg.lean:37`), `Nats.Options`
(`Nats/Subscription.lean:46`), `Nats.Subscription` (`:83`), `Nats.Event`
(`Nats/Client.lean:51`), `Nats.RequestError` (`Nats/Request.lean:23`) and
`Nats.Headers.HeaderError` (`Nats/Headers.lean:230`). `Nats.Subscription` and
`Nats.Connection.Subscription` (`Nats/Connection.lean:100`) are distinct structures, not
an alias and a copy.

### The inbound payload limit (C40–C41)

| id | declarations | witness |
| --- | --- | --- |
| C40 | `Payload.delivered_payload_within_carried_max_payload` (`Nats/Client/Invariants/Payload.lean:442`) | 1 example, `:590`, at exactly the carried limit |
| C41 | `Payload.oversized_payload_fails_before_effects` (`:539`) | 3 examples, `:609`, `:614`, `:620` |

C40 quantifies over a successful `feedLog`, requires `hlog : log.map Prod.snd =
deliveriesOf outcome.effects`, and bounds every logged delivery by the limit paired
with its frame. `feedLog` and the guarded step are in `Nats/Client/Inbound.lean`
(`:164`, `:61`); the comparison is `ByteArray.size` against
`connection.policy.maxPayload`. C41 proves the over-limit frame's only effect is
`closed (some cause)`, that the state is `failed cause`, and that no later frame in the
same walk sends or delivers.

### Subjects and inboxes (C42–C44)

| id | declarations | witness |
| --- | --- | --- |
| C42 | `Subject.publish_subject_has_no_wildcards` (`Nats/Client/Invariants/Subject.lean:114`) and `Subject.valid_subject_tokens_sound` (`:100`) | examples `:146-169` cover `orders.created`, `orders.*.created` and `orders.>` |
| C43 | `Subject.valid_subject_tokens_sound` (`:100`) for the accepted subscription token grammar; `isToken` (`Nats/Subject.lean:34`) and `isQueueGroup` (`:144`) for one-token names | subject examples `:146-169`; the public checks cover queue groups and inbox ids |
| C44 | `Subject.inbox_injective_counter` (`:132`) | examples `:173`, `:176` |

C43's theorem covers accepted subscription tokens; the queue-group and inbox-id rule is
the `isToken` definition enforced by `subscribe` and `request`
(`Nats/Client/Session.lean:690-718,779-792`), and the public checks assert the refusals.
The generic `inbox` formatter assumes valid prefix and id tokens; the session validates
the caller's inbox id and always uses the `INBOX` prefix.

### Bounded queues (C45–C49)

| id | declarations | witness |
| --- | --- | --- |
| C45 | `Queue.queue_length_bounded` (`Nats/Client/Invariants/Queue.lean:183`), over valid options and a within-bounds starting queue | bound example `:887`; byte-cap examples `:817`, `:838` |
| C46 | `Queue.receive_dropOldest_atomic` (`Nats/Client/Invariants/Queue.lean:688`), over an open, unblocked subscription under `dropOldest` | 1 example, `:863`, a literal full queue that evicts its head and lands the arrival |
| C47 | `Nats.Client.Queue.queue_accounting_conserved` (`Nats/Client/Queue.lean:421`), `Queue.slow_consumer_event_edge_triggered` (`:574`), `Queue.receive_blocked_arrival_is_counted_drop` (`:651`) | literal blocked arrival `:800`; mixed and finite-full episodes `:1067`, `:1102` |
| C48 | `Queue.delivered_is_fifo_subsequence` (`:256`) | 1 example, `:851`, a literal `dropOldest` run |
| C49 | `Queue.closed_state_no_delivery` (`:639`) | 1 example, `:1112`, a literal close with queued messages |

C47's `slow_consumer_event_edge_triggered` is stated over `SlowConsumerEpisode`
(`:488`): it proves exactly one report across the episode, `finish.slowConsumerArmed =
options.hasSpace finish`, and the run's subscription equal to `finish`. The
blocked-arrival theorem states that a later frame behind an occupied `block` slot is
counted received and dropped, with the queue and pending message unchanged. The accepted
`Msg` is retained unchanged, which is the separate
`QueueOwnership.deliverTo_queue_retains_exact_msg`
(`Nats/Client/Invariants/QueueOwnership.lean:37`).

### Requests (C50–C56)

| id | declarations | witness |
| --- | --- | --- |
| C50 | no theorem: `RequestResult` is definitionally `Except RequestError Msg` (`Nats/Request.lean:34`), with `closed : Option String` (`:23-31`) | public checks assert all five outcome shapes |
| C51 | `Request.request_settles_at_most_once` (`Nats/Client/Invariants/Request.lean:373`) | example `:509`, distinct handles `7` and `8` |
| C52 | `Request.late_response_is_discarded` (`:383`) | example `:520` |
| C53 | `Request.late_timeout_is_noop` (`:390`) | example `:527` |
| C54 | `Request.status503_settles_noResponders` (`:397`) | example `:532` |
| C55 | `Request.close_settles_every_pending_request` (`:411`) | examples `:542` (fatal cause), `:553` (clean) |
| C56 | `Request.settlement_unsubscribes_inbox_once` (`:466`) | example `:564` |

C51 is stated over a tracker whose pending handles are distinct and each below
`nextHandle`; its conclusion is that a trace's settlement handles are `Nodup`. C56
equates the ordered unsubscribe list with the settlement list's sids. The answer a
settlement carries is the `Msg` the delivery path built, which is the separate
`RequestOwnership.deliverTo_request_settlement_preserves_msg`
(`Nats/Client/Invariants/RequestOwnership.lean:29`).

### The session (C57–C66)

All declarations are in `Nats/Client/Invariants/Session.lean`.

| id | declaration | witness |
| --- | --- | --- |
| C57 | `failure_channel_exclusive` (`:2917`) | example `:4758`: a recoverable complaint reports and closes nowhere |
| C58 | `transition_failure_complete` (`:4157`) | example `:4723`: a clean close is the trace's one close and leaves nothing queued |
| C59 | `invalid_command_has_no_effect` (`:2715`) | examples `:4619`, `:4623`, `:4628` |
| C60 | `connect_refusal_is_typed` (`:2745`) | example `:4634` |
| C61 | `report_and_drop_preserve_phase` (`:4180`) | example `:4639` |
| C62 | `request_failure_is_local` (`:2789`) | example `:4665` |
| C63 | `drain_rejects_new_interest` (`:2805`) | example `:4674` |
| C64 | `drain_emits_queued_messages_and_closes_once` (`:2617`) | example `:4684` |
| C65 | `caller_close_is_clean` (`:2656`) | examples `:4697`, `:4710` |
| C66 | `terminal_no_delivery_or_send_after_close` (`:2846`) | example `:4747` |

C58 is keyed by the close effect, not by a pre-existing terminal phase: a fatal
`closed (some cause)` requires empty queues, no pending request and each subscription's
received count equal to its delivered plus dropped counts; a clean `closed none`
requires empty queues. C59 covers publish, subscribe, queue group, capacity, request
subject, request inbox id and unsubscribe refusals, each a direct `Except` with no
outcome. `Accounted` and `QueuesEmpty` are the invariant-layer predicates
(`:46`, `:49`).

C60 is conditional on the carrier. `connect_refusal_is_typed` refuses `tlsRequired` only
when `carrierTlsEstablished` is false, and `connect_accepts_verified_carrier` (`:2769`)
is the separate success result: over a carrier that established verified TLS the same
greeting is accepted, and its witness is the exact `CONNECT` the session emits.

### Caller dequeue (C68–C72)

| id | declaration | witness |
| --- | --- | --- |
| C68 | `stepInput_dequeue_delivers_head` (`:4272`) | example theorem `:4786` |
| C69 | `stepInput_dequeue_preserves_accounting` (`:4310`) | example theorem `:4807` |
| C70 | `stepInput_dequeue_is_inert_when_unavailable` (`:4320`) | example theorem `:4818` |
| C71 | `stepInput_dequeue_preserves_frame` (`:4399`) | example theorem `:4855` |
| C72 | `run_dequeue_then_clean_close_preserves_fifo` (`:4458`) | example theorem `:4876` |

C68 states the effect is exactly `[Effect.deliver sid head]`, the phase stays open and
the subscription is advanced by `Queue.deliver`. C70 covers a non-open phase, an absent
sid, a closed subscription and an empty queue. C71 leaves the connection, request
tracker, `nextSid` and every other sid unchanged, and emits no send or settlement. C72
composes a dequeue and a clean close: the dequeued head appears once, then the remaining
suffix in FIFO order.

## The service results

Thirteen gated exact-key results state the responder side's contract and lifecycle.
They live in `Nats/Service/Handler.lean` and `Nats/Service/Session.lean` and are
registered among the file's 38 blocks
(`Nats/Service/Invariants.lean:17-281`), one name per block, interleaved with the
wildcard model's. They are not
C-numbered, because they state one responder path's contract and lifecycle rather
than a numbered behavioural invariant of the client, and each has a concrete witness
beside it.

| result | declaration | what it states | witness |
| --- | --- | --- | --- |
| the handler's answer | `Handler.answer_satisfies_contract` (`Nats/Service/Handler.lean:249`) | an `Answer`'s own proof: its response block and bytes stand in the handler's contract relation to the payload they answer | examples `:272`, `:278`, the echo handler at a literal payload; `:300` at a contract naming a required block |
| acceptance | `Session.request_adds_one_pending` (`Nats/Service/Session.lean:358`) | an accepted reply-bearing request is appended as one pending entry binding id, reply subject, payload, inbound header block, handler and acceptance proof, reported as `Outcome.scheduled`, and its id is recorded, with nothing emitted | example `:400`, a literal request at id `7` |
| completion projection | `Session.completionPublishes` (`:454`) | a completion publishes the supplied response — its optional header block and bytes — once on the pending entry's own reply subject, or nothing when it carries `none`, and removes that entry | example `:533` (reply, id `7`), `:686` (`none`, same detector) |
| exactly-once completion | `Session.complete_emits_exactly_once` (`:478`) | a pending request's first completion publishes the supplied response exactly once, and the repeat publishes nothing | example `:533`, id `7` completed twice |
| the carried answer's contract | `Session.completeWith_publishes` (`:585`) | completing a pending entry with its handler's `Answer` publishes that answer's own response on the entry's reply subject, that block and those bytes stand in the entry's own contract relation to its stored payload, and the entry is consumed | example `:622`, the echo answer at id `7` |
| no-answer completion | `Session.no_answer_completion_publishes_nothing` (`:660`) | a completion carrying `none` publishes nothing and releases the pending entry | example `:686`, the same id-`7` entry released |
| no reply | `Session.request_without_reply_has_no_response` (`:729`) | a request whose reply is `none` publishes nothing | example `:756`, with a reply-bearing control that does publish |
| interleaving | `Session.interleaved_completions_do_not_cross_talk` (`:827`) | two distinct pending requests completed one after the other publish each entry's own id, reply subject and response | example `:899`, two completions in the opposite order from acceptance |
| drain | `Session.drain_waits_for_outstanding` (`:971`) | a drain from `open` with work outstanding moves to `draining`, keeps the pending list and emits nothing | example `:991`, the echo entry at id `7` |
| drain completion | `Session.drain_closes_after_last_completion` (`:1023`) | completing the last pending request while draining emits that response and then `closed`, and the phase is `closed` | example `:1051`, the publish ordered before the close |
| close refused | `Session.close_refuses_while_pending` (`:1089`) | a close with work outstanding is refused as `outstanding`, emits nothing and leaves the state unchanged | example `:1111`, the echo entry at id `7` |
| close completed | `Session.close_completes_when_empty` (`:1139`) | a close of an `open` session with nothing pending moves to `closed` with exactly one `closed` effect and no refusal | example `:1154`, the default empty state |
| the phase fence | `Session.nonopen_refuses_new_request` (`:1169`) | a request on a session that is not `open` emits nothing and is refused as `phase` | example `:1190`, the same literal request against a draining and a closed session, with an open control that emits the publish effect |

The wildcard model mirrors the contract at every step: its `Contract.relates`
operands are the reply, subject, payload and `List Response`, its handler's
`respond` also takes the inbound header block, and its completion projection
`Nats.Service.Wildcard.Session.completionPublishes`
(`Nats/Service/Session.lean:1940`) is the newest of the wildcard model's fifteen
gated results, registered at `Nats/Service/Invariants.lean:81`.
The inbound request's header block is stored on the entry and passed to the
handler; neither the exact-key nor the wildcard relation takes it as an operand.

What they establish stops where the effects do. The session returns a `publish` effect
and a `closed` effect; no result here says a transport carries the publish, that a
server delivered the request, or that a reply reaches the caller's inbox. The contract
is also opaque: `accepts` and `relates` are whatever a service supplies, so the
contract results say the relation holds, not that it is the right relation for a
particular subject. Routing is exact-key only, the completion is an input rather than a
timer, and the request id in an effect is local correlation metadata rather than a wire
field. The handler's `IO` work is outside these statements: no result here relates it
to a clock, a socket, or another request's progress; it is the runtime that runs it
off the model mutex, and the transport checks and scenarios that observe that
behavior.

## The JetStream model results

Six gated results state three pure JetStream models. Four are the
acknowledgement-pending bookkeeping in `Nats/JetStream/Consumer.lean`; the fifth is
the fetch receive transition's batch bound in
`Nats/JetStream/Invariants/FetchReceive.lean`; the sixth is the delivery engine's
pending-set invariant and exact-settlement rule in
`Nats/JetStream/Invariants/Delivery.lean`. They are not C-numbered: the
repository's C identifiers name the wire, machine and client-model invariants, while
these state one model's bookkeeping, one receive path's bound or one delivery
engine's transition rather than a numbered behavioural invariant of the plain
client. All six are registered at `Nats/JetStream/Invariants.lean:21-27` and each
has a concrete witness beside it; the delivery theorem is also registered beside
its model (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so a build reports
it twice while this list counts it once.

| result | declaration | what it states | witness |
| --- | --- | --- | --- |
| well-formedness | `step_preserves_wellFormed` (`Nats/JetStream/Invariants/ConsumerWellFormed.lean:92`) | every `Consumer.step` preserves `State.wellFormed`, so no two pending deliveries share a stream sequence after any delivery, acknowledgement or policy transition | example `:137`: two pending sequences, an explicit acknowledgement of one, and the resulting one-record state still well formed |
| explicit settlement | `explicit_ack_membership_iff` (`ConsumerAck.lean:35`) | under `explicit`, the post-state pending list holds exactly the pre-state records whose stream sequence differs from the acknowledged one | example `:100`: sequences 1 and 2 pending, acknowledgement of 1 leaves only the original sequence-2 record |
| cumulative settlement | `all_ack_membership_iff` (`ConsumerAck.lean:56`) | under `all`, the post-state pending list holds exactly the pre-state records whose stream sequence is strictly later than the acknowledged one | example `:127`: sequences 1–3 pending, acknowledgement of 2 leaves only the original sequence-3 record |
| redelivery refresh | `redelivery_replaces_one_pending_record` (`ConsumerRedelivery.lean:43`) | under `explicit`, a delivery for an already pending sequence refreshes that record, so the sequence occurs exactly once and the incoming record is pending afterwards | example `:110`: sequence 7 at delivery count 1 replaced by the same sequence at count 2 under a new acknowledgement subject |

The statements quantify over `Consumer.step` (`Nats/JetStream/Consumer.lean:78`),
`State` and `Delivery` (`:47`, `:37`) in the same module, not over a second model of
the transition. `State.wellFormed` (`:54`) is
`(state.ackPending.map Delivery.streamSeq).Nodup`. All four rest only on axioms
within the gate's allowlist `{propext, Classical.choice, Quot.sound}`: the proofs use
`propext` and `Quot.sound` (`all_ack_membership_iff` uses only `propext`), and none
uses `Classical.choice`.

Their limit is the model's. A delivery and an acknowledgement are inputs, a
redelivery is a `Delivery` value rather than a timer, and no result says a server
redelivers, accepts an acknowledgement, or agrees with the pending count. Nothing
here observes a broker.

### The fetch receive result

One result states the pull consumer's receive bound, and it lives beside its model
rather than in the consumer's result modules:

| result | declaration | what it states | witness |
| --- | --- | --- | --- |
| the batch bound | `FetchReceive.step_preserves_batchBound` (`Nats/JetStream/Invariants/FetchReceive.lean:99`) | a receive state that holds no more messages than its request's `batch` counts holds no more than that after one `step` — a received message or an already-classified status | example `:127`: the empty initial state of a request for one message and one `.delivery` event carrying a concrete message, after which the retained count is one, equal to the requested batch, and the list-valued batch view carries that same message |

The statement quantifies over `Fetch.Receive.step` (`Nats/JetStream/Fetch/Receive.lean:97`)
and that module's `State` (`:43`), not over a second model of the transition. Only the
branch that accepts a delivery can lengthen the retained array, and it appends only
while `State.hasRoom` holds — the retained count below the request's batch (`:63`) —
while the status branch records a terminal status without appending (`recordStatus`,
`:77`). No transition rewrites `State.request`, so the post-state is held to the bound
the pre-state carried. The theorem rests on `[propext]` alone: branch analysis over
the two `Bool` conditions, with the accepting branch bounded by the room condition.

Its limit is the model's too. A received message and a status are inputs rather than a
broker's publications, and the bound says a batch never retains more than the caller
asked for — not that a server sends no more, nor that an adapter stops reading at the
right moment.

### The delivery-engine result

One result states the delivery engine's transition, and it lives beside its model
rather than in the consumer's result modules:

| result | declaration | what it states | witness |
| --- | --- | --- | --- |
| invariant and exact settlements | `Delivery.step_preserves_delivery_invariant_and_exact_settlements_advance_floor` (`Nats/JetStream/Invariants/Delivery.lean:778`) | one `Event` preserves `State.wellFormed`; under `AckPolicy.none` the state is unchanged; an `explicit` or `all` acknowledgement, a `term`, and max-deliver exhaustion settle their addressed delivery and advance the floor over the ordered prefix of delivered sequences no longer pending, while a negative or working acknowledgement leaves the floor and frontier in place | example `:1105`: an acknowledgement, a term and an exhaustion each settle sequence 11, advance the floor to it and leave the sequence-12 frontier entry; an `all` acknowledgement settles only sequence 12 and keeps the floor behind pending sequence 11 |

The statement quantifies over `Delivery.step` (`Nats/JetStream/Delivery.lean:317`)
and that module's `State` (`:108`) and `Event`, not over a second model of the
transition. `State.wellFormed` (`:126`) is the pending-set invariant: distinct pending
stream sequences, a finite `maxAckPending` bound, a strictly increasing frontier
above the floor, every pending sequence in the frontier, and a pending head when the
frontier is nonempty. The theorem is gated with the other five at
`Nats/JetStream/Invariants.lean:21-27`, and none of the six JetStream names uses
`Classical.choice`.

Its limit is the model's. A delivery and a settlement are inputs, a redelivery is a
`Pending` value rather than a timer, and no result says a server redelivered a
message, accepted an acknowledgement, or agreed with a pending count or floor.
`Submit` has no theorem: its classification, route correlation and retry identity
are model-checked only.

## The policy log results

Three results state the service policy's pure dedupe log. They are not C-numbered:
they state one store's recording and lookup rather than a numbered behavioural
invariant of the plain client, and they are not part of the JetStream gate's six.

| result | declaration | what it states | witness |
| --- | --- | --- | --- |
| the capacity bound | `Log.record_bounded` (`Nats/JetStream/Service/Policy/Invariants.lean:96`) | recording a key in a log leaves its entry list at most `capacity` long, with no hypothesis on the log | the eviction examples below |
| self lookup | `Log.record_lookup_self` (`:103`) | with positive capacity, a log answers for the key it just recorded with the outcome it recorded | eviction example (`:156`) |
| another key's settlement | `Log.record_lookup_other` (`:114`) | recording one key never changes another key's surviving settlement: if the recorded log answers another key, the original log did too | eviction example (`:156`) |

The statements quantify over `Log.record` and `Log.lookup?`
(`Nats/JetStream/Service/Policy/Model.lean:65`, `:59`) and that module's `Entry`
and `Log` (`:41`, `:49`), not over a second model. `Log.record` takes the first
`capacity` entries of the new record followed by the old entries with the
recorded key removed, so `record_bounded` follows from `List.length_take_le`;
`record_lookup_self` needs `0 < capacity`, because an empty-capacity log records
nothing; and `record_lookup_other` needs `other ≠ key`, because recording a key
replaces that key's entry. Two `decide` examples after the statements reach the
eviction branch: a capacity-two log holding `"b"` and `"a"`, after recording
`"c"`, keeps `"c"` and `"b"`, answers `"b"`'s recorded `.term` and `"c"`'s
`.ack`, and forgets `"a"` (`:148`, `:156`).

The three names are registered with `#assert_core_axioms` at
`Nats/JetStream/Service/Policy/Invariants.lean:165-168`; building the module
prints `propext`, `propext`, and `propext, Quot.sound` for them. It is imported
by nothing, and `Nats.JetStream.Service.Policy` deliberately does not import it,
so the module is not in the default library build and its three names are not
part of the 164 counted there. It is audited only when built by name:
`nix develop -c lake build Nats.JetStream.Service.Policy.Invariants`.

Their limit is the model's. They say the recorded log's length, the key just
recorded and another key's surviving decision are what the statements name. They
do not say a delivery is deduped, that a handler ran or did not run, that a
broker redelivered, or that a policy run completed; the store's `IO` and the
policy's scheduling are outside the model, and the [boundaries](boundaries.md)
page draws the same line for every proof here.

## The message ownership results

Eight gated results state the byte boundary of the receive and hand-over path. They are
not C-numbered, because they state one path's ownership rather than a numbered
behavioural invariant; the [module map](modules.md#the-message-ownership-bundles) gives
each module's role.

| id | declaration | what it states | witness |
| --- | --- | --- | --- |
| ownership | `OwnFrame.ownFrame_copies_exact_prefix` (`Nats/Connection/Invariants/OwnFrame.lean:10`) | a completed frame's copy is exactly the read's leading frame bytes, from the read's own backing array | example `:81`, a 31-byte frame in a 33-byte read starting at offset 4 |
| ownership | `Rebase.rebase_owner_and_frame_offsets` (`Nats/Connection/Invariants/Rebase.lean:10`) | moving a field onto that copy changes only its backing array and offsets | example `:99`, one field at frame offset 4 |
| ownership | `DecodeSliceMsgOwnership.decodeSlice_msg_owner_and_suffix` (`Nats/Connection/Invariants/DecodeSliceMsgOwnership.lean:191`) | a successful `MSG` decode returns the read after its frame as a range, and subject, sid, reply and payload are backed by the copy within its bounds | example `:525`, a literal frame followed by a `PING` |
| ownership | `DecodeSliceHMsgOwnership.decodeSlice_hmsg_owner_and_suffix` (`Nats/Connection/Invariants/DecodeSliceHMsgOwnership.lean:216`) | the same for an `HMSG`, with the header and payload both ranges of the copy | example `:543` |
| ownership | `HeaderViewOwnership.parseHeaders_views_within_raw` (`Nats/Connection/Invariants/HeaderViewOwnership.lean:170`) | every parsed description, key and value is a range of the header view it was handed; a status with no description is the empty default | examples `:247`, `:293` |
| ownership | `DeliveryOwnership.deliver_emits_exact_views_after_sub_lookup` (`Nats/Connection/Invariants/DeliveryOwnership.lean:9`) | a successful sid lookup emits a `Delivery` whose five fields are exactly the message's views | example `:61`, five ranges of one owner |
| ownership | `QueueOwnership.deliverTo_queue_retains_exact_msg` (`Nats/Client/Invariants/QueueOwnership.lean:37`) | an accepted arrival is in the resulting interest's queue or its one `block` slot, as the exact `Msg` built from the delivery's views | examples `:225` (room), `:240` (blocked) |
| ownership | `RequestOwnership.deliverTo_request_settlement_preserves_msg` (`Nats/Client/Invariants/RequestOwnership.lean:29`) | a settlement carries the pending instance's handle and sid and `.ok` of that same `Msg`, unless a 503 header makes it `noResponders` | example `:131` |

The first five quantify over `Nats.Wire` values: a read, a frame, a header view. The
last three quantify over the client model's hand-over: a `State`, a `Connection.Delivery`,
an `Interest`, a pending request. Between the two, the header ranges compose because
the `HMSG` decode result makes the header view a range of the message's own frame.

What they establish is that the copy and the views are what the runtime does, not an
allocation claim about a server: no theorem here says a transport reuses its buffer,
and none says when a transport may. The decoder's remainder is still a view of the
read, so a caller keeps the bytes an unfinished frame depends on; that obligation is
the transport's, and it is stated in `docs/architecture.md`.

All eight carry concrete witnesses and all eight are gated: six in the connection
gate's ownership blocks (`Nats/Connection/Invariants.lean:193-218`) and two in the
client gate (`Nats/Client/Invariants.lean:54-60`).

## The axiom gate (C20)

`Nats/Connection/Invariants.lean` defines the command and invokes it over thirteen
explicit lists; `Nats/Client/Invariants.lean` imports that module and invokes the same
command over nine more, `Nats/Service/Invariants.lean` imports it and invokes the
command over thirty-eight more, and `Nats/JetStream/Invariants.lean` imports it and
invokes the command over the six JetStream results. A fifth module,
`Nats/JetStream/Service/Policy/Invariants.lean`, registers three more and imports
the command directly, but the default build does not import it: its block
(`:165-168`) runs only when that module is built by name. The mechanism, in
`#assert_core_axioms` (`Nats/Connection/Invariants.lean:48-81`):

1. The allowlist is `#[propext, Classical.choice, Quot.sound]` (`:49`); in the source
   each name is a Lean name literal with the double-backtick quoting dropped here.
2. For each name, `realizeGlobalConstNoOverloadWithInfo` resolves it and
   `Environment.find?` looks the declaration up. A name that does not resolve is a
   failure (`:52-56`).
3. The declaration must be a theorem — `.thmInfo`, not a `def` that would silently
   audit `[]` — and its type must be a proposition, checked with `Meta.isProp`
   (`:59-63`).
4. `Lean.collectAxioms` returns the theorem's complete axiom set, which is the kernel's
   own record rather than the text `#print axioms` would print. The set is rendered,
   including `[]` when empty, and every name outside the allowlist is collected
   (`:65-74`).
5. One line per theorem is logged as a pass or a failure; any failure raises
   `throwError`, so the module — and therefore `lake build` — fails (`:70-81`).

Because it is an elaborator command, it runs when a module listing names is elaborated,
and `Nats.lean:14`, `Nats.lean:26`, `Nats.lean:28` and `Nats.lean:32` import the four
gate modules, so the default library build cannot skip any of them. A gate that no
default target imported would be inert; this one is in the default target. The command
takes names, not a module, so each audited theorem is listed explicitly in one of the
blocks; there is no module-wide sweep.

The registrations:

| block | names | line range |
| --- | --- | --- |
| wire results, C11–C14, C32 and the view decoder | 23 | `Nats/Connection/Invariants.lean:85-108` |
| machine results, C15–C19 | 28 | `:112-140` |
| header-bearing publish results | 8 | `:144-152` |
| carrier-TLS handshake results | 6 | `:160-166` |
| replacement results, C26–C30 | 7 | `:170-176` |
| the fixed `INFO` object and the credentials payload, C35–C36 | 3 | `:181-183` |
| the refinement result, C34 | 1 | `:188` |
| the frame copy | 1 | `:193` |
| the field rebase | 1 | `:198` |
| the `MSG` decode ownership | 1 | `:203` |
| the `HMSG` decode ownership | 1 | `:208` |
| the parsed header ranges | 1 | `:213` |
| the delivery's view preservation | 1 | `:218` |
| headers and status, C38–C39 | 2 | `Nats/Client/Invariants.lean:24-26` |
| the inbound payload limit, C40–C41 | 2 | `:30-32` |
| subjects and inboxes, C42–C44 | 3 | `:36-39` |
| bounded queues, C45–C49 | 7 | `:43-50` |
| the queue's delivery ownership | 1 | `:54-55` |
| the request settlement's ownership | 1 | `:59-60` |
| requests, C51–C56 | 6 | `:64-70` |
| the session, C57–C66 | 11 | `:74-85` |
| caller dequeue, C68–C72 | 5 | `:89-94` |
| the service results, not C-numbered | 13 | among `Nats/Service/Invariants.lean:17-281` |
| the wildcard service results, not C-numbered | 15 | among `Nats/Service/Invariants.lean:17-281` |
| the subject results | 6 | among `Nats/Service/Invariants.lean:17-281` |
| the wildcard-cover results | 4 | `Nats/Service/Invariants.lean:272,275,278,281` |
| the JetStream results, not C-numbered | 6 | `Nats/JetStream/Invariants.lean:21-27` |
| the policy log results, not C-numbered, outside the default build | 3 | `Nats/JetStream/Service/Policy/Invariants.lean:165-168`, audited only when built by name |

That is 164 audited theorem names in the default build: 82 in the connection gate,
38 in the client gate, 38 in the service gate and 6 in the JetStream gate. The
policy file's three are additional names, registered but outside the default
build, so they do not change the 164. The service gate's 38 are the
thirteen service results above plus its fifteen wildcard-routing, six subject and four
wildcard-cover names. The JetStream gate's 6 are the four consumer results above, the
fetch receive bound and the delivery-engine result; the delivery theorem is also
audited beside its model (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so a
build reports it twice while the 164 counts it once. The wildcard-routing names are
served by the LeanIn transport's
`Nats.Transport.LeanIn.Service.startWildcard`; the cover results remain unserved,
with no runtime or transport route calling them, and the cover functions are used
by the subject model and its proofs.
The gate is the evidence for C20: a theorem resting on `sorryAx` or on any other axiom
cannot pass, and the report makes each theorem's actual set visible rather than leaving
a silent pass. What the gate does not do is establish a statement's meaning; a clean
audit says which axioms the theorem used, not that its statement is the property a
reader wants.

C35 and C36 are fixed-input `decide +kernel` evaluations rather than universal claims,
so they carry no hypothesis to witness; their declarations and gate records are their
evidence, stated below.

## The LeanIn dependency and its audited model

This map's gate is not LeanIn's. `#assert_core_axioms`
(`Nats/Connection/Invariants.lean:48-81`) audits 164 default-build theorem names
in this repository's own modules (82 connection, 38 client, 38 service, 6
JetStream; the three policy names sit in a fifth file outside the default build
and are audited only when built by name). The transport package builds on LeanIn
pinned at `v0.36.0` (`02b5feb520ee03e2a33eef7cb38591c84be6e70a`;
`packages/transport-leanin/lakefile.lean:67`, its `lake-manifest.json`, and
`flake.lock`'s `leanin` node), and LeanIn carries its own explicit,
compile-failing axiom audit in `LeanIn/Test/AxiomAudit.lean` with wrapper
`LeanIn/Test/axiom-audit.sh`:

| module | source theorems | manifest lines |
| --- | --- | --- |
| `LeanIn/Model/Cancel.lean` | 62 | `LeanIn/Test/AxiomAudit.lean:83-144` |
| `LeanIn/Model/Cell.lean` | 19 | `:145-163` |
| `LeanIn/Model/OwnerLifetime.lean` | 31 | `:164-194` |
| `LeanIn/Model/Ordering.lean` | 16 | `:195-210` |
| total | 128 | `:81-211` (manifest block) |

The command resolves each manifest name as a theorem, rejects unknown,
non-theorem and duplicate names, and fails elaboration for any axiom outside
`{propext, Classical.choice, Quot.sound}`
(`LeanIn/Test/AxiomAudit.lean:39-40,45-79`). The wrapper compares the manifest
with the four source inventories, including `protected`/`public` theorem forms,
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
this repository's core gate uses (`Nats/Connection/Invariants.lean:65`; step 4
above); the pool block (`LeanIn/Model/Pool.lean:628-641`) omits
`steal_conserves`, so this page claims no axiom reading for that law, and the
`Multi` obligations' lines are `LeanIn/Model/Multi.lean:1834-1836`. This
repository does not import the audit module, run its wrapper, or re-check those
`#print axioms` lines in its gate; it records the pinned upstream audit and its
manifest.

The audited families whose model results the transport's runtime support draws
on are cancellation/lifecycle, cell publication and reader lifetime,
owner-lifetime seal/drain/removal, and wake/pinned ordering; audited results in
those families include `pending_conservation` (`LeanIn/Model/Cancel.lean:611`),
`cancelled_settlement_waits` (:2321), `close_registration_no_gap` (:1057),
`publication_has_one_owner` (:3071), `publication_permanent`
(`LeanIn/Model/Cell.lean:309`), `live_borrow_blocks_finalization` (:346),
`reader_outlives_socket_close_and_finalization` (:372),
`admitted_use_blocks_drain` (`LeanIn/Model/OwnerLifetime.lean:379`),
`drain_excludes_exact_record_credit` (:391),
`removal_requires_loop_retirement_and_quiescence` (:436),
`live_callback_blocks_removal` (:442), `owner_push_does_not_foreign_wake`
(`LeanIn/Model/Ordering.lean:317`), `both_enqueue_park_orders` (:344),
`owner_push_take_fifo_step` (:535) and `Pinned.foreign_push_take_fifo_step`
(:563). They are model theorems audited in LeanIn's model, not proofs of the
transport package's runtime. Apart from cancellation's runtime correspondence,
LeanIn's D29 argued link (LeanIn's `docs/decisions.md:508-516,532`), this page
states no separate runtime correspondence for the other three families; D30's
composition below is a separate runtime-side assumption.

The composition the LeanIn multi-carrier executor relies on is LeanIn's named
assumption D30: `Impl.op ⊑ Model.op` is the refinement relation, each
implementation operation related to its pure-model counterpart, over the
P-carrier executor composition — P LeanIn worker carriers (not the four
transport carriers `tcp`, `tls`, `ws` and `wss` the transport package names),
one `Model.Pool` per carrier, the shared `Model.Inject` work list, and the
parked-worker flags that `Model.Multi` describes — covering `pushLocal`,
`pushShared`, `flushLocal`, `stealInto`, `takeLocal`/`tick`, and the places where
LeanIn's executor `spawn` and `submit` place work (LeanIn's executor operations,
not this repository's JetStream `Submit` model; LeanIn's
`docs/decisions.md:520-522`; the notation is scoped to the projection
`Pool.toModel`). The model's own `Pool.Consistent`
(`p.inFlight + inj.length + p.taken = p.pushed`, defined at
`LeanIn/Model/Pool.lean:87`) and its step laws `take_conserves`,
`steal_conserves`, `submit_conserves` and `spawn_conserves`
(:274,297,331,463), together with `Multi.reachable_live`,
`reachable_consistent` and `reachable_bound`
(`LeanIn/Model/Multi.lean:1418,1436,1441`), are statements over the model, not
a refinement of the implementation. `Pool.Consistent` with its step laws, along
with the `Multi` obligations, are outside the four-module audit manifest; the
pool block (`LeanIn/Model/Pool.lean:628-641`) omits `steal_conserves` (this page
claims no axiom reading for that law), and D30 records the three obligations'
printed `#print axioms` lines as exactly `[propext, Quot.sound]`
(`LeanIn/Model/Multi.lean:1834-1836`; LeanIn's `docs/decisions.md:524`). The
serializability lemma of LeanIn's `docs/primitive-theory.md` §4 — each critical
section read as a transaction on the model state — is stated and not proved
(`:84-90`); without it the executor's critical sections cannot be read as
transactions on the model state and the per-operation lemmas cannot be
assembled into the operation-level relation, so D30 is argued, not proved, not a
LeanIn theorem or guarantee, and tracked at upstream `scidonia/leanin#114` with
no proof funded (LeanIn's `docs/decisions.md:528-530`). D30 is distinct from
LeanIn's D15, the separate argued service-level correspondence from LeanIn's
`Model.Service` to LeanIn's `Runtime.serveBounded`, which D30 neither proves nor
discharges (LeanIn's `docs/decisions.md:225-242,532`), and progress on P2
(eventual completion) and P9 (fairness) remains conditional on A6's fairness
hypothesis because LeanIn's native-thread-creation axiom gives no scheduling
guarantee (LeanIn's `docs/decisions.md:532`; LeanIn's
`docs/design/09-proofs.md:8`).

No theorem in this repository bridges to a LeanIn axiom or states a LeanIn
model result, so `#assert_core_axioms` is not extended: the core package
declares no LeanIn dependency (`lakefile.toml`; `lake-manifest.json` packages
list empty), `Nats` and `NatsTest` import no LeanIn module, and the gate modules
are imported at `Nats.lean:14`, `:26`, `:28` and `:32`. The transport package's
only theorems are two private helpers, `lookupBundle_subject` and
`wildcard_mem_handlers_of_handlersFor`
(`packages/transport-leanin/NatsTransport/LeanIn/Service.lean:666-678,794-799`),
which state lookup and membership facts over this repository's handler lists;
by inspection their statements and proofs mention no LeanIn declaration. They
are not in the gate, so this is a source-level observation rather than an axiom
audit. `Nats/JetStream/Runtime/Flow.lean`'s liveness bound is a runtime
heartbeat-stall deadline (`:105-113,194-197`), not a LeanIn liveness or
composition theorem.

## Replacement results and the suite (C26–C31)

| id | declaration | witness |
| --- | --- | --- |
| C26 | `Nats.Auth.jwtAuth_seeded_success_fields` (`Nats/Auth.lean:529`) and `Nats.Auth.jwtAuth_bearer_success_fields` (`:570`) | Present: two `example` declarations at `NatsTest/Auth.lean:487` and `:507` |
| C27 | `Nats.Auth.decodeSeed_bad_crc_names_checksum` (`Nats/Auth.lean:608`), over `userSeedBytesWithBadCrc` (`:592`) | Present: `NatsTest/Auth.lean:368`, applying the theorem to the `seedBadChecksum` fixture |
| C28 | `Machine.recoverable_err_step_reports_exact_text` (`Nats/Connection/Invariants/Machine.lean:1881`) | 2 examples, `:1892`, `:1899` |
| C29 | `Machine.msg_step_delivery_names_frame_sid` (`:1690`), `Machine.hmsg_step_delivery_names_frame_sid` (`:1703`) | 2 examples, `:1717`, `:1727` |
| C30 | `Machine.later_info_replaces_carried_max_payload` (`:733`) | Present: `Nats/Connection/Invariants/InfoWitness.lean:75`, a literal step from a carried `4` to the fixed frame's `8`; the fixed frame omits `connect_urls`, so the added defaulted `connectUrls` field of `Nats.Info.Info` and `Nats.Connection.State` leaves the statement unchanged |
| C31 | no theorem: the suite's shape | `closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged` (`NatsTest/Connection.lean:1049`) is the retired journey check, now ordinary |

The seven theorems are gated (`Nats/Connection/Invariants.lean:170-176`). C26's two
statements are universally quantified and proved, and the tree contains their concrete
witnesses; the field checks `jwtFields` (`NatsTest/Auth.lean:596`) and
`jwtFieldsSendTheTokenItself` (`:605`) cover the exact seeded and bearer `CONNECT`
shapes. C30's witness is the literal step whose `hparse` is C36's fixed `INFO`
evaluation; the runtime check `aLaterGreetingReplacesTheEnforcedPayloadLimit`
(`NatsTest/Connection.lean:534`) exercises the same path. The defaulted
`connectUrls` field (`Nats/Info.lean:391`, `Nats/Connection.lean:377`) is carried as
data and does not enter C30's payload-limit statement. C35's fixed member list is
`InfoWitness.jwt_payload_members`; the runtime check `readsPayloadSubject`
(`NatsTest/Auth.lean:298`) exercises the same payload.

C31's other half is structural: the three separate sample-assertion modules are gone,
and the suite is one entry point over one harness. `NatsTest/Main.lean:8-19` imports
the eleven check groups — wire, `INFO`, auth, the machine, the cluster pool, the client
model, recovery, JetStream, the JWT handshake, the service model and the
system-plane group — and `NatsTest/Main.lean:23-36` runs them. `Nats.lean:31`
imports the snapshot/restore client and `Nats.lean:38` imports the `Nats.Sys`
umbrella.
`NatsTest.JetStream` imports twenty-five check modules — twenty-four that run and
the compile-only umbrella (`NatsTest/JetStream.lean:7-31`) — and its `run` calls
each run module's checks (`:36-64`); the client model is six modules under
`NatsTest.Client`.

## The fixed `INFO` object and the credentials payload (C35–C36)

Both are fixed-input evaluations, not universal claims: `Nats.Info.members` on the
credentials file's JWT payload, and `Nats.Info.parse` on `{"max_payload":8}`.  Each is
declared as a theorem and reduced with `decide +kernel`, so the kernel performs the
evaluation and the gate audits it; `native_decide` would have added its own axiom.
`Nats.Info.Info` derives `DecidableEq`, and `InfoWitness` supplies the structural
`Except` decision procedure over the results. `Nats.Info.Info` now also carries the
defaulted `connectUrls : Option (List String) := none` parsed from top-level
`INFO.connect_urls`; the fixed `{"max_payload":8}` evaluation yields
`connectUrls := none`, so C35–C36 are unchanged. `Nats.Cluster` adds no audited
theorem and no axiom registration; its pure functions are checked in
`NatsTest/Cluster.lean`, and the gate's 164 names are unchanged.

| id | declarations | witness |
| --- | --- | --- |
| C35 | `InfoWitness.jwt_payload_members` (`Nats/Connection/Invariants/InfoWitness.lean:54`), `InfoWitness.jwt_payload_of_members` (`:63`) | none needed: a fixed-input evaluation |
| C36 | `InfoWitness.info_parse_max_payload_eight` (`:41`) | none needed: a fixed-input evaluation |

## Splitter and refinement (C32–C34)

| id | declaration | status |
| --- | --- | --- |
| C32 | `Wire.decode_success_strictly_consumes` (`Nats/Connection/Invariants/Wire.lean:324`), gated | witness at `:1286`: a `PING` frame plus one stray byte leaves a strictly smaller remainder |
| C33 | `takeFrames` (`Nats/Connection.lean:732`) | structural: a private total definition whose recursion is measured by `buf.size`, with the strict-decrease proof `decodeSlice` returns in its own result (`:738-739`); no proposition to witness, and its behaviour is covered by the connection checks |
| C34 | `Nats.Connection.feed_refines_decoded_frames` (`Nats/Connection.lean:1065`), gated | 4 examples, `:1271` (the trace), `:1279` (the malformed feed), `:1297` (the failure suffix), `:1308` (an unfinished frame kept as the buffer) |

C34 is stated over `DecodeTrace` (`Nats/Connection.lean:940`), a three-constructor
relation: stop on an incomplete frame, stop on a malformed one, or take a frame and
continue. That is how a statement names the splitter's frames without naming the
private definition; `takeFrames_trace` (`:965`) connects the definition to the relation.
The theorem quantifies over arbitrary bytes and requires only that the connection is not
already terminal, and its malformed branch says the appended failure effects contain no
`Send`. The view decoder's own agreement with the reference decoder is
`Wire.decodeSlice_refines_decode` (`Nats/Connection/Invariants/Wire.lean:2701`), in the
wire results above.
