# Module map

One section per module: what it holds, the surface a caller or a proof uses, and the
work it deliberately leaves to another layer. The [overview](overview.md) has the
layered picture and the exchange in one pass; [proofs.md](proofs.md) resolves the
invariant identifiers; [boundaries.md](boundaries.md) states what none of this
establishes.

## `Nats.Wire` — the protocol's byte format and the view decoder

`Nats/Wire.lean` has no dependency and no state. It turns client commands into bytes,
turns server frames into values, and gives a completed message its own copy of the
frame it arrived in.

**Values.** `Bytes` is `ByteArray` (`:30`); `View` is `ByteSlice`, a start and stop
into an array that is never copied (`:37`). `Msg` (`:627`) and `HMsg` (`:642`) are the
message shapes; `HMsg` keeps the header block and the payload apart because the wire
only gives their two sizes, and every byte field of both is a `View`. `ServerMessage`
(`:660`) is what a server sends — `info` carrying the JSON text unparsed, `msg`,
`hmsg`, `ok`, `err` carrying the server's wording, `ping`, `pong`. `ClientCommand`
(`:679`) is what a client sends: `connect` (with the options object as text), `pub`,
`hpub`, `sub`, `unsub`, `ping`, `pong`.

**Encoding.** `encode` (`:710`) writes the header line and, for `pub`/`hpub`, the body
followed by `crlf` (`:701`). A `PUB` count is `payload.size` (`:714-716`); an `HPUB`
header line carries `header.size` and `header.size + payload.size` (`:717-721`).
Counts are integer byte counts, never character counts.

**Two decoders, one grammar.** `decode` (`:922`) is the reference decoder over
`Bytes`: `some (frame, rest)` for a whole frame and the bytes after it, `none` when
more bytes could complete a frame, and an error when the front of the buffer cannot
become one. `decodeSlice` (`:997`) is the one the receive path runs: it scans a
`View` by offsets, so the header line, the suffix and every field are subviews. Both
classify `PING`, `PONG`, `+OK`, then the `-ERR` and `INFO ` prefixes, then the
`MSG`/`HMSG` field patterns; `decodeSlice_refines_decode`
(`Nats/Connection/Invariants/Wire.lean:2701`) states that the view decoder accepts
the same frame shapes and leaves the same remaining bytes.

**Frame ownership.** A completed `MSG` or `HMSG` copies its whole frame once, after
the body and its terminating `\r\n` are confirmed: `ownFrame` (`:529`) copies the
read's leading frame bytes, and `rebase` (`:536`) moves each field view onto that
copy, changing only its backing array and offsets. Subject, sid, reply, header and
payload are therefore ranges of the message's own frame, and moving them copies no
field. An incomplete or malformed frame copies nothing, and a control frame carries
no message fields; only `-ERR` and `INFO` turn their line into a `String`, because
the model carries those as text. The undecoded suffix stays a view of the read.

**The grown receive buffer.** `Buffer` (`:1120`) is one byte array and the live window
`[start, stop)` in it. `Buffer.append` (`:1155`) pushes a read onto the array when the
window already ends it, and otherwise carries only the live suffix forward, so a frame
spanning reads is not copied again per read; `Buffer.view` (`:1130`) is what the
decoder scans, and `Buffer.ofView` (`:1141`) keeps an unfinished suffix as the window.

The reference decoder's helpers are total and kernel-reducible where a proof needs
them:

| helper | line | behaviour |
| --- | --- | --- |
| `byte?` | `:291` | the checked byte accessor; `none` past the end |
| `hasPrefix` | `:748` | byte-wise prefix test, so a literal prefix reduces in the kernel |
| `hasByte` | `:765` | byte-wise membership, used instead of `String.contains` |
| `crlfAt` | `:775` | total: an index whose second byte is past the end reads `false` |
| `lineEnd?` | `:793` | index of the CR ending the line from `start`, or `none` |
| `toLine` | `:803` | UTF-8 check for a header line |
| `decimalFrom` / `decimalNat?` | `:814`, `:833` | structural decimal scan; refuses `_` separators |
| `parseNat` | `:842` | a frame's count field |
| `takeBody` | `:856` | the body by declared length, then its `\r\n` |
| `errorText` | `:910` | the server's text without `-ERR` and the quotes |

The view decoder has the checked, view-relative counterparts it needs:

| helper | line | behaviour |
| --- | --- | --- |
| `viewGet?` | `:87` | the byte at an offset of a view |
| `viewRange` | `:105` | the subview between two clamped offsets, on the same array |
| `lineEndView?` | `:249` | the line's CR by scanning the view |
| `crlfAtView` | `:240` | CRLF at an offset of a view |
| `parseNatView` | `:280` | a frame's count field from a view |
| `viewEqString` / `viewPrefixString` | `:321`, `:313` | byte-wise comparison and prefix test against a literal |
| `viewText?` | `:328` | UTF-8 text of a view, only where the model carries text |
| `viewFields` | `:424` | the space-separated field list of a header line |
| `takeBodyView` | `:510` | the body and the suffix view, with the suffix's size bound |

A body is taken by its declared length and only then checked for its terminator
(`:857-862`), so a payload containing `\r\n` is not cut short. `takeBody` imposes no
maximum body size: the length comes from the peer, so bounding the buffer belongs to
the transport that reads it (`:853-855`). `decimalNat?` is narrower than
`String.toNat?` on purpose: Lean's parser accepts `_` as a digit separator, and a
count on the wire is plain digits (`:829-832`).

**Left to other layers.** The receive path's patience across reads lives in `Buffer`,
but no framing loop or socket lives here: a caller appends a read to the buffer, calls
`decodeSlice`, and keeps the returned suffix. `INFO`'s JSON is passed through as
text, and `CONNECT`'s options are passed through as text; interpreting either is
`Nats.Info`'s and `Nats.Connection`'s job.

## `Nats.Info` — the `INFO` options object

`Nats/Info.lean` reads one JSON object, not JSON in general: the values the client
acts on are top-level strings, numbers and booleans, and a member the client does not
know is skipped whole rather than searched for (`:1-22`).

**The record.** `Info` (`:295-321`) carries `serverId`, `version`, `proto`,
`maxPayload`, `clientId`, `nonce`, and the booleans `authRequired`, `tlsRequired`,
`tlsAvailable`, `headers`, `jetstream`. Every field defaults, so an absent member
keeps the protocol's reading. `Nats.Connection` reads six of them when it builds the
handshake: `tlsRequired`, `authRequired`, `nonce`, `proto`, `maxPayload`, `headers`
(`Nats/Connection.lean:374-388`). The rest are carried in the value and have no
consumer in the machine.

**Scanning.** `skipSpace` (`:38`), `skipString` (`:67`) and `skipValue` (`:146`) are
total, each measured by `buf.size - i`; the string scan consumes an escaped byte pair
so `\"` cannot close a string (`:60-84`), and the value scan balances arrays and
objects while skipping strings inside them (`:135-187`). `members` (`:367`) requires
exactly one top-level object and nothing after it; the recursive `scanMembers` is
private (`:328`). Monotonicity lemmas (`skipSpace_ge` `:50`, `skipString_gt`/`_le`
`:125`,`:133`, `skipValue_ge` `:234`) are what let the scans be measured and what the
`decreasing_by` blocks use.

**Decoding one member.** `decodeString` (`:256`) refuses any string holding a
backslash, rather than decoding an escape by guesswork; `decodeNat` (`:271`) goes
through `Nats.Wire.decimalNat?`, the same scan a frame's count uses; `decodeBool`
(`:281`) accepts `true` and `false` only. A known member with the wrong type is an
error, not a default (`:388-407`), because a wrong limit in `CONNECT` is worse than
refusing the server.

**Left to other layers.** Unknown members are dropped, so nothing downstream can
follow `connect_urls`, `ws_connect_urls` or `ldm`; `parse` has no field for them.

## `Nats.Auth` — credentials and `CONNECT` auth fields

`Nats/Auth.lean` reads the two blocks of a `.creds` file, encodes a user public NKey, and
binds a credential to the authentication fields `CONNECT` carries. It stops at encoding
and binding: it does not verify a JWT signature, derive a public key from a seed, or
implement a signer (`:9-22`).

**Seed.** `Seed` (`:49`) is the NKey type prefix and 32 secret bytes; `seedPrefixByte`
is `144`, `userSeedType` is `160` (a user seed begins `SU`), and `seedKeyBytes` is 32
(`:76-82`). `decodeBase` (`:115`) is canonical only: padding, a character outside the
alphabet, a length that does not end on a byte boundary and non-zero spare bits are
all refused (`:84-141`). `crc16` (`:159`) is CRC16/XMODEM over prefix, type and key.
`decodeSeed` (`:236`) checks the 36-byte size, the prefix, the user type and the
little-endian checksum, and returns only the key bytes (`:236-256`).

**Public NKey encoding.** `userPublicPrefixByte` (`:174`) is the user type byte, and
`encodeUserPublicNKey` (`:217`) writes the prefix, the 32 raw Ed25519 bytes and a
little-endian CRC16/XMODEM as unpadded base32, refusing any other key length
(`:167-224`). The base32 alphabet and the checksum are this module's, not the optional
package's.

**JWT.** `jwtSubject` (`:269`) splits the token into three base64url segments, decodes
all three for validity, and reads the payload with `Nats.Info.members`, so only a
top-level `sub` counts: a nested `sub` is not this JWT's subject and a duplicate is
ambiguous rather than last-wins (`:258-289`).

**Creds text.** `parseCreds` (`:396`) requires exactly one JWT block and exactly one
seed block, in either order, each with one line of non-whitespace text; a second
block, a nested or unclosed marker, an unknown marker, or an end without a begin is an
error (`:291-405`). CRLF line endings are read. The subject stays part of the parsed
credential; `jwtAuth` does not send it as `nkey`.

**Auth fields.** `Signer` (`:415`) is `Seed → String → Except String String`; it is a
seam, and `sig` is whatever it returns. `AuthFields` (`:427`) is an ordered list of
member names and text. `tokenAuth` (`:463`) yields `auth_token`; `userPasswordAuth`
(`:474`) yields `user`, `pass`; `nkeyAuth` (`:492`) yields `nkey`, `sig`, with the
public key supplied by the caller because deriving it needs Ed25519; `jwtAuth` (`:511`)
yields `jwt`, `sig` when the credential is seeded and `jwt` alone when it is a bearer
token, never emitting `nkey`. An empty JWT is refused; a seeded JWT needs a nonempty
nonce and a signer, while a bearer JWT ignores both (`:407-527`).

**The results.** `jwtAuth_seeded_success_fields` (`:529`) says a successful seeded
`jwtAuth` has a nonempty signature, a nonempty JWT and nonce, the signer's exact result,
and `fields = [("jwt", jwt), ("sig", signature)]`; `jwtAuth_bearer_success_fields`
(`:570`) says a successful bearer `jwtAuth` has a nonempty JWT and
`fields = [("jwt", jwt)]` for any nonce and signer;
`decodeSeed_bad_crc_names_checksum` (`:608`) says every structurally valid user seed
with a bad CRC is refused with a reason containing `checksum`, stated as the
decomposition `pre ++ "checksum" ++ post` over the predicate
`userSeedBytesWithBadCrc` (`:592`). The two JWT statements have concrete `example`
declarations (`NatsTest/Auth.lean:487`, `:507`).

## `Nats.Connection` — the protocol machine

`Nats/Connection.lean` is the client's half of an exchange as data: a `State` and one
input give a next `State` and an ordered effect list. It opens no socket, reads no
clock, and does not reconnect, replay subscriptions or buffer publishes across a drop
(`:8-16`).

**State and effects.** `Phase` (`:68`) is `awaitingInfo`, `connected`, `draining`,
`closed`, `failed`; only the last two are terminal. `State` (`:297`) holds `phase`,
`credential`, `signer`, `policy`, `subscriptions`, `pendingFlushes`, `nextFlush`,
`buffer` and `carrierTlsEstablished`, the last being the transport's fact rather than
the machine's. `Effect` (`:129`) is `send`, `deliver`, `flushAcked`, `report`, `closed`.
`Outcome` (`:323`) pairs a state with its effects. `Subscription` (`:89`) keeps
subject, queue group, sid, delivered count and `UNSUB` limit; `Delivery` (`:108`) keeps
subject, sid, reply subject, optional header and payload, each a `View` of the
message's own frame.

**Start and greeting.** `start` (`:335`) is a machine awaiting `INFO`, holding the
credential and signer; its `carrierTlsEstablished` starts false because the machine
speaks no TLS, and only a transport that completed a verified handshake sets it
(`:319`, `:335`). `handshake` (`:374`) refuses an `INFO` under `tlsDemandUnmet` (`:360`) —
a TLS demand over a carrier that established none, or authentication with no
credential — before emitting anything; otherwise it
binds the credential's fields through `Nats.Auth`, records
`OutboundPolicy { maxPayload, proto, headers, echo := proto < 1 }`, and sends one
`CONNECT` (`:374-393`). `connectOptions` (`:245`) writes the mandatory members first
and in fixed order — `verbose:false`, `pedantic:false`, `tls_required` from the
carrier's fact, `lang:"Lean"`, `version:"0.1.0"`, `protocol:1` — then `echo:false`
when the server speaks protocol 1 or later, then `headers:true` and
`no_responders:true` when the server announced header support, then the auth fields
in their bound order (`:245-259`). Auth values are escaped as JSON strings
(`:192-208`), because a token or password may carry a quote.

**Frames.** `step` (`:521`) dispatches on phase: a terminal machine ignores every
frame; before the greeting only `INFO`, `-ERR` and `+OK` are meaningful, and `PING`,
`PONG`, `MSG` or `HMSG` end the connection (`:521-529`). In `connected` and
`draining`, `applyFrame` (`:501`) updates on `INFO`, delivers `MSG`/`HMSG`, answers a
server `PING` with `PONG`, settles a flush on `PONG`, drops `+OK`, and classifies
`-ERR` through `complaint`. `stepAll` (`:543`) folds frames in order, so a frame that
ends the connection is followed by nothing.

**Server errors.** `isRecoverable` (`:177`) lists the recoverable class by prefix —
`Invalid Subject` and the two permission violations — so an error this client does not
classify is fatal. `complaint` (`:393`) turns a recoverable error into a single
`report` and keeps the state; anything else goes through `failure` (`:344`), which
leaves a terminal state alone and otherwise records `failed cause` with one `closed`
effect.

**Deliveries and flushes.** `deliver` (`:423`) routes to the sid the frame names
through `findSubView` (`:407`), ends the connection on an unknown sid, and retires a
subscription after the delivery that reaches its `UNSUB` limit. The emitted `Delivery`
is built from the views the frame already carries, so it copies no message bytes; that
is the `deliver_emits_exact_views_after_sub_lookup` result. `acknowledged` (`:453`)
settles exactly the oldest pending flush and, in `draining`, closes when it settles the
last one; a `PONG` with nothing outstanding settles nothing.

**Later `INFO`.** `update` (`:475`) parses the object and applies the `max_payload` it
carries, keeping the previous limit when the frame omits it. It rebuilds no
`CONNECT`: what the handshake said about protocol generation and headers is already on
the wire. Advertised addresses are never read, because `Nats.Info` drops them.

**Caller commands.** `requireConnected` (`:600`) is the phase gate, and its refusals
name the phase. `publish` (`:616`) checks `payload.size` against the known limit before
emitting anything and returns no effects on refusal. `subscribe` (`:629`) refuses an
empty or duplicate sid. `unsubscribe` (`:647`) drops the subscription or records the
message limit, and still writes the command because the server counts its own
deliveries. `flush` (`:670`) numbers the flush and appends it to the queue. `close`
(`:684`) closes at once before the greeting, closes at once when no flush is
outstanding, enters `draining` when one is, and refuses the phases that are already
ending or ended. Nothing is sent by `close`: the protocol has no close command.

**Reads to frames.** `feed` (`:577`) refuses a terminal connection, appends the read to
the buffered window through `Buffer.append`, applies the frames through `stepAll`,
keeps any unfinished suffix as `Buffer.ofView leftover`, and ends the connection with
the decoder's reason when the front of the window can never become a frame. The
splitter `takeFrames` (`:561`) is private and total: it recurses on the decoded
remainder, and `termination_by buf.size` is discharged by the size bound `decodeSlice`
carries in its own return type (`:567-568`).

`DecodeTrace` (`:718`) records what the view decoder does to a window — stop
incomplete, stop malformed, or take one frame and continue — and
`feed_refines_decoded_frames` (`:843`) proves that the frames `feed` applies are
exactly a trace's frames, that a malformed tail appends the close after the effects of
the valid prefix, and that the appended failure effects contain no `Send`. Concrete
witnesses for all three branches sit beside it (`:1041-1085`).

## `Nats.Headers` — the `HMSG` header block, as views

`Nats/Headers.lean` parses the view an `HMSG` carries in front of its payload:
the `NATS/1.0` line, an optional three-digit status with its description, zero
or more `key: value` lines, and one terminating blank line (`:1-29`). It is
byte-structural: the status description, keys and values stay `View`s of the
supplied segment, so a duplicate key keeps both occurrences in wire order, no
declared length is trusted, and the parse copies no field.

**Values.** `HeaderStatus` (`:172`) is a code and its description view;
`HeaderBlock` (`:190`) is an optional status and ordered `View × View` pairs;
`HeaderError` (`:224`) names the refusal — bad version, malformed or
unterminated status, an empty or invalid description, truncation, trailing
bytes, a missing separator, an empty or invalid key, an invalid value.
`isNoResponders` (`:253`) is `status.code == 503`.

**Bounds and ranges.** Every scan carries fuel no greater than the bytes the
segment still has (`allFrom` `:68`, `crlfFrom` `:93`, `findByteFrom` `:130`),
and each field pair is cut from the supplied segment (`fieldKey` `:259`,
`fieldValue` `:263`); a status description is a range too (`statusDescription`
`:296`). `parseHeaders` (`:365`) accepts the statusless form and the status
form, then requires the terminating blank line with nothing after it. The
gate's `parseHeaders_sound_bounds` proves a successful parse is `WellFormed` and
its field count is at most the segment size
(`Nats/Client/Invariants/Headers.lean:215`); `parseHeaders_views_within_raw`
(`Nats/Connection/Invariants/HeaderViewOwnership.lean:170`) proves every
description, key and value is a range of the segment it was handed (an absent
status, or one with no description, uses the empty default). Literal witnesses
parse the no-responders block and a statusless block with duplicate keys
(`Nats/Client/Invariants/Headers.lean:298`, `:314`).

**Left to other layers.** It does not decide whether a block is fatal or what a
503 means for a request. `Nats.Client.Session` ends on a parse error and
`Nats.Client.Request` turns a 503 into `RequestError.noResponders`. The segment
it receives is a range of the message's own frame, so its output ranges are too;
that link belongs to the `HMSG` decode-ownership result, not this module.

## `Nats.Msg` — a delivered message

`Nats/Msg.lean` is the delivery-facing value: `Msg` (`:37`) holds `subject`,
`reply`, an optional parsed `Headers.HeaderBlock` and `payload`, each byte field
a `View` of the message's own frame copy. It is not the wire shape —
`Nats.Wire.Msg`/`HMsg` are what the decoder produces — and a plain `MSG` has
`headers := none`, which is not the same as a header block that failed to parse.
That own copy is what lets a message survive the transport reusing its read
buffer. The derived `BEq` compares views by copying each one, so it serves the
byte-level checks and the literal witnesses; no runtime path compares messages.

## `Nats.Subject` — subjects, queue groups and inboxes

`Nats/Subject.lean` is the name grammar, with no state and no clock.

- `isTokenChar` (`:29`) accepts printable, non-whitespace ASCII except `.`, `*`
  and `>`; `isToken` (`:34`) requires one or more such characters.
- `splitTokens` (`:55`) splits at periods and keeps empty pieces, so `a..b` and
  a leading or trailing period yield an empty token and are refused.
- `isPublishSubject` (`:121`) accepts nonempty tokens with no wildcard;
  `isSubscribeSubject` (`:140`) allows `*` as a whole token anywhere and `>`
  only as the last (`validSubscribeTokens` `:133`).
- `isQueueGroup` (`:144`) is one token; `inbox` (`:152`) is
  `prefix.id.counter`, with `defaultInboxPrefix` (`:147`) equal to `INBOX`.

`valid_subject_tokens_sound` (`Nats/Client/Invariants/Subject.lean:100`),
`publish_subject_has_no_wildcards` (`:114`) and `inbox_injective_counter`
(`:132`) are the gated results; the witnesses instantiate literal subjects and
inboxes (`:146-176`). The formatter assumes valid prefix and id tokens: the
session validates the caller's inbox id and uses the fixed `INBOX` prefix, and
does not validate an arbitrary prefix.

## `Nats.Subscription` and `Nats.Options` — bounded queue state

`Nats/Subscription.lean` is a subscription's delivery state. `QueuePolicy`
(`:29`) is `dropNewest`, `dropOldest` or `block`; `Options` (`:46`) holds
`queueCapacity` (default 64), the policy (default `dropNewest`) and an optional
`queueByteCap`; `Options.valid` (`:58`) requires capacity at least one, so no
configuration is unbounded.

`Subscription` (`:106`) holds the subject, optional queue group, sid, the FIFO
`queue`, at most one `blocked` message, the `received`, `delivered` and
`dropped` counters, the `slowConsumerArmed` latch and the `closed` flag.
`blockedCount` (`:130`) is zero or one, `queueBytes` (`:134`) sums the encoded
sizes of the queue, and `Subscription.close` (`:139`) sets the terminal flag
while keeping the queued messages, which a closed subscription will not deliver.

`HeaderBlock.encodedSize` (`:67`) and `Msg.encodedSize` (`:86`) define the bytes
a message counts toward the byte cap: the canonical encoding of its header block
plus its payload, and `messageBytes` (`:92`) sums a list. The cap is never a
`String` length.

## `Nats.Request` — a request's outcome

`Nats/Request.lean` declares `RequestError` (`:23`) — `timeout`, `noResponders`
or `closed (cause : Option String)` — and the public `RequestResult` (`:34`),
definitionally `Except RequestError Msg`. A deadline is an input; no clock is
read.

## `Nats.Client.Inbound` — the inbound payload limit

`Nats/Client/Inbound.lean` walks the frames a read produces and enforces the
payload limit the connection carries at each frame. `payloadOf` (`:39`) picks a
`MSG`/`HMSG` payload as a `View`, `Live` (`:51`) says a nonterminal connection, and
`guarded` (`:61`) compares the payload's size with `state.policy.maxPayload`
before the connection's own `step`. An over-limit payload ends the client with
`oversizedCause` (`:46`) and no later effect; `step` (`:78`) leaves a terminal
connection inert. `run` (`:105`) records each delivery with the limit carried
before its frame, `feedFrames` (`:117`) is the outcome, and `takeFrames` (`:130`)
is the frame walk over `decodeSlice`, terminating on the size bound the decoder
carries in its return type. `readBytes` (`:144`) appends a read to the buffer and
keeps the unfinished suffix, `feedLog` (`:164`) keeps the delivery log, and
`feed` (`:178`) is its outcome.

The gate's `delivered_payload_within_carried_max_payload`
(`Nats/Client/Invariants/Payload.lean:442`) bounds every logged delivery, with
`hlog` tying the log's deliveries to the outcome's effects.
`oversized_payload_fails_before_effects` (`:539`) proves the one fatal close and
the failed phase.

## `Nats.Client.Queue` — queue transitions and accounting

`Nats/Client/Queue.lean` is the bounded FIFO's transition relation.
`QueueEvent` (`:40`) is `slowConsumer sid` or `suspended sid`; `Options` gains
`hasItemRoom` (`:62`), `fits` (`:66`), `hasByteRoom` (`:72`), `hasRoom` (`:77`),
`hasRoomIn` (`:82`) and `hasSpace` (`:87`).

`receive` (`:131`) accepts an arrival, drops it under `dropNewest`, attempts
exactly one head eviction under `dropOldest` (committing only when the arrival
then fits), or fills the single `block` slot. An arrival while `block` is
occupied is counted received and dropped, leaving the queue and pending message
unchanged. `deliver` (`:223`) returns the head and promotes the blocked message
when room returns. `Step` (`:254`) is a receive or a dequeue; `run` (`:325`)
applies a trace, and `receiveAll` (`:330`) is the receive-only trace.
`queue_accounting_conserved` (`:421`) keeps `received = delivered + dropped +
queued + blocked` from a valid initial equation. A `Msg` the receive path accepts
is retained unchanged — in the queue or in the one `block` slot — which is
`QueueOwnership.deliverTo_queue_retains_exact_msg`
(`Nats/Client/Invariants/QueueOwnership.lean:37`).

The gate registers `queue_length_bounded`
(`Nats/Client/Invariants/Queue.lean:183`), `delivered_is_fifo_subsequence`
(`:256`), `slow_consumer_event_edge_triggered` (`:574`),
`closed_state_no_delivery` (`:639`) and
`receive_blocked_arrival_is_counted_drop` (`:651`). The slow-consumer theorem is
stated over `SlowConsumerEpisode` (`:488`): it proves one report across the
episode and binds the final latch to the queue's space.

## `Nats.Client.Request` — the request tracker

`Nats/Client/Request.lean` holds the instances still waiting. `Settlement`
(`:52`) is a handle, its inbox sid and its `RequestResult`; `Effect` (`:67`) is
`subscribe`, `publish`, `unsubscribe` or `settle`; `Pending` (`:85`) is a
handle, inbox and sid; `State` (`:100`) keeps `pending` in request order and the
monotone `nextHandle`, `nextInbox` and `nextSid` counters.

`request` (`:145`) allocates from `Started` (`:132`), building
`INBOX.<inboxId>.<counter>` and the sid, and emits `SUB` then `PUB`.
`respond` (`:174`) settles only the instance whose exact inbox the message
names, `timeout` (`:188`) only the named handle, and `close` (`:203`) every
pending instance with the close's cause. Removal of the pending entry is the
fence, so a later answer or deadline does nothing. A settlement carries one
unsubscribe of its inbox, and `settledResult` (`:163`) carries the answer
itself: `.ok msg`, or `.error .noResponders` for a status-503 block. The message
is the one the delivery path built, not a copy of its fields, which is
`RequestOwnership.deliverTo_request_settlement_preserves_msg`
(`Nats/Client/Invariants/RequestOwnership.lean:29`).

The gated results are `request_settles_at_most_once` (`:328`),
`late_response_is_discarded` (`:338`), `late_timeout_is_noop` (`:345`),
`status503_settles_noResponders` (`:352`),
`close_settles_every_pending_request` (`:366`) and
`settlement_unsubscribes_inbox_once` (`:419`). The first is stated over a
tracker with distinct pending handles, each below `nextHandle`.

## `Nats.Client.Session` — the pure client session

`Nats/Client/Session.lean` composes the connection, the client interests and the
request tracker; it has no transport, clock, randomness or `IO` (`:1-80`).

**Values and effects.** `Event` (`:97`) is `report`, `slowConsumer` or
`suspended`; `Effect` (`:121`) is `send`, `deliver sid msg`, `event`, `settle`
or `closed cause`. `Phase` (`:143`) is `open`, `draining` or `closed cause`;
`Interest` (`:163`) pairs a `Subscription` with its `Options`; `State` (`:176`)
holds the connection, interests, request state, phase and `nextSid`;
`Outcome` (`:189`) is a state and an ordered effect list. `CommandError` (`:203`)
names each invalid command input, `ConnectError` (`:232`) the TLS-required,
auth-required and credential refusals; `tlsRequired` is refused only under
`Connection.tlsDemandUnmet`, so a carrier that established verified TLS answers
the same greeting. Effect projections are
`deliveriesOf`/`eventsOf`/`settlementsOf`/`closesOf`/`sendsOf` (`:245-277`).

**Inputs.** `connect` (`:539`) applies a greeting and refuses a TLS demand the
carrier did not meet, or missing credentials, before any effect; `feed` (`:635`)
applies server bytes, buffering an
unfinished frame in the connection's grown buffer; `publish` (`:647`), `subscribe`
(`:668`), `unsubscribe` (`:697`), `request` (`:753`), `drain` (`:1080`) and `close`
(`:1097`) are the commands; `onTimeout` (`:1111`) and `onDrainDeadline` (`:1125`) are
the caller's deadlines. `Input` (`:1133`) and `stepInput` (`:1158`) expose the trace
surface, where a refused command contributes no effect; `run` (`:1200`) applies a
trace.

**Routing and close.** `deliverTo` (`:350`) settles a pending request by exact
inbox, otherwise `receiveInto` (`:294`) queues into the sid's subscription. It
builds the `Msg` once from the connection delivery's views, so the route it takes
copies no message field. `dequeueInto` (`:314`) hands over a queue head only while
open. `retire` (`:395`) implements clean versus fatal close queue reconciliation,
`settleForClose` (`:373`) the request settlements, `closeConnection` (`:434`) the
connection state, and `closeReconcile` (`:450`) the ordered settlements, deliveries
and one close. `finishDrain` (`:520`) closes a draining session once its flush and
requests are done.

**Its theorems.** The gate registers eleven session results
(`Nats/Client/Invariants/Session.lean`): `failure_channel_exclusive` (`:2829`),
`transition_failure_complete` (`:3983`), `invalid_command_has_no_effect`
(`:2627`), `connect_refusal_is_typed` (`:2657`),
`connect_accepts_verified_carrier` (`:2681`),
`report_and_drop_preserve_phase` (`:4006`), `request_failure_is_local`
(`:2701`), `drain_rejects_new_interest` (`:2717`),
`drain_emits_queued_messages_and_closes_once` (`:2529`),
`caller_close_is_clean` (`:2568`) and
`terminal_no_delivery_or_send_after_close` (`:2758`), plus the five dequeue
results at `:4098-4284`. `Accounted` (`:46`), `QueuesEmpty` (`:49`),
`queuedMessages` (`:53`) and the delivered/dropped projections are stated here
rather than in the model.

## `Nats.Client` — the model's public entry point

`Nats/Client.lean` imports the model's parts and declares `Nats.Event` as an
abbrev of `Nats.Client.Session.Event` (`:51`). Its docstring is the map of the
public names: `Nats.Msg`, `Nats.Subscription`, `Nats.Options`, `Nats.Event`,
`Nats.RequestError` and `Nats.Headers.HeaderError`. The lower-level
`Nats.Connection.Subscription` is a distinct declaration — the machine's sid
table — not an alias.

## The JetStream base layer

`Nats/JetStream/` is a pure base layer for the JetStream phase: the configuration
values, the administration exchanges, the acknowledgement vocabulary, the
consumer's acknowledgement bookkeeping, a pull consumer's request and typed
outcomes, and the receive machine that counts one batch, as values and functions.
It opens no socket,
starts no task and runs no exchange. Its JSON modules are not in `Nats.lean`'s import
graph; the root imports only the group's axiom gate (`Nats.lean:26`). The two
umbrellas, `Nats/JetStream/Config.lean` (`:12-14`) and `Nats/JetStream/Api.lean`
(`:11-13`), import their leaves and add no definitions; the compile-only coverage
module under `NatsTest/` is what puts them in a default build
(`NatsTest/JetStream/Umbrellas.lean:10-14`).

### `Nats.JetStream.Types` — the policy values

`Nats/JetStream/Types.lean` holds the six closed sets of wire spellings a
configuration carries: `RetentionPolicy` (`:28`), `StoragePolicy` (`:57`),
`DiscardPolicy` (`:82`), `AckPolicy` (`:111`), `DeliverPolicy` (`:144`) and
`ReplayPolicy` (`:184`). Each policy has `wireValues`, the accepted spellings in
protocol order, `toWire` and `ofWire`, so a caller compares against the protocol's
string rather than a Lean constructor name. The module imports nothing: it holds no
`Lean.Data.Json`, which is what lets the consumer model import it without a JSON
library (`:10-16`).

The sets are the spellings this layer supports, not every value a server accepts.
`AckPolicy` omits the server's `flow_control` (`:120-122`); `DeliverPolicy` omits
`last_per_subject` and the `undefined` compatibility spelling for `all`
(`:157-161`). `AckPolicy.ofWire`'s fallthrough is written `Option.none` (`:135`), so
the constructor named `none` cannot capture an unknown spelling. The configuration
modules that own a policy's JSON define its `ToJson` and `FromJson` instances, which
wrap `toWire` and `ofWire`.

### `Nats.JetStream.Config.Stream` — a stream's configuration

`StreamConfig` (`:45`) holds the modeled stream settings with the wire object's field
names: `name`, `subjects`, `retention`, `storage`, the five signed limits
`max_consumers`/`max_msgs`/`max_msgs_per_subject`/`max_bytes`/`max_msg_size` (with
`-1` the unlimited sentinel), `max_age`, `discard`, `num_replicas`, `no_ack` and
`duplicate_window`. Durations are integer nanoseconds, and the replica key is
`num_replicas`, not `replicas` (`:12-16`).

`StreamConfig.ofJson?` (`:224`) requires only `name`; a member it does not model is
skipped whole, while a modeled member of the wrong type is a typed error. An absent
or empty `subjects` becomes `[name]` (`:229-234`), the policy members default to
`limits`, `file` and `old` (`:235-243`), the signed limits normalize a zero to `-1`
(`limitMember`, `:187`), `num_replicas` normalizes a zero to `1` (`natMember`,
`:196`), and `max_age` defaults to `0`. An absent or zero `duplicate_window` decodes
as `defaultDuplicateWindow` (`:167`), two minutes, clamped to a shorter nonzero
`max_age` by `duplicateWindowDefault` (`:173`); an explicit nonzero window above a
nonzero `max_age` is refused (`:252-253`). `toJson` (`:279`) writes every modeled
member, so the record's values are what re-encodes.

The policy `FromJson` instances (`:102-121`) accept exactly the policy's
`wireValues`; an unsupported spelling is refused with the accepted list named.

### `Nats.JetStream.Config.Consumer` — a consumer's configuration

`ConsumerConfig` (`:57`) holds the modeled consumer settings: `name` and
`durable_name` as `Option String`, the three policy members `ack_policy`,
`deliver_policy` and `replay_policy`, and the other optional settings
`opt_start_seq`, `opt_start_time`, `ack_wait`, `max_deliver`, `filter_subject`,
`deliver_subject`, `deliver_group`, `max_ack_pending` and `max_waiting`.

`ConsumerConfig.ofJson?` (`:224`) requires no member. The policies default to
`none`, `all` and `instant` (`:231-237`); an absent `Option` member is `none`; and
`max_deliver`, `ack_wait`, `max_ack_pending` and `max_waiting` decode a present zero
as `none` as well (`:235-242`), leaving the server's contextual default in place. A
present `null` is a wrong-typed member rather than `none` (`:13-22`). The two name
members must agree when both are present (`checkNames`, `:208`). `toJson` (`:272`)
omits every `none` member, which is the wire form of no override. The policy
`FromJson` instances (`:117-136`) refuse every spelling outside the supported set,
including `flow_control`, `last_per_subject` and `undefined` (`:27-33`).

### `Nats.JetStream.Api.Error` — the shared error object

`ApiError` (`:28`) is `code : Int`, an optional `err_code : UInt16` and an optional
`description : String`. `ApiError.ofJson?` (`:73`) requires `code`, decodes `err_code`
as a number no greater than `maxErrCode` (`:66`, `:82-85`) rather than wrapping it,
and takes `description` when it is a string; a member the record does not model is
ignored. `toJson` (`:99`) writes only the members the value holds. The stream and
consumer administration responses and the publish acknowledgement all decode their
failure through this one type.

### `Nats.JetStream.Api.Stream` — stream administration

The subjects are `$JS.API.STREAM.CREATE.{stream}`, `.INFO.{stream}` and
`.DELETE.{stream}` (`:62-71`), built by `StreamSubject.subject?` (`:55`), which
refuses a stream name that is not one `Nats.isToken`. `CreateRequest.make?` (`:129`)
also refuses a configuration whose `name` names another stream, and its `body`
(`:136`) is that configuration's JSON. `InfoRequest.body` (`:161`) sends the empty
object when the request carries no options, or an object with only the present
`deleted_details`, `subjects_filter` and `offset` members (`:93-103`).
`DeleteRequest.body` (`:183`) sends the empty object.

Every response must carry a string `type` (`envelope`, `:342`). A present `error`
decides the failure before the type is compared (`:377-381`), because a
pre-dispatch failure can carry a generic system-response type. Otherwise the `type`
must be the operation's own literal — `stream_create_response`,
`stream_info_response` or `stream_delete_response` (`:368`, `:411`, `:452`) — and
the success members are decoded. `StreamState` (`:251`) carries the message and byte
counts, first and last sequence, consumer count and first/last timestamps. The
create response (`:295`) carries `config`, `created`, `state`, `ts` and an optional
`did_create` that means `false` when absent (`:388-391`). The info response (`:312`)
adds `total`, `offset` and `limit`; the delete response (`:330`) carries `success`.

### `Nats.JetStream.Api.Consumer` — consumer administration

The subjects are `$JS.API.CONSUMER.CREATE.{stream}.{consumer}`, `.INFO` and
`.DELETE` (`:66-75`), and both final tokens must be `Nats.isToken` (`subject?`,
`:57`). `CreateRequest.make?` (`:125`) refuses a body whose `stream_name` differs
from the subject's stream, and a configuration whose `name` or `durable_name` names
another consumer (`:107-133`); the body (`:137`) is exactly
`{stream_name, config, action:"create"}`. The info and delete bodies are the empty
object.

`SequenceInfo` (`:258`) is `consumer_seq`, `stream_seq` and an optional
`last_active`. `ConsumerInfo` (`:287`) is the consumer description both create and
info return: `stream_name`, `name`, `created`, `config`, `delivered`, `ack_floor`,
`num_ack_pending`, `num_redelivered`, `num_waiting`, `num_pending` and `ts`. The
response decoders use the same envelope rule as the stream ones — string `type`,
error first, then the operation's literal `consumer_create_response`,
`consumer_info_response` or `consumer_delete_response` (`:384`, `:419`, `:453`) —
and a delete response carries `success`.

### `Nats.JetStream.Ack.Protocol` — acknowledgement subjects and bodies

`AckAddress` (`:50`) is the seven fields an acknowledgement subject carries:
`stream`, `consumer`, `delivery`, `streamSeq`, `consumerSeq`, `timestamp` and
`pending`. `AckAddress.parse` (`:122`) selects the ADR-37 form by token count: the
v1 form is exactly nine tokens, the v2 form at least eleven, and ten is neither. In
the v2 form the domain (`_` when absent), the account hash and any extension tokens
after `pending` are opaque and unvalidated. The stream and consumer names must each
be one subject token (`tokenField`, `:88`), and every numeric field is ASCII decimal
only (`decimal?`, `:72`); the timestamp is Unix nanoseconds.

`AckKind` (`:147`) is `ack`, `nak`, `nakWithDelay nanos`, `inProgress` or `term`, and
`AckKind.body` (`:162`) writes its exact bytes: `+ACK`, `-NAK`,
`-NAK {"delay": <decimal>}` with one space after the colon, `+WPI` and `+TERM`. The
module imports `Nats.Subject` and `Nats.Wire` and carries no JSON.

### `Nats.JetStream.Ack` — the publish acknowledgement

`PubAck` (`:32`) is the stream name, the stored message's sequence and a `duplicate`
flag. `PubAckResult` (`:43`) is `.ok PubAck` or `.error ApiError`.
`PubAckResult.ofJson?` (`:87`) decodes a present `error` member as the failure
outcome first, even when the object also carries a stream name and `seq: 0`;
otherwise `stream` and `seq` are required and `duplicate` defaults to `false`
(`:100-106`). The acknowledgement has no `type` discriminator, so none is required
or validated, and unmodeled members such as `domain`, `val`, `batch` and `count` are
ignored (`:11-16`).

### `Nats.JetStream.Consumer` — ack-pending and redelivery bookkeeping

`Delivery` (`:27`) is a pending delivery's stream sequence, delivery count and
acknowledgement subject; `State` (`:37`) is the pending list; `State.wellFormed`
(`:44`) says no two pending records share a stream sequence; `Input` (`:49`) is a
delivery arriving or an acknowledgement for a sequence; and `step` (`:67`) is the
transition under an `AckPolicy`.

Under `explicit` and `all`, a delivery whose sequence is already pending refreshes
that record in place — its count and acknowledgement subject change and its position
does not — and a new sequence is appended (`:68-73`). An acknowledgement under
`explicit` removes exactly its own sequence; under `all` it removes every pending
sequence at or below the acknowledged one (`:77-85`). Under `none` the consumer keeps
no bookkeeping, so either input leaves the state unchanged (`:75`). The model is pure
and carries no proof field; its invariant is a statement about the states it
produces (`:16-18`).

### `Nats.JetStream.Fetch` — a pull request and its typed outcomes

`Nats/JetStream/Fetch.lean` holds what a pull consumer's request is and what a reply
on its inbox means. It imports `Nats.Msg` and no JSON library.

**The request.** `FetchRequest` (`:41`) is `batch` — required, the number of messages
wanted — beside the overrides `expires`, `no_wait`, `max_bytes` and
`idle_heartbeat`; the two durations are nanoseconds, the server's wire unit, and
every optional is an override whose absence leaves the server's default.

**The reply.** `Status` (`:60`) is the status a reply carries instead of a delivery:
`noMessages` (404), `requestTimeout` (408), `consumerDeleted` (409), `idleHeartbeat`
(100) and `unknown code description` for any other code, each keeping the status
line's exact description bytes. `Status.endsBatch` (`:78`) is the one nonterminal
case: an idle heartbeat neither ends the batch nor fills a slot. `Classification`
(`:86`) is a delivery or a status; `classifyStatus` (`:98`) maps a parsed code to its
constructor and `classify` (`:112`) reads a delivered message's header block, so a
message with no block or no status is a delivery and a status reply is never one.
`Batch` (`:125`) is the retained messages in arrival order with the status that ended
the batch, when one did.

**Left to other layers.** The request is not an exchange: this module names no
subject to publish on, sends nothing and reads no clock. Its JSON body is the leaf
module below, and the counting decision is the receive machine's.

### `Nats.JetStream.Fetch.Json` — the request's JSON body

`Nats/JetStream/Fetch/Json.lean` is the leaf module that imports `Lean.Data.Json` for
this model, and it is outside `Nats.lean`'s import graph like the configuration JSON.

`FetchRequest.ofJson?` (`:76`) requires `batch` and refuses a value below one, reads
the three numeric optionals and `no_wait` when present, and ignores a member the
record does not model; a wrong-typed member and a document that is not an object are
refusals naming the member and the value it saw. `optionalNat` (`:58`) keeps a present
zero rather than reading it as an absent member, and `asNat` (`:42`) refuses a negative
or non-integral number rather than wrapping it to `Nat`. `ofJsonString?` (`:97`) parses
first. `toJson?` (`:111`) writes `batch` always, omits every absent optional and
writes `no_wait` only when true; it returns an error for a `batch` below one, so a
request the server would refuse cannot be written as JSON at all, and no total
`ToJson FetchRequest` instance exists to bypass that check. `FromJson FetchRequest`
(`:123`) is the decoder.

**Left to other layers.** The encoding stops at the JSON value: converting it to bytes
and publishing it on `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` is a transport's
business.

### `Nats.JetStream.Fetch.Receive` — the receive machine

`Nats/JetStream/Fetch/Receive.lean` owns the counting decision between a fetch's
replies: which received messages a batch retains, when a status ends it, and what an
adapter hands back.

`State` (`:43`) is the caller's `request`, the retained `messages` as an `Array Msg`,
and the `status` that ended the batch when one did; `State.initial` (`:54`) is the
request and nothing else, `State.finished` (`:58`) says a terminal status has ended it,
and `State.hasRoom` (`:63`) is the retained count below the request's batch. `Event`
(`:67`) is a received message to classify or an already-classified status.
`recordStatus` (`:77`) records a terminal status once and ignores a later one and any
heartbeat; `acceptDelivery` (`:84`) appends only while the batch is open and has room;
`stepMessage` (`:91`) classifies a received message into one of those two branches and
`step` (`:97`) is the same for one event. `State.toBatch` (`:104`) converts the array
to the ordered list-valued `Batch` once, carrying the recorded status.

The array is the representation choice: counting is `Array.size` and an accepted
delivery appends in amortized constant time, so filling a batch does not re-copy the
messages already retained. The transition is total and pure — it never reads or writes
the wire and changes no component of `State.request`. Its proof is
`Nats.JetStream.Invariants.FetchReceive.step_preserves_batchBound`, resolved in the
[proof map](proofs.md#the-fetch-receive-result).

**Left to other layers.** The machine decides and counts; subscribing to the reply
inbox, publishing the request, racing a deadline and withdrawing the subscription are
the transport adapter's, and the deadline is the caller's own clock.

### `Nats.JetStream.Invariants` — the JetStream axiom gate

The module imports the connection gate for the audit command, the consumer model, its
three result modules and the fetch receive result (`:11-16`), then registers five
theorem names at `:20-25`.
`Nats.lean:26` imports it, so the default library build audits them with the same
allowlist and report as the other gates. The declarations and witnesses are resolved
in the [proof map](proofs.md#the-jetstream-model-results) and its
[fetch receive result](proofs.md#the-fetch-receive-result).

**Left to other layers.** No completion-paced JetStream service runtime (push or
pull), no client publish-with-ack wrapper or submit-and-wait composition, no KV or blob,
and no transport or `IO` in these modules. An administration request stops at
constructing a subject and a JSON object, an acknowledgement stops at its bytes, and a
batch stops at the values the machine retains; carrying any of them is a client's
business. The transport packages add the two one-shot primitives a pull needs —
`Client.publishWithReply` and `Client.fetch` — and no check in this group contacts a
broker, so nothing here establishes a server's response to any JetStream exchange.

## `Nats.Service.Handler` — the handler and its answer

`Nats/Service/Handler.lean` is the vocabulary of a service subject: what a
service promises about its answers, and the responder that keeps the promise. It
imports `Nats.Wire` and `Nats.Subject` and nothing else.

**Values.** `Contract` (`:39`) is `accepts : Wire.Bytes → Bool` and
`relates : Wire.Bytes → Wire.Bytes → Prop`: whether a request payload is taken at
all, and which response payloads satisfy the contract for a request payload. The
two are separate so a refusal and a wrong answer stay different failures.
`Answer` (`:51`) is the bytes to publish for one payload together with
`satisfies : contract.relates payload bytes`, so the correctness proof travels in
the value. `Handler` (`:62`) is an exact subject key, a `Contract`, and
`respond : (payload : Wire.Bytes) → contract.accepts payload = true →
IO (Answer contract payload)`: concrete `IO` work that returns its answer and its
proof, so a handler can do whatever work the answer needs while the session that
emits the publish effect for it stays pure.

**The contract surface.** `Handler.answer_satisfies_contract` (`:73`) surfaces an
answer's own proof for one payload: its bytes stand in the handler's contract
relation to that payload. `echoContract` (`:81`) takes every payload and requires
the response to equal the request; `echoHandler` (`:87`) answers the key `"echo"`
with the request's own bytes from `pure ⟨payload, rfl⟩`, and the two witnesses
instantiate the theorem at a literal payload (`:94-101`).

**Left to other layers.** Nothing here routes, accepts or emits: the subject key is
held so a handler carries the key it answers, and matching a request to a handler
belongs to `Nats.Service.Session`. A response is `Wire.Bytes` inside an `Answer`,
so how those bytes leave the process is a later carrier's business; no transport
is named in this module.

## `Nats.Service.Session` — the responder session

`Nats/Service/Session.lean` models accepted handler work behind exact-key
routing as a pure transition: a `State` and one `Input` give the next `State`, an
ordered effect list, the pending entry that an acceptance scheduled, and an
optional refusal.

**Values.** `Service` (`:50`) is `handlerFor : String → Option Handler` plus
`handlerFor_is_keyed`, so a handler returned for a key owns that key. `Request`
(`:61`) is a caller-chosen id, a subject, an optional reply subject and a payload.
`Pending` (`:78`) is an accepted request: id, reply subject, payload, the handler
that took it, and the proof that this handler's contract accepted this payload, so
an entry cannot exist for a payload the handler would have refused. `Phase` (`:96`)
is `open`, `draining` or `closed`. `State` (`:118`) is the phase, the seen ids and
the pending entries, with two invariants of its own: pending ids are unique, and
every pending id is already a seen id. `Refusal` (`:137`) names the failing
condition — `phase`, `stale`, `noReply`, `unknownSubject`, `rejected`,
`outstanding`. `Input` (`:158`) is a request arriving, a completion naming one id
and the answer bytes it publishes (`none` releases the entry without an answer),
a drain or a close; `Effect` (`:175`) is one `publish` carrying a request id, a
reply subject and a response, or the terminal `closed`; `Outcome` (`:183`) is a
state, an effect list, the pending entry that an acceptance scheduled, and an optional
refusal.

**The transition.** `step` (`:225`) checks acceptance in a fixed order — phase, a
seen id, a routed subject, a reply subject, the handler's contract — so a request
that fails several is refused by the first one reached: `phase`, `stale`,
`unknownSubject`, `noReply`, `rejected`. Acceptance appends exactly one `Pending`,
records its id, reports that exact entry as `Outcome.scheduled`, and emits
nothing. A completion finds the pending id, emits `publish id reply bytes` from
that record's reply subject and the supplied answer bytes, and filters the record
out; because pending ids are unique, exactly the selected entry is removed, and a
completion carrying `none` removes it and publishes nothing. `completeWith`
(`:550`) is the same transition applied to a returned `Answer`: it publishes that
answer's own bytes.
While draining, a completion that leaves the pending list empty emits the response
and then `closed` and moves to `closed`; a `closed` session refuses a completion as
`phase`, and an id that is not pending is `stale`. A drain from `open` moves to
`draining` when work is outstanding, or to `closed` with one `closed` effect when
none; a drain while already `draining` is inert with work outstanding and closes
cleanly without it; one in `closed` is refused as `phase`. A close is refused as
`outstanding` while any accepted request is pending, and otherwise ends the session
with one `closed` effect; a close in `closed` is refused as `phase`. A refusal is
returned in `Outcome` beside an empty effect list, so a refused input emits
nothing.

**The effect projection.** `Session.publishes` (`:419`) reads an effect list as its
ordered `(request id, reply subject, response)` tuples, dropping the terminal
marker. The completion and interleaving results are stated over it, so "one
response" is a statement about that list rather than about the shape of an effect
list.

**Its theorems.** Twelve gated results: `request_adds_one_pending` (`:343`),
`completionPublishes` (`:435`), `complete_emits_exactly_once` (`:459`),
`completeWith_publishes` (`:562`),
`no_answer_completion_publishes_nothing` (`:632`),
`request_without_reply_has_no_response` (`:698`),
`interleaved_completions_do_not_cross_talk` (`:792`),
`drain_waits_for_outstanding` (`:927`),
`drain_closes_after_last_completion` (`:977`),
`close_refuses_while_pending` (`:1040`), `close_completes_when_empty` (`:1089`) and
`nonopen_refuses_new_request` (`:1119`), each with a literal witness beside it,
plus the private `find?_filter_eq` (`:760`) that keeps a completion's search
stable after another entry's id is filtered out. `echoService` (`:364`) routes
`"echo"` to `echoHandler` and no other subject.

**Left to other layers.** The module encodes nothing and sends nothing: it names the
subject keys it answers and the effects it asks for, and it runs no handler work —
a completion supplies the answer bytes that handler returned. There is no wildcard
matching and no server-side subscription, no clock — a completion is an input, not
a timer — and the request id in an effect is local correlation metadata rather
than a wire field.

## `Nats.Service.Runtime` — the transport-neutral responder runtime

`Nats/Service/Runtime.lean` carries a responder session's effects to whatever client
it is given, and carries that client's inbound messages back to the session. It is
where the core's serving `IO` lives — `Nats.lean` does not import it, and the
transport packages import it directly — and a handler's `respond` field is the
model's one `IO` hook.

**The transport record.** `Ops` (`:86`) is the smallest surface the loop needs,
parameterized by the client, the subscription and the error type: `subscribe`,
`invalidSubject`, `unsubscribe`, `publish`, `flush` (with the runtime's own
timeout), the subscription's `next`, `waitClosed`, and `errorMessage`. Each
transport keeps its own nominal `ClientError` and supplies `errorMessage` and
`invalidSubject`, so nothing here unifies the error types.

**The loop.** `serveSubscription` (`:254`) takes the subscription's next message
until it ends; `serveOne` (`:226`) admits it. Under the model mutex it turns the
message into a `Request` (`requestOf`, `:121`) — subject and reply only when they
are UTF-8, the payload as its exact bytes — advances a local id counter, and runs
`Session.step` for the accept, whose `Outcome.scheduled` names the pending entry
the completion will consume; in the same critical section it counts the accepted
task. The handler's `respond` then runs in a task of its own with that mutex
released (`answerOne`, `:164`); the completion is applied when
it returns, under the mutex again, and the model's `publish` effects are performed
after the mutex is released. The bytes published are the returned `Answer`'s own.
A handler that raises is reported on the fault channel and completes its entry
with `none`, so the accepted work is released rather than stranded; a publish the
transport refuses is reported on the same channel and serving continues. A refused
request emits nothing, which is the protocol's own answer, and a slow handler
delays only its own request, so responses may reach the wire in an order other
than arrival. Once an open session has nothing pending, the state resets to the
initial one, so the model's accepted-id bookkeeping stays bounded to the pending
window; a draining session instead keeps the phase its completion produced —
draining, or closed once the last entry is gone — because resetting it would
reopen admission while the drain is still in progress.

**Starting and stopping.** `start` (`:428`) drops repeated exact keys
(`uniqueSubjects`, `:402`), refuses a subject that is not an exact key
(`Ops.invalidSubject`) before subscribing it, subscribes to each remaining
subject once, flushes with a bounded 5000 ms, and withdraws what it made if a
subscription or the flush fails (`subscribeAll`, `:380`, and `start`'s
flush-failure branch). A failed
withdrawal's own error is returned in place of the setup error that began the
rollback, so an error never stands for a cleanup that did not finish
(`withdrawAll`, `:306`). It then starts one serving task per subscription and
one that closes the fault channel once `waitClosed` reports the client's end, and
returns a `Responder` (`:273`) whose public fields are the client and the faults.
`Responder.nextFault` (`:294`) reads the fault channel. There is no
`Responder.close`: `Responder.drain` (`:342`) is the graceful stop — under the
model mutex it closes admission, moving the pure session to `draining` when
accepted work is still pending and closing it immediately when none is; it then
withdraws the subscriptions under the same bounded flush, keeps the client open
for the accepted work, and returns, with no model lock held, once every accepted
handler's publication attempt has finished (a refused withdrawal or flush is
returned as its error after that work has still been awaited; success promises
no broker delivery), leaving the caller to close the client. Closing the client
directly is the abrupt route, which ends serving without waiting for accepted
work.

**Left to other layers.** A transport supplies `Ops` and an error projection and
adds no protocol. The runtime names no clock and no socket, and it asks the core's
`Nats.Wire.viewText?` whether a subject or reply is text rather than parsing one.

## `Nats.Service.Invariants` — the service axiom gate

`Nats/Service/Invariants.lean` imports the connection gate (which brings the command
and its registrations), `Nats.Service.Handler`, `Nats.Service.Session` and
`Nats.Subject.CoverNormalFormEqOfSameLanguage`, and invokes `#assert_core_axioms` over
37 blocks (`:17-269`), one theorem each. Thirteen are the exact-key service model's:
the handler's answer result, then the session's acceptance, completion projection,
exactly-once completion, `completeWith` contract, no-answer completion, no-reply,
interleaving, drain, drain-completion, close-refusal, close-completion and
phase-fence results. Fourteen are the
wildcard-routing model's (`Nats.Service.Wildcard`, `Nats/Service/Handler.lean:103-430` and
`Nats/Service/Session.lean:1171-2060`), six are the subject results —
`Nats.subjectPatternsOverlap_iff`, the three `moreSpecific` properties,
`Nats.exactPattern_moreSpecific_than_other` and `Nats.splitTokens_joinTokens_of_valid`
— and four are the wildcard-cover results audited at `:259,262,265,268` in
`Nats/Subject/`. The allowlist, the mechanism and the failure behaviour are the
connection gate's (`Nats/Connection/Invariants.lean:48-81`); this module adds names,
and `Nats.lean:25` imports it, so the default library build runs all 37.

The wildcard-routing model and the cover results are model-only: no runtime or
transport route drives them; the cover functions are used by the subject model and
its proofs. The exact-key model is the served one.

The service model has no group in `NatsTest`: its concrete evidence is the witness
beside each theorem, not a check. The transport packages' `service` checks exercise
the runtime that drives it, against a broker or a loopback peer (see
[boundaries](boundaries.md)).

## `Nats.Client.Invariants` — the client axiom gate

`Nats/Client/Invariants.lean` imports `Nats.Connection.Invariants`, so the
connection registrations still run, and adds nine `#assert_core_axioms` blocks
(`:24-94`): headers (2 names), the inbound payload limit (2), subjects (3), the
queue (7), the queue's delivery ownership (1), the request settlement's ownership
(1), requests (6), the session (11) and session dequeue (5). The 38 names are
audited with the same allowlist and the same report as the connection's 74 and the
service gate's 37; the mechanism is the one in
[proofs.md](proofs.md#the-axiom-gate-c20).

## `Nats.Connection.Invariants.Wire` — theorems about the codec and the view decoder

The bundle imports only `Nats.Wire` (`:30`). It holds five kinds of claim
(`:1-38`):

- **Specification-side renderers.** `pubHeader`/`renderPub` (`:69`,`:73`) and
  `hpubHeader`/`renderHpub` (`:114`,`:120`) state the bytes a `PUB` or `HPUB` frame
  must be. The encoding theorems compare `encode` against these, not against the
  encoder itself. C11 (`:78`,`:85`) and C12 (`:125`,`:140`,`:153`).
- **Decoder bounds.** `lineEnd?`'s scan, `crlfAt`, `takeBody`, the header slice and the
  HMSG cuts are bounded by the bytes present (`:198-275`). C13.
- **Frame completeness.** A frame whose header line is grammatical and whose declared
  body is present decodes to that frame and exactly the bytes after it: the four
  `MSG`/`HMSG` shapes (`:786`,`:819`,`:859`,`:910`) and `PING`, `PONG`, `+OK`, `INFO`,
  `-ERR` (`:959-1054`). C14.
- **Strict consumption.** `decode_success_strictly_consumes` (`:324`) says a successful
  decode leaves strictly fewer bytes than it read; the C32 witness is at `:1286`.
- **The view decoder and message ownership.** `SliceShape` (`:2587`) names the
  frame-shape hypotheses, and `decodeSlice_refines_decode` (`:2701`) states that a
  view satisfying them decodes, under `decodeSlice`, to the frame kind the reference
  decoder reports and to the same remaining bytes. The `Message ownership` lemmas
  (`:1416-1486`) state what moving a field onto its frame's copy preserves: a range
  stays inside the view it came from on the same array (`viewRange_bounds` `:1424`,
  `viewFields_bounds` `:1437`), and the moved field's bytes do not change
  (`rebase_toByteArray` `:1447`).

The line between hypothesis and conclusion is explicit. `HeaderShape` (`:637`) says
the header bytes are the line's UTF-8 text and hold no CR; `BodyLine` (`:768`) says the
line splits into the named fields and does not also name a frame `decode` tests for
first. Those are hypotheses because Lean 4.35's core exposes no lemmas for
`String.splitOn` and no round trip for `String.fromUTF8?` (`:19-26`). The concrete
witnesses instantiate them from literal bytes, which is what ties the theorems to
frames a server can send.

## `Nats.Connection.Invariants.Machine` — theorems about the machine

The bundle imports `Nats.Connection` (`:28`).

**The transition relation.** `Operation` (`:41`) is a caller command, one decoded
server frame, or one read's bytes. `Step` (`:61`) has a constructor per accepted
operation, each carrying the equation that produced the outcome, so a refused command
has no transition: its refusal is an `Except.error`. `Reachable` (`:96`) closes `Step`
from `start`, and `Reaches` (`:106`) is the reflexive-transitive closure used for "no
operation after this one". `NoSend` (`:116`), `NoAck` (`:120`), `Terminal` (`:124`),
`NoDeliver` (`:1255`), `IsCommand` (`:1927`) and `FlushQueueOk` (`:787`) are the
predicates the results are stated over; `stepBatch` (`:129`) is the frame batch `feed`
starts from.

**The results** group by identifier, resolved in the [proof map](proofs.md): payload
limit and refusals (C15, C19), fatal errors (C16), live sids (C17, C29), flush order
(C18), phase legality (C19), the later-`INFO` policy update (C30). The carrier-TLS
group (`:208-247`) pins the handshake to the transport's fact:
`handshake_tls_demand_met` (`:208`), `handshake_tls_requires_verified_carrier`
(`:221`) and `handshake_accepts_verified_carrier` (`:231`), beside the three revised
handshake proofs. Each machine theorem has a
concrete witness `example` beside it; C30's is the literal later-`INFO` step in the
INFO witness bundle below, because its hypothesis is a fixed parse.

**Its stated limit.** `takeFrames` is private, so no statement in this module can name
it; the malformed-frame result characterises the machine's answer to the splitter's
report, not which bytes the splitter rejects. That link is `Nats.Connection`'s
totality proof and `feed_refines_decoded_frames` (C34) (`:17-26`).

## `Nats.Connection.Invariants.InfoWitness` — the fixed `INFO` object

The bundle imports `Nats.Connection.Invariants.Machine` (`:11`). It declares the
structural `Except` decision procedure the fixed-input results need (`:24`), the fixed
`{"max_payload":8}` parse (C36, `:41`), the credentials payload's member list and
member fold (C35, `:54`, `:63`), and the literal later-`INFO` step that witnesses C30
(`:75`). The fixed-input theorems are closed with `decide +kernel`, so the kernel
performs the evaluation and the gate can audit it; `Nats.Info.Info` derives
`DecidableEq` for the same reason.

## `Nats.Connection.Invariants` — the axiom gate

The module imports `Lean`, the two result bundles, the INFO witness bundle and the six
ownership bundles (`:29-38`) and defines one command, `#assert_core_axioms`
(`:48-81`), then invokes it over twelve explicit lists (`:85-207`).

For each name the command resolves the declaration, requires a theorem
(`.thmInfo`) whose type is a proposition, collects its complete axiom set with
`Lean.collectAxioms` — the kernel record rather than the text of `#print axioms` —
prints one line with the rendered set (including `[]`), and fails compilation when a
set contains `sorryAx` or any name outside `{propext, Classical.choice, Quot.sound}`
(`:49-81`). The twelve lists are the 23 wire results, the 28 machine results, the six
carrier-TLS handshake results, the seven
replacement results, the three fixed-`INFO`/credentials results, the one refinement
result and the six ownership results: 74 audited theorems in this module's
registrations (`:85-108`, `:112-140`, `:148-154`, `:158-165`, `:169-172`, `:176-177`,
`:181-207`).

There is no module sweep; every audited theorem is named in one of the lists, and the
gate runs because `Nats.lean:14` imports this module, `Nats.lean:24` imports
`Nats.Client.Invariants`, whose nine blocks add the client model's 38 names,
`Nats.lean:25` imports `Nats.Service.Invariants`, whose 37 blocks add the service
gate's 37 names, and `Nats.lean:26` imports `Nats.JetStream.Invariants`, whose one
block adds the five JetStream names. It is described in detail in
[proofs.md](proofs.md#the-axiom-gate-c20).

## The message-ownership bundles

Eight gated results state the byte boundary of the receive and hand-over path. They
live in eight modules — six under `Nats/Connection/Invariants/` and two under
`Nats/Client/Invariants/` — and the
[proof map](proofs.md#the-message-ownership-results) resolves each to its declaration.

| module | what it establishes |
| --- | --- |
| `OwnFrame.lean` | `ownFrame_copies_exact_prefix` (`:10`): the copy a completed frame makes is exactly the read's leading frame bytes, taken from the read's own backing array. |
| `Rebase.lean` | `rebase_owner_and_frame_offsets` (`:10`): moving a field onto that copy changes only its backing array and offsets, so it stays the same range of the frame. |
| `DecodeSliceMsgOwnership.lean` | `decodeSlice_msg_owner_and_suffix` (`:191`): a successful `MSG` decode returns the read after its frame, and subject, sid, reply and payload are all backed by the frame's copy within its bounds. |
| `DecodeSliceHMsgOwnership.lean` | `decodeSlice_hmsg_owner_and_suffix` (`:216`): the same for an `HMSG`, with the header and payload both ranges of the copy. |
| `HeaderViewOwnership.lean` | `parseHeaders_views_within_raw` (`:170`): every parsed status description, key and value is a range of the header view it was handed; a status with no description uses the empty default. |
| `DeliveryOwnership.lean` | `deliver_emits_exact_views_after_sub_lookup` (`:9`): a successful sid lookup emits a `Delivery` whose five fields are exactly the message's views. |
| `QueueOwnership.lean` | `deliverTo_queue_retains_exact_msg` (`:37`): an arrival the queue accepts is either in the resulting interest's queue or in its one `block` slot, as the exact `Msg` built from the delivery's views. |
| `RequestOwnership.lean` | `deliverTo_request_settlement_preserves_msg` (`:29`): a settlement carries the handle and sid of the pending instance and `.ok` of that same `Msg`. |

`OwnFrame`, `Rebase` and the two decode results are about `Nats.Wire` alone; the
header result composes with them because the header view is itself a range of the
message's frame; the last three are about the session's hand-over. Each has a concrete
witness beside it: a literal frame inside a read with a nonzero backing offset
(`OwnFrame.lean:81`, `Rebase.lean:99`), a literal message frame followed by a `PING` in
the same read (`DecodeSliceMsgOwnership.lean:525`,
`DecodeSliceHMsgOwnership.lean:543`), the no-responders and duplicate-key blocks
(`HeaderViewOwnership.lean:247`, `:293`), one owner's five ranges
(`DeliveryOwnership.lean:61`), the queue's room and blocked cases
(`QueueOwnership.lean:225`, `:240`) and the request settlement
(`RequestOwnership.lean:131`).

## `NatsTest` — the checks

`NatsTest/Harness.lean` is the whole harness: `Result` (`:8`), `check` (`:18`) and
`checkEq` (`:26`) print one line per check, and `summarize` (`:30`) prints the tally
and decides the exit status. `NatsTest/Main.lean:19-31` runs seven groups in order —
wire, `INFO`, auth, the machine, the client model, JetStream and the JWT handshake —
and returns 0 only when every check passed.

| module | checks | registered at | subject |
| --- | --- | --- | --- |
| `NatsTest/Wire.lean` | 31 | `:303` | encodings; each frame shape; incomplete versus malformed; two frames in one buffer; a completed message owning its frame, with every field a range of it |
| `NatsTest/Info.lean` | 14 | `:113` | fields, unknown members, nested decoys, wrong types, escapes, trailing bytes |
| `NatsTest/Auth.lean` | 66 | `:694` | creds blocks, base32/CRC, JWT subject, the public NKey encoder, the field bindings (NKey, seeded and bearer JWT) and their refusals |
| `NatsTest/Connection.lean` | 76 | `:1020` | handshake bytes, auth-value escaping, the carrier's TLS fact in the handshake, phase refusals, delivery routing, flush order, error classes, close and drain, `CONNECT` composition, a delivery keeping the decoded frame's bytes |
| `NatsTest/JwtHandshake.lean` | 2 | `:98` | the seeded JWT and bearer CONNECT shapes at the handshake |
| `NatsTest/Client/Headers.lean` | 7 | `:105` | ordered and exact header fields, 503, wrong version, malformed status and pair, incomplete and trailing blocks |
| `NatsTest/Client/Inbound.lean` | 3 | `:147` | the exact carried limit, one fatal close on an oversize payload, a later `INFO` moving the limit |
| `NatsTest/Client/Subject.lean` | 5 | `:85` | wildcard publish refusal, subscription wildcard positions, token refusals, exact inbox bytes |
| `NatsTest/Client/Queue.lean` | 6 | `:353` | defaults and capacity, the three policies, the byte-cap boundary, block suspension and resumption, the slow-consumer edge, FIFO and closed state |
| `NatsTest/Client/Request.lean` | 7 | `:210` | the opening `SUB`/`PUB`, matching answer and timeout, late response and timeout, 503, close settlements |
| `NatsTest/Client/Session.lean` | 16 | `:657` | invalid commands, typed handshake refusals, malformed and fatal frames, reports and drops, drain and deadline, caller close, dequeue, blocked-arrival drops, queued and settled messages keeping their frames |
| `NatsTest/JetStream/StreamConfig.lean` | 14 | `:307` | literal server-shaped stream JSON, omission and zero-sentinel defaults, the duplicate-window clamp and refusal, policy spellings and refusals, canonical re-encoding |
| `NatsTest/JetStream/ConsumerConfig.lean` | 9 | `:299` | literal consumer JSON, canonical re-encoding, policy defaults and spellings, zero sentinels, push versus pull names, the name relation, refusals |
| `NatsTest/JetStream/Ack.lean` | 14 | `:240` | v1/v2 acknowledgement subjects and their refusals, exact body bytes, `PubAck` field binding and the `UInt16` boundary |
| `NatsTest/JetStream/StreamApi.lean` | 14 | `:434` | stream administration subjects, request bodies and name refusals, typed success and error responses, `did_create` |
| `NatsTest/JetStream/ConsumerApi.lean` | 12 | `:463` | consumer administration subjects and their refusals, the exact create body, typed success and error responses |
| `NatsTest/JetStream/Consumer.lean` | 11 | `:161` | scripted ack-pending transitions under each policy, redelivery refresh, well-formedness of the scripted states |
| `NatsTest/JetStream/Fetch.lean` | 13 | `:325` | the request's encoded member set with absent optionals omitted, a literal server-shaped decode, tolerated unknown members, wrong-typed and malformed refusals with same-input acceptances, the batch floor on both the decoder and the encoder, status classification with an unknown code kept, the heartbeat's nonterminal decision, a statusless delivery, and the batch shape |
| `NatsTest/JetStream/FetchReceive.lean` | 7 | `:161` | arrival order across a batch, an over-count delivery dropped, the idle heartbeat's inertness, a terminal status recorded with later deliveries not retained, a status header recorded instead of a message, the tight bound at batch one, and the list-valued batch view |

327 checks are registered in total. `NatsTest/JetStream/Umbrellas.lean` compiles the two
JetStream entry points and `#check`s one declaration from each; it registers no check. Each check drives the public API with literal bytes or
literal deadlines and asserts on the ordered effects or the exact value; none opens a
socket, reads a file or uses a clock. The connection journey
`closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged`
(`NatsTest/Connection.lean:895`) composes idle close, pending-flush drain, a server
`PING`, delivery, command refusal, ordered `PONG` acknowledgements and the final close
in one caller flow. The client's
`sessionDequeuePreservesDropRequestAndClose` (`NatsTest/Client/Session.lean:494`)
composes a dequeue, a dropped arrival, a pending request and the caller's clean
close in one session trace. Three checks pin the ownership boundary from the public
side: `decodeSliceOwnsMessages` (`NatsTest/Wire.lean:243`) decodes a literal
three-frame read and asserts each field's frame and range,
`aDeliveryKeepsTheDecodedFramesBytes` (`NatsTest/Connection.lean:973`) checks the
connection delivery, and `queuedAndSettledMessagesKeepTheirFrames`
(`NatsTest/Client/Session.lean:585`) follows a message into a queue and into a
request settlement.
