# Module map

One section per module: what it holds, the surface a caller or a proof uses, and the
work it deliberately leaves to another layer. The [overview](overview.md) has the
layered picture and the exchange in one pass; [proofs.md](proofs.md) resolves the
invariant identifiers; [boundaries.md](boundaries.md) states what none of this
establishes.

Current dependency pins: LeanIn v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (additive public API with no public API change to existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned` computations with lexical restore, entry seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive installation via `withLocal`; existing `Pinned` signatures/awaitability unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/`withLocal` and needs no source adaptation), sc-http-lean v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` read-back `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified` `1798588924`; compile-cone source-compatible with no compatibility shim, no production source adaptation, carries
the earlier HTTP-client/H2 and W3/adapter surfaces and adds #260 server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261 client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262 unified H1/h2c and TLS H1/H2 streaming-sink routes as opt-in/inert or client-facade surfaces not adopted here, no feature adoption; its carried additions are
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming, async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`, `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed `Error.streamProtocol`,
`Error.unprocessedFor?` and `StreamHandle.unprocessed?`, non-retaining HTTPS H2 body-source, mixed H2/H1 benchmark, package code adapted where hand-written
`runWithAbort` wrappers exist, and no nats-relevant API change, sc_tls v0.9.0 unchanged), and sc_tls v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86` (unchanged); both pin moves are compile-cone source-compatible. Carried earlier sc-http-lean releases add #251 end-to-end HTTP/3 client benchmark (loopback-only), #252 explicit client protocol policy (auto negotiation never selects or probes H3; H3 opt-in), #254 `TransportQuic` congestion-write retry and congestion-refusal retry, and fixes #253 `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here). Adopted: sc-http-lean #248 `tlsServerName`. Available and not adopted, deferred migrations: H2 non-retaining client streaming (#240, `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238, `packages/http-server-leanin`), H1 streaming-sink `Expect: 100-continue` policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249, `packages/transport-quic`) and sc_tls `Tls.Server`.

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
acts on are top-level strings, numbers, booleans and the `connect_urls` array, and
a member the client does not know is skipped whole rather than searched for
(`:1-25`).

**The record.** `Info` (`:361-392`) carries `serverId`, `version`, `proto`,
`maxPayload`, `clientId`, `nonce`, the booleans `authRequired`, `tlsRequired`,
`tlsAvailable`, `headers`, `jetstream`, and `connectUrls : Option (List String)`.
Every field defaults, so an absent member keeps the protocol's reading; an absent
`connect_urls` is `none` and an empty array is `some []`. `Nats.Connection` reads
`tlsRequired`, `authRequired`, `nonce`, `proto`, `maxPayload` and `headers` when it
builds the handshake and copies `connectUrls` into `State.connectUrls`
(`Nats/Connection.lean:451-470`); `update` applies `maxPayload` and `connectUrls` on
a later `INFO` (`:642-656`). The rest are carried in the value and have no consumer
in the machine.

**Scanning.** `skipSpace` (`:41`), `skipString` (`:70`) and `skipValue` (`:149`) are
total, each measured by `buf.size - i`; the string scan consumes an escaped byte pair
so `\"` cannot close a string (`:65-85`), and the value scan balances arrays and
objects while skipping strings inside them (`:142-188`). `members` (`:438`) requires
exactly one top-level object and nothing after it; the recursive `scanMembers` is
private (`:400`). Monotonicity lemmas (`skipSpace_ge` `:53`, `skipString_gt`/`_le`
`:128`,`:136`, `skipValue_ge` `:237`) are what let the scans be measured and what the
`decreasing_by` blocks use.

**Decoding one member.** `decodeString` (`:259`) refuses any string holding a
backslash, rather than decoding an escape by guesswork; `decodeNat` (`:274`) goes
through `Nats.Wire.decimalNat?`, the same scan a frame's count uses; `decodeBool`
(`:284`) accepts `true` and `false` only. A known member with the wrong type is an
error, not a default (`:460-476`), because a wrong limit in `CONNECT` is worse than
refusing the server.

**The `connect_urls` array.** `decodeStringArray` (`:341`) reads a top-level JSON
array of `"host:port"` strings, decoding each element with `decodeString` so an
escape is refused as in a scalar member; whitespace around brackets, entries and
commas is insignificant, `[]` yields `some []`, and an absent member stays `none`.
A wrong-typed member (string, object, number), a non-string element, a trailing,
leading or repeated comma, an unterminated array or bytes after `]` is an error.
The private `scanStringArray` (`:300`) is total, measured by `buf.size - j`, and
`ofMembers` (`:460`) routes `connect_urls` to it (`:475`).

**Left to other layers.** Unknown members are dropped, so nothing downstream can
follow `ws_connect_urls` or `ldm`; `parse` has no field for either. `connect_urls` is
read into `Info.connectUrls` as data; the core never dials or follows an advertised
address, and `Nats.Cluster` plus a transport decide what to do with the list.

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
(`:12-21`).

**State and effects.** `Phase` (`:79`) is `awaitingInfo`, `connected`, `draining`,
`closed`, `failed`; only the last two are terminal. `State` (`:346`) holds `phase`,
`credential`, `signer`, `policy`, `subscriptions`, `pendingFlushes`, `nextFlush`,
`buffer`, `carrierTlsEstablished` and `connectUrls`, the last two being the
transport's TLS fact and the latest advertised address list carried as data.
`Effect` (`:154`) is `send`, `deliver`, `flushAcked`, `report`, `closed`.
`Outcome` (`:398`) pairs a state with its effects. `Subscription` (`:100`) keeps
subject, queue group, sid, delivered count and `UNSUB` limit; `Delivery` (`:119`) keeps
subject, sid, reply subject, optional header and payload, each a `View` of the
message's own frame.

**Start and greeting.** `start` (`:411`) is a machine awaiting `INFO`, holding the
credential and signer; its `carrierTlsEstablished` starts false because the machine
speaks no TLS, and only a transport that completed a verified handshake sets it
(`:373`, `:411`). `handshake` (`:451`) refuses an `INFO` under `tlsDemandUnmet` (`:437`) —
a TLS demand over a carrier that established none, or authentication with no
credential — before emitting anything; otherwise it
binds the credential's fields through `Nats.Auth`, records
`OutboundPolicy { maxPayload, proto, headers, echo := proto < 1 }`, sets
`connectUrls := info.connectUrls.getD []` (`:463-464`) and sends one `CONNECT`
(`:451-470`). `connectOptions` (`:292`) writes the mandatory members first
and in fixed order — `verbose:false`, `pedantic:false`, `tls_required` from the
carrier's fact, `lang:"Lean"`, `version:"0.1.0"`, `protocol:1` — then `echo:false`
when the server speaks protocol 1 or later, then `headers:true` and
`no_responders:true` when the server announced header support, then the auth fields
in their bound order (`:292-315`). Auth values are escaped as JSON strings
(`:239-255`), because a token or password may carry a quote.

**Frames.** `step` (`:692`) dispatches on phase: a terminal machine ignores every
frame; before the greeting only `INFO`, `-ERR` and `+OK` are meaningful, and `PING`,
`PONG`, `MSG` or `HMSG` end the connection (`:692-700`). In `connected` and
`draining`, `applyFrame` (`:672`) updates on `INFO`, delivers `MSG`/`HMSG`, answers a
server `PING` with `PONG`, settles a flush on `PONG`, drops `+OK`, and classifies
`-ERR` through `complaint`. `stepAll` (`:714`) folds frames in order, so a frame that
ends the connection is followed by nothing.

**Server errors.** `isRecoverable` (`:213`) lists the recoverable class by prefix —
`Invalid Subject` and the two permission violations — so an error this client does not
classify is fatal. `complaint` (`:472`) turns a recoverable error into a single
`report` and keeps the state; anything else goes through `failure` (`:421`), which
leaves a terminal state alone and otherwise records `failed cause` with one `closed`
effect.

**Deliveries and flushes.** `deliver` (`:504`) routes to the sid the frame names
through `findSubView` (`:488`), ends the connection on an unknown sid, and retires a
subscription after the delivery that reaches its `UNSUB` limit. The emitted `Delivery`
is built from the views the frame already carries, so it copies no message bytes; that
is the `deliver_emits_exact_views_after_sub_lookup` result. `acknowledged` (`:536`)
settles exactly the oldest pending flush and, in `draining`, closes when it settles the
last one; a `PONG` with nothing outstanding settles nothing.

**Later `INFO`.** `update` (`:642`) parses the object and applies the `max_payload` it
carries, keeping the previous limit when the frame omits it, and replaces
`State.connectUrls` when the frame carries `connect_urls` while keeping the last list
when it omits the member (`:642-656`). It rebuilds no `CONNECT`: what the handshake
said about protocol generation and headers is already on the wire. The machine never
dials or follows an advertised address; `disconnect` (`:605`) clears the carried list
with the buffer, policy, ping state and TLS fact (`:618`).

**Caller commands.** `requireConnected` (`:771`) is the phase gate, and its refusals
name the phase. `publish` (`:798`) takes an optional `Headers.HeaderBlock`: without a
block it emits `PUB` and checks `payload.size` against the known limit; with one it
requires `policy.headers`, which is what the greeting's `INFO` advertised, checks the
encoder's `block.encodedSize + payload.size` against the limit (a body of exactly the
limit is accepted), and emits `HPUB` from `HeaderBlock.encode`'s bytes. The capability
check precedes the size and encoding checks, and every refusal returns no `Outcome`
and emits nothing. `subscribe` (`:826`) refuses an
empty or duplicate sid. `unsubscribe` (`:844`) drops the subscription or records the
message limit, and still writes the command because the server counts its own
deliveries. `flush` (`:867`) numbers the flush and appends it to the queue. `close`
(`:906`) closes at once before the greeting, closes at once when no flush is
outstanding, enters `draining` when one is, and refuses the phases that are already
ending or ended. Nothing is sent by `close`: the protocol has no close command.

**Reads to frames.** `feed` (`:748`) refuses a terminal connection, appends the read to
the buffered window through `Buffer.append`, applies the frames through `stepAll`,
keeps any unfinished suffix as `Buffer.ofView leftover`, and ends the connection with
the decoder's reason when the front of the window can never become a frame. The
splitter `takeFrames` (`:732`) is private and total: it recurses on the decoded
remainder, and `termination_by buf.size` is discharged by the size bound `decodeSlice`
carries in its own return type (`:738-739`).

`DecodeTrace` (`:940`) records what the view decoder does to a window — stop
incomplete, stop malformed, or take one frame and continue — and
`feed_refines_decoded_frames` (`:1065`) proves that the frames `feed` applies are
exactly a trace's frames, that a malformed tail appends the close after the effects of
the valid prefix, and that the appended failure effects contain no `Send`. Concrete
witnesses for all three branches sit beside it (`:1271-1308`).

## `Nats.Cluster` — the server pool and next-server selection

`Nats/Cluster.lean` is pure data and total functions: no socket, no clock, no `IO`
(`:1-16`). A transport reads `Nats.Info.Info.connectUrls`, parses each entry with
`parseAddress?`, keeps advertised addresses and configured seeds in a `Pool`, and asks
`Pool.nextAfter` which known server to try next. The core never dials or follows an
address; this module only decides what a transport would choose.

**Addresses.** `Address` (`:24`) is a host string and a `UInt16` port.
`parseAddress?` (`:97`) accepts `host:port` with exactly one colon, a non-empty host
and printable ASCII without brackets, whitespace or control characters, and the
bracketed `[v6]:port` form whose inner host may contain colons; the port is decimal
digits in `1..65535` (no sign, port `0` and values above `65535` refused).
Everything else returns `none`.
`dedupe` (`:109`) keeps the first occurrence of each address in order.

**The pool.** `Pool` (`:123`) holds `seeds` and `advertised`, both defaulting to `[]`.
`Pool.known` (`:133`) is `dedupe (advertised ++ seeds)`: advertised addresses come
first, so an advertisement wins over a seed naming the same address, and the seeds
remain the fallback. `Pool.fromSeeds` (`:138`) deduplicates the configured seeds in
their configured order; `Pool.observeAdvertised` (`:144`) replaces the advertised list
with the latest advertisement (deduplicated) while keeping the seeds, so `[]` leaves
only the seeds known.

**Next-server selection.** `Pool.nextAfter` (`:168`) returns the cyclic successor of
`current` in `Pool.known`: the head when `current` is `none` or absent from the pool,
the sole entry itself when only one server is known, the entry after `current` when
another exists, and the head when `current` is last. An empty known pool has no next
server. The module has no theorem; its pure checks are in `NatsTest/Cluster.lean`.

**Consumers.** `packages/transport-leanin/NatsTransport/LeanIn/Connection.lean`
adds `Connection.Config.seeds` (`:267`) after `endpoint` and exposes the lane-free
`Connection.serverPool` (`:395`) and `Connection.currentEndpoint?` (`:404`).
`Dispatch.lean` keeps `WorkerEngine.Config.seeds` (`:528`), resolves effective
seed endpoints (`:1862`), known endpoints (`:1869`) and one endpoint per address
(`:2018`), publishes the known list and attached endpoint through `RouteState`
(`:1919`) behind a mutex slot (`:2304`), observes the advertised list at
`:2515`, and selects the cyclic next known server (`:2032`) from initial retry
(`:5039`), established recovery (`:3870`) and failed replacement attempts
(`:3844`); caller close/drain stay terminal. The standalone driver
`NatsTransportLeanInTest/ContractCluster.lean` (`runClusterAll`, `:2068`;
selectors at `:2097-2101`) and its contract
`packages/transport-leanin/tests/L8-client-cluster-failover.contract.md` carry
CD1–CD5; `scripts/check.sh:94` builds the driver and `scripts/check.sh:404` runs
the `cluster` selector in the slow block (sandbox-skipped).

## `Nats.Headers` — the `HMSG` header block, as views

`Nats/Headers.lean` parses the view an `HMSG` carries in front of its payload:
the `NATS/1.0` line, an optional three-digit status with its description, zero
or more `key: value` lines, and one terminating blank line (`:1-29`). It is
byte-structural: the status description, keys and values stay `View`s of the
supplied segment, so a duplicate key keeps both occurrences in wire order, no
declared length is trusted, and the parse copies no field.

**Values.** `HeaderStatus` (`:178`) is a code and its description view;
`HeaderBlock` (`:196`) is an optional status and ordered `View × View` pairs;
`WellFormed` (`:210`) is what a successful parse promises about the block it
returns; `HeaderError` (`:230`) names the refusal — bad version, malformed or
unterminated status, an empty or invalid description, truncation, trailing
bytes, a missing separator, an empty or invalid key, an invalid value.
`isNoResponders` (`:259`) is `status.code == 503`.

**Bounds and ranges.** Every scan carries fuel no greater than the bytes the
segment still has (`allFrom` `:74`, `crlfFrom` `:99`, `findByteFrom` `:136`),
and each field pair is cut from the supplied segment (`fieldKey` `:265`,
`fieldValue` `:269`); a status description is a range too (`statusDescription`
`:302`). `parseHeaders` (`:371`) accepts the statusless form and the status
form, then requires the terminating blank line with nothing after it. The
gate's `parseHeaders_sound_bounds` proves a successful parse is `WellFormed` and
its field count is at most the segment size
(`Nats/Client/Invariants/Headers.lean:215`); `parseHeaders_views_within_raw`
(`Nats/Connection/Invariants/HeaderViewOwnership.lean:170`) proves every
description, key and value is a range of the segment it was handed (an absent
status, or one with no description, uses the empty default). Literal witnesses
parse the no-responders block and a statusless block with duplicate keys
(`Nats/Client/Invariants/Headers.lean:298`, `:314`).

**The encoder.** `HeaderBlock.encodedSize` (`:397`) is the canonical byte count:
the `NATS/1.0` line with its optional status on that same line, every field line
in order with duplicates preserved, and the terminating blank line.
`HeaderBlock.encode` (`:520`) writes exactly those bytes in one pre-sized buffer,
or refuses a block `parseHeaders` could not have produced before writing a byte:
a code outside 100–999, a description with a byte a line cannot hold, an empty
key, a key with a non-key byte, or a value with a non-value byte. A parsed block
always encodes, `parseHeaders` reads the result back as the same block, and the
bytes are exactly `encodedSize` long. This serializer remains the canonical
wire writer, and there is still no field setter; the pure
`Nats.Headers.Builder` module adds a checked from-pairs constructor and
exact-byte merge helpers beside it (below). The header checks pin the canonical
forms, each refusal and the round trip
(`NatsTest/Client/Headers.lean:111-246`), the builder and merge checks at
`:249-416`, and the connection checks observe the same bytes inside an `HPUB`
frame (`NatsTest/Connection.lean:783`).

**Left to other layers.** It does not decide whether a block is fatal or what a
503 means for a request. `Nats.Client.Session` ends on a parse error and
`Nats.Client.Request` turns a 503 into `RequestError.noResponders`. The segment
it receives is a range of the message's own frame, so its output ranges are too;
that link belongs to the `HMSG` decode-ownership result, not this module.

## `Nats.Headers.Builder` — checked construction and exact-byte merge

`Nats/Headers/Builder.lean` is pure and performs no IO; its module docstring
states that `HeaderBlock.encode` remains the canonical wire writer while this
module builds blocks from views and merges call headers over handle defaults.

**Building.** `HeaderBlock.fromPairs` (`:55`) takes `List (View × View)` and
validates every pair in order with the same rules and order as
`HeaderBlock.encode`: an empty key is `HeaderError.emptyKey`, a key with a
non-key byte is `.invalidKey`, and a value with a non-value byte is
`.invalidValue`. On success it returns a statusless block at the given pairs,
duplicates and order preserved, without producing wire bytes.

**Merging.** `HeaderBlock.mergeFields` (`:68`) keeps every default field whose
key does not equal any call key byte for byte, in declared order with duplicates
preserved, then appends every call field in call order with duplicates included,
and keeps the call block's status. `Nats.Headers.mergeHeaders` (`:80`) handles
the optional pair: `none` with `none` stays `none`; a call block without
defaults is kept; a default block without a call is dropped when it is empty and
statusless and kept otherwise; two blocks are merged field-wise with the call's
status kept. The module is exported by `Nats.lean:17` and its checks live in
`NatsTest/Client/Headers.lean:249-416`.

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

`Subscription` (`:83`) holds the subject, optional queue group, sid, the FIFO
`queue`, at most one `blocked` message, the `received`, `delivered` and
`dropped` counters, the `slowConsumerArmed` latch and the `closed` flag.
`blockedCount` (`:107`) is zero or one, `queueBytes` (`:111`) sums the encoded
sizes of the queue, and `Subscription.close` (`:116`) sets the terminal flag
while keeping the queued messages, which a closed subscription will not deliver.

`Msg.encodedSize` (`:63`) defines the bytes a message counts toward the byte cap:
the canonical encoding of its header block when it carries one — the
`HeaderBlock.encodedSize` formula, which lives in `Nats.Headers` and is used here
through `Nats.Msg` — plus its payload. `messageBytes` (`:69`) sums a list. The
cap is never a `String` length.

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
(`:54`) is a handle, its inbox sid and its `RequestResult`; `Effect` (`:69`) is
`subscribe`, `publish`, `unsubscribe` or `settle`, and its `publish` carries the
request's optional `Headers.HeaderBlock` as well as its subject, reply and
payload; `Pending` (`:89`) is a handle, inbox and sid; `State` (`:104`) keeps
`pending` in request order and the monotone `nextHandle`, `nextInbox` and
`nextSid` counters.

`request` (`:159`) allocates from `Started` (`:144`), building
`INBOX.<inboxId>.<counter>` and the sid, and emits `SUB` then the request's own
publish — `PUB` for `none` headers, `HPUB` for `some block`. The generated inbox
is the publish's reply subject either way, and the block is not stored, because
an outgoing request block is not how the answer is correlated.
`respond` (`:188`) settles only the instance whose exact inbox the message
names — the ordinary reply route — and `respondBySid` (`:208`) only the
instance the delivery's subscription id names, which the session's routing uses
when a broker redelivers an answer on a stored subject; a sid with no pending
instance leaves the tracker untouched. `timeout` (`:224`) settles only the
named handle, and `close` (`:239`) every pending instance with the close's
cause. Removal of the pending entry is the fence, so a later answer or deadline
does nothing. A settlement carries one unsubscribe of its inbox, and
`settledResult` (`:177`) carries the answer itself: `.ok msg`, or
`.error .noResponders` for a status-503 block. The message is the one the
delivery path built, not a copy of its fields: the exact-inbox route's theorem
is `RequestOwnership.deliverTo_request_settlement_preserves_msg`
(`Nats/Client/Invariants/RequestOwnership.lean:29`), and the sid route settles
with that same message.

The gated results are `request_settles_at_most_once` (`:373`),
`late_response_is_discarded` (`:383`), `late_timeout_is_noop` (`:390`),
`status503_settles_noResponders` (`:397`),
`close_settles_every_pending_request` (`:411`) and
`settlement_unsubscribes_inbox_once` (`:466`). The first is stated over a
tracker with distinct pending handles, each below `nextHandle`.

## `Nats.Client.Session` — the pure client session

`Nats/Client/Session.lean` composes the connection, the client interests and the
request tracker; it has no transport, clock, randomness or `IO` (`:1-84`).

**Values and effects.** `Event` (`:101`) is `report`, `slowConsumer` or
`suspended`; `Effect` (`:125`) is `send`, `deliver sid msg`, `event`, `settle`
or `closed cause`. `Phase` (`:147`) is `open`, `draining` or `closed cause`;
`Interest` (`:167`) pairs a `Subscription` with its `Options`; `State` (`:180`)
holds the connection, interests, request state, phase and `nextSid`;
`Outcome` (`:193`) is a state and an ordered effect list. `CommandError` (`:207`)
names each invalid command input, `ConnectError` (`:236`) the TLS-required,
auth-required and credential refusals; `tlsRequired` is refused only under
`Connection.tlsDemandUnmet`, so a carrier that established verified TLS answers
the same greeting. Effect projections are
`deliveriesOf`/`eventsOf`/`settlementsOf`/`closesOf`/`sendsOf` (`:249-281`).

**Inputs.** `connect` (`:556`) applies a greeting and refuses a TLS demand the
carrier did not meet, or missing credentials, before any effect; `feed` (`:652`)
applies server bytes, buffering an
unfinished frame in the connection's grown buffer; `publish` (`:668`), `subscribe`
(`:690`), `unsubscribe` (`:719`), `request` (`:779`), `drain` (`:1154`) and `close`
(`:1171`) are the commands; `onTimeout` (`:1185`) and `onDrainDeadline` (`:1199`) are
the caller's deadlines. `publish` and `request` take an optional
`Headers.HeaderBlock`: `none` is the payload-only `PUB`, `some` is `HPUB`, and the
connection's capability, combined-size and encoder refusals surface as
`CommandError.connection` with no outcome. `request`'s generated inbox remains
the reply subject either way. `Input` (`:1207`) and `stepInput` (`:1238`) expose
the trace surface, where a refused command contributes no effect, and carry the
header-bearing constructors `publishWithHeaders` and `requestWithHeaders`; `run`
(`:1288`) applies a trace.

**Routing and close.** `deliverTo` (`:360`) settles a pending request by exact
inbox; otherwise a delivery to a live client interest is received into
`receiveInto` (`:299`), and a delivery that names no interest settles a pending
instance by its subscription id through `Request.respondBySid`, so a broker that
redelivers an answer on a stored subject still completes the request it named.
It builds the `Msg` once from the connection delivery's views, so the route it
takes copies no message field. `dequeueInto` (`:319`) hands over a queue head
only while open. `retire` (`:412`) implements clean versus fatal close queue
reconciliation, `settleForClose` (`:390`) the request settlements,
`closeConnection` (`:451`) the connection state, and `closeReconcile` (`:467`)
the ordered settlements, deliveries and one close. `finishDrain` (`:537`) closes
a draining session once its flush and requests are done.

**Its theorems.** The gate registers eleven session results
(`Nats/Client/Invariants/Session.lean`): `failure_channel_exclusive` (`:2917`),
`transition_failure_complete` (`:4157`), `invalid_command_has_no_effect`
(`:2715`), `connect_refusal_is_typed` (`:2745`),
`connect_accepts_verified_carrier` (`:2769`),
`report_and_drop_preserve_phase` (`:4180`), `request_failure_is_local`
(`:2789`), `drain_rejects_new_interest` (`:2805`),
`drain_emits_queued_messages_and_closes_once` (`:2617`),
`caller_close_is_clean` (`:2656`) and
`terminal_no_delivery_or_send_after_close` (`:2846`), plus the five dequeue
results at `:4272-4458`. `Accounted` (`:46`), `QueuesEmpty` (`:49`),
`queuedMessages` (`:53`) and the delivered/dropped projections are stated here
rather than in the model.

## `Nats.Client` — the model's public entry point

`Nats/Client.lean` imports the model's parts and declares `Nats.Event` as an
abbrev of `Nats.Client.Session.Event` (`:51`). Its docstring is the map of the
public names: `Nats.Msg`, `Nats.Subscription`, `Nats.Options`, `Nats.Event`,
`Nats.RequestError` and `Nats.Headers.HeaderError`. The lower-level
`Nats.Connection.Subscription` is a distinct declaration — the machine's sid
table — not an alias.

## The JetStream layer and runtime

`Nats/JetStream/` holds the JetStream layer, its clients and its runtime for
the JetStream phase: the configuration values, the administration exchanges, the
snapshot and restore exchanges, the direct-get exchange, the acknowledgement
vocabulary, the shared `Nats-TTL`
encoder, the consumer's acknowledgement bookkeeping, the pure delivery engine,
the pure publish-acknowledgement and submit model, a pull consumer's request and
typed outcomes, the receive machine that counts one batch, and the merged
message-get, key-value and object-store models (with the object store's streaming
chunk framer, incremental SHA-256 and transfer rules), the administration and
snapshot/restore clients, and the checked API root `ApiPrefix`, as values and
functions; the object transfer seam's `Source` and `Sink` are caller-supplied `IO`
callbacks.
The value and model modules open no socket, start no task and run no exchange; the
four clients sequence an operation into caller-supplied callbacks and name no
transport; the three runtime loops are IO over caller-supplied operations and name
no concrete transport. Beside the base layer sit `Nats.JetStream.Service` — the
binding of one handler to one consumer's push or pull mode, with its
result-before-settlement order — and `Nats.JetStream.Service.Policy`, which adds
bounded dedupe, retry and dead letter over a binding through the pure `Model` and
the by-name `Invariants`; the service namespace also holds `Nats.Service.Micro`,
the ADR-32 discovery surface. All three are outside `Nats.lean`'s import graph.
`Nats.lean:29-30` imports the two administration leaves, `Nats.lean:31` imports
the snapshot/restore client, and `Nats.lean:32-37` imports the group's axiom gate
and the top-level `Delivery`, `Submit`, `Get`, `Kv` and `Object` modules, so
`Get`'s and the administration leaves' JSON and the snapshot/restore wire shapes
are in the root's closure along with the stream/consumer configuration records,
while the KV, object and administration clients, the KV watch, the object
metadata, chunk and transfer modules, the message-delete and account-info leaves,
the direct-get leaf, and the runtime loops are not. The two
umbrellas, `Nats/JetStream/Config.lean` (`:13-16`) and `Nats/JetStream/Api.lean`
(`:15-20`), import their leaves and add no definitions; the compile-only coverage
module under `NatsTest/` is what puts them in a default build
(`NatsTest/JetStream/Umbrellas.lean:11-20`).

### `Nats.JetStream.Types` — the policy values

`Nats/JetStream/Types.lean` holds the eight closed sets of wire spellings a
configuration carries: `RetentionPolicy` (`:28`), `StoragePolicy` (`:57`),
`DiscardPolicy` (`:82`), `CompressionPolicy` (`:107`), `AckPolicy` (`:139`),
`DeliverPolicy` (`:176`), `ReplayPolicy` (`:219`) and `PriorityPolicy` (`:246`).
Each policy has
`wireValues`, the accepted spellings in protocol order, `toWire` and `ofWire`, so
a caller compares against the protocol's string rather than a Lean constructor
name. `CompressionPolicy` spells `none` and `s2`; `AckPolicy` includes
`flowControl` with the wire spelling `flow_control` (`:151`), whose
acknowledgements settle like `all`; `DeliverPolicy` includes `lastPerSubject`
with the wire spelling `last_per_subject` (`:193-194`); `PriorityPolicy` spells
`none`, `overflow`, `pinned_client` and `prioritized` (`:258-260`). The module
imports nothing: it holds no `Lean.Data.Json`, which is what lets the consumer
model import it without a JSON library (`:10-16`).

The sets are the spellings this layer supports, not every value a server accepts.
`DeliverPolicy` still omits the server's `undefined` compatibility spelling for
`all` (`:174-175`). `AckPolicy.ofWire`'s fallthrough is written `Option.none`
(`:167`), so the constructor named `none` cannot capture an unknown spelling. The
configuration modules that own a policy's JSON define its `ToJson` and `FromJson`
instances, which wrap `toWire` and `ofWire`.

### `Nats.JetStream.Ttl` — the shared `Nats-TTL` encoder

`Nats/JetStream/Ttl.lean` is the single encoder shared by general JetStream
publishes and KV writes. It defines `header` (`:29`, `"Nats-TTL"`), `minTtlNs`
(`:33`, one second in nanoseconds), `wire?` (`:43`) and `field?` (`:62`).
`wire?` accepts a duration of at least one second and renders decimal seconds
with a trimmed nanosecond fraction (`1s`, `1.5s`, `1.000000001s`), refusing a
shorter value with the one-second error text; `field?` maps `none` to no field
and a present duration through `wire?` paired with the header name. The server's
`never` sentinel, the stream's `allow_msg_ttl` permission and the `max_age`
interaction stay broker rules. The module imports only `Nats.Wire`.

### `Nats.JetStream.Config.Stream` — a stream's configuration

`StreamConfig` (`:337`) holds the modeled stream settings with the wire object's field
names: `name`, `subjects`, `retention`, `storage`, the five signed limits
`max_consumers`/`max_msgs`/`max_msgs_per_subject`/`max_bytes`/`max_msg_size` (with
`-1` the unlimited sentinel), `max_age`, `discard`, `num_replicas`, `no_ack`,
`duplicate_window`, the direct-access booleans `allow_direct`, `mirror_direct` and
`allow_msg_ttl` (`:368`, `:370`, `:372`), `mirror` (`:374`), `sources` (`:376`),
`republish` (`:378`), `subject_transform` (`:381`), `metadata` (`:383`),
`placement` (`:385`) and `compression` (`:387`). Durations are integer
nanoseconds, and the replica key is `num_replicas`, not `replicas` (`:13-17`).

The nested records are `SubjectTransform` (`:160`) — required `src` (`:162`) and
`dest` (`:164`), with `ofJson?` (`:171`) and `toJson` (`:181`) — `StreamSource`
(`:200`) — required `name`, optional
`filter_subject`/`opt_start_seq`/`opt_start_time` and `subject_transforms`
(`:211`) defaulting to empty, with `external` and `consumer` source members
skipped whole — `Republish` (`:252`) — required `src` and `dest`, `headers_only`
defaulting to `false` — and `Placement` (`:290`) — optional `cluster` and a
`tags` array. `metadata` is a JSON object of string values, decoded in
deterministic key order; a wrong-typed object or non-string value is refused.
Their `ToJson`/`FromJson` instances (`:320-330`) wrap the per-record encoders and
decoders.

`StreamConfig.ofJson?` (`:581`) requires only `name`; a member it does not model is
skipped whole, while a modeled member of the wrong type is a typed error. An absent
or empty `subjects` becomes `[name]` only for an ordinary stream: a stream with a
`mirror` or nonempty `sources` keeps `#[]`, because the server refuses a mirror
with nonempty subjects and omits `subjects` for mirror and source streams
(`:588-599`). The policy members default to `limits`, `file`, `old` and `none`
(`CompressionPolicy`) (`:600-608`, `:630`); the signed limits normalize a zero to
`-1` (`limitMember`, `:507`), `num_replicas` normalizes a zero to `1` (`natMember`,
`:516`), and `max_age` defaults to `0`. `allow_direct`, `mirror_direct` and
`allow_msg_ttl` default to `false`; `mirror`, `republish`, `subject_transform`
and `placement` default to `none`; `sources` and `metadata` default to empty. An
absent or zero `duplicate_window` decodes as `defaultDuplicateWindow` (`:487`),
two minutes, clamped to a shorter nonzero `max_age` by `duplicateWindowDefault`
(`:493`); an explicit nonzero window above a nonzero `max_age` is refused
(`:617-618`). `toJson` (`:667`) writes every modeled member, with `subjects`, the
three direct-access booleans and `compression` always present;
`mirror`/`republish`/`subject_transform`/`placement` are omitted when `none`,
`sources`/`metadata` when empty, and each source's `subject_transforms` when
empty.

The policy `FromJson` instances (`:399-443`) accept exactly the policy's
`wireValues`; an unsupported spelling is refused with the accepted list named.

### `Nats.JetStream.Config.Consumer` — a consumer's configuration

`ConsumerConfig` (`:91`) holds the modeled consumer settings: `name` and
`durable_name` as `Option String`, the four policy members `ack_policy`,
`deliver_policy`, `replay_policy` and `priority_policy`, the other optional
settings `opt_start_seq`, `opt_start_time`, `ack_wait`, `max_deliver`,
`filter_subject`, `deliver_subject`, `deliver_group`, `max_ack_pending`,
`max_waiting`, `pause_until` (`:140`) and `priority_timeout` (`:147`), the array
members `backoff`, `filter_subjects` and `priority_groups` (`:127`, `:129`,
`:142`), the pull batch bound `max_batch` (`:132`), the always-written boolean
`flow_control` (`:135`) and `idle_heartbeat` (`:137`).

`ConsumerConfig.ofJson?` (`:330`) requires no member. The policies default to
`none`, `all`, `instant` and `none` (`priority_policy`, written always); an
absent `Option` member is `none`; and the seven numeric limits — `max_deliver`,
`ack_wait`, `max_ack_pending`, `max_waiting`, `max_batch`, `idle_heartbeat` and
`priority_timeout` — decode a present zero as `none` as well, leaving the server's
contextual default in place (a `pinned_client` policy with no timeout normalizes
on the server to two minutes, which a later info response reports).
`pause_until` is an optional RFC 3339 string kept as sent. `backoff`,
`filter_subjects` and `priority_groups` default to empty and refuse a present
`null`, wrong-typed array or wrong-typed element; `flow_control` defaults to
`false`; a present `null` is a wrong-typed member rather than `none`. The two
name members must agree when both are present (`checkNames`, `:313`). `toJson`
(`:397`) omits every `none` member, which is the wire form of no override, omits
empty `backoff`/`filter_subjects`/`priority_groups`, and always writes
`flow_control` and the four policies. The policy `FromJson` instances
(`:174-200`) accept the supported spellings including `flow_control`,
`last_per_subject` and the four priority policies, and refuse `undefined`; an
unsupported spelling is a refusal. The broker validates priority-group context
(a non-`none` policy needs a group and no `deliver_subject`, `none` refuses
groups and a positive timeout, and group names follow the server's alphabet and
length rule); those rules surface as API errors rather than being repeated in
the decoder.
A queue group's cumulative acknowledgement crosses its members: the server
settles every pending delivery at or below the acknowledgement's consumer
sequence across the whole group, so one member's acknowledgement can settle a
delivery another member holds. The server also refuses a push consumer whose
`ack_policy` is `none` and whose `max_ack_pending` is positive; `none`
acknowledges on delivery and keeps no pending entry to bound.

### `Nats.JetStream.ApiPrefix` — the API-root address

`Nats/JetStream/ApiPrefix.lean` holds the checked root subject every JetStream
API request is addressed under. `ApiPrefix` (`:30`) wraps one private prefix
string with `DecidableEq` and `BEq`; `ApiPrefix.default` (`:38`) is `$JS.API`,
`ApiPrefix.prefix` (`:45`) reads the root, and `ApiPrefix.subject` (`:50`)
appends a route suffix with one period (`$JS.API.STREAM.CREATE.ORDERS` for the
default and that suffix). `ApiPrefix.ofDomain?` (`:59`) accepts one
`Nats.isToken` domain and builds `$JS.<domain>.API`, refusing an empty,
dotted, whitespace, control or wildcard domain while reserving the server's
`ACK`/`FC`/`EVENT`/`SNAPSHOT` names to the server. `ApiPrefix.ofPrefix?` (`:72`)
accepts a root whose period-separated tokens are all valid subject tokens, such
as `$JS.API`, `$JS.X.API` or an imported/remapped `$JS.MINE.API`, and refuses
an empty root or malformed token. The module imports only `Nats.Subject`, has
no JSON, transport or `IO` dependency, is re-exported by `Nats.JetStream.Config`
alongside the configuration records, and every leaf builder, client and the
LeanIn fetch route derives its route from it, the default keeps every API
subject, request body and data subject byte-identical, and a configured prefix
leaves payloads and data subjects unchanged.

### `Nats.JetStream.Api.Error` — the shared error object

`ApiError` (`:28`) is `code : Int`, an optional `err_code : UInt16` and an optional
`description : String`. `ApiError.ofJson?` (`:73`) requires `code`, decodes `err_code`
as a number no greater than `maxErrCode` (`:66`, `:82-85`) rather than wrapping it,
and takes `description` when it is a string; a member the record does not model is
ignored. `toJson` (`:99`) writes only the members the value holds. The stream,
consumer, message-delete, account-info and consumer-pause responses and the
publish acknowledgement all decode their failure through this one type.

### `Nats.JetStream.Api.Stream` — stream administration

Every subject and request builder takes an optional trailing `ApiPrefix`
(default `$JS.API`), so the subjects here are the default routes. Under that
default the per-stream subjects are `$JS.API.STREAM.CREATE.{stream}`,
`.INFO.{stream}`, `.UPDATE.{stream}`, `.DELETE.{stream}`, `.PURGE.{stream}`,
`.SNAPSHOT.{stream}` and `.RESTORE.{stream}` (`:96-137`), built by the private
`StreamSubject.subject?` (`:87`), which derives `apiPrefix.subject` and refuses
a stream name that is not one `Nats.isToken`; the account-wide
`$JS.API.STREAM.LIST` and `.NAMES` (`:142`, `:148`) address no stream.
`CreateRequest.make?` (`:208`) also refuses a configuration whose `name` names
another stream, and its `body` (`:216`) is that configuration's JSON;
`UpdateRequest` (`:231`) carries the same complete `StreamConfig` JSON (`:251`).
`InfoRequest.body` (`:278`) sends the empty object when the request carries no
options, or an object with only the present `deleted_details`, `subjects_filter`
and `offset` members. `DeleteRequest.body` (`:372`) sends the empty object.
`StreamPurgeRequest.make?` (`:401`) builds one `$JS.API.STREAM.PURGE.{stream}`
request, refusing a non-token stream and refusing `seq` together with `keep`, and
its `body` (`:416`) emits only the present `seq`, `filter` and `keep` members
(unsigned decimals for `seq`/`keep`). The create/info/update responses decode
`config` through the shared `StreamConfig` decoder, so the widened configuration
members pass through.

`ListRequest` (`:301`) and `NamesRequest` (`:329`) carry an optional paging
`offset` and an optional subject `filter` under the protocol's `subject` member;
`make?` (`:315`, `:343`) builds the account-wide subject and `body` (`:322`,
`:350`) emits only the present members. `ListResult` (`:948`) decodes a
`stream_list_response` into `StreamListResponse` (`:736`): each entry is a stream
description without a per-entry `type`, and the page carries `total`, `offset` and
`limit`. `NamesResult` (`:989`) decodes a `stream_names_response` into
`StreamNamesResponse` (`:749`), whose `streams` are names; the clustered `missing`
and `offline` lists are ignored.

Every response must carry a string `type` (`envelope`, `:809`). A present `error`
decides the failure before the type is compared (`CreateResult.ofJson?`, `:844`),
because a pre-dispatch failure can carry a generic system-response type. Otherwise
the `type` must be the operation's own literal and the success members are decoded.
`StreamState` (`:510`) carries the message and byte counts, first and last
sequence, consumer count and first/last timestamps; `StreamState.empty` (`:551`)
is the zero state with Go's zero `time.Time` timestamps and `StreamState.toJson`
(`:563`) encodes the seven modeled members so a state round-trips through
`ofJson?` and can be submitted in a restore body. The create response (`:762`)
carries `config`, `created`, `state`, `ts` and an optional `did_create` that means
`false` when absent. The info response (`:779`) adds `total`, `offset` and `limit`;
the delete response (`:797`) carries `success`. `StreamPurgeResponse` (`:1068`)
carries `success` and the `purged` message count — the server has no bytes member
on 2.15.3 — and `PurgeResult` (`:1076`) decodes the
`io.nats.jetstream.api.v1.stream_purge_response` type with `ofJson?` (`:1096`),
error first and strict success, type and `purged` members.

`SnapshotRequest` (`:597`) carries the subject, `deliver_subject`, `no_consumers`,
optional `chunk_size` and `window_size` and `jsck`; its `make?` (`:619`) refuses
a non-token stream and a delivery subject that is not one `Nats.isPublishSubject`
(reserved destinations remain the server's refusal), and its `body` (`:631`)
always writes `deliver_subject` and writes the other members only when set or
true, matching the server's `omitempty` tags. `RestoreRequest` (`:655`) carries
the subject, `config` and `state`; its `make?` (`:671`) refuses a non-token stream
and a configuration whose `name` differs from the stream, and its `body` (`:679`)
writes `{"config": ..., "state": ...}`. `SnapshotResult` (`:1124`) and
`RestoreResult` (`:1170`) decode
`io.nats.jetstream.api.v1.stream_snapshot_response` (`config`, `state`) and
`stream_restore_response` (`deliver_subject`) through `ofJson?` (`:1144`, `:1189`),
error first and with the operation's exact success type; the final restore reply
reuses `CreateResult`. The snapshot and restore subjects respect `apiPrefix`,
while the server-returned acknowledgement reply subjects and restore
`deliver_subject` are used verbatim by the client.

### `Nats.JetStream.Api.Consumer` — consumer administration

Every subject and request builder takes an optional trailing `ApiPrefix`
(default `$JS.API`), so the subjects here are the default routes. Under that
default the subjects are `$JS.API.CONSUMER.CREATE.{stream}.{consumer}`, `.INFO`,
`.DELETE` and `.PAUSE` (`:92-110`), and both final tokens must be `Nats.isToken`
(`subject?`, `:82`); `CONSUMER.LIST.{stream}` and `.NAMES.{stream}` (`:128`,
`:134`) address only the stream. `CreateRequest.make?` (`:187`) refuses a body
whose `stream_name` differs from the subject's stream, and a configuration whose
`name` or `durable_name` names another consumer; the body (`:200`) is exactly
`{stream_name, config, action:"create"}`, carrying the widened `ConsumerConfig`.
The info and delete bodies are the empty object, and `ConsumerInfo` decodes the
same configuration through the shared decoder. `InfoRequest.make?` (`:219`) takes
the optional trailing prefix and its `body` (`:225`) is empty.
`PauseRequest.make?` (`:327`) builds one
`$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` request and its `body` (`:335`)
writes `{"pause_until": <RFC 3339 text>}` when present and `{}` when absent (the
resume request).

`ListRequest` (`:239`) and `NamesRequest` (`:264`) carry an optional paging
`offset`, omitted when absent; `make?` (`:251`, `:276`) builds the stream-addressed
subject and `body` (`:257`, `:282`) emits the present offset. `ListResult` (`:734`)
decodes a `consumer_list_response` into `ConsumerListResponse` (`:612`), each entry
a `ConsumerInfo`, with the page's `total`, `offset` and `limit`; `NamesResult`
(`:775`) decodes a `consumer_names_response` into `ConsumerNamesResponse` (`:625`),
whose `consumers` are names.

`SequenceInfo` (`:465`) is `consumer_seq`, `stream_seq` and an optional
`last_active`. `PriorityGroupState` (`:498`) is one reported priority-group entry:
a required `group : String` (`:500`), optional `pinned_client_id : Option String`
(`:502`) and optional `pinned_ts : Option String` (`:504`), decoded strictly by
`ofJson?` (`:513`) with an absent member as `none` and a `null` or wrong-typed
present member refused. `ConsumerInfo` (`:530`) is the consumer description both
create and info return: `stream_name`, `name`, `created`, `config`, `delivered`,
`ack_floor`, `num_ack_pending`, `num_redelivered`, `num_waiting`, `num_pending`
and `ts`, plus optional `paused : Bool` (`:555`, absent as `false`),
`pause_remaining : Option Nat` (`:559`, absent as `none`, present values decoded
strictly) and `priority_groups : Array PriorityGroupState` (`:563`, absent as
empty and present entries decoded strictly). The response decoders use the same
envelope rule as the stream ones — string `type`, error first, then the
operation's literal `consumer_create_response`, `consumer_info_response`,
`consumer_list_response`, `consumer_names_response`, `consumer_delete_response` or
`consumer_pause_response` (`envelope`, `:649`) — and a delete response (`:637`)
carries `success`. `PauseResponse` (`:851`) carries `paused`, `pause_until` and
optional `pause_remaining` nanoseconds; `PauseResult` (`:861`) decodes the
`io.nats.jetstream.api.v1.consumer_pause_response` type with `ofJson?` (`:880`),
error first and strict paused/timestamp/remaining members.

### `Nats.JetStream.Api.Msg` — the stream-message delete exchange

`Nats/JetStream/Api/Msg.lean` models `$JS.API.STREAM.MSG.DELETE.{stream}` (the
default prefix; the subject and request builders take an optional trailing
`ApiPrefix`) as a pure request/response layer with no transport or `IO`;
`STREAM.MSG.GET` stays in `Nats.JetStream.Get`. `MsgDeleteSubject.delete?` (`:61`)
builds the subject and
refuses a stream name that is not a single `Nats.isToken`. `MsgDeleteRequest`
(`:77`) carries the subject, `seq : UInt64` and `no_erase : Bool := false`;
`make?` (`:93`) refuses a non-token stream and `body` (`:104`) always writes `seq`
as an unsigned decimal and writes `no_erase` only when true (false is the server's
erase path, true its remove path). `MsgDeleteResponse` (`:164`) carries `success`.
`MsgDeleteResult` (`:170`) decodes the
`io.nats.jetstream.api.v1.stream_msg_delete_response` type with `ofJson?` (`:190`):
string `type`, error first with the whole `ApiError`, then strict success type and
boolean `success`; a missing or wrong-typed member is a refusal.

### `Nats.JetStream.Api.Account` — the account-info exchange

`Nats/JetStream/Api/Account.lean` models the account statistics `nats-server`
v2.15.3 serves on `$JS.API.INFO` (`accountSubject`, `:60`, the default literal;
`AccountSubject.info?` (`:69`) derives `INFO` under an optional `ApiPrefix`, and
`InfoRequest.make?` (`:345`) builds a request under one). The module records that
the server has no `$JS.API.ACCOUNT.INFO` or
`$JS.API.ACCOUNT.LIMITS` subject: the only `$JS.API.ACCOUNT.*` subjects are
purge and stream move/cancel, and account limits come from this same response.
`AccountLimits` (`:160`) carries `max_memory`, `max_storage`, `max_streams`,
`max_consumers`, `max_ack_pending`, `memory_max_stream_bytes`,
`storage_max_stream_bytes` (all `Int` so `-1` unlimited survives) and
`max_bytes_required : Bool`. `APIStats` (`:219`) carries `level`, `total`,
`errors` and optional `inflight`; `AccountInfo` (`:262`) carries the usage fields
`memory`, `storage`, `reserved_memory`, `reserved_storage`, `streams`,
`consumers`, `limits`, optional `domain` and `api`. The `tiers` map and other
unknown members are ignored. `InfoRequest` (`:336`) carries the default
`$JS.API.INFO` subject or the configured root and sends `{}` (`:350`); `InfoResult`
(`:379`) decodes the
`io.nats.jetstream.api.v1.account_info_response` type with `ofJson?` (`:399`),
error first and strict member decoding.

### `Nats.JetStream.Api.Direct` — the direct-get exchange

`Nats/JetStream/Api/Direct.lean` models `$JS.API.DIRECT.GET.<stream>` (the
default prefix; the subject and request builders take an optional trailing
`ApiPrefix`) as a pure
request/response layer with no transport or `IO`. `DirectSubject.get?` (`:90`)
builds the subject and refuses a stream name that is not a single `Nats.isToken`;
the server's alternate subject-suffix form
`$JS.API.DIRECT.GET.<stream>.<last_by_subj>` is documented but not built.
`DirectGetSelector` (`:110`) carries optional `seq`, `last_by_subj`,
`next_by_subj` and `batch`; `DirectGetSelector.validate?` (`:130`) refuses an
absent selector, `seq` with `last_by_subj`, `last_by_subj` with `next_by_subj`,
`last_by_subj` with `batch`, and `batch` below 1. `DirectGetRequest.make?`
(`:166`) pairs a stream with a validated selector and `body?` (`:180`) emits only
the present members (`seq` and `batch` as unsigned decimals). `no_wait` is
deliberately unmodeled because the server's direct-get request type has none on
2.15.3; `max_bytes`, `start_time`, `multi_last`, `up_to_seq`, `up_to_time` and
`no_hdr` remain unmodeled.

`DirectMessage` (`:261`) is decoded from a delivered `Nats.Msg` by
`DirectMessage.ofMessage?` (`:289`): required header metadata `Nats-Stream`,
`Nats-Subject`, `Nats-Sequence` and `Nats-Time-Stamp`, optional
`Nats-Num-Pending` and `Nats-Last-Sequence`, the payload as `data`, and the
response's full header block retained as `headers`. A missing block or a missing
or non-decodable required metadata field is a malformed response; a duplicate key
resolves to its last occurrence in wire order, so the server's appended metadata
supersedes a stored header of the same name. `DirectGetResponse` (`:322`)
classifies one response message: `.success (message)`, `.noMessageFound` for
status 404 with `Message Not Found`, `.badRequest` for status 408 with
`Bad Request`, `Empty Request` or `Malformed Request`, `.endOfBatch` for status
204, and `.status` for any other status with code and description bytes preserved
(`classify`, `:347`; `DirectGetResponse.ofMessage?`, `:364`). A batch yields one
`.success` per stored message followed by `.endOfBatch`; the caller collects the
batch. `DirectMessage` and `DirectGetResponse` derive `Repr, BEq` only;
`DirectGetSelector` keeps `DecidableEq`. The `Api` umbrella re-exports the leaf,
and the administration client has no direct-get operation.

### `Nats.JetStream.Ack.Protocol` — acknowledgement subjects and bodies

`AckAddress` (`:54`) is the seven fields an acknowledgement subject carries:
`stream`, `consumer`, `delivery`, `streamSeq`, `consumerSeq`, `timestamp` and
`pending`. `AckAddress.parse` (`:126`) selects the ADR-37 form by token count: the
v1 form is exactly nine tokens, the v2 form at least eleven, and ten is neither. In
the v2 form the domain (`_` when absent), the account hash and any extension tokens
after `pending` are opaque and unvalidated. The stream and consumer names must each
be one subject token (`tokenField`, `:92`), and every numeric field is ASCII decimal
only (`decimal?`, `:76`); the timestamp is Unix nanoseconds.

A delivered message's `reply` subject is its acknowledgement subject, not the
reply subject of the publish request that stored the message: the
acknowledgement body is published on the delivery's own `reply` subject.
Application correlation travels in the payload or through a second result
stream.

`AckKind` (`:151`) is `ack`, `nak`, `nakWithDelay nanos`, `inProgress` or `term`, and
`AckKind.body` (`:166`) writes its exact bytes: `+ACK`, `-NAK`,
`-NAK {"delay": <decimal>}` with one space after the colon, `+WPI` and `+TERM`,
where the JSON `delay` value is the nanosecond count `nakWithDelay` carries. The
module imports only `Nats.Subject` and `Nats.Wire`, so it imports no JSON library.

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

`Delivery` (`:37`) is a pending delivery's stream sequence, delivery count and
acknowledgement subject; `State` (`:47`) is the pending list; `State.wellFormed`
(`:54`) says no two pending records share a stream sequence; `Input` (`:59`) is a
delivery arriving or an acknowledgement for a sequence; and `step` (`:78`) is the
transition under an `AckPolicy`.

Under `explicit`, `all` and `flow_control`, a delivery whose sequence is already
pending refreshes that record in place — its count and acknowledgement subject
change and its position does not — and a new sequence is appended (`:78-84`). An
acknowledgement under `explicit` removes exactly its own sequence; under `all` and
`flow_control` it removes every pending sequence at or below the acknowledged one
(`:88-101`). Under `none` the consumer keeps no bookkeeping, so either input leaves
the state unchanged (`:86`). The model is pure and carries no proof field; its
invariant is a statement about the states it produces (`:26-28`). The `ackSubject` a pending record carries is the delivered
message's `reply` subject as text, not the reply subject of the publish request
that stored the message.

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

### `Nats.JetStream.Get` — the stream-message get exchange

`Nats/JetStream/Get.lean` models one `$JS.API.STREAM.MSG.GET.<stream>` request
(the default prefix; `get?` and `GetRequest.make?` take an optional trailing
`ApiPrefix`):
`get?` (`:61`) builds the subject, `GetSelector` (`:78`) carries the members of
one of the four accepted combinations — `seq`, `last_by_subj`, `next_by_subj`, or
`seq` with `next_by_subj` — and `validate?` (`:96`) refuses an absent selector,
`seq` with `last_by_subj`, and `last_by_subj` with `next_by_subj` before anything
reaches the wire. `GetRequest.make?` (`:125`) pairs a stream with a validated
selector, and `body?` (`:137`) builds the JSON body value with every absent
member omitted. `StoredMessage` (`:307`) decodes a success response's `subject`, `seq`,
payload `data`, optional raw `hdrs` (both standard base64) and the store `time`
as the server's RFC3339 text; `GetResponse` (`:357`) keeps the operation's three
terminal status pairs — `(404, 10037)`, `(404, 10059)` and `(400, 10003)` — with
the full error object, and any other API failure stays `apiError` rather than
being guessed into one of them. The module is pure and imports
`Lean.Data.Json`, `Nats.Subject` and the shared error object; it is the
message-get exchange the root imports, and the two administration leaves bring
JSON into the same closure while `Api.Msg`, `Api.Account` and `Api.Direct` are
compiled through the `Api` umbrella by the checks' coverage module.

### `Nats.JetStream.Kv` — the key-value mapping, client and watch

`Nats/JetStream/Kv.lean` is the mapping's entry point. A bucket is the stream
`KV_<bucket>` over `$KV.<bucket>.>`; `Kv.Key` holds the key grammar — `valid`
(`Nats/JetStream/Kv/Key.lean:60`), the filter grammar `validFilter` and
`filter?` (`:90`, `:128`) accepting key tokens with whole `*` and a final `>`,
and the subject builders `subjectPrefix`, `subjectFilter` and `subject?`
(`:94`, `:100`, `:113`) — and `Kv.Bucket` maps a `BucketConfig` (`:53`, with
`allowMsgTtl` defaulting to `false` at `Nats/JetStream/Kv/Bucket.lean:65`) onto
the stream members a bucket decides (`BucketStreamConfig`, `:74`; `streamName`,
`:159`; `streamConfig`, `:170`). `BucketInfo` (`:108`) carries the
filtered per-subject counts, and `BucketStatus` (`:122`) with
`BucketInfo.status` (`:147`) projects messages, bytes, the configured history
depth (preserving `-1`), last sequence and those counts. `Kv.Operation` (`:101`)
is `DEL` or `PURGE`, `Mutation` (`:121`) is a create, update, delete or purge,
and `Mutation.subject?` (`:170`) and `Mutation.headers` (`:183`) name the
publish: a create or update carries `Nats-Expected-Last-Subject-Sequence`, a
delete carries `KV-Operation: DEL`, and a purge carries `KV-Operation: PURGE`
with `Nats-Rollup: sub`. The `Nats-TTL` header is encoded by the shared
`Nats.JetStream.Ttl` module (`Nats/JetStream/Ttl.lean:29,33,43,62`), and
`Mutation.headersWith?` (`:202`) adds it beside the expected-sequence header
while refusing it on a marker. `Kv.Purge`
(`Nats/JetStream/Kv/Purge.lean`) models the bucket purge: `BucketPurgeRequest`
(`:61`) with `make?` (`:78`, taking an optional trailing `ApiPrefix`) and the
`{"filter":"$KV.<bucket>.>"}` body (`:87`),
and `BucketPurgeResult` (`:98`) with `ofJsonString?` (`:169`) for the success,
`success:false`, error and malformed outcomes.

`Kv.Client` is the transport-neutral client. `Exchange`
(`Nats/JetStream/Kv/Client.lean:132`) is one bounded request/reply, `Host`
(`:150`) supplies `request` and `pullBatch`, and `Client` (`:174`) holds a host,
the deadline its requests carry and `apiPrefix : ApiPrefix := .default` (`:180`).
Every API request subject derives from `client.apiPrefix` (`$JS.API` by default,
or a configured domain or remapped prefix), while the KV data publishes stay
`$KV.<bucket>...`. One typed error type per operation keeps the
client's own outcome apart from the transport's message — `CreateError` (`:187`),
`MutationError` (`:201`), `GetError` (`:238`) with `Missing` (`:230`),
`ConsumerError` (`:262`), `NextError` (`:285`), `HistoryError` (`:310`),
`KeysError` (`:334`), `BucketInfoError` (`:355`), `UpdateBucketError` (`:396`)
and `DeleteBucketError` (`:417`), with `PurgeBucketError` (`:438`) for a bucket
purge and `UpdateSettings` (`:374`). `createBucket` (`:571`), `put` (`:655`),
`createIfAbsent` (`:676`), `compareAndUpdate` (`:694`), `delete` (`:709`),
`purge` (`:724`), `get` (`:781`), `keyExists` (`:817`) and `purgeBucket`
(`:1214`) are request/reply exchanges or publishes; the mutations take an
optional `ttlNs`. `bucketInfo` (`:1063`) reads the stream with filtered,
offset-paged `STREAM.INFO` requests and collects the per-subject counts,
`bucketStatus` (`:1086`) projects that result through `BucketInfo.status`,
`updateBucket` (`:1115`) reads the current configuration and resubmits it with
only the requested history, max age and storage replaced, and `deleteBucket`
(`:1169`) removes the stream and its consumers. `history` (`:1501`) reads a
key's revisions through a caller-named ephemeral pull consumer, one no-wait
single-message pull per revision; `keys` (`:1625`) and `keyRevisions` (`:1645`)
share the bounded bucket read, and the latter folds the pure `KeyState` into
each live key's latest put sequence (a key delete leaves a marker that reads
`Missing.deleted`, a key purge leaves a rolled-up `PURGE` marker, and a bucket
purge removes every message and marker so keys read as never written);
`watch` (`:1665`), `watchNext` (`:1689`) and `stopWatch` (`:1703`) create,
advance and stop a watch whose `Target` is a key, a pattern or the bucket.
`Kv.Watch` is the pure model those deliveries are classified into: `Target`
(`Nats/JetStream/Kv/Watch.lean:45`) with `filter?` (`:65`), `Kind` is put,
delete or purge (`:75`), `Entry` (`:119`) carries the subject, payload bytes,
parsed header block, stream sequence and kind with `Entry.key?` (`:140`) for
the key suffix, `KeyState` (`:162`) is the per-key latest-operation state, and
`Handle` (`:214`) is the consumer a watch owns. A pull
delivery carries no stored `time`, and the model invents none.

### `Nats.JetStream.Object` — metadata, chunks and the object client

`Nats/JetStream/Object.lean` holds the object-store values and imports nothing:
`Meta` (`:51`) is the metadata record, `chunkSize` (`:32`) is the fixed 128 KiB
boundary, `zeroTime` (`:40`) is the placeholder the wire document carries
instead of an in-memory modification time, and `base64UrlEncode` (`:89`) is the
padded spelling the subjects and digest rest on. `Object.Meta` is the JSON leaf:
`Meta.ofJson?` (`Nats/JetStream/Object/Meta.lean:111`) and `Meta.toJson` (`:137`)
decode and encode the document, and `metaSubjectFor` (`:158`) builds
`$O.<bucket>.M.<base64url name>`. The same leaf models a link's `options.link`
target (`Link`, `:176`) and a document's user-metadata map (`Document`, `:224`).
`Object.Chunk` holds the chunk subject `chunkSubjectFor`
(`Nats/JetStream/Object/Chunk.lean:43`), the chunk count and chunking rule
(`chunkCount` `:52`, `chunkify` `:61`), assembly (`assemble` `:67`), the
streaming framer (`ChunkFramer` `:79-143`, with `init`, `push`, `finish` and
`frame`, buffering fewer than one chunk), the incremental SHA-256
(`Sha256.State` `:233`; `init` `:242`, `update` `:250`, `finalize` `:306`;
one-shot `Sha256.digest` `:325`), and the content digest `digest` (`:332`)
beside the same-form per-chunk `chunkDigest` (`:337`), a SHA-256 implemented in
Lean so the core needs no cryptography dependency.

`Object.Transfer` holds the streaming and resumable-upload values and pure
rules, importing only `Object`, `Object.Meta` and `Object.Chunk`: caller-supplied
`Source` (`Nats/JetStream/Object/Transfer.lean:41`) and `Sink` (`:49`)
callbacks, `UploadedChunk` (`:55`), `Upload` (`:66`), `ResumePoint` (`:90`,
`.index n` or `.digest d`), `ChunkInfo` (`:100`) and `ObjectInfo` (`:114`),
beside `validateUploadRecords` (`:128`), `recordChunk` (`:159`), `deriveMeta`
(`:185`), `planResume` (`:204`) and `validateChunkInfo` (`:253`).

`Object.Client` is the transport-neutral client, and its `Broker`
(`Nats/JetStream/Object/Client.lean:115`) is a request, a publish, an
acknowledged `publishAck` and a bounded `pullBatch`; `Client` (`:161`) is a
broker, a bucket, a deadline, the chunk-group sequence it has handed out and
`apiPrefix : ApiPrefix := .default` (`:171`). Every JetStream API request
derives from `client.apiPrefix` (`$JS.API` by default, or a configured domain or
remapped prefix), while object data subjects stay `$O.<bucket>.C...` and
`$O.<bucket>.M...` and payloads, headers and digests stay unchanged. The
`publishAck` path is the one a put, an object link or bucket link, and a
metadata update use, because a sealed stream drops a no-reply publish without
reporting it. `create` (`:344`) validates the bucket as one subject token, takes
an optional trailing `apiPrefix`, and builds the client, `createBucket` (`:442`)
creates `OBJ_<bucket>`,
`bucketStatus` (`:504`) reads the bucket stream, `updateBucket` (`:572`)
replaces only the requested max-bytes member of the configuration it read,
`seal` (`:597`) seals the bucket, and `deleteBucket` (`:614`) removes the
stream. `put` (`:663`) publishes the chunks and then the rolled-up metadata, and
`putFromSource` (`:766`) reads at most one chunk per `Source` request, frames
the pieces with `ChunkFramer`, records each acknowledged chunk, hashes
incrementally and publishes the metadata last; its `PutOutcome` (`:309`) is
`.complete` with the metadata or `.incomplete` with the recorded upload when a
source, chunk or metadata publication fails after the upload started.
`metadata` (`:882`) reads one document, `get` (`:1039`) reads metadata and
chunks into a `StoredObject` (`:893`) while following object links, and
`getToSink` (`:1091`) resolves links on the same terms and streams one stored
chunk at a time to the caller's `Sink`, enforcing the metadata's size and
whole-object digest incrementally (a mismatch is `sizeMismatch` or
`digestMismatch`, a sink failure is `sink`, and chunks already written are not
rolled back). `info` (`:1364`) reads the latest metadata document without
following links and the metadata's chunk count of stored chunks through
request/reply `STREAM.MSG.GET`, returning ordered `ChunkInfo` entries validated
against the document by `validateChunkInfo` (a link or tombstone lists no
chunks). `resumeUpload` (`:1269`) validates the upload's bucket and records,
selects the continuation through `planResume` by index or unique per-chunk
digest, probes the chunk subject with `STREAM.MSG.GET` (`next_by_subj`) for a
zero continuation and refuses when a stored chunk exists, and for a nonzero
continuation checks the stored prefix through a filtered `STREAM.INFO` and
`STREAM.MSG.GET` (`next_by_subj`) one chunk at a time and hashes it; it refuses
with `Error.resumeRefused` without publishing when the server does not expose or
retain the prefix, a stored chunk exists where the point selects an empty
prefix, or the prefix mismatches, and then publishes only the
remaining chunks from the continuation source and the metadata; the observed
`nats-server` v2.15.3 has no dedicated object-store resume endpoint, so resume
is this client-side verification over generic stream primitives. `list`
(`:1487`) reads a subject-filtered `STREAM.INFO`, and `delete` (`:1588`)
publishes the tombstone and then purges the chunks. `link` (`:1671`) and
`bucketLink` (`:1692`) publish a link document, `update` (`:1721`) replaces
only the description and user-metadata members while keeping the chunks and
digest, and `watch` (`:1856`), `watchNext` (`:1889`) and `stopWatch` (`:1905`)
create, advance and stop the metadata watch. That watch is new-only and
replays no history: metadata publication carries `Nats-Rollup: sub`, so each
name's latest state replaces its previous message, and one bounded
`CONSUMER.MSG.NEXT` pull with `batch=1` and `no_wait=true` yields a
`Watch.Entry` (`Nats/JetStream/Object/Meta.lean:367`) classified as a put or a
delete from the document's `deleted` member. A watch entry carries no stream
sequence, and the acknowledged `publishAck` transport shared by a put, an
object link or bucket link, and a metadata update is what makes a
sealed-stream refusal observable; JO3 confirms each mutation in `list` before
pulling, as a visibility barrier. `Error` (`:184`) is the layer's own outcome:
a broker failure, an invalid input, `api` for a server refusal that keeps the
whole `ApiError`, `malformed` for an answer this layer cannot decode, a missing
or already-deleted object, `linkObject` for a bucket link or a link cycle, a
missing or mismatched chunk, a size or digest mismatch, `purgeFailed` for the
state in which the tombstone is published while the chunks may remain,
`bucketNotDeleted` and `consumerNotDeleted` for a `success: false` delete,
`source` for a failed or oversized source response, `sink` for a failed sink
write, `resumeRefused` for an unavailable or mismatched stored prefix, and the
watch's consumer deleted/status failures. Both this client and `Kv.Client`
stay outside `Nats.lean`'s imports, and each example supplies its adapter.

### `Nats.JetStream.Admin.Client` — administration client

`Nats/JetStream/Admin/Client.lean` is the transport-neutral administration
client. It imports `Lean.Data.Json`, `Nats.Request`, the `Api.Stream`,
`Api.Consumer`, `Api.Msg` and `Api.Account` leaves and the `Nats.JetStream.Get`
leaf, and no transport. `Exchange` (`:61`) is one bounded request/reply —
subject, body and deadline — `Host` (`:75`) performs it and returns the
transport's own error or the core's `Nats.RequestResult`, and `Client` (`:92`)
holds a host, `apiPrefix : ApiPrefix := .default`, and the deadline every
operation passes on; each request derives its subject under `client.apiPrefix`
(`$JS.API` by default) while payloads and response decoding stay unchanged.

`Error` (`:110`) keeps the outcomes distinct: `invalidRequest` for a name or
input the leaf builders refuse, `request` for a request that settled without an
answer, `transport` for the host's failure, `malformed` for a reply this layer
cannot decode, `apiError` for a server refusal — the whole `ApiError` — and
`notDeleted` for a delete or purge answered `success: false` without an error,
which is never reported as a deletion or purge. Each request is exactly one
exchange, and a listing is a bounded sequence of page exchanges; no other
operation issues more than one. There is no retry, no implicit read before an
update or delete, and no request passthrough.

The closed operation set is eighteen operations. Streams: `createStream` (`:193`)
sends the complete `StreamConfig` — including the modeled mirror and sources,
republish, subject transforms, direct-access flags, metadata, placement and
compression — and returns
`StreamCreateResponse` with its `did_create`; `infoStream` (`:209`) takes the
optional `StreamInfoRequest` and returns `StreamInfoResponse`; `updateStream`
(`:234`) resubmits the complete configuration and returns the applied
`StreamUpdateResponse`; `deleteStream` (`:252`) returns `StreamDeleteResponse`;
`purgeStream` (`:282`) takes optional `seq`, `filter` and `keep`, refuses `seq`
with `keep` as `invalidRequest` before the wire, returns `StreamPurgeResponse`
(`success`, `purged` message count) or `notDeleted` on `success: false`;
`listStreams` (`:348`) and `streamNames` (`:389`) take an optional subject filter.
Consumers: `createConsumer` (`:403`) sends one
`$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request (the default prefix; every
operation passes `client.apiPrefix` so a configured prefix moves the route) and
returns `ConsumerInfo`; `infoConsumer` (`:419`) returns the same structured
description, including `paused`/`pause_remaining` and typed `priority_groups`;
`pauseConsumer` (`:460`) sends
`{"pause_until": pauseUntil}` and `resumeConsumer` (`:475`) sends `{}` on
`$JS.API.CONSUMER.PAUSE.{stream}.{consumer}`, both returning `PauseResponse`;
`deleteConsumer` (`:485`) returns `ConsumerDeleteResponse`; `listConsumers`
(`:542`) and `consumerNames` (`:583`) are addressed by stream and take no filter.
Account: `accountInfo` (`:597`) sends one `$JS.API.INFO` request with `{}` and
returns `AccountInfo`; `accountLimits` (`:619`) performs one `$JS.API.INFO`
exchange and returns its `limits` projection. Messages: `getMessage` (`:638`)
builds one `$JS.API.STREAM.MSG.GET.{stream}` request through the `Nats.JetStream.Get`
leaf and returns the stored message with its raw header bytes, mapping every
`GetResponse` failure to `.apiError` with the whole `ApiError`; `deleteMessage`
(`:668`) sends one `$JS.API.STREAM.MSG.DELETE.{stream}` request carrying `seq` and
`no_erase` only when true, returns `MsgDeleteResponse` or `notDeleted` naming
stream and sequence. The expanded stream and consumer configurations pass through
create, info and update through the shared decoders; no member outside
`StreamConfig` is preserved on update. The client has no direct-get operation —
`Api.Direct` is a leaf beside the administration leaves.

A listing aggregates every page: the next page starts at the server-reported
`offset + limit`, not at the number of entries the page returned, because a
clustered response can omit a missing or offline entry while still counting it in
`total` (`collectStreams`, `:325`; `collectConsumers`, `:524`). A page whose
`offset + limit` does not advance past the requested offset is `malformed` rather
than a loop that never ends. The client stays outside `Nats.lean`'s imports, and
`examples/jetstream-admin/` supplies the LeanIn hosts.

### `Nats.JetStream.Snapshot` — stream snapshot and restore client

`Nats/JetStream/Snapshot.lean` is the transport-neutral snapshot/restore client
and is imported by `Nats.lean` at `:31`. `maxSubscriptionCapacity` (`:119`) is
`32769`, the worst-case number of messages a host's snapshot delivery
subscription must be able to queue without dropping any: on nats-server
v2.15.3 the server clamps `chunk_size` to 1 KiB..1 MiB (default 128 KiB) and
`window_size` to 1 KiB..32 MiB (default 8 MiB), sets `wndSize` to
`max(window_size, chunk_size)` and `maxInflight = wndSize / chunk_size` (at
most `32 MiB / 1 KiB = 32768`), sends at most `maxInflight` data chunks before
acknowledgements including a reply-less trailing partial chunk on a slot, and
sends the empty terminal message without a slot, so `maxInflight + 1` messages
can be offered; the bound is scoped to those clamps and the example LeanIn host
sizes each snapshot subscription to it. `Arrival` (`:122`) reports `message`,
`silent` or `ended` from a bounded receive; `Exchange` (`:137`) is one bounded
request/reply exchange; `Subscription transportError` (`:158`) pairs a bounded
`nextWithin` with an `unsubscribe`; `Host transportError` (`:173`) supplies
`request`, `publish` and `subscribe`, whose subscription must be sized to at
least `maxSubscriptionCapacity` messages (or otherwise guarantee no drop); and
`Client transportError` (`:201`) holds the host, `timeoutMs := 5000` and
`apiPrefix := .default`. `Error transportError` (`:225`) keeps `invalidRequest`,
`request`, `transport`, `malformed`, `apiError`, `protocolStatus` and
`incomplete` distinct, with `Incomplete` (`:212`) naming `.timedOut timeoutMs`
or `.ended`. `SnapshotOptions` (`:244`), `SnapshotCompletion` (`:259`),
`RestoreOptions` (`:275`) and `RestoreCompletion` (`:286`) carry the options and
results, and `snapshotStream` (`:414`) and `restoreStream` (`:495`) run the two
protocols.

The protocol follows nats-server v2.15.3. `snapshotStream` subscribes to the
caller's validated delivery subject before sending one snapshot request under
`client.apiPrefix`, decodes the direct response or `ApiError`, and receives each
chunk within `client.timeoutMs`: a reply-bearing chunk is acknowledged with an
empty payload on the exact server reply subject, a reply-less trailing partial
chunk is valid and unacked, and an empty terminal payload with absent headers or
status `204` succeeds while any other status becomes `.protocolStatus`. The
client does not parse the archive or verify checksums: v2.15.3 accepts and
forwards `jsck` and its v2 snapshot verifies each record's checksum while reading,
so a checksum or abort failure arrives as a direct `ApiError` or a terminal `500`
status. `restoreStream` sends one restore request with `config` and `state`,
decodes the server-generated `deliver_subject`, sends each chunk and the final
empty terminator as bounded requests on that exact subject, treats an empty chunk
reply as the flow acknowledgement and a non-empty `stream_create_response` error
envelope as `.apiError`, and decodes the final reply as `CreateResult`. Request
routes follow `apiPrefix`; server-returned ack and restore-deliver subjects are
never rebuilt from it, and a domain-configured live run observes them without a
domain prefix. After a successful snapshot subscribe the subscription is released
exactly once on every exit path with the primary error preserved, and no
acknowledgement, chunk or terminator is published after a failure.

### `Nats.JetStream.Delivery` — the delivery and acknowledgement engine

`Nats/JetStream/Delivery.lean` is one consumer's pending-delivery engine, pure
except that every time it uses is an input. `Config` (`:80`) carries the
acknowledgement policy, `ackWait`, `maxDeliver` and `maxAckPending`; `Pending`
(`:98`) is a pending record's acknowledgement address and stored deadline;
`State` (`:108`) is the pending list, the delivered
`deliveredSeqs` frontier and the cumulative `ackFloor`; `Event` is a take, a
settlement or an expiry. `take` (`:224`) admits a delivery subject to the pending
bound, and `step` (`:317`) is the transition: an acknowledgement settles by
policy — `explicit` on its own sequence, `all` and `flow_control` through
`ackAll` (`:256`) — a `term` settles without redelivery, max-deliver exhaustion
removes the record, and each settlement advances the floor over the ordered
prefix of delivered sequences that are no longer pending. A negative
acknowledgement, a working acknowledgement and an ordinary acknowledgement-wait
expiry keep the record pending and model redelivery; `AckPolicy.none` keeps the
no-op, and `AckPolicy.flowControl` settles like `all` (`:323`). The
`ackAddress` `take` is given is the `AckAddress` parsed from the delivered
message's `reply` subject, not the reply subject of the publish request that
stored the message.

`State.wellFormed` (`:126`) is the invariant the transition preserves: pending
stream sequences are distinct, a finite `maxAckPending` bounds the list, the
frontier is strictly increasing and above the floor, every pending sequence is in
the frontier, and a nonempty frontier's head is pending. The theorem
`Nats.JetStream.Invariants.Delivery.step_preserves_delivery_invariant_and_exact_settlements_advance_floor`
(`Nats/JetStream/Invariants/Delivery.lean:778`) establishes preservation and the
exact settlement result, and is resolved in the
[proof map](proofs.md#the-delivery-engine-result).

**Left to other layers.** The engine reads no clock, opens no socket and starts
no task. A delivery, a settlement and an expiry are inputs, and a redelivery is a
`Delivery` value rather than a timer; no result says a server redelivered a
message or accepted a settlement.

### `Nats.JetStream.Submit` — publish acknowledgement and submit state

`Nats/JetStream/Submit.lean` is the pure classification, correlation and retry
state for publish acknowledgements and application results. `Receipt` (`:97`)
classifies a decoded `PubAckResult` as stored, duplicate or refused, keeping the
stream and sequence; `publishOutcomeOfResult?` (`:167`) turns a bounded request's
settled result into the typed `PublishOutcome`. `messageIdHeaders` (`:66`) writes
the `Nats-Msg-Id` field, `publishHeaders?` (`:76`) writes it first and appends
the `Nats-TTL` field from the shared `Nats.JetStream.Ttl` encoder when a TTL is
given, `messageIdOf` (`:86`) reads the message id, and `Attempt.retry` (`:224`)
keeps a submission — its message id and any TTL — while changing only its inbox,
so a retry is the identity the stream's duplicate window deduplicates on.
`Submission` (`:179`) carries the optional `ttlNs` (`:189`) and `headers?`
(`:197`) builds its header block or refuses a sub-second TTL before any publish.
`Attempt.step` (`:294`) settles a
bounded publish attempt from one event, and `Route` (`:324`) keeps the application
inbox and the two settlements apart: an acknowledgement never settles the
application outcome and an application result never settles the acknowledgement;
`Route.step` (`:361`) and
`Route.result?` (`:399`) compose them into the joined `SubmitResult`. `Window`
folds acknowledgements into the store count a caller can inspect.

**Left to other layers.** This model has no theorem: its classification,
correlation and retry rules are established by `NatsTest/JetStream/Submit.lean`'s
scripted checks. It names no `IO` and no transport; a transport supplies the
answer, the deadline event and its own close. One adapter builds on this model,
and it is unadvertised: the LeanIn adapter
(`packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean`), whose own
header calls it a transport adapter, not an advertised route. Its public
boundary is covered by
`packages/transport-leanin/tests/L6-jetstream-submit.contract.md`, whose nine
contracts drive `publishWithAck` and `submit` through loopback `nats-server`
2.15.3 and controlled peers; its `submit` path is also exercised by JS1–JS3
through `JetStreamServiceCaller` under the service's local `nats-server` v2.15.3
scenarios — service-composition coverage, not a dedicated adapter-package broker
contract.

### `Nats.JetStream.Runtime` — push, flow and pull loops

`Nats/JetStream/Runtime/Push.lean` is the transport-neutral push-consumer loop.
`Ops` (`:176`) supplies `subscribe`, `subscribeWithQueue` (`:190`), `next`,
`settle`, `flush`, `unsubscribe`, `nowMs` and an `errorMessage` projection;
`subscribeWithQueue`'s default ignores the group and delegates to `subscribe`, so
a transport without a queue-group route keeps the subject-only subscription.
`Config` (`:223`) carries the delivery configuration, the subject,
`deliverGroup` (`:232`) and `maxInFlight` (`:245`): `none` is unbounded dispatch
with each settlement published when its handler completes, `some n` takes a slot
before dispatch and holds the next delivery until a slot frees, publishing every
settlement — the explicit acknowledgement, failure negative acknowledgement,
`.term`, `working`, cumulative `.all` acknowledgements once the completion
frontier allows them, and deferred retries — in consumer-delivery order, and
`some 0` is refused before subscribing with `invalid Push config: maxInFlight
must be positive`. A grouped non-explicit consumer is refused before subscribing
as `.handler "invalid Push config: a grouped push consumer requires explicit
acknowledgement"`; a `.none` consumer with a finite `maxAckPending` as
`"invalid Push config: ack_policy none cannot declare maxAckPending"`; and an
`.all` or `.flowControl` consumer with a finite `maxAckPending` as `"invalid Push
config: a cumulative acknowledgement policy requires maxAckPending none"`.
`run` (`:1674`) subscribes through `subscribeWithQueue`, orders the interest
flush, reads one delivery at a time and hands it to a task of its own,
while every delivery-engine decision and settlement is made under one coordinator
mutex. A handler's outcome is published as a settlement on the delivery's own
reply subject, a redelivery of a sequence whose handler is still running is
remembered rather than dispatched again, and the loop waits for every handler task
before returning. Under `.explicit`, `.all` and `.flowControl` a `.working`
outcome publishes `+WPI` on the delivery's exact raw reply and keeps the delivery
pending so its acknowledgement wait restarts; under `.all` or `.flowControl` a
cumulative acknowledgement is withheld until every earlier accepted delivery has
a terminal decision, and `.working` or `.nak` keeps a sequence nonterminal while
`.term` is terminal and drains withheld acknowledgements. Under `.none` the loop
is dispatch-only and ignores every handler outcome, `.working` included; the
service binding refuses `.working` under push `.none` before any result or
settlement publication, leaving raw `Msg.reply` or `AckKind.inProgress` as the
escape hatch.

`Nats/JetStream/Runtime/Flow.lean` keeps Push's loop and adds `reply` and
`nextWithin` to its `Ops` (`:182`); `run` (`:1004`) intercepts a status-100
flow-control request and answers its reply subject, recognizes a status-100 idle
heartbeat (including a `Nats-Consumer-Stalled` reply subject), refreshes a
liveness bound, supports drain and an ordered mode, and withholds a control reply
until every piece of work the loop accepted has finished. It runs its
configuration through `Push.run`, so it inherits Push's pre-subscription refusals
and adds none of its own; `AckPolicy.flowControl` is accepted and accounted like
`all` in the Flow loop, and a documented limitation is that `Ops.reply` publishes
an empty body (`:186`) while the server's flow-control acknowledgement path reads
`Nats-Last-Consumer`/`Nats-Last-Stream` response headers
(`Runtime/Flow.lean:34-42`), which that signature cannot express. It has no
broker contract for its external control signal.

`Nats/JetStream/Runtime/Pull.lean` is the completion-paced pull loop. `Ops`
(`:160`) supplies a one-shot `fetch`, `settle`, `nowMs` and `ended`; `run`
(`:721`) keeps one fetch in flight for the bounded window's free capacity, asks
for that capacity as `batch`, passes the remaining deadline as `expires`
nanoseconds and a local millisecond wait, dispatches each delivery to its own
handler, and holds a window slot until
that handler has returned and its settlement has completed. It refreshes the
record for a redelivery while a handler is still active, drains accepted work when
the deadline or the transport's end arrives, and turns a raising handler into a
negative acknowledgement before reporting the failure. The runtime itself keeps
every acknowledgement policy, but the service binding refuses a non-explicit pull
binding (`.all`, `.none` or `.flowControl`) before any pull operation as an
`invalidConfiguration` failure, because the loop requires a parsed
acknowledgement reply for every delivery and always settles it; under the
supported explicit policy `.working` publishes `+WPI` on the exact raw reply,
leaves the server delivery pending and redelivers.

**Left to other layers.** All three loops are `IO` and none names a concrete
transport; `examples/jetstream-service/` supplies the LeanIn operations. Their checks
(`NatsTest/JetStream/RuntimePush.lean`, `RuntimeFlow.lean`, `RuntimePull.lean`)
drive scripted operations, fakes and check-supplied clocks, not a broker, and no
theorem establishes IO completion or settlement.

**The LeanIn carrier.**
`packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean` exposes
`Nats.Transport.LeanIn.JetStreamRuntime.{Push,Flow,Pull}.run`, and each
entrypoint runs its loop's own `run` unchanged while supplying only that loop's
`Ops`, so which delivery is read, which control request is answered and which
settlement a handler's outcome publishes stay the core runtime's decisions
rather than a second model. A run takes the caller's `Runtime.Handle` and
`Runtime.BlockingPool` and the caller-owned `Client`: the entrypoint submits the
loop with `Runtime.spawnBlockingE`, starts a callback's `IO` operation on the
executor with `LeanIn.Async.awaitOp` on the shared route, and waits on an
`IO.Promise` from the core-side thread alone, so no callback drives the
executor or stops the handle, the pool or the client. `Push.run` and `Flow.run`
forward the core `Config`, handler and typed failure unchanged; `Pull.run` names
the stream and consumer its one-shot `Client.fetch` requests on a
`FETCH.<inboxId>.<counter>` inbox and starts `Connection.waitClosedDetailed` on
the handle's connection once for the run, reading that task's cell without parking to observe the client's
end. A settlement publishes the core `Settlement`'s body through
`Nats.JetStream.Ack.AckKind.body`, and Flow's bounded read races the
subscription against the run's clock and rechecks `Subscription.tryNext` before
reporting silence, so a delivery already handed to the mailbox is not lost.
`packages/transport-leanin/tests/L6-jetstream-runtime.contract.md` covers the
public boundary: controlled loopback peers for the `flow`, `pull`, `push` and
`try-next` selectors, and one `broker` selector that runs Flow, Pull and Push
sequentially against a loopback `nats-server` 2.15.3 with JetStream and reads
that server's parsed trace and `CONSUMER.INFO` responses.

### `Nats.JetStream.Invariants` — the JetStream axiom gate

The module imports the connection gate for the audit command, the consumer model, its
three result modules, the fetch receive result and the delivery engine's result
module (`:11-17`), then registers six
theorem names at `:21-27`.
`Nats.lean:32` imports it, so the default library build audits them with the same
allowlist and report as the other gates. The delivery theorem is also audited beside
its model (`Nats/JetStream/Invariants/Delivery.lean:983-984`), so a build reports it
twice; the [proof map](proofs.md#the-jetstream-model-results) counts it once and
resolves the declarations and witnesses, with the
[fetch receive result](proofs.md#the-fetch-receive-result) and the
[delivery-engine result](proofs.md#the-delivery-engine-result) beside them.

**Left to other layers.** An
administration request stops at constructing a subject and a JSON object, an
acknowledgement stops at its bytes, a delivery or settlement is an input to the
delivery engine, and a batch or a decoded get response stops at the values retained;
carrying any of them is a client's business. The LeanIn package adds the one-shot
primitives — `Client.fetch` and `publishWithAck` — and a submit adapter that
compiles and drives the pure `Submit` model, while the example bridges carry the
KV, object, administration and snapshot/restore clients' exchanges and the
runtime loops' operations. The runtime loops themselves are mapped above. No check in this group
contacts a broker, so nothing here establishes a server's response to any JetStream
exchange, and the runtime checks establish scripted operation effects rather than IO
completion or settlement.

## `Nats.JetStream.Service` — the push/pull service binding

`Nats/JetStream/Service.lean` binds one handler to one JetStream consumer.
`Spec` (`:155`) holds the delivery engine's configuration and the push route the
consumer names; `Mode` (`:171`) selects push — `Push.Ops` and an optional
`maxInFlight` — or pull — `Pull.Ops`, a window and an absolute deadline;
`Outcome` (`:181`) is `.ack`, `.nak`, `.working` or `.term`; `Reply` (`:195`) is
a bare settlement or an answer on a caller inbox; and `Binding` (`:209`) carries
the spec, mode, handler, publication surface and refusal reporter. `run` (`:317`)
validates the mode's own settings before any transport call, forwards the
configuration to `Push.run` or `Pull.run` (with a `.working`-refusal side channel
for push `.none`), maps each outcome one-to-one, and ends as `End` (`:225`) or
`Failure` (`:235`).

The promise boundary covers explicit acknowledgement and, for an ungrouped push
binding with `maxAckPending := none`, cumulative `.all`: `.ack` publishes `+ACK`,
a raised handler is the runtime's `-NAK`, a refused result publication settles
`-NAK`, `.working` publishes `+WPI` on the delivery's exact raw reply after the
handler and after any answered result publication as a nonterminal settlement
whose redelivery reaches the handler again, and `.term` publishes `+TERM`. Under
push `.all` the completion frontier withholds later cumulative acknowledgements
while an earlier sequence is nonterminal (`.working` or `.nak`) and `.term`
drains them. An ungrouped push `.none` binding with `maxAckPending := none` is
dispatch-only and settles nothing; a handler asking for `.working` under push
`.none` returns `.error (.unsupportedOutcome .working)` before any result or
settlement publication. The binding refuses before any transport call: a push
binding without a deliver subject, a push window of zero, a grouped binding whose
policy is not `.explicit` (`"a grouped service requires explicit acknowledgement"`),
a `.flowControl` push binding, a `.none` or `.all` push binding with a finite
`maxAckPending`, a pull window of zero, and a non-explicit pull binding
(`"pull mode requires explicit acknowledgement"`). A raw `Msg.reply` publication
or `AckKind.inProgress` remains the escape hatch where the binding refuses and is
not library-managed there. A `Reply.answer`'s publication is awaited inside the
handler wrapper, so a delivery's result precedes its settlement; the order is per
delivery, not across deliveries, and a finite push window publishes every
settlement in consumer-delivery order. The push mode joins the consumer's queue
group through `Ops.subscribeWithQueue` only under explicit acknowledgement; the
pull mode reads neither the group nor the deliver subject, whose fetch route
belongs to the transport. This module is imported by nothing in `Nats.lean`.

## `Nats.JetStream.Service.Policy` — dedupe, retry and dead letter

`Nats/JetStream/Service/Policy.lean` wraps one binding's handler. `Config`
(`:124`) holds a positive `capacity`, a positive `maxAttempts`, `delayMs`, the
caller's `key` projection and the dead-letter subject; `Store` (`:144`) is the
bounded dedupe log behind one mutex, with `new` (`:151`), `decided?` (`:156`),
`record` (`:163`) and `size` (`:169`); and `Policy` (`:176`) carries the
configuration and store, built by `new` (`:183`) and run by `run` (`:312`).

A delivery whose key is recorded settles from the store without a second handler
invocation. A raised handler is `-NAK`ed after `delayMs` while its attempt count
is below `maxAttempts`; at the bound the policy publishes a `DeadLetter` on the
dead-letter subject through the binding's own publish surface and then settles
`+TERM`. Only terminal `.ack` and `.term` decisions are recorded — `.nak` and
`.working` are expected again — and a delivery with no parsed acknowledgement
address is never recorded. Under explicit acknowledgement a handler's `.working`
passes through as `+WPI` without a dedupe record, so a redelivery with the same
key reaches the handler again; a later terminal `.ack` or `.term` records the
decision, and retry/dead-letter accounting remains the acknowledgement address's
delivery count. The store holds at most `capacity` decisions, newest
first; eviction forgets the oldest and never rewrites a surviving decision.
Concurrent deliveries with the same key may both reach the handler, because the
lookup and the handler run are separate critical sections. A zero `capacity` or
`maxAttempts`, or a binding whose `spec.delivery.ackPolicy` is not `.explicit`,
is refused as `invalidConfiguration` before any transport call (the non-explicit
message is `the delivery policy requires explicit acknowledgement`), and `run`
then calls `Service.run`, whose own mode validation also precedes transport. The
module imports `Model`, `Service` and `Std.Sync.Mutex` and deliberately not
`Invariants`, so the shipped path carries no proof dependency; it is
outside `Nats.lean` too.

### The pure log model

`Nats/JetStream/Service/Policy/Model.lean` holds the values the policy records:
`Entry` (`:41`), `Log` (`:49`), `Log.lookup?` (`:59`), `Log.record` (`:65`) and
`DeadLetter` (`:74`). The module is pure — no `IO`, no clock — and is the model
the policy's theorems quantify over.

### The three log results

`Nats/JetStream/Service/Policy/Invariants.lean` states three results about that
model: `Log.record_bounded` (`:96`) — a recorded log never holds more entries
than its capacity; `Log.record_lookup_self` (`:103`) — with positive capacity, a
log answers for the key it just recorded with the recorded outcome; and
`Log.record_lookup_other` (`:114`) — recording one key never changes another
key's surviving settlement. Two `decide` witnesses after the statements exercise
the eviction branch, and the three names are registered with
`#assert_core_axioms` at `:165-168`. The module is imported by nothing and the
policy deliberately does not import it, so it is not in the default library
build's 164; it is built by name with
`nix develop -c lake build Nats.JetStream.Service.Policy.Invariants`, which
prints the three pass lines. The results are about the pure log, not about a
broker or a run.

## `Nats.Service.Micro` — the micro discovery surface

`Nats/Service/Micro.lean` holds the ADR-32 discovery surface. `Endpoint` (`:78`)
carries a name, metadata and the exact-key handler whose subject it reports;
`Definition` (`:93`) is the service's name, version, description, metadata and
ordered endpoints, with `discoveryPrefix : String := "$SRV"` and
`queueGroup : Option String := none`; `Clock` (`:116`) is the injectable wall
clock for `started` and monotonic clock for handler durations; `EndpointStats`
(`:147`) holds the counters and timings; `BuildError` (`:172`) has six
constructors — `invalidName`, `invalidVersion`, `invalidDiscoveryPrefix`,
`invalidQueueGroup`, `reservedSubject` and `duplicateSubject`; and `Micro`
(`:205`) is the built routing, subject list, configured queue group, generated
id and start time. `encodePing` (`:262`), `encodeInfo` (`:284`) and `encodeStats`
(`:316`) render the three ADR-32 responses; `build` (`:660`) validates in order
the service name, version, discovery prefix, queue group, reserved endpoint
subject and duplicate endpoint subject and refuses before reading the start time
or creating a responder, with the four configuration refusals returning before
the id is generated from the monotonic clock and eight random bytes.

The three verbs are answered under the configured discovery prefix (default
`$SRV`, honored verbatim including case), `<prefix>.PING`, `<prefix>.INFO` and
`<prefix>.STATS`, with exact-key subscriptions only; `build` subscribes the nine
prefixed discovery keys and the endpoint subjects, and refuses a reserved
endpoint subject using the configured keys. All three report `type`, `name`,
`id`, `version` and `metadata`; `INFO` adds `description` and an endpoint array;
`STATS` adds `started` and an endpoint array with `num_requests`, `num_errors`,
`last_error`, `processing_time`, `average_processing_time` and `data.in_flight`.
`INFO` and `STATS` report the configured `queueGroup` for every endpoint and
`""` when unset; the example serving layer joins the configured group on
endpoint subjects while discovery subscriptions stay plain. The counters are fed
in the instrumented endpoint handler the responder calls, at handler-return
timing under each endpoint's own lock: only `in_flight` rises while the handler
runs, `num_requests` and `processing_time` update on return, and `num_errors`
and `last_error` update on an error return. A raising handler answers with
`serviceErrorResponse` (code `500`, empty payload) under the error-tolerant
contract instead of propagating, and the in-flight count lives in `data` because
ADR-32 defines no standard member. The module imports `Nats.Service.Session`,
`Std.Sync.Mutex` and `Std.Time`, is not imported by `Nats.lean`, and states no
gated result.

## The system-account layer

### `Nats.Sys.Common` — shared typed layer, errors, context and client

`Nats/Sys/Common.lean` holds the shared typed layer for nats-server v2.15.3's
system-account request/reply plane. `ServerError` is the
`Nats.JetStream.ApiError` alias (`:61`), and the `Decode` helpers (`:65-285`)
enforce a strict JSON policy: required modelled members are required with
their exact JSON type, optional modelled members default only when absent,
unknown members are ignored whole, and a present wrong-typed or `null` member
is refused. `ServerID` (`:288`), `ServerInfo` (`:325`), `MsgBytes` (`:403`) and
`DataStats` (`:434`) decode with that policy. `Error transportError` (`:483`)
keeps `invalidRequest`, `permissionDenied`, `transport`, `noResponders`,
`timeout`, `collectionTimeout windowMs`, `closed`, `serverError` and
`malformed` distinct; `Error.ofRequestError` (`:510`) maps the core request
errors into it. `Context` (`:525`) is `.systemAccount account`, `.account
account` or `.unspecified`, with `requireSystem` (`:540`) refusing a declared
`.account` as `permissionDenied` before any exchange; `.unspecified` proceeds
and the server answer is authoritative. `Exchange` (`:553`) and
`CollectExchange` (`:569`) carry subject, payload, deadline and the
`stopOnEmpty` flag. `Host` (`:585`) has the two `IO` callbacks `request` and
`collect`; `Client` (`:600`) holds the host, the default request deadline,
collection window and declared context; `Responder` (`:612`) binds a
responder's `serverId` to its decoded response. `ServerEnvelope` (`:624`),
`decodeEnvelopeErrorFirst` (`:638`) and `decodeEnvelope` (`:654`) decode the
`server`/`data`/`error` envelope with an error member deciding first; a success
requires typed `server` and `data`. `requireToken` (`:686`) validates a single
subject token; `Client.requireSystem` (`:711`), `requestRaw` (`:725`),
`requestJson` (`:744`), `broadcastRaw` (`:850`) and `broadcast` (`:879`) are
the client operations. Broadcast publishes once with its reply inbox and
collects every reply in the window: zero replies are `.collectionTimeout
windowMs`, a status-503 header is `.noResponders`, and a malformed or error
reply is named by responder. The module imports `Lean.Data.Json`,
`Nats.Request`, `Nats.Headers`, `Nats.Subject` and
`Nats.JetStream.Api.Error`; it imports no transport and opens no socket.

### `Nats.Sys.Server.Monitor` — server monitoring endpoints and helpers

`Nats/Sys/Server/Monitor.lean` models the fifteen nats-server v2.15.3 server
endpoints. `ServerEndpoint` (`:148`) has `IDZ`, `STATSZ`, `VARZ`, `SUBSZ`,
`CONNZ`, `ROUTEZ`, `GATEWAYZ`, `LEAFZ`, `ACCOUNTZ`, `JSZ`, `HEALTHZ`,
`EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and `PROFILEZ`; `wire`, `ofWire?`, `all`
(`:185-229`), `broadcastSubject` (`:231`) and the legacy subject
`legacyStatszSubject` (`:236`) build `$SYS.REQ.SERVER.PING.<WIRE>` and
`$SYS.REQ.SERVER.PING`; `targetedSubject?` (`:244`) validates the server id as
one subject token and builds `$SYS.REQ.SERVER.<id>.<WIRE>`. Every endpoint has
its option record and exact `toJson` writer (`EventFilterOptions` `:259` through
`ProfilezOptions` `:732`), including the closed `ConnSort` strings (`:312`) and
`ConnState` numeric codes (`:368`), the `HealthzOptions` hyphenated keys
(`:635`) and `ProfilezOptions` nanosecond duration (`:732`). Response records
and strict `ofJson?`/`ofJsonString?` decoders cover `ServerStatsMsg` (`:998`)
and the bare `IDZ` `ServerID`, `Varz` (`:1029`), `Subsz` (`:1316`), `Connz`
(`:1550`), `Routez` (`:1745`), `Gatewayz` (`:1796`), `Leafz` (`:1935`),
`Accountz` (`:2082`), `JSInfo` (`:2271`), `HealthStatus` (`:2415`),
`ExpvarzStatus` (`:2452`), `IpqueueszStatus` (`:2506`), `RaftzStatus` (`:2668`)
and `ProfilezStatus` (`:2709`). `targetEnvelope` (`:2789`) is the public raw
targeted-envelope request; `serverBroadcastIdz`/`serverTargetIdz`
(`:2811`,`:2818`), `serverBroadcastStatsz`/`serverBroadcastLegacyStatsz`/
`serverTargetStatsz` (`:2837`,`:2845`,`:2855`) and the per-endpoint broadcast
and targeted helpers (`:2876-3045`) enforce the system guard and decode each
responder. `IDZ` and `STATSZ` decode their bare reply shapes; `STATSZ` also
classifies a malformed-request error envelope first; the other thirteen decode
the `ServerEnvelope`. No transport is imported.

### `Nats.Sys.Account.Monitor` — account monitoring, PING and NSUBS

`Nats/Sys/Account/Monitor.lean` models the account monitoring endpoints.
`AccountEndpoint` (`:87`) has `INFO`, `SUBSZ`, `CONNZ`, `LEAFZ`, `JSZ` and
`STATZ`; `targetedSubject?` (`:140`) builds
`$SYS.REQ.ACCOUNT.<account>.<WIRE>` and rejects a non-token account;
`accountPingStatzSubject` (`:152`), `accountPingConnzSubject` (`:160`) and
`accountNsubsSubject` (`:163`) are the three fixed subjects.
`AccountStatzOptions.toJson` (`:187`) and `NsubsRequest.toJson`/`validate`
(`:216`,`:226`) write the exact request bodies — the NSUBS body carries `acc`
and `subject` and omits the server's base64 `queue` member. `AccountStat`
(`:240`), `AccountStatz` (`:297`) and `AccountDetail` (`:336`, the
`<account>.JSZ` reply rather than `JSInfo`) decode strictly; `NsubsResult`
(`:352`) decodes the bare nonnegative integer reply. The direct helpers
`accountInfo` (`:402`), `accountSubsz` (`:412`), `accountConnz` (`:422`),
`accountLeafz` (`:431`), `accountJsz` (`:444`) and `accountStatz` (`:456`)
require the system context; the account-imported `accountPingStatz` (`:482`)
and `accountPingConnz` (`:497`) are allowed from every context, and
`accountNsubs` (`:514`) requires the system context and decodes the raw count.
Direct helpers reuse the server reply models where they match; the module
imports `Lean.Data.Json`, `Nats.JetStream.Api.Error`, `Nats.Sys.Common` and
`Nats.Sys.Server.Monitor` and no transport.

### `Nats.Sys.Server.Control` — KICK, LDM and RELOAD

`Nats/Sys/Server/Control.lean` supplies `kickSubject?` (`:49`), `ldmSubject?`
(`:53`) and `reloadSubject?` (`:58`) with server-id token validation;
`KickRequest.toJson` (`:73`) and `LdmRequest.toJson` (`:90`) encode `{"cid":n}`
and `ReloadRequest` (`:100`) is the filter-only `EventFilterOptions`.
`ControlResult` (`:110`) with `decode`/`ofJson?`/`ofJsonString?` (`:125-139`)
accepts the success envelope with absent `data` and classifies a present error
first; `kick` (`:178`), `ldm` (`:189`) and `reload` (`:202`) carry the system
guard and return the answering server or the whole typed error. The module
imports `Lean.Data.Json`, `Nats.Sys.Common` and `Nats.Sys.Server.Monitor`.

### `Nats.Sys.Claims` — account claims requests and responses

`Nats/Sys/Claims.lean` defines `claimsUpdateSubject` (`:66`),
`claimsListSubject` (`:70`), `claimsDeleteSubject` (`:74`) and
`claimsPackSubject` (`:78`), plus the token-validated
`accountClaimsLookupSubject?` (`:89`) and `accountClaimsUpdateSubject?` (`:94`).
`ClaimUpdateStatus` (`:102`), `ClaimUpdateError` (`:134`),
`ClaimUpdateResult` (`:165`), `ClaimUpdateResponse` (`:174`),
`ClaimListResponse` (`:218`) and `ClaimDeleteRequest` (`:267`) model the typed
claim replies and raw request payloads; `ClaimUpdateResponse` decodes accepted
status or rejected error with error-first classification. `PackEntry` (`:274`)
and `ofLine?`/`ofPayload?` (`:288`,`:302`) parse `<account>|<jwt>` entries with
UTF-8 and separator checks. `updateClaim` (`:345`), `accountUpdateClaim`
(`:360`), `listClaims` (`:376`), `lookupClaim` (`:404`, empty payload `none`,
nonempty valid three-segment JWT `some`), `deleteClaimsRaw` (`:439`, raw
caller-supplied signed generic JWT) and `packClaims` (`:493`, collects until
the empty-payload terminator, missing terminator `timeout`) all carry the
system guard. The module imports `Lean.Data.Json`, `Nats.Auth` and
`Nats.Sys.Common`; no JSON is built around the raw claim payloads.

### `Nats.Sys.User` — user info and targeted subject form

`Nats/Sys/User.lean` defines `userInfoSubject` (`$SYS.REQ.USER.INFO`, `:54`)
and `userInfoForSubject?` (token-validated `$SYS.REQ.USER.<user>.INFO`, `:63`).
`SubjectPermission` (`:75`), `ResponsePermission` (`:104`), `Permissions`
(`:134`) and `UserInfo` (`:171`) decode strictly with optional permissions,
names and nanosecond `expires`; `UserInfoResponse` (`:218`) is the
`ServerEnvelope` with error-first classification. `userInfo` (`:266`) and
`userInfoFor` (`:282`) send the empty body from every declared context. The
module documents the observed nats-server v2.15.3 behaviour of the direct
targeted form: the identity arrives in the `Nats-Request-Info` header injected
by the `$SYS.REQ.USER.INFO` account service import, so a direct wildcard
publish from the system account answers empty `user`/`account` and a
non-system account has no interest (`.noResponders`). The module imports
`Lean.Data.Json` and `Nats.Sys.Common`.

### `Nats.Sys` — the umbrella

`Nats/Sys.lean` imports the shared layer, server monitoring, account
monitoring, server control, claims and user info as the single `Nats.Sys`
surface; `Nats.lean:38` imports it. It adds no definitions, no theorem and no
transport dependency.

## `Nats.Service.Handler` — the handler and its typed answer

`Nats/Service/Handler.lean` is the vocabulary of a service subject: what a
service promises about its answers, and the responder that keeps the promise. It
imports `Nats.Wire`, `Nats.Subject` and `Nats.Headers`.

**Values.** `Response` (`:58`) is an optional `Headers.HeaderBlock` and the
payload bytes; `headers := none` is a response without a block, which is not the
same as a present empty block, because the two follow `PUB` and `HPUB`.
`formatErrorHeaders` (`:76`) builds an error header block from the supplied
description and signed decimal code: `Nats-Service-Error` bound to the
description and `Nats-Service-Error-Code` to the code, in that order, with no
status line and no other field. `ServiceError` (`:85`) pairs a parsed code and
description; `ServiceErrorParseError` (`:99`) is the typed refusal —
`notServiceError`, `missingCode`, `missingDescription`, `duplicateCode`,
`duplicateDescription`, `invalidCode` and `invalidDescription`; and
`parseServiceError` (`:159`) parses a header block into an
`Except ServiceErrorParseError ServiceError`, accepting positive, negative and
zero signed decimal codes and ignoring unrelated fields.
`serviceErrorResponse` (`:182`) wraps `formatErrorHeaders` in a response with an
empty payload, and `errorResponse` (`:188`) builds that response from a parsed
`ServiceError`. `Contract`
(`:198`) is `accepts : Wire.Bytes → Bool` and
`relates : Wire.Bytes → Option Headers.HeaderBlock → Wire.Bytes → Prop`: whether
a request payload is taken at all, and which response block and bytes satisfy the
contract for a request payload. The two are separate so a refusal and a wrong
answer stay different failures, and the response's block is part of what the
relation constrains. `Answer` (`:212`) is the `Response` to publish for one payload
together with
`satisfies : contract.relates payload response.headers response.bytes`, so the
correctness proof travels in the value. `Handler` (`:225`) is an exact subject key,
a `Contract`, and
`respond : (payload : Wire.Bytes) → (requestHeaders : Option Headers.HeaderBlock) →
contract.accepts payload = true → IO (Answer contract payload)`: concrete `IO`
work that receives the inbound request's optional block — inspectable metadata,
not a contract operand — and returns its typed answer and proof, so a handler can
do whatever work the answer needs while the session that emits the publish effect
for it stays pure. `respondWithPublish` (`:240`), defaulting to `respond`, is that
same work with a `publish : String → Wire.Bytes → IO Unit` beside it.

**The contract surface.** `Handler.answer_satisfies_contract` (`:249`) surfaces an
answer's own proof for one payload: its response block and bytes stand in the
handler's contract relation to that payload. `echoContract` (`:257`) takes every
payload and requires the response to equal the request, leaving the block
unconstrained; `echoHandler` (`:264`) answers the key `"echo"` with the request's
own bytes in a headerless response from
`pure ⟨{ headers := none, bytes := payload }, rfl⟩`, and the witnesses instantiate
the theorem at a literal payload (`:272`, `:278`). The same file's wildcard model
(`Nats.Service.Wildcard`) relates a request to a `List Response`;
`Handler.fulfill` (`:363`) packages a handler's response list with its proof, and
`Handler.responses_satisfy_contract` (`:377`) surfaces it.

**Left to other layers.** Nothing here routes, accepts or emits: the subject key is
held so a handler carries the key it answers, and matching a request to a handler
belongs to `Nats.Service.Session`. A response is a typed `Response`, so how its
block and bytes leave the process is a later carrier's business; no transport is
named in this module.

## `Nats.Service.Session` — the responder session

`Nats/Service/Session.lean` models accepted handler work behind exact-key
routing as a pure transition: a `State` and one `Input` give the next `State`, an
ordered effect list, the pending entry that an acceptance scheduled, and an
optional refusal.

**Values.** `Service` (`:53`) is `handlerFor : String → Option Handler` plus
`handlerFor_is_keyed`, so a handler returned for a key owns that key. `Request`
(`:66`) is a caller-chosen id, a subject, an optional reply subject, a payload and
the inbound optional `Headers.HeaderBlock` (metadata the handler may inspect,
never an operand of `accepts` or `relates`). `Pending` (`:86`) is an accepted
request: id, reply subject, payload, that inbound block, the handler that took it,
and the proof that this handler's contract accepted this payload, so an entry
cannot exist for a payload the handler would have refused. `Phase` (`:106`) is
`open`, `draining` or `closed`. `State` (`:128`) is the phase, the seen ids and the
pending entries, with two invariants of its own: pending ids are unique, and every
pending id is already a seen id. `Refusal` (`:147`) names the failing condition —
`phase`, `stale`, `noReply`, `unknownSubject`, `rejected`, `outstanding`. `Input`
(`:168`) is a request arriving, a completion naming one id and the typed
`Response` it publishes (`none` releases the entry without an answer), a drain or
a close; `Effect` (`:185`) is one `publish` carrying a request id, a reply
subject, the response's optional header block and its bytes, or the terminal
`closed`; `Outcome` (`:194`) is a state, an effect list, the pending entry that an
acceptance scheduled, and an optional refusal.

**The transition.** `step` (`:237`) checks acceptance in a fixed order — phase, a
seen id, a routed subject, a reply subject, the handler's contract — so a request
that fails several is refused by the first one reached: `phase`, `stale`,
`unknownSubject`, `noReply`, `rejected`. Acceptance appends exactly one `Pending`,
records its id and its inbound header block, reports that exact entry as
`Outcome.scheduled`, and emits nothing. A completion finds the pending id, emits
`publish id reply headers bytes` from that record's reply subject and the supplied
response, and filters the record out; because pending ids are unique, exactly the
selected entry is removed, and a completion carrying `none` removes it and
publishes nothing. `completeWith` (`:570`) is the same transition applied to a
returned `Answer`: it publishes that answer's own `Response`.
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

**The effect projection.** `Session.publishes` (`:436`) reads an effect list as its
ordered `(request id, reply subject, response)` tuples, rebuilding each typed
`Response` from the effect's block and bytes and dropping the terminal marker. The
completion and interleaving results are stated over it, so "one response" is a
statement about that list rather than about the shape of an effect list.

**Its theorems.** Twelve gated results: `request_adds_one_pending` (`:358`),
`completionPublishes` (`:454`), `complete_emits_exactly_once` (`:478`),
`completeWith_publishes` (`:585`),
`no_answer_completion_publishes_nothing` (`:660`),
`request_without_reply_has_no_response` (`:729`),
`interleaved_completions_do_not_cross_talk` (`:827`),
`drain_waits_for_outstanding` (`:971`),
`drain_closes_after_last_completion` (`:1023`),
`close_refuses_while_pending` (`:1089`), `close_completes_when_empty` (`:1139`) and
`nonopen_refuses_new_request` (`:1169`), each with a literal witness beside it,
plus the private `find?_filter_eq` (`:795`) that keeps a completion's search
stable after another entry's id is filtered out. `echoService` (`:379`) routes
`"echo"` to `echoHandler` and no other subject. The wildcard session
(`Nats.Service.Wildcard`, `:1439-2619`) mirrors the transition over a `List
Response` and adds `completionPublishes` (`:1940`) to the gated results.

**Left to other layers.** The module encodes nothing and sends nothing: it names the
subject keys it answers and the effects it asks for, and it runs no handler work —
a completion supplies the typed response that handler returned. There is no wildcard
matching and no server-side subscription, no clock — a completion is an input, not
a timer — and the request id in an effect is local correlation metadata rather
than a wire field.

## `Nats.Service.Runtime` — the transport-neutral responder runtime

`Nats/Service/Runtime.lean` carries a responder session's effects to whatever client
it is given, and carries that client's inbound messages back to the session. It is
where the core's responder serving `IO` lives — `Nats.lean` does not import it, and
no package currently imports it — and a handler's `respond` and
`respondWithPublish` fields are the model's `IO` hooks. The JetStream runtime
loops are the core's other serving `IO`, mapped above.

**The transport record.** `Ops` (`:87`) is the smallest surface the loop needs,
parameterized by the client, the subscription and the error type: `subscribe`,
`invalidSubject`, `unsubscribe`, `publish` (one typed `Response`, its optional
header block and bytes), `flush` (with the runtime's own timeout), the
subscription's `next`, `waitClosed`, and `errorMessage`. Each transport supplies
its own nominal error type (`ConnectionError` for the LeanIn transport) with
`errorMessage` and `invalidSubject`, so `Nats.Service.Runtime.Ops` stays generic
and unifies no error types.

**The loop.** `serveSubscription` (`:259`) takes the subscription's next message
until it ends; `serveOne` (`:231`) admits it. Under the model mutex it turns the
message into a `Request` (`requestOf`, `:123`) — subject and reply only when they
are UTF-8, the payload as its exact bytes, and the parsed header block as
`message.headers` — advances a local id counter, and runs `Session.step` for the
accept, whose `Outcome.scheduled` names the pending entry the completion will
consume; in the same critical section it counts the accepted task. The handler's
`respond` then runs in a task of its own with that mutex released
(`answerOne`, `:168`), receiving the pending entry's payload and inbound header
block; the completion is applied when it returns, under the mutex again, and the
model's `publish` effects are performed after the mutex is released. The response
published is the returned `Answer`'s own block and bytes.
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

**Starting and stopping.** `start` (`:433`) drops repeated exact keys
(`uniqueSubjects`, `:407`), refuses a subject that is not an exact key
(`Ops.invalidSubject`) before subscribing it, subscribes to each remaining
subject once, flushes with a bounded 5000 ms, and withdraws what it made if a
subscription or the flush fails (`subscribeAll`, `:385`, and `start`'s
flush-failure branch). A failed
withdrawal's own error is returned in place of the setup error that began the
rollback, so an error never stands for a cleanup that did not finish
(`withdrawAll`, `:311`). It then starts one serving task per subscription and
one that closes the fault channel once `waitClosed` reports the client's end, and
returns a `Responder` (`:278`) whose public fields are the client and the faults.
`Responder.nextFault` (`:299`) reads the fault channel. There is no
`Responder.close`: `Responder.drain` (`:347`) is the graceful stop — under the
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
38 blocks (`:17-281`), one theorem each. Thirteen are the exact-key service model's:
the handler's answer result, then the session's acceptance, completion projection,
exactly-once completion, `completeWith` contract, no-answer completion, no-reply,
interleaving, drain, drain-completion, close-refusal, close-completion and
phase-fence results. Fifteen are the
wildcard-routing model's (`Nats.Service.Wildcard`, `Nats/Service/Handler.lean:311-719` and
`Nats/Service/Session.lean:1439-2619`), including the header-aware
`completionPublishes` (`Nats/Service/Session.lean:1940`); six are the subject results —
`Nats.subjectPatternsOverlap_iff`, the three `moreSpecific` properties,
`Nats.exactPattern_moreSpecific_than_other` and `Nats.splitTokens_joinTokens_of_valid`
— and four are the wildcard-cover results audited at `:272,275,278,281`. The
allowlist, the mechanism and the failure behaviour are the connection gate's
(`Nats/Connection/Invariants.lean:48-81`); this module adds names,
and `Nats.lean:28` imports it, so the default library build runs all 38.

The wildcard-routing model is served by the LeanIn transport's
`Nats.Transport.LeanIn.Service.startWildcard`; the cover results remain unserved,
with no runtime or transport route calling them, and the cover functions are used
by the subject model and its proofs. The core runtime serves the exact-key model,
which the LeanIn `start` route keeps.

The service model has its own group in `NatsTest`: `NatsTest/Service.lean`
(`:961`) runs twenty-two checks — over the pure `Nats.Service.Session` from the
public side: literal header blocks and payloads through acceptance and completion,
the response relation's positive and negative controls, wildcard fulfillment
and completion, and the service error formatter; and over the build, encoding,
parser and error path: name/SemVer/prefix/queue-group validation and refusal
order, default and configured `queue_group` encoding, `parseServiceError`
positive and negative controls, `formatErrorHeaders`/`serviceErrorResponse`/
`errorResponse` binding, and error-tolerant counters at handler return including
the `respondWithPublish` path — inside the eleven-group, 816-check `nats-test`
tally. The LeanIn package's `service` checks exercise its own service routes
over that model against a broker or a loopback peer (see
[boundaries](boundaries.md)).

## `Nats.Client.Invariants` — the client axiom gate

`Nats/Client/Invariants.lean` imports `Nats.Connection.Invariants`, so the
connection registrations still run, and adds nine `#assert_core_axioms` blocks
(`:24-94`): headers (2 names), the inbound payload limit (2), subjects (3), the
queue (7), the queue's delivery ownership (1), the request settlement's ownership
(1), requests (6), the session (11) and session dequeue (5). The 38 names are
audited with the same allowlist and the same report as the connection's 82 and the
service gate's 38; the mechanism is the one in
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
server frame, or one read's bytes. `Step` (`:64`) has a constructor per accepted
operation, each carrying the equation that produced the outcome, so a refused command
has no transition: its refusal is an `Except.error`. `Reachable` (`:104`) closes `Step`
from `start`, and `Reaches` (`:114`) is the reflexive-transitive closure used for "no
operation after this one". `NoSend` (`:124`), `NoAck` (`:128`), `Terminal` (`:132`),
`NoDeliver` (`:1527`), `IsCommand` (`:2211`) and `FlushQueueOk` (`:1056`) are the
predicates the results are stated over; `stepBatch` (`:137`) is the frame batch `feed`
starts from.

**The results** group by identifier, resolved in the [proof map](proofs.md): payload
limit and refusals (C15, C19), fatal errors (C16), live sids (C17, C29), flush order
(C18), phase legality (C19), the later-`INFO` policy update (C30), and the
header-bearing publish obligations (`:474-605`): the connected-phase premise,
the exact `HPUB` send under an unlimited or fitting limit, the missing-capability
and oversize refusals, the encoder refusal, the step-level combined-size bound,
and the state-preservation lemma. The carrier-TLS
group (`:216-258`) pins the handshake to the transport's fact:
`handshake_tls_demand_met` (`:216`), `handshake_tls_requires_verified_carrier`
(`:229`) and `handshake_accepts_verified_carrier` (`:239`), beside the three revised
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
(`:48-81`), then invokes it over thirteen explicit lists (`:85-219`).

For each name the command resolves the declaration, requires a theorem
(`.thmInfo`) whose type is a proposition, collects its complete axiom set with
`Lean.collectAxioms` — the kernel record rather than the text of `#print axioms` —
prints one line with the rendered set (including `[]`), and fails compilation when a
set contains `sorryAx` or any name outside `{propext, Classical.choice, Quot.sound}`
(`:49-81`). The thirteen lists are the 23 wire results, the 28 machine results,
the eight header-bearing publish results, the six carrier-TLS handshake results,
the seven replacement results, the three fixed-`INFO`/credentials results, the one
refinement result and the six ownership results: 82 audited theorems in this
module's registrations (`:85-108`, `:112-140`, `:144-152`, `:160-166`, `:170-176`,
`:181-183`, `:188`, `:193`, `:198`, `:203`, `:208`, `:213`, `:218`).

There is no module sweep; every audited theorem is named in one of the lists, and the
gate runs because `Nats.lean:14` imports this module, `Nats.lean:26` imports
`Nats.Client.Invariants`, whose nine blocks add the client model's 38 names,
`Nats.lean:28` imports `Nats.Service.Invariants`, whose 38 blocks add the service
gate's 38 names, and `Nats.lean:32` imports `Nats.JetStream.Invariants`, whose one
block adds the six JetStream names. The delivery theorem is also audited beside its
model, so a build reports that one twice. It is described in detail in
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
and decides the exit status. `NatsTest/Main.lean:23-36` runs the eleven groups in order —
wire, `INFO`, auth, the machine, the cluster pool, the client model, recovery,
JetStream, the JWT handshake, the service model and the system-plane group —
and returns 0 only when every check passed.

| module | checks | registered at | subject |
| --- | --- | --- | --- |
| `NatsTest/Wire.lean` | 31 | `:303` | encodings; each frame shape; incomplete versus malformed; two frames in one buffer; a completed message owning its frame, with every field a range of it |
| `NatsTest/Info.lean` | 32 | `:202` | fields, unknown members, nested decoys, wrong types, escapes, trailing bytes; `connect_urls` read as a string list, absent/empty/whitespace, unknown arrays still skipped, and wrong types, escapes, trailing commas and unterminated arrays refused |
| `NatsTest/Auth.lean` | 66 | `:694` | creds blocks, base32/CRC, JWT subject, the public NKey encoder, the field bindings (NKey, seeded and bearer JWT) and their refusals |
| `NatsTest/Connection.lean` | 87 | `:1161` | handshake bytes, auth-value escaping, the carrier's TLS fact in the handshake, `connect_urls` carried by the greeting/update and cleared by disconnect, malformed later-`connect_urls` refusal, phase refusals, delivery routing, flush order, error classes, close and drain, `CONNECT` composition, header-bearing publishes (exact `HPUB`, missing capability, combined limit, invalid block), a delivery keeping the decoded frame's bytes |
| `NatsTest/Cluster.lean` | 13 | `:157` | `parseAddress?` for `host:port` and bracketed IPv6 beside malformed refusals, ordered deduplication, `Pool.known` advertised-before-seeds order, latest-advertisement replacement retaining seeds, and `nextAfter` for empty, no-current, absent-current, cyclic, sole-entry and advertised-then-seek orders |
| `NatsTest/JwtHandshake.lean` | 2 | `:98` | the seeded JWT and bearer CONNECT shapes at the handshake |
| `NatsTest/Client/Headers.lean` | 19 | `:397` | ordered and exact header fields, 503, wrong version, malformed status and pair, incomplete and trailing blocks; canonical encoding of statusless, statused and empty-description blocks; invalid status and field refusals; encode/parse round trip and agreement with `encodedSize`; `HeaderBlock.fromPairs` valid/duplicate/order and empty-key/invalid-key/invalid-value refusals; exact-byte merge and optional-block merge behavior |
| `NatsTest/Client/Inbound.lean` | 3 | `:147` | the exact carried limit, one fatal close on an oversize payload, a later `INFO` moving the limit |
| `NatsTest/Client/Subject.lean` | 5 | `:85` | wildcard publish refusal, subscription wildcard positions, token refusals, exact inbox bytes |
| `NatsTest/Client/Queue.lean` | 6 | `:353` | defaults and capacity, the three policies, the byte-cap boundary, block suspension and resumption, the slow-consumer edge, FIFO and closed state |
| `NatsTest/Client/Request.lean` | 8 | `:233` | the opening `SUB`/`PUB`, the header-bearing opening's `SUB`-then-`HPUB` order, matching answer and timeout, late response and timeout, 503, close settlements |
| `NatsTest/Client/Session.lean` | 24 | `:923` | invalid commands, typed handshake refusals, malformed and fatal frames, reports and drops, drain and deadline, caller close, dequeue, blocked-arrival drops, header-bearing publish and request, a header answer settling on the request inbox, an aliased answer settling its own request, queued and settled messages keeping their frames |
| `NatsTest/Recovery.lean` | 28 | `:194` | an established loss under the defaults, `allowReconnect := false` and a drain's precedence; attempt accounting through the default sixtieth and a negative budget; a retry-eligible failed start with and without `retryOnFailedConnect`; the plaintext and TLS jitter bounds, the wait and deadline; the pending-writer threshold at, below and above; and the replay plan's subscription-first order with each absent step omitted |
| `NatsTest/JetStream/StreamConfig.lean` | 21 | `:841` | literal server-shaped stream JSON, omitted and zero-sentinel defaults, the mirror/source subjects rule beside an ordinary-stream control, nested mirror/sources/republish/subject-transform/placement round trips, metadata, direct-access flags and compression, policy spellings including `CompressionPolicy` and refusals, canonical re-encoding |
| `NatsTest/JetStream/ConsumerConfig.lean` | 19 | `:689` | literal consumer JSON, canonical re-encoding, policy defaults and spellings including `flow_control`, `last_per_subject` and the four priority policies, zero sentinels, push versus pull names, the name relation, the backoff/filter-subjects/max-batch/flow-control/idle-heartbeat members, `pause_until`, `priority_groups`, `priority_policy` and `priority_timeout`, and refusals including `undefined` |
| `NatsTest/JetStream/ApiPrefix.lean` | 19 | `:588` | default/domain/custom prefix validation and refusal messages paired with exact accepted prefixes, leaf subject and request builders (`Stream`, `Consumer`, `Msg`, `Direct`, `Get`, `Account`, `Kv.Purge`) over default/domain/custom prefixes with exact subjects and unchanged bodies, default preservation, and configured-name/configuration refusals |
| `NatsTest/JetStream/Ack.lean` | 14 | `:240` | v1/v2 acknowledgement subjects and their refusals, exact body bytes, `PubAck` field binding and the `UInt16` boundary |
| `NatsTest/JetStream/StreamApi.lean` | 23 | `:743` | stream administration subjects, request bodies and name refusals, expanded-config create/update bodies and info decode, typed success and error responses, `did_create`, the purge subject, request bodies and the `seq`+`keep` refusal, and the purge response decode |
| `NatsTest/JetStream/ConsumerApi.lean` | 17 | `:772` | consumer administration subjects and their refusals, the exact create body, typed success and error responses, the pause subject/request bodies, the pause response decode, and `ConsumerInfo` pause and typed `priority_groups` fields present and absent |
| `NatsTest/JetStream/Consumer.lean` | 12 | `:195` | scripted ack-pending transitions under each policy including `flow_control` settling like `all`, redelivery refresh, well-formedness of the scripted states |
| `NatsTest/JetStream/Fetch.lean` | 13 | `:325` | the request's encoded member set with absent optionals omitted, a literal server-shaped decode, tolerated unknown members, wrong-typed and malformed refusals with same-input acceptances, the batch floor on both the decoder and the encoder, status classification with an unknown code kept, the heartbeat's nonterminal decision, a statusless delivery, and the batch shape |
| `NatsTest/JetStream/FetchReceive.lean` | 7 | `:161` | arrival order across a batch, an over-count delivery dropped, the idle heartbeat's inertness, a terminal status recorded with later deliveries not retained, a status header recorded instead of a message, the tight bound at batch one, and the list-valued batch view |
| `NatsTest/JetStream/Get.lean` | 6 | `:317` | the get subject, the four selector combinations and their refusals beside same-run acceptances, the exact compressed request bodies, a literal server-shaped success decode with base64 payload and headers, the three terminal status pairs beside a generic error, and base64 refusals paired with valid decodes |
| `NatsTest/JetStream/Msg.lean` | 7 | `:238` | the message-delete subject and name refusal, the exact body with `seq` always and `no_erase` only when true, the success decode, error-first envelopes retaining the whole `ApiError`, the success type literal and malformed refusals |
| `NatsTest/JetStream/Account.lean` | 8 | `:433` | the `$JS.API.INFO` subject and empty `{}` request body, literal 2.15.3 responses with `-1` limits and optional domain/inflight, required-member and wrong-type refusals paired with valid decodes, error-first envelopes, success type and malformed refusals |
| `NatsTest/JetStream/Admin.lean` | 28 | `:1619` | deterministic fake-`Host` checks for every new client operation: exact subjects and bodies for message get/delete, purge, account info/limits and pause/resume, selector and name refusals before any exchange, `notDeleted` on `success: false`, `apiError` retaining the whole error, `malformed`/`request`/`transport` separation, `infoConsumer`'s extended structured view, and every operation's exact configured `$JS.X.API` route with byte-identical default `$JS.API` subjects, payloads and deadlines, plus the omitted-`apiPrefix` default |
| `NatsTest/JetStream/SnapshotApi.lean` | 16 | `:548` | stream snapshot and restore subjects under default, domain and remapped prefixes with non-token refusals, the exact compressed snapshot request body with each option present or omitted and non-publish deliver-subject refusals, the restore request body and stream/config-name refusal, snapshot and restore response decoding with error-first precedence, wrong type and malformed refusals, `StreamState.empty`/`toJson` round trip, and existing purge/create/info controls |
| `NatsTest/JetStream/SnapshotClient.lean` | 21 | `:1442` | deterministic fake-`Snapshot.Host` checks for the snapshot request, subscribe-before-request order, acknowledgement on the exact server reply subject with an empty payload while the reply-less trailing chunk is unacked, absent/204 terminal success and non-204 protocol statuses, malformed chunk and reply shapes, bounded receive timeout/ended distinct from error and malformed, direct/chunk/final error classification and stop-before-send, verbatim server deliver subject and prefixed request routes, exactly-once subscription release with primary-failure precedence, zero-chunk restore, the snapshot delivery subscription capacity bound (`maxSubscriptionCapacity` 32769 and a valid `Nats.Options` queue that holds the server's worst-case 32768 in-flight chunks plus the terminal message), and an existing admin purge control |
| `NatsTest/JetStream/Direct.lean` | 7 | `:441` | the direct-get subject, selector/body combinations and their refusals, a literal success response decode with optional metadata headers and retained headers, duplicate-key last-occurrence binding, malformed-message refusals, and the 404/408/204/other status outcomes |
| `NatsTest/JetStream/Kv.lean` | 21 | `:1584` | the key grammar's refusals beside valid keys and the wildcard filter grammar, the bucket's stream mapping including `allow_msg_ttl`, the exact header block a create, update, delete and purge carries beside the `Nats-TTL` encoding from the shared `Ttl` module and its combination, the mutation's subject, the bucket-purge request, response decode and client outcomes, the bucket-status projection, the entry key reduction and key-state fold, the key-existence and key-revision mappings, and the configured-prefix client route set with unchanged `$KV` data subjects, payloads, headers, deadlines and pulls plus the omitted-`apiPrefix` default |
| `NatsTest/JetStream/Object.lean` | 15 | `:1146` | the metadata round trip and its encodings, the zero-time placeholder beside a nonzero in-memory value, omitted optionals, refusals paired with an accepted document, metadata and chunk subjects across the padding boundaries, the chunk boundary, an assembled-content digest over two chunks, and NIST's digest vectors; incremental SHA-256 over split shapes beside the one-shot digest with reordered/dropped-byte controls; streaming chunk framing sizes, reconstruction and buffer bound with wrong-size and missing-`finish` controls; upload chunk records, rejected out-of-order/oversized/empty chunks and derived metadata; resume selection by index and per-chunk digest with unknown/mispositioned/mismatched refusals; chunk-info validation accepting a valid listing and an empty object while refusing wrong count, subject, non-increasing sequences, indices and sizes; and the configured-prefix client routes and request payloads/deadlines with unchanged `$O` data subjects, payloads and headers, plus the omitted-`apiPrefix` default |
| `NatsTest/JetStream/Delivery.lean` | 14 | `:320` | literal acknowledgement addresses and times: an acknowledgement, a term and max-deliver exhaustion each settle their delivery and attempt contiguous floor advancement; an earlier active pending delivery blocks the advance; a never-delivered numeric gap is skipped; a negative acknowledgement, a working acknowledgement and an ordinary expiry keep the delivery pending; and `flow_control` settles like `all` |
| `NatsTest/JetStream/Submit.lean` | 7 | `:374` | publish-acknowledgement classification of stored, duplicate and refused receipts; an attempt settling only on its exact inbox; deadline, no-responders and close outcomes; retry identity keeping the TTL and the duplicate-window store count; ordered `Nats-Msg-Id`/`Nats-TTL` publish headers with sub-second refusals; route correlation keeping the two settlements apart |
| `NatsTest/JetStream/RuntimePush.lean` | 14 | `:1751` | the push loop's scripted subscribe, flush, delivery, handler dispatch and settlement: settlement only after the handler returns, the time carried by negative and working decisions, term and no-address deliveries, a refused settlement, a raising handler's withdrawal, a redelivery while its handler runs, `.none` dispatch without settlement, the cumulative acknowledgement withheld behind an earlier unfinished delivery, `flow_control` settling like `all`, the grouped non-explicit and `.none`/cumulative finite-`maxAckPending` refusals before any transport call, and the bounded-window cumulative publication order |
| `NatsTest/JetStream/RuntimeFlow.lean` | 11 | `:1325` | flow-control and idle-heartbeat replies, the control reply withheld until accepted work finishes, the deferred retry's ticket, the liveness stall, ordered mode's gap refusal, a reply batch not overlapped by a later one, and the `flow_control` acknowledgement policy withholding the reply |
| `NatsTest/JetStream/RuntimePull.lean` | 19 | `:1287` | the bounded window's fill and free-capacity fetch, the window slot held through the settlement, deadline and transport-end draining, a raising handler's negative acknowledgement, a redelivery after a negative acknowledgement starting a fresh handler, and an in-flight redelivery republished on its refreshed subject |
| `NatsTest/JetStream/Service.lean` | 16 | `:1011` | grouped explicit-ack push binding subscriptions and settlements, the no-group control, forwarding a `.working` outcome as one working settlement without a terminal ack or term, grouped non-explicit refusals, ungrouped `.none` dispatch and refusal, `.flowControl` and `.all` finite-`maxAckPending` refusals, ungrouped `.all` cumulative settlement, pull non-explicit refusal before fetch, `.working` exposure and withholding under `.all` and refusal under `.none`, and the delivery policy's explicit-binding validation before transport |
| `NatsTest/Sys/Common.lean` | 23 | `:1012` | shared strict decoders (`ServerInfo`/`ServerID`/`DataStats`/`MsgBytes`), unknown-member tolerance, error-first envelopes, token refusals, context guard, request mapping, and bounded broadcast collection with partial responders, zero-reply `collectionTimeout`, 503 `noResponders`, server error and malformed responders |
| `NatsTest/Sys/ServerMonitor.lean` | 44 | `:1969` | all fifteen server endpoint wires/subjects, server-id token refusals, exact option JSON keys and omissions, strict decoders for every reply shape with required/optional/wrong-typed/null checks, bare IDZ/STATSZ versus envelopes, filtered/malformed/error classification, and targeted/broadcast helpers |
| `NatsTest/Sys/AccountMonitor.lean` | 28 | `:1334` | all six account endpoints and subjects, account-token and subject refusals, `AccountStatzOptions` and `NsubsRequest` bodies, strict `AccountInfo`/`AccountStat`/`AccountStatz`/`AccountDetail`/`NsubsResult` decoding (JSZ as `AccountDetail` not `JSInfo`), direct helpers, account-imported PING partial/bounded outcomes, raw `NSUBS`, and context guards |
| `NatsTest/Sys/ControlClaimsUser.lean` | 20 | `:1252` | control subjects and request JSON, control success/error decoding and helpers, claim subjects and strict update/list/delete/pack/lookup models, raw payload helpers, pack entry/terminator/bounded outcomes, user permission/UserInfo decoders, both user-info subject forms and context guards |
| `NatsTest/Service.lean` | 22 | `:961` | exact and wildcard requests copying inbound headers into their pending entries, the handler callback receiving them, `completeWith` projecting the answer's response, no-answer completion, a response relation's positive and negative controls, wildcard fulfillment and completion preserving every typed response, the service error formatter binding exactly its two fields with no status line and no other field, name/SemVer/prefix/queue-group build validation and refusal order, default and configured `queue_group` encoding, `parseServiceError` positive and negative controls, `formatErrorHeaders`/`serviceErrorResponse`/`errorResponse` binding, and error-tolerant counters at handler return including the `respondWithPublish` path |

816 checks are registered in total, 355 of them in the JetStream group's
twenty-four check modules (twenty-five imports including the compile-only
`Umbrellas`) — 21 stream config, 19 consumer config, 19 API prefix, 14 acknowledgement, 23
stream administration, 17 consumer administration, 12 consumer transitions, 13
pull request and status, 7 fetch receive, 6 message get, 7 stream message delete,
8 account info, 28 administration client, 16 snapshot/restore wire, 21
snapshot/restore client, 7 direct get, 21 KV, 15 object, 14
delivery, 7 submit, 14 runtime push, 11 runtime flow, 19 runtime pull and 16
service binding. The per-group entries in the table above are their registered
counts: 31 wire, 32 `INFO`, 66 auth, 87 machine, 13 cluster, 65 client-model,
28 recovery, 355 JetStream, 2 JWT handshake, 22 service and 115 system-plane,
totaling 816 in eleven groups, including the `NatsTest.Recovery` group's 28
checks. The system-plane group's 115 checks are 23 shared, 44 server
monitoring, 28 account monitoring and 20 control/claims/user. The live
domain/prefix evidence is scoped to `nats-server` v2.15.3: the mapped-prefix
case uses static explicit accounts only (no operator/JWT/resolver plane), a
domain-configured server also accepts `$JS.API` on its default account so the
contracts bind the observed wire subjects with same-run default-prefix
controls, and observed domain ACK replies parsed as the 9-token v1 `$JS.ACK...`
form so no domain-token ACK shape is claimed.
`NatsTest/JetStream/Umbrellas.lean` compiles the two JetStream entry points and
`#check`s `StreamConfig`, `Api.Consumer.CreateResult`,
`Api.Msg.MsgDeleteResult`, `Api.Account.InfoResult`,
`Api.Direct.DirectGetResponse` and `Fetch.FetchRequest`; it registers no check.
Each check drives the public API with literal bytes or
literal deadlines and asserts on the ordered effects or the exact value; none opens a
socket, reads a file or uses a wall clock, and the runtime checks use scripted
operations, fakes and check-supplied clocks rather than a broker. The connection journey
`closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged`
(`NatsTest/Connection.lean:1049`) composes idle close, pending-flush drain, a server
`PING`, delivery, command refusal, ordered `PONG` acknowledgements and the final close
in one caller flow. The client's
`sessionDequeuePreservesDropRequestAndClose` (`NatsTest/Client/Session.lean:521`)
composes a dequeue, a dropped arrival, a pending request and the caller's clean
close in one session trace. Three checks pin the ownership boundary from the public
side: `decodeSliceOwnsMessages` (`NatsTest/Wire.lean:243`) decodes a literal
three-frame read and asserts each field's frame and range,
`aDeliveryKeepsTheDecodedFramesBytes` (`NatsTest/Connection.lean:1114`) checks the
connection delivery, and `queuedAndSettledMessagesKeepTheirFrames`
(`NatsTest/Client/Session.lean:778`) follows a message into a queue and into a
request settlement.
