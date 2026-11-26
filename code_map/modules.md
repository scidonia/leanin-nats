# Module map

One section per module: what it holds, the surface a caller or a proof uses, and the
work it deliberately leaves to another layer. The [overview](overview.md) has the
layered picture and the exchange in one pass; [proofs.md](proofs.md) resolves the
invariant identifiers; [boundaries.md](boundaries.md) states what none of this
establishes.

## `Nats.Wire` — the protocol's byte format

`Nats/Wire.lean` has no dependency and no state. It turns client commands into bytes
and server frames into values.

**Values.** `Bytes` is `ByteArray` (`:28`). `Msg` (`:70`) and `HMsg` (`:85`) are the
message shapes; `HMsg` keeps the header block and the payload apart because the wire
only gives their two sizes. `ServerMessage` (`:99`) is what a server sends — `info`
carrying the JSON text unparsed, `msg`, `hmsg`, `ok`, `err` carrying the server's
wording, `ping`, `pong`. `ClientCommand` (`:118`) is what a client sends: `connect`
(with the options object as text), `pub`, `hpub`, `sub`, `unsub`, `ping`, `pong`.

**Encoding.** `encode` (`:149`) writes the header line and, for `pub`/`hpub`, the body
followed by `crlf` (`:140`). A `PUB` count is `payload.size`; an `HPUB` header line
carries `header.size` and `header.size + payload.size` (`:153-160`). Counts are integer
byte counts, never character counts.

**Decoding.** `decode` (`:378`) has three outcomes: `some (frame, rest)` for a whole
frame and the bytes after it, `none` when more bytes could complete a frame, and an
error when the front of the buffer cannot become one (`:372-377`). The order of
classification is `PING`, `PONG`, `+OK`, then the `-ERR` and `INFO ` prefixes, then the
`MSG`/`HMSG` field patterns (`:382-421`).

The helpers it is built from are total and kernel-reducible where a proof needs them:

| helper | line | behaviour |
| --- | --- | --- |
| `byte?` | `:179` | the checked byte accessor; `none` past the end |
| `hasPrefix` | `:204` | byte-wise prefix test, so a literal prefix reduces in the kernel |
| `hasByte` | `:221` | byte-wise membership, used instead of `String.contains` |
| `crlfAt` | `:231` | total: an index whose second byte is past the end reads `false` |
| `lineEnd?` | `:249` | index of the CR ending the line from `start`, or `none` |
| `toLine` | `:259` | UTF-8 check for a header line |
| `decimalFrom` / `decimalNat?` | `:270`, `:289` | structural decimal scan; refuses `_` separators |
| `parseNat` | `:298` | a frame's count field |
| `takeBody` | `:312` | the body by declared length, then its `\r\n` |
| `errorText` | `:366` | the server's text without `-ERR` and the quotes |

A body is taken by its declared length and only then checked for its terminator
(`:312-320`), so a payload containing `\r\n` is not cut short. `takeBody` imposes no
maximum body size: the length comes from the peer, so bounding the buffer belongs to
the transport that reads it (`:309-311`). `decimalNat?` is narrower than
`String.toNat?` on purpose: Lean's parser accepts `_` as a digit separator, and a
count on the wire is plain digits (`:285-288`).

**Left to other layers.** No buffering, patience across reads or framing loop lives
here — a caller keeps the leftover and calls `decode` again. `INFO`'s JSON is passed
through as text, and `CONNECT`'s options are passed through as text; interpreting
either is `Nats.Info`'s and `Nats.Connection`'s job.

## `Nats.Info` — the `INFO` options object

`Nats/Info.lean` reads one JSON object, not JSON in general: the values the client
acts on are top-level strings, numbers and booleans, and a member the client does not
know is skipped whole rather than searched for (`:1-22`).

**The record.** `Info` (`:295-326`) carries `serverId`, `version`, `proto`,
`maxPayload`, `clientId`, `nonce`, and the booleans `authRequired`, `tlsRequired`,
`tlsAvailable`, `headers`, `jetstream`. Every field defaults, so an absent member
keeps the protocol's reading. `Nats.Connection` reads six of them when it builds the
handshake: `tlsRequired`, `authRequired`, `nonce`, `proto`, `maxPayload`, `headers`
(`Nats/Connection.lean:326-337`). The rest are carried in the value and have no
consumer in the machine.

**Scanning.** `skipSpace` (`:38`), `skipString` (`:67`) and `skipValue` (`:146`) are
total, each measured by `buf.size - i`; the string scan consumes an escaped byte pair
so `\"` cannot close a string (`:60-84`), and the value scan balances arrays and
objects while skipping strings inside them (`:135-187`). `members` (`:366`) requires
exactly one top-level object and nothing after it; the recursive `scanMembers` is
private (`:328`). Monotonicity lemmas (`skipSpace_ge` `:50`, `skipString_gt`/`_le`
`:125`,`:133`, `skipValue_ge` `:234`) are what let the scans be measured and what the
`decreasing_by` blocks use.

**Decoding one member.** `decodeString` (`:256`) refuses any string holding a
backslash, rather than decoding an escape by guesswork; `decodeNat` (`:271`) goes
through `Nats.Wire.decimalNat?`, the same scan a frame's count uses; `decodeBool`
(`:281`) accepts `true` and `false` only. A known member with the wrong type is an
error, not a default (`:388-406`), because a wrong limit in `CONNECT` is worse than
refusing the server.

**Left to other layers.** Unknown members are dropped, so nothing downstream can
follow `connect_urls`, `ws_connect_urls` or `ldm`; `parse` has no field for them.

## `Nats.Auth` — credentials and `CONNECT` auth fields

`Nats/Auth.lean` reads the two blocks of a `.creds` file and binds a credential to the
authentication fields `CONNECT` carries. It stops at encoding and binding: it does not
verify a JWT signature, derive a public key from a seed, or implement a signer
(`:14-31`).

**Seed.** `Seed` (`:48`) is the NKey type prefix and 32 secret bytes; `seedPrefixByte`
is `144`, `userSeedType` is `160` (a user seed begins `SU`), and `seedKeyBytes` is 32
(`:73-79`). `decodeBase` (`:112`) is canonical only: padding, a character outside the
alphabet, a length that does not end on a byte boundary and non-zero spare bits are
all refused (`:101-140`). `crc16` (`:156`) is CRC16/XMODEM over prefix, type and key.
`decodeSeed` (`:174`) checks the 36-byte size, the prefix, the user type and the
little-endian checksum, and returns only the key bytes (`:174-205`).

**JWT.** `jwtSubject` (`:207`) splits the token into three base64url segments, decodes
all three for validity, and reads the payload with `Nats.Info.members`, so only a
top-level `sub` counts: a nested `sub` is not this JWT's subject and a duplicate is
ambiguous rather than last-wins (`:196-230`).

**Creds text.** `parseCreds` (`:334`) requires exactly one JWT block and exactly one
seed block, in either order, each with one line of non-whitespace text; a second
block, a nested or unclosed marker, an unknown marker, or an end without a begin is an
error (`:232-333`). CRLF line endings are read (`:325-331`).

**Auth fields.** `Signer` (`:353`) is `Seed → String → Except String String`; it is a
seam, and `sig` is whatever it returns. `AuthFields` (`:364`) is an ordered list of
member names and text. `tokenAuth` (`:399`) yields `auth_token`; `userPasswordAuth`
(`:410`) yields `user`, `pass`; `nkeyAuth` (`:428`) yields `nkey`, `sig`, with the
public key supplied by the caller because deriving it needs Ed25519; `jwtAuth` (`:444`)
yields `jwt`, `nkey`, `sig`, reading `nkey` from the JWT it actually sends. An empty
credential, a missing or empty nonce, a failing or empty-signature signer and a JWT
without a seed are errors (`:373-397,399-463`).

**The two results.** `jwtAuth_success_binds_payload_subject` (`:465`) says every
successful `jwtAuth` result binds `nkey` to that JWT's payload subject;
`decodeSeed_bad_crc_names_checksum` (`:532`) says every structurally valid user seed
with a bad CRC is refused with a reason containing `checksum`, stated as the
decomposition `pre ++ "checksum" ++ post` over the predicate
`userSeedBytesWithBadCrc` (`:516`).

## `Nats.Connection` — the protocol machine

`Nats/Connection.lean` is the client's half of an exchange as data: a `State` and one
input give a next `State` and an ordered effect list. It opens no socket, reads no
clock, and does not reconnect, replay subscriptions or buffer publishes across a drop
(`:1-17`).

**State and effects.** `Phase` (`:66`) is `awaitingInfo`, `connected`, `draining`,
`closed`, `failed`; only the last two are terminal. `State` (`:273`) holds `phase`,
`credential`, `signer`, `policy`, `subscriptions`, `pendingFlushes`, `nextFlush` and
`buffer`. `Effect` (`:125`) is `send`, `deliver`, `flushAcked`, `report`, `closed`.
`Outcome` (`:293`) pairs a state with its effects. `Subscription` (`:87`) keeps
subject, queue group, sid, delivered count and `UNSUB` limit; `Delivery` (`:104`) keeps
subject, sid, reply subject, optional header and payload.

**Start and greeting.** `start` (`:301`) is a machine awaiting `INFO`, holding the
credential and signer. `handshake` (`:325`) refuses an `INFO` that requires TLS, or
requires authentication with no credential, before emitting anything; otherwise it
binds the credential's fields through `Nats.Auth`, records
`OutboundPolicy { maxPayload, proto, headers, echo := proto < 1 }`, and sends one
`CONNECT` (`:325-340`). `connectOptions` (`:227`) writes the mandatory members first
and in fixed order — `verbose:false`, `pedantic:false`, `tls_required:false`,
`lang:"Lean"`, `version:"0.1.0"`, `protocol:1` — then `echo:false` when the server
speaks protocol 1 or later, then `headers:true` when the server announced header
support, then the auth fields in their bound order (`:221-240`). Auth values are
escaped as JSON strings (`:176-198`), because a token or password may carry a quote.

**Frames.** `step` (`:460`) dispatches on phase: a terminal machine ignores every
frame; before the greeting only `INFO`, `-ERR` and `+OK` are meaningful, and `PING`,
`PONG`, `MSG` or `HMSG` end the connection (`:466-480`). In `connected` and
`draining`, `applyFrame` (`:440`) updates on `INFO`, delivers `MSG`/`HMSG`, answers a
server `PING` with `PONG`, settles a flush on `PONG`, drops `+OK`, and classifies
`-ERR` through `complaint`. `stepAll` (`:482`) folds frames in order, so a frame that
ends the connection is followed by nothing.

**Server errors.** `isRecoverable` (`:167`) lists the recoverable class by prefix —
`Invalid Subject` and the two permission violations — so an error this client does not
classify is fatal. `complaint` (`:342`) turns a recoverable error into a single
`report` and keeps the state; anything else goes through `failure` (`:310`), which
leaves a terminal state alone and otherwise records `failed cause` with one `closed`
effect.

**Deliveries and flushes.** `deliver` (`:363`) routes to the sid the frame names, ends
the connection on an unknown sid, and retires a subscription after the delivery that
reaches its `UNSUB` limit. `acknowledged` (`:392`) settles exactly the oldest pending
flush and, in `draining`, closes when it settles the last one; a `PONG` with nothing
outstanding settles nothing.

**Later `INFO`.** `update` (`:414`) parses the object and applies the `max_payload` it
carries, keeping the previous limit when the frame omits it. It rebuilds no
`CONNECT`: what the handshake said about protocol generation and headers is already on
the wire. Advertised addresses are never read, because `Nats.Info` drops them.

**Caller commands.** `requireConnected` (`:540`) is the phase gate, and its refusals
name the phase. `publish` (`:556`) checks `payload.size` against the known limit before
emitting anything and returns no effects on refusal. `subscribe` (`:569`) refuses an
empty or duplicate sid. `unsubscribe` (`:587`) drops the subscription or records the
message limit, and still writes the command because the server counts its own
deliveries. `flush` (`:610`) numbers the flush and appends it to the queue. `close`
(`:624`) closes at once before the greeting, closes at once when no flush is
outstanding, enters `draining` when one is, and refuses the phases that are already
ending or ended. Nothing is sent by `close`: the protocol has no close command.

**Reads to frames.** `feed` (`:517`) refuses a terminal connection, concatenates the
buffered bytes with the new read, applies the frames through `stepAll`, keeps any
unfinished suffix in `state.buffer`, and ends the connection with the decoder's reason
when the front of the buffer can never become a frame. The splitter `takeFrames`
(`:502`) is private and total: it recurses on the decoded remainder, and
`termination_by buf.size` is discharged by
`Invariants.Wire.decode_success_strictly_consumes` (`:508-509`).

`DecodeTrace` (`:654`) records what the decoder does to a buffer — stop incomplete,
stop malformed, or take one frame and continue — and
`feed_refines_decoded_frames` (`:778`) proves that the frames `feed` applies are
exactly a trace's frames, that a malformed tail appends the close after the effects of
the valid prefix, and that the appended failure effects contain no `Send`
(`:700-830`). Concrete witnesses for all three branches sit beside it (`:908-960`).

## `Nats.Connection.Invariants.Wire` — theorems about the codec

The bundle imports only `Nats.Wire` (`:30`). It holds four kinds of claim
(`:1-29`):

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
  decode leaves strictly fewer bytes than it read; the C32 witness is at `:1198`.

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
`NoDeliver` (`:1225`), `IsCommand` (`:1870`) and `FlushQueueOk` (`:755`) are the
predicates the results are stated over; `stepBatch` (`:129`) is the frame batch `feed`
starts from.

**The results** group by identifier, resolved in the [proof map](proofs.md): payload
limit and refusals (C15, C19), fatal errors (C16), live sids (C17, C29), flush order
(C18), phase legality (C19), the later-`INFO` policy update (C30). Each theorem has a
concrete witness `example` beside it.

**Its stated limit.** `takeFrames` is private, so no statement in this module can name
it; the malformed-frame result characterises the machine's answer to the splitter's
report, not which bytes the splitter rejects. That link is `Nats.Connection`'s
totality proof and `feed_refines_decoded_frames` (C34) (`:17-26`).

## `Nats.Connection.Invariants` — the axiom gate

The module imports `Lean` and both bundles (`:28-30`) and defines one command,
`#assert_core_axioms` (`:40-73`), then invokes it over four explicit lists
(`:77-146`).

For each name the command resolves the declaration, requires a theorem
(`.thmInfo`) whose type is a proposition, collects its complete axiom set with
`Lean.collectAxioms` — the kernel record rather than the text of `#print axioms` —
prints one line with the rendered set (including `[]`), and fails compilation when a
set contains `sorryAx` or any name outside `{propext, Classical.choice, Quot.sound}`
(`:41-73`). The four lists are the 22 wire results, the 28 machine results, the six
replacement results and the one refinement result: 57 audited theorems in total
(`:77-99`, `:103-131`, `:135-141`, `:145-146`).

There is no module sweep; every audited theorem is named in one of the lists, and the
gate runs because `Nats.lean:14` imports this module. It is described in detail in
[proofs.md](proofs.md#the-axiom-gate-c20).

## `NatsTest` — the checks

`NatsTest/Harness.lean` is the whole harness: `Result` (`:8`), `check` (`:18`) and
`checkEq` (`:26`) print one line per check, and `summarize` (`:30`) prints the tally
and decides the exit status. `NatsTest/Main.lean:14` runs the four modules in order and
returns 0 only when every check passed.

| module | checks | registered at | subject |
| --- | --- | --- | --- |
| `NatsTest/Wire.lean` | 27 | `:212` | encodings; each frame shape; incomplete versus malformed; two frames in one buffer |
| `NatsTest/Info.lean` | 14 | `:113` | fields, unknown members, nested decoys, wrong types, escapes, trailing bytes |
| `NatsTest/Auth.lean` | 62 | `:569` | creds blocks, base32/CRC, JWT subject, the four field bindings and their refusals |
| `NatsTest/Connection.lean` | 71 | `:908` | handshake bytes, auth-value escaping, phase refusals, delivery routing, flush order, error classes, close and drain, `CONNECT` composition |

174 checks are registered in total. Each drives the public API with literal bytes and
asserts on the ordered effects or the exact value; none opens a socket, reads a file or
uses a clock. The connection journey
`closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged`
(`NatsTest/Connection.lean:844`) is the one check that composes idle close,
pending-flush drain, a server `PING`, delivery, command refusal, ordered `PONG`
acknowledgements and the final close in one caller flow.
