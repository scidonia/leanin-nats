## KV12 — A pattern watch "a.*" delivers exactly its matching keys in stream order and excludes deeper and sibling keys, and a pattern watch "a.>" spans deeper key tokens while excluding siblings

- **Actor:** a caller invoking the example's wildcard-watch route,
  `bash examples/jetstream-kv/scripts/test.sh KV12`, through the repository's
  dev shell, using the public `JetStreamKv.client` operations
  (`Client.createBucket`, `Client.put`, `Client.watch`, `Client.watchNext`,
  `Client.stopWatch`, with `Watch.Target.pattern`), and the same public
  `Nats.JetStream.Kv.Client` operations over deterministic `Client.Host String`
  fakes for the pattern-mapping and refusal-before-exchange branches.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV12` against the
  script-started, isolated, loopback-only `nats-server v2.15.3` (fresh
  kernel-chosen port and temporary store under the script's exit trap). The
  live assertions read only typed public client results
  (`CreateError`/`MutationError`/`ConsumerError`/`NextError`/`Ack.PubAck`/
  `Watch.Handle`/`Watch.Entry`). The deterministic branches act at the
  `Client.Host` seam: a fake host's `request` callback receives the outgoing
  `Client.Exchange` (subject, payload, timeout, optional header block) and
  returns an inline `Nats.RequestResult` or `Except` error; `pullBatch` returns
  `.error "unexpected pull"` and is never expected to be called. No real broker
  is contacted by those branches and no other network or external system is
  used.
- **Given:** a fresh bucket `KV12B` created from `{ name := "KV12B", history :=
  2, maxAge := 0, storage := .file }` with `allowMsgTtl` omitted so the default
  `false` is used; six distinct keys written by separate `put`s — `a.1` →
  `"KV12 a.1 payload bytes".toUTF8`, `a.2` → `"KV12 a.2 payload bytes".toUTF8`,
  `a.x.y` → `"KV12 a.x.y payload bytes".toUTF8`, `b.1` → `"KV12 b.1 payload
  bytes".toUTF8`, `b.2` → `"KV12 b.2 payload bytes".toUTF8`, `a.3` → `"KV12 a.3
  payload bytes".toUTF8`; history 2 is per-subject retention and every key above
  is a distinct subject with one message, so no write evicts another subject's
  retained message; two watches on the same connection, both starting at
  `startSequence := 1` — consumer `KV12STAR` with target
  `Watch.Target.pattern "a.*"` and consumer `KV12GT` with target
  `Watch.Target.pattern "a.>"`; every expected subject derived through
  `Key.subject "KV12B" <key>`, never written as a literal subject; the
  five-row fake-host mapping table `("KV12M0", .pattern "a.*",
  "$KV.KV12B.a.*")`, `("KV12M1", .pattern "a.>", "$KV.KV12B.a.>")`,
  `("KV12M2", .pattern "a.1", "$KV.KV12B.a.1")`, `("KV12M3", .key "alpha",
  "$KV.KV12B.alpha")`, `("KV12M4", .bucket, "$KV.KV12B.>")` with explicit
  wire filter subjects bound to the target passed to that call, not computed
  by calling `Target.filter?` inside the assertion; the fake-host refusal rows
  `"a..b"`, `"a.>.*"`, `"a.*b"`, `"a b"`, `".a"` and key targets `.key "a.*"`,
  `.key "a.>"` driven through `Client.watch` on a counting host; and the
  bounded pull behavior — `Client.watchNext` sends a one-message pull with
  `expires` half the client's `timeoutMs` (`5000 * 500000 = 2500000000` ns) and
  a host timeout of `5000` ms, so the broker's `408` terminal status arrives at
  about `2.5 s` before the host deadline and the client returns `.ok none`; a
  `watchNext` returning `none` is therefore used only after every matching
  retained entry has been consumed, with no concurrent writer, so the outcome
  is deterministic and bounded (no sleep and no clock assertion); every
  filtering claim is primarily proved by a later matching publish delivered at
  its own acknowledgement sequence.
- **When:** (1) The caller creates bucket `KV12B` with `Client.createBucket`.
  (2) On the same connection the caller puts, in order, `a.1`, `a.2`, `a.x.y`,
  and `b.1`, binding each returned acknowledgement. (3) The caller creates the
  `KV12STAR` watch with `Client.watch client "KV12B" "KV12STAR" (.pattern
  "a.*") 1`. (4) The caller calls `Client.watchNext` on the `KV12STAR` handle
  twice, binding the two entries to the `a.1` and `a.2` puts. (5) The caller
  puts `b.2`, then puts `a.3`, binding both acknowledgements; then calls
  `Client.watchNext` once on the `KV12STAR` handle, then once more for the
  bounded no-entry check, then calls `Client.stopWatch` on the `KV12STAR`
  handle. (6) The caller creates the `KV12GT` watch with `Client.watch client
  "KV12B" "KV12GT" (.pattern "a.>") 1`, calls `Client.watchNext` four times,
  calls `Client.watchNext` once more for the bounded no-entry check, then calls
  `Client.stopWatch` on the `KV12GT` handle. (7) After the live part, the
  fake-host checks run: the five-target capturing host for the public
  `Client.watch` request's exact filter subject, and the counting host for
  malformed pattern/key refusals before any exchange.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  KV12 property. All live outcomes are matched on the parsed typed constructors
  and their structured fields, never by searching printed text.

  1. **Bucket creation.** `Client.createBucket client config` returns `.ok
     response` with `response.config.name == "KV_KV12B"` and
     `response.config.subjects == #["$KV.KV12B.>"]`.

  2. **Write acknowledgements and stream order.** Each of the six
     `Client.put` calls returns `.ok ack` with `ack.stream == "KV_KV12B"`, and
     the acknowledgements are named `a1Ack`, `a2Ack`, `axyAck`, `b1Ack`,
     `b2Ack`, `a3Ack` in write order. On this fresh stream the first put is the
     stream's first message, so `a1Ack.seq == startSequence` (`1`), and the
     write order is strict: `a1Ack.seq < a2Ack.seq < axyAck.seq < b1Ack.seq <
     b2Ack.seq < a3Ack.seq`. In particular
     `axyAck.seq < b1Ack.seq < b2Ack.seq < a3Ack.seq`, which places the deeper
     key `a.x.y` and the sibling key `b.2` between the matching keys' writes.

  3. **`a.*` watch handle binds the pattern target.** `Client.watch client
     "KV12B" "KV12STAR" (.pattern "a.*") 1` returns `.ok starHandle` with
     `starHandle.stream == "KV_KV12B"`, `starHandle.consumer == "KV12STAR"`,
     `starHandle.target == Watch.Target.pattern "a.*"`, and
     `starHandle.startSequence == 1`.

  4. **`a.*` delivers exactly `a.1` then `a.2`, then `a.3` after non-matching
     writes.** First `Client.watchNext client starHandle` returns `.ok (some
     e1)` with `e1.streamSeq == a1Ack.seq`, `e1.subject == Key.subject "KV12B"
     "a.1"`, `e1.payload == a1Payload` byte-for-byte, and `e1.kind == .put`.
     Second `Client.watchNext client starHandle` returns `.ok (some e2)` with
     `e2.streamSeq == a2Ack.seq`, `e2.subject == Key.subject "KV12B" "a.2"`,
     `e2.payload == a2Payload` byte-for-byte, and `e2.kind == .put`; and
     `e1.streamSeq < e2.streamSeq`. The entries bind to their own puts'
     acknowledgements, not to `axyAck.seq` or `b1Ack.seq`: if the filter were
     the whole bucket, the pending order after `b.1` would place `a.x.y` before
     the second entry, failing this relation. After the `b.2` and `a.3` puts,
     the third `Client.watchNext client starHandle` returns `.ok (some e3)`
     with `e3.streamSeq == a3Ack.seq`, `e3.subject == Key.subject "KV12B"
     "a.3"`, `e3.payload == a3Payload` byte-for-byte, and `e3.kind == .put`;
     with the explicit distinctness relations `e3.streamSeq != b2Ack.seq` and
     `e3.streamSeq != axyAck.seq` (the non-matching sibling and the deeper key
     were published before `a.3`, so neither was delivered ahead of it). The
     next `Client.watchNext client starHandle` returns `.ok none` within its
     bounded wait: no further entry is pending after the three matching
     entries. `Client.stopWatch client starHandle` returns `.ok ()`.

  5. **`a.>` delivers `a.1`, `a.2`, `a.x.y`, `a.3` in stream order and
     excludes siblings.** `Client.watch client "KV12B" "KV12GT" (.pattern
     "a.>") 1` returns `.ok gtHandle` with `gtHandle.stream == "KV_KV12B"`,
     `gtHandle.consumer == "KV12GT"`, `gtHandle.target == Watch.Target.pattern
     "a.>"`, and `gtHandle.startSequence == 1`. The first four
     `Client.watchNext client gtHandle` calls return, in order: `g1`:
     `streamSeq == a1Ack.seq`, `subject == Key.subject "KV12B" "a.1"`,
     `payload == a1Payload`, `kind == .put`; `g2`: `streamSeq == a2Ack.seq`,
     `subject == Key.subject "KV12B" "a.2"`, `payload == a2Payload`, `kind ==
     .put`; `g3`: `streamSeq == axyAck.seq`, `subject == Key.subject "KV12B"
     "a.x.y"`, `payload == axyPayload`, `kind == .put`; `g4`: `streamSeq ==
     a3Ack.seq`, `subject == Key.subject "KV12B" "a.3"`, `payload == a3Payload`,
     `kind == .put`; with `g1.streamSeq < g2.streamSeq < g3.streamSeq <
     g4.streamSeq`. `g3` binds the deeper key `a.x.y` to its own acknowledgement,
     proving `>` spans the deeper key tokens; `g4` binds the later matching put
     to its own acknowledgement despite `b1Ack.seq` and `b2Ack.seq` falling
     between `axyAck.seq` and `a3Ack.seq`, proving sibling keys are not
     delivered ahead of `a.3`, and the four exact subjects exclude
     `b.1`/`b.2`. The fifth `Client.watchNext client gtHandle` returns `.ok
     none` within its bounded wait: no extra delivery follows the four matching
     retained entries. `Client.stopWatch client gtHandle` returns `.ok ()`.

  6. **Fake-host: `Target.pattern` maps to the exact consumer filter subject
     in the public watch exchange.** Over a capturing `Client.Host String`
     whose `request` records each `Client.Exchange` and returns `.error
     "captured request: no fake reply"` (and `pullBatch` returns `.error
     "unexpected pull"`), the caller calls `Client.watch client "KV12B"
     consumer target 1` for each of the five rows in the Given table. Each call
     returns `.error (.transport "captured request: no fake reply")` because
     the host refuses to reply, and the captured list has exactly five
     exchanges, one per call in call order. For each captured exchange and its
     own row's `(consumer, target, expectedFilter)`: `exchange.subject ==
     "$JS.API.CONSUMER.CREATE.KV_KV12B." ++ consumer`; parsing the exchange
     payload UTF-8 as JSON yields an object with `"stream_name" == Json.str
     "KV_KV12B"`, `"action" == Json.str "create"`, and a `"config"` object
     whose `"filter_subject"` member equals `Json.str expectedFilter`. The
     expected filter is the literal wire subject bound to that row's `target`,
     so a mapper that ignored the wildcard, swapped the bucket, or reused
     another target's filter fails the parsed relation; the `.key "alpha"` and
     `.bucket` rows are same-detector controls for the target mapping beside
     the three `.pattern` rows. Over a counting `Client.Host String` (`request`
     increments an `IO.Ref Nat` and returns `.error "unexpected request"`;
     `pullBatch` returns `.error "unexpected pull"`), these seven calls —
     `Client.watch client "KV12B" "KV12BAD0" (.pattern "a..b") 1`, `.pattern
     "a.>.*"`, `.pattern "a.*b"`, `.pattern "a b"`, `.pattern ".a"`, `.key
     "a.*"` and `.key "a.>"` on consumers `KV12BAD1`–`KV12BAD6` respectively —
     each return `.error (.invalidRequest message)`; for the five `.pattern`
     calls `message` contains `"valid KV key filter"`, and for the two `.key`
     calls `message` contains `"not a valid KV key"`; the host's request count
     is `0` after all seven calls. A branch that exchanged would have returned
     `.transport` and a nonzero count, so refusal before any exchange is
     checked directly, and the key-target refusals bind `Key.valid` unchanged
     against wildcards.

**Why:** A pattern watch must narrow the broker-side subject filter to exactly
the caller's pattern rather than widening to the whole bucket or ignoring the
wildcard. The `a.*` watch must deliver one-token-deep matching keys `a.1`, `a.2`
and `a.3` in stream order while excluding the deeper key `a.x.y` and the
siblings `b.1`/`b.2`, and the `a.>` watch must add the deeper key `a.x.y` in its
stream position while still excluding sibling keys. Binding each delivered
entry's sequence, subject, payload bytes and kind to its own write
acknowledgement proves the filter — not merely delivery — is correct: if the
filter were the whole bucket, the non-matching writes would appear in the
pending order ahead of the later matches. The `a.*` and `a.>` watches share the
same delivery detector and the same broker, so the deeper key's presence in one
and absence in the other is a direct filter contrast. The public watch request
must carry the pattern's exact wire filter subject for every target (pattern,
key and bucket), and a malformed pattern or wildcard key must be refused as
`.invalidRequest` before any exchange rather than sent to the server, so the
client never creates a consumer for a filter the key grammar or subject
wildcard placement does not allow.

## Fixture

`JetStreamKvKV12Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. The live part runs on one
`JetStreamKv.withClient` connection and creates `KV12B` (history 2, file
storage, default `allowMsgTtl`) through the public client, writes `a.1`,
`a.2`, `a.x.y`, `b.1`, `b.2` and `a.3` in that order, then runs the `KV12STAR`
watch over `a.*` and the `KV12GT` watch over `a.>` at start sequence 1. Each
matching entry is bound to its own put acknowledgement, each watch ends with a
bounded `watchNext` returning `none` after its matching entries are consumed,
and both watches are stopped with `Client.stopWatch`. The expected subjects
derive from `Key.subject "KV12B" <key>` and the payloads are compared
byte-for-byte; no sleep or clock is used as an assertion input.

The fake hosts are `Client.Host String` values whose pull callback answers an
error. The capturing host records every `Client.Exchange`, refuses to reply,
and the driver binds each captured watch request's subject and parsed
`stream_name`/`action`/`config.filter_subject` to its row's consumer and
expected filter, with the `.key "alpha"` and `.bucket` rows as same-detector
controls; the counting host increments an `IO.Ref Nat` for every exchange and
the driver asserts zero exchanges across the five malformed-pattern and two
wildcard-key refusals. Any unexpected exchange on a fake host answers an error,
so a branch that should not exchange fails rather than passing. There is no
fake broker for the live part and no external network.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The
store directory and the broker are removed by the script's exit trap. The
`KV12` selector is present in the script's dispatch and the
`jetstream-kv-kv12-contract` executable target is present in
`lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV12

The scenario's wildcard delivery and refusal claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints one
`PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
