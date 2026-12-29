## KV11 — A per-entry TTL key is readable immediately and expires to a no-message read while a no-TTL control key survives, a non-TTL bucket refuses the TTL publish, and a sub-second TTL is refused before any exchange

- **Actor:** a caller invoking the example's per-entry TTL route,
  `bash examples/jetstream-kv/scripts/test.sh KV11`, through the repository's
  dev shell, using the public `JetStreamKv.client` operations
  (`Client.createBucket`, `Client.put`, `Client.createIfAbsent`,
  `Client.compareAndUpdate`, `Client.get`), and the same public
  `Nats.JetStream.Kv.Client` operations over a deterministic `Client.Host
  String` fake for the branches that make no broker exchange.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV11` against the
  script-started, isolated, loopback-only `nats-server v2.15.3` (fresh
  kernel-chosen port and temporary store under the script's exit trap). The
  live assertions read only typed public client results
  (`CreateError`/`MutationError`/`GetError`/`Ack.PubAck`/`Get.StoredMessage`)
  and, for `allow_msg_ttl` — which the shared typed `StreamConfig` does not
  model — the raw `config` object of a separate direct LeanIn `STREAM.INFO`
  exchange. The deterministic branches act at the `Client.Host` seam: the
  fake host's `request` callback receives the outgoing `Client.Exchange`
  (subject, payload, timeout, optional `Headers.HeaderBlock`) and returns an
  inline `Nats.RequestResult`; `pullBatch` returns `.error "unexpected pull"`.
  No real broker is contacted by those branches and no other network or
  external system is used.
- **Given:** a fresh bucket `KV11B` created from `{ name := "KV11B", history :=
  2, maxAge := 0, storage := .file, allowMsgTtl := true }`; a fresh bucket
  `KV11N` created from `{ name := "KV11N", history := 2, maxAge := 0, storage
  := .file }` with `allowMsgTtl` omitted so the default `false` is exercised;
  distinct keys `control`, `ttl`, `created`, `updated`, `plain`, `refused`
  plus the fake-host keys `a` and `k`, with distinct payload byte strings; the
  per-entry TTL under test is `1000000000` nanoseconds (the server's
  one-second minimum, encoded as `"1s"`); the bucket's `history := 2` is
  intentional and observable in relation 5 because `updated` receives a
  non-TTL seed `put` followed by a TTL `compareAndUpdate`, so after the TTL
  update revision expires the earlier non-TTL seed revision is still retained
  and is again the key's last message, while `ttl` and `created` are fresh
  with no earlier revision so their expiry reads `Missing.noMessage`; a
  bounded expiry poll with a fixed monotonic deadline of `5000` ms from
  immediately after the immediately following read, checked between attempts,
  at most 50 attempts and a `100` ms sleep between attempts; a counting host,
  a capturing host, and two single-error envelope hosts as described under
  Fixture.
- **When:** (1) The live scenario runs first on one connection. The caller
  creates both buckets with `Client.createBucket`, and reads each stream's raw
  `config` object through a separate direct LeanIn `STREAM.INFO` exchange. (2)
  On the non-TTL bucket `KV11N` the caller puts `plain` without a TTL, reads
  it with `Client.get`, then puts `refused` with `ttlNs := some 1000000000`,
  catches the refusal, and reads `refused` with `Client.get`. (3) On the
  TTL-enabled bucket `KV11B` the caller puts `control` without a TTL and reads
  it; puts `ttl` with `ttlNs := some 1000000000` and reads it immediately;
  polls `Client.get` for `ttl` within the bounded deadline until the
  no-message outcome; then reads `control` again. (4) On `KV11B` the caller
  calls `Client.createIfAbsent` for `created` with `ttlNs := some 1000000000`,
  reads it immediately, polls it to the no-message outcome, then calls
  `Client.createIfAbsent` for existing `control` with `ttlNs := some
  1000000000` and reads `control` again. (5) On `KV11B` the caller puts
  `updated` without a TTL, reads it, calls `Client.compareAndUpdate` for
  `updated` with the read revision and `ttlNs := some 1000000000`, reads it
  immediately, then polls `Client.get` for `updated` within the bounded
  deadline until the earlier retained non-TTL seed revision is returned; then
  calls `Client.compareAndUpdate` for `control` with stale revision
  `controlAck.seq + 1` and `ttlNs := some 1000000000`, and reads `control`
  again. (6) After
  the live part, the fake-host checks run: four sub-second TTL writes over a
  counting host, header carriage through the public operations over a
  capturing host, and typed classification of `(400, 10166)` / `(400, 10165)`
  publish-ack error replies over two single-reply hosts.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  KV11 property. All live outcomes are matched on the parsed typed
  constructors and their structured fields, never by searching printed text.

  1. **Bucket creation and `allow_msg_ttl` mapping.** Both
     `Client.createBucket` calls return `.ok response`, with
     `response.config.name == "KV_KV11B"` / `"KV_KV11N"` and
     `response.config.subjects == #["$KV.KV11B.>"]` / `#["$KV.KV11N.>"]`. The
     raw `STREAM.INFO` `config` object observed for `KV_KV11B` has member
     `"allow_msg_ttl"` equal to `Json.bool true`; the raw `config` object
     observed for `KV_KV11N` has member `"allow_msg_ttl"` equal to
     `Json.bool false`. The member must be present with that exact boolean
     value (an absent or non-boolean member fails), so the bucket flag —
     including the default — is bound to the stream permission the server
     actually holds.

  2. **Non-TTL bucket: headerless control and TTL refusal.** `Client.put
     client "KV11N" "plain" plainPayload` (no `ttlNs`) returns `.ok plainAck`
     with `plainAck.stream == "KV_KV11N"`; the following `Client.get client
     "KV11N" "plain"` returns `.ok plainStored` with `plainStored.subject ==
     Key.subject "KV11N" "plain"`, `plainStored.seq == plainAck.seq`, and
     `plainStored.data == plainPayload` byte-for-byte. Acceptance on a stream
     whose raw `allow_msg_ttl` is `false` is the affirmative control that this
     `put` carried no TTL header: the same stream refuses a TTL-bearing
     publish in the next relation. `Client.put client "KV11N" "refused"
     refusedPayload (ttlNs := some 1000000000)` returns `.error (.apiError
     error)` (not `.ok` and not `.conflict`) with `error.code == 400`,
     `error.err_code == some 10166`, and `error.description == some
     "per-message TTL is disabled"`. The following `Client.get client "KV11N"
     "refused"` returns `.error (.missing (.noMessage missing))` with
     `missing.code == 404` and `missing.err_code == some 10037`, proving the
     refused TTL publish was not stored.

  3. **TTL-enabled bucket: immediate read, expiry to no-message, control
     survival.** `Client.put client "KV11B" "control" controlPayload` returns
     `.ok controlAck` with `controlAck.stream == "KV_KV11B"`; the following
     `Client.get` returns `.ok controlStored` with `controlStored.subject ==
     Key.subject "KV11B" "control"`, `controlStored.seq == controlAck.seq`,
     and `controlStored.data == controlPayload` byte-for-byte. `Client.put
     client "KV11B" "ttl" ttlPayload (ttlNs := some 1000000000)` returns `.ok
     ttlAck` with `ttlAck.stream == "KV_KV11B"` and `ttlAck.seq >
     controlAck.seq`. The immediately following `Client.get` for `ttl` returns
     `.ok ttlStored` with `ttlStored.subject == Key.subject "KV11B" "ttl"`,
     `ttlStored.seq == ttlAck.seq`, and `ttlStored.data == ttlPayload`
     byte-for-byte. This live stored read is the affirmative control for the
     same `Client.get` detector that subsequently observes the missing
     outcome. The bounded poll of `Client.get` for `ttl` ends at `.error
     (.missing (.noMessage expired))` with `expired.code == 404` and
     `expired.err_code == some 10037`. The reason constructor is
     `Missing.noMessage`, not `Missing.deleted`: expiry leaves the key reading
     as never-written rather than as a tombstone. Passing the fixed deadline
     without that outcome is a FAIL naming the observed reading, never a
     silent pass. After that expiry, `Client.get client "KV11B" "control"`
     returns `.ok controlAfter` with `controlAfter.subject == Key.subject
     "KV11B" "control"`, `controlAfter.seq == controlAck.seq`, and
     `controlAfter.data == controlPayload` byte-for-byte: the no-TTL control
     key survives the TTL key's expiry unchanged.

  4. **`createIfAbsent` with TTL and TTL + expected-sequence together.**
     `Client.createIfAbsent client "KV11B" "created" createdPayload (ttlNs :=
     some 1000000000)` returns `.ok createdAck` with `createdAck.stream ==
     "KV_KV11B"` and `createdAck.seq > ttlAck.seq`; the immediately following
     `Client.get` returns `.ok createdStored` with `createdStored.subject ==
     Key.subject "KV11B" "created"`, `createdStored.seq == createdAck.seq`,
     and `createdStored.data == createdPayload` byte-for-byte; the bounded
     poll ends at `.error (.missing (.noMessage e))` with `e.code == 404` and
     `e.err_code == some 10037`. `Client.createIfAbsent client "KV11B"
     "control" extraPayload (ttlNs := some 1000000000)` on the existing key
     returns `.error (.conflict conflict)` with `conflict.code == 400` and
     `conflict.err_code == some 10071`; the following `Client.get` for
     `control` returns `.ok controlAfterConflict` with
     `controlAfterConflict.seq == controlAck.seq` and
     `controlAfterConflict.data == controlPayload`. This binds the
     expected-sequence precondition and the TTL header present together and
     keeps the existing value unchanged.

  5. **`compareAndUpdate` with TTL, matched and stale revisions.** `Client.put
     client "KV11B" "updated" seedPayload` returns `.ok seedAck` with
     `seedAck.stream == "KV_KV11B"` and `seedAck.seq > createdAck.seq`; the
     following `Client.get` returns `.ok seedStored` with `seedStored.subject
     == Key.subject "KV11B" "updated"`, `seedStored.seq == seedAck.seq`, and
     `seedStored.data == seedPayload`. `Client.compareAndUpdate client "KV11B"
     "updated" seedAck.seq ttlPayload (ttlNs := some 1000000000)` returns `.ok
     updatedAck` with `updatedAck.stream == "KV_KV11B"` and `updatedAck.seq >
     seedAck.seq`; the immediately following `Client.get` returns `.ok
     updatedStored` with `updatedStored.subject == Key.subject "KV11B"
     "updated"`, `updatedStored.seq == updatedAck.seq`, and
     `updatedStored.data == ttlPayload` byte-for-byte. The bounded poll of
     `Client.get` for `updated` ends at `.ok resurfacedStored` with
     `resurfacedStored.subject == Key.subject "KV11B" "updated"`,
     `resurfacedStored.seq == seedAck.seq`, and `resurfacedStored.data ==
     seedPayload` byte-for-byte. This proves per-message TTL expiry removes
     only the expiring `updatedAck.seq` revision and that the earlier non-TTL
     seed revision retained within `history := 2` is again the key's last
     message; the read binds to `seedAck.seq`, never to `updatedAck.seq` or
     another write's sequence. Before expiry, `.ok` at `updatedAck.seq` with
     `ttlPayload` is an expected intermediate reading and does not satisfy the
     poll; only the exact `seedAck.seq`/`seedPayload` resurfaced reading
     terminates it. Passing the fixed deadline without that outcome is a FAIL
     naming the observed reading, never a silent pass; a `.error (.missing _)`
     reading is not the expected outcome for `updated` because the earlier
     revision is retained. `Client.compareAndUpdate client "KV11B"
     "control" (controlAck.seq + 1) ttlPayload (ttlNs := some 1000000000)`
     returns `.error (.conflict conflict)` with `conflict.code == 400` and
     `conflict.err_code == some 10071`; the following `Client.get` for
     `control` returns `.ok controlFinal` with `controlFinal.seq ==
     controlAck.seq` and `controlFinal.data == controlPayload`. Across the
     live writes on `KV11B`, the acknowledgement sequence relation is
     `controlAck.seq < ttlAck.seq < createdAck.seq < seedAck.seq <
     updatedAck.seq`, each read of a key immediately after its own write
     acknowledgement binds that read's `seq` to that write's acknowledgement
     `seq` (never to another write's), and the post-expiry resurfaced read of
     `updated` binds to `seedAck.seq` (never to `updatedAck.seq`).

  6. **Fake-host: a sub-second TTL is refused before any exchange.** Over a
     counting `Client.Host String` (`request` increments an `IO.Ref Nat` and
     returns `.error "unexpected request"`; `pullBatch` returns `.error
     "unexpected pull"`), these four calls — `Client.put client "KV11B" "k"
     payload (ttlNs := some 999999999)`, `Client.put client "KV11B" "k"
     payload (ttlNs := some 0)`, `Client.createIfAbsent client "KV11B" "k"
     payload (ttlNs := some 500000000)`, and `Client.compareAndUpdate client
     "KV11B" "k" 1 payload (ttlNs := some 999999999)` — each return `.error
     (.invalidRequest message)` where `message` contains both `"one second"`
     and `"1000000000"`, and the host's request count is `0` after all four
     calls. A branch that exchanged would have returned `.transport` and a
     nonzero count, so zero exchanges is checked directly.

  7. **Fake-host: header blocks carried by the public operations.** Over a
     capturing `Client.Host String` whose `request` records each
     `Client.Exchange` and answers `Nats.RequestResult.ok` with a `Nats.Msg`
     carrying the ack JSON `{"stream":"KV_KV11B","seq":7}`, the caller makes
     these calls and their results are checked together with the exact
     exchange each produced: `Client.put client "KV11B" "a" payload (ttlNs :=
     some 1500000000)` — `exchange.subject == Key.subject "KV11B" "a"`;
     `exchange.headers` is `some block` with `block.status == none`,
     `block.fields == [(viewOfString Nats.JetStream.Ttl.header, viewOfString "1.5s")]`, the
     encoded block's UTF-8 text equal to `"NATS/1.0\r\nNats-TTL:
     1.5s\r\n\r\n"`, and the parsed block equal to `block`; the result is
     `.ok ack` with `ack.stream == "KV_KV11B"`, `ack.seq == 7`, `ack.duplicate
     == false`. `Client.put client "KV11B" "a" payload` (no `ttlNs`):
     `exchange.headers == none` (the put stays headerless), result `.ok ack`
     from the same ack envelope. `Client.createIfAbsent client "KV11B" "a"
     payload (ttlNs := some 1500000000)`: `exchange.subject == Key.subject
     "KV11B" "a"`; `exchange.headers` is `some block` with `block.status ==
     none`, `block.fields == [(viewOfString
     expectedLastSubjectSequenceHeader, viewOfString "0"), (viewOfString
     Nats.JetStream.Ttl.header, viewOfString "1.5s")]`, encoded text
     `"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\nNats-TTL:
     1.5s\r\n\r\n"`, and parsed block equal to `block`; result `.ok ack`.
     `Client.compareAndUpdate client "KV11B" "a" 42 payload (ttlNs := some
     1000000001)`: `exchange.subject == Key.subject "KV11B" "a"`;
     `exchange.headers` is `some block` with `block.status == none`,
     `block.fields == [(viewOfString expectedLastSubjectSequenceHeader,
     viewOfString "42"), (viewOfString Nats.JetStream.Ttl.header, viewOfString
     "1.000000001s")]`, encoded text `"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence:
     42\r\nNats-TTL: 1.000000001s\r\n\r\n"`, and parsed block equal to
     `block`; result `.ok ack`. The capturing host observes exactly 4
     exchanges, one per call, and every reply ack's `stream`/`seq` is bound to
     the envelope's fields.

  8. **Fake-host: server TTL refusals stay typed `apiError`s.** A
     `Client.Host String` whose `request` answers the one publish with the
     error envelope `{"error":{"code":400,"err_code":10166,"description":"per-message
     TTL is disabled"}}`: `Client.put client "KV11B" "k" payload (ttlNs := some
     1000000000)` returns `.error (.apiError error)` with `error.code == 400`,
     `error.err_code == some 10166`, and `error.description == some
     "per-message TTL is disabled"`; the host observed exactly 1 exchange, on
     `Key.subject "KV11B" "k"`. A `Client.Host String` whose `request` answers
     with `{"error":{"code":400,"err_code":10165,"description":"invalid
     per-message TTL"}}`: `Client.put client "KV11B" "k" payload (ttlNs :=
     some 1000000000)` returns `.error (.apiError error)` with `error.code ==
     400`, `error.err_code == some 10165`, and `error.description == some
     "invalid per-message TTL"`; exactly 1 exchange. The validating client
     cannot send an invalid wire TTL, so this fake reply is how the server's
     `10165` refusal classification is pinned. Neither case is `.conflict`
     (`.conflict` is reserved for `400`/`10071`).

**Why:** A per-entry TTL must be a bucket-level permission and a per-write
choice: only a stream created with `allow_msg_ttl` may store a message with
`Nats-TTL`, a bucket created with the default must refuse it as the server's
own `(400, 10166)` error and must store nothing, and a no-TTL write must stay
headerless so it is accepted on a stream that does not allow TTLs. A fresh key
published with a TTL and with no earlier revision must be readable while it is
live and then disappear as never-written (`404`/`10037` with
`Missing.noMessage`) rather than as a tombstone (`Missing.deleted`), while an
unrelated no-TTL key's value and sequence are unchanged across another key's
expiry; a TTL update over a retained non-TTL seed revision removes only the
expiring revision, so the key resurfaces as that retained seed revision rather
than reading as no-message under `history := 2`. The same TTL carrier must
compose with the compare-and-swap headers: `createIfAbsent` and
`compareAndUpdate` must keep their expected-sequence precondition alongside
`Nats-TTL`, so an existing or stale subject stays the `(400, 10071)` conflict
and leaves the stored value unchanged. A TTL shorter than the server's
one-second minimum can never be accepted, so it must be refused as
`.invalidRequest` before any exchange rather than sent and left to the server.
The bucket flag including its default is bound to what the server actually
holds through the raw `STREAM.INFO` configuration, since the shared typed
`StreamConfig` does not model `allow_msg_ttl`; and the two server refusal
codes `(400, 10166)` and `(400, 10165)` must reach the caller as typed
`apiError`s rather than being flattened into conflict or missing outcomes. The
immediate stored read before each expiry is the affirmative control for the
same `Client.get` detector that observes the no-message or resurfaced outcome,
and the sequence chain binds each write to a distinct order on the stream.

## Fixture

`JetStreamKvKV11Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. The live part runs on one
`JetStreamKv.withClient` connection and creates `KV11B` (with `allowMsgTtl :=
true`) and `KV11N` (with `allowMsgTtl` omitted) through the public client,
puts, creates, updates and reads its keys, polls the fresh TTL keys `ttl` and
`created` to the no-message outcome, and polls the TTL-updated key `updated`
to the retained non-TTL seed revision (same subject, `seedAck.seq` and
`seedPayload`) with a fixed 5000 ms monotonic deadline, at most 50 attempts
and a 100 ms sleep between attempts. The raw `allow_msg_ttl`
observation comes from a second direct LeanIn connection that issues the
`STREAM.INFO` request built by the shared request constructor and reads the
reply's `config` object; it never goes through `Kv.Client.host`. The expected
subjects derive from the key grammar and bucket mapping rather than literal
subject strings, and stored payloads are compared byte-for-byte. The fresh-key
expiry poll checks that the outcome is `.error (.missing (.noMessage ...))`
with code 404 and err_code 10037; the `updated` poll accepts only `.ok` with
the expected subject, `seedAck.seq` and `seedPayload` (a pre-expiry update
reading is an expected intermediate and an `.error` reading fails), and a
deadline or attempt bound reached without the expected outcome fails naming
the last reading observed.

The fake hosts are `Client.Host String` values whose request callbacks answer
from inline envelopes and whose pull callbacks answer an error. The counting
host increments an `IO.Ref Nat` and answers a sentinel error; the capturing
host records every `Client.Exchange` and answers the inline ack JSON
`{"stream":"KV_KV11B","seq":7}`, checking each exchange's subject and headers
(status none, exact fields, encoded wire text and parsed round-trip) against
the requested operation's `ttlNs`/revision; the two single-error hosts answer
one publish each with the `(400, 10166)` and `(400, 10165)` envelopes and
verify exactly one exchange on the key's subject. Any other exchange on a fake
host answers an error, so a branch that should not exchange fails rather than
passing. There is no fake broker for the live part and no external network.
The only sleep and clock use is the bounded expiry poll's fixed monotonic
deadline and sleep; no clock is used as an assertion input.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The
store directory and the broker are removed by the script's exit trap. The
`KV11` selector is present in the script's dispatch and the
`jetstream-kv-kv11-contract` executable target is present in
`lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV11

The scenario's TTL expiry, conflict and refusal claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
