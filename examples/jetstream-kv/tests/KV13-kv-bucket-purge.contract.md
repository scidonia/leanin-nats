## KV13 — A bucket purge returns the observed stored-message count, erases delete and key-purge markers while keeping the stream configuration and consumers, reads keys and history as empty and deleted keys as no-message, and a later put succeeds with a new sequence

- **Actor:** a caller invoking the example's bucket-purge route,
  `bash examples/jetstream-kv/scripts/test.sh KV13`, through the repository's
  dev shell, using the public `JetStreamKv.client` operations
  (`Client.createBucket`, `Client.put`, `Client.delete`, `Client.purge`,
  `Client.bucketInfo`, `Client.purgeBucket`, `Client.keys`, `Client.history`,
  `Client.get`, `Client.watch`, `Client.stopWatch`), and the same public
  `Nats.JetStream.Kv.Client.purgeBucket` over deterministic `Client.Host String`
  fakes for the exchange-shape and typed-outcome branches.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV13` against the
  script-started, isolated, loopback-only `nats-server v2.15.3` (fresh
  kernel-chosen port and temporary store under the script's exit trap). The
  live assertions read only typed public client results
  (`CreateError`/`MutationError`/`BucketInfoError`/`PurgeBucketError`/
  `KeysError`/`HistoryError`/`GetError`/`ConsumerError`/`Ack.PubAck`/`BucketInfo`/
  `Get.StoredMessage`/`Watch.Handle`/`Watch.Entry`) and, for stream
  configuration members the shared typed `StreamConfig` does not model
  (`allow_rollup_hdrs`) and for whole-object config equality, the raw `config`
  object of a separate direct LeanIn `STREAM.INFO` exchange, the same observer
  idiom KV10 and KV11 use. The deterministic branches act at the `Client.Host`
  seam: a fake host's `request` callback receives the outgoing
  `Client.Exchange` (subject, payload, timeout, optional `Headers.HeaderBlock`)
  and returns an inline `Nats.RequestResult` or `Except` error; `pullBatch`
  returns `.error "unexpected pull"`. No real broker is contacted by those
  branches and no other network or external system is used.
- **Given:** a fresh bucket `KV13B` created from `{ name := "KV13B", history :=
  4, maxAge := 0, storage := .file }` (`allowMsgTtl` omitted, so the default
  `false` is used); four distinct keys written in order — `alpha` with
  `alphaFirstPayload := "KV13 alpha first bytes".toUTF8` then
  `alphaSecondPayload := "KV13 alpha second bytes".toUTF8`, `beta` with
  `betaPayload := "KV13 beta bytes".toUTF8`, `gone` with
  `gonePayload := "KV13 gone bytes".toUTF8` followed by `Client.delete`, and
  `purgedKey` with `purgedKeyPayload := "KV13 purged key bytes".toUTF8`
  followed by `Client.purge`; history 4 keeps `alpha`'s two puts, `beta`'s one
  put, `gone`'s put plus `DEL` marker (2 messages) and `purgedKey`'s lone
  `PURGE` marker after the rollup (1 message), so 6 stored messages remain
  before the bucket purge and both tombstone kinds exist; an active named
  bucket watch `KV13WATCH` created with `Watch.Target.bucket` and
  `startSequence := 1` before the pre-purge `bucketInfo` read, so the stream
  holds exactly one consumer during both `bucketInfo` observations; ephemeral
  consumers never reusing a live name — pre-purge `KV13KEYS0` for `keys`,
  pre-purge `KV13HIST0` for `history alpha`, post-purge `KV13KEYS1` for `keys`,
  post-purge `KV13HIST1` for `history alpha`; a raw `STREAM.INFO` observer on a
  separate direct LeanIn connection for `KV_KV13B`, reading the reply's `config`
  object before and after the purge (mirroring KV10/KV11); a post-purge put on
  `alpha` with `alphaAfterPayload := "KV13 alpha after purge bytes".toUTF8`;
  fake-host fixtures — a capturing host with `timeoutMs := 1234` answering a
  success envelope `{"type":"io.nats.jetstream.api.v1.stream_purge_response",
  "success":true,"purged":4}`, scripted hosts for `success: false`,
  `{"type":"io.nats.jetstream.api.v1.stream_purge_response","error":{"code":
  404,"err_code":10059,"description":"stream not found"}}`, `"not json"` and
  `{"type":"io.nats.jetstream.api.v1.stream_delete_response","success":true,
  "purged":1}`, a host answering `Nats.RequestResult.error .timeout`, a
  transport host returning `.error "socket closed"`, and a counting host for
  invalid bucket names; fake bucket `"orders"` is the explicit wire subject
  `$JS.API.STREAM.PURGE.KV_orders` with the explicit body
  `{"filter":"$KV.orders.>"}`, and the fake bucket names under refusal are
  `"bad.bucket"` and `"bad bucket"`; every key's expected subject is derived
  through `Key.subject "KV13B" <key>`, never written as a literal subject.
- **When:** (1) The caller creates bucket `KV13B` with `Client.createBucket`,
  then puts `alpha` twice, `beta` once, `gone` once and deletes `gone`, and
  puts `purgedKey` once and purges `purgedKey`, binding every acknowledgement.
  (2) The caller creates the `KV13WATCH` bucket watch with `Client.watch client
  "KV13B" "KV13WATCH" .bucket 1`; reads `preInfo` with `Client.bucketInfo
  client "KV13B"`; captures the raw `STREAM.INFO` `config` object before the
  purge; reads the pre-purge affirmative controls (`Client.keys` with
  `KV13KEYS0`, `Client.history` for `alpha` with `KV13HIST0`, and `Client.get`
  for `alpha`, `gone` and `purgedKey`). (3) The caller calls
  `Client.purgeBucket client "KV13B"`. (4) The caller reads `postInfo` with
  `Client.bucketInfo client "KV13B"` while `KV13WATCH` still exists, then
  captures the raw `STREAM.INFO` `config` object after the purge, then calls
  `Client.stopWatch client watchHandle`. (5) The caller reads the post-purge
  controls: `Client.keys` with `KV13KEYS1`, `Client.history` for `alpha` with
  `KV13HIST1`, and `Client.get` for `alpha`, `gone` and `purgedKey`. (6) The
  caller puts `alpha` with `alphaAfterPayload` and reads `alpha` with
  `Client.get`. (7) After the live part, the fake-host checks run over
  `Client.purgeBucket`: the exact success exchange; `success: false` as
  `notPurged`; the error envelope as `apiError`; malformed JSON and a wrong
  type as `malformed`; a request timeout as `request`; a transport failure as
  `transport`; and an invalid bucket name as `invalidRequest` with zero
  exchanges.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  KV13 property. All live outcomes are matched on the parsed typed
  constructors and their structured fields, never by searching printed text.

  1. **Bucket creation and write acknowledgements.** `Client.createBucket
     client config` returns `.ok response` with `response.config.name ==
     "KV_KV13B"`, `response.config.subjects == #["$KV.KV13B.>"]`,
     `response.config.max_msgs_per_subject == 4`, `response.config.max_age ==
     0`, and `response.config.storage == .file`. Each of the seven writes (two
     `put` for `alpha`, one `put` for `beta`, one `put` for `gone`, `delete`
     for `gone`, one `put` for `purgedKey`, `purge` for `purgedKey`) returns
     `.ok ack` with `ack.stream == "KV_KV13B"`; naming their acknowledgement
     sequences in call order `alpha1Ack.seq < alpha2Ack.seq < betaAck.seq <
     gonePutAck.seq < goneDeleteAck.seq < purgedKeyPutAck.seq <
     purgedKeyPurgeAck.seq`.

  2. **Pre-purge affirmative controls: tombstones stored, info and detectors
     working.** `Client.watch client "KV13B" "KV13WATCH" Watch.Target.bucket
     1` returns `.ok watchHandle` with `watchHandle.stream == "KV_KV13B"`,
     `watchHandle.consumer == "KV13WATCH"`, `watchHandle.target ==
     Watch.Target.bucket`, and `watchHandle.startSequence == 1`. `preInfo`
     (`Client.bucketInfo`) is `.ok preInfo` with `preInfo.stream.config.name ==
     "KV_KV13B"`, `preInfo.stream.config.subjects == #["$KV.KV13B.>"]`,
     `preInfo.stream.config.max_msgs_per_subject == 4`,
     `preInfo.stream.config.max_age == 0`, `preInfo.stream.config.storage ==
     .file`, `preInfo.stream.state.messages == 6` (and therefore `> 0`),
     `preInfo.stream.state.last_seq == purgedKeyPurgeAck.seq`, and
     `preInfo.stream.state.consumer_count == 1` (the `KV13WATCH` consumer). The
     6 is bound to its breakdown: `alpha` 2 retained puts, `beta` 1 put, `gone`
     2 messages (put + `DEL` marker), `purgedKey` 1 message (the `PURGE` marker
     left after rollup). `preInfo.subjects` is exactly the unordered pair set
     `{(Key.subject "KV13B" "alpha", 2), (Key.subject "KV13B" "beta", 1),
     (Key.subject "KV13B" "gone", 2), (Key.subject "KV13B" "purgedKey", 1)}` —
     same count, no missing pair, no unexpected pair. The raw `STREAM.INFO`
     `config` object observed before the purge has member `"allow_rollup_hdrs"`
     equal to `Json.bool true` (present with that exact boolean value).
     `Client.keys client "KV13B" "KV13KEYS0"` returns `.ok preKeys` whose
     element set is exactly `{"alpha", "beta"}` (length 2, both present,
     neither `"gone"` nor `"purgedKey"` present): the same keys detector that
     later reads `[]` sees the live keys and omits both tombstone kinds.
     `Client.history client "KV13B" "alpha" "KV13HIST0"` returns `.ok [first,
     second]` (length 2) with `first.streamSeq == alpha1Ack.seq`,
     `first.subject == Key.subject "KV13B" "alpha"`, `first.payload ==
     alphaFirstPayload`, `first.kind == .put`; and `second.streamSeq ==
     alpha2Ack.seq`, `second.subject == Key.subject "KV13B" "alpha"`,
     `second.payload == alphaSecondPayload`, `second.kind == .put`: the same
     history detector that later reads `[]` returns both retained puts before
     the purge. `Client.get client "KV13B" "alpha"` returns `.ok alphaStored`
     with `alphaStored.subject == Key.subject "KV13B" "alpha"`,
     `alphaStored.seq.toNat == alpha2Ack.seq`, and `alphaStored.data ==
     alphaSecondPayload` byte-for-byte. `Client.get client "KV13B" "gone"`
     returns `.error (.missing (.deleted goneMarker))` (never `.ok` and never
     `.missing (.noMessage _)`) with `goneMarker.seq.toNat ==
     goneDeleteAck.seq`, `goneMarker.subject == Key.subject "KV13B" "gone"`,
     and `goneMarker.data == ByteArray.empty`. `Client.get client "KV13B"
     "purgedKey"` returns `.error (.missing (.deleted purgedMarker))` (never
     `.ok` and never `.missing (.noMessage _)`) with `purgedMarker.seq.toNat ==
     purgedKeyPurgeAck.seq`, `purgedMarker.subject == Key.subject "KV13B"
     "purgedKey"`, and `purgedMarker.data == ByteArray.empty`. These two
     `.deleted` readings are the affirmative controls proving both tombstone
     kinds are stored before the purge and that the same `Client.get` detector
     classifies a retained marker as `Missing.deleted`.

  3. **Bucket purge returns the observed stored-message count.**
     `Client.purgeBucket client "KV13B"` returns `.ok purged` with `purged ==
     preInfo.stream.state.messages` — the stored count observed on the same
     bucket immediately before the purge — and `purged > 0`. A reply that
     reports `success: false`, a server error, a malformed body or a
     transport/request failure is not `.ok` and fails this relation.

  4. **Post-purge stream, configuration and consumer preservation.** `postInfo`
     (`Client.bucketInfo client "KV13B"`, read before `stopWatch`) is `.ok
     postInfo` with `postInfo.stream.config == preInfo.stream.config`
     (structural equality of the whole decoded configuration, covering `name`,
     `subjects`, `retention`, `storage`, `max_msgs_per_subject`, `max_age`,
     `discard` and the remaining decoded members), and explicitly
     `postInfo.stream.config.name == "KV_KV13B"`,
     `postInfo.stream.config.subjects == #["$KV.KV13B.>"]`,
     `postInfo.stream.config.max_msgs_per_subject == 4`,
     `postInfo.stream.config.max_age == 0`, `postInfo.stream.config.storage ==
     .file`; with `postInfo.stream.state.messages == 0` and
     `postInfo.subjects == #[]` (empty per-subject breakdown). The stream
     therefore exists with its configuration after the purge, and its stored
     messages are zero. `postInfo.stream.state.consumer_count ==
     preInfo.stream.state.consumer_count` and both equal `1` while `KV13WATCH`
     is the only consumer: the purge preserved the stream's consumer. The raw
     `STREAM.INFO` `config` object observed after the purge is structurally
     equal to the pre-purge raw object, and its `"allow_rollup_hdrs"` member is
     still `Json.bool true` (present with that exact boolean value), so the
     purge changed no configuration member, including the unmodeled rollup
     setting. `Client.stopWatch client watchHandle` returns `.ok ()`: the
     consumer that existed before the purge still existed afterward and its
     delete was confirmed by the server.

  5. **Post-purge reads: empty keys/history and `Missing.noMessage` for every
     key, markers erased.** `Client.keys client "KV13B" "KV13KEYS1"` returns
     `.ok []` (empty list). `Client.history client "KV13B" "alpha"
     "KV13HIST1"` returns `.ok []` (empty list). `Client.get client "KV13B"
     "alpha"` returns `.error (.missing (.noMessage alphaMissing))` with
     `alphaMissing.code == 404` and `alphaMissing.err_code == some 10037`; not
     `.ok` and not `.missing (.deleted _)`. `Client.get client "KV13B" "gone"`
     returns `.error (.missing (.noMessage goneMissing))` with
     `goneMissing.code == 404` and `goneMissing.err_code == some 10037`; not
     `.ok`, and specifically not `.missing (.deleted _)`, unlike its pre-purge
     `.deleted` reading in relation 2. `Client.get client "KV13B" "purgedKey"`
     returns `.error (.missing (.noMessage purgedMissing))` with
     `purgedMissing.code == 404` and `purgedMissing.err_code == some 10037`;
     not `.ok`, and specifically not `.missing (.deleted _)`, unlike its
     pre-purge `.deleted` reading in relation 2. The `noMessage` constructor
     and the `404`/`10037` error fields are bound together on each reading; the
     `.deleted` controls above establish that the same detector reports markers
     as `.deleted`, so `.noMessage` here proves the delete and key-purge
     markers were erased by the bucket purge and leave no per-key tombstone
     behind.

  6. **A later put works with a new sequence.** `Client.put client "KV13B"
     "alpha" alphaAfterPayload` returns `.ok afterAck` with `afterAck.stream ==
     "KV_KV13B"` and `afterAck.seq > purgedKeyPurgeAck.seq` (the stream
     sequence continues past the purge rather than reusing a pre-purge
     sequence). The following `Client.get client "KV13B" "alpha"` returns `.ok
     afterStored` with `afterStored.subject == Key.subject "KV13B" "alpha"`,
     `afterStored.seq.toNat == afterAck.seq`, and `afterStored.data ==
     alphaAfterPayload` byte-for-byte.

  7. **Fake-host: the success exchange carries the exact subject, filter body,
     deadline and no headers.** Over a capturing `Client.Host String` with
     `timeoutMs := 1234` whose `request` records each `Client.Exchange` and
     answers `.ok (Nats.RequestResult.ok msg)` with a `Nats.Msg` carrying
     `{"type":"io.nats.jetstream.api.v1.stream_purge_response","success":true,
     "purged":4}`, `Client.purgeBucket client "orders"` returns `.ok 4`, and
     the captured list is exactly one exchange with: `exchange.subject ==
     "$JS.API.STREAM.PURGE.KV_orders"`; `exchange.timeoutMs == 1234`;
     `exchange.headers == none`; `String.fromUTF8? exchange.payload == some
     "{\"filter\":\"$KV.orders.>\"}"`, and the payload parsed as JSON has
     member `"filter"` equal to `Json.str "$KV.orders.>"`. The exchange subject
     and body are the explicit wire strings for the called bucket `"orders"`,
     not values computed by calling the request builder inside the assertion.

  8. **Fake-host: `notPurged`, `apiError` and `malformed` stay distinct typed
     outcomes, one exchange each.** A `Client.Host String` answering the one
     exchange with `{"type":"io.nats.jetstream.api.v1.stream_purge_response",
     "success":false,"purged":2}`: `Client.purgeBucket client "orders"` returns
     `.error (.notPurged 2 message)` where `message` contains `"success
     false"`; the host observed exactly 1 exchange. It is not `.ok` and not
     `.apiError`. A host answering with `{"type":"io.nats.jetstream.api.v1.
     stream_purge_response","error":{"code":404,"err_code":10059,
     "description":"stream not found"}}`: `Client.purgeBucket client "orders"`
     returns `.error (.apiError error)` with `error.code == 404`,
     `error.err_code == some 10059`, and `error.description == some "stream not
     found"`; exactly 1 exchange. It is not `.notPurged`. A host answering with
     the non-JSON text `"not json"`, and a host answering with
     `{"type":"io.nats.jetstream.api.v1.stream_delete_response","success":true,
     "purged":1}`, each make `Client.purgeBucket client "orders"` return
     `.error (.malformed message)` with exactly 1 exchange each; neither is
     `.ok` and neither is `.apiError`.

  9. **Fake-host: `request`, `transport` and invalid bucket names before any
     exchange.** A `Client.Host String` whose `request` answers `.error
     .timeout`: `Client.purgeBucket client "orders"` returns `.error (.request
     .timeout)` with exactly 1 exchange. A transport host whose `request`
     returns `.error "socket closed"`: `Client.purgeBucket client "orders"`
     returns `.error (.transport "socket closed")` with exactly 1 exchange.
     Over a counting `Client.Host String` (`request` increments an `IO.Ref Nat`
     and returns `.error "unexpected request"`; `pullBatch` returns `.error
     "unexpected pull"`), the two calls `Client.purgeBucket client
     "bad.bucket"` and `Client.purgeBucket client "bad bucket"` each return
     `.error (.invalidRequest message)` where `message` contains `"stream
     name"`, and the host's request count is `0` after both calls. A branch
     that exchanged would have returned `.transport` and a nonzero count, so
     zero exchanges is checked directly.

**Why:** A bucket purge is the third tombstone policy beside key delete and
key purge: it must erase every stored message under the bucket, including both
kinds of marker, without deleting the stream, its configuration or its
consumers, and it must report the count it removed. Binding that returned count
to the stored-message count observed immediately before the purge proves it is
the server's own purge of what the bucket actually held, not a guessed or
client-side number. The pre-purge `.deleted` readings and the post-purge
`Missing.noMessage` readings use the same `Client.get` detector on the same
keys, so the contrast proves the DELETE and PURGE markers were erased rather
than merely hidden, while the pre-purge `keys`/`history` readings show the same
detectors report live content before the purge and empty afterwards. Comparing
the whole raw config, the consumer count of one and the successful `stopWatch`
proves the purge left the stream, its unmodeled rollup setting and its
existing consumer intact, and a later put returning a strictly later sequence
and reading back byte-for-byte proves the bucket remains usable. The fake-host
branches bind the single public request's exact subject, filter body, deadline
and header absence, and keep `notPurged`, `apiError`, `malformed`, `request`,
`transport` and pre-exchange `invalidRequest` distinct, so a server refusal is
never reported as an empty successful purge.

## Fixture

`JetStreamKvKV13Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. The live part runs on one
`JetStreamKv.withClient` connection and creates `KV13B` (history 4, file
storage, default `allowMsgTtl`) through the public client, writes `alpha`
twice, `beta` once, `gone` once then deletes it, and `purgedKey` once then
purges it. It creates the `KV13WATCH` bucket watch at sequence 1, reads
`Client.bucketInfo`, captures the raw `STREAM.INFO` config through a second
direct LeanIn connection, reads the pre-purge `keys`/`history`/`get` controls,
calls `Client.purgeBucket`, reads the post-purge `bucketInfo` while the watch
still exists, captures the raw config again, stops the watch, reads the
post-purge `keys`/`history`/`get` controls, and finally puts and reads `alpha`
again. The expected subjects derive from `Key.subject "KV13B" <key>`; payloads
are compared byte-for-byte; the per-key counts and live key names are compared
as unordered sets; and raw configs are compared as structural `Json` values
with `allow_rollup_hdrs` equal to `Json.bool true`. No sleep or clock is used
as an assertion input.

The fake hosts are `Client.Host String` values whose pull callback answers an
error. The capturing host with `timeoutMs := 1234` answers a success envelope
and the driver binds the one exchange's exact subject, deadline, absent headers,
UTF-8 payload text and parsed `filter` member to the returned count. Scripted
single-reply hosts answer `success: false`, the error envelope, `"not json"` and
the wrong type, and the driver binds each typed outcome and exactly one
exchange. The timeout host answers `Nats.RequestResult.error .timeout`, the
transport host returns `.error "socket closed"`, and the counting host increments
an `IO.Ref Nat` for every exchange with the driver asserting zero exchanges
across the two invalid bucket names `"bad.bucket"` and `"bad bucket"`. Any unexpected
exchange on a fake host answers an error, so a branch that should not exchange
fails rather than passing. There is no fake broker for the live part and no
external network.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The
store directory and the broker are removed by the script's exit trap. The
`KV13` selector is present in the script's dispatch and the
`jetstream-kv-kv13-contract` executable target is present in
`lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV13

The scenario's purge count, marker erasure, stream/config/consumer preservation
and typed-outcome claims are scoped to `nats-server v2.15.3` as provided by the
flake's shell. A passing run prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
