## KV10 — A bucket's info reports its settings, per-subject counts and state, its update applies requested settings while refusing a storage change, and its delete removes the stream and its consumers

- **Actor:** a caller invoking the example's bucket-lifecycle route,
  `bash examples/jetstream-kv/scripts/test.sh KV10`, through the repository's
  dev shell.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV10` against the
  script-started, loopback-only JetStream broker; the route runs the KV10
  driver, the live assertions read only the driver's public
  `JetStreamKv.client` results and the raw `STREAM.INFO.config` object read by
  a separate direct LeanIn connection, and the deterministic branches run over
  `Client.Host String` fakes that perform no broker exchange.
- **Given:** a fresh bucket `KV10B` with `history := 4`, `maxAge := 0` and file
  storage; key `"alpha"` written twice and key `"beta"` written once through
  the public client; an active bucket watch named `"KV10WATCH"` after the
  update; a fake host for the invalid-input branches; a fake host for the
  settings-mismatch branch; a fake host for the subject-map branches; a
  pagination fake whose first filtered page reports two subject-count pairs
  with total 3 and limit 2 at offset 0, and whose second reports the third
  pair at offset 2; and an offset-mismatch fake whose one filtered info
  envelope reports response offset 1 for a request at offset 0, carrying one
  nonempty subject pair with total 3 and limit 2, and whose any second
  request is an error.
- **When:** the live scenario runs first. The caller creates the bucket, writes
  `"alpha"` twice and `"beta"` once, and reads `Client.bucketInfo` for
  `KV10B`. It captures the raw stream configuration through a separate direct
  LeanIn `STREAM.INFO` exchange, updates the bucket to history 2, a 600-second
  maximum age and file storage, reads `Client.bucketInfo` again, and captures
  the raw configuration again. Immediately before requesting memory storage it
  captures the raw configuration, reads `Client.bucketInfo` for `KV10B`, and
  reads the latest stored messages of `"alpha"` and `"beta"`. It requests
  memory storage on the same settings, captures the raw configuration a third
  time, reads the bucket info and both keys' latest stored messages again,
  purges `"alpha"`, creates the named watch, reads the bucket info while the
  watch exists, and deletes the bucket. It reads the deleted bucket's info, recreates the
  bucket, reads the recreated bucket's info, creates a watch under the same
  consumer name, and stops it. After the live scenario, the fake-host checks
  run: a create and an update with `history := 0`, a successful update
  envelope whose configuration reports `max_msgs_per_subject := 4` for a
  requested history of 3, three info envelopes whose `state.subjects` is
  absent, `null` and `{}`, two info envelopes whose breakdown is an array and
  whose count is a string, the two-page pagination fake, and the
  offset-mismatch fake. The pagination fake's request callback requires the
  bucket's `Key.subjectFilter` in the request body and serves offset 0 and
  then offset 2, rejecting any other offset or filter. The offset-mismatch
  fake requires the bucket's `Key.subjectFilter` and offset 0 in its one
  request, answers that request with response offset 1, and errors on any
  second request.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  KV10 property. Every live write, purge, watch create, watch stop, update and
  delete returns its success constructor. The created bucket's
  `BucketInfo.stream.config` reports the stream name `KV_KV10B`,
  `max_msgs_per_subject = 4`, `max_age = 0`, file storage and exactly
  `#["$KV.KV10B.>"]` as its configured subject filter; its
  `BucketInfo.stream.state` reports three messages, the final put's
  acknowledgement sequence as `last_seq`, and no consumer; and its
  `BucketInfo.subjects` is exactly the unordered pair set
  `{("$KV.KV10B.alpha", 2), ("$KV.KV10B.beta", 1)}` — same count, no missing
  pair, no unexpected pair. The successful update returns `.ok ()`; the
  updated bucket's configuration reports `max_msgs_per_subject = 2`,
  `max_age = 600000000000`, file storage and the same configured subject
  filter, while its state still reports three messages with the same
  `last_seq` and its `BucketInfo.subjects` is the same exact pair set. The raw
  configuration after the update is structurally equal to the raw
  configuration before it with only `max_msgs_per_subject`, `max_age` and
  `storage` replaced, and `allow_rollup_hdrs` is true. The memory-storage
  request returns `.apiError` with code 500, `err_code` 10052 and the
  description `stream configuration update can not change storage type`.
  Immediately before that request the driver captured the raw configuration,
  the bucket's `BucketInfo.stream.config` and `BucketInfo.stream.state`, its
  exact per-key pair set, and both keys' latest stored messages. After the
  refusal every one of those observations is re-read and is structurally equal
  to its before-image: the raw configuration object is identical, the bucket
  info's stream configuration and stream state are identical, the per-key pair
  set is the same exact set with no missing or unexpected pair, and both
  `"alpha"` and `"beta"` resolve to the same stored subject, sequence, payload
  bytes, headers and store time as immediately before the request, with
  alpha's payload the second put's bytes and beta's the put's bytes. The
  bucket and its retained contents were therefore not deleted and recreated.
  The purge succeeds, so the preserved rollup setting remains usable. The
  bucket info while the watch
  exists reports `consumer_count = 1`; the delete returns `.ok ()`; the
  deleted bucket's info returns `.apiError` with code 404 and `err_code`
  10059; the recreated bucket's info reports zero messages and
  `BucketInfo.subjects = #[]`; and the watch created under the deleted
  stream's consumer name returns `.ok handle` and its `stopWatch` returns
  `.ok ()`.

  In the fake-host branches, the history-zero create and update each return
  `.error (.invalidRequest _)` and leave the host's request count at zero, so
  no exchange was attempted. The settings-mismatch update returns
  `.error (.settingsMismatch expected observed)` with expected
  `{max_msgs_per_subject := 3, max_age := 0, storage := .file}` and observed
  `{max_msgs_per_subject := 4, max_age := 0, storage := .file}`. Each of the
  absent, `null` and empty-object `state.subjects` envelopes returns `.ok`
  with `BucketInfo.subjects = #[]`. The non-object breakdown and the
  non-integer count each return `.error (.malformed _)`. The two filtered
  pages accumulate into exactly the unordered pair set
  `{(Key.subject paginationBucket "page-a", 1),
  (Key.subject paginationBucket "page-b", 2),
  (Key.subject paginationBucket "page-c", 1)}`, with the same count, no missing
  pair and no unexpected pair, so all pages were requested and combined.
  The offset-mismatch envelope, which reports response offset 1 for a request
  at offset 0 while carrying one nonempty pair, total 3 and limit 2, returns
  `.error (.malformed _)`; the fake observes exactly one info request, so the
  mismatched response offset is refused before the page's counts are consumed
  or another page is requested. Every other exchange on a fake host answers an
  error, so a branch that should not exchange fails rather than passing.

**Why:** A caller that reads a bucket's info must learn what the bucket
actually holds, not only the stream settings it was created with: the shared
`StreamInfoResponse` carries the settings and the aggregate state, and the
filtered `state.subjects` pages accumulate one entry per stored key subject
with the messages held for it, which is the per-key fact a KV caller needs.
Because those counts arrive over more than one page, the accumulated set is
not an atomic snapshot of the whole bucket. The configured `$KV.<bucket>.>`
filter selects those pages and is a different fact from the counts it returns,
so it does not substitute for them. A page that reports a response offset other
than the one requested is not the page that was asked for, so its counts must
not be accumulated into a walk that asks the server for the next offset: the
reply is malformed rather than a page of the requested sequence. An update
must change exactly the requested settings on an existing stream and leave the
server's other members — notably the rollup setting a purge needs — intact, so
a caller can change history or age without breaking purges. A storage-type
change is not an update the server applies, so the server's exact refusal must
reach the caller as its own error and must leave the bucket in place rather
than being emulated by a delete-and-recreate. Configuration equality alone does
not establish that continuity, because a recreated bucket can carry the same
settings while having lost its state and contents; the refusal's before- and
after-images must therefore agree in the raw configuration, the aggregate
state, every per-key count and every retained key value. Deleting a
bucket must take its consumers with it, which is observable as a not-found
info afterwards and as the ability to recreate the bucket and reuse the
deleted consumer's name. A history of zero is an invalid request before any
exchange, and a confirmed update that silently reports other settings must not
be reported as success.

## Fixture

`JetStreamKvKV10Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. The live part runs on one
`JetStreamKv.withClient` connection and creates `KV10B` through the public
client, writes `"alpha"` twice and `"beta"` once, reads `Client.bucketInfo`
after the writes, updates with `Client.updateBucket`, reads the info again,
requests memory storage, purges `"alpha"`, creates the `KV10WATCH` bucket
watch, reads the info while it exists, deletes with `Client.deleteBucket`,
reads the deleted info, recreates, reads the recreated info, creates the watch
under the same consumer name and stops it. The raw configuration snapshots
come from a second direct LeanIn connection that issues the `STREAM.INFO`
request built by the shared request constructor and reads the reply's
`config` object; they never go through `Kv.Client.host`. The expected
per-subject pairs are the full subjects derived from the key grammar, not
literal subject strings, and they are compared as an unordered set of pairs:
same count, no missing pair, no unexpected pair. The raw configuration
comparison is structural JSON equality of the whole object, so the update may
change only the three requested members and the failed storage change must
leave the whole object unchanged. Immediately before the storage request the
driver captures that raw object, the bucket info's stream configuration and
state, its subject-count pairs, and both keys' stored messages, and after the
refusal it compares each re-read observation to its before-image:
`StreamConfig` and `StreamState` equality, the same unordered pair set, and the
same stored subject, sequence, payload bytes, headers and store time for each
key. The fake hosts are `Client.Host String`
values whose request callbacks answer from inline envelopes and whose pull
callbacks answer an error. The history-zero host counts requests and answers a
sentinel error; the mismatch host answers one info envelope and one update
envelope and checks each exchange's subject; the subject-map host answers one
info envelope per bucket name and an error for any other exchange; the
pagination host serves total 3 with limit 2 at offset 0 and then offset 2,
requiring the bucket's `Key.subjectFilter` in each request body and rejecting
any other offset or filter; and the offset-mismatch host serves one envelope
whose response offset is 1 for a request at offset 0, carrying one pair with
total 3 and limit 2, requires the bucket's `Key.subjectFilter` and offset 0 in
that request, and errors on a second request. The live info reads are filtered
to `$KV.KV10B.>` and paged by the same rule, so the written alpha and beta
subjects appear with their counts. There is no fake broker for the live part
and no external network. The scenario uses no
sleep and no clock: each live relation is bound to the broker's own reply or
to a write acknowledgment.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The
store directory and the broker are removed by the script's exit trap. The
`KV10` selector is present in the script's dispatch.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV10

The scenario's settings, subject counts, storage refusal and consumer claims
are scoped to `nats-server v2.15.3` as provided by the flake's shell. A passing
run prints one `PASS` line and exits `0`. A first failed relation prints
`FAIL` with the expected and observed values and exits `1`.
