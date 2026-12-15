# JetStream KV

A key-value client over a real JetStream broker, and the ten live scenarios
that state what its public operations return.

A bucket is a stream `KV_<bucket>` over the subject filter `$KV.<bucket>.>`, with
each key one subject under that filter and the subject retaining up to the
bucket's history revisions.

The example is two layers. `Nats/JetStream/Kv/Client.lean`
is the transport-neutral client: each write, read, bucket create, bucket delete
and consumer administration request is one JetStream request/reply exchange
whose reply the client classifies. `bucketInfo` uses filtered, offset-paged
`STREAM.INFO` requests to collect per-subject counts, and `updateBucket` reads
the current stream configuration then sends it back with only the requested
history, maximum age and storage members replaced. History and key enumeration
use an initial `num_pending` count and one no-wait, single-message pull per
retained message; a watch makes one bounded single-message pull per
`watchNext`. `JetStreamKvSupport.lean` is that host for the LeanIn transport: it supplies the
exchange and the pull, and owns the connection's lifetime. The scenario drivers
here run the adapter against a local broker that `scripts/test.sh` starts.

## What the example shows

- **A write is decided by the publish acknowledgement.** A put is one publish to
  the key's `$KV.<bucket>.<key>` subject with a reply and no expected-sequence
  header, so the latest write wins. Create-if-absent carries
  `Nats-Expected-Last-Subject-Sequence: 0`, compare-and-update carries the
  revision the caller supplies, and delete carries `KV-Operation: DEL` with an
  empty payload. The acknowledgement on the reply holds the stored sequence.
- **A conflict is one exact API error.** Only `code 400` with
  `err_code 10071` is the typed conflict, and it keeps the whole `ApiError`. Any
  other server refusal stays a generic API error with its own fields — including
  a `400` under another `err_code` — so a conflict is never inferred from a
  description or from one field alone.
- **A read is one stream-message get.** The request is
  `$JS.API.STREAM.MSG.GET.KV_<bucket>` with `last_by_subj` set to the key's
  subject. A success is the decoded stored message with its subject, sequence
  and payload bytes. The server's `(404, 10037)` answer is missing with no
  message; a stored message whose parsed header block carries
  `KV-Operation: DEL` or `KV-Operation: PURGE` is missing with the tombstone as
  its reason (`Missing.deleted`), so a purge marker is never returned as a
  value. A missing stream (`404, 10059`), a bad request (`400, 10003`) and any
  other API failure keep their own cases, and a malformed reply, a transport
  failure or a request timeout, no-responders or closed outcome never becomes
  a missing key.
- **A purge removes the key's older revisions.** Purge is one publish to the
  key's subject carrying `KV-Operation: PURGE` and `Nats-Rollup: sub` with an
  empty payload, so the rollup leaves only the purge marker under the key. A
  later get reports that marker as missing with `Missing.deleted`, the same
  tombstone absence a delete produces, and a history read lists it as the key's
  sole remaining revision with kind `.purge`.
- **History is a bounded pull snapshot.** `history` creates the caller-named
  ephemeral pull consumer filtered to the key with `deliver_policy: all`, reads
  the consumer's `num_pending`, and makes exactly that many no-wait
  single-message pulls. The entries are the key's retained revisions in broker
  delivery order, each typed by its stored `KV-Operation` header, and the
  consumer is deleted after the read.
- **A watch starts at a caller-chosen stream sequence.** `watch` creates the
  caller-named ephemeral pull consumer for one key's subject or the bucket's
  `$KV.<bucket>.>` filter with `deliver_policy: by_start_sequence`, and
  `watchNext` performs one bounded pull. Each entry's `streamSeq` is the
  delivered message's acknowledgement-subject stream sequence and its kind is
  the stored `KV-Operation` header, so put, delete and purge stay
  distinguishable; a broker 408 wait expiry is `none`, and `stopWatch` deletes
  the consumer.
- **A bucket create sends the bucket's settings.** One
  `$JS.API.STREAM.CREATE.KV_<bucket>` request carries the stream name, the
  `$KV.<bucket>.>` filter, limits retention, the requested storage,
  `max_msgs_per_subject` from the bucket's history, the maximum age, `new`
  discard, and the server's `allow_rollup_hdrs` from the bucket's rollup
  setting. History must be at least one; a zero-history request is rejected
  before an exchange.
- **Keys enumerates live names from a bounded message read.** `keys` creates a
  caller-named ephemeral consumer filtered to `$KV.<bucket>.>`, reads its
  initial `num_pending`, and pulls up to that many retained messages. It folds
  delivered operations by key suffix and returns a name only when the latest
  delivered operation is a put: delete and purge markers leave a key out, and
  a later put makes it live again. Dotted suffixes are preserved and result
  order is unspecified. This is not an atomic snapshot; concurrent writes and
  per-subject retention eviction can change what is delivered.
- **Bucket info includes actual per-subject counts.** `bucketInfo` returns the
  first typed stream-info response and counts from `state.subjects` across
  filtered, offset-paged `$KV.<bucket>.>` info requests. The configured subject
  filter is not a substitute for the stored per-key counts. Since pages are
  separate exchanges, the result is not an atomic snapshot under concurrent
  writes, deletes or retention.
- **Bucket updates preserve settings the caller did not request.**
  `updateBucket` sends the current full stream configuration with only history,
  maximum age and storage replaced, then checks that the response reports those
  settings. On `nats-server v2.15.3`, storage-policy changes are refused by the
  server and are not supported; the typed API error is preserved and the
  configuration is left unchanged rather than recreated, with the stream's
  message count, last sequence, per-key counts and retained values reported
  unchanged after the refusal.
- **Deleting a bucket deletes its stream and consumers.** `deleteBucket`
  returns a typed result; after success the bucket's info is a not-found API
  error, and a recreated bucket can use the deleted consumer's name again.
- **Every exchange is bounded.** A single-exchange operation is exactly one
  host request/reply call. History and key enumeration use the initial
  `num_pending` count and one no-wait, single-message pull per retained message;
  a watch performs one bounded pull per `watchNext`. `bucketInfo` makes one
  bounded filtered info request per page until the reported total is covered.
  There is no retry and no implicit read before a write beyond `updateBucket`'s
  documented configuration read, so compare-and-update's operand is the
  caller's revision alone. The deadline defaults to 5000 ms, is
  client configuration rather than a hidden constant, and is passed to the
  host unchanged; a transport timeout is never converted into a broker outcome.

## The bucket and the key

The stream name and the key subject come from the modeled mapping, not from
string assembly at the call site: `BucketConfig.streamName` names the stream
`KV_<bucket>`, `Key.subject?` names the key's `$KV.<bucket>.<key>` subject, and
a get asks for that subject as `last_by_subj`. `createBucket` returns the
broker's decoded stream-create response, so a caller reads the settings the
server actually stored; every mutation returns its publish acknowledgement, and
a get returns the stored message.

## Running it

`scripts/test.sh` runs one scenario without a broker of your own. It builds the
package, starts `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` on a
kernel-chosen loopback port, runs the selected driver with that port, and
removes the broker, its log and the store on exit. No argument runs KV1;
`KV2` through `KV10` select the other nine, and a selector that names no
scenario exits `2`. From the repository root:

```bash
nix develop -c bash examples/jetstream-kv/scripts/test.sh        # KV1
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV2    # KV2
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV3    # KV3
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV4    # KV4
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV5    # KV5
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV6    # KV6
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV7    # KV7
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV8    # KV8
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV9    # KV9
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV10   # KV10
```

A passing run prints the broker's version and one `PASS` line and exits
`0`; KV8 also prints one line for each bucket entry as the reader receives it,
in stream order through the sentinel. A failed relation prints `FAIL` with
the expected and observed values and exits `1`, and a run also fails when
the selected driver is absent, so an advertised route cannot pass as a
build-only success. The scenarios' broker claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell.

## The ten scenarios

| scenario | driver | what a passing run shows |
| --- | --- | --- |
| KV1, put/get/delete | `JetStreamKvKV1Contract.lean` | the created stream's returned settings match the requested bucket (`KV_KV1B`, `$KV.KV1B.>`, limits retention, file storage, a history of `3`, `new` discard); a put's acknowledgement sequence equals the stored message's sequence for the same subject and payload bytes; a never-written key is missing with `(404, 10037)`; delete returns the tombstone's publish acknowledgement, and the key then reads missing with that acknowledgement's sequence — after the same get returned the stored value before the delete |
| KV2, create-if-absent | `JetStreamKvKV2Contract.lean` | an oversized publish to a stream whose `max_msg_size` is `16` is a generic API error with `(400, 10054)`, not a conflict; a first create-if-absent succeeds and its value is read back with the acknowledgement's sequence; a second create-if-absent on the same key is the typed conflict with `(400, 10071)` and the description `wrong last sequence: <first sequence>`, and the first value is still stored |
| KV3, stale compare-and-update | `JetStreamKvKV3Contract.lean` | a create returns revision `r1`, an update using `r1` returns `r2` with `r2 > r1`, and a compare-and-update using the now-stale `r1` is the typed conflict with `(400, 10071)`; the final get still returns `r2` and the update's payload bytes |
| KV4, bucket watch order | `JetStreamKvKV4Contract.lean` | a bucket-target watch created before any publish at sequence `1` returns the put, delete and purge entries in broker order, each entry's `streamSeq` equal to its operation's acknowledgement sequence with the key subject, the submitted payload bytes and kind `.put`, `.delete` or `.purge`; `stopWatch` succeeds |
| KV5, key watch filter | `JetStreamKvKV5Contract.lean` | a key-target watch created at start sequence `2` after an earlier alpha put at sequence `1` delivers the later alpha put: its `streamSeq` equals that put's acknowledgement sequence and the requested `2`, and differs from the pre-watch put's sequence, with alpha's key subject, the submitted payload bytes and kind `.put`; after a beta-only publish the same watch's next `watchNext` returns `none` within its bounded wait, so another key's update is not delivered |
| KV6, history revisions | `JetStreamKvKV6Contract.lean` | history returns exactly three entries in broker order — alpha's two put revisions and its delete marker — each `streamSeq` equal to its write's acknowledgement sequence, with the key subject, the submitted payload bytes and the matching kind |
| KV7, purge history | `JetStreamKvKV7Contract.lean` | before the purge, history returns both put revisions in order and `get` returns the second revision as a value; after purge the same history route returns exactly the purge marker, whose `streamSeq` equals the purge acknowledgement's sequence, with an empty payload and kind `.purge`, so the older revisions are gone and the marker remains, and the post-purge `get` reports that marker as missing with `Missing.deleted`, never as a value |
| KV8, bucket and key watches | `JetStreamKvKV8Contract.lean` | a bucket watch and a watch for `selected` start at stream sequence `1` before a second LeanIn connection writes; the six bucket entries (alpha put, delete, purge, selected put, other put, sentinel put) are printed and checked in writer order, each bound to its own acknowledgement sequence, subject, payload and kind; the bucket loop ends on the sentinel, the key watch delivers its selected put then returns `none` after another key's publish, and both watches and connections close |
| KV9, live bucket keys | `JetStreamKvKV9Contract.lean` | the same keys `gone` and `purged` are returned before their delete and purge markers and omitted after them; a later put restores a key, dotted suffixes are preserved, and the ephemeral consumer can be reused after cleanup |
| KV10, bucket lifecycle | `JetStreamKvKV10Contract.lean` | filtered paged bucket info reports settings, aggregate state and exact per-key counts; history and maximum age update while other raw config is preserved; storage changes are refused by `nats-server v2.15.3` and leave the config and stored state (message count, last sequence, per-key counts and values) unchanged; purge, consumer deletion, bucket recreation and same-name consumer reuse succeed |

## See also

- `Nats/JetStream/Kv/Client.lean` for the host record, public operations and
  their typed outcomes.
- `Nats/JetStream/Kv.lean`, `Nats/JetStream/Kv/Bucket.lean` and
  `Nats/JetStream/Kv/Key.lean` for the bucket settings, the subject mapping and
  the headers a mutation carries.
- `Nats/JetStream/Get.lean` and `Nats/JetStream/Ack.lean` for the stored-message
  and publish-acknowledgement models the client decodes.
- `tests/` for the contract documents behind the ten scenarios, and
  `JetStreamKvSupport.lean` for the LeanIn host and its `withClient` connection
  helper.
