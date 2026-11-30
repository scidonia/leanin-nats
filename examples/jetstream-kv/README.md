# JetStream KV

A key-value client over a real JetStream broker, and the three live scenarios
that state what its operations return.

A bucket is a stream `KV_<bucket>` over the subject filter `$KV.<bucket>.>`, with
each key one subject under that filter and the subject retaining up to the
bucket's history revisions. The example is two layers. `Nats/JetStream/Kv/Client.lean`
is the transport-neutral client: it sequences each operation as one JetStream
request/reply exchange and classifies the reply. `JetStreamKvSupport.lean` is that
host for the TCP transport: it supplies the exchange and owns the connection's
lifetime. The scenario drivers here run the adapter against a local broker that
`scripts/test.sh` starts.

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
  `KV-Operation: DEL` is missing with the tombstone as its reason. A missing
  stream (`404, 10059`), a bad request (`400, 10003`) and any other API failure
  keep their own cases, and a malformed reply, a transport failure or a request
  timeout, no-responders or closed outcome never becomes a missing key.
- **A bucket create sends the bucket's settings.** One
  `$JS.API.STREAM.CREATE.KV_<bucket>` request carries the stream name, the
  `$KV.<bucket>.>` filter, limits retention, the requested storage,
  `max_msgs_per_subject` from the bucket's history, the maximum age, `new`
  discard, and the server's `allow_rollup_hdrs` from the bucket's rollup
  setting.
- **Every operation is one bounded exchange.** There is no retry and no implicit
  read before a write, so compare-and-update's operand is the caller's revision
  alone. The deadline defaults to 5000 ms, is client configuration rather than a
  hidden constant, and is passed to the host unchanged; a transport timeout is
  never converted into a broker outcome.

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
removes the broker, its log and the store on exit. No argument runs KV1; `KV2`
and `KV3` select the other two, and a selector that names no scenario exits `2`.
From the repository root:

```bash
nix develop -c bash examples/jetstream-kv/scripts/test.sh        # KV1
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV2    # KV2
nix develop -c bash examples/jetstream-kv/scripts/test.sh KV3    # KV3
```

A passing run prints the broker's version and one `PASS` line and exits `0`; a
failed relation prints `FAIL` with the expected and observed values and exits
`1`, and a run also fails when the selected driver is absent, so an advertised
route cannot pass as a build-only success. The scenarios' broker claims are
scoped to `nats-server v2.15.3` as provided by the flake's shell.

## The three scenarios

| scenario | driver | what a passing run shows |
| --- | --- | --- |
| KV1, put/get/delete | `JetStreamKvKV1Contract.lean` | the created stream's returned settings match the requested bucket (`KV_KV1B`, `$KV.KV1B.>`, limits retention, file storage, a history of `3`, `new` discard); a put's acknowledgement sequence equals the stored message's sequence for the same subject and payload bytes; a never-written key is missing with `(404, 10037)`; delete returns the tombstone's publish acknowledgement, and the key then reads missing with that acknowledgement's sequence — after the same get returned the stored value before the delete |
| KV2, create-if-absent | `JetStreamKvKV2Contract.lean` | an oversized publish to a stream whose `max_msg_size` is `16` is a generic API error with `(400, 10054)`, not a conflict; a first create-if-absent succeeds and its value is read back with the acknowledgement's sequence; a second create-if-absent on the same key is the typed conflict with `(400, 10071)` and the description `wrong last sequence: <first sequence>`, and the first value is still stored |
| KV3, stale compare-and-update | `JetStreamKvKV3Contract.lean` | a create returns revision `r1`, an update using `r1` returns `r2` with `r2 > r1`, and a compare-and-update using the now-stale `r1` is the typed conflict with `(400, 10071)`; the final get still returns `r2` and the update's payload bytes |

## See also

- `Nats/JetStream/Kv/Client.lean` for the host record, the six operations and
  their typed outcomes.
- `Nats/JetStream/Kv.lean`, `Nats/JetStream/Kv/Bucket.lean` and
  `Nats/JetStream/Kv/Key.lean` for the bucket settings, the subject mapping and
  the headers a mutation carries.
- `Nats/JetStream/Get.lean` and `Nats/JetStream/Ack.lean` for the stored-message
  and publish-acknowledgement models the client decodes.
- `tests/` for the three contract documents this example states, and
  `JetStreamKvSupport.lean` for the TCP host and its `withClient` connection
  helper.
