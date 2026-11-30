## KV4 — A bucket watch started at stream sequence 1 returns the put, delete and purge entries in broker order

- **Actor:** a caller using the public `JetStreamKv.client` through the KV4
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `watch`, `put`, `delete`,
  `purge`, `watchNext`, and `stopWatch` results against the loopback JetStream
  broker; the watch is created through the public client before any publish,
  and the assertions read only its public results.
- **Given:** a `BucketConfig` with `name := "KV4B"`, `history := 4`, and
  `storage := .file`; key `alpha`; the watch consumer `"KV4WATCH"`; the
  `Watch.Target.bucket` target; start sequence `1`. The fresh bucket's stream
  has no earlier publishes, so a watch at sequence `1` covers the operations
  this run submits. The submitted put payload is
  `"KV4 put payload".toUTF8`.
- **When:** the caller creates the bucket, creates the bucket-target watch at
  sequence `1`, puts the payload under `alpha`, deletes `alpha`, and purges
  `alpha` in that order — pulling once with `watchNext` after each
  acknowledgement — and finally stops the watch.
- **Then:** the first `watchNext` result is one delivered entry whose
  `streamSeq == putAck.seq` for the put acknowledgement, whose
  `subject == Key.subject "KV4B" "alpha"`, whose `payload` bytes equal the
  submitted put payload, and whose `kind == .put`. The second delivered entry
  binds `streamSeq == deleteAck.seq`, the same key subject, the submitted
  `ByteArray.empty` bytes, and `kind == .delete`. The third binds
  `streamSeq == purgeAck.seq`, the same key subject, the submitted
  `ByteArray.empty` bytes, and `kind == .purge`. `stopWatch` returns `.ok ()`.
  The three entries are read in that broker order, so neither the operation
  kinds nor their order is inferred from printed output.

**Why:** This covers the bucket-wide watch's delivery of every operation kind
from a caller-chosen start sequence, binding each entry to the acknowledgement
of the operation that produced it rather than only to its token.

## Fixture

`JetStreamKvKV4Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds the bucket configuration from
`"KV4B"`, a history of `4` and file storage, and one put payload, and obtains
the public client from `JetStreamKv.withClient`, which connects to
`127.0.0.1:<port>` and closes the connection however the run ends. The key
subject is `Key.subject bucketName "alpha"`, the target is
`Watch.Target.bucket`, and the expected stream sequence of each entry is the
`seq` of that operation's own publish acknowledgement, so no fixture retypes a
sequence the broker chose. The driver parses the typed constructors and
compares their structured fields — each entry's `streamSeq`, `subject`,
`payload` bytes and `kind` — rather than searching printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV4

The scenario's stream, consumer and delivery claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
