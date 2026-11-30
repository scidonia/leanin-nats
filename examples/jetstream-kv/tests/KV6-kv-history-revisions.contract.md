## KV6 — History returns a key's retained put revisions and its delete marker, once each and in broker order

- **Actor:** a caller using the public `JetStreamKv.client` through the KV6
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `put`, `delete`, and
  `history` results against the loopback JetStream broker; the scenario writes
  through the public client and calls the public bounded history operation.
- **Given:** a `BucketConfig` with `name := "KV6B"`, `history := 4`, and
  `storage := .file`; key `"alpha"`; the ephemeral history consumer
  `"KV6HIST"`; no caller start sequence (history uses the consumer's
  `deliver_policy: all`); first payload `"KV6 revision one bytes".toUTF8`;
  second payload `"KV6 revision two bytes".toUTF8`. The writes are quiescent
  before the history read.
- **When:** the caller creates the bucket, puts the first payload under
  `alpha`, puts the second payload under `alpha`, deletes `alpha`, then reads
  the key's history.
- **Then:** history returns exactly three entries in broker order. The first
  has `streamSeq == firstAck.seq`, `subject == Key.subject "KV6B" "alpha"`,
  the first submitted payload bytes, and `kind == .put`. The second has
  `streamSeq == secondAck.seq`, the same subject, the second submitted payload
  bytes, and `kind == .put`. The third has `streamSeq == deleteAck.seq`, the
  same subject, the submitted `ByteArray.empty` bytes, and `kind == .delete`.
  The assertion compares the parsed list's cardinality and order as well as
  each entry's relations, so a repeated, reordered or missing revision fails
  the scenario.

**Why:** History must return the key's stored revisions and its delete
marker, each once and in the stream's order, bound to the writes that produced
them rather than to sequence-token presence.

## Fixture

`JetStreamKvKV6Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds the bucket configuration from
`"KV6B"`, a history of `4` and file storage, two distinct payloads, and the
ephemeral consumer name `"KV6HIST"`, and obtains the public client from
`JetStreamKv.withClient`, which connects to `127.0.0.1:<port>` and closes the
connection however the run ends. The key subject is
`Key.subject bucketName "alpha"`, and each expected entry's stream sequence is
that operation's own publish acknowledgement `seq`, so no fixture retypes a
sequence the broker chose. The driver parses the typed constructors and
compares their structured fields — the list's length and each entry's
`streamSeq`, `subject`, `payload` bytes and `kind` — rather than searching
printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV6

The scenario's stream, consumer and history claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
