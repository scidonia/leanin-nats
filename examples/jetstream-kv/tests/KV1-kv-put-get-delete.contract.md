# KV1: A key put through the KV client round-trips with its acknowledgement's sequence, and a never-written and a deleted key both read as missing

- **Actor:** a caller using the public `JetStreamKv.client` through the KV1
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `put`, `get`, and `delete`
  results against the loopback JetStream broker; assertions inspect returned
  typed outcomes and structured response fields.
- **Given:** a `BucketConfig` with `name := "KV1B"`, `history := 3`, and
  `storage := .file`; key `alpha`'s bucket is created. The submitted
  `ByteArray` is `"KV1 value bytes: 7 × 3 = 21 — ✓".toUTF8`. `alpha` is
  initially unwritten, as is `beta`.
- **When:** the caller calls `createBucket`, puts the payload under `alpha`,
  gets `alpha`, gets never-written `beta`, deletes `alpha`, then gets `alpha`
  again, in that order using the same public client.
- **Then:** the create result is successful and its returned
  `StreamCreateResponse.config` has `name == "KV_KV1B"` (the stream name for
  requested bucket `"KV1B"`), `subjects == #["$KV.KV1B.>"]` (the subject
  filter for that bucket), `retention == .limits`, `storage == .file`,
  `max_msgs_per_subject == Int.ofNat config.history` with the fixture's
  requested history of `3`, and `discard == .new`. The put result is
  `.ok ack`; the following get is `.ok stored`, with
  `stored.subject == "$KV.KV1B.alpha"` for the submitted bucket/key,
  `stored.seq == ack.seq` for that put's acknowledgement, and
  `stored.data == payload` byte-for-byte for that same submitted payload.
  Getting never-written `"beta"` returns `.error (.missing (.noMessage e))`,
  with that returned error's `e.code == 404` and `e.err_code == some 10037`.
  Delete returns `.ok deleteAck`, with `deleteAck.stream == "KV_KV1B"`; the
  subsequent get of `"alpha"` returns `.error (.missing (.deleted deleted))`,
  with `deleted.seq == deleteAck.seq` for that delete's tombstone
  acknowledgement. The pre-delete `.ok stored` read is the affirmative control
  for the same `get` detector: the run observes it return the stored value
  before asserting that it reports both never-written and deleted states as
  missing.

**Why:** This covers the bucket's returned settings, byte-preserving
round-trip, and delete acknowledgement, and distinguishes an absent key from a
tombstone while proving the get detector recognizes an ordinary stored value
in the same run.

## Fixture

`JetStreamKvKV1Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds one `BucketConfig`
(`name := "KV1B"`, `history := 3`, `storage := .file`) and one payload, and
obtains the public client from `JetStreamKv.withClient`, which connects to
`127.0.0.1:<port>` and closes the connection however the run ends. The
expected stream settings are derived from the same `BucketConfig` through
`BucketConfig.streamConfig`, so a fixture value cannot disagree with the
mapping the client publishes. The driver compares the parsed typed
constructors and their structured fields — the created stream's settings, the
stored message's `subject`, `seq` and `data` bytes, the delete
acknowledgement's `stream` and `seq`, and the missing reason with its
`ApiError` — rather than searching printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process, and every
broker-behavior claim above is scoped to the version reported under
**Running**.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV1

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the stream and get-response claims are scoped to that observed
server version. A passing run prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
