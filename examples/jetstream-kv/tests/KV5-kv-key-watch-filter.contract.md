## KV5 — A key watch starts at the caller's sequence and returns alpha's post-watch put, not a beta-only publish

- **Actor:** a caller using the public `JetStreamKv.client` through the KV5
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `watch`, `put`, and
  `watchNext` results against the loopback JetStream broker; the writes and
  the watch are initiated through the public client.
- **Given:** a `BucketConfig` with `name := "KV5B"`, `history := 3`, and
  `storage := .file`; the watched key `"alpha"`; the excluded key `"beta"`;
  the watch consumer `"KV5WATCH"`; the `Watch.Target.key "alpha"` target;
  the declared start sequence `2`; an earlier alpha value
  `"KV5 pre-watch alpha payload".toUTF8` already written under `alpha` before
  the watch is created; the selected alpha payload
  `"KV5 alpha payload".toUTF8`; beta payload
  `"KV5 beta payload".toUTF8`.
- **When:** the caller creates the bucket, puts the pre-watch alpha value,
  creates the key-target watch at start sequence `2`, puts the selected alpha
  value, pulls once and verifies that entry, puts beta, then pulls once more
  from the same watch.
- **Then:** the first `watchNext` result is the selected post-watch alpha put,
  not the pre-watch entry: `entry.streamSeq == selectedAck.seq` for the
  selected put's acknowledgement; `selectedAck.seq == startSequence` (`2`);
  `entry.streamSeq != preWatchAck.seq` for the pre-watch put's acknowledgement
  (sequence `1` on the fresh stream); `entry.subject == Key.subject "KV5B"
  "alpha"`; `entry.payload` byte-for-byte equals the selected alpha payload
  and differs from the pre-watch payload; and `entry.kind == .put`. After the
  beta-only publish, the same watch's next `watchNext` returns `none` within
  its bounded wait, because the consumer filters one key's subject. The
  selected alpha entry is the affirmative control for the same delivery
  detector whose absence the beta assertion states, and the absence is the
  client's public `none` result rather than a raw status payload.

**Why:** A key watch must start where the caller asked and must not deliver
another key's update. The sequence bindings show the first delivered event is
the selected write after the watch was created, not the earlier value before
it, and the affirmative control shows the same detector delivering the watched
key, so the later absence assertion is about the filter rather than about a
pull that never works.

## Fixture

`JetStreamKvKV5Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds the bucket configuration from
`"KV5B"`, a history of `3` and file storage, three distinct payloads (the
pre-watch value, the selected value, and beta's), and the key target
`Watch.Target.key "alpha"`, and obtains the public client from
`JetStreamKv.withClient`, which connects to `127.0.0.1:<port>` and closes the
connection however the run ends. The watched subject is
`Key.subject bucketName "alpha"`; the expected entry's stream sequence is the
selected put acknowledgement's `seq`, and the pre-watch put's acknowledgement
supplies the sequence the entry must differ from, so no fixture retypes a
sequence the broker chose. The declared start sequence `2` is the scenario's
request to the public watch, and the driver asserts that the selected
acknowledgement carries it. The driver parses the typed constructors and
compares their structured fields — the entry's `streamSeq`, `subject`,
`payload` bytes and `kind`, the selected acknowledgement's `seq`, and the
`Option` result's `none` absence — rather than searching printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV5

The scenario's stream, consumer and delivery claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
