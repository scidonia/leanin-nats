## KV7 — Purge removes a key's old revisions and history retains only the acknowledged purge marker

- **Actor:** a caller using the public `JetStreamKv.client` through the KV7
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `put`, `history`, `purge`,
  and `get` results against the loopback JetStream broker; both history reads,
  the purge, and the post-purge get are invoked through the public client.
- **Given:** a `BucketConfig` with `name := "KV7B"`, `history := 4`, and
  `storage := .file`; key `"alpha"`; the ephemeral history consumer
  `"KV7HIST"`; no caller start sequence (history uses the consumer's
  `deliver_policy: all`); payloads `"KV7 revision one bytes".toUTF8` and
  `"KV7 revision two bytes".toUTF8`; the purge's submitted `ByteArray.empty`.
- **When:** the caller creates the bucket, puts both revisions under `alpha`,
  reads and verifies the history, gets `alpha`, purges `alpha`, reads and
  verifies the history again, then gets `alpha` through the same public client.
- **Then:** before the purge, history is the affirmative control and returns
  exactly two entries in order: the first with `streamSeq == firstAck.seq`,
  `subject == Key.subject "KV7B" "alpha"`, the first submitted payload bytes
  and `kind == .put`; the second with `streamSeq == secondAck.seq`, the same
  subject, the second submitted payload bytes and `kind == .put`. Before the
  purge, the public get is the second affirmative control and returns
  `.ok stored`: `stored.seq.toNat == secondAck.seq`, `stored.subject ==
  Key.subject "KV7B" "alpha"`, and `stored.data` byte-for-byte equal to the
  second submitted payload. The purge returns `.ok purgeAck`. After it,
  history returns exactly one entry: its `streamSeq == purgeAck.seq`, its
  subject is the same key subject, its payload bytes equal the purged
  `ByteArray.empty`, and its `kind == .purge`. The singleton list proves both
  that the marker is retained and that the two control revisions are gone. The
  post-purge get then returns `.error (.missing (.deleted marker))`, never
  `.ok marker`: the typed marker's `seq.toNat == purgeAck.seq`, its `subject
  == Key.subject "KV7B" "alpha"`, and its `data` bytes equal the purge's
  submitted `ByteArray.empty`. The history and get assertions bind the parsed
  constructors and their structured fields, so a token-preserving near-miss
  never satisfies them.

**Why:** Purge must remove a key's earlier revisions while keeping the
broker's purge marker visible to history as the key's sole remaining revision,
bound to the purge's own acknowledgement; the pre-purge get shows the same
public get returning the ordinary value, so the later typed absence is about
the purge marker and not about a get that never returns anything; a get of
that marker is not a value and reports the existing `Missing.deleted` absence.

## Fixture

`JetStreamKvKV7Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds the bucket configuration from
`"KV7B"`, a history of `4` and file storage, two distinct revision payloads,
the purge's `ByteArray.empty`, and the ephemeral consumer name `"KV7HIST"` —
reused across the two reads because a successful history read deletes its
consumer — and obtains the public client from `JetStreamKv.withClient`, which
connects to `127.0.0.1:<port>` and closes the connection however the run ends.
The key subject is `Key.subject bucketName "alpha"`, and each expected entry's
stream sequence is that operation's own publish acknowledgement `seq`, so no
fixture retypes a sequence the broker chose. The driver parses the typed
constructors and compares their structured fields — each list's length, each
entry's `streamSeq`, `subject`, `payload` bytes and `kind`, the pre-purge get's
stored value (`seq`, `subject` and `data` bytes, bound to the second put's
acknowledgement and payload), the purge acknowledgement's `seq`, and the
post-purge get's typed `Missing.deleted` marker (`seq`, `subject` and `data`
bytes) — rather than searching printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV7

The scenario's stream, consumer, purge, history and get claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
