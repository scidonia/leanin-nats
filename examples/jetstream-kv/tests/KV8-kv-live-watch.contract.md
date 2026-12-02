## KV8 — Watches created on a reader connection before a second connection writes deliver the writer's operations in order and filter by key

- **Actor:** a caller invoking the example's live-watch route,
  `bash examples/jetstream-kv/scripts/test.sh KV8`, through the repository's
  dev shell.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV8` against the
  script-started, loopback-only JetStream broker; the route runs the KV8
  driver, and the assertions read only the driver's public
  `JetStreamKv.client` results.
- **Given:** a fresh bucket `KV8B` with `history := 4` and file storage; a
  bucket-target watch named `"KV8BUCKET"` and a key-target watch named
  `"KV8KEY"` over key `"selected"`, both starting at stream sequence `1` and
  both created on the reader's `JetStreamKv.withClient` connection before the
  writer's `JetStreamKv.withClient` connection is opened; keys `"alpha"`,
  `"selected"`, `"other"` and `"sentinel"`; distinct payloads for the alpha
  put, the selected put, the other put and the sentinel put.
- **When:** the writer — on its own distinct `JetStreamKv.withClient`
  connection — puts, deletes and purges `"alpha"`, puts the selected value
  under `"selected"`, puts a different value under `"other"`, and puts a
  sentinel value under `"sentinel"`, then closes. After each write's
  acknowledgement, and before the next write, the reader pulls the bucket
  watch's next entry and binds it to that acknowledgement; after the writer
  closes, the reader pulls the key watch, checks the exclusion, and stops both
  watches.
- **Then:** the route exits `0`, prints one line per bucket entry as it is
  read, in read order, and prints one `PASS` line reporting the KV8
  property. The driver's assertions establish: the bucket watch delivers
  exactly the six writer operations in the order the writer submitted them —
  alpha put, alpha delete, alpha purge, selected put, other put, sentinel put
  — each entry's `streamSeq` equal to its own operation acknowledgement's
  `seq`, its subject equal to `Key.subject "KV8B" <key>`, its payload bytes
  equal to what was submitted (`ByteArray.empty` for delete and purge), and
  its `kind` equal to `.put`, `.delete`, `.purge`, `.put`, `.put`, `.put`
  respectively; the bucket watch's deterministic loop ends on the sentinel
  entry's subject and never on a clock. The key watch delivers the selected
  put with `streamSeq == selectedPut.seq`, the selected subject, the selected
  payload and kind `.put` — the affirmative control for the same delivery
  detector — and the key watch's next pull after the other key's publish
  returns `none` within its bounded wait. Both `stopWatch` calls return
  `.ok ()`; each connection is owned and closed by its own
  `JetStreamKv.withClient` call, which reports a close failure as the route's
  failure. The `none` after the other key's publish is the public pull
  result within its bounded wait, not a sleep and not a printed token.

**Why:** A caller that starts a bucket-wide watch and a one-key watch from the
same stream sequence must see every operation a separate writer connection
submits, in that writer's order, bound to each operation's own
acknowledgement, while the one-key watch delivers its key and refuses another
key's publish. The two-connection shape is what makes the routes independent
of one client's socket, and the sentinel-bounded order assertion is what lets
the check terminate deterministically without waiting out a timeout.

## Fixture

`JetStreamKvKV8Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It creates the bucket through the public
client on a reader `JetStreamKv.withClient` connection, creates both watches
on that connection at sequence `1`, and only then opens a second
`JetStreamKv.withClient` connection for the writer. The writer's six
operations each await their own publish acknowledgement, whose `seq` supplies
the bucket watch's expected stream sequence, so no fixture retypes a sequence
the broker chose; delete and purge expect the submitted `ByteArray.empty`.
Because `purge` carries `Nats-Rollup: sub` and removes the subject's earlier
revisions, the reader pulls the bucket watch's next entry immediately after
each acknowledgement, before the next operation, so the alpha put and delete
entries are observed before the purge marker replaces them. The driver prints
one line per bucket entry as it is read, parses the typed constructors, and
compares each entry's structured fields — `streamSeq`, `subject`, `payload`
bytes and `kind` — and reads the key watch's `Option` result rather than
searching printed text. The writer connection closes after its last
acknowledged put, the key watch's delivery and exclusion are asserted after
that close, both watches are stopped, and each `JetStreamKv.withClient` call
closes its connection however its action ends.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker and no external network: the scenario exercises the real server
process on loopback.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV8

The scenario's stream, consumer and delivery claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
