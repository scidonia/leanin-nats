## KV9 — A keys enumeration reports same-key live names before their markers and omits them after

- **Actor:** a caller invoking the example's keys-enumeration route,
  `bash examples/jetstream-kv/scripts/test.sh KV9`, through the repository's
  dev shell.
- **Boundary:** the public route
  `nix develop -c bash examples/jetstream-kv/scripts/test.sh KV9` against the
  script-started, loopback-only JetStream broker; the route runs the KV9
  driver, and the assertions read only the driver's public
  `JetStreamKv.client` results.
- **Given:** a fresh bucket `KV9B` with `history := 4` and file storage; live
  key `"active"`; key `"revisions"` with two put revisions; key `"gone"` put
  and still live; key `"purged"` put and still live; key `"restored"` with its
  first put; dotted key `"dotted.key"` put once; and an ephemeral keys
  consumer named `"KV9KEYS"`.
- **When:** the caller creates the bucket and performs those writes in that
  order, enumerates the bucket's live keys through
  `Client.keys client "KV9B" "KV9KEYS"` and asserts the pre-marker set, then
  deletes `"gone"`, purges `"purged"`, deletes and re-puts `"restored"`,
  enumerates again through `Client.keys` on the same consumer name and asserts
  the post-marker set, and finally creates a bucket watch on the same consumer
  name and stops it.
- **Then:** the route exits `0` and prints one `PASS` line reporting the KV9
  property. The driver's assertions establish two exact unordered name sets.
  The first enumeration returns `.ok` with exactly the names `"active"`,
  `"revisions"`, `"gone"`, `"purged"`, `"restored"` and `"dotted.key"` — the
  same number of names as the expected set, no expected name missing, no
  reported name outside the expected set, and no duplicate — and an explicit
  structural check confirms `"gone"` and `"purged"` are among the reported
  names while their markers have not been published. The second enumeration
  returns `.ok` with exactly the names `"active"`, `"revisions"`, `"restored"`
  and `"dotted.key"`, with the same count, missing, unexpected and duplicate
  checks, and explicit structural checks confirm the deleted `"gone"` and
  purged `"purged"` names are absent while the later put makes `"restored"`
  live again. Both comparisons are between the parsed `List String` and the
  expected set, so the names' order is not constrained. The watch created
  under the enumeration's consumer name `"KV9KEYS"` returns `.ok handle`,
  which proves the last enumeration deleted its ephemeral consumer before
  returning, and that watch's `stopWatch` returns `.ok ()`. The connection is
  owned and closed by the driver's single `JetStreamKv.withClient` call, which
  reports a close failure as the route's failure.

**Why:** A caller that lists a bucket's keys must learn which keys are live
now, not which subjects ever existed: a delete tombstone and a purge marker
both mean the key is absent, and a later put under the same name means it is
live again. The same bucket enumerates the same keys before and after the
markers, so `"gone"` and `"purged"` are observed returned while live and then
observed gone, rather than merely absent from a bucket that never held them.
The names must be unique even when a key has several retained revisions, a
dotted key's suffix must survive whole, and each enumeration must leave no
ephemeral consumer behind, so the caller can immediately reuse the consumer
name for another enumeration and for a watch. The same-name watch is the
observable check that the consumer was deleted, rather than an assertion about
an internal exchange sequence.

## Fixture

`JetStreamKvKV9Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It creates the bucket through the public
client, writes the six key names in the order the scenario names without any
delete or purge, enumerates them through `Client.keys` and asserts the
six-name pre-marker set, then deletes `"gone"`, purges `"purged"`, deletes and
re-puts `"restored"`, enumerates the same bucket again on the same consumer
name and asserts the four-name post-marker set, all on one
`JetStreamKv.withClient` connection. Each write and marker must return
`.ok ack`, and the expected live sets are fixed before each enumeration and
contain no concurrency and no sleeps. Each enumeration's result is compared as
a set of names — count, missing names, unexpected names and duplicates — not
by element order, and the expected names are the keys the scenario itself
submitted. The driver parses the typed constructors and compares structured
fields; it never searches printed text for tokens. After the second
enumeration it creates a bucket watch on the same consumer name and stops it;
a consumer either enumeration failed to delete makes that watch's create
return an error, which fails the scenario.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker and no external network: the scenario exercises the real server
process on loopback, and no write races either enumeration.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV9

The scenario's enumeration, consumer and live-key claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
