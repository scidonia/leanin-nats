# The JetStream object metadata watch reports a put and a delete for one name, then a later put

### JO3 — the live per-name metadata feed

JO3 states that a caller can open a watch on a bucket's metadata subject
through the public object client, publish an object and confirm it in the
bucket's listing, read the put entry, delete that object and confirm it is gone
from the listing, read the delete entry, publish a second object and confirm it
in the listing, read its put entry, and stop the watch — and that each delivery
is a structured `Nats.JetStream.Object.Watch.Entry` whose kind and object name
the caller reads without decoding the raw message itself.

The watch is a **live per-name latest-state feed, not a history**. Metadata is
published with `Nats-Rollup: sub`, so a later write on the same metadata subject
replaces the earlier message stored there. A watch created with
`deliver_policy: new` observes writes made after it exists; it does not replay
the bucket's stored metadata, and it does not keep earlier states of a name
whose later state replaced them. The scenario therefore consumes the put entry
before invoking delete: the put must be read while it is the name's latest
state, because the tombstone's publication replaces it.

- **Actor:** a caller running the JO3 driver through the public
  `Nats.JetStream.Object.Client` API — `watch`, `watchNext`, `stopWatch`, and
  the `put`, `list` and `delete` operations that produce and confirm the
  metadata — over the `JetStreamObjectTcp` LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated `nats-server`
  JetStream process the fixture harness starts. The watch consumer reads the
  bucket's metadata subject `$O.jo3.M.>`, and every client operation crosses
  the same LeanIn transport. The process binds only to `127.0.0.1`; nothing
  reaches an external network service, and no fake or in-process broker stands
  in for the server.
- **Given:** an initially empty temporary store; bucket `jo3`, created before
  the watch; and an active watch consumer on the bucket's metadata subject,
  started by `watch` with `deliver_policy: new` before any object metadata is
  published. The scenario's intended object `jo3-object` and sentinel
  `jo3-sentinel` carry the same deterministic 64-byte payload, whose byte at
  index `i` is `(7 * i + 3) % 256`; neither is stored yet.
  `Nats.JetStream.Object.Client.put` returns once the transport accepted its
  chunk and metadata publications. `Nats.JetStream.Object.Client.delete`
  publishes the tombstone and then awaits the reply to its `STREAM.PURGE`
  request. Neither operation waits for the watch consumer, so each mutation is
  followed by a public `list` read that establishes the store's visible state
  before the single watch pull; no sleep, clock or retry bridges that gap.
- **When:** with the watch already active, as one boundary sequence the caller
  stores `jo3-object` and reads the bucket's listing to confirm it is visible,
  reads one metadata entry, deletes `jo3-object` (only after that put entry has
  been read) and reads the listing to confirm it is absent, reads one metadata
  entry, stores `jo3-sentinel` and reads the listing to confirm it is visible,
  reads one metadata entry — the run ends only when the sentinel's entry has
  arrived — and stops the watch.
- **Then:** every assertion below is a structured value assertion over the
  listing's returned records, the returned `Watch.Entry` values, or the typed
  results.

1. After `put` of `jo3-object`, and before the first watch pull, `list` returns
   exactly one record, whose `Meta.name` equals `jo3-object`.
2. Once that put entry has been received, `delete` of `jo3-object` is invoked;
   the following listing, before the next watch pull, returns no record.
3. After `put` of `jo3-sentinel`, and before the last watch pull, `list`
   returns exactly one record, whose `Meta.name` equals `jo3-sentinel`.
4. The watch pull after the first listing returns an entry
   (`.ok (some entry)`). Its `kind` is `Watch.Kind.put`, and the metadata name
   the entry reports equals `jo3-object`.
5. The watch pull after the second listing returns an entry. Its `kind` is
   `Watch.Kind.delete`, and the metadata name it reports equals `jo3-object`.
6. The watch pull after the third listing returns an entry. Its `kind` is
   `Watch.Kind.put`, and the metadata name it reports equals `jo3-sentinel`.
7. `stopWatch` returns `.ok ()` for the consumer the watch started.
8. No assertion reads a stream sequence, an acknowledgement subject, or
   acknowledgement state: `Watch.Entry` carries no sequence, and this client
   neither requests nor records acknowledgement.
9. The driver emits one `PASS` line on success. On an assertion or operation
   failure it emits `FAIL` with the assertion and the observed value and exits
   `1`. These output conventions report the result only; no assertion matches
   output text to establish any relation above.

**Why:** an object store's metadata is how a caller learns that an object was
put or deleted, and the metadata is rolled up per name. A watch that reports
the raw delivery is not enough if the caller must re-derive the operation and
the name; the structured entry is the promise. Reading the delete only after
the put entry, and reading the sentinel after both, binds each delivery to the
write that caused it while respecting the per-name latest-state semantics the
server's rollup gives the subject. The listing assertions make the sequence
reproducible: `put` returns after transport acceptance and `delete` after its
purge reply, but neither waits for the watch consumer, so the listing's real
store read establishes that the mutation is visible before the watch is asked
for its entry, instead of relying on a timing gap between the publication and
the pull.

## Fixture

`JetStreamObjectWatchContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds the
object client over the `JetStreamObjectTcp` adapter, so the public `watch`,
`watchNext`, `stopWatch`, `put` and `delete` calls all travel the real
transport. The driver decodes no raw wire message for its assertions: each
watch delivery is the client's `Watch.Entry`, whose `kind` and metadata `name`
are read directly.

The scenario's ordering is the rollup premise: the driver calls `watch` on the
empty bucket, then `put jo3-object`, then reads the public listing and asserts
the object is visible, then calls `watchNext` and asserts that entry, and only
then calls `delete jo3-object`, whose own listing asserts the object is gone
before the next `watchNext`. Publishing the tombstone before the put entry was
read would replace the put message on `$O.jo3.M.<name>` and the watch would
report only the tombstone; that is the behavior the watch promises, not a
defect, and the scenario is written so each write is observed before the next
one on the same name. The sentinel is a different object name, so its put
arrives as a third entry after the delete entry.

The driver uses `list` after every mutation because `put` returns once the
transport accepted its chunk and metadata publications and `delete` returns
after awaiting its `STREAM.PURGE` reply, while neither operation waits for the
watch consumer. The listing is a real object-client store read — a filtered
`STREAM.INFO` followed by the selected metadata reads — so it establishes the
mutation's visible state before the pull. The driver uses no sleep, clock or
retry: the barrier is the request, and the pull is issued only after it
returns.

`scripts/test.sh JO3` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- A `deliver_policy: new` pull consumer created on `$O.<bucket>.M.>` before a
  metadata write receives that write, and a `CONSUMER.MSG.NEXT` pull with
  `batch=1` and `no_wait=true` returns it.
- `Nats-Rollup: sub` on a metadata publication replaces the subject's previous
  message, so a put followed by a delete for the same name leaves only the
  tombstone if no pull consumed the put in between.
- The metadata document carries `deleted`, which is what separates a put entry
  from a delete entry; the metadata subject alone is per name, not per
  operation.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO3

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the assertion and observed values and exits `1`.
