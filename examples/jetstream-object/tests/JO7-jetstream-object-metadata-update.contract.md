# The JetStream object metadata update replaces annotations and preserves content

### JO7 — description and user-metadata update against a real broker

JO7 states that a caller can update a stored object's description and
user-metadata map with the public `update` operation, that the public metadata
read reports the supplied values afterwards, and that the update rewrites no
chunk: the object's content identity, the bucket's message count and its first
sequence are preserved while the last sequence advances by exactly one for the
replaced metadata message.

- **Actor:** a caller running the JO7 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `put`, `metadata`,
  `bucketStatus`, `update` and `deleteBucket` — over the `JetStreamObjectTcp`
  LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The bucket
  creation, the object's chunk and metadata publications, the update's
  metadata publication and both metadata and status reads travel that
  connection. The process binds only to `127.0.0.1`; nothing reaches an
  external network service, and no fake or in-process broker stands in for the
  server.
- **Given:** an initially empty temporary store; bucket `jo7`; and the stored
  object `jo7-object` whose deterministic 200 KiB payload is two chunks of
  131072 and 73728 bytes, stored with the description
  `jo7 initial description` and no user metadata. The caller reads the
  object's metadata and the bucket status before the update.
- **When:** the caller calls public `update` on `jo7-object` with the
  description `jo7 updated description` and the user-metadata pairs
  `owner = jo7-suite` and `phase = metadata`, then rereads the object's
  metadata through public `metadata` and the bucket status through public
  `bucketStatus`.
- **Then:** every assertion below is a structured value assertion over a
  decoded metadata document or status.

1. Before the update, the metadata read reports the initial description, the
   payload's derived chunk count, and no content read is used. The bucket
   status reports a message count equal to that chunk count plus one and a
   first sequence of `1`.
2. Public `update` returns success.
3. The reread metadata's `description` equals the supplied
   `jo7 updated description`, and its parsed `userMetadata` map equals the
   supplied pairs as a map, in key order, so a reordered wire encoding is not
   mistaken for a changed relation.
4. The reread metadata's `nuid`, `size`, `chunks` and `digest` equal the
   pre-update document's values for those same fields, binding the pre- and
   post-update documents to the object's unchanged content identity.
5. The post-update bucket status has the pre-update message count and the
   pre-update first sequence, and its `last_seq` is exactly the pre-update
   `last_seq` plus one.
6. The driver emits one `PASS` line when every assertion holds. On a failure
   it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** object metadata is how a caller annotates stored content, and an
update that replaced the metadata document wholesale would either rewrite the
content it was not asked to touch or silently drop the members it did not
carry. Reading the update's returned document alone would accept the values
the client meant to publish; the post-update public metadata read is what
establishes what the broker stored. The content-identity fields and the
sequence positions are checked separately because they answer different
questions: the former that no chunk was republished or reassembled, the latter
that the update is exactly one rolled-up metadata replacement and not an extra
chunk or metadata message.

## Fixture

`JetStreamObjectMetadataUpdateContract.lean` is the scenario driver. It starts
one `TransportBridge.Client` for the broker the harness supplies and builds
the object client over the `JetStreamObjectTcp` adapter on that transport. The
driver stores the two-chunk object with its initial description, reads the
pre-update metadata and status, calls `update` with a distinct description and
user-metadata map, rereads the metadata and status, and evaluates every
relation. It deletes the bucket afterwards; a cleanup failure is ignored so it
cannot hide the assertion it follows.

`scripts/test.sh JO7` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver.

No sleep, clock or retry bridges a step: every observation follows the
operation it depends on.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- Publishing metadata to an object's metadata subject with
  `Nats-Rollup: sub` replaces the previous message stored on that subject, so
  the message count is unchanged while the replacement takes a new sequence.
- A two-chunk 200 KiB object occupies three messages — two chunks and their
  metadata — with first sequence `1` and last sequence `3`; the rolled-up
  metadata replacement leaves three messages with first sequence `1` and last
  sequence `4`.
- `STREAM.MSG.GET` with `last_by_subj` reads the object's current metadata,
  including the description and the `metadata` user-metadata object.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO7

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
