# The JetStream object links report their targets through the public metadata read

### JO5 — object-link and bucket-link targets against a real broker

JO5 states that a caller can create an object link with the public `link`
operation and a bucket link with the public `bucketLink` operation, then learn
each link's target by reading the link's metadata through the public
`metadata` read. An object link's decoded target carries the target bucket and
the target object name; a bucket link's decoded target carries the target
bucket and no target object name.

- **Actor:** a caller running the JO5 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `put`, `link`,
  `bucketLink`, `metadata` and `deleteBucket` — over the `JetStreamObjectTcp`
  LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The bucket
  creations, the target object's publication, the two link publications and
  both metadata reads travel that connection. The process binds only to
  `127.0.0.1`; nothing reaches an external network service, and no fake or
  in-process broker stands in for the server.
- **Given:** an initially empty temporary store and, for each case, its own
  source and target buckets. JO5a's target bucket holds the stored object
  `jo5-target-object` with its deterministic 64-byte payload. JO5b needs no
  stored object because its link names a whole bucket. Neither link exists
  before its case creates it.
- **When:** JO5a creates `jo5-link` with public `link`, naming the target
  bucket and `jo5-target-object`, then reads `jo5-link` through public
  `metadata`. JO5b creates `jo5b-link` with public `bucketLink`, naming the
  target bucket, then reads `jo5b-link` through the same public read. Each
  case runs its own buckets and its own link, and the driver runs both cases
  even when the first fails.
- **Then:** every assertion below is a structured value assertion over the
  decoded `Meta.Document` the public read returned.

1. JO5a's `link` and both creations report success, and the decoded document
   carries a link target. Its `link.bucket` equals the `targetBucket`
   argument the link was created with, and its `link.name` equals
   `some targetName` for that same `targetName` argument.
2. JO5b's `bucketLink` and both creations report success, and the decoded
   document carries a link target. Its `link.bucket` equals the
   `targetBucket` argument the link was created with, and its `link.name` is
   `none`.
3. The driver emits one `PASS` line when both cases pass. On an assertion or
   operation failure it emits `FAIL`, names each failing case, and exits `1`.
   These output conventions report the result only; no assertion matches
   output text to establish any relation above.

**Why:** a link is how one bucket's object census names an object that lives
elsewhere, and a caller that cannot recover the target from the link's
metadata has no way to follow it without opening, or guessing at, every
bucket. The object link's target name is the part a bucket link does not
carry, so the case pair verifies that the wire keeps those two shapes distinct:
a bucket link that acquired a spurious target name, or an object link that
lost its name, would each leave one of the two assertions unsatisfied. The
assertions read the stored document back through the public metadata read
rather than the document the creating operation returned, so a link whose
publication dropped the target while its in-memory copy was correct still
fails.

## Fixture

`JetStreamObjectLinkContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds one
object client per bucket over the `JetStreamObjectTcp` adapter on that
transport. Each case creates its source and target buckets, stores JO5a's
target object, creates its link, reads the link's metadata, asserts the parsed
target, and deletes its two buckets. The two cases use distinct bucket names
and collect their failures separately, so an assertion failure in JO5a does
not prevent JO5b from running. A cleanup failure is ignored so it cannot hide
the assertion it follows.

`scripts/test.sh JO5` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver.

No sleep, clock or retry bridges a step: every observation follows the
publication it depends on.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- A link is an ordinary metadata document under the link's own name whose
  `options.link` carries the target bucket and, for an object link, the target
  object name.
- A bucket link is the same document with an empty target name, and the wire
  omits the `name` member for it.
- A link stores no chunks: its `size` and `chunks` are zero and its `digest`
  is empty.
- `STREAM.MSG.GET` with `last_by_subj` reads the last metadata document stored
  on a link's metadata subject.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO5

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
