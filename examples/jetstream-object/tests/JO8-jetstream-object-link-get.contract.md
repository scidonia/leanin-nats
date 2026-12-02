# A JetStream object content read follows object links, refuses a bucket link, terminates on a cycle, and names a dangling link's absent target

### JO8 — link-chain traversal, bucket-link refusal, cycle safety and dangling-target naming

JO8 states that the public `get` operation follows object links to their
stored content, including chains that cross buckets; that a bucket link is
refused with the typed `Error.linkObject` outcome because it names no object
to read; that two object links which target one another end in a typed
`Error.linkObject` refusal rather than content or a hang; and that a link to
an absent object ends in the typed `Error.missingObject` outcome naming that
absent target rather than the link itself. The object-link traversal is
established by comparing the bytes a chained read returns with the exact
payload submitted to the target bucket, not by inspecting the link documents.

- **Actor:** a caller running the JO8 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `put`, `link`,
  `bucketLink`, `get` and `deleteBucket` — with every bucket's client created
  by public `Nats.JetStream.Object.Client.create` using
  `JetStreamObjectTcp.brokerFor` on the one shared transport.
- **Boundary:** one real TCP transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The three
  buckets' creations, the target payload's publication, the link publications
  and every content read travel that connection. The process binds only to
  `127.0.0.1`; nothing reaches an external network service, and no fake or
  in-process broker stands in for the server.
- **Given:** an initially empty temporary store and, for each case, its own
  buckets. JO8a has distinct source, middle and target buckets; it stores the
  deterministic 96-byte object `jo8a-payload` in the target bucket, creates the
  middle-bucket object link `jo8a-middle-link` to that stored object, and
  creates the source-bucket object link `jo8a-source-link` to the middle link.
  JO8b has its own source and target buckets and creates the bucket link
  `jo8b-bucket-link`. JO8c has its own bucket and creates the two object links
  `jo8c-link-one` and `jo8c-link-two`, each naming the other in that bucket.
  JO8d has its own source and target buckets; it stores the distinct 64-byte
  control object `jo8d-control` in the target bucket, leaves the different
  target name `jo8d-absent-target` with no object, and creates the source
  object link `jo8d-dangling-link` naming that absent target.
- **When:** JO8a calls public `get` on `jo8a-source-link`; JO8b calls `get` on
  `jo8b-bucket-link`; JO8c calls `get` on `jo8c-link-one`; JO8d first calls
  `get` on its stored control object `jo8d-control` and then calls `get` on
  `jo8d-dangling-link`. Each case uses its own buckets, so a failure in one
  case does not stop another.
- **Then:** every assertion below is a structured value assertion over a
  returned object or typed error.

1. JO8a's `get` returns the stored object, and its `data` equals the exact
   payload submitted to the target bucket, byte for byte. A returned typed
   error, a byte difference, or a different length fails this assertion; the
   failure is reported under the payload assertion so the observed result is
   the read's behavior rather than a setup step.
2. JO8b's `get` returns exactly a typed `Error.linkObject` whose name is the
   bucket link's own name. A successful read, a different error constructor,
   or a different name fails this assertion.
3. JO8c's `get` returns a typed `Error.linkObject` and terminates. A returned
   object, a different error constructor, or a run that does not finish fails
   this assertion.
4. JO8d's control `get` returns the target bucket's stored control object and
   its `data` equals the exact control payload byte for byte, which confirms
   that the same target bucket and transport answer an ordinary content read.
5. JO8d's dangling-link `get` returns exactly a typed `Error.missingObject`
   whose name is the absent target `jo8d-absent-target`. A successful read, a
   `.linkObject` or any other error constructor, or a name that is some other
   object — in particular the source link's own name — fails this assertion.
6. The driver emits one `PASS` line when every case passes. On a failure it
   emits `FAIL`, names each failing case, and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** an object link is a reference, and a content read that refused every
link would leave callers to resolve references by hand, bucket by bucket,
without any protection against a reference that points at another reference.
Following object links recursively is what makes a link useful as a stable
name for content that has moved, and a chain that crosses buckets is the case
where a partial implementation that only reads within one bucket would
otherwise appear to work. A bucket link names a whole bucket, so it has no
object content to follow and must stay a typed refusal instead of becoming an
empty object or an unbounded traversal. Two links that target one another are
the smallest cycle a caller can create, and the read has to terminate with the
same typed refusal rather than loop or exhaust the stack. A dangling link is
the reference whose target was never stored or was removed; the read must
report the absent target's name so a caller can tell which object is missing,
and returning the link's own name would misattribute the gap. The payload
comparison binds the read's returned bytes to the exact submitted target,
which a traversal that stopped at the middle link, returned the source link's
empty document as content, or assembled the wrong object's chunks cannot
satisfy.

## Fixture

`JetStreamObjectLinkGetContract.lean` is the scenario driver. It starts one
`Nats.Transport.TCP` client for the broker the harness supplies and builds each
bucket's object client through the public
`Nats.JetStream.Object.Client.create` over the `JetStreamObjectTcp` adapter's
broker seam on that transport. Each case creates its own buckets, creates its links, performs its
read, asserts the returned value or typed error, and deletes its buckets; the
four cases collect their failures separately, so one case's assertion failure
does not prevent the others from running. A cleanup failure is ignored so it
cannot hide the assertion it follows. JO8c's mutual links are created without
reading their targets, because link creation records the target as given and a
later repeated pair is what the path-local traversal detects. JO8d creates its
link without the target existing, because link creation records the named
target without checking it, and reads a stored control object first so a
failing target bucket read is reported separately from the absent-target
result.

`scripts/test.sh JO8` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver.

The driver applies the harness's `timeout 120` to the whole run. JO8c's
expectation is termination with a typed error; a read that hangs is reported
by that timeout rather than as a passing assertion. No sleep, clock or retry
bridges a step: every observation follows the operation it depends on.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- A link is an ordinary metadata document under the link's own name whose
  `options.link` carries the target bucket and, for an object link, the target
  object name. A bucket link omits the target name.
- A link stores no chunks: its `size` and `chunks` are zero and its `digest`
  is empty, so a content read that treated a link as stored content would
  return no bytes.
- `STREAM.MSG.GET` with `last_by_subj` reads the last metadata document stored
  on a link's or object's metadata subject; a content read then reads the
  target's chunk subject with `next_by_subj`.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO8

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
