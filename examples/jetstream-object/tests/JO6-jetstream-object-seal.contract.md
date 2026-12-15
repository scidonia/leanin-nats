# The JetStream object bucket refuses a put after it is sealed

### JO6 — sealing a bucket and the typed refusal of a later put

JO6 states that a caller can seal a bucket with the public `seal` operation and
that the sealed stream then refuses a later object put with the server's typed
sealed-stream error, storing no message. The refused put's failure is the
stream's refusal, not a client-side rejection, and the bucket's stored message
count and last sequence are unchanged across it.

- **Actor:** a caller running the JO6 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `put`, `seal`,
  `bucketStatus` and `deleteBucket` — over the `JetStreamObjectTcp` LeanIn
  adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The bucket
  creation, the control object's publication, the sealing update, the second
  object's publication and both status reads travel that connection. The
  process binds only to `127.0.0.1`; nothing reaches an external network
  service, and no fake or in-process broker stands in for the server.
- **Given:** an initially empty temporary store; bucket `jo6`; the control
  object `jo6-control`, whose deterministic 64-byte payload is one chunk and
  whose stored chunk and metadata are visible in the bucket's status; and the
  different object `jo6-refused`, whose own deterministic 80-byte payload is
  not stored yet.
- **When:** the caller creates the bucket, stores `jo6-control`, reads
  `bucketStatus` and confirms the control's stored message count and last
  sequence, calls public `seal`, reads `bucketStatus` again, calls public `put`
  for `jo6-refused`, and reads `bucketStatus` once more.
- **Then:** every assertion below is a structured value assertion over a
  returned error or a decoded status.

1. The control object is stored, and the status after it reports a message
   count equal to that payload's chunk count plus one and a last sequence
   equal to the same number. This is the affirmative control for the status
   detector: it shows that the reading reports stored messages, so the
   post-put comparison below detects a newly stored message.
2. Public `seal` returns success.
3. The status after sealing still reports the control object's message count.
4. The second `put` returns exactly a typed `Error.api`, and that error's
   `ApiError` has status code `400` and error code `some 10109`, the server's
   invalid-operation-on-sealed-stream refusal. A successful put, a different
   error constructor, or a different status pair fails this assertion. The
   remaining assertions are still evaluated when this one fails, so a cut that
   lets the put succeed also shows its stored-message difference.
5. The status after the refused put reports the same message count and the
   same `last_seq` as the status after sealing.
6. The driver emits one `PASS` line when every assertion holds. On a failure
   it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** sealing is the operation that makes a bucket final, and a client that
treated an accepted publication as a stored one would let a caller believe an
object survived into a bucket that can never hold it. The acknowledgement the
put path waits for is what turns the stream's refusal into a typed error; a
test that read only the put's returned value would accept a no-reply publish
the sealed stream silently dropped. The status comparison is what establishes
that the refusal did not store a chunk or a metadata replacement, and the
control object's count keeps that comparison from passing vacuously on a
status reader that never reports messages.

## Fixture

`JetStreamObjectSealContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds the
object client over the `JetStreamObjectTcp` adapter on that transport. The
driver stores the control object, reads the status, seals, reads the status,
puts the refused object, reads the status, and evaluates the post-put
assertions to the end. It deletes the bucket afterwards; a cleanup failure is
ignored so it cannot hide the assertion it follows.

`scripts/test.sh JO6` is the harness. It builds the example package, starts the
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

- `STREAM.UPDATE` with `sealed: true` seals the stream. The server also forces
  `deny_delete` and `deny_purge` true and `allow_rollup_hdrs` false on it, and
  refuses a later unseal (`10052`), so sealing is one-way.
- A publish with a reply subject to a sealed stream is acknowledged with
  `{"error":{"code":400,"err_code":10109,"description":"invalid operation on
  sealed stream"}}`. The same publish without a reply subject is dropped and
  reports nothing.
- A stream's state reports `messages`, `first_seq` and `last_seq`; a refused
  publication changes none of them.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO6

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
