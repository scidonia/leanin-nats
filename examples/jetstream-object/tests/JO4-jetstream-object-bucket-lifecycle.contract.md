# The JetStream object bucket reports its settings and state, applies a max-bytes update without dropping unmodeled configuration, and deletes

### JO4 — bucket status, max-bytes update and deletion against a real broker

JO4 states that a caller can read a bucket's status through the public object
client and see the settings the creation asked for and the state the stored
object produced; change the bucket's maximum byte count with the public update
and see the requested value applied both in the decoded response and in the
broker's raw configuration; and delete the bucket, after which an independent
observer sees the stream reported not found. The update is a full
configuration submission, so the scenario additionally establishes that the
members the shared configuration model does not carry — `allow_rollup_hdrs`
and a seeded `description` — survive unchanged, apart from `max_bytes`.

- **Actor:** a caller running the JO4 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `bucketStatus`, `put`,
  `updateBucket` and `deleteBucket` — over the `JetStreamObjectTcp` LeanIn adapter,
  beside an independent second LeanIn observer issuing raw
  `$JS.API.STREAM.INFO.OBJ_jo4` and setup `$JS.API.STREAM.UPDATE.OBJ_jo4`
  requests.
- **Boundary:** two real LeanIn transports connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The public
  operations travel the client transport; the observer's requests travel the
  second connection, so the broker's configuration and state are read
  independently of the client operation under test. The process binds only to
  `127.0.0.1`; nothing reaches an external network service, and no fake or
  in-process broker stands in for the server.
- **Given:** an initially empty temporary store; bucket `jo4`; and the
  submitted object `jo4-object` whose deterministic 64-byte payload has byte
  `(7 * i + 3) % 256` at index `i`, one chunk at the object store's chunk
  boundary. Before the update, the observer seeds a non-empty `description`
  into the bucket's raw configuration by reading the full raw configuration
  and sending it back as a full configuration with only `description` added.
  That seeding is setup for the unmodeled-member assertion, not the client
  operation under test.
- **When:** the caller confirms the initial status settings and the empty
  state, puts the one-chunk object and confirms the status state, captures the
  observer's raw configuration, calls public `updateBucket` with a positive
  max-bytes value, checks its decoded response, reads the raw configuration
  again through the observer and confirms the stream is present, deletes the
  bucket through the public client, and has the observer read the stream's
  state.
- **Then:** every assertion below is a structured value assertion over a
  decoded reply or a returned value.

1. `bucketStatus` reports the creation's settings: the stream name `OBJ_jo4`,
   the subject filters exactly `$O.jo4.C.>` and `$O.jo4.M.>`, retention
   `limits`, storage `file`, discard `new`, and the server's unlimited byte
   limit `-1`. Its state reports no messages, unset first and last sequences,
   and no consumers.
2. `put` reports one chunk for the submitted 64-byte payload, derived from that
   same payload, and the submitted byte count. The following `bucketStatus`
   reports a message count equal to that payload's chunk count plus one — the
   one chunk and its metadata — a first sequence of `1`, a last sequence equal
   to that message count, and still no consumers.
3. The observer's raw configuration before the update carries
   `allow_rollup_hdrs` `true`, the seeded `description`, and the unlimited
   `max_bytes` `-1`.
4. The public `updateBucket` result is `.ok response`, and the decoded
   response's `config.max_bytes` equals the requested positive value. An update
   reported as a typed error fails this assertion.
5. The observer's raw configuration after the update carries the requested
   `max_bytes`, still carries `allow_rollup_hdrs` `true` and the seeded
   `description`, and every other configuration member name and value is
   unchanged from the pre-update configuration. That comparison is made over
   the parsed objects' member lists, not over serialized text.
6. Before deletion, the observer's raw `STREAM.INFO` reply decodes through the
   shared `Nats.JetStream.Api.Stream.InfoResult.ofJson?` detector to
   `InfoResult.ok info`, and that decoded configuration names the stream
   `OBJ_jo4`. This is the affirmative control for the deletion's absence
   detector.
7. `deleteBucket` returns `.ok ()`, and the observer's following raw
   `STREAM.INFO` reply decodes through that same `InfoResult.ofJson?` detector
   to `InfoResult.error apiError`, the server's error envelope with status
   `404` and JetStream error code `10059` (stream not found).
8. The driver emits one `PASS` line on success. On an assertion or operation
   failure it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** a bucket's limit is how a caller bounds its storage, and an update
that replaces the whole configuration can silently drop a member the client
does not model — `allow_rollup_hdrs`, which the object store relies on, or a
description an operator set. Asserting the decoded response alone would accept
a server-applied value the client merely echoed; the independent observer's
raw configuration, compared member by member before and after, is what shows
the update preserved everything it did not change. The not-found error is
checked as a structured status and error code rather than as absent output, so
a delete that only removed some messages would not satisfy it. The pre-delete
presence reading goes through the same `InfoResult` detector as the post-delete
reading, so the absence is controlled by a positive read of the same stream
immediately before the deletion rather than by a second, differently shaped
check.

## Fixture

`JetStreamObjectBucketLifecycleContract.lean` is the scenario driver. It
starts two `TransportBridge.Client` clients for the broker the harness supplies:
the object client is built over the `JetStreamObjectTcp` adapter on the first,
and the observer's raw `STREAM.INFO` and `STREAM.UPDATE` exchanges use the
second. The observer's request subjects and bodies come from the shared
`Nats.JetStream.Api.Stream` request builders, and its replies are decoded with
the shared `InfoResult` and `UpdateResult` decoders; the pre-delete presence
control and the post-delete absence check both read through
`InfoResult.ofJson?`, so one detector yields the decoded success description
before the deletion and the server's error envelope after it. The raw `config`
object is read from the reply JSON for the members the typed configuration does
not model.

The seeded `description` is placed through the observer, from the full raw
`config` object the server returned with only `description` inserted, so the
member the shared model does not carry is genuinely unmodeled by the client's
update path. The pre-update and post-update raw configurations are compared as
parsed member lists with `max_bytes` removed: the map enumerates in key order,
so a changed value is reported by member name and a reordered serialization is
not mistaken for a change.

`scripts/test.sh JO4` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver.

No sleep, clock or retry bridges a step: every observation follows the request
or operation it depends on, and the delete's absence is read only after
`deleteBucket` returned its reply.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- `STREAM.INFO` reports the full configuration object, including
  `allow_rollup_hdrs` and a `description` the server stored, under `config`.
- `STREAM.UPDATE` replaces the stream's whole configuration, so a submission
  carries every member the stream should keep; the server answers with the
  applied description in a `stream_update_response`.
- After `STREAM.DELETE`, `STREAM.INFO` answers with an error envelope carrying
  status `404` and JetStream error code `10059`, `stream not found`.
- A fresh limits stream reports `max_bytes` as `-1`, no messages, and unset
  first and last sequences; storing one chunk and one metadata message makes
  the message count `2` with sequences `1` and `2`.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO4

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
