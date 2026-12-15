# The JetStream object store keeps a multi-chunk object byte for byte, lists it, and delete removes its chunks

### JO1 — the object lifecycle against a real broker

JO1 states that a caller can create an object bucket, store an object spanning
several chunks, read it back byte for byte, list the bucket, and delete an
object so that its chunks leave the broker and its metadata becomes a
tombstone — and that each of those outcomes is observed at the broker rather
than inferred from the client's own requests.

- **Actor:** a caller running the JO1 driver through the public
  `Nats.JetStream.Object.Client` API and the `JetStreamObjectTcp` LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated `nats-server`
  JetStream process the fixture harness starts. Raw `STREAM.INFO` and
  `STREAM.MSG.GET` requests travel that same transport, so the broker's state is
  read independently of the object client. The process binds only to
  `127.0.0.1`; nothing reaches an external network service.
- **Given:** an initially empty temporary store; bucket `jo1`; and the
  submitted object `jo1-object` whose deterministic 300 KiB payload has byte
  `(37 * i + 11) % 256` at index `i`. The pinned chunk sizes of the submitted
  payload are 131072, 131072 and 45056 bytes.
- **When:** the caller runs the driver once. As one boundary action it creates
  the bucket with default file storage, stores the submitted object, reads it
  back, lists before deletion, reads the submitted object's chunk subject from
  the broker, deletes the submitted object, and inspects the post-delete broker
  and public-client state.
- **Then:** every assertion below is a structured value assertion over a
  decoded broker reply or a returned value.

1. Bucket creation succeeds. Raw `STREAM.INFO` for `OBJ_jo1` establishes that
   the broker's stream name is `OBJ_jo1`, its subject filters are exactly
   `$O.jo1.C.>` and `$O.jo1.M.>`, retention is `limits`, storage is `file`,
   discard is `new`, and `config.allow_rollup_hdrs` is `true`.
2. `put` returns metadata whose `size` equals the submitted `ByteArray.size`,
   whose `chunks` equals the chunk count for that same submitted array (3), and
   whose `digest` equals the whole-content digest computed from that same
   submitted array. The broker's filtered `STREAM.INFO` for
   `$O.jo1.C.<returned-nuid>` lists exactly that subject and reports the
   returned metadata's 3 messages. Raw broker chunk reads each carry subject
   `$O.jo1.C.<returned-nuid>`, have strictly increasing stream sequence
   numbers, and have payload sizes `[131072, 131072, 45056]` in that sequence
   order.
3. The bytes assembled from those broker-read chunk payloads equal the
   submitted `ByteArray` byte for byte, and the digest computed from those
   assembled bytes equals the `digest` field returned by `put`.
4. Public `get` returns data equal to the same submitted `ByteArray`; each of
   its metadata fields `name`, `bucket`, `nuid`, `size`, `chunks` and `digest`
   equals that field in the `put` result.
5. Before deletion, public `list` contains exactly one record in total whose
   `Meta.name` equals the submitted name `jo1-object` (affirmative control), and
   that record's complete metadata — its `name`, `bucket`, `nuid`, `size`,
   `chunks`, `digest`, `description`, `modified` and `deleted` — equals the
   metadata returned by `put`. After deletion, public `list` is empty.
6. Before deletion, raw `STREAM.MSG.GET` with
   `next_by_subj = $O.jo1.C.<returned-nuid>` finds the first chunk, carrying
   that subject and the submitted payload's first 131072 bytes (affirmative
   control for the later absence detector). After deletion, that same subject
   selector returns no message, specifically JetStream `(404, 10037)`. The
   last message at the metadata subject computed by
   `Nats.JetStream.Object.metaSubjectFor "jo1" "jo1-object"` decodes as a
   tombstone with `deleted = true`, `size = 0`, `chunks = 0`, and
   `digest = ""`. Public `get` after deletion returns the typed
   `Nats.JetStream.Object.Client.Error.deletedObject` outcome for `jo1-object`.
7. The driver emits one `PASS` line on success. On an assertion or operation
   failure it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** a stored object is only as good as the bytes and metadata the broker
actually holds, and a delete that only writes a tombstone leaves the object's
data readable on the broker. The assertions bind the submitted payload to the
returned metadata, the broker-persisted chunk layout, the payloads read back
from the broker, and the public `get` result. Both post-delete absence detectors
carry a pre-delete affirmative control — the chunk selector on the same
`$O.jo1.C.<nuid>` subject, and the listing's sole record on the same name
`jo1-object` — so a client that never stored or never purged anything cannot
satisfy them.

## Fixture

`JetStreamObjectContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds the
object client over the `JetStreamObjectTcp` adapter, so every public operation
travels the real transport. Its own broker observations use the same client:
`STREAM.INFO` through the public stream API types for the stream description,
the restricted subject list read from the reply's raw `state.subjects` object
(the shared decoder models message counts only), and `STREAM.MSG.GET` for the
metadata and chunk messages.

The submitted payload is constructed in the driver from the given byte rule and
its 300 KiB length; the expected chunk sizes are pinned constants of the
scenario, and the observed sizes are additionally compared with the chunking of
the submitted array, so a chunk boundary that disagreed with the submitted
bytes would fail. The broker-read chunks are assembled and compared byte for
byte with the submitted array, and compared by digest with the metadata `put`
returned. Chunk reads start with `next_by_subj` alone and continue with
`seq := previous sequence + 1`.

Both absence detectors have an affirmative control taken before deletion. The
pre-delete chunk read uses the same `next_by_subj = $O.jo1.C.<nuid>` selector
as the later absence check and finds the first chunk with the submitted
payload's first bytes. The pre-delete listing contains exactly one record in
total, named `jo1-object`, whose complete metadata equals the `put` result.
After deletion the listing is empty, and the chunk selector must report
`(404, 10037)`.

`scripts/test.sh` is the harness. It builds the example package, starts the
isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` —
takes the kernel-chosen port from the server's readiness line, and passes it to
the driver as its first argument and in `NATS_JETSTREAM_OBJECT_PORT`. The
broker process and the store directory are removed by the exit trap on every
path out of the script, including an interrupted run. The driver is required: a
run without it fails rather than reporting a build-only success. An unknown
selector returns status 2. The harness uses only `nats-server` and the driver;
it does not depend on the command-line client.

## Observed broker facts

The observations below were made against an isolated `nats-server` v2.15.3 with
JetStream enabled and a temporary store; they are claims about that server, not
about every version.

- Unfiltered `STREAM.INFO` omits `state.subjects`, so a filtered request
  (`subjects_filter`) is required whenever the subject breakdown is inspected.
- `STREAM.MSG.GET` with both `seq` and `next_by_subj` selects the first message
  at or after `seq`, not strictly after it, so a reader passes the previous
  sequence plus one.
- `Nats-Rollup: sub` on a metadata publication replaces the subject's previous
  message, so the last message at the metadata subject
  `Nats.JetStream.Object.metaSubjectFor` computes for the bucket and name is
  the current metadata or its tombstone.
- A subject-filtered `STREAM.PURGE` answers
  `io.nats.jetstream.api.v1.stream_purge_response` with `success`, `purged` and,
  on refusal, an `error` object.

A prior isolated observation of this implementation on a 300 KiB, 3-chunk
object passed 36 checks against such a broker, covering the chunk sizes
131072, 131072 and 45056, byte and digest equality on `get`, listing and
`delete`, a pre-delete three-chunk affirmative control against the post-delete
chunk absence, the tombstone fields, and the typed already-deleted and missing
`delete` outcomes. JO1 restates the round trip, listing and deletion above at
the broker boundary.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO1

Or, with an already-started `nats-server -js` whose port is known, from the
example package after building the native driver:

    lake build jetstream-object-contract
    ./.lake/build/bin/jetstream-object-contract <port>

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
