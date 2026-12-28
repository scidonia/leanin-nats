# JetStream object store

A client for a JetStream object store — one metadata message plus a sequence of
content chunks — and the fourteen scenarios that state what its operations do,
from a multi-chunk object's lifecycle against a real broker through streamed
transfer, object info, resumable uploads, digest verification, link resolution,
sealing, metadata updates, the bucket lifecycle and a domain-configured API and
watch-fetch prefix round trip.

An object is stored as an ordinary stream's messages, not by an API of its own.
The pure values and the transport-neutral client are core modules; this example
supplies the socket.

## The layers

- **The values.** `Nats.JetStream.Object` holds an object's metadata record, the
  fixed chunk boundary (`Nats/JetStream/Object.lean:32`, 128 KiB) and the
  zero-time placeholder the wire document carries. It imports nothing, so a
  consumer of the values pulls in no JSON library and no transport.
- **The document and the chunks.** `Nats.JetStream.Object.Meta` owns the
  metadata document's JSON surface and the metadata subject
  (`Nats/JetStream/Object/Meta.lean:111`, `:154`, `:158`). It also holds a
  metadata document's `options.link` target and its user-metadata map, so a
  link's target and an object's annotations are readable without extending the
  core record (`:176`, `:224`).
  `Nats.JetStream.Object.Chunk` owns the chunk subject
  (`Nats/JetStream/Object/Chunk.lean:43`), the chunking rule (`:52`, `:61`),
  assembly (`:67`) and the content digest (`:332`), with a per-chunk digest in
  the same wire form (`:337`). It frames arbitrary input pieces into chunks
  without buffering more than one (`ChunkFramer`, `:79-143`), and implements
  SHA-256 in Lean — round constants, block compression and one-shot digest —
  with an incremental state (`Sha256.State`, `:233`; `init` `:242`,
  `update` `:250`, `finalize` `:306`) so a reader or writer never holds the
  whole object to hash it (`:148-328`). The core takes no cryptography
  dependency.
- **The transfer values.** `Nats.JetStream.Object.Transfer` holds the
  streaming and resumable-upload seam and its pure rules, importing only
  `Object`, `Object.Meta` and `Object.Chunk`: caller-supplied `Source` (`:41`)
  and `Sink` (`:49`) callbacks, `UploadedChunk` (`:55`), `Upload` (`:66`),
  `ResumePoint` (`:90`, `.index n` or `.digest d`), `ChunkInfo` (`:100`) and
  `ObjectInfo` (`:114`), beside the pure helpers `validateUploadRecords`
  (`:128`), `recordChunk` (`:159`), `deriveMeta` (`:185`), `planResume`
  (`:204`) and `validateChunkInfo` (`:253`). No transport, message type or
  broker lives there.
- **The client.** `Nats.JetStream.Object.Client` is transport-neutral. Its
  `Broker` record is a `request`, a `publish`, an acknowledged `publishAck` and
  a bounded `pullBatch` (`Nats/JetStream/Object/Client.lean:115`). The client
  also carries `apiPrefix : ApiPrefix := .default`: `$JS.API` by default,
  `ApiPrefix.ofDomain?` gives `$JS.<domain>.API` for one subject token,
  `ApiPrefix.ofPrefix?` accepts any dotted-token imported/remapped root, and
  `create` takes it as an optional trailing parameter. Every JetStream API
  request derives from it, while object data subjects stay
  `$O.<bucket>.M...`/`$O.<bucket>.C...` and payloads, digests and rollup headers
  stay unchanged. The public
  operations are written against that record: client construction and bucket
  lifecycle (`create`, `createBucket`, `bucketStatus`, `updateBucket`, `seal`,
  `deleteBucket` at `:344`, `:442`, `:504`, `:572`, `:597`, `:614`), content
  (`put`, `putFromSource`, `metadata`, `get`, `getToSink`, `resumeUpload`,
  `info`, `list`, `delete` at `:663`, `:766`, `:882`, `:1039`, `:1091`,
  `:1269`, `:1364`, `:1487`, `:1588`), links and annotation (`link`,
  `bucketLink`, `update` at `:1671`, `:1692`, `:1721`), and the metadata watch
  (`watch`, `watchNext`, `stopWatch` at `:1856`, `:1889`, `:1905`). The layer's
  failures are its own typed `Error` (`:184-239`), including the streaming and
  resume outcomes `source`, `sink` and `resumeRefused`, and `Error.message`
  renders one in words naming the state a caller can act on (`:252-296`).
  `PutOutcome` (`:309-315`) distinguishes a completed upload's metadata from an
  incomplete `Upload` plus the error that stopped it.

`JetStreamObjectTcp.lean` is the example's adapter and its default target. It
supplies the `Broker` from an already-started `TransportBridge.Client`,
mapping that client's request, publish, acknowledged publish and pull
operations onto the seam (`:53-71`); it maps a request that produced no
message — a deadline, no responder, or a close before the answer — to words
rather than to an empty reply (`JetStreamObjectTcp.lean:35-40`), and its
`clientFor transport bucket timeoutMs apiPrefix` builds the client through the
core's factory, which validates the bucket as one subject token and takes the
optional trailing `apiPrefix` (`JetStreamObjectTcp.lean:78-82`;
`Nats/JetStream/Object/Client.lean:344-351`). `TransportBridge.Config` carries
the same `apiPrefix` and passes it to the LeanIn `Client.Config`, so a started
bridge addresses both API requests and watch-fetch `CONSUMER.MSG.NEXT` under
the configured root. The adapter
sequences no object operation and classifies no broker error; both stay in the
core client.

## An object in the store

- The bucket is the stream `OBJ_<bucket>` over `$O.<bucket>.M.>` and
  `$O.<bucket>.C.>`, with `allow_rollup_hdrs` on, `limits` retention and `new`
  discard (`Nats/JetStream/Object/Client.lean:25-64` states the broker facts
  these paths rest on, including the acknowledged publication a sealed stream
  refuses and the link document's shape).
- A configured `apiPrefix` moves only the JetStream API request root: object
  metadata and chunk subjects remain `$O.<bucket>.M.<name>` and
  `$O.<bucket>.C.<nuid>`, and payload bytes, digests and the `Nats-Rollup: sub`
  header are unchanged.
- An object's metadata lives at `$O.<bucket>.M.<name>`, where `<name>` is the
  padded base64url of the object name's UTF-8 bytes
  (`Nats/JetStream/Object/Meta.lean:158`), so a slash, whitespace or non-ASCII
  character in the name cannot change the subject's shape.
- Its chunks all live at `$O.<bucket>.C.<nuid>`, where `nuid` is the metadata's
  own identifier; their stream-sequence order is the object's byte order
  (`Nats/JetStream/Object/Chunk.lean:43`).
- A chunk holds at most 131072 bytes, and every chunk but the last is exactly
  that size. The metadata digest is one SHA-256 over the complete content, not a
  digest per chunk, written as `SHA-256=` followed by the padded base64url of
  the 32 digest bytes; a per-chunk digest uses the same wire form
  (`Nats/JetStream/Object/Chunk.lean:332`, `:337`). JO1 checks the chunk count
  and sizes separately and asserts that the digest of the bytes assembled from
  broker-read chunks equals the `digest` field returned by `put`
  (`examples/jetstream-object/tests/JO1-jetstream-object-operations.contract.md:34-45`).
- The bucket sees no API of its own for streaming, object info or resuming an
  upload. `putFromSource` and `getToSink` use the same chunk and metadata
  subjects as `put` and `get`; `info` and `resumeUpload` read the chunks through
  generic filtered `STREAM.INFO` and `STREAM.MSG.GET` (`next_by_subj`, at or
  after the previous sequence), and the broker claims are scoped to the local
  `nats-server` v2.15.3.

## Streamed transfer

`putFromSource` reads at most one chunk (`chunkSize`) per `Source.read` call,
frames the pieces into the fixed 128 KiB chunks with `ChunkFramer` (holding at
most one unfinished chunk), publishes each acknowledged chunk in order and
records it in an `Upload`, hashes the pieces into a running `Sha256.State`, and
publishes the rolled-up metadata last once the source reports end of input. An
empty object name is `Error.invalidInput`; once the upload has started a source
failure, a source response larger than the request, a refused chunk publication
or a refused metadata publication returns `.incomplete upload error` carrying
the acknowledged prefix. Nothing already stored is rolled back.

`getToSink` follows object links exactly as `get` does, then reads the
metadata's chunk count of stored chunks one at a time in stream sequence order
and writes each to the caller's `Sink`, updating the running digest and byte
count without ever assembling the object. After the last chunk it enforces the
metadata's `size` and whole-object `digest`, reporting `Error.sizeMismatch` or
`Error.digestMismatch` with the expected value first and the observed one
second. A sink failure is `Error.sink`. The chunks already handed to the sink
are not rolled back, so a failed download leaves whatever the sink accepted;
JO13 observes this partial-write behavior on a corrupted object.

## Object info

`info` reads the latest metadata document without following links — a link or
a deletion tombstone keeps its recorded document and normally lists no chunks —
and then reads exactly the metadata's chunk count of messages on the chunk
subject. It returns the `Meta.Document` beside ordered `ChunkInfo` entries, each
carrying the chunk's zero-based `index`, stream `seq`, `subject`, byte `size`
and per-chunk `digest`, and checks the listing against the document with
`validateChunkInfo`: matching chunk count, subject, contiguous indices, strictly
increasing sequences and the fixed chunk-size layout. A missing chunk is
`Error.missingChunk`, a message on another subject is
`Error.unexpectedChunkSubject`, a listing that disagrees with the document is
`Error.malformed`, and an absent object name is `Error.missingObject`.

## Resumable uploads and refusal

An interrupted `putFromSource` returns an `Upload` recording the object's
identity (bucket, name, `nuid`, description), the acknowledged byte total and
one `UploadedChunk` per acknowledged chunk with its index, size and per-chunk
digest. `resumeUpload` takes that upload, a `ResumePoint` and a continuation
`Source` positioned at the first remaining byte:

- `.index n` selects chunks `[0, n)` and continues at chunk `n`.
- `.digest d` locates the unique recorded chunk with per-chunk digest `d` and
  continues after it; an unknown or ambiguous digest is refused.

The upload's bucket must equal the client's bucket, its name must be nonempty,
and its chunk records must be contiguous, bounded and consistent (otherwise
`Error.invalidInput` before any broker effect). With a zero continuation the
client probes the chunk subject with `STREAM.MSG.GET` (`next_by_subj`): it
proceeds only when no chunk is stored there, and refuses with
`Error.resumeRefused`, publishing nothing, when a stored chunk exists rather
than restarting from chunk 0. For a nonzero continuation the
client asks the broker with a filtered `STREAM.INFO` for the message count on
the upload's chunk subject, then reads exactly that many stored messages with
`STREAM.MSG.GET` (`next_by_subj`), hashes them into a running SHA-256 state and
verifies the stored prefix against the recorded chunks with `planResume` by
index, size and per-chunk digest. A reply that does not expose the subject, a
count that differs from the continuation, or any mismatch is
`Error.resumeRefused`, and no chunk and no metadata is published on a refusal.
The verified upload is trimmed to the prefix, and only the remaining chunks
read from the continuation source are published on the same chunk subject
before the metadata.

The observed `nats-server` v2.15.3 has no dedicated object-store resume
endpoint: resuming is this client-side verification over generic `STREAM.INFO`
and `STREAM.MSG.GET` against the orphan chunk messages on
`$O.<bucket>.C.<nuid>` that an interrupted upload leaves with no metadata. The
refusal paths and completions are observed against the real broker in JO12 —
missing-prefix refusal, stored-prefix-at-index-0 refusal with its index-1
control, and the untouched-prefix control; the unsupported-response refusal (a
reply that omits `state.subjects`) and its listed-prefix control run over a
caller-supplied fake `Broker` and are client-seam observations, not broker
claims.

## Reading through links

A link is an ordinary metadata document whose `options.link` names a target
bucket and, for an object link, a target object; a bucket link omits the target
name and a link stores no chunks. `get` resolves object links recursively: each
object link is followed to its target, and a target in another bucket is read
through a client built with public `create` over the same broker and request
deadline. The traversal tracks the `(bucket, object)` pairs already read on the
path, so a chain that returns to one of them is a cycle and ends with the typed
`Error.linkObject` naming the repeated object instead of looping. A bucket link
names no object to follow, so it is the same typed `Error.linkObject`, and a
target with no metadata stays `Error.missingObject` while a target tombstone
stays `Error.deletedObject`. Only stored content is returned, with its chunk
count, byte count and whole-content digest enforced exactly as a direct read
enforces them; a link's own metadata is never returned as the read's metadata.
`getToSink` resolves links on the same terms. JO8 states this surface across
three buckets, a bucket link and a two-link cycle.

## JO2's tested failure: the tombstone precedes a failed chunk purge

`delete` publishes the tombstone first and purges the chunks afterwards. When
the purge fails after that tombstone, the object is already deleted while its
chunks may remain, and the failure is reported as the typed `Error.purgeFailed`
naming the object, never as success. JO2 states this relation over a
caller-supplied fake broker.

## The fourteen scenarios

| scenario | driver | fixture | what a passing run shows |
| --- | --- | --- | --- |
| JO1, object operations | `JetStreamObjectContract.lean` | an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store directory | the created bucket's stream settings; a 300 KiB object stored as chunks of 131072, 131072 and 45056 bytes; `get` returning the submitted bytes and digest; `list` holding the object before deletion and nothing after; and `delete` removing the chunks and tombstoning the metadata, with affirmative pre-delete controls for both absence detectors |
| JO2, failed chunk purge | `JetStreamObjectPurgeFailureContract.lean` | a caller-supplied fake `Nats.JetStream.Object.Broker`; no broker process, socket or external file | `delete` returning `Error.purgeFailed` naming the object, after a tombstone publication whose decoded payload is a deleted zero-byte zero-chunk record and which is placed before the purge request to `$JS.API.STREAM.PURGE.OBJ_jo2`; a success control returns `.ok ()` with the same order |
| JO3, metadata watch | `JetStreamObjectWatchContract.lean` | the isolated real broker | a `.new` metadata watch delivering the put of `jo3-object`, its delete, and a later put of `jo3-sentinel` as typed `Watch.Entry` values, with each mutation confirmed in `list` before the pull and the watch stopped afterwards |
| JO4, bucket lifecycle | `JetStreamObjectBucketLifecycleContract.lean` | the isolated real broker plus a second LeanIn observer issuing raw stream-info and stream-update requests | `bucketStatus` reporting the creation's settings and the stored object's state; `updateBucket` applying the requested max bytes while `allow_rollup_hdrs` and a seeded `description` survive; `deleteBucket` leaving the stream reported not found to the independent observer |
| JO5, link metadata | `JetStreamObjectLinkContract.lean` | the isolated real broker | `link` and `bucketLink` storing targets readable through public `metadata`: an object link carrying `some targetName` and a bucket link carrying `none`, both naming the supplied target bucket |
| JO6, seal refusal | `JetStreamObjectSealContract.lean` | the isolated real broker | `seal` succeeding and a later `put` returning exactly `Error.api` with status `400` and error code `some 10109`, the sealed-stream refusal, while the stored message count and last sequence are unchanged across it |
| JO7, metadata update | `JetStreamObjectMetadataUpdateContract.lean` | the isolated real broker | `update` replacing the description and user-metadata map; the reread metadata reporting the supplied values while `nuid`, `size`, `chunks` and `digest` stay unchanged; and the bucket's message count and first sequence preserved with `last_seq` advanced by exactly one |
| JO8, link get semantics | `JetStreamObjectLinkGetContract.lean` | the isolated real broker | `get` following a source-to-middle-to-target object-link chain across three buckets and returning the exact 96-byte target payload; a bucket link refused as `Error.linkObject` naming that link; and two mutually targeting links terminating in `Error.linkObject` rather than content or a hang |
| JO9, streamed transfer | `JetStreamObjectStreamedTransferContract.lean` | the isolated real broker plus caller-supplied `Source` and `Sink` callbacks | `putFromSource` storing a 300 KiB object from a source yielding 4093-byte pieces (neither requested nor supplied more than 131072 bytes), the broker storing chunks of 131072, 131072 and 45056 bytes, and `getToSink` delivering the same blocks and whole digest while returning the stored metadata; sink controls refuse a corrupted block and an oversized block |
| JO10, object info | `JetStreamObjectInfoContract.lean` | the isolated real broker plus a raw `STREAM.MSG.GET` observation | `info` returning the document public `metadata` returns beside three ordered `ChunkInfo` entries with indices 0–2, the object's chunk subject, strictly increasing sequences, sizes 131072, 131072 and 45056 and per-chunk digests matching `chunkify` of the payload; the first entry agrees with the broker's stored first chunk, and a missing name returns `Error.missingObject` |
| JO11, resumable upload | `JetStreamObjectResumeContract.lean` | the isolated real broker plus deterministic failing and continuation `Source` values | in two buckets, a first `putFromSource` acknowledges one chunk and fails with `Error.source`, leaving one orphan chunk and no metadata; `resumeUpload` completes by `ResumePoint.index 1` and by the stored chunk's per-chunk digest, publishing only chunks 1 and 2 and the metadata, leaving exactly three chunks with the submitted bytes and digest, which public `get` returns |
| JO12, resume refusal | `JetStreamObjectResumeRefusalContract.lean` | the isolated real broker for the missing-prefix, stored-prefix-at-index-0 and untouched-prefix cases, plus a caller-supplied fake `Broker` for the unsupported-response and listed-prefix cases | after a raw subject-filtered purge removes the stored prefix, `resumeUpload` returns `Error.resumeRefused` naming the stored chunk subject and publishes nothing; on a stored one-chunk prefix, `ResumePoint.index 0` returns `Error.resumeRefused` naming the subject with no publication and the stored chunk count unchanged, while `ResumePoint.index 1` on the same upload completes with 307200 bytes, 3 chunks and the submitted digest; an untouched prefix completes; a fake reply omitting `state.subjects` returns `Error.resumeRefused` with no captured publication, while a fake listing the subject completes without republishing chunk 0 |
| JO13, digest mismatch | `JetStreamObjectDigestMismatchContract.lean` | the isolated real broker plus a wrapper around the real `Broker` that flips one byte of the second chunk before storage | `getToSink` on the corrupted object returns `Error.digestMismatch` with the metadata digest as expected and the corrupted stored digest as actual, after delivering the three stored blocks within the chunk bound; `get` returns the same typed mismatch; an uncorrupted control object succeeds through both reads |
| JO14, domain API prefix | `JetStreamObjectJO14Contract.lean` | the isolated real broker configured `jetstream { domain: JO14DOM }` with `-DV`, plus a domain-configured bridge and `JetStreamObjectTcp.clientFor` at `$JS.JO14DOM.API` | bucket lifecycle, object put/get/metadata/info/list/link/update/delete/seal, and metadata watch fetch all bind typed outcomes; the trace binds exact configured `$JS.JO14DOM.API...` API and `CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH` fetch subjects, the server mapping to `$JS.API...`, `$O.JO14B.M.<name>`/`$O.JO14B.C.<nuid>` data subjects, exact rollup headers, payload/digest bytes and the parsed `$JS.ACK` stream/consumer/sequence (no domain-token form claim); a same-run default-prefix control on its own connection sends exact `$JS.API...` requests with equal bodies and observes the same stored payload and metadata |

The fixtures differ on purpose, and so does what their runs establish. JO1,
JO3–JO11, JO13 and JO14 are broker observations: their relations bind submitted input
to the broker's own returns and stored messages, and their broker facts are
scoped to `nats-server` v2.15.3 with JetStream enabled and a temporary store —
not to another version, another configuration, or a cluster. JO14's
domain-configured server also accepts `$JS.API` on its default account, so it
binds the configured connection's traced wire subjects with a same-run
default-prefix control, and its parsed acknowledgement check claims no
domain-token form. JO12's three
real-broker cases — missing-prefix refusal, stored-prefix-at-index-0 refusal
with its index-1 control, and the untouched-prefix control — are broker
observations, while its unsupported-response and listed-prefix-control cases
observe the client's own seam over a caller-supplied fake `Broker`. JO2
observes the client's own failure path over the `Broker`
seam: it is not a broker observation and makes no claim about a server. Each
contract states its actor, boundary, given input and observable outcome.

Every driver asserts on typed results and decoded values; none reads printed
output. The `PASS`/`FAIL` line reports the result and nothing more.

## Running it

Run from the flake's shell at the repository root. The script resolves the
example's own directory, so the working directory is the root:

```bash
nix develop -c bash examples/jetstream-object/scripts/test.sh JO1
nix develop -c bash examples/jetstream-object/scripts/test.sh JO2
nix develop -c bash examples/jetstream-object/scripts/test.sh JO3
nix develop -c bash examples/jetstream-object/scripts/test.sh JO4
nix develop -c bash examples/jetstream-object/scripts/test.sh JO5
nix develop -c bash examples/jetstream-object/scripts/test.sh JO6
nix develop -c bash examples/jetstream-object/scripts/test.sh JO7
nix develop -c bash examples/jetstream-object/scripts/test.sh JO8
nix develop -c bash examples/jetstream-object/scripts/test.sh JO9
nix develop -c bash examples/jetstream-object/scripts/test.sh JO10
nix develop -c bash examples/jetstream-object/scripts/test.sh JO11
nix develop -c bash examples/jetstream-object/scripts/test.sh JO12
nix develop -c bash examples/jetstream-object/scripts/test.sh JO13
nix develop -c bash examples/jetstream-object/scripts/test.sh JO14
```

`scripts/test.sh` selects the driver from its first argument, JO1 by default
(`:135-211`), and builds the package first (`:242-245`). Every broker-backed
driver — JO1, JO3–JO14 — starts an isolated broker, takes its kernel-chosen port
from the readiness line, and passes that port to the driver as its first
argument and in `NATS_JETSTREAM_OBJECT_PORT` (`:247-303`); JO14 additionally
runs its broker with `jetstream { domain: JO14DOM }` and `-DV`, passing
`NATS_JETSTREAM_OBJECT_BROKER_LOG` so its driver parses the trace, and no
other selector sets that variable; JO2 starts no broker
and takes no port (`:304-311`). The broker-backed paths build the selected
native driver and run `.lake/build/bin/<driver>` under a 120-second timeout;
JO2 remains the core-only `lake env lean --run` path. The exit trap removes the
broker process and the store directory on every path out, including an
interrupted run (`:226-240`). An unknown selector exits 2, and an absent driver
fails the run (`:207-210`, `:290-294`, `:305-308`), so a wrong selector cannot
pass as a build-only success.

A passing run prints one `PASS` line and exits `0`; a failure prints `FAIL` with
the failed case and the observed values and exits `1`. The broker-backed runs
print the broker's `--version` line first (`:250`).

To build only the adapter, change into the example's directory — it has no flake
of its own — and select the repository's flake:

```bash
cd examples/jetstream-object
nix develop ../.. -c lake build
```

A broker-backed scenario driver is a native non-default target; the script
builds the selected one and runs it. JO1's Running section gives the direct
form for an already-started broker, which passes that broker's port as the
driver's first argument
(`examples/jetstream-object/tests/JO1-jetstream-object-operations.contract.md:144-158`);
JO2's takes no port
(`examples/jetstream-object/tests/JO2-jetstream-object-purge-failure.contract.md:90-101`).
JO3–JO14 each start through the same selector with their contract's own Running
section.

The workspace gate runs JO1–JO14 as separate steps
(`scripts/check.sh:215-241`) beside the JetStream KV example's fourteen
(`scripts/check.sh:187-213`). Each selector runs through `scripts/test.sh`.

## See also

- `tests/JO1-jetstream-object-operations.contract.md` through
  `tests/JO14-jetstream-object-domain-api-prefix.contract.md` for the fourteen
  contracts, their fixtures and the observed-facts sections.
- `examples/jetstream-kv/README.md` for the sibling key-value bucket client and
  its fourteen live scenarios.
- `Nats/JetStream/Object/Transfer.lean` for the streaming and resumable-upload
  values and pure rules.
- `Nats/JetStream/Object/Client.lean` for the exchange sequence of each
  operation, `Nats/JetStream/ApiPrefix.lean` for the API-root value, and
  `Nats/JetStream/Get.lean` for the shared message-get request and
  typed response the client reads metadata and chunks through.
