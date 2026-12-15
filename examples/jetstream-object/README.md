# JetStream object store

A client for a JetStream object store — one metadata message plus a sequence of
content chunks — and the eight scenarios that state what its operations do,
from a multi-chunk object's lifecycle against a real broker through link
resolution, sealing, metadata updates and the bucket lifecycle.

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
  `Nats.JetStream.Object.Chunk` owns the chunk subject, the chunking rule and
  the content digest, and implements SHA-256 in Lean, because the core takes no
  cryptography dependency (`Nats/JetStream/Object/Chunk.lean:34`, `:43-59`,
  `:165-186`).
- **The client.** `Nats.JetStream.Object.Client` is transport-neutral. Its
  `Broker` record is a `request`, a `publish`, an acknowledged `publishAck` and
  a bounded `pullBatch` (`Nats/JetStream/Object/Client.lean:103`). The public
  operations are written against that record: client construction and bucket
  lifecycle (`create`, `createBucket`, `bucketStatus`, `updateBucket`, `seal`,
  `deleteBucket` at `:296`, `:393`, `:454`, `:520`, `:543`, `:559`), content
  (`put`, `metadata`, `get`, `list`, `delete` at `:608`, `:733`, `:869`,
  `:980`, `:1081`), links and annotation (`link`, `bucketLink`, `update` at
  `:1163`, `:1184`, `:1213`), and the metadata watch (`watch`, `watchNext`,
  `stopWatch` at `:1348`, `:1380`, `:1396`). The layer's failures are its own
  typed `Error` (`:165-209`), and `Error.message` renders one in words naming
  the state a caller can act on (`:222-260`).

`JetStreamObjectTcp.lean` is the example's adapter and its default target. It
supplies the `Broker` from an already-started `TransportBridge.Client`,
mapping that client's request, publish, acknowledged publish and pull
operations onto the seam (`:53-71`); it maps a request that produced no
message — a deadline, no responder, or a close before the answer — to words
rather than to an empty reply (`JetStreamObjectTcp.lean:31-40`), and builds the
client through the core's factory, which validates the bucket as one subject
token (`:77-79`; `Nats/JetStream/Object/Client.lean:290-302`). The adapter
sequences no object operation and classifies no broker error; both stay in the
core client.

## An object in the store

- The bucket is the stream `OBJ_<bucket>` over `$O.<bucket>.M.>` and
  `$O.<bucket>.C.>`, with `allow_rollup_hdrs` on, `limits` retention and `new`
  discard (`Nats/JetStream/Object/Client.lean:15-53` states the broker facts
  these paths rest on, including the acknowledged publication a sealed stream
  refuses and the link document's shape).
- An object's metadata lives at `$O.<bucket>.M.<name>`, where `<name>` is the
  padded base64url of the object name's UTF-8 bytes
  (`Nats/JetStream/Object/Meta.lean:158`), so a slash, whitespace or non-ASCII
  character in the name cannot change the subject's shape.
- Its chunks all live at `$O.<bucket>.C.<nuid>`, where `nuid` is the metadata's
  own identifier; their stream-sequence order is the object's byte order
  (`Nats/JetStream/Object/Chunk.lean:34`).
- A chunk holds at most 131072 bytes, and every chunk but the last is exactly
  that size. The digest is one SHA-256 over the complete content, not a digest
  per chunk, written as `SHA-256=` followed by the padded base64url of the 32
  digest bytes. JO1 checks the chunk count and sizes separately and asserts that
  the digest of the bytes assembled from broker-read chunks equals the `digest`
  field returned by `put`
  (`examples/jetstream-object/tests/JO1-jetstream-object-operations.contract.md:34-45`).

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
JO8 states this surface across three buckets, a bucket link and a two-link
cycle.

## JO2's tested failure: the tombstone precedes a failed chunk purge

`delete` publishes the tombstone first and purges the chunks afterwards. When
the purge fails after that tombstone, the object is already deleted while its
chunks may remain, and the failure is reported as the typed `Error.purgeFailed`
naming the object, never as success. JO2 states this relation over a
caller-supplied fake broker.

## The eight scenarios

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

The fixtures differ on purpose, and so does what their runs establish. JO1 and
JO3–JO8 are broker observations: their relations bind submitted input to the
broker's own returns and stored messages, and their broker facts are scoped to
`nats-server` v2.15.3 with JetStream enabled and a temporary store — not to
another version, another configuration, or a cluster. JO2 observes the client's
own failure path over the `Broker` seam: it is not a broker observation and
makes no claim about a server. Each contract states its actor, boundary, given
input and observable outcome.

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
```

`scripts/test.sh` selects the driver from its first argument, JO1 by default
(`:79-125`), and builds the package first (`:147-150`). Every broker-backed driver
— JO1 and JO3–JO8 — starts an isolated broker, takes its kernel-chosen port
from the readiness line, and passes that port to the driver as its first
argument and in `NATS_JETSTREAM_OBJECT_PORT` (`:152-198`); JO2 starts no broker
and takes no port (`:199-205`). The broker-backed paths build the selected
native driver and run `.lake/build/bin/<driver>` under a 120-second timeout;
JO2 remains the core-only `lake env lean --run` path. The exit trap removes the
broker process and the store directory on every path out, including an
interrupted run (`:127-145`). An unknown selector exits 2, and an absent driver
fails the run (`:121-124`, `:191-195`, `:200-203`), so a wrong selector cannot
pass as a build-only success.

A passing run prints one `PASS` line and exits `0`; a failure prints `FAIL` with
the failed case and the observed values and exits `1`. The broker-backed runs
print the broker's `--version` line first (`:155`).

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
JO3–JO8 each start through the same selector with their contract's own Running
section.

The workspace gate runs JO1-JO8 as separate steps
(`scripts/check.sh:186-200`) beside the JetStream KV example's ten
(`scripts/check.sh:166-184`). Each selector runs through `scripts/test.sh`.

## See also

- `tests/JO1-jetstream-object-operations.contract.md` through
  `tests/JO8-jetstream-object-link-get.contract.md` for the eight contracts,
  their fixtures and the observed-facts sections.
- `examples/jetstream-kv/README.md` for the sibling key-value bucket client and
  its ten live scenarios.
- `Nats/JetStream/Object/Client.lean` for the exchange sequence of each
  operation, and `Nats/JetStream/Get.lean` for the shared message-get request and
  typed response the client reads metadata and chunks through.
