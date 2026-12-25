# A JetStream object resumes an interrupted upload from its stored chunk prefix by index and by digest

### JO11 — resumable upload completes from stored chunks by index and by per-chunk digest without duplicating the prefix

JO11 states that a caller who stores a multi-chunk object through
`putFromSource` and whose source fails after one acknowledged chunk can resume
that recorded upload through `resumeUpload` either by the stored prefix's chunk
index or by the stored chunk's per-chunk digest, and that either resume
publishes only the remaining chunks and the metadata, leaving exactly three
chunks on the broker with the submitted bytes and digest.

- **Actor:** a caller running the JO11 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `putFromSource`,
  `resumeUpload`, `ResumePoint` and `get` — with the `JetStreamObjectTcp`
  LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The caller's
  deterministic sources supply the uploaded bytes, and raw `STREAM.INFO` and
  `STREAM.MSG.GET` requests travel the same transport for the independent
  broker observations. The process binds only to `127.0.0.1`; nothing reaches
  an external network service, and no fake broker stands in for the server.
- **Given:** an initially empty temporary store and two independent buckets,
  `jo11-index` and `jo11-digest`, each with its own object
  (`jo11-index-object` and `jo11-digest-object`) and its own copy of the
  deterministic 300 KiB payload whose byte at index `i` is `i % 251` and whose
  pinned chunk sizes are 131072, 131072 and 45056, so the three chunks have
  distinct per-chunk digests. In each bucket a first `putFromSource` reads one
  131072-byte chunk and is then given a source error, leaving one orphan chunk
  on the object's chunk subject and no metadata.
- **When:** case A calls `resumeUpload` with `ResumePoint.index 1` and a
  continuation source yielding the bytes from offset 131072; case B calls
  `resumeUpload` with `ResumePoint.digest` naming the actual per-chunk digest
  of the stored first chunk and the same continuation source.
- **Then:** every assertion below is a structured value assertion over a
  returned value, a decoded broker reply or a recorded source state.

1. The first `putFromSource` in each case returns an incomplete outcome whose
   error is `Nats.JetStream.Object.Client.Error.source` naming the fixed source
   failure, and whose `Upload` records the submitted bucket and object name,
   the acknowledged byte count 131072, and exactly one chunk record with index
   `0`, size 131072 and digest equal to `Nats.JetStream.Object.chunkDigest` of
   the submitted payload's first chunk.
2. Before the resume, raw filtered `STREAM.INFO` for
   `$O.<bucket>.C.<returned-nuid>` lists exactly that subject and reports 1
   stored message; raw `STREAM.MSG.GET` with `last_by_subj` on the object's
   metadata subject reports no message; and, as an affirmative control, raw
   `STREAM.MSG.GET` with `next_by_subj` on the chunk subject returns the stored
   first chunk whose subject, size 131072, bytes and digest equal the submitted
   payload's first chunk and its recorded per-chunk digest.
3. In both cases `resumeUpload` returns a complete outcome whose metadata
   carries the submitted name, bucket and the incomplete upload's `nuid`, byte
   count 307200, chunk count 3 and the whole-content digest of the submitted
   payload; the continuation source supplied exactly the 176128 bytes after the
   stored prefix and was never asked for more than 131072 bytes.
4. In both cases raw filtered `STREAM.INFO` for the object's chunk subject
   reports 3 stored messages on exactly that subject, so the prefix was not
   duplicated; raw `STREAM.MSG.GET` reads exactly three chunks in stream
   sequence order, the first chunk keeps the stream sequence and bytes it had
   before the resume, their sizes are `[131072, 131072, 45056]`, their assembled
   bytes equal the submitted payload, and their digest equals the metadata
   digest.
5. In both cases raw `STREAM.MSG.GET` with `last_by_subj` on the metadata
   subject now returns a stored message whose decoded metadata carries the
   submitted name, bucket, the incomplete upload's `nuid`, byte count 307200,
   chunk count 3 and whole-object digest.
6. In both cases public `get` returns metadata matching the completed metadata's
   name, bucket, `nuid`, size, chunks and digest, bytes equal to the submitted
   payload byte for byte, and the submitted digest.
7. In case B the `ResumePoint.digest` supplied is the per-chunk digest computed
   from the submitted payload's first chunk, equals the recorded first chunk's
   digest and the raw stored first chunk's digest, and is distinct from the
   digests of the second and third chunks; the resume continues at chunk 1.
8. The driver emits one `PASS` line when every assertion holds. On a failure it
   emits `FAIL` with the observed values and exits `1`. These output conventions
   report the result only; no assertion matches output text to establish any
   relation above.

**Why:** a streamed upload can stop after publishing some chunks and before its
metadata, leaving orphan chunk messages on the object's chunk subject. A
resumable upload must verify the already stored prefix and publish only the
remaining chunks, whether the caller names that prefix by its chunk index or by
the digest of its last stored chunk, so the object completes once with the
submitted bytes and whole-object digest and the stored prefix is neither lost
nor duplicated.

## Fixture

`JetStreamObjectResumeContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds an
object client over the `JetStreamObjectTcp` adapter for each bucket, so every
public operation travels the real transport. Its failing source yields the
submitted payload's first chunk on its first request and returns the fixed
source error afterwards; its continuation source starts at offset 131072 and
yields at most the requested bytes up to the end of the submitted payload,
recording the largest request and the bytes served. Its independent broker
observations use the same transport: filtered `STREAM.INFO` for the chunk
subject count, `STREAM.MSG.GET` with `last_by_subj` for the metadata subject,
and `STREAM.MSG.GET` with `next_by_subj` and the previous sequence plus one for
the stored chunks.

`scripts/test.sh JO11` builds the example package and the native driver target,
starts the isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary
store>` — takes the kernel-chosen port from the server's readiness line, and
passes it to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, then removes the broker and the store directory
on exit. An unknown selector returns status 2.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO11

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
