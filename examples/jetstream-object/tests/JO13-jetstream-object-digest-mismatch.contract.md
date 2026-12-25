# A JetStream object download refuses a corrupted stored chunk as a typed digest mismatch

### JO13 — streamed and whole-object download of a corrupted stored chunk

JO13 states that when a stored object's bytes no longer match the digest its
metadata records, the public streamed download `getToSink` returns the typed
`Error.digestMismatch` carrying the metadata's expected digest and the digest
of the corrupted stored bytes, after delivering the stored blocks to the sink
without exceeding the chunk size, and that the whole-object `get` returns the
same typed mismatch; an uncorrupted control object stored and read through the
same path succeeds with matching bytes and digest.

- **Actor:** a caller running the JO13 driver through the public
  `Nats.JetStream.Object.Client` API — `create`, `createBucket`,
  `putFromSource`, `getToSink` and `get` — with the `JetStreamObjectTcp`
  LeanIn adapter, and with a deterministic wrapper around the real
  `Nats.JetStream.Object.Broker` that flips one byte of the second chunk
  payload before the broker stores it.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The corrupting
  wrapper sits at the caller-supplied `Broker` seam; raw `STREAM.INFO` and
  `STREAM.MSG.GET` requests travel the same transport for the independent
  broker observations. The process binds only to `127.0.0.1`; nothing reaches
  an external network service.
- **Given:** an initially empty temporary store; bucket `jo13`; the
  deterministic 300 KiB payload whose byte at index `i` is `(37 * i + 11) % 256`
  and whose pinned chunk sizes are 131072, 131072 and 45056; the corrupted
  object `jo13-corrupted` stored through the wrapper that flips the byte at the
  start of the second 131072-byte chunk, while its metadata digest stays the
  original payload's digest; the control object `jo13-control` stored without
  corruption; and a sink recording each supplied block's size and incremental
  digest.
- **When:** the caller runs `getToSink` and `get` on `jo13-corrupted`, and
  `getToSink` and `get` on `jo13-control`.
- **Then:** every assertion below is a structured value assertion over a
  returned value, a decoded broker reply or a recorded sink block.

1. Both objects' `putFromSource` outcomes are complete and carry the original
   payload's digest as their metadata digest, and the corrupted payload's
   digest differs from that original digest.
2. Raw broker observation of `jo13-corrupted`: the last metadata message on the
   metadata subject computed by `Nats.JetStream.Object.metaSubjectFor "jo13"
   "jo13-corrupted"` decodes as object metadata whose digest is the original
   payload's digest; raw filtered `STREAM.INFO` for
   `$O.jo13.C.<returned-nuid>` lists exactly that subject and reports 3
   messages; raw broker chunk reads carry that subject, strictly increasing
   stream sequences and sizes `[131072, 131072, 45056]`, and assemble to the
   corrupted payload byte for byte, whose digest is the corrupted stored
   digest.
3. Raw broker observation of the control object establishes the same chunk
   layout and that its chunks assemble to the submitted payload byte for byte,
   whose digest is the original digest.
4. `getToSink` on `jo13-corrupted` returns exactly
   `Nats.JetStream.Object.Client.Error.digestMismatch expected actual`, where
   `expected` equals the original payload's digest (the stored metadata's
   digest) and `actual` equals the digest of the corrupted bytes assembled from
   the broker's stored chunks. The sink received the stored blocks before the
   mismatch: its block sizes are `[131072, 131072, 45056]`, each at most 131072
   bytes, they assemble to the corrupted stored bytes, total 307200 bytes, and
   their incremental digest equals the corrupted stored digest.
5. `get` on `jo13-corrupted` returns the same typed `digestMismatch` with the
   same `expected` and `actual` values.
6. `getToSink` on `jo13-control` succeeds with metadata whose `name`,
   `bucket`, `nuid`, `size`, `chunks` and `digest` equal the control object's
   `putFromSource` metadata, and its sink receives the three stored blocks
   assembling to the submitted payload with the original digest.
7. `get` on `jo13-control` succeeds with data equal to the submitted payload
   byte for byte and the same metadata fields.
8. The driver emits one `PASS` line when every assertion holds. On a failure
   it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** a chunk stored at the broker can be damaged or altered after the
metadata was written, and a download that reported success would hand the
caller bytes whose digest disagrees with the object's metadata. The mismatch
must be the typed outcome naming both the expected metadata digest and the
observed digest, and the streamed download must deliver the stored blocks
chunk at a time without buffering the whole object. The uncorrupted control
stored and read through the same paths proves the mismatch arises from the
altered stored bytes rather than from the download path rejecting every
object, and the raw broker observations bind the expected digest to the stored
metadata and the observed digest to the stored chunks.

## Fixture

`JetStreamObjectDigestMismatchContract.lean` is the scenario driver. It starts
one `TransportBridge.Client` for the broker the harness supplies. The control
client is built through `JetStreamObjectTcp` over the real broker seam; the
corrupted client is built through public `Nats.JetStream.Object.Client.create`
over a wrapper whose `publish` and `publishAck` flip the first byte of the
second chunk payload published on `$O.jo13.C.>` before passing it to the real
broker, and pass metadata and everything else through unchanged. Both objects
are stored through public `putFromSource` from a deterministic 4093-byte-piece
source. The driver reads the corrupted object's stored metadata and both
objects' stored chunks back over raw `STREAM.INFO` and `STREAM.MSG.GET` on the
same transport, then exercises `getToSink` and `get` on the corrupted object
and on the control through the public API.

`scripts/test.sh JO13` builds the example package and the native driver target,
starts the isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary
store>` — takes the kernel-chosen port from the server's readiness line, and
passes it to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, then removes the broker and the store directory
on exit. An unknown selector returns status 2.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO13

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
