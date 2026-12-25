# A JetStream object transfers chunk at a time from a byte source to a byte sink

### JO9 — streamed put from a source and get to a sink with bounded chunk blocks

JO9 states that a caller can store a multi-chunk object from a caller-supplied
`Source` that yields it in non-aligned pieces and read it back into a
caller-supplied `Sink` one chunk at a time, with the broker's stored chunks,
the returned metadata, the sink's blocks and both incremental digests bound to
the submitted payload, and with the source never asked for more than one chunk
and the sink never supplied more than one chunk.

- **Actor:** a caller running the JO9 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `putFromSource` and
  `getToSink` — with the `JetStreamObjectTcp` LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. The caller's
  `Source` and `Sink` callbacks stand at the object client's streaming seam,
  and raw `STREAM.INFO` and `STREAM.MSG.GET` requests travel the same transport
  for the independent broker observations. The process binds only to
  `127.0.0.1`; nothing reaches an external network service, and no fake broker
  stands in for the server.
- **Given:** an initially empty temporary store; bucket `jo9`; the submitted
  object `jo9-object` whose deterministic 300 KiB payload has byte
  `(37 * i + 11) % 256` at index `i` and pinned chunk sizes 131072, 131072 and
  45056; a source that yields the payload in 4093-byte pieces ending in a
  225-byte piece, capped by each request, and that records the largest size it
  was asked for; and a sink that records each supplied block and its size,
  compares it against the next expected slice of the submitted payload within
  the chunk-size bound, and updates its byte count and incremental SHA-256
  state.
- **When:** the caller runs `putFromSource` once for `jo9-object` and then
  `getToSink` once for `jo9-object`.
- **Then:** every assertion below is a structured value assertion over a
  returned value, a decoded broker reply or a recorded callback block.

1. `putFromSource` returns a complete outcome whose metadata carries the
   submitted byte count 307200, the chunk count 3 (equal to
   `Nats.JetStream.Object.chunkCount` of the submitted payload), and the
   whole-content digest `Nats.JetStream.Object.digest` of the submitted
   payload.
2. The largest size the source was asked for is at most 131072 bytes, the
   fixed chunk size.
3. Raw filtered `STREAM.INFO` for `$O.jo9.C.<returned-nuid>` lists exactly that
   subject and reports the returned metadata's 3 messages.
4. Raw broker chunk reads on `$O.jo9.C.<returned-nuid>` each carry that subject,
   have strictly increasing stream sequence numbers, and have payload sizes
   `[131072, 131072, 45056]` in sequence order, equal to the chunking of the
   submitted payload. The bytes assembled from those broker-read payloads equal
   the submitted payload byte for byte, and their digest equals the digest the
   metadata returned.
5. `getToSink` returns metadata whose `name`, `bucket`, `nuid`, `size`,
   `chunks` and `digest` equal the fields `putFromSource` returned; the sink
   recorded no slice or size mismatch; the blocks the sink received have sizes
   `[131072, 131072, 45056]`, each at most 131072 bytes (and the largest at
   most 131072), assemble to the submitted payload byte for byte, and total
   the submitted byte count; and the sink's incremental digest equals the
   submitted payload's digest.
6. The sink's own controls, using a fresh sink of the same implementation,
   accept the correct first chunk and refuse a block whose first byte is
   flipped and a block of 131073 bytes that exceeds the chunk size.
7. The driver emits one `PASS` line when every assertion holds. On a failure
   it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** a streamed transfer exists so an object larger than the working
buffer can be written and read without holding it whole, while the broker
still stores the fixed 128 KiB chunks and the whole-content digest. Binding
the submitted payload to the source's requested sizes, the broker's stored
chunk layout, the sink's received blocks and both hash states shows that the
chunk-at-a-time boundary preserves the bytes and the digest rather than
delivering a re-split or truncated copy. The source and sink controls keep the
bound checks from passing on a path that never observes the callbacks.

## Fixture

`JetStreamObjectStreamedTransferContract.lean` is the scenario driver. It
starts one `TransportBridge.Client` for the broker the harness supplies and
builds the object client over the `JetStreamObjectTcp` adapter, so every public
operation travels the real transport. The source reads from the submitted
payload by offset in 4093-byte pieces, records every requested size, and
returns an empty array at end of input. The sink records each supplied block,
its size and its expected-slice comparison against the submitted payload, and
hashes the block with the incremental SHA-256 state. Its own broker
observations use the same transport: filtered `STREAM.INFO` for the chunk
subject count and `STREAM.MSG.GET` with `next_by_subj` and the previous
sequence plus one for the stored chunks.

`scripts/test.sh JO9` builds the example package and the native driver target,
starts the isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary
store>` — takes the kernel-chosen port from the server's readiness line, and
passes it to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, then removes the broker and the store directory
on exit. An unknown selector returns status 2.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO9

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
