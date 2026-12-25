# A JetStream object info lists the stored chunks and the object digest

### JO10 — object info reports the metadata document and its ordered stored chunks

JO10 states that a caller can inspect a stored multi-chunk object through
`info` and receive the object's public metadata document together with an
ordered listing of its stored chunks, each carrying its index, stream
sequence, chunk subject, size and per-chunk digest; that the listing agrees
with the broker's own stored chunk messages; and that inspecting a missing name
returns the typed missing-object outcome naming it.

- **Actor:** a caller running the JO10 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `put`, `info` and
  `metadata` — with the `JetStreamObjectTcp` LeanIn adapter.
- **Boundary:** one real LeanIn transport connected to the isolated
  `nats-server` JetStream process the fixture harness starts. Raw
  `STREAM.MSG.GET` requests travel the same transport for the independent
  broker observation. The process binds only to `127.0.0.1`; nothing reaches
  an external network service, and no fake broker stands in for the server.
- **Given:** an initially empty temporary store; bucket `jo10`; the submitted
  object `jo10-object` whose deterministic 300 KiB payload has byte `i % 251`
  at index `i` and pinned chunk sizes 131072, 131072 and 45056, so the
  distinct per-chunk bytes make each chunk's digest bind its position; and
  the absent name `jo10-missing`.
- **When:** the caller runs `info` once for `jo10-object` and once for
  `jo10-missing`.
- **Then:** every assertion below is a structured value assertion over a
  returned value or a decoded broker reply.

1. `put` returns metadata carrying the submitted byte count 307200, the chunk
   count 3 and the whole-content digest
   `Nats.JetStream.Object.digest` of the submitted payload.
2. Public `metadata` returns the stored object's document.
3. `info` on `jo10-object` succeeds and its `ObjectInfo.document` equals the
   document public `metadata` returned. The document's `objectMeta` carries
   the stored object's `name`, `bucket`, `nuid`, `size`, `chunks` and
   `digest`.
4. `ObjectInfo.chunks.size` equals the document's chunk count 3.
5. The listing entries carry indices `0`, `1` and `2`, every entry carries the
   object's chunk subject `$O.jo10.C.<returned-nuid>`, their stream sequences
   are strictly increasing, and their sizes are `[131072, 131072, 45056]`,
   equal to the sizes of `Nats.JetStream.Object.chunkify` of the submitted
   payload.
6. Each entry's digest equals `Nats.JetStream.Object.digest` of the
   corresponding chunk from `Nats.JetStream.Object.chunkify` of the submitted
   payload, in order.
7. As an affirmative control, a raw `STREAM.MSG.GET` on the object's chunk
   subject returns the first stored chunk, whose subject, stream sequence
   converted from `UInt64` to `Nat`, byte size and digest equal the first
   listing entry's fields.
8. `info` on `jo10-missing` returns exactly
   `Nats.JetStream.Object.Client.Error.missingObject` naming `jo10-missing`.
9. The driver emits one `PASS` line when every assertion holds. On a failure
   it emits `FAIL` with the observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** a stored object's metadata records only the aggregate size, chunk
count and whole-object digest, while the chunks live as separate stream
messages. A caller inspecting an object needs each stored chunk's position,
sequence, subject, size and digest bound to the metadata document and to the
broker's own stored messages, so the listing can be trusted to describe what
the broker holds rather than recomputed from the submitted bytes. The typed
missing-object outcome keeps an absent name distinct from an object whose
chunks cannot be listed.

## Fixture

`JetStreamObjectInfoContract.lean` is the scenario driver. It starts one
`TransportBridge.Client` for the broker the harness supplies and builds the
object client over the `JetStreamObjectTcp` adapter, so every public operation
travels the real transport. It creates bucket `jo10`, stores the submitted
object through public `put`, reads its document through public `metadata` and
its listing through public `info`, and compares the listing against the
submitted payload's chunking. Its independent broker observation uses the same
transport: raw `STREAM.MSG.GET` with `next_by_subj` on the object's chunk
subject reads the first stored chunk and compares its subject, sequence, size
and digest against the first listing entry.

`scripts/test.sh JO10` builds the example package and the native driver target,
starts the isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary
store>` — takes the kernel-chosen port from the server's readiness line, and
passes it to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, then removes the broker and the store directory
on exit. An unknown selector returns status 2.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO10

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the observed values and exits `1`.
