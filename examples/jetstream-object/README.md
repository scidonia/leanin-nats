# JetStream object store

A client for a JetStream object store — one metadata message plus a sequence of
content chunks — and the two scenarios that state what its operations do: a
multi-chunk object's lifecycle against a real broker, and a delete whose chunk
purge fails after the tombstone is published.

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
  (`Nats/JetStream/Object/Meta.lean:91`, `:117`, `:138`).
  `Nats.JetStream.Object.Chunk` owns the chunk subject, the chunking rule and
  the content digest, and implements SHA-256 in Lean, because the core takes no
  cryptography dependency (`Nats/JetStream/Object/Chunk.lean:16`, `:34`,
  `:43-55`, `:181-185`).
- **The client.** `Nats.JetStream.Object.Client` is transport-neutral. Its
  `Broker` record is one `request` operation and one `publish` operation
  (`Nats/JetStream/Object/Client.lean:69`), and `create`, `createBucket`, `put`,
  `get`, `list` and `delete` are written against that record (`:203`, `:263`,
  `:314`, `:457`, `:585`, `:686`). The layer's failures are its own typed
  `Error`, and `Error.message` renders one in words naming the state a caller
  can act on (`Nats/JetStream/Object/Client.lean:96-131`, `:143-166`).

`JetStreamObjectTcp.lean` is the example's adapter and its default target. It
supplies the `Broker` from an already-started `Nats.Transport.TCP.Client`
(`:43`), maps a request that produced no message — a deadline, no responder, or
a close before the answer — to words rather than to an empty reply
(`JetStreamObjectTcp.lean:26-52`), and builds the client through the core's
factory, which validates the bucket as one subject token (`:54-60`;
`Nats/JetStream/Object/Client.lean:197-209`). The adapter sequences no object
operation and classifies no broker error; both stay in the core client.

## An object in the store

- The bucket is the stream `OBJ_<bucket>` over `$O.<bucket>.M.>` and
  `$O.<bucket>.C.>`, with `allow_rollup_hdrs` on, `limits` retention and `new`
  discard (`Nats/JetStream/Object/Client.lean:14-31` states the broker facts
  these paths rest on).
- An object's metadata lives at `$O.<bucket>.M.<name>`, where `<name>` is the
  padded base64url of the object name's UTF-8 bytes
  (`Nats/JetStream/Object/Meta.lean:138`), so a slash, whitespace or non-ASCII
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

## JO2's tested failure: the tombstone precedes a failed chunk purge

`delete` publishes the tombstone first and purges the chunks afterwards. When
the purge fails after that tombstone, the object is already deleted while its
chunks may remain, and the failure is reported as the typed `Error.purgeFailed`
naming the object, never as success. JO2 states this relation over a
caller-supplied fake broker.

## The two scenarios

| scenario | driver | fixture | what a passing run shows |
| --- | --- | --- | --- |
| JO1, object operations | `JetStreamObjectContract.lean` | an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary store directory | the created bucket's stream settings; a 300 KiB object stored as chunks of 131072, 131072 and 45056 bytes; `get` returning the submitted bytes and digest; `list` holding the object before deletion and nothing after; and `delete` removing the chunks and tombstoning the metadata, with affirmative pre-delete controls for both absence detectors |
| JO2, failed chunk purge | `JetStreamObjectPurgeFailureContract.lean` | a caller-supplied fake `Nats.JetStream.Object.Broker`; no broker process, socket or external file | `delete` returning `Error.purgeFailed` naming the object, after a tombstone publication whose decoded payload is a deleted zero-byte zero-chunk record and which is placed before the purge request to `$JS.API.STREAM.PURGE.OBJ_jo2`; a success control returns `.ok ()` with the same order |

The fixtures differ on purpose, and so does what their runs establish. JO1 is a
broker observation: its relations bind the submitted input to the broker's own
returns and stored messages, and its broker facts are scoped to `nats-server`
v2.15.3 with JetStream enabled and a temporary store — not to another version,
another configuration, or a cluster. JO2 observes the client's own failure path
over the `Broker` seam: it is not a broker observation and makes no claim about
a server. Each contract states its actor, boundary, given input and observable
outcome.

Both drivers assert on typed results and decoded values; neither reads printed
output. The `PASS`/`FAIL` line reports the result and nothing more.

## Running it

Run from the flake's shell at the repository root. The script resolves the
example's own directory, so the working directory is the root:

```bash
nix develop -c bash examples/jetstream-object/scripts/test.sh JO1
nix develop -c bash examples/jetstream-object/scripts/test.sh JO2
```

`scripts/test.sh` selects the driver from its first argument, JO1 by default
(`:34-48`), and builds the package first (`:70`). JO1 starts an isolated broker
and passes its kernel-chosen port to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`
(`examples/jetstream-object/tests/JO1-jetstream-object-operations.contract.md:107-115`);
JO2 starts no broker and takes no port
(`examples/jetstream-object/tests/JO2-jetstream-object-purge-failure.contract.md:85-101`).
Both run the selected driver through `lake env lean --run` under a 120-second
timeout, and the exit trap removes the broker process and the store directory on
every path out, including an interrupted run. An unknown selector exits 2, and an
absent driver fails the run (`scripts/test.sh:44-46`, `:111-115`, `:120-123`), so
a wrong selector cannot pass as a build-only success.

A passing run prints one `PASS` line and exits `0`; a failure prints `FAIL` with
the failed case and the observed values and exits `1`. JO1 prints the broker's
`--version` line first (`scripts/test.sh:75`).

To build only the adapter, change into the example's directory — it has no flake
of its own — and select the repository's flake:

```bash
cd examples/jetstream-object
nix develop ../.. -c lake build
```

A scenario driver is not a default target; the script runs the selected one
through `lake env lean --run`. JO1's Running section gives the direct form for
an already-started broker, which passes that broker's port as the driver's first
argument
(`examples/jetstream-object/tests/JO1-jetstream-object-operations.contract.md:144-156`);
JO2's takes no port
(`examples/jetstream-object/tests/JO2-jetstream-object-purge-failure.contract.md:85-101`).

The workspace gate runs JO1 and JO2 as separate steps
(`scripts/check.sh:110-114`) beside the JetStream KV example's seven
(`scripts/check.sh:89-108`).

## See also

- `tests/JO1-jetstream-object-operations.contract.md` and
  `tests/JO2-jetstream-object-purge-failure.contract.md` for the two contracts,
  their fixtures and the observed-facts sections.
- `examples/jetstream-kv/README.md` for the sibling key-value bucket client and
  its seven live scenarios.
- `Nats/JetStream/Object/Client.lean` for the exchange sequence of each
  operation, and `Nats/JetStream/Get.lean` for the shared message-get request and
  typed response the client reads metadata and chunks through.
