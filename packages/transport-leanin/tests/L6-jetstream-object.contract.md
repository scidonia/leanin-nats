# The core object-store client over the public LeanIn client

One contract, selector `object`, drives the core
`Nats.JetStream.Object.Client` bucket create, put and get against a real
loopback `nats-server` 2.15.3 with JetStream enabled. The core client is
transport-neutral: a `Broker` record performs each request, publish and
acknowledged publish, and a pull for the watch. The broker used here is
test-local and maps those to the public
`Nats.Transport.LeanIn.Client.request`, `publish` and `fetch` operations. The
scenario's exercise is the bucket create, the put of a 300,000-byte object
(chunks of 131,072, 131,072 and 37,856 bytes) and the get that reassembles
them.

The core exercise runs on a dedicated operating-system thread. Each broker
callback starts one public exchange on the scenario's runtime through the
runtime's off-carrier spawn capability and waits on a condition variable for
the exchange's settled result, so the driver's single carrier keeps running the
public client and the broker's answer. Nothing in the production client or the
core object client is changed, and no package-level broker adapter is
introduced.

The broker starts with an OS-chosen loopback port and a temporary JetStream
store. Every assertion compares the core client's own results and the payload
bytes; none searches trace text. The fixture's public client runs on the
driver's live clock and its timed exchanges are bounded by that clock; the
asserted relations compare parsed results and payload bytes, not elapsed time.
The server is stopped on every path, and no scenario reaches a network outside
loopback.

## Running

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-jetstream object'
```

## O1 — a 300,000-byte object is stored as three chunks and read back intact

- **Actor:** an application caller of the core object-store client over a
  broker whose request, publish and acknowledged publish are the public
  `Nats.Transport.LeanIn.Client` operations.
- **Boundary:** the core client's public bucket create, `put` and `get`, the
  test broker's public client calls, and one loopback `nats-server` 2.15.3
  process with JetStream.
- **Given:** no bucket exists; bucket `l6c4` is requested with memory storage;
  object `large` is unwritten; the offered content is 300,000 bytes of `b`,
  which is three chunks of 131,072, 131,072 and 37,856 bytes; the first two
  are larger than the 65,536-byte endpoint read bound and the last is partial.
- **When:** the caller creates the bucket once, puts the object once, then gets
  the object once.
- **Then:** two relations hold.
  - `object-put-binds`: the put reports three chunks for the 300,000-byte
    payload, and the metadata's size equals the payload's size.
  - `object-get-binds`: the get returns the stored object whose data equals the
    300,000-byte payload byte for byte.
  The first two chunk messages are 131,072 bytes each, at least two 65,536-byte
  reads wide; the third is 37,856 bytes. `readSize` is a maximum and a read may
  return fewer bytes, so the actual read counts are not asserted. A carrier
  that hands back a zero-length follow-on chunk fails at these relations rather
  than in a later read.

**Why:** the chunked object-store read is the multi-chunk path a large reply
takes, and the object's own chunk metadata is what the get reassembles. Binding
the put's chunk count and the get's assembled bytes to the offered payload
makes both halves observable at once; the object is deliberately larger than
the endpoint read bound and than one chunk, so an empty or truncated chunk
fails here.
