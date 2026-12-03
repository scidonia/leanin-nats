# The core key-value client over the public LeanIn client

One contract, selector `kv`, drives the core
`Nats.JetStream.Kv.Client.createBucket`, `put` and `get` against a real loopback
`nats-server` 2.15.3 with JetStream enabled. The core client is
transport-neutral: it sequences the JetStream request/reply exchanges and
classifies their answers, while a `Host` performs each exchange. The host used
here is test-local and performs each request with the public
`Nats.Transport.LeanIn.Client.request` and each pull with the public
`Nats.Transport.LeanIn.Client.fetch`. The scenario's exercise is the bucket
create, the put and the get, which are request/reply operations; it never pulls
a consumer batch, so this contract makes no claim about pulls.

The core exercise runs on a dedicated operating-system thread. Each host
callback starts one public exchange on the scenario's runtime through the
runtime's off-carrier spawn capability, ends an I/O-loop poll that the
single-carrier driver may be parked in, and waits on a condition variable for
the exchange's settled result. The continuation that fills that cell runs on
the driver's carrier, so the driver keeps running the public client, the
broker's answer and the client's own deadlines. Nothing in the production
client or the core key-value client is changed, and no package-level host is
introduced.

The broker starts with an OS-chosen loopback port, a temporary JetStream store
and a debug/trace log. The contract reads the server's own parsed trace through
the same trace reader the other broker-backed JetStream contracts use: each
inbound `PUB` and its paired `MSG_PAYLOAD`, and each outbound `MSG` and its
paired `MSG_PAYLOAD`, bound by connection id. A request's answer is the
outbound message on that request's exact reply inbox on the same connection.
Every assertion compares parsed JSON fields, parsed stored-message fields or
payload bytes; none searches concatenated trace text. The server is stopped on
every path, and no scenario reaches a network outside loopback.

## KV — bucket create, put and get bind the caller's results to the broker's frames

- **Actor:** an application caller of the core
  `Nats.JetStream.Kv.Client` over a host whose request callback is the public
  `Nats.Transport.LeanIn.Client.request`.
- **Boundary:** the core client's public `createBucket`, `put` and `get`
  operations, the test host's public `Client.request`, and one loopback
  `nats-server` 2.15.3 process with JetStream.
- **Given:** no stream or bucket exists; bucket `l6c3kv` (stream
  `KV_l6c3kv`, subject filter `$KV.l6c3kv.>`) is requested with history 1 and
  memory storage; key `alpha` is unwritten; the offered value is the 17-byte
  payload `c3-kv-small-value`.
- **When:** the caller invokes `createBucket` once with that configuration,
  then `put` once with that bucket, key and payload, then `get` once with the
  same bucket and key.
- **Then:** four relations hold.
  - `kv-caller-outcomes`: the core `createBucket` result is `.ok` with the
    requested stream, the `put` result is `.ok` with an acknowledgement, and
    the `get` result is `.ok` with a stored message.
  - `kv-bucket-create-binds`: exactly one inbound publication is parsed on
    `$JS.API.STREAM.CREATE.KV_l6c3kv`; its parsed JSON carries name
    `KV_l6c3kv`, subject filter `$KV.l6c3kv.>`, storage `memory` and
    `max_msgs_per_subject` 1. The outbound message on that request's exact
    reply inbox and connection parses as `CreateResult.ok`, whose configuration
    names `KV_l6c3kv` and carries the same subject filter; the caller's
    returned configuration agrees with the server's parsed configuration on
    name, subjects, storage, `max_msgs_per_subject`, `max_age` and discard.
  - `kv-put-binds`: exactly one inbound publication is parsed on
    `$KV.l6c3kv.alpha`; its parsed body bytes equal the caller's 17 payload
    bytes. The outbound message on that request's exact reply inbox and
    connection parses as `PubAckResult.ok` whose stream is `KV_l6c3kv` and
    whose sequence equals the caller's returned `put` acknowledgement's
    sequence; the caller's acknowledgement names the same stream.
  - `kv-get-binds`: exactly one inbound publication is parsed on
    `$JS.API.STREAM.MSG.GET.KV_l6c3kv`; its parsed JSON carries
    `last_by_subj` `$KV.l6c3kv.alpha` and carries neither `seq` nor
    `next_by_subj`. The outbound message on that request's exact reply inbox
    and connection parses as `GetResponse.success`, whose stored subject is
    `$KV.l6c3kv.alpha`, whose sequence and data equal the caller's returned
    stored message, whose data equals the put's payload, and whose sequence
    equals the put acknowledgement's sequence.

**Why:** the core client is the transport-neutral key-value layer, so a host is
the only place an adapter's request building and answer classification cross
the wire. A host that returned plausible local results, or a client that
mishandled the sequence or the stored bytes, can satisfy the caller's surface
without reaching the broker; binding each parsed request frame and the answer
on its own reply inbox to the caller's structured result shows the bucket
create, the put and the get each crossed the public client and the real
broker. The value is deliberately small, so this contract establishes the
ordinary request path and makes no claim about large-value reads, watches,
history or bucket administration.

## Focused runs

From the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" kv'
```

The `kv` argument reaches `NatsTransportLeanInTest.ContractJetStream.main`
through the runtime executable's fallback delegation for selectors it does not
name itself; `ContractJetStream.main` explicitly dispatches `kv` to its
scenario. The absolute executable path is required: Lake's environment wrapper
does not resolve the relative `./.lake/build/bin/…` form in this checkout.

The selector prints one `JETSTREAM|<relation>|PASS|…` or
`JETSTREAM|<relation>|FAIL|…` line per relation and ends with
`JETSTREAM|result|PASS|kv` or `JETSTREAM|result|FAIL|kv`. It exits `0` when
every relation holds, `1` when a relation fails — including a core operation
that returns an error instead of a value — and `2` when the run could not reach
its observations: a missing or unpinned `nats-server` 2.15.3, a broker, port or
client-start failure, or a failure of the test host's runtime bridge before the
core exercise completes.
