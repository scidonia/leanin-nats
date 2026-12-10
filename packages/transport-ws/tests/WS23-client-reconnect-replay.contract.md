# An established `ws://` client retries and replays its retained state

- **Actor:** a NATS application caller using the public `Nats.Transport.WS`
  client — `start`, `subscribe`, `flush`, and `publish`.
- **Boundary:** the public results of those calls, plus the loopback peer's
  parsed NATS command stream.
- **Given:** a deterministic loopback WebSocket/NATS peer on `127.0.0.1` at a
  port the OS chooses, and the test-only
  `Client.Testing.startWithRecoveryClock` seam supplying a fake recovery clock.
  The caller establishes a retained subscription and completes a first public
  `flush`. The call under setup then submits a second public `flush`; the peer
  reads its `PING`, withholds the `PONG`, and ends the carrier's write side, so
  the in-flight flush settles as an error on both the base and the recovered
  client. The peer's first replacement completes the upgrade and ends the
  carrier before sending `INFO`; its later replacement sends `INFO` and answers
  the final flush.
- **When:** after that in-flight flush settles, the caller's very next public
  action is `Client.publish` with one subject and one byte payload.
- **Then:** the publish is accepted — its `.ok` is the first outcome
  assertion. Once the fake recovery clock releases the two retry waits in
  sequence, the peer observes exactly one parsed `PUB` across the run, naming
  the caller's exact subject and carrying the caller's exact payload bytes; on
  the successful replacement connection the parsed retained `SUB` has a lower
  command index than that `PUB` and names the caller's own subscription id; the
  peer accepted an initial session and two replacements, with the first
  replacement carrying no commands because it was aborted before `INFO`; and
  the final flush is acknowledged. A publish refusal, a publication on the
  initial connection, a missing or reordered retained `SUB`, a second `PUB`, a
  different subject or payload, or a different number of retry waits is a
  failure of this scenario, not accepted in its place.

**Why:** a caller whose established connection drops must be able to keep
publishing while the client retries, and the replacement must restore the
retained interest before it sends the buffered publication, so the server
cannot drop it for lack of a subscription.

## Fixture

`NatsTransportWsTest/ContractReconnectReplay.lean` — an inline loopback
WebSocket/NATS peer built on the package's loopback WebSocket server, plus the
fake recovery clock. The peer numbers each accepted connection in acceptance
order and records every parsed `CONNECT`/`SUB`/`PUB` with that number and a
per-connection command index; a `PUB` body is taken by its declared byte count.
The initial session answers the establishing flush's `PING` and withholds the
in-flight flush's `PONG` before ending the carrier. The fake recovery clock,
supplied through `startWithRecoveryClock`, drives recovery's retry waits,
jitter samples, and greeting deadlines: it records each retry arm as a promise
the check releases one at a time and samples zero jitter, so those waits are
the test's own and no recovery decision reads a wall clock. No retry happens
before the publish acceptance is asserted. The harness's observation waits use
`IO.monoMsNow` and short sleeps only to bound how long the check watches the
peer and the clock, and they never advance recovery; a wait that runs out is a
harness or setup failure, not the expected failure of this scenario.

The check reaches no broker process, no other host, and no filesystem beyond
the temporary socket. The peer is stopped in a `finally` path and the client is
closed in its own.

## Running

From the repository root:

    nix develop -c bash -c 'cd packages/transport-ws && timeout 300 lake env lean --run NatsTransportWsTest/ContractReconnectReplay.lean ws'

A passing run prints one `PASS` line and exits `0`; a publish the client
refuses, a missing or duplicated publication, a reordered retained `SUB`, or a
missing retry prints `FAIL` with the relation it observed and exits `1`.
Run without the `ws` selector to run every case the driver carries.
