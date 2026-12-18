# The public LeanIn client's reconnect and replay

Four contracts drive `Nats.Transport.LeanIn.Client` through one established
loss and one recovery on each carrier the package builds: `tcp`, `tls`, `ws`
and `wss`. Each case establishes a retained subscription, completes the initial
flush, starts a second public flush, lets the peer observe that flush's `PING`,
withholds the `PONG` and drops the carrier, and awaits the second flush's error
as the loss barrier. The next public action is `Client.publish` with a subject
and payload unique to the run; its acceptance is the first outcome assertion.
After recovery the caller's final flush must complete, and the peer's parsed,
connection-tagged trace must show the retained subscription and the buffered
publication replayed on the later replacement.

Every action is a public `Client` operation: `startOn`, `subscribe`, `flush`,
`publish` and `close`, plus the test-only
`Client.Testing.startWithRecoveryClock e config recovery` for the recovery
clock. The boundary is
those results together with the loopback peer's parsed per-connection NATS
commands. The peer of each case is one listener in
`NatsTransportLeanInTest.ClientPeers` that dispatches three scripted sessions on
the same retained endpoint: the initial session, a first replacement that ends
before its greeting, and a later replacement that greets and replays. The
direct-TLS and secure-WebSocket peers terminate TLS in a pinned
`openssl s_server` child started with a certificate generated for the run under
a temporary directory; the plaintext TCP and WebSocket peers speak the wire
directly. No case reaches a broker, a non-loopback service, or a filesystem
outside a temporary directory, and no peer or child outlives the invocation
that created it.

The recovery clock's `nowMs` is the fixture's virtual reading rather than a
wall-clock one; its retry waits park until the driver releases them after the
publication has been accepted and the final flush is queued, and its jitter
sample is zero. Every case configures `connectTimeoutMs` as a non-firing
transport guard (10^12 ms), so neither the live-clock preface bound nor a
greeting deadline can expire while a case executes. Wall-clock sleeps and the
live clock bound only harness waits: a peer that never answers is a setup
failure, not the behavior under test, and a timeout is never an expected red or
a result assertion.

The driver is `NatsTransportLeanInTest.ContractReconnectReplay`, built into the
non-default `nats-transport-leanin-contract-client` target and reached through
the `reconnect-replay` selector. Each case prints one
`CLIENT|<case>|<relation>|PASS|…` or `CLIENT|<case>|<relation>|FAIL|…` line per
relation and one `CLIENT|result|PASS|<case>` or `CLIENT|result|FAIL|<case>`
line, and the selector ends with `CLIENT|result|PASS|reconnect-replay` or
`CLIENT|result|FAIL|reconnect-replay`. It exits `0` when every relation of every
case holds, `1` when a relation fails, and `2` when a case could not reach its
observations — a refused `start`, a missing loss barrier, a certificate
fixture, or a peer bound that expired.

## Running

The focused route builds the client driver and runs only the reconnect
selector, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client reconnect-replay'
```

## L5a — `tcp` loss, retry and replay

- **Actor:** a LeanIn application caller that starts one public plaintext TCP
  client, subscribes a retained subject, flushes, and loses the carrier with a
  second flush in flight.
- **Boundary:** public `Client.startOn e config` with `endpoint = .tcp "127.0.0.1" <port>`
  and `connectTimeoutMs` set to the non-firing establishment guard, then `Client.subscribe`, `Client.flush`,
  `Client.publish` and `Client.close`; the peer's parsed, connection-tagged
  commands.
- **Given:** one loopback listener serving the scripted initial session, a
  first replacement that accepts and closes before its `INFO`, and a later
  replacement; the initial session answers `INFO`, the caller's `CONNECT` and
  `PING`, and the first flush's `PING`, then parses the second flush's `PING`
  and closes without answering it.
- **When:** the caller starts, subscribes `l5.a.replay`, completes one flush,
  starts a second flush, observes that flush fail, publishes
  `l5.a.replay` with `l5a-payload-4c21`, starts the final flush, and releases
  both replacement retry waits.
- **Then:** the publication made after the established loss is accepted
  (`L5a|publish-accepted`); the final flush completes
  (`L5a|final-flush-succeeds`); the peer accepted exactly three connections
  (`L5a|three-connections`); the first replacement sent no parsed command
  (`L5a|failed-replacement-silent`); the later replacement's retained `SUB`
  names the initial subscription's exact subject and sid
  (`L5a|retained-sub-replayed`); that `SUB` precedes the replayed `PUB` on the
  same connection (`L5a|sub-precedes-pub`); and the whole trace carries exactly
  one `PUB` for this invocation, naming the caller's exact subject and payload
  (`L5a|single-exact-pub`).

**Why:** a client that drops a publication made while its carrier is gone, or
replays interest without the retained sid, would resurface either as data loss
after a transient failure or as a subscription the server no longer routes.

## L5b — `tls` loss, retry and replay

- **Actor:** the same application caller over a direct-TLS client.
- **Boundary:** public `Client.startOn e config` with
  `endpoint = .tls "127.0.0.1" <port> { caFile := some <run certificate> }` and
  `connectTimeoutMs` set to the non-firing establishment guard, then the same public subscribe, flush, publish and
  close calls; the peer's parsed, connection-tagged commands.
- **Given:** one loopback listener that answers the plaintext `INFO`, then
  relays to a pinned `openssl s_server` child started with a certificate the
  run generated and the client trusts. The initial session answers the
  handshake and the first flush, parses the second flush's `PING`, and closes
  the carrier without answering it. The first replacement accepts and closes
  before any `INFO`; the later replacement greets through a fresh child.
- **When:** the caller starts, subscribes `l5.b.replay`, completes one flush,
  starts a second flush, observes that flush fail, publishes
  `l5.b.replay` with `l5b-payload-6d32`, starts the final flush, and releases
  both replacement retry waits.
- **Then:** the relations are `L5b|publish-accepted`,
  `L5b|final-flush-succeeds`, `L5b|three-connections`,
  `L5b|failed-replacement-silent`, `L5b|retained-sub-replayed`,
  `L5b|sub-precedes-pub` and `L5b|single-exact-pub`, with the same meaning as
  in L5a and the trace read from the decrypted plaintext stream.

**Why:** the direct-TLS replacement takes its preface budget from the recovery
clock's virtual `nowMs` but spends it on the channel's live clock; because the
case's `connectTimeoutMs` is the non-firing transport guard, that budget stays
positive and beyond the run, so a virtual reading cannot expire the replacement
before its `INFO`. The relations hold only when the replacement preface, the
handshake and the replay each complete.

## L5c — `ws` loss, retry and replay

- **Actor:** the same application caller over a plaintext WebSocket client.
- **Boundary:** public `Client.startOn e config` with `endpoint = .ws "127.0.0.1" <port>`
  and `connectTimeoutMs` set to the non-firing establishment guard, then the same public subscribe, flush, publish
  and close calls; the peer's parsed commands carried in WebSocket messages.
- **Given:** one loopback listener that answers the Upgrade, sends the greeting
  as one binary message, parses the caller's messages, and withholds the
  second flush's `PONG` before closing the socket. The first replacement
  completes the Upgrade and closes before the greeting; the later replacement
  greets and replays.
- **When:** the caller starts, subscribes `l5.c.replay`, completes one flush,
  starts a second flush, observes that flush fail, publishes
  `l5.c.replay` with `l5c-payload-8e43`, starts the final flush, and releases
  both replacement retry waits.
- **Then:** the relations are `L5c|publish-accepted`,
  `L5c|final-flush-succeeds`, `L5c|three-connections`,
  `L5c|failed-replacement-silent`, `L5c|retained-sub-replayed`,
  `L5c|sub-precedes-pub` and `L5c|single-exact-pub`, with the same meaning as
  in L5a.

**Why:** a WebSocket carrier reports its loss as a transport failure, and its
replacement must replay the retained interest and the buffered publication in
the same order as the byte carriers rather than ending the client.

## L5d — `wss` loss, retry and replay

- **Actor:** the same application caller over a verified WebSocket client.
- **Boundary:** public `Client.startOn e config` with
  `endpoint = .wss "127.0.0.1" <port> { caFile := some <run certificate> }` and
  `connectTimeoutMs` set to the non-firing establishment guard, then the same public subscribe, flush, publish and
  close calls; the peer's parsed commands from the decrypted stream.
- **Given:** one loopback listener that relays ciphertext to a pinned
  `openssl s_server` child with a run-generated certificate, answers the
  decrypted Upgrade, sends the greeting as one binary message, withholds the
  second flush's `PONG`, and aborts the TLS stream without a `close_notify`.
  The first replacement completes TLS and the Upgrade and then aborts before
  the greeting; the later replacement completes TLS and the Upgrade and
  replays.
- **When:** the caller starts, subscribes `l5.d.replay`, completes one flush,
  starts a second flush, observes that flush fail, publishes
  `l5.d.replay` with `l5d-payload-9f54`, starts the final flush, and releases
  both replacement retry waits.
- **Then:** the relations are `L5d|publish-accepted`,
  `L5d|final-flush-succeeds`, `L5d|three-connections`,
  `L5d|failed-replacement-silent`, `L5d|retained-sub-replayed`,
  `L5d|sub-precedes-pub` and `L5d|single-exact-pub`, with the same meaning as
  in L5a.

**Why:** the verified route carries the same reconnect policy as the plaintext
one, and its replacement must recover from a carrier abort that leaves no TLS
`close_notify` rather than treating it as a protocol refusal.
