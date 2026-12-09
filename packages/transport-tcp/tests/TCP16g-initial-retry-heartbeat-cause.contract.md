# A recovered initial retry reports its own stale-heartbeat cause

### TCP16g — after an initial retry recovers, the same Client's missed-`PONG` retry carries `.staleConnection`, not the initial handshake cause

- **Actor:** a TCP application caller starting one plaintext `nats://` Client
  with `retryOnFailedConnect := true`, through the test-only
  `Client.Testing.startWithFetchClock` clock seam, and holding that same Client
  across the initial retry, the replacement handshake and a later heartbeat
  loss.
- **Boundary:** the public start result (`Except ClientError Client`); the same
  Client's public `nextReconnectEvent?`; the fake peer's accepted-connection
  count and its parsed `CONNECT` and `PING` trace; and the fake clock's
  recorded `waitUntil` targets. The seam supplies deterministic time only; the
  caller calls no private retry, dial, timeout, handshake or heartbeat
  function, and no event's absence, elapsed time or missed poll is the
  outcome.
- **Given:** one deterministic loopback `Peer.start false` with greetings
  `["INFO {\"tls_required\":true}\r\n", infoLine "tcp16g-recovered"]`, whose
  automatic `PONG` answering is turned off before the Client starts. Accepted
  connection id 0 sends the valid initial `INFO` whose `tls_required` is
  `true`, which the plaintext carrier's session refuses; accepted connection
  id 1 sends the valid replacement `INFO`, which the session accepts. One fresh
  `FakeClock.new 0` starts at `t = 0` and records every absolute `waitUntil`
  target; the initial plaintext preface arms its default `5,000` greeting
  deadline. `Config` sets `retryOnFailedConnect := true`,
  `allowReconnect := true`, `maxReconnect := 2`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0`, `pingIntervalMs := 100` and `maxPingsOut := 2`. No
  broker or non-loopback network service is used, and the harness reads the
  host clock only to bound its own watchdog waits; an expiry is a setup
  failure, never the asserted outcome.
- **When:** the public start returns a live Client and the caller pops its
  first lifecycle event, `.reconnecting 1 (.handshake .tlsRequired)`. The
  caller then releases exactly the retry target that refusal armed — `1,000`
  on this clock, `t = 0` plus `reconnectWaitMs` with a zero jitter sample —
  and observes the peer's exactly second acceptance and the parsed `CONNECT`
  on connection 1, then the same Client's `.reconnected` event. With virtual
  time at `1,000` when the replacement heartbeat starts, its three `100` ms
  targets are `1,100`, `1,200` and `1,300`. The caller waits for each exact
  target and releases it once, and no `PONG` is ever sent: the first two
  firings each write a `PING`, and each is positively observed on connection 1
  before the next target is released; the third firing is past the configured
  two-`PING` allowance.
- **Then:** the same Client's next public lifecycle event is
  `.reconnecting 1 .staleConnection`: one-based attempt one, carrying the typed
  missed-heartbeat cause, and not `.reconnecting 1 (.handshake .tlsRequired)`
  and not any other cause. The peer parsed the `PING` for each firing within
  the allowance on the replacement connection. The retry this event arms is not
  released, no terminal `.closed` or `noServers` outcome is observed, and no
  Service delivery is involved; exhaustion and Service outcomes remain their
  own contracts.
- **Why:** starting with `retryOnFailedConnect` binds attempt one to the
  initial failure, but that binding belongs to the initial connect only. Once
  the replacement handshake succeeds, the Client's own later missed-`PONG`
  loss must be reported with the stale cause that triggered it, so an
  application can tell a heartbeat outage apart from the original handshake
  refusal. The driver does not treat `.reconnected` as proof that the
  replacement heartbeat has already registered; it waits for the exact first
  heartbeat target and observes its `PING` before advancing, so the relation
  does not depend on when the acknowledgement is published relative to timer
  registration.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the deterministic
loopback peer and the scripted `FakeClock`, unchanged. The peer scripts each
accepted connection's `INFO` by zero-based accept order, withholds `PONG`
while automatic answering is off, records every parsed command with the
connection it arrived on, and counts accepted connections. The fake clock
records every absolute `waitUntil` target and releases only a recorded target;
a heartbeat wait is released at exactly its recorded target, and a retry wait
only after its exact target is observed. No `nats-server`, external host,
broker or network service is reached.

`NatsTransportTest/ContractReconnectInitialRetryHeartbeatTcp16g.lean` drives
the caller and states the relations. The initial refusal's lifecycle event,
the retry arm, the second acceptance, the replacement `CONNECT`, the
`.reconnected` event, each heartbeat target and the client's own FIN on
connection 1 are positive controls; a mismatch or watchdog expiry before the
decisive event is a setup failure, not the asserted outcome. The decisive
observation is the later event's attempt and cause. The driver closes the one
Client exactly once on every path after a live start, appends a cleanup
diagnostic to the primary outcome rather than replacing it, and shuts the peer
down in the outer `finally`.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractReconnectInitialRetryHeartbeatTcp16g.lean TCP16g'
```

The driver is invoked through the direct `lake env lean --run` form. It
accepts the selector `TCP16g`; with no argument it runs the same single
scenario, and every other argument is invalid and exits `2`.

Exit `0` means every relation held. Exit `1` means the scenario's own `Then`
did not hold: the run prints the observation it made instead, and a later
retry repeating the initial handshake cause rather than carrying
`.staleConnection` is that failure's decisive form. Exit `3` is a setup,
positive-control or watchdog failure, including a retry-enabled start that
returns an error, a missing lifecycle event before the decisive one, an
unreleased heartbeat target, a missing observed `PING`, a teardown
`Client.close` that returns an error or raises, and a post-start action that
raises. A cleanup diagnostic is appended to the primary outcome without
changing it: a primary assertion stays exit `1` and a primary setup failure
stays exit `3`, while a passing scenario whose close failed becomes exit `3`.
Exit `2` is an invalid selector.
