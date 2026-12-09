# A refused TLS-required initial handshake keeps the retrying Client live

### TCP11g — a TLS-required initial `INFO` with `retryOnFailedConnect` returns the live Client, whose first lifecycle event is `.reconnecting 1` before the replacement handshake

- **Actor:** a TCP application caller starting a plaintext `nats://` Client with
  `retryOnFailedConnect := true`, through the test-only
  `Client.Testing.startWithFetchClock` clock seam.
- **Boundary:** the public start result (`Except ClientError Client`); when that
  result is a Client, the same Client's public `nextReconnectEvent?`; the fake
  peer's accepted-connection count and parsed `CONNECT` trace; and the fake
  clock's recorded retry arm. The seam supplies deterministic time only; the
  caller calls no private retry, dial, timeout or handshake function, and no
  event's absence, elapsed time or missed poll is the outcome.
- **Given:** one deterministic loopback `Peer.start false` with greetings
  `["INFO {\"tls_required\":true}\r\n", infoLine "tcp11g-recovered"]`. Accepted
  connection id 0 sends the valid initial `INFO` whose `tls_required` is `true`,
  which the plaintext carrier's session refuses; accepted connection id 1 sends
  the valid replacement `INFO`, which the session accepts. One fresh
  `FakeClock.new 0` starts at `t = 0` and records every absolute `waitUntil`
  target; the initial plaintext preface publishes its `5,000` deadline arm
  while the greeting is read. `Config` sets `connectTimeoutMs := 5000`,
  `retryOnFailedConnect := true`, `maxReconnect := 1`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`; the zero heartbeat
  interval removes heartbeat arms. The one test-only seam is
  `Client.Testing.startWithFetchClock`, which supplies deterministic time only
  and injects no result, failure or command sequence. No broker or non-loopback
  network service is used. The harness reads the host clock only to bound its
  own watchdog deadlines; an expiry is a setup failure, never the asserted
  outcome.
- **When:** the caller invokes the public
  `Client.Testing.startWithFetchClock` once for the configured retry-enabled
  Client while the first accepted connection sends the TLS-required `INFO`.
  The bounded checks on the fake clock's arms and on the peer's accepted count
  and parsed `CONNECT` are harness controls, not additional caller actions.
- **Then:** the public start returns `.ok client`, not the initial handshake
  refusal. That same Client's first public lifecycle event is
  `.reconnecting 1 (.handshake .tlsRequired)`: the one-based retry attempt
  carrying the cause the initial `INFO` produced. Before any release the
  accepted count is exactly `1`, and the retry arm observed after the initial
  preface deadline is exactly `1,000` (`t = 0` plus `reconnectWaitMs` with a
  zero jitter sample). Releasing exactly that target makes the peer accept
  exactly `2` connections and parse the replacement connection's `CONNECT`,
  after which the same Client's next lifecycle event is `.reconnected`.
- **Why:** a server that offers a valid initial `INFO {"tls_required":true}`
  the plaintext handshake refuses must, when `retryOnFailedConnect` is enabled,
  leave the caller with a live Client that reports the refused TLS-required
  handshake as its first retry cause and can recover on the next connection
  once the configured retry wait is released, rather than ending the start
  with that refusal. For this retry-eligible refusal the retry budget, not the
  error variant alone, decides whether it is terminal.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the deterministic
loopback peer and the scripted `FakeClock`. The peer accepts connections with
zero-based ids and per-accept scripted greetings, records each parsed `CONNECT`
line with the connection it arrived on, and counts accepted connections. The
fake clock records every absolute `waitUntil` target, releases exactly a
recorded target, and observes the next arm after a cursor. No `nats-server`,
external host, broker or network service is reached.

`NatsTransportTest/ContractInitialHandshakeRetryTcp11g.lean` drives the caller
and states the relations. It starts the Client once through the seam, bounds
only the start result, requires the peer's first acceptance, and asserts the
public start result. It attempts `Client.close` exactly once whenever the
public start returned a Client — on the passing path, on an assertion or setup
return, and when the post-start action raises — and shuts the peer down in the
outer `finally`. A cleanup failure is appended to the primary outcome rather
than replacing it: an assertion remains exit `1` and a setup failure remains
exit `2`, each with the cleanup diagnostic appended, and a scenario that
otherwise passed but whose close failed becomes exit `2`. No Client exists to
close when the public start itself failed. When a Client is returned it pops
the first lifecycle event and requires `.reconnecting 1` with
`.handshake .tlsRequired`, reads the retained arm history to take the cursor
after the `5,000` initial preface deadline, observes the next arm at exactly
`1,000`, and only then advances the fake clock to that target. It requires
accepted count exactly `2` after the release, the replacement connection's
parsed `CONNECT`, and the same Client's `.reconnected`. The accepted count is
read before and after (exactly `1`, then
exactly `2`), so the detector is affirmative rather than an untested absence.
The harness's bounded host-clock watchdogs guard only setup: their expiry is a
setup failure, never the asserted outcome.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractInitialHandshakeRetryTcp11g.lean TCP11g'
```

The driver is invoked through the direct `lake env lean --run` form the gate
discovers. It accepts `TCP11g` as its sole selector; with no argument it runs
the same single scenario, and any other argument is invalid.

Exit `0` means every relation held. Exit `1` means the scenario did not hold:
the run prints the observation it made instead, and the public start returning
the TLS-required initial handshake error rather than `.ok client` with
`.reconnecting 1` is that failure's first form. Exit `2` is a setup,
positive-control or watchdog failure, including a bounded first-event guard's
expiry, a teardown
`Client.close` that returns an error or raises, and a post-start action that
raises. A cleanup diagnostic is appended to the primary outcome without
changing it: a primary assertion stays exit `1` and a primary setup failure
stays exit `2`, while a passing scenario whose close failed becomes exit `2`.
Exit `3` is an invalid selector.
