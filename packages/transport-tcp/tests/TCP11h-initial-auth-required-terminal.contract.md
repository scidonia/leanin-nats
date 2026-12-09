# A no-credential auth-required initial handshake is terminal even when retry is enabled

### TCP11h — a plaintext Client started with `retryOnFailedConnect` and a positive `maxReconnect` returns the initial `INFO auth_required` refusal instead of a live retrying Client

- **Actor:** a TCP application caller starting a plaintext `nats://` Client with
  no credential, `retryOnFailedConnect := true` and a positive
  `maxReconnect`, through the test-only `Client.Testing.startWithFetchClock`
  clock seam.
- **Boundary:** the public start result (`IO (Except ClientError Client)`); and,
  only when that result is unexpectedly a Client, the same Client's public
  `nextReconnectEvent?` as an affirmative control. The seam supplies
  deterministic time only; the caller calls no private retry, dial, timeout or
  handshake function, and no event's absence, elapsed time or missed poll is
  the outcome.
- **Given:** one deterministic loopback `Peer.start false` whose only scripted
  greeting is the complete initial `INFO {"auth_required":true}\r\n`; one fresh
  `FakeClock.new 0` supplies deterministic time. `Config` sets
  `connectTimeoutMs := 5000`, `retryOnFailedConnect := true`,
  `reconnectWaitMs := 1000`, `reconnectJitterMs := 0`, `pingIntervalMs := 0` and
  `maxReconnect := 1`. No credential is configured, so the session refuses the
  greeting. No broker or non-loopback network service is used. The harness
  reads the host clock only to bound its own watchdog deadlines; an expiry is a
  setup failure, never the asserted outcome.
- **When:** the caller invokes the public
  `Client.Testing.startWithFetchClock config fake.clock` exactly once. The
  bounded peer acceptance wait and the bounded settle guard on that one call
  are harness controls, not additional caller actions.
- **Then:** the public start returns exactly
  `.error (.handshake .authRequired)`. On an unfixed tree that returns
  `.ok client` instead, the same Client's exact first public lifecycle event
  must be `.reconnecting 1 (.handshake .authRequired)` as the affirmative
  control before that returned Client is classified as the assertion mismatch;
  a missing, mismatched or timed-out event is a setup failure, not the red. No
  event absence or elapsed time is asserted.
- **Why:** an `INFO auth_required` refusal with no credential supplied cannot
  be repaired by retrying, so it is terminal even when the caller enabled
  `retryOnFailedConnect` with a positive retry budget, rather than leaving the
  caller with a live Client that reports it as a retry cause.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the deterministic
loopback peer and the scripted `FakeClock`. The peer accepts connections with
zero-based ids and per-accept scripted greetings and records its
accepted-connection count. The fake clock supplies deterministic time. No
`nats-server`, external host, broker or network service is reached.

`NatsTransportTest/ContractInitialAuthRequiredTerminalTcp11h.lean` drives the
caller and states the relations. It starts the Client once through the seam,
bounds only the start result and the peer's first acceptance, and asserts the
public start result. On an unexpected `.ok client` it pops the first public
lifecycle event and requires exactly `.reconnecting 1` with
`.handshake .authRequired`; only that affirmative control turns the returned
Client into the assertion mismatch, while a missing, different or timed-out
event is a setup failure. It attempts `Client.close` exactly once whenever the
public start returned a Client — on the passing path, on an assertion or setup
return, and when the post-start action raises — and shuts the peer down in the
outer `finally`. A cleanup failure is appended to the primary outcome rather
than replacing it: an assertion remains exit `1` and a setup failure remains
exit `2`, each with the cleanup diagnostic appended, and a scenario that
otherwise passed but whose close failed becomes exit `2`. No Client exists to
close when the public start itself failed. The harness's bounded host-clock
watchdogs guard only setup: their expiry is a setup failure, never the
asserted outcome.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractInitialAuthRequiredTerminalTcp11h.lean TCP11h'
```

The driver is invoked through the direct `lake env lean --run` form the gate
discovers. It accepts `TCP11h` as its sole selector; with no argument it runs
the same single scenario, and any other argument is invalid.

Exit `0` means every relation held. Exit `1` means the scenario did not hold:
the run prints the observation it made instead, and the retry-enabled public
start returning `.ok client` instead of `.error (.handshake .authRequired)`
is that failure's decisive form, with the exact
`.reconnecting 1 (.handshake .authRequired)` first event as its affirmative
control. Exit `2` is a setup, positive-control or watchdog failure, including
a start that raises, an acceptance or settle guard that expires, a missing or
mismatched first lifecycle event, a teardown `Client.close` that returns an
error or raises, and a post-start action that raises. A cleanup diagnostic is
appended to the primary outcome without changing it: a primary assertion stays
exit `1` and a primary setup failure stays exit `2`, while a passing scenario
whose close failed becomes exit `2`. Exit `3` is an invalid selector.
