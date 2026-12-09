# A withheld plaintext `INFO` times out at the configured bound and `retryOnFailedConnect` keeps the Client live

### TCP11e — a 100 ms initial-`INFO` timeout returns its typed error, and with retry enabled the same public start returns the live Client whose first lifecycle event is `.reconnecting 1` before recovery

- **Actor:** an application caller starting a TCP `nats://` client with
  `retryOnFailedConnect` false and, independently, true, through the test-only
  `Client.Testing.startWithFetchClock` seam.
- **Boundary:** the public start result (`Except ClientError Client`) and, for
  the retrying result, that same Client's public `nextReconnectEvent?` and
  recovery event, paired with the fake clock's exact armed targets and the fake
  peer's accepted-connection count and parsed `CONNECT` trace. The seam supplies
  deterministic time only; the scenario calls no private retry, dial or timeout
  function. A task result before the timeout arm, a skipped connection, a
  watchdog expiry, or an event's absence is not this outcome.
- **Given:** each case gets its own deterministic loopback peer, started as
  `Peer.start false` with greetings `["", infoLine "tcp11e-recovered"]`: the
  empty first greeting withholds `INFO` on accepted connection 1, and the second
  greeting is a valid `INFO` for the replacement. Each case gets its own
  `FakeClock.new 0`, so it starts at `t = 0` and records every absolute
  `waitUntil` target. `Config` sets `connectTimeoutMs := 100`,
  `reconnectWaitMs := 1000`, `reconnectJitterMs := 0`, `pingIntervalMs := 0` and
  `maxReconnect := 1`; only `retryOnFailedConnect` differs between the two
  cases. `pingIntervalMs := 0` removes heartbeat arms. The one test-only seam is
  `Client.Testing.startWithFetchClock`, a clock seam that supplies deterministic
  time only: the startup readiness wait and every retry wait are released by the
  fake clock instead of a wall clock. It injects no result, no failure and no
  command sequence, so it is a clock seam rather than a test-only behavior hook,
  and the caller calls no private retry, dial or timeout function; what is
  observed is the ordinary public start outcome. No broker or real network
  service is used. The harness reads the host clock only to bound its own
  watchdog deadlines; an expiry, including the bounded wait for the first
  lifecycle event, is a setup failure, never the asserted outcome.
- **When:** for each case the caller starts one task for the public
  `Client.Testing.startWithFetchClock`, and uses `Peer.waitAccepted 1` only as a
  bounded positive setup barrier that the local socket was accepted. With arm
  cursor `0`, that exact public task is raced against `fake.raceWithArm 0 task`,
  not polled or timed. The arm must win at exactly `100` while the task remains
  pending; only then does the caller call `fake.advanceTo 100`. The fixture
  registers each `(target, promise)` before publishing its arm under the same
  lock, so advancing after the observed arm releases the registered wait. If the
  task result wins before target `100`, the peer is not accepted, or a watchdog
  expires, that is a setup or prerequisite failure, not this outcome.
- **Then:** with `retryOnFailedConnect := false`, the released arm makes the
  public start return
  `.error (.transport "the server did not send its INFO within 100 ms")`; this
  is the positive control for the withheld-`INFO` timeout. In the independent
  `retryOnFailedConnect := true` case, the same public start returns
  `.ok client`, and that Client's first public lifecycle event is
  `.reconnecting 1 (.transport "the server did not send its INFO within 100 ms")`.
  The caller observes the fake clock's next exact target `1100` before releasing
  it, then requires accepted-connection count `2` (it was exactly `1` before the
  release), the replacement connection's parsed `CONNECT`, and the same Client
  emitting `.reconnected`. No event's absence, no elapsed time and no missed poll
  is asserted.
- **Why:** a server that accepts the plaintext socket and withholds `INFO` must
  fail the public start at the configured bound with its typed transport error.
  With `retryOnFailedConnect` enabled, that same failure must not end the caller:
  the start must return the live Client, report the reconnect attempt and cause,
  and recover on the next connection once the retry wait is released.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the deterministic
loopback peer and the scripted `FakeClock`. The peer accepts scripted
connections with per-connection ids and greetings, records each parsed `CONNECT`
line with the connection it arrived on, counts accepted connections, and serves
the scripted greeting per accept order. The fake clock records each absolute
`waitUntil` target, releases exactly the recorded target, and races a public task
against the next arm through `raceWithArm`, whose selector checks retained arm
history and registers under the clock's lock, which arm publication also holds.
No `nats-server`, external host or network service is reached.

`NatsTransportTest/ContractInitialStartTimeoutTcp11e.lean` drives the caller and
states the relations. It runs the false-retry positive control first: the public
start task is raced against the exact `100` arm, and after release the public
result must be the typed withheld-`INFO` transport error. It then runs the
independent retry case: after the same `100` arm and release, the public start
must return `.ok client`, the first lifecycle event must be `.reconnecting 1`
with that same cause, the next armed target must be exactly `1100`, and
releasing it must make the peer accept connection 2, parse its `CONNECT`, and
the same Client report `.reconnected`. The accepted count is read before and
after (exactly `1`, then exactly `2`), so the detector is affirmative rather
than an untested absence. The driver awaits the first public lifecycle event
under a bounded setup guard; the guard's expiry is a setup failure, never event
absence or the asserted outcome. The harness's bounded host-clock watchdogs
guard only setup: their expiry is a setup failure, never the asserted outcome.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractInitialStartTimeoutTcp11e.lean TCP11e'
```

The driver is invoked through the direct `lake env lean --run` form the gate
discovers. It accepts `TCP11e` as its sole selector; with no argument it runs
the same single scenario, and any other argument is invalid.

Exit `0` means every relation held. Exit `1` means the scenario did not hold:
the run prints the observation it made instead, and the retry-enabled public
start returning the initial error rather than `.ok client` with `.reconnecting 1`
is that failure's first form. Exit `2` is a setup, positive-control or watchdog
failure, including the bounded first-event guard's expiry and a teardown
`Client.close` that returns an error. Exit `3` is an invalid selector.
