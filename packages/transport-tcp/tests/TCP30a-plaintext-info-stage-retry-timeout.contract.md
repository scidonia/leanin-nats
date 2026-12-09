# A withheld plaintext `INFO` on a replacement connection costs one bounded attempt and the retry budget ends as `.noServers`

### TCP30a — each replacement `INFO` stage expires at the configured 100 ms bound and the finite budget terminates

- **Actor:** an application caller whose established TCP `nats://` client is
  configured for `allowReconnect := true`, `maxReconnect := 2`,
  `connectTimeoutMs := 100`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`.
- **Boundary:** that Client's public `waitClosedDetailed` and
  `nextReconnectEvent?` results, the loopback peer's ordered accepts and the
  initial parsed `CONNECT`, and the fixture fake clock's recorded arm and wait
  targets. The caller observes public results and peer protocol effects; no
  internal retry, dial or timeout call is the scenario action, and the fake
  clock is the only scheduler.
- **Given:** a local plaintext peer sends `INFO` on connection 0, positively
  parses that connection's `CONNECT`, and then half-closes it through its
  existing `Peer.closeConnection 0`. Connections 1 and 2 are accepted later and
  each accepts the socket while withholding `INFO`. The plaintext carrier reads
  `INFO` before the session sends `CONNECT`, so only connection 0 carries a
  parsed `CONNECT`. The fixed path starts through the fixture's
  `startWithClockAndOwner` clock seam, whose `FakeClock` starts at `0` with
  jitter sample `0`; the returned opaque owner token is used only for cleanup
  and is not an observable outcome. `pingIntervalMs := 0` removes heartbeat
  arms. No broker, external host or network service is reached.
- **When:** after the parsed initial `CONNECT` control, the caller starts one
  task for the public `Client.waitClosedDetailed` and the peer half-closes
  connection 0; the caller then releases each recorded arm or deadline in order,
  only after the preceding peer and event relation has been observed.
- **Then:** before the first retry arm is released the peer has accepted exactly
  one connection, the initial one, and that first retry arm is exactly `1000`;
  only after its release does the peer accept connection 1, which withholds
  `INFO`, for exactly two accepted connections. That replacement's plaintext
  preface deadline is exactly `1100`; releasing it yields public
  `.reconnecting 2 (.transport "the server did not send its INFO within 100 ms")`
  before the second retry. The peer still has exactly two accepted connections
  before the second retry arm at `2100` is released; only after that release
  does it accept connection 2, which also withholds `INFO`, for exactly three
  accepted connections, and its deadline is exactly `2200`. Releasing `2200`
  makes the same public `waitClosedDetailed` task
  return `.some .noServers`, and `nextReconnectEvent?` yields
  `.closed (some .noServers) 2`; the peer has accepted exactly three
  connections total, the initial one plus two replacements. The initial
  accepted count `1` and the final count `3` make the detector affirmative
  rather than an untested absence.
- **Why:** each accepted replacement that never sends its plaintext `INFO` must
  consume one bounded attempt, and the finite retry budget must end the public
  wait as `.noServers` attempt 2 instead of leaving it pending or folding the
  two stage timeouts into one overall deadline. The local TCP dial completes
  immediately, so this contract makes no OS-level dial, DNS or TLS-handshake
  claim and no total elapsed-time claim.

Host-clock watchdogs bound the initial parsed `CONNECT`, each peer accept, each
fake-clock target, and the public task itself. A
watchdog expiry, peer or setup exception, compile failure, or driver timeout is
a setup result, not this scenario's assertion; a public terminal result
observed before its required stage is a named assertion failure. No `Then` is
an elapsed-time observation. During the ordered scenario the driver advances
only to `1000`, `1100`, `2100` and `2200`; cleanup may release one still-pending
wait before joining the read/recovery loop.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` is reused unchanged. It scripts
the `INFO` greetings per accept order, records each parsed `CONNECT` against the
connection it arrived on, counts accepted connections, and half-closes a
connection without `close_notify`. Its `FakeClock` records every absolute
`waitUntil` target and releases exactly the recorded target, so a greeting
deadline can be released without touching the retry wait. No `Then` uses elapsed
time.

`NatsTransportTest/ContractReconnectTimeoutTcp30a.lean` drives the caller and
states the relations. The fixed path enters through the same
`startWithClockAndOwner` clock seam the fixture exposes and joins its opaque
owner token only during cleanup; the control path enters through the ordinary
public `Nats.Transport.TCP.start` and arms no fake clock.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractReconnectTimeoutTcp30a.lean TCP30a'
```

The driver is interpreter-run through `lake env lean --run`; it has no Lake
target. It accepts only `TCP30a`, which selects this scenario, and
`TCP30a-base`, which selects the same peer script and public expectation driven
against the pre-change revision as a control. Any other argument, including
none, prints its usage and exits `3`; there is no aggregate selector.

A passing run prints `PASS` and exits `0`. A named assertion failure prints
`ASSERTION-FAILURE` with the observation it made instead and exits `1`. A setup,
positive-control or watchdog failure prints `SETUP-FAILURE` and exits `2`.
