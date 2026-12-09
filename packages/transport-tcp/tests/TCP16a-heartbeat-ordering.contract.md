# TCP16a — the replacement heartbeat is registered before `.reconnected`

### TCP16a — the replacement heartbeat is registered before `.reconnected`

- **Actor:** an application caller holding the same public `Client` across a
  fake-peer loss, with the fake clock as the only scheduler. The requirement is
  exercised independently on each carrier the transport supports: plaintext
  `nats://` and verified direct TLS `tls://`.
- **Boundary:** on each carrier, the public start and `nextReconnectEvent?`
  lifecycle plus one parsed PING detector and the same Client across initial
  and replacement handshakes.
- **Given:** each carrier case starts its own fake peer, fake clock and Client.
  `Client.start` registers the initial fake-clock `waitUntil(120000)`; at
  virtual 119,999 ms a unique marker PUB gives the positive write barrier and
  the trace has no preceding PING. After the second heartbeat interval that
  case's existing 360,000 ms arm and its cursor are positively observed. A
  test-local clock wrapper is then armed for the replacement heartbeat only: it
  reports entry and blocks before calling the underlying
  `FakeClock.clock.waitUntil`, changing no Client operation. Virtual time is
  held just before the retry target so the same Client's `.reconnecting` event
  is observable before the replacement handshake can start. The `tls://` case
  trusts the fake peer's generated certificate authority through the Client's
  TLS configuration, so the case is a verified TLS handshake; the `nats://`
  case configures no TLS.
- **When:** for each carrier, virtual time advances through that case's retry
  target and a replacement handshake completes. While that case's wrapper is
  held, the actor polls `nextReconnectEvent?` on that case's Client.
- **Then:** for each carrier, the poll reports no `.reconnected` before that
  case's replacement heartbeat deadline is registered; after the wrapper is
  released the next recorded arm is that case's new 360,000 ms deadline, taken
  from the arm cursor so the pre-loss arm cannot satisfy it, and only then does
  the same poll report `.reconnected`. On each carrier the PING precedes the
  second marker at the initial target, no queued PING appears before the
  resumed +120,000 ms target, and the first resumed PING is ordered before its
  marker. Both cases run in one invocation and both must hold; each reports
  under its own label. This folds the timer-rearm case into the same outcome;
  there is no standalone 16d scenario.
- **Why:** the default interval is bound to the Client's own clock on either
  carrier; a timer is neither inherited from the lost connection nor fired
  before its target, and `.reconnected` claims the replacement timer is
  already scheduled.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` scripts the PING/PONG trace and
the fake clock for both carriers; a wait is released only at its recorded
target, and the `tls://` peer generates the certificate authority the Client
requires.  No `Then` uses elapsed time.

`NatsTransportTest/ContractReconnectHeartbeatTcp16a.lean` drives the caller on
each carrier and states the relations under the labels `TCP16a (nats://)` and
`TCP16a (verified tls://)`.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16a && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16a TCP16a'
```

A run prints one `RUN`/`PASS` or `RUN`/`FAIL` pair per carrier and exits `0`
only when both cases hold. A failing case prints the observation it made
instead beneath its own label, and the run still executes the other carrier.
