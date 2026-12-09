# TCP19a — heartbeat registration failure ends the active Client

### TCP19a — a replacement heartbeat registration failure ends the same Client with its typed transport cause, before its reader can answer a post-failure PING

- **Actor:** an application caller holding one TCP Client, created through the
  existing test-only clock injection, that observes only the public start,
  lifecycle and close operations.
- **Boundary:** that same Client's public `nextReconnectEvent?`,
  `waitClosedDetailed` and `pollClosedDetailed`, plus the deterministic
  loopback peer's parsed `PONG` on the replacement connection. The injected
  failure enters through the Client's own clock: no private retry, heartbeat
  or close function is called.
- **Given:** one deterministic loopback peer accepts two valid `INFO`/`CONNECT`
  exchanges, with its own `INFO` for accept order 0 and for accept order 1.
  `Config` sets `maxReconnect := 1`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 120000`; `FakeClock.new 0`
  is the only scheduler, so the client starts at virtual `t = 0` and every
  retry, greeting deadline and heartbeat arm is an absolute target the fake
  clock records. On the initial connection the peer sends one server `PING` and
  positively parses the Client's `PONG`; that exchange is the positive
  detector control that the reader answers a server `PING` while it is live.
  The peer then closes the initial connection. At virtual `t = 0` the caller
  observes `.reconnecting 1`, the loss arms the retry wait at `1000`
  (`0 + 1000 + 0`), and advancing to `1000` makes the peer accept the
  replacement connection and parse its `CONNECT`. The replacement handshake
  re-arms the heartbeat from the released retry target, so its registration
  asks for the absolute target `121000` (`1000 + 120000`). A test-local clock
  wrapper delegates `nowMs`, `jitterBelow` and every other `waitUntil` to the
  scripted clock, intercepts only the replacement heartbeat `waitUntil` at that
  target, records its entry, and holds before the underlying clock records the
  wait. The peer is prepared to send one post-failure server `PING` on the
  replacement connection.
- **When:** the fake clock returns one injected `IO.Error` from that held
  replacement `waitUntil`.
- **Then:** `waitClosedDetailed` returns `.some` of a typed `.transport` whose
  message is exactly `s!"registering the heartbeat timer failed: {injectedError}"`.
  The same Client's terminal `.closed` event and `pollClosedDetailed` bind that
  exact cause, not a clean close and not another transport reason. The public
  close result is raced against the peer's parsed `PONG` on the replacement
  connection: a `PONG` winning that race is an assertion failure, not a timeout
  or a setup failure. No `Then` asserts the absence of `.reconnected`; the
  requirement is the terminal cause, not the withheld confirmation.
- **Why:** a heartbeat that cannot register on the replacement connection must
  end the same Client and expose the cause, instead of leaving its reader live
  without heartbeat supervision.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` supplies the deterministic
loopback peer and the scripted `FakeClock`: the peer parses `CONNECT` and
`PONG` with the connection they arrived on, records commands in order, counts
accepted connections, and can send a server `PING` or close one connection;
the fake clock records every absolute `waitUntil` target and releases exactly
the recorded target. The test-local clock wrapper belongs to the driver and
delegates the clock's unrelated operations unchanged. No `nats-server`,
external host or network service is reached.

`NatsTransportTest/ContractHeartbeatTaskFailureTcp19a.lean` drives the caller
and states the relations. It first establishes the positive `PING`/`PONG`
control on the initial connection, then releases the retry target and requires
the replacement `CONNECT`, then holds the replacement heartbeat registration
at its production target and raises the one injected `IO.Error` there. The
terminal wait's task is retained and raced against the peer's parsed
replacement `PONG`; the terminal `.closed` event and the immediate
`pollClosedDetailed` snapshot are read afterwards and must carry the same
typed transport cause. Bounded host-clock watchdogs guard only setup: an
expiry is a setup failure, never the asserted outcome.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractHeartbeatTaskFailureTcp19a.lean TCP19a'
```

The driver is invoked through the direct `lake env lean --run` form, which
builds no aggregate and needs no Lake or gate target. It accepts `TCP19a` as
its sole selector; with no argument it runs the same single scenario, and any
other argument is invalid.

Exit `0` means every relation held. Exit `1` means the scenario did not hold:
a post-failure `PONG` won the close race, or the terminal close, its `.closed`
event, or the immediate snapshot carried a different cause. Exit `2` is a
setup, positive-control or watchdog failure, including the initial `PONG`
control, the exact retry and heartbeat targets, the gated entry, and a teardown
`Client.close` that returns an error. Exit `3` is an invalid selector.
