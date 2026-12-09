# A zero reconnect budget ends an established loss with `noServers` and no replacement connection

### TCP11i — an established plaintext loss with `allowReconnect := true` and `maxReconnect := 0` ends the same Client with `.noServers`, and the peer accepts no replacement connection

- **Actor:** a TCP application caller that starts one plaintext `nats://`
  Client through the public `Nats.Transport.TCP.start` with
  `allowReconnect := true`, `maxReconnect := 0` and `pingIntervalMs := 0`, and
  holds that same Client across the established loss.
- **Boundary:** the same Client's public `waitClosedDetailed`; and the
  deterministic loopback peer's parsed `CONNECT` commands and
  accepted-connection count, the same detector for the initial handshake and
  for any replacement. The caller calls no private retry, dial, timeout or
  handshake function, and no event's absence, missed poll or elapsed time is
  the outcome.
- **Given:** one deterministic loopback `Peer.start false` whose scripted
  greetings are the initial `infoLine "tcp11i-initial"` and an available
  replacement `infoLine "tcp11i-replacement"`; accepted connection id 0 sends
  the initial valid `INFO`. `Config` names `127.0.0.1` and the peer's port,
  leaves the carrier plaintext (`tls := none`), and sets
  `allowReconnect := true`, `maxReconnect := 0` and `pingIntervalMs := 0`. The
  peer positively parses the initial `CONNECT` on connection 0 and its
  accepted-connection count is exactly one before the loss. No broker or
  non-loopback network service is used. The harness reads the host clock only
  to bound watchdogs: an expiry before the close is a setup failure; after the
  established close, a non-settling terminal wait or a replacement accept is
  the scenario's own `Then` failure (exit `1`).
- **When:** the peer closes established connection 0 with
  `peer.closeConnection 0`. The public start, the parsed initial `CONNECT` and
  the accepted-count read are the positive controls that precede that one
  action.
- **Then:** the same Client's public `waitClosedDetailed` resolves exactly
  `.some .noServers`, not a clean `none` and not any other cause. The peer's
  accepted-connection count remains exactly one, and it parsed exactly one
  `CONNECT`, on connection 0, so no replacement connection was accepted or
  handshaken. No reconnect-event attempt count and no clock or jitter result
  is asserted.
- **Why:** with `allowReconnect` enabled but a zero retry budget, an
  established-session loss is terminal: the application reading the terminal
  cause must see `noServers` rather than a clean end or another cause, and the
  peer must observe no replacement connection accepted or handshaken, since a
  zero budget admits no attempt.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the deterministic
loopback peer, unchanged. The peer scripts each accepted connection's `INFO`
by zero-based accept order, records every parsed command with the connection
it arrived on, and counts accepted connections. A second greeting is available
for a replacement accept that must never happen. No `nats-server`, external
host, broker or network service is reached.

`NatsTransportTest/ContractReconnectPolicyTcp11i.lean` drives the caller and
states the relations. The public start returning a Client, the parsed initial
`CONNECT` on connection 0 and the accepted count of exactly one are the
positive controls; a mismatch or watchdog expiry before the close is a setup
failure, not the asserted outcome. The driver arms the public
`waitClosedDetailed` call together with the peer's second-accept wait, closes
connection 0, and races them: a replacement accept, a terminal wait that does
not settle, and a wrong terminal result are all the scenario's own failure,
not setup. On `.some .noServers` it reads the accepted count and the parsed
`CONNECT` set and requires exactly one of each, on connection 0. It closes the
one Client exactly once on every path after a live start, appends a cleanup
diagnostic to the primary outcome rather than replacing it, and shuts the peer
down in the outer `finally`.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build NatsTransportTest.ContractReconnectPeer && timeout 120 lake env lean --run NatsTransportTest/ContractReconnectPolicyTcp11i.lean'
```

The driver is invoked through the direct `lake env lean --run` form. It
accepts the selector `TCP11i`; with no argument it runs the same single
scenario, and every other argument is invalid and exits `2`.

Exit `0` means every relation held. Exit `1` means the scenario's own `Then`
did not hold: the run prints the observation it made instead, and a
replacement connection accepted after the loss, a terminal wait that does not
settle, and a terminal wait resolving a clean end or another cause are that
failure's decisive forms. Exit `3` is a setup or positive-control failure
before the close, including a start that returns an error, a missing parsed
initial `CONNECT`, an accepted count other than one before the loss, a
teardown `Client.close` that returns an error or raises, and a pre-loss action
that raises. A cleanup diagnostic is appended to the primary outcome without
changing it: a primary assertion stays exit `1` and a primary setup failure
stays exit `3`, while a passing scenario whose close failed becomes exit `3`.
Exit `2` is an invalid selector.
