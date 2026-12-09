# An offline request replays its inbox before its buffered PUB and returns the peer's reply

### TCP14b — a request submitted during reconnect receives its reply after its inbox SUB

- **Actor:** an application caller using one public `Client.request` on a
  Client whose original peer connection has just been lost.
- **Boundary:** that same request task's result plus the fake peer's parsed,
  connection-tagged commands. The caller invokes the public request; peer
  parsing, the loopback carrier and the fake clock's arm selector are test
  controls, not calls into the client's implementation.
- **Given:** a loopback plaintext fake peer and a Client started with
  `Client.Testing.startWithFetchClock`, `pingIntervalMs := 0`,
  `reconnectWaitMs := 200` and `reconnectJitterMs := 0`. The peer positively
  parses the initial connection-0 `CONNECT`. The caller starts one public
  `Client.waitClosedDetailed` task and records the fake clock's arm cursor
  immediately before the loss. The peer then closes connection 0. The public
  close task and the fake clock's next arm are the two controls from that
  point.
- **When:** the caller races that public `waitClosedDetailed` task against the
  fake-clock arm captured before the loss; the `200` ms retry arm is observed
  first and is held. While it is held the caller submits exactly one public
  `Client.request "during" "ask" 10000` while disconnected, and the arm is
  released only after the fake clock positively reports that this
  Request's own pending `10000` ms timeout wait has been armed. That observed
  timeout wait is the submission control: it shows the request entered the
  client's request state, rather than the request task merely having been
  started. With `pingIntervalMs := 0`, one request and the default `5000` ms
  connection timeout, a pending `10000` ms wait can only be that request's own
  timeout, and a missing wait within the bounded watchdog is a setup failure,
  not this contract's failure.
- **Then:** the held `200` ms arm is released only after the caller submits the
  request and its pending `10000` ms timeout wait was observed, the peer accepts
  replacement connection 1, and parses a connection-1 `SUB` whose subject is
  the Request's exact reply inbox and whose SID is the SID used to send the
  reply. On that same connection the peer parses exactly one `PUB` bound to
  subject `"during"`, that same reply inbox, and payload `"ask"`, with the
  inbox `SUB` index preceding that `PUB` index. The peer sends `"reply"` on the
  parsed SID, and the same public Request returns exactly `"reply"`. No
  connection-0 `PUB` for `"during"` exists, and the relation and count are
  asserted from parsed command fields, not token presence.
- **Why:** recovery restores a request submitted while disconnected without
  losing its reply inbox or publishing it before that inbox is established.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` is the existing loopback fake
peer and fake clock, reused unchanged. It binds loopback on an OS-chosen port,
accepts connections with zero-based ids, parses the client-originated
`CONNECT`/`SUB`/`PUB` lines with their operands and command order, records each
parsed command against its connection, records request `PUB`s with their reply
inboxes, and exposes `Peer.closeConnection`, `Peer.waitAccepted`,
`Peer.waitCommand`, `Peer.commandsOn`, `FakeClock.raceWithArm` and
`FakeClock.waitTarget`. `FakeClock.waitTarget` reports whether a wait with an
exact target is pending, ignoring an earlier unrelated deadline, under a
bounded watchdog; the driver uses it to confirm the `10000` ms request timeout
wait is pending while the `200` ms retry arm is still held. Peer close, the
watchdog and the arm selector are setup controls; no `Then` uses elapsed time,
and no real broker or network service is used.

`NatsTransportTest/ContractReconnectRequestsTcp14b.lean` drives the caller and
states the relations. It imports neither `ContractReconnectRequests.lean` nor a
TCP14a, TCP14c or aggregate driver, and it accepts only the selector `TCP14b`.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-requests-tcp14b && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14b TCP14b'
```

A passing run prints TCP14b's `PASS` line and exits `0`. A scenario that does
not hold prints `FAIL` with the observation it made instead and exits `1`. A
missing or any other selector is rejected with exit `2` before any scenario
runs.
