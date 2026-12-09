# An expired request times out without replaying its inbox while the pending control request keeps its deadline

### TCP14c — an expired request returns its own timeout while the pending control request keeps its original deadline across recovery

- **Actor:** an application caller using two public `Client.request` calls on
  one TCP Client.
- **Boundary:** each Request call's own public result, the public `Client.flush`
  result that closes the replay barrier, plus the fake peer's parsed,
  connection-tagged `SUB`/`PUB`/`PING` commands and the fake clock's recorded
  wait arms. The peer's parsing, the loopback carrier and the fake clock's arm
  selector are test controls, not calls into the client's implementation.
- **Given:** a loopback plaintext fake peer and a Client started with
  `Client.Testing.startWithFetchClock`, `pingIntervalMs := 0`,
  `reconnectWaitMs := 2000` and `reconnectJitterMs := 0`, with fake time at
  `0`. The peer positively parses the initial connection-0 `CONNECT`. The
  caller captures the fake clock's arm cursor and submits
  `request "control" "one" 10000` and `request "expired" "two" 1000`, both while
  connection 0 is live. The peer positively parses both original inbox `SUB`s
  and both original `PUB`s on connection 0: each `PUB` is bound to its own
  subject, reply inbox and payload, the two reply inboxes are distinct, and each
  reply inbox's `SUB` is bound to that `PUB`'s reply inbox.
- **When:** after both original `PUB`s are parsed, the peer closes connection 0,
  and the caller races the same control Request task against the clock arm after
  the cursor, consuming arms until it has positively observed the `1000` ms and
  `10000` ms request-timeout arms and the `2000` ms retry arm, without advancing
  fake time.
- **Then:** with the `2000` ms retry arm held, fake time advances only to
  `1000`: the expired Request's own public result is `.timeout` while the
  control Request is still pending. Fake time then reaches the held `2000` ms
  retry arm: the replacement connection replays the control Request's exact
  inbox `SUB`, once. The caller then issues a public `Client.flush`: the peer
  parses that flush's `PING` on the replacement connection and answers it, and
  the flush returns `.ok`. Only after that parsed barrier does the request-`PUB`
  detector find no control or expired `PUB` on the replacement connection, and
  no `SUB` for the expired Request's inbox. The peer answers on the parsed
  control inbox SID, and the same control Request call returns exactly the
  payload `"reply"`. The clock's recorded arms after the cursor show the
  control Request's `10000` ms deadline armed once and no later deadline, so
  recovery neither re-armed nor moved it.
- **Why:** a request that expires locally must not resurrect its inbox across
  recovery, and a recoverable loss must not shorten, extend or replace a
  pending request's original deadline.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` is the existing loopback fake
peer and fake clock, reused unchanged. It binds loopback on an OS-chosen port,
accepts connections with zero-based ids, parses the client-originated
`CONNECT`/`SUB`/`UNSUB`/`PUB`/`PING` lines with their operands and command
order, records each parsed command against its connection, answers a parsed
`PING` with `PONG`, records request `PUB`s with their reply inboxes, and exposes
`Peer.closeConnection`, `Peer.waitAccepted`, `Peer.waitCommand`,
`Peer.commandsOn`, `FakeClock.raceWithArm` and the clock's recorded `arms` list.
The scenario closes the replacement connection's replay barrier with a public
`Client.flush` issued after the replayed control inbox `SUB`: the parsed
connection-1 `PING` and the flush's `.ok` result are that barrier, and the
request-`PUB` detector reads the connection only after it. The scenario also
reads the recorded arm targets after its cursor to show that the two Requests'
own deadlines and the configured retry delay were armed and that no later
control deadline was. Watchdogs bound only waits for those signals; no `Then`
uses elapsed time, and no real broker or network service is used.

`NatsTransportTest/ContractReconnectRequestsTcp14c.lean` drives the caller and
states the relations. It imports neither `ContractReconnectRequests.lean` nor a
TCP14a, TCP14b or aggregate driver, and it accepts only the selector `TCP14c`.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-requests-tcp14c && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14c TCP14c'
```

A passing run prints TCP14c's `PASS` line and exits `0`. A scenario that does
not hold prints `FAIL` with the observation it made instead and exits `1`. A
missing or any other selector is rejected with exit `2` before any scenario
runs.
