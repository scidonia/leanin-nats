# A finite server-delivery limit survives a loss as a remaining count

### TCP10d — a queue Subscription's absolute limit replays, drains and retires

- **Actor:** a TCP application caller using only the public
  `Nats.Transport.TCP.Client` and the `Subscription` handles it returns.
- **Boundary:** the public `Subscription.autoUnsubscribe` result, the caller's
  public `Client.waitClosedDetailed` task raced against the fake clock's
  retry-arm event, public `Subscription.next` results, and the fake peer's two
  distinct traffic directions. In the client-to-peer direction the peer parses
  the caller's connection-tagged `SUB` and `UNSUB`, and the client-originated
  `PONG` it records is the caller's response to a `PING` the peer sent earlier
  on that same connection. In the peer-to-client direction the peer writes
  `INFO`, `MSG` and `PING` inputs to a chosen connection, and a peer-to-client
  `PONG` is only the peer's response to a preceding client-originated `PING`
  on that same connection. `MSG` delivery is observed only through public
  `Subscription.next`. No internal Session/Connection call is a scenario
  action.
- **Given:** a loopback `nats://` fake peer sends the configured `INFO`
  greetings. The caller establishes one queue subscription with
  `subscribeWithQueue "work" "workers"`, and the peer positively parses
  `SUB work workers <sid>`: its subject is `"work"`, equal to the requested
  subject and the returned handle's `subject`; its queue is `"workers"`, equal
  only to the call's `queueGroup` argument; and its SID equals the returned
  handle's `sid`. `Subscription` exposes only `subject` and `sid`, so there is
  no queue field on the handle to bind. The peer sends two exact `MSG`s to
  that SID and then a server `PING`; the caller answers the `PING`, which
  positively shows both deliveries were received, and deliberately leaves both
  queued, so the connection's server-delivery count is `2` while the caller has
  dequeued nothing. The caller then makes the connected `autoUnsubscribe 5` and
  the peer positively parses `UNSUB <sid> 5`. A second queue subscription made
  with `subscribeWithQueue "second" "workers"` has a positive parsed
  `SUB second workers <second sid>`: its subject is `"second"`, equal to the
  requested subject and that handle's `subject`; its queue is `"workers"`,
  equal only to that call's `queueGroup` argument; and its SID equals that
  returned handle's `sid`; two accepted `MSG`s follow before the caller sets
  its absolute limit to `2`, so its received count already meets that limit
  while it is still live. A zero-limit queue subscription made with
  `subscribeWithQueue "zero" "workers"` likewise has a positive parsed
  `SUB zero workers <zero sid>`: its subject is `"zero"`, equal to the
  requested subject and that handle's `subject`; its queue is `"workers"`,
  equal only to that call's `queueGroup` argument; and its SID equals that
  returned handle's `sid`; it has one live control `MSG` that its public `next`
  receives before the caller calls `autoUnsubscribe 0`. Before the loss the
  peer's accepted-connection count reads exactly `1`. The caller then starts
  one public `waitClosedDetailed` task and records the fake clock's arm cursor;
  the fake clock is not advanced by elapsed time.
- **When:** the peer closes the first accepted connection with
  `Peer.closeConnection 0`, and the caller selects that same public wait task
  against `FakeClock.raceWithArm cursor closedTask`.
- **Then:** during recovery, the same public `waitClosedDetailed` task remains
  pending. The caller's single offline `autoUnsubscribe 5` returns
  `.ok ()` before any replacement is accepted and writes nothing to the lost
  socket: that connection's parsed `UNSUB` list still holds exactly one
  `UNSUB <sid> 5`, and the peer's accepted-connection count is still `1`.
- **Replay, drain and retirement:** connection 2 positively parses the primary
  replay `SUB work workers <sid>`: its subject is `"work"`, equal to the
  requested subject and the primary handle's `subject`; its queue is
  `"workers"`, equal to the call's `queueGroup` argument; and its SID equals
  the primary handle's `sid`. Later in parsed command order on that connection
  it parses the matching `UNSUB <sid> 3`. The two undrained `MSG`s are what
  establish server-received count `2`, so the remaining count proves replay
  used them rather than caller consumption. Three further exact `MSG`s are
  accepted under the default local queue capacity; the public handle returns
  the five payloads in FIFO order, and a direct public `Subscription.next`
  task then returns `none` once the accepted prefix has drained and the
  mailbox is closed. Once
  the accepted prefix drains and the mailbox is closed, another call on that
  retired handle returns `.badSubscription` with the exact message
  `nats: invalid subscription`, and it adds no `UNSUB` to the positively
  controlled primary-SID detector.
- **Zero and already-reached controls:** the second queue SID, whose received
  count already meets its absolute limit of `2` while it is live, produces a
  plain `UNSUB <second sid>` with no count; its two-message accepted prefix
  drains in FIFO order and a direct public `Subscription.next` task then
  returns `none`. The zero-limit queue SID returns `.ok`, produces a plain
  `UNSUB <zero sid>` with no count and retires the SID; after its accepted
  prefix drains, the same direct public `Subscription.next` task returns
  `none`. The pre-retirement
  messages each handle delivers are the affirmative control for the public
  delivery detector. Both retired SIDs have no `SUB` on connection 2: the same
  parsed-`SUB` detector positively finds each of them on connection 1, and
  positively parses the active primary SID's replayed `SUB` on connection 2.
  Only after that primary replacement `SUB` and its `UNSUB <sid> 3` are parsed,
  in that order, does the peer send a `PING` and await the client's `PONG`.
  That answer follows replay completion, after which the detector finds
  neither retired SID on connection 2.
- **Other assertions:** the same public terminal-wait task stays pending
  through recovery, and resolves to a clean `none` only after an explicit
  `Client.close`. The
  Session-interest and engine-mailbox reclamation behind the retired handle is
  checked by the existing pure-state `retiredInterestReclaimedAfterDrain` check
  and source review; no private state is exposed in this scenario.
- **Why:** the limit is a server-delivery count, not a caller-consumption
  count, so a recoverable loss must replay the same queue SID with the
  remaining count while an offline update stays desired state, and a retired
  SID must end its mailbox only after its accepted prefix and never accept
  another limit.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, accepts connections with per-connection ids and scripted `INFO` values,
and parses the client-originated `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING`/
`PONG` lines with their operands and command order, recording each parsed
command against its connection and counting accepted connections. The two
PONG directions are distinct, and each is bound to the PING that initiated it
on the same connection. A client-originated `PING` reaches the parser on its
connection, and the peer may write a peer-to-client `PONG` back on that same
connection as its response. Separately, a client-originated `PONG` reaches the
parser on its connection as the client's response to a `PING` the peer wrote
earlier on that same connection, so the parsed PONG is bound to the peer PING
that initiated it and not to the other direction. The peer writes `INFO`,
`MSG` and `PING` inputs to a chosen connection, and `MSG` delivery is observed
only through the public `Subscription.next` result. Its fake clock records
absolute wait targets and publishes each arm it is asked to arm;
`FakeClock.raceWithArm` selects a public task against the first arm after a
recorded cursor, and nothing is released by elapsed time. The first arm after
the cursor is the retry target the wait task is selected against; the scenario
releases that target only after observing the offline `autoUnsubscribe 5`
result and the unchanged lost-connection state.

`NatsTransportTest/ContractReconnectClientTcp10d.lean` drives the caller and
states the relations. No `nats-server`, external host, broker or network service
is reached. A bounded wait only guards initial `INFO`/`SUB` parsing, peer
acceptance, expected messages, replay observation and explicit-close cleanup;
its expiry is a setup failure, never the outcome the scenario asserts. Terminal
mailbox end is observed only through a direct public `Subscription.next` task
under an outer watchdog; a watchdog expiry or task error is a setup failure,
never a successful `none`. After the replacement `SUB` and its `UNSUB` are
parsed, the peer sends `PING` and awaits the client's `PONG` as the
replay-completion barrier before asserting that a retired SID was not replayed.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-client-tcp10d && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10d TCP10d'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
