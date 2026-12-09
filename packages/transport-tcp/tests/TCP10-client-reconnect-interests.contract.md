# Interests created during an outage replay; a removed one does not

### TCP10c — offline plain, queue and wildcard interests replay and a removed interest does not

- **Actor:** a TCP application caller maintaining plain, queue and wildcard
  interests through one public `Nats.Transport.TCP.Client`.
- **Boundary:** the public `Client.waitClosedDetailed` task raced against the
  fake clock's retry-arm event, the public return values of `subscribe`,
  `subscribeWithQueue` and `unsubscribe`, and the fake peer's parsed replacement
  `SUB` records.
- **Given:** a loopback `nats://` fake peer sends the configured `INFO`
  greetings. The caller uses the existing fake-clock client constructor and
  successfully calls public `subscribe "orig"`. The peer positively parses the
  initial connection's `SUB`, and its parsed subject and SID are bound to the
  returned handle's `subject` and `sid`. Immediately after that parsed `SUB` and
  before the loss, the caller reads the peer's accepted-connection count and
  requires exactly `1`, retaining it as the affirmative control for the
  accepted-count detector. Before the loss the caller starts one public
  `waitClosedDetailed` task and records the fake clock's arm cursor; the fake
  clock is not advanced by elapsed time.
- **When:** the peer closes its initial connection with `Peer.closeConnection 0`,
  and the already-started public wait task is raced against
  `FakeClock.raceWithArm cursor closedTask`. Neither a Client FIN nor the
  polling `FakeClock.waitArmed` is a loss barrier.
- **Then:** the retry-arm selector wins while the same public wait task is
  pending, and that task is unfinished when the offline calls are made. With
  the arm target unreleased, the caller calls `subscribe "plain.new"`,
  `subscribeWithQueue "queue.new" "workers"`, `subscribe "wild.*"`, and
  `unsubscribe original`; all four public results are accepted. After those
  operations the caller reads the same accepted-connection counter and requires
  it to equal the saved pre-loss value and `1`, before the retry target is
  released. The caller then advances fake time only to the selected target, the
  peer accepts the replacement connection and sends a fresh `INFO`, and each
  replacement `SUB` is matched by connection and the returned handle's SID: its
  parsed SID equals that handle's `sid`, its parsed subject equals that
  handle's `subject` and the exact input subject, and its queue is `none` for
  the plain and wildcard handles and `some "workers"` for the queue handle. The
  same parsed-`SUB` detector that positively found the original SID on the
  initial connection finds no replacement `SUB` with that removed SID. The same
  wait task remains unfinished through recovery and resolves to `none` after an
  explicit clean `Client.close`. A settled wait during recovery, a refused
  offline operation, an unbound or absent replacement `SUB`, a replayed removed
  SID, and a timeout or watchdog expiry do not satisfy this `Then`.
- **Why:** the replacement connection must represent the caller's current
  desired interest set, not the socket that first carried an interest.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port and accepts connections with per-connection ids and scripted `INFO` values;
it parses `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING` with their operands and
command order, records each parsed command against its connection, and reports
accepted-connection counts. Its fake clock records absolute wait targets and
publishes each arm it is asked to arm; `FakeClock.raceWithArm` selects a public
task against the first arm after a recorded cursor, and nothing is released by
elapsed time.

`NatsTransportTest/ContractReconnectInterestsTcp10c.lean` drives the caller and states
the relations. No `nats-server`, external host, broker or network service is
reached. A bounded wait only guards initial `INFO`/`SUB` parsing, peer
acceptance, parsed replay observation and explicit-close cleanup; its expiry is
a setup watch, never the outcome the scenario asserts.

## Running

From the repository root:

```sh
timeout 120s nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-interests-tcp10c && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-interests-tcp10c TCP10c'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
