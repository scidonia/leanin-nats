# A pending queue `Subscription.next` receives the replacement connection's message on the replayed queue SID

### TCP10g — a queue Subscription's in-flight read survives a loss on the replayed queue SID

- **Actor:** a TCP application caller using only the public
  `Nats.Transport.TCP.Client` and the queue `Subscription` handle returned by
  `subscribeWithQueue`.
- **Boundary:** the public `Client.subscribeWithQueue "work" "workers"` call,
  the same handle's public `Subscription.next`, the peer's connection-tagged
  parsed `SUB`/`MSG`, and the fake clock's retry-arm event. `MSG` delivery is
  observed only through that handle's `next`. No internal Session or Connection
  call is a scenario action.
- **Given:** a loopback `nats://` fake peer sends the configured `INFO`
  greetings. The caller establishes one queue subscription with
  `subscribeWithQueue "work" "workers"`, and the peer positively parses
  `SUB work workers <sid>`: its subject is `"work"`, equal to the requested
  subject and the returned handle's `subject`; its queue is `"workers"`, equal
  only to the call's `queueGroup` argument; and its SID equals the returned
  handle's `sid`. `Subscription` exposes only `subject` and `sid`, so the queue
  field is bound to the call's argument alone. The peer then sends one positive
  control `MSG work <sid>` whose payload is exactly `before`, and that same
  handle's public `next` returns a message whose subject is exactly `work` and
  whose payload is exactly `before`. After that control the caller starts a
  second public `next` task on that same handle and records the fake clock's
  arm cursor. The peer's accepted-connection count reads exactly `1`, and no
  wait is released by elapsed time.
- **When:** the peer write-half-closes connection 1 (`Peer.closeConnection 0`)
  while the second public `next` task is pending. No Client-FIN barrier and no
  elapsed time is used.
- **Then:** the fake clock's first retry arm after the recorded cursor wins
  while that same `next` task is still unfinished, and the caller advances the
  fake clock only to that arm's exact recorded target. The peer accepts exactly
  one replacement connection, connection 2, and positively parses the replayed
  `SUB work workers <sid>`: its subject is `"work"`, equal to the requested
  subject and the handle's `subject`; its queue is `"workers"`, equal to the
  call's `queueGroup` argument; and its SID equals the handle's `sid`. Only
  after that parsed replay does the peer send `MSG work <sid>` with payload
  exactly `after`, and the original pending task returns a message whose
  subject is exactly `work` and whose payload is exactly `after`. Binding is
  two-sided: the parsed replay `SUB`'s queue and SID are the call's and
  handle's, and the `MSG` the peer addresses to that SID is what the public
  result yields. Token presence is not the assertion. A `none` result, a
  different subject or payload, a retry-arm loss, or a message delivered only
  to a new handle or task does not satisfy this `Then`.
- **Why:** a caller already blocked in `next` when the connection is lost must
  receive the next delivery through the same public handle and the replayed
  queue SID, rather than losing the read, the queue group binding, or the SID's
  identity across recovery.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` is reused unchanged. It binds
loopback on an OS-chosen port, accepts connections with per-connection ids and
scripted `INFO` values, parses the client-originated
`CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING`/`PONG` lines with their operands and
command order, records each parsed command against its connection, counts
accepted connections, and sends `MSG`, `PING`, `PONG`, `-ERR` or raw bytes on a
chosen connection or write-half-closes it. No `nats-server`, external host,
broker or network service is reached. Its fake clock records absolute wait
targets and publishes each arm it is asked to arm;
`FakeClock.raceWithArm` selects a public task against the first arm after a
recorded cursor, and nothing is released by elapsed time.

`NatsTransportTest/ContractReconnectQueueTcp10g.lean` drives the caller and
states the relations. The driver runs this route alone, accepts only the
selector `TCP10g`, and rejects a missing or different argument with status `2`
before any scenario. It starts the client and queue subscription, binds the
parsed `SUB`'s subject, queue group and SID to the call and the returned
handle, sends the pre-loss control message, starts the second `next` task,
records the arm cursor, closes the connection, and races that same task against
`FakeClock.raceWithArm cursor pendingNext`. When the retry arm wins, it advances
the fake clock to that exact target, waits for replacement acceptance and the
replayed `SUB`, binds that replay's fields again, and only then sends the exact
recovery `MSG` and observes the same pending task's result. Bounded waits only
guard `CONNECT`/`SUB` parsing, peer acceptance, replay observation and the
expected message; their expiry is a setup failure, never the outcome the
scenario asserts.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-queue-tcp10g && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-queue-tcp10g TCP10g'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
