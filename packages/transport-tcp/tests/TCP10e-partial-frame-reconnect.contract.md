# The original Subscription's `next` task receives the message after a partial-frame loss

### TCP10e — the original public `Subscription.next` task receives the replacement connection's message

- **Actor:** a TCP application caller using only the public
  `Nats.Transport.TCP` `Client.subscribe` and the returned
  `Subscription.next`.
- **Boundary:** the result of the original public `Subscription.next` task,
  started before connection 1 is lost. The peer's connection-tagged parsed
  `SUB`/SID and its scripted `MSG` bytes establish the target and payload; the
  fake arm selector is synchronization only.
- **Given:** the caller starts a plaintext `nats://` client and subscribes to
  `foo`. On connection 1 the scripted loopback peer sends `INFO`, positively
  parses the caller's `CONNECT`, then its `SUB foo`, and the parsed SUB's SID
  equals the returned handle's `sid`. The caller starts the original
  `Subscription.next` task. The peer writes the incomplete frame
  `MSG foo <sid> 5\r\nhel` on connection 1 and leaves that connection open, so
  no complete message is available.
- **When:** the peer write-half-closes connection 1 while the original public
  task is pending. No Client-FIN barrier is used.
- **Then:** after recovery, that same original task returns a message whose
  subject is exactly `foo` and payload exactly `fresh`, the fields of the
  peer's scripted `MSG foo <sid> 5\r\nfresh\r\n` addressed to the same SID
  parsed from the replayed `SUB`. The caller starts no replacement task and
  uses no replacement handle. A `none` result, a different subject or payload,
  and a message delivered only to a new task or handle do not satisfy this
  `Then`.
- **Why:** the caller's in-flight read must survive the partial-frame loss and
  receive the replacement connection's message through the same public handle.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, accepts connections with per-connection ids and scripted `INFO` values,
parses the client-originated `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING`/`PONG`
lines with their operands and command order, records each parsed command
against its connection and counts accepted connections, and can send `MSG`,
`PING`, `PONG`, `-ERR` or raw bytes on a chosen connection or write-half-close
it. No `nats-server`, external host, broker or network service is reached. Its
fake clock records absolute wait targets and publishes each arm it is asked to
arm; `FakeClock.raceWithArm` selects a public task against the first arm after
a recorded cursor, and nothing is released by elapsed time.

`NatsTransportTest/ContractReconnectClient.lean` drives the caller and states
the relations. The driver starts the client and subscription, records the fake
clock's arm cursor, starts the original `Subscription.next` task, writes the
incomplete prefix, write-half-closes connection 1, and races that same task
against `FakeClock.raceWithArm cursor nextTask`. When the retry arm wins, the
driver advances the fake clock to that exact recorded target and only then
waits for the replacement connection, its fresh `INFO`, the replayed `SUB`
with that SID, and the exact `MSG` before observing the same task's result.
These are synchronization
and setup mechanics, not additional scenario actions. A bounded wait only
guards initial `INFO`/`CONNECT`/`SUB` parsing, replacement acceptance, replay
observation and the expected message; its expiry is a setup failure, never the
outcome the scenario asserts.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-client && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client TCP10e'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
