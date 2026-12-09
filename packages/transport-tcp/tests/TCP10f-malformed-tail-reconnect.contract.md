# The original Subscription returns a message before a malformed tail is handled

### TCP10f — the original public `Subscription.tryNext` returns the one complete message in a raw read whose tail is malformed

- **Actor:** a TCP application caller using only the public
  `Nats.Transport.TCP` `Client.subscribe "foo"` and the resulting
  `Subscription.tryNext`.
- **Boundary:** the immediate result of that same handle's public
  `Subscription.tryNext`. The peer's connection-1 `FIN` is synchronization
  only; an internal call, a replacement handle or a reconnect event does not
  substitute for this public result.
- **Given:** the caller starts one plaintext loopback client with
  `pingIntervalMs := 0` and a frozen fake clock, and subscribes to `foo`. The
  peer sends connection 1's `INFO` and no application bytes, positively parses
  the caller's `CONNECT` and `SUB foo`, and records the parsed SID `s`; the
  returned handle's `sid` equals `s`. The peer leaves its write side open and
  makes exactly one successful raw write containing
  `MSG foo s 2\r\nok\r\nNOT A COMMAND\r\n`; it sends no other connection-1
  bytes and does not close its write side. The test-only connection read
  adapter accepts the greeting unchanged, then collects only bytes actually
  returned by connection-1 reads until they equal that exact SID-bound target,
  reports that the target is buffered immediately before handing it to the
  parser as one read, and thereafter passes reads through unchanged. No caller
  close, drain, concurrent write, heartbeat or fake-clock advance occurs before
  the `Then`.
- **When:** after the adapter reports that the exact target has been collected
  and the peer's read side observes the client's own `FIN` on connection 1, the
  caller immediately invokes `subscription.tryNext`.
- **Then:** before any replacement connection is accepted or its `INFO` is
  sent, the original handle returns `some message`; `message.subject` is exactly
  `foo` and `message.payload` is exactly `ok`, the subject and payload bytes of
  the one raw `MSG` addressed to the parsed SID `s`, with
  `s = subscription.sid`. `none`, a different subject or payload, a replacement
  handle or task, and a result obtained only after connection-2 acceptance or
  `INFO` do not satisfy this `Then`.
- **Why:** a complete message that arrived before a malformed tail must reach
  the caller through the handle it was subscribed with, rather than being
  discarded when the malformed remainder ends the connection.

## Fixture

`NatsTransportTest/ContractReconnectPeerTcp10f.lean` binds loopback on an
OS-chosen port, accepts connections with per-connection ids and scripted
`INFO` values, parses and records the client's `CONNECT`/`SUB`/`PING`/`PONG`
lines with their operands against the connection they arrived on, counts
accepted connections, records a connection ending only when its receive
returns end of stream, and can write raw bytes on a chosen connection. Its fake
clock records absolute wait targets and can release one recorded target; it has
no background pump, so nothing is released by elapsed time. No
`nats-server`, external host, broker or network service is reached.

`NatsTransportTest/ContractReconnectClientTcp10f.lean` drives the caller and
states the relations. It starts the client through the test-only
`Client.Testing.startWithConnectionReadAdapter` seam with the exact-target
adapter, records the fake clock's arm cursor, waits for the parsed original
`CONNECT` and `SUB foo`, verifies that the parsed SID is the returned handle's
`sid`, binds the target from that SID, makes the one raw write, waits for the
adapter's confirmation and the client's own `FIN`, and only then calls the
public `Subscription.tryNext`. A passing run may additionally observe, after
the `Then`, the retry wait the loss armed, release exactly that recorded target,
and positively parse the replacement connection's replayed `SUB foo` with the
same SID; these are synchronization and setup mechanics, not the outcome the
scenario asserts. A bounded wait guards initial parsing, the adapter's
confirmation, `FIN`, acceptance and replay; its expiry is a setup failure, never
the outcome the scenario asserts.

## Running

From the repository root:

```sh
timeout 120s nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-client-tcp10f && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10f TCP10f'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
