# A buffered publication that crosses the threshold is admitted and drains

### TCP13c — a 265-byte buffered PUB is admitted at the 256-byte pre-append threshold

- **Actor:** a TCP application caller holding one public
  `Nats.Transport.TCP.Client`.
- **Boundary:** the public `Client.publish`, `Client.flush`, `Client.close` and
  `Client.waitClosedDetailed` results, plus the fake peer's parsed,
  connection-tagged `PUB` command fields. The caller invokes public operations;
  peer parsing and the fake clock's retry-arm selector are test controls, not
  calls into the client's implementation.
- **Given:** a loopback plaintext `nats://` fake peer. The caller starts with
  `Client.Testing.startWithFetchClock` and `reconnectBufferBytes := 256`,
  `pingIntervalMs := 0`, `reconnectWaitMs := 1000` and
  `reconnectJitterMs := 0`. The peer positively parses the initial `CONNECT`
  on connection 0. The caller starts one public `waitClosedDetailed` task and
  records the fake clock's arm cursor immediately before the peer closes
  connection 0. The peer's close is the loss action; the caller selects that
  retained terminal task against the next retry arm, and whichever is observed
  first establishes the loss and retains the terminal-wait or retry-arm
  control. The caller sends no other offline publication.
- **When:** after that established loss and before any retry arm is released or
  a replacement is accepted, the caller invokes `Client.publish "x"` exactly
  once with the fixed 252-byte payload `boundaryPayload`. The fake clock is not
  advanced until that publish returns.
- **Then:** the publication returns `.ok ()`. With `PUB x 252` being the
  nine-byte command line, two bytes of CRLF, the 252-byte payload and two bytes
  of CRLF, the command is 265 serialized wire bytes. From zero pending bytes
  the pre-append admission measure sees `0 < 256` and admits it, so crossing
  the threshold does not refuse it. The retained `waitClosedDetailed` task has
  not settled; the caller selects it against the next retry arm and the arm
  wins. After that arm is released and the replacement is accepted, a public
  `Client.flush` returns `.ok ()`, and the peer parses exactly one `PUB` on
  connection 1 whose subject is the caller's `"x"`, whose reply is absent, and
  whose payload bytes equal the same fixed 252-byte payload. An explicit public
  `Client.close` then returns `.ok ()`, and the same retained
  `waitClosedDetailed` task resolves `.ok none`; the scenario awaits that
  eventual result under a bounded watchdog only as a hang guard.
- **Why:** a publication that pushes the buffered total past the configured
  threshold is admitted from below it and drains once on the replacement
  connection, rather than being refused or lost.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, accepts connections with zero-based ids and scripted `INFO` values,
parses the client-originated `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING`/`PONG`
lines with their operands and command order, and records each parsed command
against its connection. `Peer.closeConnection` is the peer-side loss action on
connection 0. No `nats-server`, external host, broker or network service is
reached.

The fake clock records every absolute wait target it arms and publishes each
arm it is asked to arm. `FakeClock.raceWithArm cursor closedTask` selects the
retained public task against the first arm after the recorded cursor; no
background pump runs.

Bounded waits guard only the initial `CONNECT` parse, replacement acceptance
and its parsed `CONNECT`, the public flush, the observation of the buffered
`PUB`, and the eventual terminal result after the explicit close. The driver
does not call `awaitClientFin`, and no assertion depends on the peer observing
a client FIN. `NatsTransportTest.ContractReconnectBufferLimitsTcp13c.lean`
drives the caller and states the relations.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-buffer-limits-tcp13c && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-buffer-limits-tcp13c TCP13c'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
