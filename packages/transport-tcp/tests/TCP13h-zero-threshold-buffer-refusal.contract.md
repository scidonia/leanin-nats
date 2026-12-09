# A zero-byte reconnect buffer refuses the first offline publication

### TCP13h — the typed buffer-limit error for the first publication after an established loss

- **Actor:** a TCP application caller holding one public
  `Nats.Transport.TCP.Client` configured with `reconnectBufferBytes := 0`.
- **Boundary:** the public `Client.publish`, `Client.flush`, `Client.close` and
  `Client.waitClosedDetailed` results, plus the fake peer's parsed,
  connection-tagged `PUB` fields. The caller invokes public operations; the
  peer's parsing and the fake clock's arm cursor are test controls, not calls
  into the client's implementation.
- **Given:** a loopback plaintext `nats://` fake peer. The caller starts with
  `Client.Testing.startWithFetchClock`, `pingIntervalMs := 0`,
  `reconnectWaitMs := 1000`, `reconnectJitterMs := 0` and
  `reconnectBufferBytes := 0`. Before any loss, the caller publishes the
  distinctive control `PUB` whose subject is `"tcp13h.control"` and whose
  payload is `"tcp13h-payload".toUTF8`; the peer positively parses it on
  connection 0 with that subject, no reply subject, and exactly that payload.
  The caller then starts and retains one public `waitClosedDetailed` task and
  records the fake clock's arm cursor immediately before the peer closes
  established connection 0. The caller selects that retained terminal task
  against the next retry arm; whichever is observed first establishes the loss,
  and the caller retains that terminal-wait or retry-arm result. No other
  offline publication occurs.
- **When:** the caller invokes `Client.publish "tcp13h.control"
  "tcp13h-payload".toUTF8` exactly once, after the loss and before the retry
  arm is released.
- **Then:** that single offline publication returns
  `.error .reconnectBufferExceeded`, and `ClientError.message` for it is exactly
  `nats: outbound buffer limit exceeded`. On the fixed path the retry arm is
  observed first while the same retained `waitClosedDetailed` task is still
  pending. After the retry arm is released, a replacement connection is
  accepted and its parsed `CONNECT` is observed, a public `Client.flush`
  returns `.ok ()`, and the same detector — parsed `PUB`, subject
  `"tcp13h.control"`, no reply subject, payload
  `"tcp13h-payload".toUTF8` — finds exactly one matching `PUB` in the whole
  trace, on the pre-loss connection 0, with no matching `PUB` on the
  replacement connection or any later connection. The positive pre-loss control
  makes the absence of an after-loss publication meaningful. An explicit
  public `Client.close` then returns `.ok ()`, and the same retained
  `waitClosedDetailed` task resolves `.ok none`. When the retained waiter
  instead settles before any retry arm, that terminal result establishes the
  loss; the sole publication still runs, and its own result is asserted
  against the typed-error expectation above. No assertion depends on the peer
  observing a client FIN.
- **Why:** a zero threshold refuses the first publication buffered during a
  reconnect instead of silently holding or writing it, and the refusal is the
  public typed error rather than a transport close or an accepted publication.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, accepts connections with zero-based ids and scripted `INFO` values, and
parses the client-originated `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING`/`PONG`
lines with their operands and command order, recording each parsed command
against its connection. `Peer.closeConnection` is the peer-side loss action on
connection 0. No `nats-server`, external host, broker or network service is
reached.

The fake clock records every absolute wait target it arms, and
`FakeClock.raceWithArm cursor closedTask` selects the retained public terminal
task against the first arm after the recorded cursor. No background pump runs;
nothing is released by elapsed time. The driver does not call `awaitClientFin`,
and no assertion depends on the peer observing a client FIN.

`NatsTransportTest.ContractReconnectBufferLimitsTcp13h.lean` drives the caller
and states the relations. A bounded wait guards only the initial control `PUB`,
the replacement connection and its parsed `CONNECT`, and the flush after the
retry release; its expiry is a setup failure, never the outcome the scenario
asserts.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-buffer-limits-tcp13h && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-buffer-limits-tcp13h TCP13h'
```

A passing run prints the scenario's `PASS` line and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. An unknown or additional argument is rejected with a nonzero status
before any scenario runs.
