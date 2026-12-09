# Offline publications, the bounded writer, and in-flight flushes

### TCP13a — an offline interest and PUB replay on one replacement connection

- **Actor:** an application caller creating an interest and publishing during an
  established reconnect.
- **Boundary:** each public result and the parsed commands of one replacement
  connection.
- **Given:** the peer confirms the original `SUB foo`, closes the connection,
  and the caller's offline publish is submitted while the client is
  reconnecting.
- **When:** the caller waits for the replacement connection.
- **Then:** the offline PUB is accepted; on the replacement connection
  (`connection = 1`) the peer parses the replay `SUB foo` bound to the caller's
  handle and exactly one `PUB during` bound to the caller's subject, reply and
  payload.
- **Why:** a publication accepted during an established reconnect is delivered
  on the replacement connection together with the replayed interest, each
  parsed command bound to the caller's own handle and inputs.

### TCP13b — `retryOnFailedConnect` admits a publish while the initial retry is pending

- **Actor:** a caller of `start` with `retryOnFailedConnect := true`.
- **Boundary:** the returned Client and the publish result.
- **Given:** the peer withholds connection 1's `INFO`, then answers connection 2.
- **When:** the caller publishes after `start` returns a reconnecting Client.
- **Then:** the PUB is accepted and its parsed command appears on connection 2.
- **Why:** the opt-in initial retry must expose the same bounded offline writer
  as an established reconnect.

### TCP13d — the default 8 MiB threshold

- **Actor:** an application caller using the default `Config`, with the
  reconnect-buffer threshold unoverridden; `pingIntervalMs := 0` is the only
  timing override.
- **Boundary:** the public `Client.publish` results, the caller's public
  `Client.waitClosedDetailed` task raced against the fake clock's retry-arm
  event, and the fake peer's parsed, connection-tagged `PUB` commands. The
  caller invokes public operations; peer parsing and the fake clock's arm
  selector are test controls, not calls into the client's implementation.
- **Given:** a loopback plaintext fake peer and a client started with
  `Client.Testing.startWithFetchClock` from the default `Config`, overriding
  only the loopback address and `pingIntervalMs := 0`; `reconnectBufferBytes`
  is the documented default `8 * 1024 * 1024`. The peer positively parses the
  initial connection's `CONNECT`. The caller starts one public
  `waitClosedDetailed` task and records the fake clock's arm cursor
  immediately before the peer closes connection 0, then selects that same task
  against `FakeClock.raceWithArm cursor closedTask`. On the reconnecting route
  the retry arm wins and the task remains pending. If the task settles first,
  that terminal result is the loss control and the caller still observes the
  first publish rather than short-circuiting it. The large payload is
  1,048,559 bytes, whose `targetFrame "x" payload` serialization is exactly
  1,048,576 wire bytes; `oneByte` serializes as exactly 12 wire bytes; eight
  large commands total 8,388,608 bytes, the default threshold itself.
- **When:** after the loss and before that retry arm is released or a
  replacement is accepted, the caller invokes `Client.publish "x"` with the
  large payload eight times, then once more with `oneByte`.
- **Then:** each of the eight large calls returns `.ok ()`. The 12-byte call
  returns `.error .reconnectBufferExceeded` with `ClientError.message` exactly
  `nats: outbound buffer limit exceeded`. On the arm-winning route the
  retained `waitClosedDetailed` task is still pending when the arm wins and
  while the eight commands are tested; after that exact arm is released and a
  public flush barrier returns `.ok ()`, replacement connection 1's parsed
  `PUB` records bound to subject `"x"`, no reply and the 1,048,559-byte
  payload are exactly eight. That positive count establishes the admitted
  large commands drained; it makes no claim about a refused 12-byte `PUB`
  without a positive control.
- **Why:** the documented default bound must admit exactly its threshold and
  refuse the next command, and the eight admitted frames must be the ones the
  replacement connection carries.

### TCP13f — an in-flight flush fails with `flushConnectionClosed`

- **Actor:** a caller holding one established TCP `Client` and one in-flight
  flush on it.
- **Boundary:** two distinct public `Client.flush` results on that same Client.
- **Given:** the peer parses the first flush `PING` on connection 0, its
  automatic `PONG` answering is disabled so only an explicit `PONG` answers a
  `PING`, and it then closes that connection.
- **When:** the first call settles, and the caller asks for a distinct second
  flush while the client is still gated on its own retry arm, before the caller
  releases that exact arm.
- **Then:** the first call returns `ClientError.flushConnectionClosed` with the
  exact message `nats: connection closed`, and that original flush is not
  re-armed on the replacement connection. The second call stays pending until
  the caller releases that exact retry arm, the peer parses the replacement
  connection's `PING`, and the caller sends its `PONG` on that connection; then
  that same second call returns `.ok ()`.
- **Why:** a pending flush belongs to the lost connection, while a flush asked
  for afterwards belongs to the replacement and must wait for its own `PONG`
  rather than an early failure or the transport cause.

### TCP13i — an active publish whose write fails returns its typed transport cause and is not replayed

- **Actor:** an application caller holding an established TCP `Client`.
- **Boundary:** one public `Client.publish` result and the same loopback peer's
  parsed PUB records across the original and the replacement connection.
- **Given:** `pingIntervalMs := 0`, a fake retry clock, and the caller's
  affirmative control `PUB` for the target `(subject, payload)` positively
  parsed on connection 0. A one-shot writer adapter around `Channel.write`
  delegates every other write; for the selected target `PUB` it forwards only a
  strict byte prefix through the real channel, then returns the configured
  `IO.Error`, leaving that command's delivery ambiguous. The fake retry clock is
  still held at the retry arm the failure arms.
- **When:** the caller invokes `client.publish` once more with the same subject
  and payload.
- **Then:** the result is exactly `.error (.transport
  s!"writing to the server failed: {injectedError}")`, whose message is derived
  from the same injected `IO.Error`. After the retry is released and the same
  Client recovers, the parsed detector finds exactly one target `PUB` across
  connections 0 and 1: the affirmative control on connection 0. The ambiguous
  command is not replayed on the replacement connection.
- **Why:** a write that may already have delivered a prefix must not be reported
  as accepted, and an ambiguous command must not be sent again.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` scripts the loss, the offline
window and the replacement dialogue, records serialized publication commands,
and withholds `PONG` where a scenario needs the flush pending.  The fake clock
releases retry waits at their recorded targets.  No `Then` uses elapsed time.

`NatsTransportTest/ContractReconnectPublishFlush.lean` drives the caller and
states the relations.

## Running

From the repository root, each scenario has its own focused selector.

TCP13a:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-publish-flush && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13a'
```

TCP13b:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-publish-flush && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13b'
```

TCP13d:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-publish-flush && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13d'
```

TCP13f:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-publish-flush && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13f'
```

TCP13i:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-publish-flush && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13i'
```

A passing run prints one `PASS` line for the selected scenario and exits `0`. A
scenario that does not hold prints `FAIL` with the observation it made instead
and the run exits `1`.