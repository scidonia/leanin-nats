# A recovered TCP client adopts the fresh INFO's header support in its replacement handshake and header publish

### TCP21a — after a partial-frame loss, a replacement connection whose INFO advertises `headers:true` yields a CONNECT with `headers:true`, an accepted header-bearing publish parsed as one HPUB, and the original `Subscription.next` result on the replayed SID

- **Actor:** a TCP application caller holding one public
  `Nats.Transport.TCP.Client`, a `Subscription` returned by that client, and one
  `Nats.Headers.HeaderBlock`.
- **Boundary:** the public `Client.publish` call and the original public
  `Subscription.next` result, plus the fake peer's connection-tagged parsed
  `CONNECT`, `SUB` and `HPUB` fields. The caller invokes only public operations;
  the fake peer and fake clock are controls. No internal Session or Connection
  call is a scenario action.
- **Given:** two independent cases — a plaintext `nats://` peer and a verified
  `tls://` peer — both against the unchanged
  `NatsTransportTest/ContractReconnectPeer.lean` fixture at SHA
  `7e0dae74040e1fb20320822ad7da8fa60dd713c6c044e696a1bece2e67727e37`.
  Connection 0 is greeted with `Peer.infoLine "tcp21a-nonce-1"
  (headers := false)` and connection 1 with `Peer.infoLine "tcp21a-nonce-2"
  (headers := true)`; the peer assigns those lines by zero-based accept order.
  The caller subscribes once to `foo`, and the peer positively parses the exact
  connection-0 `SUB` whose subject is `foo` and whose SID is the returned
  handle's `sid`. The caller starts the original `Subscription.next` task, the
  peer writes a partial `MSG foo <sid> 4` frame (the declared body is four bytes;
  only its prefix arrives), and the peer then closes connection 0. The caller
  awaits the same Client's own retry arm and releases exactly that arm's
  recorded target. The replacement connection is connection 1; the peer
  positively parses its replayed `SUB` for the same handle's `sid`, and that
  replay's subject is `foo`. The scripted INFO lines are parsed as JSON, so the
  expected `headers` values come from those lines rather than from a retyped
  literal, and the replacement `CONNECT` is parsed as JSON for its own typed
  `headers` member.
- **When:** after the replacement `INFO` and `CONNECT` have been parsed and the
  replayed `SUB` has been bound, the caller invokes public `Client.publish`
  once with the fixed subject `transport.contracts.reconnect.info.tcp21a`, its
  payload, and the typed block `X-Tcp21a: 1`. The peer then sends one complete
  `MSG foo <sid>` whose payload is `fresh` to the parsed connection-1 `SUB`
  SID.
- **Then:** the replacement connection's parsed `CONNECT` carries the exact
  member `"headers":true`, equal to the `headers` member of the INFO line that
  greeted that same connection. The public header-bearing publish returns
  `.ok ()`. The peer parses exactly one `HPUB` on connection 1; its `subject`
  field is the caller's fixed subject, it carries no reply field, its raw
  header bytes are exactly the canonical encoding of the supplied block and
  parse back to that block, and its payload is byte-for-byte the caller's
  payload. The original `Subscription.next` task, started before the loss,
  returns a message whose subject is exactly `foo` and whose payload is exactly
  `fresh`, addressed to the parsed connection-1 replay SID. Both routes run and
  are reported under their own labels even when the first does not hold.
- **Why:** a server that advertises header support only on the replacement
  connection has announced a capability that connection's handshake must adopt.
  A caller that publishes with headers after recovery must have that publish
  accepted and reach the wire as `HPUB`, with the caller's subject, block and
  payload as the parsed fields, while a read that was already pending on the
  original handle must still return the next delivery on the replayed SID.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` is reused unchanged. It binds
loopback on an OS-chosen port, accepts connections with per-connection ids and
scripted `INFO` values assignable by accept order through `Peer.start`'s
`greetings`, parses the client-originated `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/
`PING`/`PONG` lines with their operands and command order, records each parsed
command against its connection, counts accepted connections, and sends `MSG`,
`HMSG`, `PING`, `PONG`, `-ERR` or raw bytes on a chosen connection or closes it.
`Peer.infoLine` exposes the greeting's `headers` input. No `nats-server`,
external host, broker or network service is reached. Its fake clock records
absolute wait targets and publishes each arm it is asked to arm;
`FakeClock.raceWithArm` selects a public task against the first arm after a
recorded cursor, `FakeClock.advanceTo` releases exactly a recorded target, and
nothing is released by elapsed time.

`NatsTransportTest/ContractReconnectInfoPolicyTcp21a.lean` drives the caller and
states the relations. It is dedicated to this route pair: it accepts no
argument or exactly the selector `TCP21a`, runs the plaintext route and then the
verified-TLS route under separate labels, and rejects any other argument with
status `2` before any route. There is no aggregate selector and no shared
driver. It parses the replacement connection's `CONNECT` as JSON and compares
its typed `headers` member with the typed `headers` member of the scripted
`INFO` that greeted that connection. Bounded waits only guard
CONNECT/SUB/HPUB parsing, peer acceptance, replay observation and the expected
message; their expiry is a setup failure, never the outcome the relation
asserts.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-info-tcp21a && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-info-tcp21a TCP21a'
```

Passing the selector `TCP21a`, or no argument at all, runs both labeled routes.
A passing run prints each route's `PASS` line and exits `0`. A route that does
not hold prints `FAIL` with the observation it made instead, the other route
still runs, and the run exits `1`. An unknown or additional argument is
rejected with status `2` before any route runs.
