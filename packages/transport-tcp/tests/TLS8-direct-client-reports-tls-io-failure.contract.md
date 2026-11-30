# A direct-TLS client reports an abruptly cut TLS stream as a typed I/O error

### TLS8 — a pending flush over verified TLS fails as `.tls (.io message)` when the broker dies

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** the public `Client.flush` of a client that `start` returned
  for a verified direct-TLS connection.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; a
  loopback byte relay in front of that listener, through which the client's
  verified TLS session with the real listener runs end to end; the
  application already started with that authority as `caFile`, the relay's
  port, and the loopback host, and the fixture has told the relay to withhold
  every byte the listener sends, so a flush's `PONG` cannot reach the client.
- **When:** the application calls `flush` and waits on it, the broker's trace
  shows that connection's inbound `PING`, and the fixture then terminates the
  broker with `SIGKILL` without a TLS `close_notify` and releases the withheld
  path.
- **Then:** `flush` returns `.error (.tls (.io message))` with a non-empty
  diagnostic. A flush that succeeds, a clean end, a plain
  `ClientError.transport`, a `ClientError.tls .timeout` or `.connect`, a
  missing trace-confirmed `PING`, and a fixture failure to terminate the broker
  are each a failure of this scenario, not accepted in its place.
- **Why:** a caller must be able to tell an abruptly cut TLS stream from an
  orderly close, and the typed error category is the steering decision that
  keeps verification, deadline, and stream failures distinguishable; holding
  the `PONG` is what makes the failure the pending flush's own outcome rather
  than a race against a normally answered `PING`.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — the same temporary authority,
certificate, and loopback TLS-required `nats-server` as TLS1, plus `TlsRelay`:
a loopback byte relay that parses nothing, copies the client's bytes to the
listener, and withholds the listener's bytes once the fixture holds it. The
broker is killed with `SIGKILL` and reaped, so the TLS stream ends without a
`close_notify`. The trace, keyed by connection id, confirms the target
connection's `PING` before the kill; the withheld `PONG` is what keeps the
flush pending until then.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, server process, or relay outlives the
run.

`NatsTransportTest/ContractTlsIo.lean` drives the application and states the
relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-io
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-io

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
