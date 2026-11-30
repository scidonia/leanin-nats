# An idle direct-TLS client reports a passive close as a typed TLS I/O failure

### TLS9 — an idle verified-TLS client's abrupt passive close is `.tls (.io message)`

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client, holding one idle direct-TLS client.
- **Boundary:** the public `Nats.Transport.TCP.Client.waitClosedDetailed` of
  the client that `start` returned for a verified direct-TLS connection.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; the
  application already started with that authority as `caFile`, the loopback
  host, and the listener's port, so the connection completed verified TLS; the
  application has issued no command and has none pending after `start`; and
  the fixture has killed the broker with `SIGKILL`, so the TLS stream has ended
  without a `close_notify`.
- **When:** the application calls `waitClosedDetailed` once.
- **Then:** within 5,000 ms the call returns `.some (.tls (.io message))` with a
  non-empty diagnostic. A `.some (.transport _)`, a `none` clean end, a call
  that has not returned within 5,000 ms, a raised exception, and any other
  `ClientError.tls` category are each a failure of this scenario, not accepted
  in its place.
- **Why:** a caller must be able to tell a verified TLS connection cut without
  a `close_notify` from an orderly close or a NATS transport failure, and the
  typed error category is the steering decision that keeps verification,
  deadline, and stream failures distinguishable. The client is idle so the
  reported cause is the passive termination itself rather than a command's
  own outcome.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — the same temporary authority,
certificate, and loopback TLS-required `nats-server` as TLS1, plus the
fixture's `abruptStop`, which sends the server `SIGKILL` and reaps it so the
TLS stream ends without a `close_notify`. TLS9 needs no relay: with no command
pending, the client's read side is what observes the cut stream.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsPassiveClose.lean` drives the application and
states the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-passive-close
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-passive-close

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
