# A direct-TLS client refuses a certificate that does not name the host

### TLS3 — a trusted certificate naming another address is a typed host-mismatch refusal with no `CONNECT`

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** `Nats.Transport.TCP.start` against a real TLS-required
  loopback `nats-server`.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run whose only subject alternative name is
  `IP:127.0.0.2`; the listener bound so that both loopback addresses reach it;
  the application's configuration naming the trusted authority, the host
  `127.0.0.1`, and the listener's port; and the same run's trace parser, whose
  positive control must first recognize a `CONNECT` on a different connection
  id from a client that reaches the listener at `127.0.0.2`, the address the
  certificate does name.
- **When:** the application calls `start` once with that configuration.
- **Then:** `start` returns `.error (.tls (.connect message))` where `message`
  contains the identity refusal (`the server's certificate does not match
  127.0.0.1`); the trace parser recognizes the positive-control `CONNECT`,
  parsed with `tls_required = true`, under a different connection id; and the
  attempted connection's own id carries no parsed `CONNECT` line at all. A
  successful start, a timeout, a TLS stream failure, a plain
  `ClientError.connect` or `ClientError.transport`, a missing positive control,
  and a `CONNECT` on the attempted connection are each a failure of this
  scenario, not accepted in its place.
- **Why:** a trusted chain is not enough; the certificate must also name the
  host the caller asked for, and a mismatch must stop the connection before any
  protocol byte is sent.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — the same temporary authority,
certificate material, and trace log as TLS1, with the listener's certificate
carrying `subjectAltName=IP:127.0.0.2` and the listener accepting on both
loopback addresses. The positive control is a second application whose
configuration names `127.0.0.2`, which the certificate does match; its
`CONNECT` is parsed by the same trace parser under its own connection id. The
mismatch is produced by the certificate's name, not by a different client-side
verification setting: there is no setting that skips verification.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsNameMismatch.lean` drives both applications and
states the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-name-mismatch
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-name-mismatch

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
