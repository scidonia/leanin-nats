# A direct-TLS client refuses an untrusted certificate chain

### TLS2 — an unrelated authority's certificate chain is a typed TLS refusal with no `CONNECT`

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** `Nats.Transport.TCP.start` against a real TLS-required
  loopback `nats-server`.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; a
  second temporary authority that signed nothing the listener presents; the
  application's configuration naming the loopback host, the listener's port,
  and the second authority as `caFile`; and the same run's trace parser, whose
  positive control must first recognize a `CONNECT` on a different connection id
  from a client that trusts the signing authority.
- **When:** the application calls `start` once with that configuration.
- **Then:** `start` returns `.error (.tls (.connect message))` where `message`
  contains the certificate-chain refusal
  (`the server's certificate chain did not verify`); the trace parser
  recognizes the trusted client's positive-control `CONNECT`, parsed from the
  options object with `tls_required = true`, under a different connection id;
  and the attempted connection's own id carries no parsed `CONNECT` line at
  all. A successful start, a timeout, a TLS stream failure, a plain
  `ClientError.connect` or `ClientError.transport`, a missing positive control,
  and a `CONNECT` on the attempted connection are each a failure of this
  scenario, not accepted in its place.
- **Why:** a caller must be able to tell a refused chain from a listener that is
  not up yet, and the refusal must be observed before the client sends any
  protocol byte rather than after a plaintext fallback.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — the same temporary authorities,
certificate, and loopback TLS-required `nats-server` as TLS1, with the trace
log and parser. The positive control is a second, independent application run:
it starts with the authority that signed the listener's certificate, so its
`CONNECT` reaches the server and is parsed by the same trace parser under its
own connection id.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsUntrustedCa.lean` drives both applications and
states the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-untrusted-ca
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-untrusted-ca

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
