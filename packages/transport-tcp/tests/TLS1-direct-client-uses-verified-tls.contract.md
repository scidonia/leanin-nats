# A direct-TLS client completes verified TLS before its `CONNECT`

### TLS1 — a direct TLS client completes verified TLS before `CONNECT` and publishes over it

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** `Nats.Transport.TCP.start` with a trusted `caFile`, then
  `Client.publish` and `Client.flush` on the returned client, against a real
  TLS-required loopback `nats-server`.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; the
  server's debug/trace log, whose lines carry the connection id (`cid:<n>`) the
  server named the connection by; and the application's configuration naming
  the loopback host, the listener's port, and that authority as `caFile`.
- **When:** the application calls `start` once with that configuration,
  publishes the payload `tls1` on the subject `tls.contract`, and flushes.
- **Then:** `start`, `publish` and `flush` each return success; and on the one
  connection id the server's trace names for that publication — the same id
  throughout — the listener's `TLS handshake complete` line precedes the parsed
  `CONNECT`, whose options object the client's own parser reads with
  `tls_required = true`; that parsed `CONNECT` precedes the exact
  `PUB tls.contract 4`, which is followed by the traced payload `tls1`; and the
  flush's inbound `PING` and its outbound `PONG` follow that payload. A
  successful start whose trace shows the TLS completion after the `CONNECT`, a
  `CONNECT` after the publication, a `CONNECT` that does not declare TLS, a
  different subject, declared size or payload, a missing `PING`/`PONG`, or any
  failure of
  these public calls is a failure of this scenario, not accepted in its place.
- **Why:** the direct route exists to carry NATS credentials and commands only
  over a verified TLS session on the same socket; the server's trace is what
  binds the verification, the handshake the core sent, and the caller's exact
  publication to one connection rather than to whatever else the server did.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — a temporary directory holding two
self-signed certificate authorities and one server certificate, generated with
the shell's `openssl`, and a loopback `nats-server` 2.15.3 whose client
listener requires TLS with that certificate. The certificate's only subject
alternative name is `IP:127.0.0.1`. The server runs with `debug: true` and
`trace: true` into a log file in the same directory, and the run reads the
`tls://127.0.0.1:<port>` URL from the server's ports file. The trace parser
binds every line to its connection id and reads the `CONNECT` options object
with `Nats.Info.parse`, the `PUB` subject and declared size, and the payload
line's bytes.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsDirect.lean` drives the application and states
the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-direct
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-direct

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
