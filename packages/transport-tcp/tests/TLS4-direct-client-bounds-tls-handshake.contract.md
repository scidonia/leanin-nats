# A direct-TLS client bounds the TLS handshake

### TLS4 — a peer that stalls after `ClientHello` fails start as a typed TLS deadline

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** `Nats.Transport.TCP.start` against a test-controlled loopback
  TCP peer.
- **Given:** a loopback peer on a port the OS chooses that accepts one
  connection, sends the plaintext `INFO {"max_payload":1048576,
  "tls_required":false}` line, records the client's TLS handshake record, and
  then sends no TLS record at all while holding the connection open; the
  application's configuration selecting TLS with `connectTimeoutMs` 2000 ms and
  naming the peer's loopback host and port; and the same run's `CONNECT`
  detector, which must first recognize a positive-control `CONNECT` line on a
  separate control connection to the peer before the target's absence is
  checked.
- **When:** the application calls `start` once with that configuration.
- **Then:** the peer's recorded handshake record is a TLS record header
  (`0x16`, version `0x03 0x01`..`0x04`), so a stalled handshake rather than a
  listener that never accepted or a client that never began TLS was exercised;
  `start` returns `.error (.tls .timeout)` within 2250 ms — the configured
  2000 ms plus a 250 ms scheduling margin, not a second deadline; the same detector
  recognizes the control's `CONNECT`; and the target connection carries no
  `CONNECT` line. A successful start, a certificate refusal, a TLS stream
  failure, a plain `ClientError.connect` or `ClientError.transport`, a missing
  handshake record, a missing positive control, and a `CONNECT` on the target
  are each a failure of this scenario, not accepted in its place.
- **Why:** a peer that accepts a connection and then withholds the handshake
  must fail the start at the configured deadline and must not be answered with
  a NATS `CONNECT`; the recorded handshake is what shows the deadline bounded
  the handshake rather than a greeting that never arrived.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — `StalledTlsPeer`, a plain loopback
listener that sends the valid no-TLS `INFO`, records the first connection's
bytes while watching for a TLS handshake record, and withholds every server
byte afterwards. Later connections serve as detector controls carrying a
literal `CONNECT` line that the peer parses with the same function it applies to
the target's bytes.

Nothing here reaches a broker, another host, or a network outside loopback. The
listener and its connections exist only while the run does.

`NatsTransportTest/ContractTlsTimeout.lean` drives the application and states
the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-timeout
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-timeout

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
