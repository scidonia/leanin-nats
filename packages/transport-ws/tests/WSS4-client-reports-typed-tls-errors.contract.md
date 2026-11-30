# A `wss://` client reports the verified TLS layer's failures as typed client errors

One contract file with four independently reported scenarios. Each drives a
public `Nats.Transport.WS` client API against its own local loopback peer, and
each is reported under its own name by the contract's executable.

## WSS4a — An untrusted certificate chain is a typed TLS connect error

- **Actor:** a NATS application configured with the public
  `Nats.Transport.WS` client.
- **Boundary:** `Nats.Transport.WS.start`.
- **Given:** a loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary certificate authority generated for the
  run and carries only `subjectAltName=IP:127.0.0.1`, beside a second temporary
  authority that has signed nothing the listener presents, and the client's
  `caFile` naming that second authority.
- **When:** the application calls `start` once with `Config.scheme := .wss`,
  host `127.0.0.1`, the listener's port, and that `caFile`.
- **Then:** `start` returns `.error (.tls (.connect message))` and `message`
  contains `the server's certificate chain did not verify`. A successful start,
  a timeout, a TLS stream failure, a plain `ClientError.connect`, and a raised
  exception are each a failure of this scenario, not accepted in its place.
- **Why:** a caller must be able to tell a refused certificate chain from a
  listener that is not up yet.

## WSS4b — A certificate that does not name the host is a typed TLS connect error

- **Actor:** a NATS application configured with the public
  `Nats.Transport.WS` client.
- **Boundary:** `Nats.Transport.WS.start`.
- **Given:** a fresh loopback `nats-server` 2.15.3 TLS WebSocket listener,
  created for this scenario with the fixture's usual shape, whose certificate's
  only subject alternative name is `IP:127.0.0.1`, and the client's `caFile`
  naming the authority that signed it.
- **When:** the application calls `start` once with `Config.scheme := .wss`,
  `caFile` naming that authority, and the configured host `0.0.0.0`.
- **Then:** `start` returns `.error (.tls (.connect message))` and `message`
  contains `the server's certificate does not match`. A successful start, a
  timeout, a TLS stream failure, a plain `ClientError.connect`, and a raised
  exception are each a failure of this scenario, not accepted in its place.
- **Why:** a caller must be able to tell an identity mismatch from a listener
  that is not up yet.

## WSS4c — A stalled TLS handshake is a typed TLS deadline

- **Actor:** a NATS application configured with the public
  `Nats.Transport.WS` client.
- **Boundary:** `Nats.Transport.WS.start`.
- **Given:** a plain TCP peer on loopback at a port the OS chooses. It accepts
  one connection, reads the client's TLS handshake header, records it, and then
  sends no TLS record at all until stopped. The recorded header is a TLS
  handshake record (`0x16`, version `0x03 0x01`..`0x03 0x04`), and the scenario
  only proceeds when those bytes were read: a listener that accepted nothing,
  or a client that never began TLS, is a setup failure rather than a stalled
  handshake. The client's `connectTimeoutMs` is short.
- **When:** the application calls `start` once with `Config.scheme := .wss`,
  host `127.0.0.1`, the peer's port, and that short `connectTimeoutMs`.
- **Then:** `start` returns `.error (.tls .timeout)`. A successful start, a
  certificate refusal, a TLS stream failure, a plain `ClientError.connect`, and
  a raised exception are each a failure of this scenario, not accepted in its
  place.
- **Why:** a peer that accepts a connection but never completes the handshake
  must fail the start at the configured deadline, not hang it and not be
  reported as an ordinary connection failure.

## WSS4d — A TLS stream cut without `close_notify` is a typed TLS I/O end

- **Actor:** a NATS application configured with the public
  `Nats.Transport.WS` client.
- **Boundary:** the public `Client.waitClosedDetailed`.
- **Given:** a valid loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary authority generated for the run and
  carries only `subjectAltName=IP:127.0.0.1`, with the client's `caFile`
  naming that authority; and the application has already called `start` with
  `Config.scheme := .wss`, host `127.0.0.1`, the listener's port, and that
  `caFile`, and holds the client it returned. The successful start is checked
  before the peer is terminated.
- **When:** the fixture terminates the broker abruptly with `SIGKILL`, without
  a TLS `close_notify`.
- **Then:** `Client.waitClosedDetailed` returns `.some (.tls (.io message))`
  with a non-empty diagnostic, within a bounded wait. A clean end (`none`) and
  a plain `ClientError.transport` in place of the typed TLS error are each a
  failure of this scenario, not accepted in its place.
- **Why:** a caller must be able to tell an abruptly cut TLS stream from a peer
  that closed the WebSocket or NATS session in an orderly way.

## Fixture

`NatsTransportWsTest/ContractWssPeer.lean` — a temporary directory holding two
self-signed certificate authorities and one server certificate, generated with
the shell's `openssl`, and a loopback `nats-server` 2.15.3 whose WebSocket
listener speaks TLS with that certificate. The certificate's only subject
alternative name is `IP:127.0.0.1`. The server's ports file names
`wss://127.0.0.1:<port>`. The fixture's abrupt-stop handle sends the server
`SIGKILL` and reaps it, so the connection is cut without a TLS `close_notify`;
the ordinary cleanup stops whatever is still running, and the directory is
removed however the action ends.

`NatsTransportWsTest/ContractWssTlsErrorPeer.lean` — a plain TCP listener on
`127.0.0.1` at a port the OS chooses. It accepts one connection, reads the five
bytes of the client's TLS record header, records them, and then sends no TLS
record at all until stopped. It is not a WebSocket or NATS peer, so the
connection it holds cannot complete the handshake the client is waiting on.
Its `stop` closes the stop signal, withdraws a pending accept through the
listener selector's own cancellation, and awaits the accept task, so a setup
failure before a connection arrives leaves no listener wait outstanding.

Both fixtures reach no public certificate authority, no other host, and no
network outside loopback. No certificate, key, or server process outlives the
run.

The name-refusal scenario connects through `0.0.0.0`, not `localhost`: a client
resolving `localhost` takes `::1` first on a dual-stack host, while this
listener binds `127.0.0.1`, so a `localhost` attempt can be refused by the
socket before any certificate is seen. The unspecified IPv4 address reaches the
loopback listener while remaining an address the certificate's `IP:127.0.0.1`
subject alternative name does not match.

## Running

From `packages/transport-ws`:

    nix develop -c lake build nats-transport-ws-contract-wss-tls-errors
    nix develop -c timeout 180 .lake/build/bin/nats-transport-ws-contract-wss-tls-errors

A passing run prints one `PASS` line per scenario and exits `0`. A scenario that
does not hold prints `FAIL` with its name and the outcome the client reported
instead, and the run exits `1`.
