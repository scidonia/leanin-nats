# A `wss://` client publishes and flushes over the verified listener

- **Actor:** a NATS application using the public
  `Nats.Transport.WS.Channel.connect` and then the public
  `Nats.Transport.WS.start`.
- **Boundary:** the public connection APIs — `Channel.connect` for the
  preflight, then `start`, `Client.publish` and `Client.flush` for the subject
  connection.
- **Given:** a loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary certificate authority generated for the
  run and carries only `subjectAltName=IP:127.0.0.1`, started with `-DV` so its
  protocol trace is recorded; the server's ports file names the
  `wss://127.0.0.1:<port>` listener, and `SSL_CERT_FILE` names the fixture
  authority explicitly.
- **When:** the application connects a bare `Channel` to the listener, reads
  its greeting as one binary frame, and closes the `Channel`; then it starts a
  client with `Config.scheme := .wss` on the same listener, publishes one
  subject and payload, and flushes with a finite timeout.
- **Then:** both halves of the outcome hold:

  1. the greeting the `Channel` read parses with the core's `Nats.Info.parse`
     and reports `tlsRequired = true`;
  2. in the server's protocol trace, the subject connection is selected by the
     `wid:<n>` on its `PUB` line, that line names the exact published subject
     and the payload's byte count, and within that `wid` the `CONNECT` line's
     options object parses with `tls_required:true`, the line immediately after
     the `PUB` is `MSG_PAYLOAD: ["<payload>"]` with the exact published bytes,
     and the flush is a `<<- [PING]` whose next trace line is `->> [PONG]`.

  The server never traces its `INFO`, so `tls_required:true` in the greeting is
  asserted from the frame the `Channel` read, not from the trace. The trace
  check does not require `connect_urls` or `ws_connect_urls`, and it does not
  match an RFC 6455 control `PING`: the only frames it reads are the NATS
  commands inside the binary messages.

**Why:** a client configured for `wss://` must reach a listener that requires
TLS with a verified handshake and then speak the same NATS command stream as
any other carrier. A client that silently falls back to a plaintext upgrade
cannot reach this listener at all, and one that reaches it without declaring
`tls_required` or without carrying the exact published bytes would leave the
application's configuration and its traffic disagreeing with what the server
received.

## Fixture

`NatsTransportWsTest/ContractWssClient.lean` — a temporary directory holding
one self-signed certificate authority and one listener certificate, generated
with the shell's `openssl`, and a loopback `nats-server` 2.15.3 whose WebSocket
listener speaks TLS with that certificate and whose own protocol trace is
captured from both output streams. The certificate's only subject alternative
name is `IP:127.0.0.1`. The ports file names the `wss://127.0.0.1:<port>`
listener. The trace is read only after the server has been stopped, so a line
the check looks for has been written and flushed; the server is killed in a
`finally` path, and the `Channel` and the client are each closed in their own.
The directory and the certificate material exist only while the run does. It
reaches no public certificate authority, no other host, and no network outside
loopback.

## Running

From `packages/transport-ws`:

    nix develop -c lake build nats-transport-ws-contract-wss-direct
    nix develop -c .lake/build/bin/nats-transport-ws-contract-wss-direct

A passing run prints one `PASS` line and exits `0`. A half of the outcome that
does not hold prints `FAIL` with that half's explanation, the server's observed
trace, and exits `1`.
