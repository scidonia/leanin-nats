# A `wss://` client publishes through a TLS-terminated ingress

- **Actor:** a NATS application selecting `.wss` with the public
  `Nats.Transport.WS.start` and using the public
  `Nats.Transport.WS.Channel.connect` for its preflight.
- **Boundary:** the public connection APIs — `Channel.connect` for the
  preflight, then `start` followed by one `Client.publish` for the subject
  connection.
- **Given:** a loopback `nats-server` 2.15.3 whose WebSocket listener is
  configured `websocket { no_tls: true }`, started with `-DV` so its protocol
  trace is recorded, and the server's ports file naming its plaintext
  `ws://127.0.0.1:<port>` listener; a local TLS terminator built from
  `NatsTransportWsTest/ContractWssTerminator.c` with a temporary certificate
  and key signed by a temporary certificate authority generated for the run,
  whose certificate carries only `subjectAltName=IP:127.0.0.1`; and
  `SSL_CERT_FILE` naming that fixture authority explicitly. The terminator
  binds `127.0.0.1` on a port the OS chooses, completes TLS with its one
  client, and forwards the decrypted bytes to the broker's plaintext
  WebSocket port, parsing neither WebSocket nor NATS messages.
- **When:** the application starts a fresh terminator handle, connects a bare
  `Channel` over `wss://127.0.0.1:<terminator port>/` to it, reads the first
  binary frame, parses it with the core's `Nats.Info.parse`, closes the
  `Channel`, and stops that handle; then it starts a second fresh terminator
  handle, starts a client with `Config.scheme := .wss` against it, and
  publishes one subject and payload.
- **Then:** both halves of the outcome hold:

  1. the greeting the preflight `Channel` read parses with the core's
     `Nats.Info.parse` and reports `tlsRequired = false`, the flag the
     `no_tls: true` listener sends while the client's own carrier is still
     verified TLS;
  2. in the server's protocol trace, the subject connection is selected by
     the `wid:<n>` on its `PUB` line, that line names the exact published
     subject and the payload's byte count, within that `wid` the `CONNECT`
     line's options object parses with `tls_required:true`, and the line
     immediately after the `PUB` on that same `wid` is
     `MSG_PAYLOAD: ["wss3-payload-2d8e51"]` with those exact payload bytes.

  The server never traces its `INFO`, so `tls_required:false` in the greeting
  is asserted from the frame the preflight `Channel` read, not from the trace.
  The trace check does not require `connect_urls` or `ws_connect_urls`, and it
  does not match an RFC 6455 control `PING`: the only frames it reads are the
  NATS commands inside the binary messages, and no flush is asserted.

**Why:** a client that reaches a listener through a TLS-terminating ingress
must still verify the TLS peer it actually talks to, declare `tls_required` on
its `CONNECT` because its carrier is TLS, and carry the published bytes to the
real broker — even though the broker's own `INFO` says no TLS is required at
its listener. A client that trusts the plaintext greeting's flag to decide
whether its carrier is secure, or that upgrades to the ingress without
verifying it, would make the ingress an unauthenticated relay for every
command; one that silently falls back to plaintext cannot complete the TLS
handshake in the first place.

## Fixture

`NatsTransportWsTest/ContractWssTerminatedClient.lean` — a temporary directory
holding one self-signed certificate authority and one server certificate and
key, generated with the shell's `openssl`, a loopback `nats-server` 2.15.3
whose WebSocket listener is plaintext (`no_tls: true`) and whose own protocol
trace is captured from both output streams, and one native TLS terminator
handle per connection, each built from
`NatsTransportWsTest/ContractWssTerminator.c`. The terminator archive is linked
only into this contract's executable, never into the transport library.

The certificate's only subject alternative name is `IP:127.0.0.1`, the address
the terminator binds and the client names. The ports file names the broker's
plaintext `ws://127.0.0.1:<port>` listener; the terminator's own port is the
one it bound, read back through its handle. The trace is read only after the
client has closed and the server has been stopped, so a line the check looks
for has been written and flushed; the server is killed in a `finally` path,
each terminator handle is stopped in its own, and the `Channel` and the client
are each closed in their own. The directory, the certificate material, and the
server exist only while the run does. It reaches no public certificate
authority, no ingress service, no other host, and no network outside loopback.

The terminator accepts exactly one client per handle, so the preflight and the
subject each use a fresh handle against the same unchanged broker.

## Running

From `packages/transport-ws`:

    nix develop -c lake build nats-transport-ws-contract-wss-terminated
    nix develop -c .lake/build/bin/nats-transport-ws-contract-wss-terminated

A passing run prints one `PASS` line and exits `0`. A half of the outcome that
does not hold prints `FAIL` with that half's explanation and, for the trace
half, the server's observed trace, and exits `1`.
