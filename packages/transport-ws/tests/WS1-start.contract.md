# Starting a client completes the WebSocket handshake

- **Actor:** a NATS application using the public `Nats.Transport.WS.start`.
- **Boundary:** the public `start` entry point.
- **Given:** a deterministic loopback WebSocket/NATS peer completes the RFC 6455
  upgrade and sends a valid binary `INFO` greeting.
- **When:** the application calls `start` with the peer's host and port.
- **Then:** `start` returns a successfully started client, and the peer has read
  the client's binary NATS `CONNECT` line, which begins `CONNECT `, after the
  peer's valid upgrade and `INFO` greeting.

**Why:** a caller's first publish is safe only if `start` returns after the
upgrade and the greeting's `CONNECT` have completed. A start that returns an
error, or a start that returns before the handshake is on the wire, breaks every
later command that assumes a live connection; a client with no `CONNECT` the
peer actually read has no handshake regardless of the local state.

## Fixture

`NatsTransportWsTest/ContractPeer.lean` — a WebSocket listener bound to
`127.0.0.1` on a port the OS chooses. It accepts the upgrade through `leanws`'s
server side, writes one binary `INFO` greeting, and reads the client's binary
NATS commands line by line. It reaches no broker process, no other host, and no
filesystem beyond the temporary socket.

## Running

From `packages/transport-ws`:

    nix develop -c lake env lean --run NatsTransportWsTest/ContractStart.lean

A passing run prints one `PASS` line and exits `0`; a start that reports an
error, or a start whose `CONNECT` the peer did not read within the bounded wait,
prints `FAIL` with the reported error or the line the peer read, and exits `1`.
