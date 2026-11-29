# Flush waits for the server's PONG

- **Actor:** a NATS application using a client started by
  `Nats.Transport.WS.start`.
- **Boundary:** the public `Client.flush`.
- **Given:** the loopback peer has started the client and holds its `PONG`
  behind a release the check controls.
- **When:** the application calls `flush` with a finite timeout.
- **Then:** the flush is still unresolved while the `PONG` is held, the peer
  confirms that it wrote the `PONG`, and the flush then resolves successfully.

**Why:** `flush` is the caller's proof that everything sent so far was processed
in order. If it settled before the acknowledgement, or failed after the
acknowledgement reached the client, a caller could not tell a live, ordered
connection from one whose bytes are still in flight.

## Fixture

`NatsTransportWsTest/ContractPeer.lean` — the same loopback WebSocket/NATS peer
as the start contract. It announces the client's flush `PING` to the check and
writes the `PONG` only after the check releases it, so the two observations are
separated by a hold rather than by scheduling. It also records that the `PONG`
write completed, and the check waits for that record before accepting the
flush's success.

## Running

From `packages/transport-ws`:

    nix develop -c lake env lean --run NatsTransportWsTest/ContractFlush.lean

A passing run prints one `PASS` line and exits `0`. A flush that settles while
the `PONG` is held, a peer that does not confirm its `PONG` write within the
bounded wait, or a flush that does not resolve successfully after the `PONG` is
written prints `FAIL` with the observed detail and exits `1`.
