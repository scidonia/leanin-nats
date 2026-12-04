# Closing an idle channel sends a WebSocket CLOSE and completes within its bound

- **Actor:** a caller holding a public `Nats.Transport.WS.Channel`.
- **Boundary:** the public `Channel.close`.
- **Given:** a deterministic loopback peer completes the RFC 6455 upgrade and
  parses the client's control frames; the caller has started no receive on the
  channel, so no read is in flight. The peer records the client's CLOSE frame
  and holds its own answering CLOSE behind an explicit latch.
- **When:** the caller invokes `Channel.close` with a configured close bound.
- **Then:** while the peer holds its answer, `Channel.close` is still pending at
  the end of a bounded waiting window; the latch is then released, the peer
  sends its answering CLOSE, and `Channel.close` returns without a failure, no
  later than the configured close bound.

  The pending window is the affirmative control for the handshake: a close that
  returns because it cancelled its carrier finishes before the peer's answering
  CLOSE frame, so an immediate success does not satisfy the outcome even when
  the client's CLOSE frame was emitted.

**Why:** an idle close is the ordinary way a caller ends a WebSocket session,
and the peer must learn that the session ended with a closing handshake rather
than a dropped carrier. A close that cancels the carrier unconditionally stops
waiting for the peer's answer (and can cut the closing frame at the next phase
boundary), so the peer cannot distinguish a deliberate shutdown from a failure.
The close must also respect the bound the caller configured, because a close
that waits past it gives the caller no answer.

## Fixture

`NatsTransportWsTest/ContractChannelCloseHandshake.lean` — a loopback
WebSocket peer on `127.0.0.1` and an OS-chosen port. The peer completes the
RFC 6455 upgrade through the package's own frame and handshake modules, reads
the client's masked frames, records the first CLOSE frame it parses, and holds
its answering CLOSE behind a latch the check releases. It reaches no broker and
no network outside loopback.

## Running

From `packages/transport-ws`:

    nix develop -c lake env lean --run NatsTransportWsTest/ContractChannelCloseHandshake.lean

A passing run prints one `PASS` line and exits `0`. A close that returns a
failure, a peer that observes no CLOSE frame, and a close that completes past
its configured bound each print `FAIL` with the outcome the check observed
instead, and the run exits `1`.
