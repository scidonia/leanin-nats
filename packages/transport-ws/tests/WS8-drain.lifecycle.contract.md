# Draining waits for pending requests and the peer's acknowledgement, and a finite deadline ends it cleanly

### WS8a — A drain waits for the pending request and the peer's acknowledgement

- **Actor:** a NATS application using a WS client.
- **Boundary:** the public `Client.request`, `Client.flush`, `Client.drain`, and
  `Client.waitClosed`.
- **Given:** a deterministic loopback WebSocket/NATS peer answers the
  establishing flush's `PING`, ignores the application's request, and is
  scripted to hold the next `PONG` until an explicit release. The request,
  started before the establishing flush, is still pending after that flush
  returns, observed through its task before the drain starts.
- **When:** the application calls `Client.drain` with a finite deadline.
- **Then:** the peer reads the drain's `PING` and holds its `PONG`; the request
  settles as exactly `.ok (.error .timeout)` while the drain is still
  unresolved; after the peer releases the `PONG` and records that write, the
  drain returns `.ok ()` and `waitClosed` returns `none`.

**Why:** a drain is a promise that the caller's pending work settles and that
everything already sent is acknowledged before the client ends. A drain that
returns while a request is still pending, or before the server acknowledged its
own flush, ends work the caller was told would finish. The request's timed-out
result is bound to the exact `.ok (.error .timeout)` shape so an answered or
refused request cannot pass in its place. The drain's unresolved state while
the `PONG` is held separates the request's settlement from the acknowledgement:
the request's own deadline is what settles it, and only the peer's recorded
`PONG` write may complete the drain. The peer's confirmation is what makes "the
drain waited for the acknowledgement" affirmative rather than a drain that
returned at its deadline looking the same.

### WS8b — A finite drain deadline ends the drain cleanly while the peer holds its PONG

- **Actor:** a NATS application using a WS client.
- **Boundary:** the public `Client.flush`, `Client.drain`, and
  `Client.waitClosed`, and the loopback peer's recorded `PONG` count.
- **Given:** a fresh client and its own loopback WebSocket/NATS peer, where the
  peer answers the establishing flush's `PING` with its one `PONG` and is
  scripted to hold the next `PONG` without ever releasing it.
- **When:** the application calls `Client.drain` with a finite deadline.
- **Then:** the peer reads the drain's `PING` and holds its `PONG`; the drain
  returns `.ok ()` within the check's bounded wait, and `waitClosed` returns
  `none`, while the peer's `PONG` count remains at the establishing flush's one
  and its held write has not happened.

**Why:** a drain that waits forever when the server withholds its `PONG` gives
the caller no way to end at all, so the finite deadline must still produce a
clean end. The establishing flush's `PONG` is the positive control on the
peer's own counter: it shows the peer answers a `PING` at all, so a counter that
never moved cannot be mistaken for a peer that held everything. After the drain
returns, the same counter is unchanged and the held write has not happened, so
the clean end came from the deadline rather than from an acknowledgement. The
bounded wait is an upper bound, not an elapsed-time floor: a drain that honours
its deadline returns inside it and a drain that ignores it does not.

## Fixture

`NatsTransportWsTest/ContractLifecyclePeer.lean` — a WebSocket listener bound
to `127.0.0.1` on a port the OS chooses. It accepts the upgrade through
`leanws`'s server side, writes one binary `INFO` greeting, reads the client's
binary NATS commands line by line, skips a `PUB` body by its declared length,
answers the first `PING` at once, and holds every later `PONG` behind a release
the check controls. It counts the `PONG` frames it actually wrote, so the
establishing flush is a positive control on the same counter the held drain
`PONG` is observed against. It reaches no broker process, no other host, and no
wait the check does not bound.

`NatsTransportWsTest/ContractDrain.lean` drives WS8a.
`NatsTransportWsTest/ContractDrainDeadline.lean` drives WS8b.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractDrain.lean

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractDrainDeadline.lean

A passing run of either check prints one `PASS` line and exits `0`. WS8a prints
`FAIL` and exits `1` when the request settles as anything but the timeout, when
the drain ends while the `PONG` is held, when the peer does not confirm its
`PONG` write, when the drain does not return after the release, or when
`waitClosed` reports a cause. WS8b prints `FAIL` and exits `1` when the drain
does not return within the bounded wait, when the peer's `PONG` count moved
while it held the drain `PONG`, or when `waitClosed` reports a cause.
