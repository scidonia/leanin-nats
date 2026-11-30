# A WebSocket reply-capable publish carries the caller's reply subject, and an ordinary publish carries none

- **Actor:** a caller using the public WebSocket client and the package's
  loopback peer.
- **Boundary:** the client's `PUB` frames on the wire, reached through
  `Client.publishWithReply` and `Client.publish`.
- **Given:** a started client connected to the peer, which parses every `PUB`
  frame's subject, optional reply field and declared body; no subscription
  exists on the published subjects, so nothing is delivered back.
- **When:** the caller passes a subject, a reply subject and a payload to
  `Client.publishWithReply`, then passes the same subject and a distinct
  payload to an ordinary `Client.publish`, then flushes.
- **Then:** the peer's parsed publications hold a `PUB` on the argument subject
  whose reply field is exactly the argument reply subject and whose payload is
  the reply-capable publish's argument payload, and, later in the peer's parse
  order, a `PUB` on the same subject whose reply field is absent and whose
  payload is the ordinary publish's argument payload. The flush's `PONG` is
  read after both frames, so both are recorded when the record is consulted.

**Why:** a caller that needs an answer route — a pull fetch or a request — must
be able to name the subject a peer should answer on, while every existing caller
of `publish` must keep producing a frame with no reply field. A
`publishWithReply` that silently drops its reply leaves the caller waiting on an
inbox nothing was told about, and one that adds a reply to the ordinary publish
changes the meaning of existing traffic. Both operands of the reply relation are
the peer's own parsed fields rather than what the client reported.

## Fixture

`NatsTransportWsTest/ContractServiceFailurePeer.lean` — the loopback
WebSocket/NATS peer. It completes the upgrade, speaks one binary `INFO`, and
records the subject, optional reply field and payload of every `PUB` it parses,
in the order it read them; the parse takes a body by the length the command
declares, so a payload containing a `\r\n` or a byte outside UTF-8 is carried
unchanged. It reaches no broker process and no other host.

`NatsTransportWsTest/ContractPublishWithReply.lean` drives the caller's side and
states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake build NatsTransportWsTest.Checks NatsTransportWsTest.ContractServiceFailurePeer && timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractPublishWithReply.lean

A passing run prints one `PASS` line and exits `0`. A refused publish, a frame
that never reached the peer, a reply field that differs from the one passed, an
absent reply field on the reply-capable publish, or a reply field on the
ordinary publish prints `FAIL` with the observed fields and exits `1`.
