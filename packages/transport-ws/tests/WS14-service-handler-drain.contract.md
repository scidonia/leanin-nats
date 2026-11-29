# A WebSocket responder drain waits for accepted work and refuses later requests

- **Actor:** a caller using the public WS client and service APIs against a deterministic local routed peer.
- **Boundary:** public WS request/reply, `Responder.drain`, and `Client.flush`/`Client.close` on the same client supplied to the service.
- **Given:** a caller, a service, and the existing loopback routed peer; a positive control response whose peer-parsed request reply field equals the response `PUB.subject`; then a slow request already admitted, with its handler-entry detector fired, its handler waiting on an unresolved latch, and the peer having parsed that request's reply-to field.
- **When:** the caller invokes `Responder.drain` while the accepted handler's latch is held.
- **Then:** the peer observes `UNSUB` for the responder's service subscription and the drain-flush `PING`; the bounded same-client flush returns `Except.ok`. Drain remains unresolved for at least `drainPendingMs := 1500 ms` while the handler latch is closed. A late request issued while drain is pending settles before its handler-entry count is checked, and that count is unchanged. After the accepted response, a fixed `observationMs := 500 ms` window finds no handler-response `PUB` whose subject equals the late request's parsed reply field. After latch release, drain eventually returns success, and the original request's parsed reply field equals the observed response `PUB.subject`, whose payload is the expected bytes. No ordering between observing that `PUB` and drain returning is asserted. The post-drain same-client flush returns `Except.ok`; the same flush returns `Except.error` after explicit close. Other inbox outcomes, including a no-responders status, are out of scope. The handler-entry and response-publication detectors each have an affirmative control in the same run.

**Why:** graceful drain must stop admission without abandoning work already accepted. Both operands of the response relation come from peer-parsed wire fields, and the later request's reply field is taken from that request's own `PUB`.

## Fixture

`NatsTransportWsTest/ContractServiceFailurePeer.lean` — the loopback WebSocket/NATS routing peer; it records requests and response publications from bytes crossing its socket. No broker or external network is used.

`NatsTransportWsTest/ContractServiceDrain.lean` drives the public caller and responder APIs.

## Running

From `packages/transport-ws`:

    nix develop -c lake build nats-transport-ws-test NatsTransportWsTest.ContractServiceFailurePeer && timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractServiceDrain.lean

