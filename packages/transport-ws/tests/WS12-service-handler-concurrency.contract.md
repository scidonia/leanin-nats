# A slow service handler does not block an unrelated caller's request

### WS12 — A slow WebSocket handler does not block an unrelated caller's request

- **Actor:** an NATS caller using the public `Nats.Transport.WS.Client.request`
  against a service application started with `Nats.Transport.WS.Service.start`.
- **Boundary:** the caller's public WebSocket request/reply path through the
  local peer.
- **Given:** one caller client; a deterministic loopback WebSocket/NATS peer
  that routes each publication to every live subscription on its subject, on
  that subscription's own connection, carrying the publication's reply field,
  and records each request's parsed reply field and every publication's subject,
  reply field, and payload; a service over the peer with two exact subject
  keys — a slow handler that signals its entry and then waits on an unresolved
  test-controlled release promise, and an unrelated fast handler that accepts
  every payload and answers distinctive bytes; and the caller's slow exact-key
  request already in flight, its handler having signalled entry, the peer
  having parsed that request, and the release promise still unresolved.
- **When:** the caller issues the fast request while the slow handler still
  holds that unresolved latch — a single boundary action.
- **Then:** the fast request receives its own answer — the fast handler's
  distinctive bytes — before the release, on the reply field the peer parsed
  from the fast request's own `PUB`; the peer parsed a response `PUB` whose
  `subject` field equals that same parsed reply field and whose payload is the
  fast handler's answer; and after the release the slow request receives its
  own answer with the same relation — its own parsed reply field, the observed
  response `PUB.subject` equal to it, and the slow handler's own bytes as the
  payload. The two reply fields differ, and the two expected answers are
  distinct literals, so neither request's answer can satisfy the other's
  relation.

**Why:** a handler does work that may take as long as it likes — an HTTP call, a
database round trip, or its own messaging — and a service that waits for that
work before admitting the next request turns one slow handler into an outage of
every subject it serves. The fast request's answer must therefore be observed
while the slow handler's latch is still closed and after the handler has
signalled entry, which is what shows the two requests were in flight together
rather than one after the other. Both operands of the relation are read from
bytes that crossed the peer's socket: the reply field from the caller's request
`PUB`, and the answer's subject and payload from the response `PUB` the service
emitted. The parsed request's payload is also bound to the bytes the caller
sent, so the reply field is that of this request rather than of another request
on the same subject. The slow request's relation after the release is the
positive control on the same detectors: it shows the peer routes a request and
its answer at all, so a fast relation that never sees a response is not mistaken
for a detector that cannot see one. The latch is released before any later wait,
so a failing observation tears down cleanly instead of running into the caller's
deadline.

The peer is the caller-routing WebSocket one, not the responder-only
`NatsTransportWsTest/ContractServicePeer.lean`: that peer injects a request with
a configured reply subject after `SUB` and records responder `PUB`s, so it cannot
carry a caller's own reply field to the service or route an answer back to the
caller, and it could not support either relation here.

## Fixture

`NatsTransportWsTest/ContractServiceFailurePeer.lean` — a loopback WebSocket/NATS
peer that completes the upgrade through `leanws`'s server side, writes one
binary `INFO` greeting, records `SUB`/`UNSUB` with the connection that made
them, answers `PING` with `PONG`, and reads `PUB` by its declared body length.
It routes a publication as a `MSG` to each live subscription on its subject, on
that subscription's session, carrying the reply field, and it records every
command line, each request's reply field and payload, and each publication's
subject, reply field, and payload. It reaches no broker process and no other
host.

`NatsTransportWsTest/ContractServiceConcurrency.lean` drives the caller and the
service and states the relations.

## Running

From `packages/transport-ws`, with the package's libraries built:

    timeout 900 nix develop -c lake build nats-transport-ws-test NatsTransportWsTest.ContractServiceFailurePeer
    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractServiceConcurrency.lean

The first command builds the package's test target together with the peer the
driver imports, so the driver does not depend on an object file that only an
earlier invocation produced. `lake env lean` uses the imported modules' object
files, and this driver is not one of the package's default build targets, so the
second command elaborates and runs it.

A passing run prints one `PASS` line and exits `0`. A failing run prints `FAIL`
with the observation: the slow handler never entered, the peer never parsed the
slow request, the latch was already released, the fast request settled as
anything but its own answer while the latch was closed, an answer on a different
subject than the reply field the peer parsed, a response `PUB` that does not
match that field or carries other bytes, or the slow request without its own
answer after the release.
