# An unanswered request settles as the caller's timeout

- **Actor:** a NATS application using the public `Client.request`.
- **Boundary:** the public request result.
- **Given:** the loopback peer receives the request and deliberately sends no
  response.
- **When:** the application requests on a subject with a finite fixed
  `timeoutMs`.
- **Then:** the result is exactly `RequestError.timeout`, not an answer and not
  a transport or closed error.

**Why:** a caller that names a deadline must be able to tell "nobody answered in
time" from "the connection failed" and from an answer. Reporting a transport
failure, or an answer the peer never sent, would make the deadline meaningless
and hide an unanswered request behind an error the caller would repair
differently. The peer staying silent leaves the deadline as the only settlement
the request can produce.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — a loopback WebSocket/NATS peer
in its silent mode: it reads the request's `PUB` and then sends nothing, so the
client's own deadline is the only way the request can settle. It reaches no
broker process and no other host.

`NatsTransportWsTest/ContractRequestTimeout.lean` drives the application's side
and states the property.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractRequestTimeout.lean

A passing run prints one `PASS` line and exits `0`. A request that does not
settle within the bounded wait, is answered, or settles as a transport or
closed error prints `FAIL` with the observed outcome and exits `1`.
