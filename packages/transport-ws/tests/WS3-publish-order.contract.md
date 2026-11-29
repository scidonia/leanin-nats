# A subscriber receives the exact published bytes, in order

- **Actor:** a NATS application using the public `Client.publish` and
  `Subscription.next`.
- **Boundary:** `Client.publish` and `Subscription.next`.
- **Given:** a started client whose subscription on a subject has been
  established and flushed to the peer.
- **When:** the application publishes two distinct byte arrays — one of them not
  UTF-8 and containing `\r\n` — in order, and flushes.
- **Then:** the two successive `Subscription.next` results carry the subscribed
  subject, and their `payload.toByteArray` values are exactly the two publish
  arguments in the order they were published.

**Why:** the transport carries bytes, not text. A publish that is acknowledged
without reaching the wire, a delivery that is reordered, or a payload that is
re-encoded when it contains a byte outside UTF-8 or a `\r\n` would each break a
caller that compares what it published with what it received. Binding the two
parsed payloads to the two publish arguments — rather than to the presence of
two messages — is what makes the order and the bytes observable.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — a WebSocket listener bound to
`127.0.0.1` on a port the OS chooses. It accepts the upgrade through `leanws`'s
server side, writes one binary `INFO` greeting, reads the client's `CONNECT`,
and answers `SUB`/`UNSUB`/`PUB`/`PING` in the order it reads them. A `PUB` body
is taken by the length its command declares, so a body that is not UTF-8 or that
contains `\r\n` is carried unchanged, and the peer delivers it back only to the
live subscription on its subject. It reaches no broker process and no other
host.

`NatsTransportWsTest/ContractPublish.lean` drives the application's side and
states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractPublish.lean

A passing run prints one `PASS` line and exits `0`. A publish the client refused,
a delivery that does not arrive within the bounded wait, a delivery on another
subject, or a payload that differs from the one published prints `FAIL` with the
observed bytes and exits `1`.
