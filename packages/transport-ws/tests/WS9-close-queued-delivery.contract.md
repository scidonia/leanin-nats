# A queued delivery survives close and is returned before the subscription's end

- **Actor:** a NATS application using a WS client subscription.
- **Boundary:** the public `Client.subscribe`, `Client.publish`, `Client.flush`,
  `Client.close`, and `Subscription.next`.
- **Given:** a deterministic loopback echo peer has delivered a distinctive
  publication, the confirming flush has returned, and the application has
  already closed the client before reading the subscription.
- **When:** the application calls `Subscription.next`.
- **Then:** the returned message's subject field equals the exact published
  subject and its payload field equals the exact published bytes; the next call
  returns `none`.

**Why:** a message the server already sent and the client already accepted is
the subscriber's. Closing the client ends future delivery, not the delivery that
already happened; dropping it would lose a message the confirming flush told the
caller had arrived. The first returned message is the positive control for the
same `Subscription.next` detector the later end is observed with: a detector
that could not see anything fails the first assertion rather than passing an
absence. Binding the subject and payload to the exact publish arguments, rather
than to the presence of a message, keeps a re-encoded or misrouted delivery from
passing.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — the loopback WebSocket/NATS
peer in its `echo` mode. It writes one binary `INFO` greeting, reads the
client's commands, takes a `PUB` body by its declared byte length, and delivers
the publication back as a `MSG` on the live subscription for its subject. Its
`MSG` is written before it answers the `PING`, so the confirming flush returning
is the check's proof that the delivery was already handed to the subscription.
It reaches no broker process and no other host.

`NatsTransportWsTest/ContractCloseDelivery.lean` drives the application's side
and states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractCloseDelivery.lean

A passing run prints one `PASS` line and exits `0`. A close the client refuses,
a first `Subscription.next` that reports the end before the queued message, a
subject or payload that differs from the published one, a second message after
the queued one, or a `none` that does not arrive within the bounded wait prints
`FAIL` with the observed message and exits `1`.
