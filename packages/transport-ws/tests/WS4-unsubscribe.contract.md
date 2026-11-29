# Unsubscribe prevents later delivery

- **Actor:** a NATS application using a WS client.
- **Boundary:** the public `Client.unsubscribe`, `Client.flush`, and the
  subscription's `Subscription.next`.
- **Given:** the client has subscribed on a subject, and a control message
  published on it was received through the same bounded `Subscription.next`
  detector the absence is checked with.
- **When:** the application unsubscribes, flushes, and publishes again on that
  subject.
- **Then:** `Subscription.next` finds no second message within a finite
  deadline, and a public `Client.flush` after that window succeeds, so the
  client was still connected. The control makes the absence affirmative in the
  same run: the detector produced the first message, and the flush after the
  window proves the empty result is an absence rather than the client's end.

**Why:** a subscription that keeps delivering after `unsubscribe` returns is a
subscription the caller cannot withdraw, so it keeps receiving messages it no
longer wants and counts as addressed. An absence alone would not establish the
promise — a detector that can never see anything, or a client that died before
the second publication, would report the same empty result. The control
delivery, and the flush that proves the second publication was processed, make
the empty result mean what the promise says.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — the same loopback
WebSocket/NATS peer as the publish contract. It tracks the live `SUB`/`UNSUB`
table and records every `UNSUB` sid it reads, so a delivery after the
unsubscribe is routed by the peer's own view of the interest rather than by the
client's. It answers `PING` only after the commands before it, which is what
makes the flush after `unsubscribe` and the flush after the second publication
meaningful.

`NatsTransportWsTest/ContractUnsubscribe.lean` drives the application's side and
states the property.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractUnsubscribe.lean

A passing run prints one `PASS` line and exits `0`. A control delivery that does
not arrive, an unsubscribe the client refuses, a second delivery inside the
absence window, or a client that is not live after the window prints `FAIL` with
the observed payload and the `UNSUB` sids the peer read, and exits `1`.
