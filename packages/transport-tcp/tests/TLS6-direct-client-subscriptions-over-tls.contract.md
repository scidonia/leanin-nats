# Two direct-TLS applications exchange a subscription publication

### TLS6 — two direct-TLS applications exchange an exact publication

- **Actor:** two NATS applications using only the public
  `Nats.Transport.TCP` client.
- **Boundary:** `Nats.Transport.TCP.start`, then public
  `Client.subscribe`/`Subscription.next` on one application and public
  `Client.publish`/`Client.flush` on the other.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; and
  both applications' configuration naming the loopback host, the listener's
  port, and that authority as `caFile`. No application has started and no
  subscription exists yet.
- **When:** application A calls `start` with that configuration, subscribes to
  the literal subject `tls6.contract`, and flushes; application B calls
  `start` with that configuration, publishes the payload `tls6-payload` on
  `tls6.contract`, and flushes.
- **Then:** both `start` calls return success, as do A's `subscribe` and flush
  and B's `publish` and flush; application A's `Subscription.next` yields a
  parsed `Nats.Msg` whose subject is exactly `tls6.contract` and whose payload
  bytes are exactly `tls6-payload`. A refused or failed start, a failed
  subscribe or flush, a missing message, a different subject, and a different
  payload are each a failure of this scenario, not accepted in its place.
- **Why:** subscribe/publish is the smallest end-to-end use of the carrier; it
  shows the verified session carries the frame both ways and that the core
  parses the delivered message rather than a transport-local copy.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — a temporary authority, certificate,
and loopback TLS-required `nats-server` as in TLS1. Both applications start
over verified TLS with that authority; the bounded mailbox wait is the public
`Subscription.next` in a task, so a missing delivery fails the scenario instead
of hanging the run.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsSubscribe.lean` drives both applications and
states the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-subscribe
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-subscribe

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
