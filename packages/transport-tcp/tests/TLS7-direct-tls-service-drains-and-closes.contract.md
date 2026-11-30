# A direct-TLS service drains accepted work and closes

### TLS7 — requests over verified TLS are answered while drain waits, then drain and close succeed

- **Actor:** two NATS applications using only the public
  `Nats.Transport.TCP` client and service APIs: a requester and a service.
- **Boundary:** `Nats.Transport.TCP.start` for both, then the requester's
  public `Client.request` and the service's public
  `Nats.Transport.TCP.Service.start`, `Responder.drain`, and `Client.close`.
- **Given:** a loopback `nats-server` 2.15.3 client listener that requires TLS,
  configured with a certificate signed by a temporary certificate authority
  generated for the run and carrying only `subjectAltName=IP:127.0.0.1`; both
  applications' configuration naming the loopback host, the listener's port,
  and that authority as `caFile`; and the handler's per-request entry and
  release gates both unresolved — no application has started and no handler
  has been entered.
- **When:** the requester and the service each call `start`; the service starts
  serving the exact subject `tls7.contract` with a handler selected for the
  request's own subject key that signals entry for each accepted payload and
  waits on that request's release before answering; the requester requests
  `tls7-request-a` and then `tls7-request-b`; both handlers signal entry; the
  service application begins `Responder.drain`; the fixture releases request A
  and, only after the requester has A's answer and drain is still pending,
  releases request B.
- **Then:** both `start` calls return success; the handler observed the exact
  subject key `tls7.contract` and each exact request payload, with no
  unexpected payload; drain remains unresolved while both handlers are held
  (a bounded observation); after A is released its answer bytes are exactly
  `tls7-response-a`, observed while drain is still pending behind B's
  un-released accepted work, so A's response publication precedes drain
  completion deterministically; after B is released its answer bytes are
  exactly `tls7-response-b`; the pending drain then returns success; and
  `Client.close` on that same service client returns success. A refused or
  failed start, a missing entry signal, an unexpected observed subject or
  payload, a drain that returned while a handler was still held, a different
  answer, a drain error, and a close error are each a failure of this
  scenario, not accepted in its place.
- **Why:** drain is the graceful stop a service uses; over the new carrier it
  must still stop admission without abandoning work already accepted, and it
  must not return before an accepted request's response has been published.
  A second accepted handler held across A's answered request is the barrier
  that makes that order observable from the public boundary rather than
  inferred from the order of the test's own waits.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — a temporary authority, certificate,
and loopback TLS-required `nats-server` as in TLS1. The handler gates are two
`IO.Promise` pairs created by the driver: each handler resolves its own entry
promise before waiting, and the driver resolves a request's release only at the
point the scenario names. The handler records the subject key the service
selected it for and the payload it accepted, so the assertions read what the
handler observed rather than only what the test sent. Both clients run over
verified TLS with the run's authority.

Nothing here reaches a public certificate authority, another host, or a network
outside loopback. No certificate, key, or server process outlives the run.

`NatsTransportTest/ContractTlsService.lean` drives both applications and states
the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-service
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-service

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
