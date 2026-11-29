# A responder publishes the handler's response on the request's exact reply subject

- **Actor:** a NATS application starting the public
  `Nats.Transport.WS.Service.start`.
- **Boundary:** the public WebSocket service route and its observable transport
  output.
- **Given:** the application's WS client is started against a deterministic
  loopback WebSocket/NATS peer configured to observe the responder's `SUB`, to
  send one request carrying a distinctive reply subject on the sid it observes
  once that subscription arrives, and to answer the setup flush; and the service
  has one handler for the exact subject key, returning distinctive bytes. That
  is the peer's configuration, not a report that a subscription or request has
  already happened: none has when the call below is made.
- **When:** the application calls `Nats.Transport.WS.Service.start` with that
  client, service, and exact subject key.
- **Then:** the start succeeds; the reply subject the peer inserts into its
  inbound `MSG` request — `ServiceConfig.requestReply` from the fixture's
  configuration — is byte-for-byte the subject field of the response `PUB` the
  peer parsed, and that publication's payload is exactly the handler's output.

**Why:** a service answer is only useful to the caller that asked. The responder
must publish on the reply subject its accepted request carries, not on one it
invents, defaults, or reuses from an earlier request, and it must publish the
payload its handler computes. The relation's first operand is the configured
`ServiceConfig.requestReply` value the fixture places in its inbound request's
reply field, and its second is the subject field the peer parsed from the
responder's own `PUB`, so neither side is a restatement of the other.

## Fixture

`NatsTransportWsTest/ContractServicePeer.lean` — a loopback WebSocket/NATS peer
that completes the upgrade, records the responder's `SUB` with its sid, sends an
inbound `MSG` request on that sid carrying a distinctive reply subject and the
declared body, answers flushes, and parses each response `PUB` by its declared
byte length, recording its subject field and payload bytes. It reaches no broker
process and no other host.

`NatsTransportWsTest/ContractService.lean` drives the application's side and
states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractService.lean

A passing run prints one `PASS` line and exits `0`. A run where the peer parses
no response within the bounded wait, where the response's subject is not the
request's reply subject, or where its payload is not the handler's output prints
`FAIL` with the observed values and exits `1`.
