# A service handler that raises is reported on the fault channel and answers nothing

- **Actor:** an NATS caller using the public `Nats.Transport.TCP.Client.request`
  against a service application started with `Nats.Transport.TCP.Service.start`.
- **Boundary:** the public TCP request/fault path.
- **Given:** a deterministic loopback TCP/NATS peer that routes each publication
  to every live subscription on its subject, on that subscription's own
  connection, carrying the publication's reply field; a service whose control
  handler accepts every payload and answers distinctive bytes on one exact
  subject, and whose second exact subject has a handler that records its entry
  and then raises a controlled `IO` error; and, established in the same run
  before the failure request, a positive control response — the peer parsed the
  control request's reply field from its `PUB` and parsed a response `PUB` whose
  `subject` field is that value, with the handler's answer as its payload.
- **When:** the caller requests the failing exact subject with a finite
  `timeoutMs`.
- **Then:** the request settles as `RequestError.timeout`; the peer parses the
  failing request's own reply field from the `PUB` that carried it; the failing
  handler records that it was entered; `Responder.nextFault` yields, within its
  bounded wait, a fault that names the handler failure and carries the controlled
  error's message; and within the bounded observation window no emitted
  `PUB.subject` equals that failing request's parsed reply field.

**Why:** a handler's failure must release the accepted work and report why the
caller will never be answered, rather than stranding the entry or letting the
caller's request settle as though no handler had run. A response must not be
published for a request whose handler raised, and the caller's own deadline is
what surfaces the missing answer. The relation's first operand is the reply field
the peer parsed from the failing request's own publication; its second is the
subject field of every publication the peer parsed. Both are read from bytes that
crossed the peer's socket, so a publication the client merely reported, or one
emitted on any other subject, does not satisfy the relation. The control request
runs through the same detector first, so a passing check shows that the detector
fires rather than that nothing was observed.

## Fixture

`NatsTransportTest/ContractServicePeer.lean` — a loopback TCP/NATS peer that
speaks the server side of the protocol: one `INFO` greeting per connection,
`SUB`/`UNSUB` for the subscription table, `PING` answered with `PONG`, `PUB`
read by its declared body length. It routes a publication as a `MSG` to each
live subscription on its subject, on the connection that made the subscription,
carrying the reply field, and it records every command line, each request's
reply field and payload, and each publication's subject, reply field, and
payload. It reaches no broker process and no other host.

`NatsTransportTest/ContractServiceFailure.lean` drives the caller and the
service and states the relation.

## Running

From `packages/transport-tcp`, with the package's libraries built:

    nix develop -c lake build NatsTransportTest.ContractServicePeer NatsTransportTest.ContractServiceFailure
    timeout 60 nix develop -c lake env lean --run NatsTransportTest/ContractServiceFailure.lean

`lake env lean` uses the imported modules' object files, and this driver is not
one of the package's default build targets, so the first command elaborates it.

A passing run prints one `PASS` line and exits `0`. A failing run prints `FAIL`
with the observation: the control request unsettled or answered elsewhere, the
handler never entered, no fault within the bounded wait, a fault that does not
name the handler's own error, or a `PUB` on the failing request's parsed reply
field.
