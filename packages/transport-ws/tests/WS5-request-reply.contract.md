# A request's answer arrives on the exact reply subject the request carried

- **Actor:** a NATS application using the public `Client.request`.
- **Boundary:** the public request result.
- **Given:** the loopback peer is ready to answer, and answers on the reply
  subject it read from the request's own publication.
- **When:** the application requests on a subject with a finite deadline.
- **Then:** the result is a message, and the reply subject the peer read from
  the request frame is byte-for-byte the subject of that returned message.

**Why:** a request is answered on the inbox its publication named. If the client
bound the answer to a different subject than the one it put on the wire, or
accepted a message routed to any other inbox, a caller would read a reply that
was not its own. The relation binds the first operand to the actual request
frame's `reply` field and the second to the structured message the client
returned, so neither side of the comparison is a restatement of the other.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — a loopback WebSocket/NATS peer
that reads the request's `PUB` line and body by the declared byte length,
records the `reply` field it parsed, and answers with one `MSG` on exactly that
subject against the live subscription for it. It reaches no broker process and
no other host.

`NatsTransportWsTest/ContractRequestReply.lean` drives the application's side
and states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractRequestReply.lean

A passing run prints one `PASS` line and exits `0`. A request that does not
return within the bounded wait, one refused or settled as an error rather than
an answer, or an answer whose subject is not the captured reply subject prints
`FAIL` with the observed values and exits `1`.
