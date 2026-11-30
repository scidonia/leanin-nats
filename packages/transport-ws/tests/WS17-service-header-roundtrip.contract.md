# A service request's headers reach its handler and the response's headers reach the wire

### WS17 — A WebSocket service answers with the header value it read from the request's block

- **Actor:** a WebSocket service application started through the public
  `Nats.Transport.WS.Service.start`.
- **Boundary:** its local loopback WS/NATS peer parses the binary `HMSG` request
  the service receives and the binary `HPUB` response the service publishes; no
  internal runtime call is made.
- **Given:** a ready local peer that advertises `headers:true` and a sufficient
  `max_payload`, and is configured to send one request once it reads the
  service's `SUB`: a binary `HMSG` on the served subject, against the sid it
  read, carrying the reply subject `_INBOX.contracts.service.headers.7`, an
  `X-Request: marker` block and a payload; and a service whose handler answers
  with a block carrying `X-Observed` and the `ack` payload, mapping an absent
  request block to `missing`.
- **When:** the application starts public `Service.start` with that service and
  subject; the peer reads the `SUB` and sends the `HMSG` request — the
  scenario's single boundary action.
- **Then:** the parsed response `HPUB`'s `subject` field equals the reply
  subject the request carried; its parsed `X-Observed` value equals the value
  parsed from the request's `X-Request` field; and its payload is the expected
  `ack` bytes. Each operand is read from its named parsed field — the request's
  reply and raw header bytes as the peer wrote them, the response's subject,
  raw header bytes and payload as the peer parsed them from the wire.

**Why:** a service that reads a request's headers must be able to act on them,
and a caller that expects a header-bearing answer must receive the block the
handler produced rather than a bare payload. The relation binds the two parsed
values rather than the presence of `X-Observed` anywhere in the frame: a
response that copies the request block, or invents its own value, fails the
comparison even though its field name is present. A response sent as `PUB` is
accepted rather than refused by the peer, so the assertion that fails is the
missing `HPUB` carrying `X-Observed`, not a parser or setup error, and the
peer's parse signal — rather than a test-side clock — is what the check waits
on.

## Fixture

`NatsTransportWsTest/ContractServicePeer.lean` — the loopback WebSocket/NATS
peer. It speaks the server side of the protocol, and for this scenario it sends
one binary `HMSG` request on the first `SUB` for the configured subject,
carrying a reply subject and a declared header block, and parses the service's
binary `PUB`/`HPUB` response by its declared header and total byte counts. It
records the request it wrote, the response's parsed subject, raw header bytes
and payload, and resolves `responded` when it parses a response publication. It
reaches no broker process and no other host.

`NatsTransportWsTest/ContractServiceHeaders.lean` drives the service's public
start and states the relations.

## Running

From `packages/transport-ws`, with the package's libraries built:

    nix develop -c lake build nats-transport-ws-test NatsTransportWsTest.ContractServicePeer NatsTransportWsTest.ContractServiceHeaders && timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractServiceHeaders.lean

The first command builds the package's test target together with the peer and
the driver, so the driver does not depend on an object file that only an earlier
invocation produced. `lake env lean` uses the imported modules' object files,
and this driver is not one of the package's default build targets, so the
second command elaborates and runs it.

A passing run prints one `PASS` line and exits `0`. A failing run prints `FAIL`
with the observation: the peer sent no request, the peer parsed a `PUB` rather
than an `HPUB` carrying the response block, a response subject other than the
request's reply, a parsed `X-Observed` value other than the parsed `X-Request`
value, or a payload other than the expected `ack` bytes.
