# A public WebSocket request with headers carries them in HPUB and is answered on its own inbox

### WS16 — A public WebSocket request with headers carries them in HPUB and is answered on its own inbox

- **Actor:** a NATS application using the public
  `Nats.Transport.WS.Client.request`.
- **Boundary:** that public request and its result, and the request/answer
  commands the deterministic loopback peer parses from the binary WebSocket
  messages.
- **Given:** a started client; a peer that greets with `headers:true`, records
  each publication's command family and fields and each subscription's
  position, and answers a reply-bearing publication with one `HMSG` carrying
  `NATS/1.0 200 OK`, `X-Trace: abc` and a fixed payload on the live
  subscription for its reply subject; and a typed `X-Test: yes` request block,
  a payload and a finite timeout held by the caller.
- **When:** the application calls `Client.request` with one subject, that
  payload, that timeout and `some block` — a single boundary action.
- **Then:** the peer parsed a `SUB` before that request's `HPUB`; the `HPUB`'s
  subject is byte-for-byte the caller's subject; its raw header bytes are
  exactly the canonical encoding of the supplied block and parse back to it; its
  payload is byte-for-byte the caller's bytes; its reply field is the subject of
  that preceding `SUB`; the peer answered that reply subject, on that `SUB`'s
  sid, with its fixed `HMSG`; and the returned message's subject is the
  `HPUB`'s reply field, its headers are the peer's `HMSG` header block and its
  payload is the peer's `HMSG` payload.

**Why:** a request is only useful when its answer arrives on the reply subject
that request itself put on the wire, with the caller's headers attached to the
request and the responder's headers intact on the answer. The request's reply
field and the answer's subject, headers and payload are read from bytes that
crossed the peer's socket, so a client-side report cannot satisfy the relation.
On a cut that forwards no block, the peer accepts the `PUB` and answers its
still-present generated reply, so the request completes and the first assertion
that fails is the missing `HPUB`, never the timeout.

## Fixture

`NatsTransportWsTest/ContractCommandPeer.lean` — a loopback WebSocket/NATS peer
that completes the RFC 6455 upgrade, writes one binary `INFO` greeting with
`headers:true`, reads `CONNECT`/`SUB`/`UNSUB`/`PING` and `PUB`/`HPUB` by their
declared body byte counts, records every publication and the position of every
`SUB`, and in its answering mode writes one `HMSG` with a configured header
block and payload on the live subscription for a publication's reply subject.
It reaches no broker process and no other host.

`NatsTransportWsTest/ContractRequestHeaders.lean` drives the application's
public call and states the relations.

## Running

From `packages/transport-ws`, with the package's libraries built:

    nix develop -c lake build nats-transport-ws-test NatsTransportWsTest.ContractCommandPeer && timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractRequestHeaders.lean

The first command builds the package's test target together with the peer the
driver imports, so the driver does not depend on an object file that only an
earlier invocation produced. `lake env lean` uses the imported modules' object
files, and this driver is not one of the package's default build targets, so the
second command elaborates and runs it.

A passing run prints one `PASS` line and exits `0`. A failing run prints `FAIL`
with the observation: the request was refused or did not settle, the peer parsed
`PUB` rather than `HPUB`, a subject, reply or payload field other than the
caller's, header bytes that are not the supplied block's canonical encoding or
do not parse back to it, declared sizes that disagree with the actual counts, no
`SUB` for the reply before the publication, no `HMSG` on that reply or one on a
different sid, or a returned message whose subject, headers or payload is not
the peer's own answer.
