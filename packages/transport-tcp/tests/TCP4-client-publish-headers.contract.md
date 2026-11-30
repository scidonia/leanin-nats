# A public TCP publish with headers sends them in HPUB

### TCP4 — A public TCP publish with headers sends them in HPUB

- **Actor:** a NATS application using the public
  `Nats.Transport.TCP.Client.publish`.
- **Boundary:** that public `Client.publish` call and the command bytes the
  deterministic loopback peer reads from its socket.
- **Given:** a started client; a peer that greets with `headers:true` and a
  sufficient `max_payload`, and records each publication's command family,
  subject, reply field, declared header and total byte counts, raw header bytes
  and payload; and a typed `X-Test: yes` header block and payload held by the
  caller.
- **When:** the application calls `Client.publish` with one subject, that
  payload and `some block` — a single boundary action.
- **Then:** the call succeeds; the peer-parsed command is an `HPUB`; its
  `subject` field is byte-for-byte the caller's subject; its raw header bytes
  are exactly the canonical encoding of the supplied block and parse back to
  that block; its parsed payload is byte-for-byte the caller's payload; its
  declared header count and declared total are the actual header and
  header-plus-payload byte counts; and it carries no reply field, because this
  public call has no reply argument.

**Why:** the caller's typed block and payload must be the fields the `HPUB` on
the wire names, not merely tokens present somewhere in a buffer. The expected
header bytes are computed from the same block the caller passes — its canonical
encoding — so the assertion binds the supplied value rather than a hand-written
literal that could drift from it. A peer that parsed `PUB` instead of `HPUB`
fails the first assertion with the command family it did parse, and because a
`PUB` is accepted rather than refused, that failure is not a parser or setup
error.

## Fixture

`NatsTransportTest/ContractCommandPeer.lean` — a loopback TCP/NATS peer that
writes one `INFO` greeting per connection with `headers:true`, reads
`CONNECT`/`SUB`/`UNSUB`/`PING` and `PUB`/`HPUB` by their declared body byte
counts, answers `PING` with `PONG` only after the commands before it have been
carried out, and records every command line, each publication's command family,
subject, reply field, declared sizes, raw header bytes and payload, and each
subscription's position. It reaches no broker process and no other host.

`NatsTransportTest/ContractPublishHeaders.lean` drives the application's public
call and states the relation.

## Running

From `packages/transport-tcp`, with the package's libraries built:

    nix develop -c lake build nats-transport-tcp-test NatsTransportTest.ContractCommandPeer && timeout 60 nix develop -c lake env lean --run NatsTransportTest/ContractPublishHeaders.lean

The first command builds the package's test target together with the peer the
driver imports, so the driver does not depend on an object file that only an
earlier invocation produced. `lake env lean` uses the imported modules' object
files, and this driver is not one of the package's default build targets, so the
second command elaborates and runs it.

A passing run prints one `PASS` line and exits `0`. A failing run prints `FAIL`
with the observation: the publish was refused, the peer parsed `PUB` rather than
`HPUB`, a subject or reply field other than the caller's, header bytes that are
not the supplied block's canonical encoding or do not parse back to it, a
payload other than the caller's, or declared sizes that disagree with the actual
header and payload byte counts.
