# The plain TCP byte channel

Three contracts drive `Nats.Transport.LeanIn.Channel` over `Endpoint.tcp`: one
round-trips a fixed binary body through a real loopback `nats-server` 2.15.3,
one asks a loopback port that has no listener for a typed connection refusal,
and one hands one established channel to a second carrier and observes that a
foreign-carrier step is refused while the owning carrier's bytes are the whole
stream a loopback peer records. In all three the caller is a package user, and
every action is a public `Channel` operation.

A fourth contract, `AGG1`, sits at a different boundary. A package maintainer
runs the non-default `nats-transport-leanin-contract-channel` executable with
no selector, and the contract reads the cross-scheme summary the process prints
for the `tcp`, `tls`, `ws` and `wss` success selectors together with its exit
status. It is the advertised aggregate route over those four success contracts,
not a fifth endpoint scenario.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. A named selector
prints one `TCP<id>|<relation>|PASS|…` or `TCP<id>|<relation>|FAIL|…` line per
relation and then `TCP<id>|result|…`. With no selector it runs the four success
contracts in order and prints, after each one's own lines, a
`channel-contract|<selector>|exit=<code>` summary record. Either form exits `0`
when every relation holds, `1` when a relation fails, and `2` when the broker,
certificate or peer that a scenario needs could not be started or an
observation the driver requires is missing.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp1'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp2'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp3'
```

The aggregate route takes no selector; from the repository root its exact
command is:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel'
```

## TCP1 — the parsed broker message body is the body the caller published

- **Actor:** a package caller using the public `Nats.Transport.LeanIn.Channel`
  value: `connect`, `write`, `read?` and `close`.
- **Boundary:** two public channels opened with `Endpoint.tcp "127.0.0.1" <port>`
  against one loopback `nats-server` 2.15.3, audited through the server's own
  debug/trace log.
- **Given:** a real broker on a loopback port the OS chose; a subscriber channel
  that has read the broker's `INFO`, sent `CONNECT {"verbose":false,…}`, `SUB
  l1a.tcp1.payload 1` and `PING`, and read the `PONG`; a publisher channel that
  has read its own `INFO`, and has sent no `CONNECT`, `SUB`, `PING` or `PUB`
  on it yet; both greetings' `client_id` fields naming the accepted connections
  the broker logged.
- **When:** the caller sends `CONNECT` on the publisher channel; the publisher
  then passes the `Nats.Wire.encode`d `PUB l1a.tcp1.payload 3` frame to
  `Channel.write` — the frame's NATS body is exactly `contractPayload`, the
  three bytes `00 FF 7F`, and the remainder of the buffer is the `PUB` header
  and subject; the publisher then sends `PING` and reads the resulting `PONG`;
  finally the caller reads on the subscriber.
- **Then:** the subscriber's public `read?` returns a complete `MSG` frame whose
  parsed `subject` is `l1a.tcp1.payload` and whose parsed body, converted to
  bytes, is byte-for-byte equal to `contractPayload` — the three-byte NATS body
  embedded in the encoded `PUB l1a.tcp1.payload 3` frame the caller passed to
  `Channel.write`, never the whole encoded write buffer; the broker's log for
  the publisher's greeted connection records the caller's `<<- [PUB
  l1a.tcp1.payload 3]`, and the log for the subscriber's greeted connection
  carries a `SUB` row; the two greeted connection ids are distinct, so both
  relational operands are bound to the connections the broker accepted.

**Why:** the channel claims to carry the published frame unchanged. A body with
`0x00`, `0xFF` and `0x7F` is the shortest input that a length-blind or
text-oriented framing would corrupt, and comparing the parsed `MSG` body with
`contractPayload` — the NATS body embedded in the encoded `PUB` frame the caller
wrote, never with a retyped literal and never with the whole encoded write
buffer — is the only comparison that fails when a byte is rewritten in either
direction. The `SUB` and `PUB` rows in the broker's log bind the delivery and
the publication to the two accepted connections, so a message that arrived from
anywhere else would not satisfy the relation.

## TCP2 — a loopback endpoint with no listener reports a typed connect refusal

- **Actor:** a package caller using the public `Nats.Transport.LeanIn.Channel`.
- **Boundary:** `Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" 0 …)`.
- **Given:** a working plain-TCP control exchange at the same boundary — a
  controlled loopback peer that parses one fixed request and returns one fixed
  reply, driven through `Endpoint.tcp` with the same `readSize`; and the same
  channel closed after that exchange.
- **When:** the caller connects to `127.0.0.1` port `0`, an endpoint on which no
  process listens.
- **Then:** `Channel.connect` returns `Nats.Transport.LeanIn.Error.connect
  (.connect _)` — the outer establishment stage is `.connect` and its pinned
  cause is also `.connect`, so the refusal has not been flattened into the TLS
  or WebSocket stage; the control exchange's request and reply bytes, chunk
  sizes and accepted-connection id still hold; and the control channel's write
  after `close` reports `OperationError.transport .closed`, keeping
  establishment and operation failures distinct.

**Why:** a caller that cannot tell a refused socket from a TLS or WebSocket
failure retries the wrong stage. Port `0` has no listener by construction and,
unlike a retired ephemeral port, nothing can rebind it between the run's setup
and its connect, so the refusal is deterministic. The same-run control proves
that the boundary, its read size and its typed operation failure are intact;
otherwise a mapping that refused everything would pass the refusal relation.

## TCP3 — a foreign-carrier step is refused while the owning carrier's step is the whole wire

- **Actor:** a package caller using the public `Nats.Transport.LeanIn.Channel`
  value from two carriers of one executor: the worker that connected the
  channel and a second worker of the same executor.
- **Boundary:** one public `Channel` opened with `Endpoint.tcp "127.0.0.1"
  <port>`; `Channel.connect` and the owning `Channel.write`/`Channel.close` run
  on the worker that connected it, and one further `Channel.write` on the same
  value runs on the second worker. The peer is a controlled loopback listener
  that reads its accepted connection to its end.
- **Given:** a loopback peer listening on an OS-chosen port; a channel the
  connecting worker has established and written one fixed `ownerPayload`
  through; the peer's read still open, and no second connection accepted.
- **When:** the caller passes the same channel value to the second worker and
  calls `Channel.write` there with a fixed `foreignPayload`; the connecting
  worker then closes the channel, and the peer's read reaches the end of the
  stream.
- **Then:** the second worker's `Channel.write` returns the typed
  `OperationError.transport (.io "PinnedClient: operation is not on its owning
  carrier")`; the connecting worker's `Channel.write` returned `.ok`; and the
  peer's complete byte record for its one accepted connection is exactly the
  bytes of `ownerPayload` — not `ownerPayload` followed by `foreignPayload`,
  and not empty. Both relations are read from the same channel value and the
  same accepted connection.

**Why:** a `Channel` is a value, so a caller can hand one to another carrier.
The carrier that opened the `tcp://` connection owns its socket, and a step
from any other carrier must be refused before it writes; otherwise two
carriers could interleave the connection's stream and the channel's ownership
claim would be false. The owning step's success is the affirmative control: an
implementation that refused every step would fail it, and reading the peer
through the end of the stream — rather than a fixed prefix — is what shows a
refused step left no bytes behind. The assertion is the public operation's
typed outcome and the recorded stream, not a call into the transport
implementation.

## AGG1 — the no-argument run invokes every scheme once and returns their folded status

- **Actor:** a package maintainer invoking the non-default
  `nats-transport-leanin-contract-channel` executable.
- **Boundary:** the external process invocation — the summary records the
  process prints on stdout and the exit status it returns.
- **Given:** the target is built and a loopback `nats-server` 2.15.3 is
  available for each success selector; every broker the run starts listens on
  loopback, and no non-loopback service is contacted.
- **When:** the maintainer runs the executable with no argument from
  `packages/transport-leanin`, as in the aggregate command above.
- **Then:** parsing every `channel-contract|<selector>|exit=<status>` record
  from its stdout into a structured selector/status list yields exactly one
  record for each of `tcp1`, `tls1`, `ws1` and `wss1`, in that order — the
  parsed selector sequence is exactly `[tcp1, tls1, ws1, wss1]`, with no
  missing, duplicated, reordered or additional record; every parsed status is
  one of the three values `0`, `1` and `2`; and the process exit status equals
  the fold of those parsed statuses — `2` when any status is `2`, otherwise `1`
  when any status is `1`, otherwise `0`. The assertion is the parsed selector
  sequence, the status domain and that exit-status relation, not the presence
  of the expected tokens anywhere in the output, and not whether each scheme's
  own relations held.

**Why:** the driver offers the no-selector run as the supported aggregate route,
so a maintainer who trusts it must be able to tell a complete run from one that
dispatched only some schemes, and must be able to read the process status as the
worst outcome among the rows it printed. A dispatch that dropped a scheme keeps
every record it does print passing, and a status fold that swallowed a failing
or unreachable scheme would exit `0` anyway, so only the exact parsed selector
sequence, the per-row status domain and the folded process status together
distinguish a complete, correctly propagating aggregate from a partial or
status-swallowing one. Which relations a scheme's own run establishes is the
business of that scheme's success contract, not of this one.
