# The secure WebSocket byte channel

Three contracts drive `Nats.Transport.LeanIn.Channel` over `Endpoint.wss`. A
`wss://` server runs TLS from its first byte, so the channel verifies the peer
first and only then sends the WebSocket Upgrade inside the verified session.
One contract round-trips a fixed binary body through the loopback TLS+WebSocket
listener of a real `nats-server` 2.15.3; the other two use controlled loopback
peers for an untrusted certificate and for a transport truncation after a
successful Upgrade.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. It prints one
`WSS<id>|<relation>|PASS|…` or `WSS<id>|<relation>|FAIL|…` line per relation and
then `WSS<id>|result|…`, and exits `0` when every relation holds, `1` when a
relation fails, and `2` when the run cannot reach its observations — the
broker, certificate or peer could not be started, a greeting or the endpoint's
listener line is missing, a required CONNECT, SUB, MSG or PUB row is absent, or
the greeted connection ids are missing or not distinct. The payload comparison
is a relation: when the rows are present and the parsed body differs, the
process exits `1`.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wss1'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wss2'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wss3'
```

## WSS1 — the wss broker round-trip returns the exact published body

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close`.
- **Boundary:** two secure WebSocket channels opened with `Endpoint.wss
  "127.0.0.1" <port> { caFile := … } "/"` against one loopback TLS+WebSocket
  `nats-server` 2.15.3, audited through the server's debug/trace log.
- **Given:** a broker whose WebSocket listener presents a leaf the temporary
  test authority signed; a subscriber channel opened under that authority, which
  has read the post-upgrade `INFO`, sent `CONNECT`,
  `SUB l1a.wss1.payload 1` and `PING`, and read the `PONG`; a publisher channel
  that has read its own post-upgrade `INFO` and sent nothing else yet; each
  greeting's `client_id` naming the broker connection the log records.
- **When:** the caller sends `CONNECT {"tls_required":true,…}` on the publisher
  channel; the publisher then writes the encoded `PUB l1a.wss1.payload 3` frame
  whose NATS body is exactly `contractPayload`, the three bytes `00 FF 7F`; the
  publisher then sends `PING` and reads the resulting `PONG`; finally the
  caller reads on the subscriber.
- **Then:** the broker's log names the endpoint as `Listening for websocket
  clients on wss://127.0.0.1:<port>` for the port the caller used; on the
  subscriber's greeted connection id the log carries a CONNECT row, a SUB row
  and a delivered-MSG row, asserted as row kinds rather than as particular
  command fields; the publisher's greeted connection id, distinct from the
  subscriber's, carries a PUB row whose parsed subject and declared size are
  the caller's `l1a.wss1.payload` and `3`; and, read separately from those rows,
  the subscriber's parsed `MSG` subject is the published subject and its parsed
  body is `contractPayload` — the three-byte NATS body embedded in the encoded
  `PUB` frame the caller passed to `Channel.write`, never the whole encoded
  write buffer.

**Why:** the framed route must deliver the published `contractPayload`
unchanged and keep both channels on the endpoint's TLS WebSocket listener; the
listener line and the per-connection command and delivery rows bind the endpoint
and both channels to the connections the broker accepted. WSS2 carries the
ordering evidence for the TLS stage, with the trusted same-run
handshake-then-Upgrade control and the untrusted refusal with no Upgrade.

## WSS2 — an untrusted certificate is refused before any Upgrade is sent

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** `Channel.connect` with `Endpoint.wss "127.0.0.1" <port> {
  caFile := … } "/"` against a controlled loopback peer that serves three
  connections: a direct-TLS control, a trusted secure WebSocket call, and an
  untrusted secure WebSocket call.
- **Given:** the peer presents a trusted certificate on the control and second
  connections and a different self-signed certificate on the third; it parses
  the decrypted Upgrade head, derives `Sec-WebSocket-Accept` with the client's
  own key, and records the TLS handshake, the Upgrade request and the `101`
  against the accepted connection id.
- **When:** the caller connects to the third connection with the trusted test
  authority as its only anchor.
- **Then:** `Channel.connect` returns `Error.tls (.connect "the server's
  certificate chain did not verify: self-signed certificate")` — the TLS stage's
  chain refusal, not a WebSocket failure; the peer recorded no Upgrade request
  for the third connection; the trusted second connection's handshake and
  Upgrade carry one connection id, with the handshake learned first.

**Why:** the promise is that a peer the TLS stage refuses is never sent an
Upgrade request. Observing the absence of an Upgrade on the untrusted connection
while the trusted connection's Upgrade succeeds on its own id makes that
promise testable; a channel that sent the Upgrade before verifying would leave
an Upgrade event on the untrusted id, and one that reported the refusal as a
WebSocket error would fail the typed relation.

## WSS3 — a truncation after TLS and Upgrade keeps its nested typed cause

- **Actor:** a package caller using public `Channel.connect`, `write` and
  `read?`.
- **Boundary:** two secure WebSocket channels on the same trusted controlled
  peer.
- **Given:** a controlled peer that completes TLS and the Upgrade on both
  connections, serves one fixed binary reply on the control connection, and on
  the fault connection parses the caller's fixed write and then ends the
  transport abruptly instead of sending a close frame; the peer records the TLS
  handshake, the Upgrade request and response, the parsed request and the
  expected truncation, each against its accepted connection id.
- **When:** the caller reads the fault channel after its write.
- **Then:** the control channel's one binary reply equals the exact buffer the
  peer recorded that it sent; the fault channel's `read?` reports
  `OperationError.websocket (.transport (.io _))` — the WebSocket layer's own
  `.transport` constructor still carrying the carrier's `.io` cause; the peer
  recorded the fault connection's handshake, Upgrade request, `101`, parsed
  request and truncation in that order on one connection id.

**Why:** after establishment the failure taxonomy must stay nested: a caller
must be able to tell that the WebSocket layer failed while the transport below
it reported an I/O end, rather than receive a flattened protocol error. The
control's exact reply and the ordered fault events prove the channel was
established and exchanging before the truncation, so the typed read failure is
not an establishment or setup artifact.
