# The secure WebSocket byte channel

Five contracts drive `Nats.Transport.LeanIn.Channel` over `Endpoint.wss`. A
`wss://` server runs TLS from its first byte, so the channel verifies the peer
first and only then sends the WebSocket Upgrade inside the verified session.
One contract round-trips a fixed binary body through the loopback TLS+WebSocket
listener of a real `nats-server` 2.15.3; two use controlled loopback peers for
an untrusted certificate and for a transport truncation after a successful
Upgrade; and two drive the client TLS configuration fields: WSS8 verifies a
server-name override while reaching the endpoint host, and WSS9 accepts mTLS
and refuses the pair-only, insecure-skip-verify and invalid-server-name
configurations before any dial.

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
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wss-server-name'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wss-mtls'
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
  certificate chain did not verify")` — the TLS stage's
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

## WSS8 — a server-name override is verified while the endpoint host is reached

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close` with `Endpoint.wss "127.0.0.1" <port>` and a `Tls.Config` whose
  `serverName` is `some "nats.test.invalid"`.
- **Boundary:** a loopback `nats-server` 2.15.3 WebSocket TLS listener whose
  leaf carries only `DNS:nats.test.invalid` and no IP subject alternative name,
  audited through its debug/trace log; a controlled secure loopback peer that
  parses the decrypted Upgrade request and records its `Host` authority.
- **Given:** a run-generated authority and a leaf carrying only
  `DNS:nats.test.invalid`; the caller reaches the listener at `127.0.0.1` with
  configurations omitting `serverName`, naming `other.test.invalid`, and naming
  `nats.test.invalid`; the controlled secure peer serves the same trusted leaf
  and answers a valid `101`.
- **When:** the caller attempts the default-name and wrong-override endpoints,
  then connects with the matching override, completes the self-subscription
  exchange (`CONNECT`, `SUB`, `PUB`, `PING`, the broker's `PONG` and the
  delivered `MSG`), and closes the channel; it then opens one secure WebSocket
  channel to the controlled peer with the same matching override.
- **Then:** the endpoint without an override is refused with the exact host
  mismatch wording for `127.0.0.1` (`wss-default-name-refused`) and the wrong
  override with the exact wording for `other.test.invalid`
  (`wss-wrong-override-refused`); the matching override establishes
  (`override-accepted`), delivers the published subject and exact three-byte
  body (`override-exchange`), the broker log names its secure WebSocket listener
  for the endpoint port (`override-wss-listener`), the broker's WebSocket
  connection creation row for the greeting's connection id precedes the parsed
  `CONNECT` (`override-wss-connection-before-connect`), and exactly that one
  connection carries a parsed command (`only-override-connect`). The controlled
  peer records a completed TLS handshake, a parsed Upgrade request and its sent
  `101` (`controlled-peer-accepted`), with its parsed `Host` authority equal to
  `127.0.0.1:<peer-port>` and the origin-form target `/`
  (`controlled-upgrade-host-authority`). nats-server 2.15.3 emits no separate
  TLS or Upgrade row for a WebSocket TLS listener, so the broker trace binds the
  secure listener line and the accepted connection's creation row before
  `CONNECT`; the controlled peer's parsed `Host` supplies the Upgrade
  observation.

**Why:** the override must change the identity the certificate is verified
against and the name in the refusal wording while the URL authority, resolver
input and Upgrade `Host` stay the endpoint host; the reported `Host` authority
`127.0.0.1:<peer-port>` records that no resolver mapping rewrites the authority,
and the two refusal controls plus the accepted exchange prove both directions on
the same listener.

## WSS9 — secure WebSocket mTLS is accepted and configuration refusals precede any dial

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close` with `Endpoint.wss` and a `Tls.Config`.
- **Boundary:** loopback `nats-server` 2.15.3 WebSocket TLS listeners with a
  run-generated server leaf: one configured to verify a client certificate
  through a run-generated client authority, and one presenting the trusted leaf
  without client verification; a counting loopback listener that records
  accepted TCP connections for the pre-dial refusals.
- **Given:** run-generated server and client authorities, a server leaf
  carrying `DNS:localhost` and `IP:127.0.0.1`, a client leaf signed by the
  client authority, the accepted configuration carrying `caFile`, `clientCertFile`
  and `clientKeyFile`, the absent-certificate configuration carrying only
  `caFile`, and pair-only, `insecureSkipVerify := true`, and
  `serverName := some ""` configurations against the counting listener.
- **When:** the caller attempts the mTLS listener without a client identity and
  then with the client certificate/key, completing the self-subscription
  exchange and closing; attempts the pair-only, insecure and empty-server-name
  configurations against the counting listener, then makes one public TCP
  connection to that listener; and opens a channel to the trusted listener with
  `insecureSkipVerify := false`.
- **Then:** the call without client identity is refused without a completed NATS
  exchange and before the broker parses any `CONNECT` or sends a `PONG`
  (`absent-cert-refused`, `absent-cert-no-exchange`,
  `absent-cert-no-broker-connect`); the client-certificate call establishes
  (`mtls-accepted-connect`), delivers the published subject and exact three-byte
  body (`mtls-accepted-exchange`), the broker log names its secure WebSocket
  listener (`mtls-wss-listener`), the broker's WebSocket connection creation
  row for the greeting's connection id precedes the parsed `CONNECT`
  (`mtls-connection-before-connect`), and exactly that one connection carries a
  parsed command (`mtls-broker-only-accepted`); each pair-only configuration
  returns `Error.tls (.clientIdentityPair)` (`pair-certificate-refused`,
  `pair-key-refused`), `insecureSkipVerify := true` returns
  `Error.tls .insecureSkipVerify` (`insecure-refused`), `serverName := some ""`
  returns `Error.tls .invalidServerName` (`invalid-server-name-refused`), the
  counting listener records zero accepted connections after all four calls
  (`preflight-zero-accepts`) and counts the follow-up TCP control
  (`counting-listener-control`); and the trusted default-false control
  establishes, completes its exchange, and binds the listener and accepted
  connection creation before `CONNECT`
  (`trusted-default-false-accepted`, `trusted-default-false-exchange`,
  `trusted-wss-trace`).

**Why:** the client identity is accepted only when both certificate and key are
supplied and the peer verifies them; the configuration-shape refusals must be
typed and must happen before any TCP connection reaches the listener, while the
trusted default-false control and counting-listener control prove the fixture
and listener remain reachable when the configuration is valid.
