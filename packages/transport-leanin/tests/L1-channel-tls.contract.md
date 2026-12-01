# The direct-TLS byte channel

Eight contracts drive `Nats.Transport.LeanIn.Channel` over `Endpoint.tls`. A
NATS direct-TLS listener sends its `INFO` greeting in plaintext on the accepted
connection and only then begins the TLS handshake on that same connection; the
channel reads the greeting with the TLS layer's preface reader, upgrades that
same client, and hands the greeting to `read?` before any application byte.

The caller is a package user; every action is a public `Channel` operation. The
success path is a loopback `nats-server` 2.15.3 with a TLS listener whose
certificate a temporary test authority signed. The refusal and truncation paths
use controlled loopback peers: a `Runtime.Listener` per scenario that assigns
an id to each accepted connection, greets the first connection in plaintext,
relays it byte for byte to an `openssl s_server` child pinned to OpenSSL 3.5.9,
and records the plaintext greeting, the handshake marker and the application
yardstick against those ids.

The driver is `NatsTransportLeanInTest.ContractChannel` (non-default
`nats-transport-leanin-contract-channel` target). It prints one
`TLS<id>|<relation>|PASS|…` or `TLS<id>|<relation>|FAIL|…` line per relation,
then `TLS<id>|result|…`; exit `0` means every relation held, `1` a failed
relation, `2` a missing broker, certificate, child process or peer event.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls1'
… and the same with tls2 … tls8
```

## TLS1 — a real TLS broker's greeting precedes the application exchange

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close`.
- **Boundary:** two direct-TLS channels opened with `Endpoint.tls "127.0.0.1"
  <port> { caFile := … }` against one loopback TLS-enabled `nats-server` 2.15.3,
  audited through the server's debug/trace log.
- **Given:** a broker whose TLS listener presents a leaf the test authority
  signed; a subscriber channel that has read the plaintext `INFO` preface, then
  completed the handshake, then sent `CONNECT {"tls_required":true,…}`,
  `SUB l1a.tls1.payload 1` and `PING`, and read its `PONG`; a publisher channel that
  has read its own plaintext preface and completed the handshake, and has sent
  no `CONNECT`, `SUB`, `PING` or `PUB` on that connection yet; each preface's
  `client_id` naming the broker connection the log records.
- **When:** the caller sends `CONNECT {"tls_required":true,…}` on the publisher
  channel; the publisher then writes the encoded `PUB l1a.tls1.payload 3` frame
  whose NATS body is exactly `contractPayload`, the three bytes `00 FF 7F`; the
  publisher then sends `PING` and reads the resulting `PONG`; finally the
  caller reads on the subscriber.
- **Then:** the prefix of the subscriber's first `read?` results, decoded before
  any application operation, is a complete `INFO` frame whose JSON parses and
  whose `client_id` is the connection id the broker logged; the log for that
  same connection records `TLS handshake complete` before the caller's
  `<<- [CONNECT …]`, so the greeting and the handshake belong to one accepted
  connection; the log for the publisher's greeted connection records
  `<<- [PUB l1a.tls1.payload 3]`; and the subscriber's parsed `MSG` body equals
  `contractPayload` — the three-byte NATS body embedded in the encoded `PUB
  l1a.tls1.payload 3` frame the caller passed to `Channel.write`, never the
  whole encoded write buffer — on the subject it published.

**Why:** the direct-TLS preface is only correct if the greeting comes from the
very socket that is then upgraded and if those bytes are delivered before the
TLS session's bytes. The greeting's own `client_id` binds it to the connection
the broker completed TLS on, and the ordered log lines bind the handshake to the
caller's first command. The body comparison keeps the carrier's byte-for-byte
promise: a rewritten `0xFF` arrives as a different `MSG` body, while the frame
still parses and the connection ids still hold.

## TLS2 — greeting, handshake and application exchange stay on one accepted connection

- **Actor:** a package caller using public `Channel.connect`, `write` and
  `read?`.
- **Boundary:** `Channel.connect` with `Endpoint.tls "localhost" <port>
  { caFile := … } 3` against a controlled direct-TLS peer.
- **Given:** a controllable loopback peer that sends one plaintext `INFO` line
  on its first accepted connection and then serves that connection's TLS
  through a pinned `openssl s_server` child; the peer records the connection id
  of the greeting, of the completed `TLS_AES_256_GCM_SHA384` handshake, and of
  the application exchange, each with the order it learned it.
- **When:** the caller connects, drains the greeting with `read?`, writes a
  fixed request and reads the peer's fixed reply.
- **Then:** the peer's trace records the greeting, the handshake and the
  application event on the **same** connection id, in that order; the handshake
  is learned after the greeting; the caller's accumulated reply equals the exact
  buffer the peer recorded that it sent; and the reply arrived in chunks no
  larger than the endpoint's `readSize`.

**Why:** a channel that reads the greeting on one socket and starts TLS on a
second socket would still hand back a plausible-looking stream, but the peer
would see the greeting on one accepted connection and the `ClientHello` on
another. Binding all three events to one id is what distinguishes the required
preface-then-upgrade sequence from a reconnect that happens to succeed. The
greeting is compared with the peer's recorded send buffer, never a literal.

## TLS3 — an incomplete plaintext preface is refused before TLS

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** `Channel.connect` with the same direct-TLS endpoint as the
  trusted control.
- **Given:** one controlled peer that serves a trusted control exchange and
  then, on a second accepted connection, sends a partial `INFO` line — a prefix
  with no terminating newline — and no TLS child.
- **When:** the caller connects to the fault endpoint.
- **Then:** `Channel.connect` returns `Error.tls (.connect _)`, preserving the
  preface stage; the peer recorded the partial preface bytes it sent and no
  child on that fault connection, and the trusted control's greeting, handshake,
  request and reply still hold.

**Why:** a preface read that treated end of stream as a greeting would hand the
caller an unauthenticated line and then start a handshake on a dead socket. The
typed `.tls (.connect _)` is the layer's own refusal, and the recorded partial
bytes prove the peer sent a line that could not be a complete greeting.

## TLS4 — an untrusted certificate chain is refused at the TLS stage

- **Actor:** a package caller using public `Channel.connect` under the test CA.
- **Boundary:** the direct-TLS endpoint with the trusted control certificate,
  then the same endpoint whose peer presents a certificate the CA did not sign.
- **Given:** a controlled peer that completes a trusted control handshake, then
  serves the fault connection a self-signed certificate.
- **When:** the caller connects to the fault endpoint with `caFile` naming the
  trusted test authority.
- **Then:** `Channel.connect` returns `Error.tls (.connect _)` — the TLS stage,
  and inside it the chain-verification constructor — while the control
  connection's greeting and handshake remain on one id.

**Why:** accepting an unidentified peer is the failure this channel exists to
prevent. The refusal must stay in the TLS stage rather than appear as a
transport or WebSocket failure, and the trusted control in the same run proves
that the endpoint, the trust file and the deadline can succeed when the cause is
absent.

## TLS5 — a certificate that does not carry the verified name is refused

- **Actor:** a package caller using public `Channel.connect` under the test CA.
- **Boundary:** `Endpoint.tls` whose host is the identity the certificate must
  carry, over a TCP connection to the same loopback listener.
- **Given:** one test CA, a control leaf carrying both `DNS:localhost` and
  `IP:127.0.0.1`, and a fault leaf carrying `DNS:localhost` alone; a controlled
  peer that completes a trusted control handshake against the control leaf and
  serves the fault leaf on a second connection.
- **When:** the caller connects to `127.0.0.1` with that identity and the test
  CA as its only trust anchor.
- **Then:** `Channel.connect` returns `Error.tls (.connect _)` for the fault
  leaf, while the control connection's greeting and handshake hold on one id.

**Why:** trusting a chain is not enough when the name does not match: a
certificate for one name must not authenticate another endpoint. The control
leaf's two names and the control handshake keep the run honest — the same code
path succeeds when the verified identity is present in the certificate.

## TLS6 — a handshake the peer never answers reports the TLS timeout

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** the direct-TLS endpoint against a controlled peer that greets and
  then withholds every TLS record.
- **Given:** a trusted control exchange on one connection; on the fault
  connection the peer sends a complete `INFO` line, reads the caller's bytes and
  sends nothing.
- **When:** the caller connects to the fault endpoint and the handshake deadline
  expires.
- **Then:** `Channel.connect` returns `Error.tls .timeout`; the peer recorded
  the fault connection's greeting, no handshake event and no child, and had
  received `ClientHello` bytes before the deadline; the trusted control still
  holds.

**Why:** a silent peer must not park the caller forever, and a timeout is not a
connection refusal. The peer's recorded `ClientHello` bytes prove the caller
reached the handshake and waited there, rather than failing before it.

## TLS7 — a plaintext suffix after the greeting is refused before TLS

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** the direct-TLS endpoint against a controlled peer that sends the
  greeting and a plaintext tail in one write.
- **Given:** a trusted control exchange on one connection; on the fault
  connection the peer sends `INFO` followed immediately by extra plaintext in
  the same buffer and starts no TLS child.
- **When:** the caller connects to the fault endpoint.
- **Then:** `Channel.connect` returns `Error.tls (.connect _)`; the peer recorded
  exactly the combined buffer it sent, made of the greeting bytes plus the tail
  bytes, with no child and no handshake on the fault connection; the trusted
  control still holds.

**Why:** bytes that arrived after the greeting on the same read are neither
greeting nor TLS, and reinterpreting them as ciphertext would feed attacker
chosen plaintext into the session. The peer's recorded send buffer and the
absence of a child show the refusal happened before any TLS byte was produced.

## TLS8 — a stream that ends without `close_notify` is a typed read failure

- **Actor:** a package caller using public `Channel.connect`, `read?` and
  `write`.
- **Boundary:** two direct-TLS channels on the same trusted endpoint.
- **Given:** a controlled peer that completes a trusted control handshake and
  then, on a second connection, completes the handshake and shuts the TCP socket
  down without a TLS `close_notify`; the control connection's child is the HTTP
  responder, which closes with `close_notify` after its response is drained.
- **When:** the caller drains both prefaces and writes the fixed GET only to the
  control channel, never to the fault channel; the control's response is read to
  its terminal `none`; the fault channel's `read?` is then taken.
- **Then:** the control's terminal public `read?` reports `none` (a clean end),
  while the fault channel's `read?` reports
  `OperationError.transport (.io _)` — the typed truncation, not `none` and not
  a WebSocket or establishment failure; the peer recorded each connection's
  greeting and handshake on its own distinct id.

**Why:** a truncated TLS stream is not a clean end of stream, and reporting it
as `none` would silently drop the last bytes. The clean control read in the same
run, on the same code path, proves that `none` is reserved for the peer's
`close_notify`.
