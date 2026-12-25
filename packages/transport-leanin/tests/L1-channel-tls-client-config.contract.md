# Client TLS configuration on the direct-TLS channel

Five contracts drive `Nats.Transport.LeanIn.Channel.connect` and
`Nats.Transport.LeanIn.Connection.startOn` over direct TLS with the client TLS
configuration fields: a client certificate and key pair for mTLS, a server-name
override, the refused insecure-skip-verify switch, and the per-session
certificate and trust-anchor reload path.

The caller is a package user; every action is a public `Channel` or
`Connection` operation. Each authority, server leaf and client identity is
generated into the run's temporary directory by the pinned OpenSSL; the brokers
are loopback `nats-server` 2.15.3 processes and the controlled peers are
in-process loopback listeners, including `sc_tls` server sessions where a
verified client subject is observed per accepted connection. No scenario
reaches a network outside loopback, and no broker, peer or temporary directory
outlives the selector invocation.

The driver is `NatsTransportLeanInTest.ContractChannel` (non-default
`nats-transport-leanin-contract-channel` target). It prints one
`<TAG>|<relation>|PASS|…` or `<TAG>|<relation>|FAIL|…` line per relation, then
`<TAG>|result|…`; exit `0` means every relation held, `1` a failed relation, `2`
a missing broker, certificate, child process or peer event.

Selectors:

- `tls-mtls` runs TLS10 and TLS11.
- `tls-server-name` runs TLS12.
- `tls-insecure-refused` runs TLS13.
- `tls-reload` runs TLS15.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls-mtls'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls-server-name'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls-insecure-refused'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls-reload'
```

## TLS10 — mTLS is accepted with a client certificate and refused without one

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close` with `Endpoint.tls "127.0.0.1" <port>` and the run's
  `Tls.Config`.
- **Boundary:** a loopback `nats-server` 2.15.3 TLS listener configured with a
  server leaf, a client certificate authority and `verify: true`, audited
  through its debug/trace log; the same listener is called once with
  `clientCertFile`/`clientKeyFile` supplied and once without a client identity.
- **Given:** a run-generated server authority signing a server leaf carrying
  `DNS:localhost` and `IP:127.0.0.1`; a run-generated client authority signing
  a client leaf; the accepted endpoint configures `caFile` with the server
  authority and the client leaf/key; the refused endpoint configures only the
  server authority.
- **When:** the caller connects without a client identity first, then connects
  with the client certificate/key, establishes a self-subscription exchange
  (`CONNECT`, `SUB`, `PUB`, `PING`, the broker's `PONG` and the delivered
  `MSG`), and closes the channel.
- **Then:** the connection without client identity fails with the exact
  client-certificate wording and completes no NATS exchange
  (`absent-cert-refused`, `absent-cert-no-exchange`); the mTLS connection
  establishes (`mtls-accepted-connect`) and its delivered `MSG` carries the
  published subject and the exact three-byte body the caller wrote
  (`mtls-accepted-exchange`); the broker's trace for the greeting's connection
  id records `TLS handshake complete` before the parsed `CONNECT`
  (`mtls-handshake-before-connect`); and the broker log records exactly one
  parsed `CONNECT`, bound to that accepted connection, with no command or
  `PONG` on any other connection (`mtls-broker-only-accepted`).

**Why:** mTLS is accepted only when the client presents a certificate the
broker verifies, and the refusal of an anonymous client must be typed and
observable at the public boundary without any NATS exchange or broker command
on that connection.

## TLS11 — client identity pair and malformed or mismatched certificate/key refusals

- **Actor:** a package caller using public `Channel.connect` with
  `Endpoint.tls` and a `Tls.Config` naming client identity files.
- **Boundary:** a counting loopback listener for pair-only configurations; a
  controlled loopback direct-TLS peer that sends one plaintext `INFO` line,
  requires a client certificate, records how many TLS bytes follow the greeting
  and the verified `peerSubject?`, and answers application bytes.
- **Given:** run-generated authorities, a matching client certificate/key
  pair, a second client key, a malformed PEM certificate file, a malformed PEM
  key file, and configurations supplying only `clientCertFile`, only
  `clientKeyFile`, the malformed certificate, the malformed key, and the
  mismatched key with the matching certificate.
- **When:** the caller invokes `Channel.connect` for the two pair-only
  configurations against the counting listener, then for the three malformed
  or mismatched configurations and the trusted matching control against the
  controlled peer; the trusted control writes a fixed request and reads the
  peer's fixed reply.
- **Then:** both pair-only calls return `Error.tls (.clientIdentityPair)` with
  the exact pair wording before the counting listener accepts any connection
  (`identity-pair-certificate`, `identity-pair-key`,
  `identity-pair-zero-accepts`), while a subsequent public TCP connection is
  counted by the same listener (`counting-listener-control`); each malformed or
  mismatched call returns `Error.tls (.connect …)` with the exact client
  certificate, client key or key-match wording, and the peer records zero TLS
  bytes after its greeting for that call
  (`malformed-certificate-refused`, `malformed-key-refused`,
  `mismatched-key-refused`); and the trusted control completes the mTLS
  handshake with the peer recording the configured client certificate's RFC
  2253 subject and returns the peer's fixed reply
  (`trusted-control-handshake`, `trusted-control-exchange`).

**Why:** a client identity is a pair loaded before any TLS byte is produced;
the refusal must be typed and must happen before a `ClientHello` reaches the
peer, while the matching control proves the same fixture and peer complete
when the identity is valid.

## TLS12 — a direct-TLS server-name override is verified while the endpoint host is dialed

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close` with `Endpoint.tls "127.0.0.1" <port>` and a `Tls.Config` whose
  `serverName` is `some "nats.test.invalid"`.
- **Boundary:** a loopback `nats-server` 2.15.3 TLS listener whose leaf carries
  only `DNS:nats.test.invalid` and no IP subject alternative name, audited
  through its debug/trace log.
- **Given:** a run-generated authority and a leaf carrying only
  `DNS:nats.test.invalid`; the caller reaches the listener at `127.0.0.1`; the
  configurations omit `serverName`, name `other.test.invalid`, and name
  `nats.test.invalid`.
- **When:** the caller attempts the default-name and wrong-override endpoints,
  then connects with the matching override, completes the self-subscription
  exchange, and closes the channel.
- **Then:** the endpoint without an override is refused with the exact host
  mismatch wording for `127.0.0.1` (`default-name-refused`), the wrong override
  is refused with the exact host mismatch wording for `other.test.invalid`
  (`wrong-override-refused`), and the matching override establishes and
  completes the exchange with the published MSG body and subject bound to the
  caller's write (`override-accepted`, `override-exchange`); the broker's trace
  binds `TLS handshake complete` before the parsed `CONNECT` on the accepted
  connection (`override-handshake-before-connect`) and carries exactly that one
  parsed `CONNECT` (`only-override-connect`).

**Why:** the override must change the identity the certificate is verified
against and the host name in the refusal wording, while the TCP dial still
reaches the loopback endpoint host; the two refusal controls and the accepted
exchange prove both directions on the same listener.

## TLS13 — the insecure-skip-verify switch is refused before any connection or TLS byte

- **Actor:** a package caller using public `Channel.connect` with
  `Endpoint.tls`, and an application caller using public
  `Connection.startOn` with an `Endpoint.tls` configuration.
- **Boundary:** a counting loopback listener that records every accepted TCP
  connection; a trusted loopback `nats-server` 2.15.3 TLS listener with a
  run-generated authority and leaf; and a second loopback listener presenting a
  self-signed leaf unrelated to the trusted authority.
- **Given:** configurations setting `insecureSkipVerify := true` against the
  counting listener, `insecureSkipVerify := false` (the default) with the
  trusted authority against the trusted listener, and `insecureSkipVerify :=
  false` with the trusted authority against the unrelated listener.
- **When:** the caller invokes `Channel.connect` and `Connection.startOn` with
  `insecureSkipVerify := true`, then a public TCP connection to the counting
  listener as its positive control, then the default-false channel exchange
  against the trusted listener and the default-false attempt against the
  unrelated listener.
- **Then:** `Channel.connect` returns `Error.tls .insecureSkipVerify`
  (`channel-insecure-refused`) and `Connection.startOn` returns
  `ConnectionError.tls .insecureSkipVerify` (`connection-insecure-refused`),
  both with the exact insecure-switch wording (`insecure-message-exact`); the
  counting listener records zero accepted connections for those refused calls
  (`insecure-predial-zero-accepts`) while it records one accepted connection
  for the public TCP control (`counting-listener-control`); the trusted
  endpoint with `insecureSkipVerify := false` establishes, completes its
  exchange and binds the handshake before `CONNECT`
  (`default-false-accepted`, `default-false-exchange`,
  `default-false-handshake-before-connect`); and the unrelated certificate is
  still refused with the exact chain wording
  (`default-untrusted-refused`).

**Why:** the switch must never silently disable verification; refusing it with
a typed failure before any dial keeps the fail-closed guarantee, and the
same-run default-false controls prove the normal path still verifies and
connects.

## TLS15 — rotated client certificate/key and trust anchor are read by a new session

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close` with `Endpoint.tls "127.0.0.1" <port>` and a `Tls.Config` naming
  mutable `caFile`, `clientCertFile` and `clientKeyFile` paths.
- **Boundary:** one controlled loopback direct-TLS mTLS peer built on
  `sc_tls`'s `Tls.Server` session with two server contexts — a leaf signed by
  CA1 and a leaf signed by CA2 — selected per accepted connection, both
  requiring and verifying a client certificate and recording `peerSubject?` per
  accepted connection.
- **Given:** run-generated CA1 and CA2 server authorities, a client authority
  signing two client identities A and B, configuration files initially holding
  CA1, client A and its key, and a fixed application reply.
- **When:** the caller connects with identity A and exchanges; overwrites the
  configured client certificate/key files with B, connects a new session and
  exchanges, and exchanges again on the existing first connection; overwrites
  the configured `caFile` with CA2 and connects a new session to the CA2 peer,
  attempts a new connection to the CA1 peer, and exchanges once more on the
  existing first connection.
- **Then:** the first connection's peer records `peerSubject?` equal to
  identity A's subject and answers the fixed reply (`reload-first-identity-a`,
  `reload-first-exchange`); the new session after client-file rotation records
  identity B's subject (`reload-new-session-identity-b`) while the existing
  connection still answers and keeps identity A
  (`reload-existing-keeps-identity-a`); after trust-anchor rotation the new
  session to the CA2-signed peer succeeds (`reload-ca-new-session-ca2`), a new
  connection to the CA1-only peer is refused with the exact chain wording
  (`reload-ca-ca1-peer-refused`), and the existing connection remains usable
  (`reload-existing-after-ca-rotation`).

**Why:** files are read when a new TLS session is created, so rotation is
observed by a new connection or reconnect while an established session keeps
the identity it loaded; pinning both identities and the trust-anchor change at
the public boundary states the supported reload path and its limits.
