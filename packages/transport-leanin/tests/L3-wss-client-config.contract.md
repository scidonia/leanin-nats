# Client TLS configuration over secure WebSocket

One contract drives `Nats.Transport.LeanIn.Connection.startOn` over
`Endpoint.wss` with the client TLS configuration fields: a client certificate
and key for mTLS, a server-name override, the refused insecure-skip-verify and
pair-only configurations before any dial, and the preserved custom-root
control. The caller is an application package user; every action is a public
`Connection` or `Client` operation.

Each authority, server leaf and client identity is generated into the run's
temporary directory by the pinned OpenSSL; the brokers are loopback
`nats-server` 2.15.3 processes with WebSocket TLS listeners, and the counting
listener is an in-process loopback peer. No scenario reaches a network outside
loopback, and no broker, peer or temporary directory outlives the selector
invocation.

The driver is `NatsTransportLeanInTest.ContractClient` (non-default
`nats-transport-leanin-contract-client` target). It prints one
`CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per relation and
ends with `CLIENT|result|PASS|client-wss-config` or
`CLIENT|result|FAIL|client-wss-config`; exit `0` means every relation held, `1`
a failed relation, `2` a missing broker, certificate, child process or peer
event.

The `client-wss-config` selector runs C26:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client client-wss-config'
```

## C26 — public client TLS configuration over secure WebSocket

- **Actor:** an application caller invoking public
  `Connection.startOn e config` with secure-WebSocket endpoints carrying the
  client TLS configuration fields, and calling `Client.publish` and
  `Connection.flush` on accepted connections.
- **Boundary:** loopback `nats-server` 2.15.3 WebSocket TLS listeners with
  run-generated certificates: one requiring and verifying a client certificate
  from a client authority, one presenting a leaf carrying only
  `DNS:nats.test.invalid`, and one presenting a trusted listener leaf; plus a
  counting loopback listener that records accepted TCP connections.
- **Given:** run-generated server and client authorities, a server leaf
  carrying `IP:127.0.0.1`, a server leaf carrying only
  `DNS:nats.test.invalid`, a client leaf signed by the client authority, and
  configurations supplying the client certificate/key, the
  `nats.test.invalid` server-name override, `insecureSkipVerify := true`,
  `clientCertFile` alone, `clientKeyFile` alone, and
  `insecureSkipVerify := false` with the trusted authority.
- **When:** the caller attempts `Connection.startOn` with the client-verifying
  listener without a client identity and then with the client certificate/key,
  attempts the SAN-only listener without an override and then with the
  `nats.test.invalid` override, attempts `insecureSkipVerify := true` and both
  pair-only configurations against the counting listener and then makes a
  public TCP connection to that listener, and attempts the trusted listener
  with the trusted authority and `insecureSkipVerify := false`; each accepted
  caller publishes and flushes a fixed body before closing.
- **Then:** the absent-client-identity start returns a typed start failure
  rather than a live connection (`c26-mtls-absent-refused`), and the broker
  trace records no parsed `CONNECT` or sent `PONG` for that attempt
  (`c26-mtls-absent-no-exchange`, `c26-mtls-only-accepted-connect`); because
  the TLS 1.3 client handshake completes locally before the server's
  `certificate_required` alert, the contract pins the typed failure plus the
  absence of any broker command rather than one string. The client-certificate
  start succeeds and its publication and sent `PONG` are bound to the one
  accepted connection whose broker trace carries the wss listener line and the
  WebSocket connection creation row before the parsed `CONNECT`
  (`c26-mtls-accepted`, `c26-mtls-wss-trace`, `c26-mtls-publish-flush`);
  nats-server 2.15.3 logs no separate TLS or Upgrade row for a WebSocket TLS
  listener, so the trace relation binds the secure listener line and the
  accepted WebSocket connection's creation row before `CONNECT`, with the
  publication and `PONG` on that same connection. The SAN-only endpoint without
  an override fails with the exact `127.0.0.1` host mismatch wording while the
  override start succeeds with its publication, `PONG`, listener line and
  accepted connection creation before `CONNECT` on the sole accepted connection
  (`c26-server-name-mismatch-refused`, `c26-server-name-accepted`,
  `c26-server-name-wss-trace`, `c26-server-name-publish-flush`,
  `c26-server-name-only-accepted-connect`). `insecureSkipVerify := true`
  returns `ConnectionError.tls .insecureSkipVerify` with the exact
  insecure-switch wording (`c26-insecure-refused`, `c26-insecure-message`);
  each pair-only configuration returns `ConnectionError.tls
  .clientIdentityPair` with the exact pair wording (`c26-pair-cert-refused`,
  `c26-pair-key-refused`, `c26-pair-message`); the counting listener records
  zero accepted connections after those three calls (`c26-preflight-zero-accepts`)
  and then counts the public TCP control (`c26-counting-listener-control`); and
  the trusted custom-root control with `insecureSkipVerify := false` succeeds
  with its listener line, accepted connection creation before `CONNECT`, and
  publish/flush on the sole accepted connection (`c26-custom-root-accepted`,
  `c26-custom-root-wss-trace`, `c26-custom-root-publish-flush`).

**Why:** the client-level configuration must be observable through the public
`Connection.startOn` boundary on the secure WebSocket route: a client identity
is accepted only with both certificate and key, a server-name override changes
the verified name without changing the dialled address, the insecure switch and
unpaired client identity are refused before any socket is accepted, and the
custom-root behaviour stays green in the same run.
