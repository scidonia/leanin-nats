# Negotiated TLS facts on the channel

One contract drives `Nats.Transport.LeanIn.Channel.connect` across all four
routes and reads the public `Nats.Transport.LeanIn.Channel.tlsFacts?` accessor
while the channel is open: the effective verified server name and `verified`
flag after a `tls://` or `wss://` establishment, including a server-name
override, and `none` for plaintext `tcp://` and `ws://`.

The caller is a package user; every action is a public `Channel` operation.
Every authority and leaf is generated into the run's temporary directory by the
pinned OpenSSL and the brokers are loopback `nats-server` 2.15.3 processes. No
scenario reaches a network outside loopback, and no broker or temporary
directory outlives the selector invocation.

The driver is `NatsTransportLeanInTest.ContractChannel` (non-default
`nats-transport-leanin-contract-channel` target). It prints one
`<TAG>|<relation>|PASS|…` or `<TAG>|<relation>|FAIL|…` line per relation, then
`<TAG>|result|…`; exit `0` means every relation held, `1` a failed relation, `2`
a missing broker, certificate or process.

Selector:

- `tls-facts` runs TLS14.

Focused run, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tls-facts'
```

## TLS14 — the established channel reports its negotiated TLS facts

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.close` over `Endpoint.tls`, `Endpoint.wss`, `Endpoint.tcp` and
  `Endpoint.ws`, and reading public `Channel.tlsFacts?`.
- **Boundary:** loopback `nats-server` 2.15.3 listeners for direct TLS, secure
  WebSocket, plaintext TCP and plaintext WebSocket; the TLS and WebSocket
  listeners present either a leaf carrying `DNS:localhost` and `IP:127.0.0.1` or
  an SAN-only leaf carrying `DNS:nats.test.invalid`.
- **Given:** a run-generated authority signing both server leaves; a trusted
  configuration naming the authority, and a configuration naming the authority
  with `serverName := some "nats.test.invalid"`; an unrelated authority for the
  failed-establishment case.
- **When:** the caller connects each route through `Channel.connect`, reads
  `Channel.tlsFacts?` while the channel is open, and closes the channel: direct
  TLS and secure WebSocket against the loopback-and-localhost leaf, both again
  with the `nats.test.invalid` override against the SAN-only leaf, plaintext
  TCP and plaintext WebSocket against their listeners, and direct TLS with an
  unrelated trust anchor.
- **Then:** the established direct-TLS and secure-WebSocket channels report
  `some { serverName := "127.0.0.1", verified := true }` (`facts-tls`,
  `facts-wss`); the override channels report
  `some { serverName := "nats.test.invalid", verified := true }`
  (`facts-tls-override`, `facts-wss-override`); the plaintext TCP and
  plaintext WebSocket channels report `none` (`facts-tcp-none`,
  `facts-ws-none`); and a failed establishment returns
  `Error.tls (.connect …)` for the chain refusal with no channel value, so no
  facts are observable (`facts-failed-no-channel`).

**Why:** a caller can only rely on the negotiated TLS facts if they name the
effective verified server name — including the override — and report none on a
plaintext carrier; reading the accessor while the channel is open proves the
value belongs to the established carrier rather than to a configuration echo.
