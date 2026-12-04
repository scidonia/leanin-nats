# The idempotent public channel close

One contract drives `Nats.Transport.LeanIn.Channel` over all four carriers:
plain TCP (`Endpoint.tcp`, the `nats://` route), direct TLS
(`Endpoint.tls`), plain WebSocket (`Endpoint.ws`) and secure WebSocket
(`Endpoint.wss`). The caller is a package user; every action is a public
`Channel` operation.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. It prints one
`CAN5|<route>|PASS|…` or `CAN5|<route>|FAIL|…` line per route and then
`CAN5|result|…`, and exits `0` when every route relation holds, `1` when a
route relation fails, and `2` when the run could not reach its observations — a
connect, greeting, TLS or Upgrade setup failure, a peer fault, or a peer trace
that never became final. A first-close failure is setup, so it can never be
mistaken for the relation it would otherwise fail.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel can5'
```

## CAN5 — two sequential closes both succeed and the peer sees one close exchange

- **Actor:** a package caller using public `Nats.Transport.LeanIn.Channel.connect`
  and `Channel.close`.
- **Boundary:** the four public carrier routes, one independently controlled
  loopback peer each: `Endpoint.tcp "127.0.0.1" <port>`,
  `Endpoint.tls "127.0.0.1" <port> { caFile := … }`,
  `Endpoint.ws "127.0.0.1" <port> "/"` and
  `Endpoint.wss "127.0.0.1" <port> { caFile := … } "/"`. No scenario action
  calls an internal close helper, and no real broker or non-loopback service is
  contacted.
- **Given:** one controlled `Runtime.Listener` per route with one ephemeral
  loopback port and one accepted connection. The plain-TCP peer records the
  caller's orderly end. The direct-TLS peer sends the required plaintext `INFO`
  line, completes TLS through a pinned `openssl s_server` child under a
  temporary trusted test certificate, and records the received and sent
  `close_notify` from that child's own message trace. The plain-WebSocket peer
  answers one fixed HTTP Upgrade, then parses one close frame and answers it.
  The secure-WebSocket peer completes the verified TLS handshake and the same
  Upgrade and close-frame exchange without a plaintext `INFO`. Every event is
  recorded with the accepted connection's id and the order the peer learned it.
- **When:** the caller establishes one channel on each route and invokes public
  `Channel.close` twice sequentially on that same channel, checking the first
  result before issuing the second close. The scenario makes no extra cleanup
  call to `Channel.close`.
- **Then:** exactly four route relations, one for `tcp`, `tls`, `ws` and `wss`.
  Each binds that route's first and second close results and requires both to be
  `.ok ()`; each also binds the peer's structured trace to that route's sole
  accepted connection and requires exactly one normal close observation: the
  caller's orderly end for `tcp`, one received and one sent `close_notify` in
  that order for `tls`, and one parsed close-frame request with one reply in
  that order for `ws` and `wss`. The relation is never read from concatenated
  output tokens or an aggregate exchange count. A completed peer trace with
  zero or multiple exchanges is that route relation's failure; a peer fault or
  an uncompleted setup trace is setup, not a relation failure.

**Why:** the public promise is that a close after a successful close succeeds
without closing the carrier again, so the caller's two results and the peer's
one observed exchange are two independently observable halves of the same
behavior. A channel that returned success while sending a second close frame or
a second `close_notify` would keep both close results green but make the peer's
structured exchange count wrong; a channel that refused the second close would
keep the peer trace green but fail the second result. Binding each half to the
route's sole accepted connection rules out reading one carrier's exchange as
another's, and treating connect, greeting, handshake and Upgrade failures as
setup keeps a broken peer from passing as a close relation.
