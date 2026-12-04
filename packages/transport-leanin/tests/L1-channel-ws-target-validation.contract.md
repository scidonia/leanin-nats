# The WebSocket target's percent escapes are validated before the Upgrade

One contract drives `Nats.Transport.LeanIn.Channel` over `Endpoint.ws`: a
malformed origin-form target is refused as a typed WebSocket protocol failure
with no raw bytes reaching the peer, while the same run's valid `/` endpoint
completes a parsed `GET` Upgrade and binary exchange. The caller is a package
user; every action is a public `Channel` operation.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws3`. It prints one `WS3|<relation>|PASS|…` or `WS3|<relation>|FAIL|…` line per
relation and then `WS3|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the controlled peer could not reach its
observations.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws3'
```

## WS3 — a malformed target is a typed refusal with no peer bytes

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port>
  <target>` against a controlled loopback peer that records every accepted
  connection and its raw bytes, and marks the read completed when a complete
  request head arrives or the client closes; it parses and answers with a valid
  `101` only after a complete request head, so EOF before any head records zero
  raw bytes and no response.
- **Given:** one bound loopback peer; a same-run control channel on target `/`
  for which the peer collected nonzero raw request bytes, parsed a `GET`
  Upgrade with target `/`, sent the `101`, and exchanged the fixed request and
  binary reply.
- **When:** the caller connects to the endpoint whose target is `/bad%` — a
  malformed percent escape.
- **Then:** the peer recorded the invalid-target connection as accepted and its
  read as completed; `Channel.connect` returns `Error.websocket (.protocol "the
  websocket target has a malformed percent escape")` exactly; the invalid
  attempt produced no raw bytes at the peer; the control connection's nonzero
  raw request bytes, parsed `GET` Upgrade, target `/`, request bytes and reply
  bytes still hold.

**Why:** a target the WebSocket handshake cannot encode as an origin-form path
is a protocol failure at the caller's establishment boundary, not a request the
malformed path is allowed to send: a peer that receives the invalid request has
already been given the bytes the refusal promises not to send. The same-run `/`
control proves the peer's parser and `101` path are intact, so the refusal
depends on the malformed target alone.
