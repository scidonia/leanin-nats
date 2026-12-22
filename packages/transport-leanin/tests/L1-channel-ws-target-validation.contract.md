# The WebSocket target's percent escapes are validated before any dial

One contract drives `Nats.Transport.LeanIn.Channel` over `Endpoint.ws`: a
malformed origin-form target is refused as a typed WebSocket protocol failure
before any connection is opened, so the controlled loopback peer records no
accepted connection and no raw bytes for it, while the same run's valid `/`
endpoint completes a parsed `GET` Upgrade and binary exchange. The caller is a
package user; every action is a public `Channel` operation.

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

## WS3 — a malformed target is a typed pre-dial refusal with no peer acceptance or bytes

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port>
  <target>` against a controlled loopback peer that records every accepted
  connection and its raw bytes, marks a read completed when its connection ends,
  treats any connection other than the `/` control Upgrade as an invalid-target
  attempt, and parses and answers with a valid `101` only after a complete
  Upgrade request head.
- **Given:** one bound loopback peer; the caller first asks for the endpoint
  whose target is `/bad%` — a malformed percent escape — and then opens a
  same-run control channel on target `/`, for which the peer collected nonzero
  raw request bytes, parsed a `GET` Upgrade with target `/`, sent the `101`, and
  exchanged the fixed request and binary reply. Because the invalid attempt
  precedes the control, any connection it opened would be accepted ahead of the
  control's connection and recorded.
- **When:** the caller connects to the endpoint whose target is `/bad%`.
- **Then:** `Channel.connect` returns `Error.websocket (.protocol "the websocket
  target has a malformed percent escape")` exactly; the peer recorded zero
  accepted connections for the invalid attempt (no invalid-target acceptance, no
  invalid-target read completion) and zero raw bytes on it; the control
  connection's nonzero raw request bytes, parsed `GET` Upgrade, target `/`,
  request bytes and reply bytes still hold.

**Why:** a target the WebSocket handshake cannot encode as an origin-form path
is a protocol failure at the caller's establishment boundary before the dial,
not a request the malformed path is allowed to send: a peer that observes an
accepted connection or receives bytes has already been reached by the attempt
the refusal promises opens nothing. The same-run `/` control proves the peer's
parser and `101` path are intact, so the refusal depends on the malformed target
alone.
