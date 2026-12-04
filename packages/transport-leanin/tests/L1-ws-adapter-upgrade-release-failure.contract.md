# A failed upgrade reports both its refusal and the release failure

One contract drives the exported WebSocket adapter,
`Nats.Transport.LeanIn.WebSocket.connect`, over a test-defined
`LeanIn.Net.Transport`. The transport captures the caller's rendered Upgrade
request and returns a complete `HTTP/1.1 400 Bad Request` head from `recv`;
its `close` records that it was invoked and fails with `.io "scripted close
failure"`. The caller is a package user of the exported adapter.

An Upgrade that fails still owns the carrier it was handed. Releasing that
carrier can fail too, and the caller must be able to see both causes: the
refusal that ended the Upgrade and the carrier failure that happened while
releasing it. A cleanup that swallows its own failure leaves the caller
believing the transport was released.

**Scope.** This contract is adapter-boundary evidence for the exported
`WebSocket.connect` over `LeanIn.Net.Transport`. It is not an independent
public `Channel` route test; the existing WS and WSS contracts cover the public
`Channel` integration end to end.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws7`. It prints one `WS7|<relation>|PASS|…` or `WS7|<relation>|FAIL|…` line per
relation and then `WS7|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the scripted transport could not produce
its response.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws7'
```

## WS7 — the upgrade refusal and the release failure are reported together

- **Actor:** a caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`.
- **Boundary:** the exported adapter entrypoint over a test-defined
  `LeanIn.Net.Transport` whose `recv` returns a parseable
  `HTTP/1.1 400 Bad Request` response and whose `close` records its invocation
  and fails with `.io "scripted close failure"`.
- **Given:** the scripted transport captured the rendered Upgrade request; the
  response is a complete `400` head; the transport's close is scripted to fail.
- **When:** the caller connects through the adapter.
- **Then:** the adapter's failure is structurally
  `.releaseFailure (.protocol "the WebSocket upgrade returned HTTP 400") (.io
  "scripted close failure")`: the primary cause is exactly the protocol
  refusal for status 400, the release cause is exactly the scripted `.io`
  failure, the two are carried together, and the transport's `close` was
  invoked. The release failure does not replace the primary cause.

**Why:** the caller acts on the primary refusal, but a release that failed
means the carrier may still be open. Reporting only the primary hides that
second fact; reporting only the release hides why the Upgrade ended. The
composite keeps both available without parsing either one's text.
