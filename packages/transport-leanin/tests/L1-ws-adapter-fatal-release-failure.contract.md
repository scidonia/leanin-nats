# A fatal session failure reports both its refusal and the release failure

One contract drives the exported WebSocket adapter,
`Nats.Transport.LeanIn.WebSocket.connect` and
`Nats.Transport.LeanIn.WebSocket.recv`, over a test-defined
`LeanIn.Net.Transport`. The transport parses the caller's rendered Upgrade
request, answers with a valid `101` whose accept is derived from that request's
own key, and then supplies one unmasked server frame carrying the reserved
opcode `0x3`. Its `close` records that it was invoked and fails with `.io
"scripted close failure"`. The caller is a package user of the exported
adapter.

A malformed frame ends the WebSocket session. Ending it releases the carrier,
and that release can fail too; the caller must still see the protocol refusal
that ended the session, with the release failure carried alongside it rather
than substituted for it.

**Scope.** This contract is adapter-boundary evidence for the exported
`WebSocket.connect`/`recv` over `LeanIn.Net.Transport`. It is not an
independent public `Channel` route test; the existing WS and WSS contracts
cover the public `Channel` integration end to end.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws8`. It prints one `WS8|<relation>|PASS|…` or `WS8|<relation>|FAIL|…` line per
relation and then `WS8|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the scripted transport could not establish
the session.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws8'
```

## WS8 — the fatal read refusal and the release failure are reported together

- **Actor:** a caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect` and
  `Nats.Transport.LeanIn.WebSocket.recv`.
- **Boundary:** the exported adapter entrypoint over a test-defined
  `LeanIn.Net.Transport` that captures the rendered request, derives the `101`
  accept from the request's own key, supplies the malformed server frame, and
  whose `close` records its invocation and fails with `.io "scripted close
  failure"`.
- **Given:** the scripted `101` is accepted and `connect` returns a client; the
  malformed frame is the next read; the transport's close is scripted to fail.
- **When:** the caller receives once through the adapter.
- **Then:** the receive fails structurally as
  `.releaseFailure (.protocol expectedPrimary) (.io "scripted close failure")`,
  where `expectedPrimary` is `reprStr (Http.WebSocket.FrameError.reservedOpcode
  3)` — the exact reserved-opcode refusal, bound from the returned value and
  asserted equal to the expected refusal rather than replaced by the cleanup
  failure; the transport's `close` was invoked.

**Why:** the protocol refusal is what the caller must act on, and the release
failure is a second fact about the carrier that ended the session. Replacing
the refusal with the release failure loses the reason the stream became
unusable; dropping the release failure hides that the carrier may still be
open.
