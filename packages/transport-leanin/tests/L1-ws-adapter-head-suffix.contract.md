# The WebSocket adapter accepts a head under its cap when a frame follows

One contract drives the exported WebSocket adapter,
`Nats.Transport.LeanIn.WebSocket.connect` and
`Nats.Transport.LeanIn.WebSocket.recv`, over a test-defined
`LeanIn.Net.Transport`. The transport is the existing carrier interface the
adapter is written against, not a hook added for the test. It captures the
rendered Upgrade request, derives `Sec-WebSocket-Accept` from that request's own
`Sec-WebSocket-Key`, and scripts two reads: the response head split before its
last byte, then that last byte followed by one complete binary frame. The
scenario binds the frame's payload size to the actual head's size, so the
combined second read is 65,604 bytes while the head's own extent stays below
65,536.

**Scope.** This contract is adapter-boundary evidence for the exported
`WebSocket.connect`/`recv` entrypoint over `LeanIn.Net.Transport`. It is not an
independent public `Channel` route test; the existing WS and WSS contracts
cover the public `Channel` integration end to end.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws6`. It prints one `WS6|<relation>|PASS|…` or `WS6|<relation>|FAIL|…` line per
relation and then `WS6|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the scripted transport could not build its
head and frame.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws6'
```

## WS6 — a head under the cap with a frame suffix is accepted and the frame is delivered

- **Actor:** a caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect` and
  `Nats.Transport.LeanIn.WebSocket.recv`.
- **Boundary:** the exported adapter entrypoint over a test-defined
  `LeanIn.Net.Transport` that records the rendered request, computes the `101`
  accept from the request's own key, and scripts the two reads.
- **Given:** the scripted response head has extent `h < 65,536`; its first read
  returns `head[0:h-1]`; its second read returns `head[h-1:h] ++ frame`, where
  the frame is one unmasked binary frame with a 16-bit extended payload length
  and the sizes satisfy `h + frame.size = 65,604` and
  `1 + frame.size ≤ 65,536`; the request key and the head's accept match.
- **When:** the caller establishes an adapter client with
  `Nats.Transport.LeanIn.WebSocket.connect`.
- **Then:** `connect` returns a client — the head is accepted — and that
  client's first `Nats.Transport.LeanIn.WebSocket.recv` returns exactly the
  frame's payload: the bytes the scripted transport placed after the head,
  unchanged.

**Why:** the Upgrade head's bound applies to the parsed head's own extent, not
to every byte that happened to be buffered with it. A peer may deliver the end
of the head and the start of the first frame in one read; rejecting that read
because the buffer is longer than the head bound refuses a valid Upgrade, and
dropping the remainder would lose the first message. Accounting for the head
extent and retaining the suffix keeps both promises.
