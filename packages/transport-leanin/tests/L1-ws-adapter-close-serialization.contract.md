# A closing WebSocket session fences overlapping closes, receives and writes

Three contracts drive the exported WebSocket adapter,
`Nats.Transport.LeanIn.WebSocket.connect`, `Nats.Transport.LeanIn.WebSocket.close`,
`Nats.Transport.LeanIn.WebSocket.recv?` and
`Nats.Transport.LeanIn.WebSocket.sendBinary`, over a test-defined
`LeanIn.Net.Transport`. The transport is the existing carrier interface the
adapter is written against, not a hook added for the test. Each scripted
transport captures the rendered Upgrade request, derives
`Sec-WebSocket-Accept` from that request's own `Sec-WebSocket-Key`, and holds
the first close's peer wait on a gate. The caller's overlapping operation runs
while that gate is held; the scenario then answers the close and reads what the
transport recorded. The overlap is therefore ordered by the fixture, not by
which scheduled task happens to run first.

**Scope.** These contracts are adapter-boundary evidence for the exported
`WebSocket` entrypoints over `LeanIn.Net.Transport`. They are not independent
public `Channel` route tests; the existing WS, WSS and `can5` contracts cover
the public `Channel` close integration.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selectors are
`ws9`, `ws10` and `ws11`. Each prints one `WS<n>|<relation>|PASS|…` or
`WS<n>|<relation>|FAIL|…` line per relation and then `WS<n>|result|…`, and
exits `0` when every relation holds, `1` when a relation fails, and `2` when
the scripted transport could not establish the session or scripted its
frames.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws9'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws10'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws11'
```

## WS9 — overlapping closes settle from one close exchange

- **Actor:** a caller of the exported `Nats.Transport.LeanIn.WebSocket.connect`
  and `Nats.Transport.LeanIn.WebSocket.close`.
- **Boundary:** the exported adapter over a test-defined `LeanIn.Net.Transport`
  that accepts the caller's own Upgrade request, records every client frame the
  adapter writes after the Upgrade, counts the peer waits the adapter issues,
  and exposes a gate when the first close's peer wait begins. Its peer answer is
  a single Close frame, claimed by the first receive that leaves the gate; any
  further receive reaches the end of the stream.
- **Given:** `connect` returned a client on the scripted `101`; the caller has
  already invoked `close` once and that call has written its Close frame and is
  waiting inside the adapter for the peer's answer, which the gate reports.
- **When:** the caller invokes `close` a second time while the first invocation
  is still waiting, and the scenario then releases the gate with that one peer
  Close frame.
- **Ordering:** one executor worker runs the scenario, and a completion probe
  spawned ahead of the second invocation reports the second start only after the
  second `close` has executed its first step and suspended. The pending read
  below therefore follows the second invocation's own suspension, not which
  scheduled task happens to run first, and nothing is ordered by elapsed time.
- **Then:** while the first close's peer answer is withheld, the second
  invocation's result is still pending: a positive control in the same run — a
  spawned computation awaited to completion — is reported settled by the same
  completion detector that reports the second invocation's handle as not
  settled. After that one peer answer is released, both invocations settle
  successfully with the same result, the scripted transport recorded exactly one
  client Close frame, and it served exactly one peer wait. The second invocation
  therefore neither writes another Close frame nor awaits a peer answer of its
  own, and this contract assigns no completion order between the two callers.

**Why:** a second close that writes another Close frame breaks the close
handshake the peer is already parsing, and a caller that overlaps two closes has
no way to tell which of them owns the exchange. Joining the first call's
in-flight result makes the second close share that outcome instead of running a
second exchange of its own.

## WS10 — a receive during close is refused and consumes no scripted message

- **Actor:** a caller of the exported `Nats.Transport.LeanIn.WebSocket.connect`,
  `Nats.Transport.LeanIn.WebSocket.close` and
  `Nats.Transport.LeanIn.WebSocket.recv?`.
- **Boundary:** the same scripted `LeanIn.Net.Transport`, whose cancelable read
  returns one positive-control binary frame, then a distinct scripted binary
  frame, and holds the first close's peer wait. The positive control runs in
  this same invocation, so the returned-message detector is shown to work
  before the absent message is asserted.
- **Given:** `connect` returned a client; an ordinary `recv?` before close
  returned exactly the positive-control frame's payload; the caller invoked
  `close`, which has written its Close frame and is waiting for the peer's
  answer, reported by the transport's gate; the distinct scripted binary frame
  is still pending.
- **When:** the caller invokes `recv?` again while the close wait is held.
- **Then:** that receive fails as `WebSocketError.transport .closed`, and the
  scripted transport delivered no second application chunk: the distinct
  scripted binary message remains unconsumed. The scenario then answers the
  close so the held invocation settles.

**Why:** a receive admitted after the session has begun closing consumes a
message the caller can no longer use and reports success for a session that is
already gone. The typed closed cause is the same one a read of a closed
transport reports, so the caller can distinguish it from a protocol refusal or
a caller stop.

## WS11 — an application write during close is refused and adds no binary frame

- **Actor:** a caller of the exported `Nats.Transport.LeanIn.WebSocket.connect`,
  `Nats.Transport.LeanIn.WebSocket.close` and
  `Nats.Transport.LeanIn.WebSocket.sendBinary`.
- **Boundary:** the same scripted `LeanIn.Net.Transport`, which parses every
  client frame the adapter writes, binds the pre-close control frame's parsed
  payload to the caller's own input, and holds the first close's peer wait. The
  control write runs in this same invocation, so the parsed-frame detector is
  shown to work before the absent frame is asserted.
- **Given:** `connect` returned a client; a `sendBinary` before close
  completed, and the transport parsed exactly one binary frame from it whose
  payload is the caller's input; the caller invoked `close`, which has written
  its Close frame and is waiting for the peer's answer, reported by the
  transport's gate.
- **When:** the caller invokes `sendBinary` again while the close wait is held.
- **Then:** that write fails as `WebSocketError.transport .closed`, and the
  transport recorded no second binary frame: the only binary frame it parsed
  is the control frame bound to the caller's first input. The scenario then
  answers the close so the held invocation settles.

**Why:** an application frame written after the close frame is interleaved into
a stream the peer is closing, and a caller that receives success for it cannot
tell that its bytes were never part of a live session. The closed cause is the
same typed transport refusal a write after an ended session reports.
