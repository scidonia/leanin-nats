# A cancelled WebSocket receive retains its pong instead of writing it

One contract drives the exported WebSocket adapter,
`Nats.Transport.LeanIn.WebSocket.connect` and
`Nats.Transport.LeanIn.WebSocket.recv?`, over a test-defined
`LeanIn.Net.Transport`. The transport is the existing carrier interface the
adapter is written against, not a hook added for the test. It captures the
rendered Upgrade request, derives `Sec-WebSocket-Accept` from that request's
own `Sec-WebSocket-Key`, and answers the Upgrade head with one Ping frame
followed by one binary message frame. While the scenario's cancelled receive is
in flight the transport deterministically refuses the Pong write the adapter
attempts, before accepting any bytes for it, and it accepts and parses the Pong
the later read resumes.

**Scope.** This contract is adapter-boundary evidence for the exported
`WebSocket.connect`/`recv?` entrypoint over `LeanIn.Net.Transport`. It is not an
independent public `Channel` route test; the existing WS and WSS contracts and
the admission controls cover the public `Channel` read and cancellation
integration.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws12`. It prints one `WS12|<relation>|PASS|…` or `WS12|<relation>|FAIL|…` line
per relation and then `WS12|result|…`, and exits `0` when every relation holds,
`1` when a relation fails, and `2` when the scripted transport could not build
its Upgrade response or parse the resumed Pong.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws12'
```

## WS12 — a receive whose caller stop is ready keeps the pending pong and the next read resumes it

- **Actor:** a caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect` and
  `Nats.Transport.LeanIn.WebSocket.recv?`.
- **Boundary:** the exported adapter over a test-defined
  `LeanIn.Net.Transport` whose Upgrade head is followed by one server Ping
  frame with a fixed payload and one server binary message frame with a fixed
  payload; its write side refuses the Pong write attempted while the cancelled
  receive is in flight, and accepts the Pong the next read resumes.
- **Given:** `connect` returned a client on the scripted `101`, whose accept
  was derived from the caller's own request key; the Ping and binary frames
  arrived after the head and are retained by the adapter; the caller's stop
  handle is already resolved when the first `recv?` begins.
- **When:** the caller invokes `recv?` with that already-resolved stop, and
  afterwards invokes `recv?` again with a stop that does not resolve.
- **Then:** the first receive returns outer `none` — the caller's stop — rather
  than a Pong-write transport failure, and the transport accepted no Pong for
  it; the second receive then writes exactly one Pong whose parsed payload is
  the Ping's own payload, and returns exactly the scripted binary message.

**Why:** a ready stop is the caller's outcome, so it must win before the
adapter synchronously writes a retained Pong. Writing the Pong first turns the
caller's stop into a transport failure the caller cannot act on. Retaining the
pending payload across the stop and resuming that same write on the next read
keeps the Ping answered once — with its exact payload — and keeps the
caller's binary message from being lost to the cancellation.

## WS13 — a receive stopped while its pong send is in flight returns the stop and retains that one send

- **Actor:** a caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect` and
  `Nats.Transport.LeanIn.WebSocket.recv?`.
- **Boundary:** the exported adapter over a test-defined
  `LeanIn.Net.Transport` whose Upgrade head is followed by one server control
  binary message, then one server Ping frame with a fixed payload and one
  server binary message frame with a distinct fixed payload. The transport's
  Pong `sendAll` signals that it has begun and then blocks before accepting any
  Pong bytes; it accepts any later retry immediately once the scenario releases
  it.
- **Given:** `connect` returned a client on the scripted `101`, whose accept
  was derived from the caller's own request key; an ordinary control receive
  has already returned the control message, and its completed handle was read
  by the same `Task.Join.value?` completion detector this scenario uses for the
  stopped read; the adapter has taken the Ping and begun its Pong send, which
  is held before any Pong bytes are accepted.
- **When:** the caller resolves its stop after the transport has signalled that
  the Pong send began, and afterwards invokes `recv?` again with a stop that
  does not resolve.
- **Then:** the test's queue-empty idle observation, taken while the Pong send
  gate is still held, finds the public read handle settled to outer `none` —
  the caller's stop — rather than remaining pending on the in-flight `sendAll`;
  after the observation releases the gate, the caller's later ordinary read
  returns exactly the distinct scripted binary message, and the transport
  accepted exactly one Pong whose parsed payload is the Ping's own payload,
  from exactly one Pong send attempt.

**Why:** LeanIn's carrier has no cancellation token for `sendAll`, so a stop
that arrives after a Pong write has begun must be able to return the caller's
outcome while the layer keeps that one send. Awaiting the send first makes the
caller wait for a write it can no longer use; abandoning or retrying the send
loses or duplicates the Ping's answer. The transport's own bytes and the
layer's retained Pong are therefore observed through the queue-empty idle
callback, with no timer, sleep, scheduler-order assumption or production hook.

Focused runs for this selector, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws13'
```

`ws13` prints one `WS13|<relation>|PASS|…` or `WS13|<relation>|FAIL|…` line per
relation and then `WS13|result|…`, exiting `0` when every relation holds, `1`
when a relation fails, and `2` when the scripted transport could not build its
Upgrade response or parse a Pong.
