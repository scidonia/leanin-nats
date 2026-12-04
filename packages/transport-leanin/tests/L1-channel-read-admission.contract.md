# The read-admission channel contracts

Four contracts drive `Nats.Transport.LeanIn.Channel`'s public read admission on
the four carriers. Each selector runs its scenario on TCP, TLS, WS and WSS;
`L1C2` exercises both the stop and the deadline variant on every route, eight
route/mode cases in all. The actor is a channel
client established with the test-only
`Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock` seam against a
controlled loopback peer, so the deadline instants run on the harness clock; the
caller then invokes only the production public `Channel.read?`,
`Channel.readCancelable?` and `Channel.write` operations. Production
`Channel.connect` is not called in these scenarios, and no scenario calls a
private admission helper or a carrier read.

The contracts cover the refusal a second overlapping public read receives, the
first reader's exact peer bytes, a sequential control over two distinct peer
records, admission recovery after a caller's stop and a finite deadline, and
admission release after a successful read, end of stream and an operation error.
The route-typed refusal is `OperationError.transport .busy` on TCP and TLS and
`OperationError.websocket .busy` on WS and WSS.

## Failure shape and timing

The driver prints one `<TAG>|<relation>|PASS|…` or `<TAG>|<relation>|FAIL|…` line
per relation and then `<TAG>|result|…`. It exits `0` when every relation holds,
`1` when a relation fails, and `2` when a peer, certificate or child process
could not be set up, or when a scenario does not finish within its setup bound.
A setup failure is never a relation.

Stop and deadline instants are scheduled on `Runtime.HarnessClock`: the peer's
payload release is at 1500 virtual ms and the caller's cancellation at 250. The
scenario establishes the channel first with no timer armed, arms the
cancellation and the later release, then starts the public read. Nothing sleeps,
polls or reads a wall clock for an observation.

Setup bounds only are real-time: each selector body has a 120 s
`Runtime.Clock.live` backstop, and the operation, peer-settle and close waits
have 30 s live bounds. Expiry returns through the peer/child cleanup and is a
setup failure, never a relation. This keeps a missing peer event from hanging
the process and leaving a child or writer behind.

## Driver

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. Focused runs, from
the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel l1c1'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel l1c2'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel l1c3'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel l1c4'
```

A TCP/TLS relation collects successive public-read bytes until the peer-recorded
payload length is reached and compares the concatenation with that record; it
does not assume one public read equals one carrier send. A WS/WSS relation binds
one complete binary message to a peer record. Direct TLS drains and binds the
recorded plaintext `INFO` preface through public reads before the application
read.

No scenario reaches a network outside loopback. Each peer binds an ephemeral
loopback port. TLS and WSS use the pinned local OpenSSL 3.5.9 `s_server` child
with a fixed-validity certificate; every temporary directory and child is
removed or killed by the invocation that created it.

## C1a — L1C1 — overlapping reads refuse, the first reader keeps the peer bytes, and the sequential control is distinct

- **Actor:** a channel client established with the test-only
  `Channel.Testing.connectWithHarnessClock` seam and using public
  `Channel.read?`.
- **Boundary:** a controlled loopback route; the direct-TLS channel's preface is
  drained first.
- **Given:** the peer withholds payload A behind a release cell; the caller
  starts one public read and reaches a gate proving it is pending.
- **When:** the caller makes a second public `read?`.
- **Then:** the second result is exactly `OperationError.transport .busy` on
  TCP/TLS or `OperationError.websocket .busy` on WS/WSS while the peer has
  recorded no payload; the second read is not the first reader. After the peer
  releases A, the first reader's collected bytes equal the peer's exact A. The
  peer then releases distinct B and C through separate gates; the public reads
  for B and for C equal their peer records, and B differs from C. The read after
  the successful first read is admitted.
- **Why:** one public read owns the carrier at a time, and the refusal must not
  steal, duplicate or reorder the bytes the first reader owns.

## C1b — L1C2 — a stop or a finite deadline releases the admission and the later read recovers the bytes

- **Actor:** a channel client established with the test-only
  `Channel.Testing.connectWithHarnessClock` seam and using public
  `Channel.readCancelable?` and `Channel.read?`.
- **Boundary:** each route; the direct-TLS preface is drained first.
- **Given:** the peer withholds its payload behind a release at 1500 virtual ms.
  The caller arms a stop at 250 virtual ms (or passes a 250 ms deadline) and
  starts the public cancelable read. While it is pending, the caller makes a
  second public `read?`.
- **When:** the caller's stop resolves (or the deadline expires), and the peer
  later releases its payload.
- **Then:** the overlapping read returns that route's exact `.busy`; the
  cancelable read returns outer `none` for a stop, or
  `OperationError.transport .deadline` on TCP/TLS and
  `OperationError.websocket (.transport .deadline)` on WS/WSS for a deadline.
  The return instant is 250 virtual ms and the peer's payload event is still
  absent. After the carrier read settles, a later public read recovers the
  peer-recorded payload exactly: the bounded three-byte prefix and one-byte
  suffix on TCP/TLS, and one whole message on WS/WSS.
- **Why:** a cancelled wait consumes nothing, and the guard must become free
  again for the bytes the cancellation left behind.

## C1c — L1C3 — an end of stream releases the admission

- **Actor:** a channel client established with the test-only
  `Channel.Testing.connectWithHarnessClock` seam and using public
  `Channel.read?` and (direct TLS) `Channel.write`.
- **Boundary:** each route; the direct-TLS preface is drained first.
- **Given:** the peer withholds its terminal event; the caller starts a public
  read and reaches a gate proving it is pending.
- **When:** the caller makes a second public `read?`, then the peer ends the
  stream cleanly: TCP write-side shutdown, a WebSocket close frame, or, on
  direct TLS, the caller's public HTTP request releases the pinned
  `openssl s_server -www` response and its `close_notify`.
- **Then:** the overlapping read returns that route's exact `.busy`. On TCP the
  admitted read returns `none`. On WS/WSS the admitted read returns `none`. On
  direct TLS the admitted read returns the HTTP response (non-empty, collected
  through public reads, and bound to the peer's recorded handshake and terminal
  trace event), and a later public read returns `none` after `close_notify`.
  After that end of stream, another public read is not `.busy`: TCP returns
  `none`, while WS/WSS report the WebSocket layer's terminal
  `OperationError.websocket (.transport .closed)`; direct TLS records its
  actual terminal result.
- **Why:** an end of stream is a terminal read result, and the guard must not
  stay held after it.

## C1d — L1C4 — a controlled operation error releases the admission

- **Actor:** a channel client established with the test-only
  `Channel.Testing.connectWithHarnessClock` seam and using public
  `Channel.read?`, `Channel.write` (TCP reset setup) and, on TCP/TLS,
  `Channel.readCancelable?` with an already-resolved stop for the post-error
  admission read.
- **Boundary:** each route; the direct-TLS preface is drained first.
- **Given:** the caller starts a public read and reaches a gate proving it is
  pending; the peer's terminal action is withheld.
- **When:** the caller makes a second public `read?`, then the peer produces a
  controlled read failure: TCP closes with a bounded unread remainder (the
  caller's public 1 MiB write is joined) so the socket resets; direct TLS
  truncates without `close_notify`; WS/WSS send a text frame, then a distinct
  binary message.
- **Then:** the overlapping read returns that route's exact `.busy`; the
  admitted read fails with `OperationError.transport .io` on TCP (observed
  `ECONNRESET`) and on TLS truncation, and
  `OperationError.websocket .protocol` on WS/WSS. The next public read is not
  `.busy`: on TCP/TLS it is the admitted `readCancelable?` whose stop is
  already resolved, and on WS/WSS that `read?` returns the peer's exact
  post-error binary message.
- **Why:** an operation error is another terminal read result, and the guard
  must be free for the next read, including the bytes a WebSocket peer sent
  after its text frame.
