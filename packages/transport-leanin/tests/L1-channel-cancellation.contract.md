# The cancelable channel read

Ten contracts drive `Nats.Transport.LeanIn.Channel`'s public cancelable read
over the four carriers. Four ask a caller's stop to end a pending read, four
ask an expired deadline to end it, and two carry a caller deadline across a real
WebSocket Ping/Pong exchange. Each cancelable read is followed by ordinary
public reads that must reconstruct the bytes the peer went on to send. On the
TCP and TLS routes those reads are bounded by the endpoint's `readSize`, so a
payload one byte longer than the bound arrives as its exact prefix and then its
exact suffix; on the WebSocket routes the next read returns the whole message.

A stop winner is outer `none`; an expired deadline is the route's own typed
`.deadline` — `OperationError.transport .deadline` below a byte carrier and
`OperationError.websocket (.transport .deadline)` above the WebSocket layer.
Every cancelled read must consume no byte, so the following public reads
reconstruct the peer's recorded payload because cancellation only ends the wait
and never consumes input. The plaintext `INFO` a direct-TLS
connect received before the handshake is the caller's first data; the
cancellation scenarios drain it before the cancelable read, so the asserted
payload is the upgraded stream's own application byte.

## Timing

The scenario decides time, not a wall clock. Each scenario runs one
`LeanIn.Runtime.runVirtual` computation on a `Runtime.HarnessClock`: the
controlled peer completes its connection and handshake first, with no timer
armed, and the scenario then arms the caller's cancellation instant at 250
virtual milliseconds and the peer's payload release at 1500 virtual
milliseconds before it starts the public read. `runVirtual` advances the
harness clock only on an idle round, and the carrier's cancelable read
registers its non-consuming readiness wait before it races the stop or the
deadline, so the 250 ms instant cannot fire until the read is pending and the
1500 ms release is strictly later. Nothing sleeps, polls, yields or reads a
wall clock.

The deadline scenarios construct the channel through the test-only
`Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock`, so the
channel's deadline wait runs on the same harness clock as the scenario. That
helper is a test seam and not a package caller surface; production
`Channel.connect` keeps `Runtime.Clock.live`. The stop scenarios use production
`Channel.connect` and pass a caller-owned stop handle.

## Driver

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. It prints one
`LBC<id>|<relation>|PASS|…` or `LBC<id>|<relation>|FAIL|…` line per relation and
then `LBC<id>|result|…`, and exits `0` when every relation holds, `1` when a
relation fails, and `2` when a controlled peer, certificate or child process
could not be set up. A setup failure is never a relation.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc1tcp'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc1tls'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc1ws'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc1wss'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc2tcp'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc2tls'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc2ws'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc2wss'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc4ws'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel lbc4wss'
```

The WebSocket routes use an explicit `readSize` of 512, whose internal
transport-chunk bound is smaller than the message the peer sends: each peer
withholds a deterministic 513-byte binary message, so the response to the next
public `read?` must be one whole message larger than 512 bytes and byte-equal to
the peer's recorded payload. A read that split the message at the internal bound
would return 512 bytes (or a fragment), not the whole payload. The
chunk-bound claim itself remains a source-audit matter; the >512 whole-message
result is the asserted behavior.

The TCP and TLS endpoints use an explicit `readSize` of 3, and their peers
withhold the four-byte ASCII payload `L1B!` (bytes `0x4C 0x31 0x42 0x21`). After
the stop or deadline result, the next public `read?` must return exactly the
peer-recorded three-byte prefix `L1B` and the following public `read?` exactly
its one-byte suffix `!`, and their concatenation must equal that same
peer-recorded payload. Comparing the parsed `ByteArray`s binds the public byte
bound and exact suffix preservation, not merely a payload equal to the bound.

No scenario reaches a network outside loopback: each peer binds an ephemeral
loopback port, the TLS children are pinned local OpenSSL processes presenting a
fixed-validity certificate the channel's `caFile` trusts, and every temporary
directory is removed by the invocation that created it.

## LBC1a — a stop ends a pending plain-TCP read and consumes no byte

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** `Channel.connect` with `Endpoint.tcp "127.0.0.1" <port> 3`
  followed by the public cancelable read against a controlled loopback TCP
  peer.
- **Given:** the peer accepted the connection and withholds the recorded
  four-byte ASCII payload `L1B!` (bytes `0x4C 0x31 0x42 0x21`); the cancelable
  read is pending with no input; the caller's stop is scheduled at 250 virtual
  ms and the peer's release at 1500.
- **When:** the caller resolves the supplied stop at 250 virtual ms.
- **Then:** the public read returns outer `none` at that instant while the
  peer's payload event is still absent; after the release, the next public
  `Channel.read?` returns exactly the peer-recorded three-byte prefix `L1B`,
  the following public `read?` returns exactly its one-byte suffix `!`, and
  their concatenation equals that same four-byte peer record.
- **Why:** a caller that stops a read must not lose the byte that arrives later,
  so the stop is only a cancellation of the wait, never a consumer, and the
  later bytes arrive within the endpoint's `readSize` bound.

## LBC1b — a stop after the direct-TLS preface consumes no application byte

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** `Channel.connect` with `Endpoint.tls "127.0.0.1" <port> config 3`
  followed by the public cancelable read against a trusted loopback TLS peer.
- **Given:** the peer completed the pinned TLS handshake; the caller drained the
  peer's recorded plaintext `INFO` preface through public reads; the peer
  withholds the recorded four-byte ASCII application payload `L1B!` (bytes
  `0x4C 0x31 0x42 0x21`); the caller's stop is scheduled at 250 virtual ms and
  the release at 1500.
- **When:** the caller resolves the supplied stop at 250 virtual ms.
- **Then:** the public read returns outer `none` at that instant while the
  application payload has not been sent; after the release, the next public
  `read?` returns exactly the peer-recorded three-byte prefix `L1B`, the
  following public `read?` returns exactly its one-byte suffix `!`, and their
  concatenation equals that same four-byte peer record.
- **Why:** the direct-TLS preface is the caller's first data, and the
  cancellation must leave the upgraded stream's own bytes for the next read.

## LBC1c — a stop ends a pending plain-WebSocket read and keeps the message whole

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port> "/" 512`
  followed by the public cancelable read against a controlled loopback
  WebSocket peer.
- **Given:** the peer completed the Upgrade; it withholds one deterministic
  513-byte binary message; the caller's stop is scheduled at 250 virtual ms
  and the release at 1500.
- **When:** the caller resolves the supplied stop at 250 virtual ms.
- **Then:** the public read returns outer `none` at that instant while the
  message has not been sent; after the release, the next public `read?` returns
  one whole binary message larger than 512 bytes and equal to the peer's
  recorded message, never a 512-byte fragment.
- **Why:** a WebSocket route delivers one whole message per read, and a
  cancelled read must leave that message for the next one.

## LBC1d — a stop on a verified WebSocket keeps the whole message

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** `Channel.connect` with `Endpoint.wss "127.0.0.1" <port> config
  "/" 512` followed by the public cancelable read against a trusted loopback
  TLS+WebSocket peer.
- **Given:** the peer completed the verified handshake and the Upgrade; it
  withholds one deterministic 513-byte binary message; the caller's stop is
  scheduled at 250 virtual ms and the release at 1500.
- **When:** the caller resolves the supplied stop at 250 virtual ms.
- **Then:** the public read returns outer `none` at that instant while the
  message has not been sent; after the release, the next public `read?` returns
  a whole message larger than 512 bytes equal to the peer's exact recorded
  message.
- **Why:** cancellation must cross the verified session without splitting,
  re-encoding or dropping the message the peer later sends.

## LBC2a — an expired deadline on plain TCP consumes no byte

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a TCP channel followed by the public cancelable read with a
  250 ms deadline against a controlled loopback TCP peer.
- **Given:** the peer accepted the connection and withholds its recorded
  four-byte ASCII payload `L1B!` (bytes `0x4C 0x31 0x42 0x21`) until 1500
  virtual ms; the deadline is 250 virtual ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with `OperationError.transport .deadline` at the
  250 ms instant while the payload has not been sent; after the release, the
  next public `read?` returns exactly the peer-recorded three-byte prefix
  `L1B`, the following public `read?` returns exactly its one-byte suffix `!`,
  and their concatenation equals that same four-byte peer record.
- **Why:** an expired deadline is the carrier's typed failure, and it must not
  consume the byte that arrives after it; the later reads stay within the
  endpoint's `readSize` bound.

## LBC2b — an expired deadline after the direct-TLS preface consumes no application byte

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a direct-TLS channel, its preface drained, followed by the
  public cancelable read with a 250 ms deadline against a trusted loopback TLS
  peer.
- **Given:** the trusted handshake completed and the peer withholds its recorded
  four-byte ASCII application payload `L1B!` (bytes `0x4C 0x31 0x42 0x21`) until
  1500 virtual ms; the deadline is 250 virtual ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with `OperationError.transport .deadline` at the
  250 ms instant while the application payload has not been sent; after the
  release, the next public `read?` returns exactly the peer-recorded three-byte
  prefix `L1B`, the following public `read?` returns exactly its one-byte suffix
  `!`, and their concatenation equals that same four-byte peer record.
- **Why:** the deadline applies to the upgraded stream after the preface is
  drained, and it leaves that stream's bytes for the next read.

## LBC2c — an expired deadline on a plain WebSocket keeps the message whole

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a plain-WebSocket channel with `Endpoint.ws "127.0.0.1" <port>
  "/" 512`, followed by the public cancelable read with a 250 ms deadline
  against a controlled loopback WebSocket peer.
- **Given:** the Upgrade completed and the peer withholds one recorded
  513-byte binary message until 1500 virtual ms; the deadline is 250 virtual
  ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with
  `OperationError.websocket (.transport .deadline)` at the 250 ms instant while
  the message has not been sent; after the release, the next public `read?`
  returns a whole message larger than 512 bytes equal to the peer's recorded
  message.
- **Why:** the WebSocket layer owns the deadline's typed failure, and the
  withheld message must still be delivered whole to the next read.

## LBC2d — an expired deadline on a verified WebSocket keeps the message whole

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a verified-WebSocket channel with `Endpoint.wss "127.0.0.1"
  <port> config "/" 512`, followed by the public cancelable read with a 250 ms
  deadline against a trusted loopback TLS+WebSocket peer.
- **Given:** the verified handshake and Upgrade completed and the peer withholds
  one deterministic 513-byte binary message until 1500 virtual ms; the deadline
  is 250 virtual ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with
  `OperationError.websocket (.transport .deadline)` at the 250 ms instant while
  the message has not been sent; after the release, the next public `read?`
  returns a whole message larger than 512 bytes equal to the peer's recorded
  message.
- **Why:** the deadline propagates through the verified WebSocket layer, and
  the message it left behind arrives whole on the next read.

## LBC4a — a caller deadline crosses a plain-WebSocket Ping/Pong

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a plain-WebSocket channel with `Endpoint.ws "127.0.0.1" <port>
  "/" 512`, followed by the public cancelable read with a 250 ms deadline
  against a controlled loopback WebSocket peer.
- **Given:** the Upgrade completed; the peer sends a recorded Ping payload as
  its first frame, parses the caller's Pong, then withholds one recorded
  513-byte binary message until 1500 virtual ms; the deadline is 250 virtual
  ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with
  `OperationError.websocket (.transport .deadline)` at the 250 ms instant while
  the message has not been sent; during the exchange, before the peer releases
  its payload, the peer parses the matching Pong, its payload equals the Ping
  payload it sent, and the Pong's recorded order precedes the payload's release
  order; after the release, the next public `read?` returns a
  whole message larger than 512 bytes equal to the peer's recorded message.
- **Why:** answering a control frame must not reset or absorb the caller's
  deadline, and the data frame must survive the cancellation.

## LBC4b — a caller deadline crosses a verified-WebSocket Ping/Pong

- **Actor:** a package caller using public `Channel.connect` and
  `Channel.readCancelable?`.
- **Boundary:** a verified-WebSocket channel with `Endpoint.wss "127.0.0.1"
  <port> config "/" 512`, followed by the public cancelable read with a 250 ms
  deadline against a trusted loopback TLS+WebSocket peer.
- **Given:** the verified handshake and Upgrade completed; the peer sends a
  recorded Ping payload as its first frame, parses the caller's Pong, then
  withholds one deterministic 513-byte binary message until 1500 virtual ms;
  the deadline is 250 virtual ms.
- **When:** the caller starts the public read with the 250 ms deadline.
- **Then:** the read fails with
  `OperationError.websocket (.transport .deadline)` at the 250 ms instant while
  the message has not been sent; during the exchange, before the peer releases
  its payload, the peer parses the matching Pong, its payload equals the Ping
  payload it sent, and the Pong's recorded order precedes the payload's release
  order; after the release, the next public `read?` returns a
  whole message larger than 512 bytes equal to the peer's recorded message.
- **Why:** the deadline and the Pong write share one retained layer state, so a
  verified session must answer the Ping and still leave the message for the
  next read.
