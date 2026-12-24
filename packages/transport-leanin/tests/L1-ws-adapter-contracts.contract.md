# The WebSocket adapter over the pinned `WebSocketLeanin` client

Five contracts drive the exported `Nats.Transport.LeanIn.WebSocket` adapter —
`connect`, `read?`, `readWith?`, `recv?`, `write`, `close` and
`peerCloseInfo?` — over real loopback TCP with a scripted RFC 6455 peer. The
adapter builds one connection through the pinned `WebSocketLeanin.Client`; the
peer performs the Upgrade handshake, sends deterministic server frames and
parses every masked client frame into `(fin, opcode, payload)` records. No
contract injects a `LeanIn.Net.Transport`, reaches a network outside loopback,
or depends on a real clock for ordering.

**Upstream boundary.** RFC 6455 handshake validation, frame encoding and
decoding, message reassembly and UTF-8 checks, ping/pong, and the Socket-view
guarantees belong to sc-http-lean at the pinned revision through
`Http/WebSocket/*`, `packages/websocket-leanin/check/*` and
`tests/websocket/*`. These contracts keep only the adapter's NATS-visible
outcomes: close-code 1008 and reason surfacing, sticky peer-close end of stream,
write serialization, the ordered stop-park-read-close sequence, text-frame
refusal on the binary route, and the public `ConnectError`/`WebSocketError`
mapping.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selectors are
`ws18`, `ws19`, `ws20`, `ws21` and `ws22`. Each prints one
`WS<n>|<relation>|PASS|…` or `WS<n>|<relation>|FAIL|…` line per relation and
then `WS<n>|result|…`, and exits `0` when every relation holds, `1` when a
relation fails, and `2` when the peer or the scenario environment could not
reach the observations.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws18'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws19'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws20'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws21'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws22'
```

## WS18 — a peer Close 1008 surfaces its code and reason after sticky view end

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `read?` and `peerCloseInfo?`.
- **Boundary:** the exported adapter over a loopback WebSocket peer that accepts
  the Upgrade, sends one binary message, and then sends a server Close frame
  carrying code `1008` and the fixed reason `L1/WS18/policy`.
- **Given:** `connect` returned a client; the peer recorded the exact binary
  payload and close code/reason it sent.
- **When:** the caller invokes `read?` twice, then reads `peerCloseInfo?`, then
  invokes `read?` again.
- **Then:** the first `read?` returns the peer's binary message bytes; the
  second `read?` returns `none` (the observed peer Close is ordinary end of
  stream); `peerCloseInfo?` returns `some info` whose `info.code` equals
  `some 1008` and the peer's sent code, and whose `info.reason` equals the
  peer's sent reason; the later `read?` also returns `none` (sticky end).
- **Why:** a peer's close status is the peer's statement of why the stream
  ended, and a caller must see the validated code and reason after the view
  reports end of stream while later reads stay ended rather than resuming.

## WS19 — concurrent adapter writes all complete as intact binary frames

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `write` and `close`.
- **Boundary:** the exported adapter over a loopback WebSocket peer that accepts
  the Upgrade and parses every masked client frame into `(fin, opcode, payload)`
  records.
- **Given:** `connect` returned a client; four distinct caller buffers; all
  four write tasks are spawned and reporting ready at a shared start barrier.
- **When:** the caller releases the barrier so all four `write` calls proceed
  concurrently on the one client, awaits their results, then closes the client;
  the peer records every frame until the Close arrives and answers it.
- **Then:** every write completes successfully and reports its own buffer's
  length; the peer's parsed binary frames number exactly four, all FIN-set
  binary frames, carry a total payload equal to the sum of the four buffers,
  and each caller buffer appears in exactly one parsed frame's payload.
- **Why:** the pinned `WebSocketLeanin` v0.27.0 client admits writes through an
  ordered serialized write slot, and the adapter additionally serializes every
  adapter write and close on one mutex so each caller buffer is emitted as
  intact masked binary frames exactly once.

## WS20 — a stopped parked read settles before one ordered close and close is idempotent

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `readWith?` and `close`.
- **Boundary:** the exported adapter over a loopback WebSocket peer that accepts
  the Upgrade and withholds all server frames until the caller sends its Close,
  then answers that Close and records every client frame.
- **Given:** `connect` returned a client; a cancelable view read is started and
  has parked on the peer's silence; the peer has sent no bytes.
- **When:** the caller resolves the read's stop, calls `close` once, settles the
  read, and calls `close` a second time; the peer answers the Close and observes
  the connection end.
- **Then:** the read settles as the caller's stop (outer `none`) with no data
  delivered; the first `close` completes successfully, never `.busy`; the
  second `close` also completes successfully; the peer parsed exactly one client
  Close frame, sent one close reply, and saw exactly one client frame in total.
  The peer answers the Close; the contract asserts no close timeout because the
  adapter leaves the pinned `WebSocketLeanin.Config.closeTimeout` at its default
  `none` and adds no local timer beyond the existing close exchange.
- **Why:** starting a close while a read is parked must stop that read and wait
  for its settlement before writing the Close frame, and repeated closes must
  share the one exchange rather than writing another frame or reporting busy.

## WS21 — text frames on the binary route are non-fatal protocol refusals

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `recv?` and `read?`.
- **Boundary:** the exported adapter over a loopback WebSocket peer that sends
  a text frame followed by a binary message, then another text frame followed by
  a second binary message, and answers the caller's Close.
- **Given:** `connect` returned a client; the peer recorded the exact binary
  payloads it sent.
- **When:** the caller invokes `recv?` (message route), then `recv?` again, then
  `read?` (view route), then `read?` again, and closes.
- **Then:** each read of a text frame fails as `WebSocketError.protocol` and
  delivers no bytes; each following binary read returns exactly the peer's next
  recorded binary payload; the connection stays usable across the first
  refusal on both surfaces.
- **Why:** NATS carries a binary byte stream, so a text frame must be refused
  at the adapter boundary rather than parsed as a NATS message, while a single
  refusal must not end the session.

## WS22 — public connect and WebSocket errors keep their typed constructors

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `read?`, `readWith?`, `recv?` and
  `close`, and of the public `ConnectError` and `WebSocketError` types.
- **Boundary:** the exported adapter against a closed loopback port, a loopback
  peer that rejects the Upgrade with HTTP `400`, a loopback TLS peer presenting
  an untrusted certificate, loopback peers that announce an oversize binary
  frame or a 65537-fragment message, and a loopback peer that withholds frames
  while a read is parked.
- **Given:** the refused port is retired before the run; the test certificates
  are generated with a fixed validity window under the pinned `openssl`; every
  peer binds only loopback.
- **When:** the caller connects to each refused endpoint, reads from each
  scripted peer, and makes a second concurrent read while the first is parked
  on the withholding peer; the untrusted certificate is verified against the
  trusted test certificate rather than accepted.
- **Then:** the refused TCP connect is `ConnectError.connect`; the rejected
  Upgrade is `ConnectError.websocket (.protocol _)` with the peer recording the
  request and its `400`; the untrusted chain is
  `ConnectError.tls (.connect "the server's certificate chain did not verify")`;
  the oversize announcement is `WebSocketError.messageLimit 8388608` bound to
  the peer's announced length; the 65537-fragment message is
  `WebSocketError.fragmentLimit 65536` bound to the peer's fragment count; the
  second concurrent read is `WebSocketError.busy` while the first read settles
  as the caller's stop and the peer answers the close. `.releaseFailure` is the
  mapping of upstream `cleanupFailed`; the loopback carrier releases
  successfully, so no failure is manufactured to produce it.
- **Why:** callers distinguish establishment stages, message bounds and receive
  admission through the public error constructors; a mapping that collapses
  the causes would make those failures indistinguishable without parsing text.
