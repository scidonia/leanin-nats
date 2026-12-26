# The WebSocket adapter over the pinned `WebSocketLeanin` client

Eight contracts drive the exported `Nats.Transport.LeanIn.WebSocket` adapter —
`connect`, `read?`, `readWith?`, `recv?`, `write`, `sendBinary`, `close` and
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
`ws18`, `ws19`, `ws20`, `ws21`, `ws22`, `ws23`, `ws24` and `ws25`; `ws23`,
`ws24` and `ws25` are focused non-default selectors and stay outside the default
gate selector counts (M3 unchanged). Each prints one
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
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws23'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws24'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws25'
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
- **Why:** the pinned `WebSocketLeanin` v0.31.0 client admits writes through one
  per-connection send mailbox and an ordered serialized write slot; the adapter
  routes every `write`, `sendBinary` and `flush` through that one mailbox and
  holds its write-operation lock across the whole of each operation (enqueue
  plus the `flushMailbox` loop), so a caller's consecutive chunks stay
  contiguous in mailbox sequence order, overlapping flushes never race the
  pinned write slot (a busy `tryAcquireWriteSlot` makes `flushMailbox` return
  `closed := true` on an open session), and every flush is ordered before a
  close. The adapter flushes the mailbox before an offer that would exceed
  either `writeQueue.maxQueuedMessages` or `writeQueue.maxQueuedBytes`,
  tracking unflushed message count and payload bytes and resetting both after
  the flush, and `sendBinary` follows the same chunked enqueue and flush
  protocol at the effective chunk bound (a payload within the bound stays one
  message). The pinned `flushMailbox` write slot serializes wire writes and may
  coalesce frames into one carrier write without merging messages, so each
  caller buffer is emitted as intact masked binary frames exactly once.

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
  The peer answers the Close; the contract asserts no timed close because the
  adapter default leaves its `Config.closeTimeout` at `none` (preserving the
  unbounded wait while exposing the field for callers to configure a bounded
  budget) and adds no local timer beyond the existing close exchange.
- **Why:** pinned `WebSocketLeanin` v0.31.0 still refuses close admission with
  `.busy` while a read is active, so starting a close while a read is parked
  must stop that read and wait for its settlement before writing the Close
  frame; the adapter default leaves `Config.closeTimeout` at `none` while
  exposing the field for callers to configure; close and abort take the adapter
  close lock then its write lock so an in-flight write operation finishes
  before the close fence and overlapping closes stay ordered, and repeated
  closes share the one exchange rather than writing another frame or reporting
  busy.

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

## WS23 — Config knobs drive chunking, fragmentation, outbound bound and bounded queue

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `write`, `sendBinary` and `close`.
- **Boundary:** the exported adapter over a loopback scripted RFC 6455 peer that
  completes the Upgrade, parses every masked client frame into
  `(fin, opcode, payload)` records, answers the client's Close, and settles.
- **Given:** a caller constructs `Nats.Transport.LeanIn.WebSocket.Config` with
  `socketWriteChunkBytes := 16`, `outboundFragmentBytes := 8`,
  `maxOutboundMessageBytes := some 40`, `writeQueue := { maxQueuedMessages := 1 }`
  (other fields default), connects through `WebSocket.connect`, and the peer
  has sent its `101`.
- **When:** the caller calls `write` with a fixed 24-byte buffer, recording the
  returned count; calls `sendBinary` with a 41-byte buffer, capturing the typed
  refusal; calls `sendBinary` with a fixed 8-byte buffer; and calls `close`.
- **Then:** the write returns exactly the 24-byte buffer's length; the peer's
  client frames, in arrival order, are exactly three complete frames with
  `(fin=false, opcode=0x2, payload=buffer[0..8])`,
  `(fin=true, opcode=0x0, payload=buffer[8..16])` and
  `(fin=true, opcode=0x2, payload=buffer[16..24])` — the 16-byte chunk bound
  split the buffer into two `.binary` messages and the 8-byte outbound fragment
  bound split the first message into a non-final binary frame plus a
  continuation, with the second message as the final binary frame — and the
  three payloads in order concatenate to the recorded 24-byte caller buffer (no
  payload byte is merged, reordered or dropped); the 41-byte `sendBinary`
  returns exactly `WebSocketError.messageLimit 40` (non-fatal, before any frame
  for that message); the 8-byte `sendBinary` returns successfully and the peer's
  next client frame after the three chunked frames is one complete binary frame
  whose payload equals the recorded 8-byte buffer exactly (the refusal left the
  session and mailbox usable); the close returns success and the peer parsed
  exactly one Close frame and answered it.
- **Why:** the adapter's Config knobs bound the frames and messages a caller
  writes and the mailbox queue capacity, and an oversized message must be
  refused as a typed non-fatal limit without ending the session or corrupting
  the frame sequence of the messages that follow it. The outbound bound is
  checked before chunking, and `sendBinary` follows the same chunked enqueue
  and flush protocol at the effective chunk bound (`socketWriteChunkBytes`
  capped by a positive `writeQueue.maxQueuedBytes`), flushing before the next
  offer would exceed either `maxQueuedMessages` or `maxQueuedBytes`.

## WS24 — explicit Config.closeTimeout bounds a withholding peer with the typed deadline

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect` and `close`.
- **Boundary:** the exported adapter over a loopback scripted RFC 6455 peer that
  completes the Upgrade, reads and records every masked client frame, never
  answers a Close frame, and settles when the client connection ends. The
  scenario runs on `Runtime.HarnessClock` + `runVirtualOnOwnerLoop`, so the
  close budget is measured on the captured harness clock.
- **Given:** a caller constructs `Config` with
  `closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 5000)` (other fields
  default), connects through `WebSocket.connect`, and records
  `start := HarnessClock.now` immediately before close.
- **When:** the caller invokes `WebSocket.close client`; the virtual driver
  advances idle to the armed close deadline; the peer observes the connection
  end; the caller records `finish := HarnessClock.now` and awaits peer
  settlement.
- **Then:** close returns the typed `WebSocketError.transport .deadline` (not
  success, not `.busy`, not hanging); `finish - start` equals the configured
  5000 ms in the harness clock's nanoseconds (`5_000_000_000`), binding the
  configured budget to the elapsed wait; the peer parsed exactly one client
  frame and it is a Close frame (`clientCloseCount == 1`,
  `clientFrames.size == 1`, opcode `0x8`); the peer recorded no close reply
  (`closeReplySent == false`) and observed the client connection end
  (`clientEnded == true`), proving the adapter released the carrier when the
  budget expired.
- **Why:** a caller-configured close budget must bound a peer that withholds
  its Close answer with the typed transport deadline and release the carrier,
  rather than hanging indefinitely; the adapter default remains `none` and this
  scenario does not assert the default's timing.

## WS25 — default queue byte bound: a 1 MiB+1 write and sendBinary split and flush without parking; a small sendBinary stays one frame

- **Actor:** a package caller of the exported
  `Nats.Transport.LeanIn.WebSocket.connect`, `write`, `sendBinary` and `close`.
- **Boundary:** the exported adapter over a loopback scripted RFC 6455 peer
  (`ChannelPeers.WsAdapterPeer` script `.sendThenAnswerClose #[]`) that
  completes the Upgrade, parses every masked client frame into
  `(fin, opcode, payload)` records, answers the client's Close, and settles.
- **Given:** the caller connects with the adapter default `Config`
  (`writeQueue` default: `maxQueuedMessages = 256`, `maxQueuedBytes = 1048576`;
  `socketWriteChunkBytes` default `writeFrameBytes = 1048576`;
  `outboundFragmentBytes = 0`; `maxOutboundMessageBytes = none`), and the peer
  has sent its `101`. Fixed caller buffers: `large` is exactly **1,048,577
  bytes** (1 MiB + 1) with deterministic bytes (byte `i % 251` for index `i`),
  `small` is exactly **512 bytes** with deterministic bytes.
- **When:** the caller:
  1. calls `write client large`, recording the returned count;
  2. calls `sendBinary client large`, awaiting completion;
  3. calls `sendBinary client small`, awaiting completion;
  4. calls `close`.
- **Then (relations bound to returned values and the peer's parsed frame list):**
  - `large-write-completes`: step 1 returns exactly `1,048,577` (does not park
    or fail);
  - `large-write-frames`: the peer's frames for step 1, in arrival order, are
    exactly two complete FIN-set binary frames (opcode `0x2`) with payloads
    `large[0..1048576]` (1 MiB) and `large[1048576..1048577]` (1 byte), and
    their payload concatenation equals the caller's `large` buffer
    byte-for-byte (distinct messages, ordered, no merge or drop);
  - `large-sendBinary-frames`: the peer's next two frames for step 2 are
    exactly the same two complete binary frames (1 MiB and 1 byte,
    concatenating to `large`), proving `sendBinary` splits at the effective
    chunk bound and flushes across the queue byte bound;
  - `small-sendBinary-single-frame`: step 3 succeeds and the peer's next frame
    is exactly one complete binary frame whose payload equals the recorded
    512-byte `small` buffer (a payload ≤ `maxQueuedBytes` stays one message);
  - `close-succeeds`: step 4 succeeds, the peer parsed exactly one Close frame
    after those five binary frames and answered it (close frame is the sixth
    client frame).
- **Why:** with the default 1 MiB queue byte bound, a write or `sendBinary`
  larger than the bound must split at the effective chunk bound into complete
  ordered binary frames and flush before an offer would exceed either queue
  bound, instead of parking on a full mailbox while holding the write lock; a
  payload within the bound stays one message, and close still follows the
  ordered frame stream with its one answered Close exchange.
