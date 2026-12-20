# The public LeanIn client's typed establishment, transport and terminal failures

These contracts drive the public client through controlled loopback peers and
temporary certificates, and they observe only public results: the value
`Connection.startOn e config` returns, the value `Client.publish` returns, the value
`Connection.waitClosedDetailed` returns, and the public close/drain outcomes. A
refused TCP connection must stay a `.connect`; an established read or write that
fails must stay a `.transport (.transport (.io _))`; a direct-TLS establishment
failure must stay `.tls`; a malformed server frame must end as `.protocol` with
the decoder's own reason; and a refused publish command must produce its typed
refusal without a wire effect. The terminal result is one latched value that
every concurrent waiter and every later call reads. `Connection.waitClosedDetailed`
replays the immutable first terminal cause; a close or drain that initiates
finalization returns its own typed cleanup outcome; a later public
`Connection.close` replays the stored cleanup error. Other public commands invoked
after the terminal result keep the client layer's typed `Phase.closed` refusal
and write no bytes.

Every peer is a loopback listener in `NatsTransportLeanInTest.ClientPeers` that
serves only this process and records an ordered event log at the site each event
was learned. The direct-TLS peers relay their accepted socket to the pinned
`openssl s_server` child; the truncation peer keeps the accepted front socket
and closes it without a TLS `close_notify`. No scenario reaches a network
outside loopback, and no peer, certificate or child outlives the invocation that
created it.

A start-error case uses the same loopback idiom: the TCP peer serves one healthy
start and close on its first connection and one natural startup failure on its
second, while the direct-TLS peer's first connection is the healthy control and
its second half-closes the raw front write side after the startup `PING`. Each
natural start-error peer records the client's end with the same `EOF observed`
entry for the control and the failed start. The post-open setup case instead
releases a channel that never read its greeting, so its failing connection ends
in a typed `ECONNRESET` read error rather than the control's EOF. The post-open
setup case uses the test-only
`NATS_LEANIN_CLIENT_START_TEST_MODE=fail-after-channel-open` seam, unset in every
ordinary run and cleared before the driver returns; it injects the fixed
`.protocol` failure after `Channel.connect` returned and before `Hooks.new`.
Only `Runtime.Conn.recv = .ok none` emits an `EOF observed` marker. A
`Runtime.Conn.recv` `.error` is recorded distinctly as a read error and
propagated; it is never EOF. It satisfies no release relation except the C15
post-open reset relation, which explicitly names the failing connection's
`ECONNRESET` read error as the release observation and never labels it EOF;
every other unexpected read error is a setup failure.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `errors` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|errors` or
`CLIENT|result|FAIL|errors`. It exits `0` when every relation holds, `1` when a
relation fails, and `2` when the run could not reach its observations — a
missing peer event, a certificate or `openssl` child that could not be created,
or a required fixture marker that never arrived.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client errors'
```

The transport peers stop reading while the caller's publish is still on the
wire. The kernel's receive buffer therefore still holds unread bytes when the
peer calls `Runtime.Io.closeWait` on the accepted connection, without a
`Runtime.Conn.shutdown` and without the `Conn.serve` wrapper; that is what makes
the connection end in a reset the client observes as an established transport
I/O failure. A missing positive unread remainder, a publish that completes
before the peer can reset, or a failed close is a fixture failure and never a
behavior observation.

## C15 — transport failures retain their typed layer

- **Actor:** an application caller that observes public `Connection.startOn e config` at a
  refused endpoint, public `Connection.startOn e config` on a healthy control endpoint, a
  public `Client.publish`, and the public terminal result from
  `Connection.waitClosedDetailed`.
- **Boundary:** the public client operations against loopback peers: a
  reserved-then-closed TCP port, a controlled plaintext peer, a reset peer that
  stops reading mid-publish, and a direct-TLS peer that retains its accepted
  front socket.
- **Given (connect refusal):** one OS-selected loopback port is bound and then
  released by closing its listener, and a separate controlled plaintext peer is
  listening in the same run.
- **When (connect refusal):** the caller starts at the refused port, then starts
  at the healthy peer.
- **Then (connect refusal):** the refused start returns
  `ConnectionError.connect (.connect _)` and the healthy start succeeds
  (`c15-connect-refusal`, with the healthy start as the same-run control
  `c15-connect-control`).
- **Given (read reset):** the controlled peer has parsed the caller's handshake
  and a positive control PUB. The caller sends a 1 MiB PUB, larger than the
  pinned `MAX_BUF` of 262144 bytes.
- **When (read reset):** the peer reads the PUB header and a bounded 4 KiB
  prefix, records the positive declared remainder it left unread, waits for the
  public publish to succeed, then calls `Runtime.Io.closeWait` on the accepted
  connection without a shutdown.
- **Then (read reset):** `Connection.waitClosedDetailed` returns
  `.some (.transport (.transport (.io _)))` (`c15-read-reset`).
- **Given (write reset):** the peer's greeting announces
  `max_payload` 33554432. The caller sends a bounded 16 MiB PUB, larger than
  `MAX_BUF`.
- **When (write reset):** the peer reads the header and a bounded 4 KiB prefix,
  records its positive unread remainder, and the run observes the public publish
  task still pending before releasing the peer's `Runtime.Io.closeWait`; the
  peer sends no shutdown and no `Conn.serve` wrapper.
- **Then (write reset):** the public publish returns
  `ConnectionError.transport (.transport (.io _))` (`c15-write-reset`).
- **Given (TLS truncation):** a direct-TLS peer completes the plaintext
  `INFO` preface, relays the socket to the pinned child, answers the handshake,
  and retains the accepted front socket.
- **When (TLS truncation):** only after public `Connection.startOn e config` succeeded, the peer
  closes the front socket with `Runtime.Io.closeWait` and no TLS
  `close_notify`.
- **Then (TLS truncation):** `Connection.waitClosedDetailed` returns
  `.some (.transport (.transport (.io _)))` (`c15-tls-truncation`).
- **Given (post-open setup failure):** a fresh controlled plaintext peer has
  served one healthy start and close on its first connection, recording the
  control's `.ok none` `EOF observed`; the test-only post-open seam is armed
  only around the failing start.
- **When (post-open setup failure):** the caller starts against that peer while
  the seam injects its fixed failure after the channel opened; the failing
  connection never reads the peer's greeting.
- **Then (post-open setup failure):** the start returns
  `.error (.protocol "test-injected post-open start failure")`
  (`c15-start-post-open-error-preserved`); after `accepted 2`, the peer's read
  on that second connection observes the connection release, either as the
  typed `ECONNRESET` read error (an abortive close) or as the graceful
  `EOF observed` end (`c15-start-post-open-channel-released`). The exact close
  semantics are the runtime's, not the client contract's, so both are
  accepted. The connection-1 `.ok none` EOF is the affirmative control for the
  same peer. A missing `accepted 2`, a missing control EOF, or any other read
  error on the second connection is a setup failure, never a red.
- **Given (TCP greeting end):** the peer accepts the failing connection, sends
  no `INFO`, half-closes its write side, and keeps its own read armed.
- **When (TCP greeting end):** the caller starts against that connection.
- **Then (TCP greeting end):** the start returns `.error .peerClosed`
  (`c15-start-tcp-greeting-error-preserved`); after the healthy control's
  `EOF observed`, the same detector fires again for the failed start
  (`c15-start-tcp-greeting-channel-released`).
- **Given (TCP handshake PONG end):** the peer sends `INFO`, parses the
  caller's `CONNECT` and startup `PING`, then half-closes its write side without
  answering the `PING` while continuing to read.
- **When (TCP handshake PONG end):** the caller starts against that connection.
- **Then (TCP handshake PONG end):** the start returns `.error .peerClosed`
  (`c15-start-tcp-pong-error-preserved`); the peer's parsed `PING` and
  `FIN completed` precede a second `EOF observed` for the failed start's release
  (`c15-start-tcp-pong-channel-released`).
- **Given (TLS handshake PONG end):** a header announces the trusted
  certificate; the direct-TLS peer completes the plaintext `INFO` preface, relays
  the socket to the pinned child, and parses the decrypted `CONNECT` and startup
  `PING`.
- **When (TLS handshake PONG end):** the peer half-closes the raw TCP write side
  without a TLS `close_notify` while keeping its own read armed, and the caller
  starts against that connection.
- **Then (TLS handshake PONG end):** the start returns
  `.error (.transport (.transport (.io _)))`
  (`c15-start-tls-pong-error-preserved`); after `TLS complete`, the parsed
  `PING` and `FIN completed`, the same `EOF observed` detector fires again for
  the failed start's release (`c15-start-tls-pong-channel-released`).

**Why (start release):** once `Channel.connect` returns, the channel belongs to
`Connection.startOn e config` until a public connection is handed back. A greeting end, a handshake
`PONG` end, a truncated TLS handshake and a setup failure all leave the socket
open unless every post-open error path releases it, and the peer's own read is
where that release is observed. The natural start-error cases bind the typed
error and the peer's second `EOF observed`; the post-open case binds the typed
error and the peer's second connection's `ECONNRESET` read error, because that
connection's greeting was never read before the release. Making the missing
second end an observable event rather than a socket the process later reclaims
is what proves the release happened.

**Why:** a connection that never existed, an established stream that failed, and
a TLS stream that was truncated have different repairs. Folding them into one
result loses the layer that failed; the reset cases additionally prove that the
typed `.io` comes from an established carrier, because the same peer completed
the handshake and the publish that preceded the reset.

## C16 — TLS establishment refusal remains a TLS error

- **Actor:** an application caller that invokes public `Connection.startOn e config` on the
  same direct-TLS endpoint twice, once trusting the peer's certificate and once
  trusting an unrelated self-signed certificate, and once on a plain TCP
  endpoint in the same run.
- **Boundary:** public `Connection.startOn e config` against one loopback endpoint served by
  sequential controlled listener passes: a direct-TLS peer for the trusted and
  untrusted TLS starts (the same host and port for both) and a plain TCP peer
  for the raw-detector control. Both record any plaintext `CONNECT` on their raw
  byte stream through the same detector, and the TLS peer records each accepted
  connection and its decrypted NATS command stream.
- **Given:** two fresh self-signed certificates are generated. The TLS peer
  presents certificate A. The passes are sequential because the pinned shim
  admits one listener at a time, and each pass rebinds the same loopback host
  and port after the previous listener is retired: first the trusted TLS pass,
  which configures A as its CA, completes its start and handshake, and logs the
  decrypted `CONNECT`; then the plain TCP peer answers the NATS handshake in
  its own pass; then a fresh TLS listener on the same host and port presents A
  for the untrusted pass.
- **When:** the trusted TLS start runs first; the caller then starts at the
  plain TCP peer on the same port; finally the caller starts at the TLS peer on
  that same endpoint with unrelated certificate B as its CA. The TLS peer
  accepts the connection and sends its valid plaintext `INFO`; the TLS
  handshake then fails verification.
- **Then:** the trusted TLS control succeeded and its decrypted `CONNECT` was
  parsed (`c16-trusted-control`); the plain TCP control's start succeeds and the
  shared raw-byte detector records its plaintext `CONNECT`
  (`c16-tcp-raw-connect-control`), which is the affirmative control for the
  same detector; the untrusted TLS start returns
  `ConnectionError.tls (.connect _)` (`c16-tls-establishment-error`); the untrusted
  connection's peer log records the plaintext `INFO` (`c16-plaintext-info`); no
  parsed NATS `CONNECT` (`c16-no-parsed-connect`) and no raw plaintext `CONNECT`
  (`c16-no-plaintext-connect`) appear for it; and the untrusted pass's TLS peer
  accepted exactly one connection for that attempt, with no second accept for a
  plaintext retry (`c16-no-extra-accept`).

**Why:** a verified TLS peer that fails certificate verification is not the
same failure as a bare TCP refusal, and a client that retried in plaintext would
expose the handshake it just refused. The absence of a raw plaintext `CONNECT`
is only meaningful when the same detector sees one on a path that is supposed
to carry it, so the plain TCP control is the affirmative witness; the peer's
accept count and its decrypted command parser supply the other active
detectors.

## C17 — malformed NATS input is a typed protocol terminal

- **Actor:** an application caller that waits on public
  `Connection.waitClosedDetailed` after public `Connection.startOn e config` succeeded.
- **Boundary:** public `Connection.startOn e config` and `Connection.waitClosedDetailed` against a
  controlled loopback peer that completes `INFO`/`CONNECT`/`PING`/`PONG` and
  then sends `BOGUS\r\n`.
- **Given:** the public start returned the established client; the peer has
  answered the handshake and is reading the caller's commands.
- **When:** the peer sends the malformed frame; the caller waits boundedly for
  the detailed terminal result.
- **Then:** within 5000 ms the result is `.some (.protocol reason)` where
  `reason` begins `malformed server frame: `, never a clean terminal and never
  `.peerClosed` (`c17-malformed-protocol-terminal`). The peer observes the
  client's EOF after that result in the same ordered log
  (`c19-protocol-channel-release`).

**Why:** the session's decoder names the frame it refused; mapping the terminal
cause to a peer close or a clean end would hide a protocol violation behind a
successful-looking termination. The peer's ordered EOF marker is the separate
C19 relation that the typed result was published before the channel was
released.

## C18 — invalid command returns a typed refusal without a wire effect

- **Actor:** an application caller that publishes a valid control subject, then
  publishes subject `bad.>`, then calls public `Connection.flush`.
- **Boundary:** public `Connection.startOn e config`, `Client.publish` and `Connection.flush`
  against a controlled loopback peer that parses PUB frames and the numbered
  `PING`s, and answers the flush's `PONG` when released.
- **Given:** the peer has parsed the control PUB exactly; no later command has
  reached it.
- **When:** the caller publishes `bad.>` and receives its refusal, then starts a
  flush and the peer answers the barrier `PING` with `PONG`.
- **Then:** the invalid publish returns
  `ConnectionError.command (.publishSubject "bad.>")`; the flush succeeds; and in
  that interval the peer's parsed PUB log is exactly the control PUB, with no
  PUB for `bad.>` (`c18-invalid-command-no-effect`).

**Why:** a refusal that still writes the refused PUB would report the right
type while corrupting the wire, and a client that swallowed the refusal would
lose the caller's error. The peer's exact PUB log makes the absence an active
observation, while the control PUB and the flush's PONG prove the parser and the
barrier were live.

## C19 — the public terminal waiter preserves typed causes and clean completion

- **Actor:** one or more application caller tasks that invoke only public
  `Connection.waitClosedDetailed`, plus callers that use public `Connection.close`,
  `Connection.drain`, `Client.subscribe`, `Subscription.next` and `Client.publish`.
- **Boundary:** public `Connection` and `Client` operations against controlled loopback peers
  that supply a peer FIN, a malformed frame, a reset during a pending publish,
  or a clean close/drain. Every terminal read is bounded by the run's own clock.
- **Given (peer close):** the peer answered the handshake, sends FIN with
  `Runtime.Conn.shutdown`, and arms one `Runtime.Conn.recv` on the same socket;
  the pinned shim leaves the handle open after the shutdown, so that read is the
  client EOF detector.
- **When (peer close):** the caller awaits public `Connection.waitClosedDetailed`
  while the peer's armed read is pending.
- **Then (peer close):** the result is `.some .peerClosed`; the peer's ordered
  log is `FIN completed` before `recv armed` before the waiter returned before
  `client EOF observed`, so the armed read did not return until after the
  terminal result was published (`c19-peer-close`, `c19-peer-channel-release`).
- **Given (protocol cause):** the `c17-malformed-protocol-terminal` peer
  completes the handshake and sends `BOGUS\r\n`.
- **Then (protocol cause):** the detailed result is `.some (.protocol reason)`
  with the decoder's reason, and the peer observes the client EOF after that
  result (`c19-protocol-channel-release`).
- **Given (terminal replay):** after a healthy start, the peer withholds a
  `BOGUS\r\n` frame. Two independent caller tasks each append a launch marker
  immediately before their public `waitClosedDetailed` call; the run waits for
  both markers and observes both tasks still pending for 100 ms before the
  frame is sent.
- **When (terminal replay):** the frame is sent; the run collects both
  concurrent results with a non-throwing 5s bound, then makes a third public
  call also bounded at 5s.
- **Then (terminal replay):** all three results are `.some (.protocol reason)`
  with equal reason strings beginning `malformed server frame: `
  (`c19-terminal-wait-replay`); the first typed result is the positive control
  (`c19-terminal-wait-replay-first`). A missing concurrent or later result is
  the named failure, not a setup failure.
- **Given (transport cause):** the peer parses the caller's SUB and sends one
  positive control MSG; the first `Subscription.next` returns it. A second
  `next` is parked and observed pending for 100 ms.
- **When (transport cause):** the caller starts a 16 MiB public publish; the
  run observes it pending, then the peer resets with `Runtime.Io.closeWait`
  without a shutdown.
- **Then (transport cause):** the publish returns
  `.transport (.transport (.io _))`, `waitClosedDetailed` returns the same
  typed cause, and the parked reader returns `none`
  (`c19-transport-publish-error`, `c19-transport-cause`,
  `c19-transport-mailbox-end`). The peer caused a reset, so no peer EOF is
  asserted.
- **Given (clean close and drain):** the peer keeps the connection open until
  the caller's public operation, and drain receives its own `PONG`.
- **When (clean close and drain):** the caller invokes public `Connection.close` or
  `Connection.drain`.
- **Then (clean close and drain):** the operation succeeds, the detailed result
  is `.none`, and the peer observes an orderly EOF (`c19-clean-close`,
  `c19-clean-drain`).
- **Given (drain channel-release failure):** a fresh client starts normally and
  the peer answers its drain `PING`. Only around the public `Connection.drain` call
  does the run set
  `NATS_LEANIN_CLIENT_CLOSE_TEST_MODE=inject-after-release`, clearing it in
  `finally`. The close wrapper awaits the real `Channel.close`; on success it
  reports the fixed typed
  `OperationError.transport (.io "test-injected Channel.close failure")`, and a
  real failure is preserved unchanged.
- **When (drain channel-release failure):** the caller invokes public
  `Connection.drain` with a 5000 ms bound and the peer releases its `PONG`.
- **Then (drain channel-release failure):** drain returns
  `.error (.transport (.transport (.io "test-injected Channel.close
  failure")))` within 5000 ms (`c19-drain-close-error-reported`); the detailed
  result remains the first clean `.none`, and the peer observes an orderly EOF
  after the operation. The unset `c19-clean-drain` is the positive control; the
  first terminal cause is not replaced by the cleanup failure.
- **Given (drain effect failure):** a fresh client starts normally against a
  fresh controlled loopback peer that completes the greeting and remains
  read-capable. A caller task signals its launch immediately before public
  `Connection.waitClosedDetailed` and is observed still pending after 100 ms; the
  drain's own flush send fails with the fixed typed
  `.transport (.transport (.io "test-injected drain effect failure"))`.
- **When (drain effect failure):** the caller invokes public `Connection.drain` with
  a 5000 ms bound.
- **Then (drain effect failure):** drain returns that same typed failure
  (`c19-drain-effect-primary-error-control`), the parked waiter returns `.some`
  with the same typed cause, and the peer observes the client EOF.
- **Given (drain effect and channel-release failure):** a second fresh client
  and peer repeat that setup; the channel release performs the real
  `Channel.close` and is then reported as the fixed typed
  `.transport (.transport (.io "test-injected Channel.close failure"))`.
- **When (drain effect and channel-release failure):** the caller invokes public
  `Connection.drain` with a 5000 ms bound while the waiter is parked.
- **Then (drain effect and channel-release failure):** drain returns the
  channel-release failure (`c19-drain-effect-cleanup-error-reported`), the
  waiter still returns the drain-effect cause
  (`c19-drain-effect-first-cause-preserved`), and the peer's EOF follows the
  waiter's terminal result (`c19-drain-effect-channel-release`). The unset
  first pass is the positive control for the drain-effect cause.
- **Given (background close channel-release failure):** after a healthy start
  the peer sends FIN with `Runtime.Conn.shutdown` and arms one
  `Runtime.Conn.recv`. Only after the public start returned, the run sets
  `NATS_LEANIN_CLIENT_CLOSE_TEST_MODE=hold-before-release-then-inject`. In that
  mode the close wrapper signals `close gate entered` after the first terminal
  result is published and before the real `Channel.close`, then awaits the
  driver's release; after release it performs the real close and reports the
  same fixed typed error.
- **When (background close channel-release failure):** the caller has parked
  `Connection.waitClosedDetailed`; the peer's ordered log records `FIN completed`,
  then `recv armed`, then the wait returns `.some .peerClosed`, then `close
  gate entered`. While the gate holds, the caller starts public `Connection.close`
  and the run observes it pending for 100 ms, then releases the gate; after the
  peer observes the client EOF, the caller invokes `Connection.close` again.
- **Then (background close channel-release failure):** the held close returns
  `.error (.transport (.transport (.io "test-injected Channel.close
  failure")))`, and the later close returns the same stored error
  (`c19-peer-close-cleanup-error-retrieved`); the first detailed result stays
  `.some .peerClosed`, and the peer observes the client EOF. The unset
  `c19-peer-close` is the positive control; the `finally` path releases the
  gate and clears the variable even when a predicate fails.

**Why (cleanup error):** the terminal cause and the carrier's cleanup outcome
answer different questions, and a terminal close must not replace the first
cause with a release failure. A drain that reports success before its release
outcome is known hides a failed release; a close after a background terminal
that returns `Phase.closed` instead of the stored failure loses the outcome
entirely. Waiting for the one release and replaying its typed outcome keeps the
first cause observable through the waiter while making the cleanup failure
retrievable from the initiating and later close calls.

**Why:** the terminal waiter is the caller's only route to the cause that ended
the client. A one-permit wake can strand a second caller already parked when
the terminal cause is published; later callers must still replay the latched
value. A result published after the channel release would also let the peer
observe EOF before the caller learns why. Making the latched value replayable
proves the cause is selected once but read many times; the ordered peer log
binds the terminal publication to the socket release, and the parked reader
binds it to the mailbox end.

## C20 — post-terminal commands return typed phase refusals without bytes

- **Actor:** an application caller that publishes a valid control subject and
  later invokes public `Client.publish` after the client has ended.
- **Boundary:** public `Connection.startOn e config`, `Client.publish` and
  `Connection.waitClosedDetailed` against controlled loopback peers that record the
  caller's parsed PUBs, any raw post-terminal bytes and the client's true EOF.
  A separate `HalfClosePeer` control connection runs the same `collect`
  detector as the transport case.
- **Given (raw-byte detector calibration):** a separate loopback
  `HalfClosePeer` control connection uses the same `collect` implementation.
  After its FIN and `recv armed` barrier, a raw fixture probe sends exactly
  `c20-detector-positive-control`.
- **When (raw-byte detector calibration):** the probe's bytes reach the armed
  control read, and the probe then ends the stream.
- **Then (raw-byte detector calibration):** the control log contains exactly
  `post-terminal bytes c20-detector-positive-control` followed by a true
  `.ok none` `client EOF observed`
  (`c20-post-terminal-byte-detector-control`); its log is separate from the
  target connection's.
- **Given (protocol terminal):** the peer parses the control PUB, then sends
  `BOGUS\r\n` and keeps reading until the client EOF.
- **When (protocol terminal):** after the typed `.protocol` result and the peer
  EOF, the caller publishes a valid subject.
- **Then (protocol terminal):** the publish returns
  `ConnectionError.command (.phase (.closed (some reason)))` where `reason` is the
  same protocol reason the detailed wait returned; the peer's parsed PUB log is
  exactly the control PUB (`c20-protocol-terminal-phase-refusal`, with the typed
  result and peer log as `c20-protocol-terminal-result`,
  `c20-protocol-peer-eof`, `c20-protocol-peer-command-log`). The core session is
  already closed here, so this is a closed-session control and not the
  Client-layer guard's proof.
- **Given (transport terminal):** the peer parses the control PUB, sends FIN
  with `Runtime.Conn.shutdown`, arms `Runtime.Conn.recv`, and records the
  client EOF.
- **When (transport terminal):** after `waitClosedDetailed` returns
  `.some .peerClosed` and the armed read returns `none`, the caller publishes a
  valid subject.
- **Then (transport terminal):** the publish returns
  `ConnectionError.command (.phase (.closed (some "the peer closed the
  connection")))`; the peer's parsed PUB log remains exactly the control PUB and
  the target log contains no `post-terminal bytes` event
  (`c20-transport-terminal-phase-refusal`, with the typed result, peer EOF, and
  command log as `c20-transport-terminal-result`, `c20-transport-peer-eof`,
  `c20-transport-peer-command-log`). The core session is still open on this
  transport terminal, so this relation exercises the Client-layer
  `Engine.closed` guard. If the calibration or its true-EOF observation fails,
  the target no-byte assertion is invalid, not a red.

**Why:** ending the client without closing the core session leaves the command
path apparently usable; an unguarded publish then writes to a released channel
and reports a transport failure instead of a phase refusal, or writes bytes the
peer should never see. The two cases separate the session's own closed control
from the Client layer's guard, and each peer's exact command log makes the
absence of post-terminal bytes an active observation.
