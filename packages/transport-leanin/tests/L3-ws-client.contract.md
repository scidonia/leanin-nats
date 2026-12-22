# The public LeanIn client over plaintext WebSocket

Eight contracts drive `Nats.Transport.LeanIn.Connection` over `Endpoint.ws` from
the application caller's side. One starts, publishes and flushes through a real
loopback `nats-server` 2.15.3 WebSocket listener; one reads a binary message
carrying a `MSG`; one receives a text frame; one receives an application `MSG`
delivered as a fragmented binary message; one exchanges a ping and a pong and
then publishes; one closes and the peer observes its socket end; one has its
HTTP Upgrade refused; and one holds the Upgrade response while the injected
clock advances, then completes the Upgrade while the peer withholds the NATS
greeting.

Every action is a public `Connection` or `Client` operation. The real broker is one process per
success contract with a temporary configuration, an OS-chosen loopback port and
a debug/trace log. The controlled peers are loopback listeners in
`NatsTransportLeanInTest.ClientPeers`: they speak the RFC 6455 server side of
the fixture themselves, record each event in an ordered log at the site it was
learned, and keep the frame and command values their contract compares.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `ws` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|ws` or `CLIENT|result|FAIL|ws`. It
exits `0` when every relation holds, `1` when a relation fails, and `2` when
the run could not reach its observations — a missing or non-2.15.3 broker, a
missing `openssl`, or a peer that never reached the event the contract needs.
No case reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client ws'
```

The greeting-deadline contract passes `HarnessClock` as
`Connection.startOn e config`'s optional greeting clock. The connection uses that clock for the greeting budget that begins
after `Channel.connect`; the WebSocket Upgrade keeps its own live clock below
the client, so no claim is made here that establishment or the Upgrade runs on
virtual time. While the Upgrade is held the driver advances that clock past the
5000 ms budget and observes the start still pending; after the peer releases the
101, the same start must receive a fresh full 5000 ms greeting budget before it
returns the timeout. The contract asserts those ordering observations, the
greeting timeout and the closed socket; it does not assert a live-time duration.

`WS6` asserts the public close succeeds, the measured elapsed value is at most
2250 ms — the layer's documented 2000 ms close wait plus a 250 ms scheduling
allowance — and the peer observes the socket end. The active WebSocket read
lease makes the existing close path release the transport directly, so the
contract promises no Close-frame response, no peer-read Close frame, and no
close-handshake exchange. The driver also applies a 3500 ms watchdog around the
observation; the watchdog only bounds a close that never returns and is not
part of the close contract.

## WS1 — publication and flush through a WebSocket broker

- **Actor:** an application caller using public `Connection.startOn e config`, `Client.publish`,
  `Connection.flush` and `Connection.close`.
- **Boundary:** public `Connection.startOn e config` with
  `endpoint = .ws "127.0.0.1" <port>` and `connectTimeoutMs = 5000`, then the
  same client's publish, flush and release, audited through the broker's own
  debug/trace log.
- **Given:** one loopback `nats-server` 2.15.3 WebSocket listener (`no_tls:
  true`), an OS-chosen port, and a log that names each accepted connection and
  every command it parsed.
- **When:** the caller starts the client, publishes the fixed subject
  `l3.ws1.payload` with the bytes `ws1-payload-2f7c`, flushes with a 2000 ms
  timeout, and closes the client.
- **Then:** `Connection.startOn e config` returns a connection (`ws-start-succeeds`); the publish
  and the flush both succeed (`ws-publish-and-flush`); the release succeeds
  (`ws-release-succeeds`); and on the connection the broker names for the
  caller's `PUB`, the trace carries exactly that subject with the published byte
  count, the immediately following `MSG_PAYLOAD` with the exact published bytes,
  and the flush's `<<- [PING]` answered by `->> [PONG]`
  (`ws-trace-binds-publication`).

**Why:** the accepted route is the ordinary application path. The broker's own
parsed rows bind the publication and the flush acknowledgement to the accepted
connection the caller's start produced, so a client that merely returned a
value, or one whose payload differs by a byte, fails.

## WS2 — a binary message preserves the NATS payload bytes

- **Actor:** an application subscriber using public `Connection.startOn e config`,
  `Client.subscribe` and the returned handle's `Subscription.next`.
- **Boundary:** that one public subscription against a controlled loopback
  WebSocket peer after the peer has completed the Upgrade and the NATS
  handshake.
- **Given:** the peer sends the greeting as one binary message, answers the
  caller's `CONNECT`/`PING`, and on the caller's `SUB` writes one binary
  message whose body is a parsed `MSG` for the subscribed subject and sid. The
  body's bytes are `00 FF 7F 41 C3`; the peer records the subject, sid, and
  payload it sent.
- **When:** the caller subscribes to `l3.ws.frame` and reads `Subscription.next`
  under a 5000 ms observation bound.
- **Then:** `Connection.startOn e config` returns a connection (`ws-start-succeeds`), and the
  delivered message's subject and payload bytes equal the subject and payload
  the peer's `MSG` named (`ws-binary-binds-peer-msg`).

**Why:** a WebSocket route carries one binary message per read. Binding the
application's returned message to the peer's own parsed `MSG` bytes fails if
the route re-encodes the message, converts it to text, or delivers a different
frame.

## WS3 — a text frame is refused, not parsed as NATS

- **Actor:** an application subscriber using public `Connection.startOn e config`,
  `Client.subscribe`, `Subscription.next` and `Connection.waitClosedDetailed`.
- **Boundary:** the same public subscription against a controlled loopback peer
  that sends a valid binary `MSG` control followed by one text frame after the
  `SUB`.
- **Given:** the peer completes the Upgrade and NATS handshake; after observing
  the subscription, it sends a binary `MSG` for the subscribed subject and
  records that message's subject and payload, then writes a text frame whose
  body would parse as a valid `MSG`.
- **When:** the caller reads `Subscription.next` for the binary control, then
  reads it again after the text frame and reads the terminal result.
- **Then:** the first `Subscription.next` returns the exact control subject and
  payload, and the same no-value detector returns false for that positive
  result (`ws-text-frame-positive-control`). After the text frame,
  `Subscription.next` reports no value (`ws-text-frame-no-value`), and
  `Connection.waitClosedDetailed` returns
  `.some (.transport (.websocket (.protocol message)))` with a non-empty text
  refusal message (`ws-text-frame-typed-cause`).

**Why:** the positive control shows that the absence check accepts a real
message as present; the second read then establishes that the text frame
produces no NATS value and the public terminal result preserves the typed
WebSocket protocol refusal.

## WS4 — a fragmented message reaches the NATS parser intact

- **Actor:** an application subscriber using public `Connection.startOn e config`,
  `Client.subscribe` and the returned handle's `Subscription.next`.
- **Boundary:** that one public subscription against a controlled loopback
  WebSocket peer after the peer has completed the Upgrade and the NATS
  handshake.
- **Given:** the peer sends the greeting as one binary message and parses the
  caller's `CONNECT` and `SUB` as setup. On the `SUB` it writes one valid NATS
  `MSG` for the subscribed subject and sid as an initial binary fragment plus
  its continuation fragment, with the fragment boundary inside the message. It
  records the subject, sid and payload it sent, and both fragment writes.
- **When:** the caller subscribes to `l3.ws.fragmented` and reads
  `Subscription.next` under a 5000 ms observation bound.
- **Then:** `Connection.startOn e config` returns a connection (`ws-start-succeeds`); the delivered
  message's subject and payload bytes equal the subject and payload bytes the
  peer's fragmented `MSG` named (`ws-fragmented-msg-binds-peer-msg`); and the
  peer recorded that it wrote that `MSG` as a first binary fragment and a
  continuation (`ws-fragmented-msg-peer-observed`).

**Why:** fragmentation is a WebSocket-level split of one message, so the
application must see the whole NATS `MSG` it carries. Binding the application's
received subject and exact payload bytes to the peer's own `MSG` fails if the
route treats each fragment as its own stream chunk, drops one, or re-encodes
the message; the peer's two recorded fragment writes keep a run from passing
when the peer never actually fragmented the message.

## WS5 — a WebSocket ping is answered with its payload

- **Actor:** an application caller using public `Connection.startOn e config` and
  `Client.publish`.
- **Boundary:** the established public WebSocket client against a controlled
  loopback peer that sends one WebSocket ping control frame.
- **Given:** after the NATS handshake the peer sends a ping with the four-byte
  payload `DE AD BE EF` and records the ping it sent; it reads the caller's
  masked pong and records its unmasked payload.
- **When:** the caller publishes the fixed subject `l3.ws5.ping.pong` with the
  bytes `after-ping`, after the pong has been recorded.
- **Then:** the payload the peer read from the client's pong equals the payload
  the peer sent (`ws-ping-pong-payload`); and the publish succeeds while the
  peer parses exactly that `PUB` with the caller's payload
  (`ws-usable-after-ping`).

**Why:** the control frame is answered by the WebSocket layer, not by the NATS
session. Binding the peer's received pong payload to its sent ping, and then
completing an ordinary publish on the same client, shows the control exchange
did not disturb the application stream.

## WS6 — public close releases the socket within the observed bound

- **Actor:** an application caller using public `Connection.startOn e config` and
  `Connection.close`.
- **Boundary:** the established public client against a controlled loopback
  peer.
- **Given:** the peer completes Upgrade, sends the NATS greeting, and records
  the caller's connection end; the contract does not require a WebSocket Close
  frame.
- **When:** the caller closes the client and the driver measures elapsed
  monotonic time around that call.
- **Then:** `Connection.close` succeeds and the measured elapsed value is at most
  2250 ms (`ws-close-bounded`): the existing 2000 ms WebSocket layer bound plus
  a 250 ms scheduling allowance. The peer observes socket release
  (`ws-close-observed`). No Close-frame response is promised.

**Why:** the public Connection has an active WebSocket read lease; the existing
WebSocket close path releases the transport without sending a Close frame while
that lease is held. The assertion measures public release, not a protocol
handshake. An actual 3500 ms watchdog catches a call that never returns; it is
not the bound the contract asserts.

## WS7 — a refused Upgrade is a connect error

- **Actor:** an application caller using public `Connection.startOn e config`.
- **Boundary:** public `Connection.startOn e config` with `.ws "127.0.0.1" <port>` against a
  controlled loopback peer.
- **Given:** the peer reads the HTTP Upgrade request and answers the
  deterministic refusal `HTTP/1.1 403 Forbidden`, then shuts its write side
  down; it records that it refused.
- **When:** the caller starts the client.
- **Then:** the result is `ConnectionError.connect` carrying the WebSocket layer's
  description, which names the refused HTTP status
  (`ws-upgrade-refusal-is-connect`), and the peer recorded the refusal
  (`ws-upgrade-refused-observed`).

**Why:** a plaintext Upgrade failure is establishment on the plaintext route,
so it is the channel's `connect` category rather than a protocol or transport
failure. Binding the description to the peer's refusal status shows the typed
cause carries the layer that refused.

## WS8 — the greeting timeout begins after the Upgrade

- **Actor:** an application caller using public `Connection.startOn e config` with an injected
  `HarnessClock`.
- **Boundary:** public `Connection.startOn e config` with `.ws "127.0.0.1" <port>` and
  `connectTimeoutMs = 5000`, against a controlled loopback peer.
- **Given:** the peer parses the HTTP Upgrade request and withholds its
  `101 Switching Protocols` response until the driver releases it; it records
  the parsed request and the socket's end.
- **When:** while the start is still pending in `Channel.connect`, the driver
  advances `HarnessClock` by more than the 5000 ms budget (6000 ms) and checks
  that the start has not returned; the peer then releases the 101 and withholds
  the NATS `INFO`; once the post-connect greeting timer is armed, the driver
  advances to 4999 ms of that fresh greeting budget and checks that the start
  has not returned, then advances the final 1 ms; no live time is waited out
  for the greeting.
- **Then:** the start is still pending after the 6000 ms advance with the 101
  withheld (`ws-start-pending-while-upgrade-held`); it is still pending at
  4999 ms of the post-connect greeting budget
  (`ws-start-pending-at-4999-ms`); after the final 1 ms it returns
  `ConnectionError.connectTimeout 5000` (`ws-greeting-timeout-after-upgrade`); and
  the peer observed the socket's end (`ws-greeting-timeout-closes-socket`). No
  WebSocket Close-frame response or close handshake is promised.

**Why:** the documented greeting deadline must bound a peer that withholds
`INFO`, and holding the Upgrade separates that budget from establishment. The
6000 ms advance with the 101 withheld fails a start that armed the deadline
before `Channel.connect` returned, while the 4999 ms observation fails one that
consumed the injected clock during the hold and started a short remaining
budget. The injected clock drives only the post-connect budget, so no claim is
made that it bounds the Upgrade; the peer's end observation shows the failed
start released the accepted socket rather than leaving it half-open.
