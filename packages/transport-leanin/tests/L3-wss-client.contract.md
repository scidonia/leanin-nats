# The public LeanIn client over verified WebSocket

Three contracts drive `Nats.Transport.LeanIn.Connection` over `Endpoint.wss` from
the application caller's side. One starts, publishes and flushes through a real
loopback `nats-server` 2.15.3 TLS WebSocket listener whose certificate the run
generated and the client verifies; one observes a post-handshake stream cut
without a TLS `close_notify`; and one holds the Upgrade after TLS while a fake
clock advances, then completes the Upgrade while the peer withholds the NATS
greeting.

Every action is a public `Connection` or `Client` operation. The real broker is one process per
success contract with a temporary configuration, an OS-chosen loopback port, a
debug/trace log, and a certificate signed by a run-generated authority. The
controlled peer of the truncation and greeting contracts is a loopback listener
in `NatsTransportLeanInTest.ClientPeers` that relays the accepted socket to a
pinned `openssl s_server` child and speaks the decrypted WebSocket stream; it
records each event in an ordered log at the site it was learned.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `wss` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|wss` or `CLIENT|result|FAIL|wss`. It
exits `0` when every relation holds, `1` when a relation fails, and `2` when the
run could not reach its observations. No case reaches a network outside
loopback, and both the broker process and the generated certificate directory
exist only while the run is executing.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client wss'
```

The `wss://` carrier's worker-connection behavior is covered by WC8b in
`L2-client-tls.contract.md`, run through that document's `worker-carriers`
selector.

The greeting-deadline contract passes `HarnessClock` as `Connection.startOn`'s
optional clock. The connection uses that clock only for the greeting budget that
begins after `Channel.connect`; the TLS handshake and the WebSocket Upgrade run
on their own live clocks below the client. The peer completes TLS and parses
the Upgrade request, then holds the 101; while it is held the driver advances
that clock past the 5000 ms budget and observes the start still pending, and
after the release the same start must receive a fresh full 5000 ms greeting
budget before it returns the timeout. The contract asserts those ordering
observations, the greeting timeout and the peer-observed TLS-session end, and
makes no claim that TLS or the Upgrade run on virtual time or are bounded by
that clock; no WebSocket Close-frame response or close handshake is promised.

## WSS1 — publication and flush through a verified listener

- **Actor:** an application caller using public `Connection.startOn e config`, `Client.publish`,
  `Connection.flush` and `Connection.close`.
- **Boundary:** public `Connection.startOn e config` with
  `endpoint = .wss "127.0.0.1" <port> { caFile := some <run CA> }` and
  `connectTimeoutMs = 5000`, then the same client's publish, flush and release,
  audited through the broker's own debug/trace log.
- **Given:** one loopback `nats-server` 2.15.3 WebSocket listener whose
  certificate is signed by a run-generated authority and carries only
  `IP:127.0.0.1`; the client trusts that authority; the log names each accepted
  connection and every command it parsed.
- **When:** the caller starts the client, publishes `l3.wss1.payload` with the
  bytes `wss1-payload-8b3d`, flushes with a 2000 ms timeout, and closes.
- **Then:** `Connection.startOn e config` returns a connection (`wss-start-succeeds`); the publish
  and the flush both succeed (`wss-publish-and-flush`); the release succeeds
  (`wss-release-succeeds`); and on the one connection the broker names for the
  caller's `PUB`, the trace carries the `CONNECT` it parsed on that same
  connection, exactly that subject with the published byte count, the
  immediately following `MSG_PAYLOAD` with the exact published bytes, and the
  flush's `<<- [PING]` answered by `->> [PONG]`
  (`wss-trace-binds-publication`).

**Why:** the secure route must carry the same application flow as the
plaintext one. The verified TLS handshake and the WebSocket Upgrade happen below
the public boundary, so the broker's parsed rows are the evidence that the
application data crossed the verified connection the start established.

## WSS6 — post-handshake truncation keeps the nested transport cause

- **Actor:** an application caller using public `Connection.startOn e config` and
  `Connection.waitClosedDetailed`.
- **Boundary:** the established public `.wss` client against a controlled
  loopback peer that relays the accepted socket to a pinned TLS child.
- **Given:** the peer completes TLS and the Upgrade with a run-generated
  certificate the client trusts, sends the NATS greeting inside one binary
  message, and answers the caller's handshake so the start succeeds. The peer
  keeps the accepted socket.
- **When:** after the start returned, the run asks the peer to cut the accepted
  socket without a TLS `close_notify`, and the caller reads the client's
  terminal result.
- **Then:** `Connection.startOn e config` returned a connection (`wss-start-succeeds`); the
  terminal result is
  `.some (.transport (.websocket (.transport (.io message))))`
  (`wss-truncation-keeps-nested-transport`); and the peer recorded the cut it
  performed (`wss-truncation-peer-observed`).

**Why:** establishment failures on the secure route are the typed TLS category,
but a failure after the WebSocket is established is the channel's operation
failure. Flattening the cut to `ConnectionError.tls`, or reporting a clean peer
end, would misplace the failure; the same-run successful start is the control
that the peer was trusted and established before the cut.

## WSS7 — the greeting timeout begins after the Upgrade

- **Actor:** an application caller using public `Connection.startOn e config` with an injected
  `HarnessClock`.
- **Boundary:** public `Connection.startOn e config` with
  `endpoint = .wss "127.0.0.1" <port> { caFile := some <run CA> }` and
  `connectTimeoutMs = 5000`, against the controlled secure peer.
- **Given:** the peer completes TLS and parses the HTTP Upgrade request, then
  withholds its `101 Switching Protocols` response until the driver releases
  it; TLS has completed before the 101 is held. It records TLS completion, the
  parsed request and the socket's TLS-session end.
- **When:** while the start is still pending in `Channel.connect`, the driver
  advances `HarnessClock` by more than the 5000 ms budget (6000 ms) and checks
  that the start has not returned; the peer then releases the 101 and withholds
  the NATS `INFO`; once the post-connect greeting timer is armed, the driver
  advances to 4999 ms of that fresh greeting budget and checks that the start
  has not returned, then advances the final 1 ms; no live time is waited out
  for the greeting.
- **Then:** the start is still pending after the 6000 ms advance with the 101
  withheld (`wss-start-pending-while-upgrade-held`); it is still pending at
  4999 ms of the post-connect greeting budget
  (`wss-start-pending-at-4999-ms`); after the final 1 ms it returns
  `ConnectionError.connectTimeout 5000` (`wss-greeting-timeout-after-upgrade`); and
  the peer observed the TLS session's end
  (`wss-greeting-timeout-closes-socket`). No WebSocket Close-frame response or
  close handshake is promised.

**Why:** the greeting budget must start after the secure establishment, not
before it. The 6000 ms advance with the 101 held after TLS fails a start that
armed the greeting deadline before `Channel.connect` returned, and the 4999 ms
observation fails one that consumed the injected clock during the hold and
started a short remaining budget. The injected clock drives only the
post-connect budget, so no claim is made that it bounds TLS or the Upgrade; the
peer's end observation shows the failed start released the accepted socket
rather than leaving it half-open.
