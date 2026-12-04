# A malformed server frame ends the WebSocket channel for later writes

One contract drives `Nats.Transport.LeanIn.Channel` over `Endpoint.ws`. A
channel is established with a controlled loopback peer, the peer injects a
server frame with a reserved opcode into the established session, and the
caller's public read reports the protocol refusal while the public write that
follows reports the closed transport. The caller is a package user; every
action is a public `Channel` operation.

A text message is the one protocol refusal this channel treats as non-fatal:
the connection stays usable and the next read receives the peer's next binary
message. A malformed frame is different: the framing of the stream is gone, so
the session ends. The read's refusal and the closed write are the two public
observations of that end. The physical release of the transport on the fatal
path is the implementation that supports the closed write; the contract
observes the public read and write results, not the release call.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws4`. It prints one `WS4|<relation>|PASS|…` or `WS4|<relation>|FAIL|…` line per
relation and then `WS4|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the controlled peer could not establish the
session or inject its fault.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws4'
```

## WS4 — a malformed frame refuses the read and closes the channel for writes

- **Actor:** a package caller using public `Channel.connect`, `Channel.read?`
  and `Channel.write`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port> "/"`
  against a controlled loopback peer that parses the Upgrade request, answers
  it with a valid `101` whose accept is derived from the caller's own
  `Sec-WebSocket-Key`, and then sends one server frame carrying the reserved
  opcode `0x3`.
- **Given:** the peer recorded the parsed Upgrade and sent its `101` on one
  accepted connection; the channel `Channel.connect` returned is the session on
  that connection; the malformed frame follows the `101`.
- **When:** the caller makes one public `Channel.read?` while the malformed
  frame is pending.
- **Then:** that read returns `OperationError.websocket (.protocol _)` — the
  WebSocket layer's protocol refusal; the subsequent public `Channel.write`
  returns `OperationError.websocket (.transport .closed)` — the closed carrier
  — rather than being admitted.

**Why:** malformed framing is fatal to the session. A write admitted after the
refusal would put a masked binary message on a stream whose frame boundaries
the client has already lost, and the caller would have no typed signal that the
connection can no longer carry its bytes.
