# The plain WebSocket byte channel

Two contracts drive `Nats.Transport.LeanIn.Channel` over `Endpoint.ws`: one
round-trips a fixed binary body through the loopback WebSocket listener of a
real `nats-server` 2.15.3, and one asks a controlled loopback peer for a typed
Upgrade refusal. The caller is a package user; every action is a public
`Channel` operation. Two further contracts drive the exported
`Nats.Transport.LeanIn.WebSocket.stream` view over a scripted
`LeanIn.Net.Transport`: the scripted transport serves binary message A in the
Upgrade response and messages B and C on subsequent cancelable carrier reads,
while client writes are parsed into frame records, with no network or real
clock.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. It prints one
`WS<id>|<relation>|PASS|…` or `WS<id>|<relation>|FAIL|…` line per relation and
then `WS<id>|result|…`, and exits `0` when every relation holds, `1` when a
relation fails, and `2` when the broker or the controlled peer could not be
started.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws1'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws2'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws14'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws16'
```

## WS1 — the parsed broker message body is the body the caller published

- **Actor:** a package caller using public `Channel.connect`, `write`, `read?`
  and `close`.
- **Boundary:** two WebSocket channels opened with `Endpoint.ws "127.0.0.1"
  <port> "/"` against one loopback `nats-server` 2.15.3 WebSocket listener
  (`no_tls: true`), audited through the server's debug/trace log.
- **Given:** a real broker on a loopback port the OS chose; a subscriber channel
  that has read the post-upgrade `INFO`, sent `CONNECT`, `SUB
  l1a.ws1.payload 1` and `PING`, and read the `PONG`; a publisher channel that
  has read its own post-upgrade `INFO` and sent nothing else yet; each greeting's
  `client_id` naming the accepted connection the broker logged.
- **When:** the caller sends `CONNECT` on the publisher channel; the publisher
  then writes the encoded `PUB l1a.ws1.payload 3` frame as one binary message —
  its NATS body is exactly `contractPayload`, the three bytes `00 FF 7F`; the
  publisher then sends `PING` and reads the resulting `PONG`; finally the caller
  reads on the subscriber.
- **Then:** the subscriber's `read?` returns one binary message payload equal to
  `contractPayload` — the three-byte NATS body embedded in the encoded `PUB
  l1a.ws1.payload 3` frame the caller passed to `Channel.write`, never the whole
  encoded write buffer — on the subject it published; the broker's log for the
  subscriber's greeted connection carries `SUB` and `CONNECT` rows on the same
  connection that carried the greeting, and the publisher's greeted connection
  records the caller's `<<- [PUB l1a.ws1.payload 3]`; the two connection ids are
  distinct.

**Why:** a WebSocket route carries one whole binary message per read, so a
channel that split, re-encoded or text-converted `contractPayload` — the NATS
body embedded in the encoded `PUB` frame the caller wrote, never the whole write
buffer — would deliver a different payload even though the frames still parse.
The broker's `CONNECT` parsed on the greeted connection is the post-upgrade
command on that peer connection, and the two distinct ids bind the publication
and the delivery to their own accepted connections.

## WS2 — an Upgrade the peer rejects is a typed WebSocket failure

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port> "/"`
  against a controlled loopback peer.
- **Given:** a controlled plaintext peer that serves one valid `101` Upgrade and
  a fixed request/reply exchange as the same-run control, and that answers the
  next Upgrade request with a fixed `400` response; the peer records the parsed
  target and the status it sent.
- **When:** the caller connects to the rejecting endpoint.
- **Then:** `Channel.connect` returns `Error.websocket (.protocol _)` — the
  WebSocket stage, and inside it the protocol refusal; the peer recorded the
  parsed Upgrade request and the status-400 response on the rejected connection;
  the valid control exchange's upgrade, target, request bytes and reply bytes
  still hold.

**Why:** a peer that answers the handshake with a rejection has not established
a WebSocket, and the caller must be able to see that as a protocol refusal
rather than a transport error. The same-run `101` control proves the boundary's
successful upgrade and byte exchange are intact, so the refusal relation
depends on the rejection alone.

## WS14 — mixed message and view reads deliver contiguous, non-duplicated octets

- **Actor:** a package caller of the exported `Nats.Transport.LeanIn.WebSocket.connect`
  and `Nats.Transport.LeanIn.WebSocket.stream`.
- **Boundary:** the exported `WebSocket` adapter over a test-defined
  `LeanIn.Net.Transport` whose Upgrade response carries binary message A
  appended to the `101` response head, and whose subsequent scripted
  cancelable carrier reads serve a 70,000-byte binary message B (byte at
  index `i` is `i % 251`) and then binary message C, each as a whole server
  frame with no interleaved control frames; the transport counts every
  cancelable carrier read it serves.
- **Given:** `connect` returned a client; the message-level
  `Nats.Transport.LeanIn.WebSocket.recv?` returned exactly A.
- **When:** the caller invokes the stream view's cancelable read
  (`stream.recv?`, whose zero-size delegation asks for at most 65,536 octets)
  with an unresolved stop and no deadline, then `stream.read 0`, then the
  message-level `WebSocket.recv?`.
- **Then:** the view read returns the first 65,536 octets of B — exact length
  and byte equality, never all 70,000; the next `stream.read 0` returns B's
  exact 4,464-octet suffix at offset 65,536; the next message-level `recv?`
  returns C; the concatenation A ++ Bfirst ++ Bsuffix ++ C equals the full
  A ++ B ++ C; the carrier's cancelable-read count is unchanged across the
  suffix read and rises only when each new message is actually pulled.

**Why:** a view read that returns a whole message or loses the retained suffix
would duplicate or drop octets across a message boundary, and a suffix already
taken from the session must be delivered without consulting the carrier again.

## WS16 — view writes fragment at writeFrameBytes and empty writes send nothing

- **Actor:** a package caller of the exported `Nats.Transport.LeanIn.WebSocket.connect`
  and `Nats.Transport.LeanIn.WebSocket.stream`.
- **Boundary:** the exported `WebSocket` adapter over a test-defined
  `LeanIn.Net.Transport` whose `sendAll` parses every masked client frame the
  adapter writes after the Upgrade into `(opcode, payload)` records in order.
- **Given:** `connect` returned a client.
- **When:** the caller invokes `stream.write` on a deterministic
  1,048,577-byte buffer (byte at index `i` is `i % 251`), then invokes
  `stream.write` on `ByteArray.empty`.
- **Then:** the first write returns `1_048_577`; the transport recorded exactly
  two client frames, both FIN-set masked binary frames (`opcode 0x2`); frame 0's
  unmasked payload has size 1,048,576 and equals input bytes `[0..1,048,576)`;
  frame 1's unmasked payload has size 1 and equals input byte `[1,048,576]`; no
  frames exist beyond those two after the empty write, and the empty write
  returns `0` without adding a frame (the parsed frame count remains 2).

**Why:** one oversized frame exceeds a peer's message bound, and a zero-length
data frame is an unnecessary message; splitting at the stated bound into
ordered complete binary messages keeps each write's octets and order visible
to the peer while an empty write contributes nothing.
