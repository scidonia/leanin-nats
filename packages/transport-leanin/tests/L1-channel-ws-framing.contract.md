# Raw WebSocket framing tolerance on a plain WebSocket listener

This contract drives no `Nats.Transport.LeanIn.Channel` object and no pump: it
opens a raw LeanIn loopback TCP connection to the plaintext WebSocket listener
of a real `nats-server` 2.15.3 (`websocket { no_tls: true }`), hand-builds the
RFC 6455 Upgrade and masked binary (opcode `0x2`) client frames, and reads the
server's WebSocket frames directly. The selector is a server-tolerance
observation, not a pump or trust-store guarantee.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The `wsf` selector
prints one `WSF|<relation>|PASS|…` or `WSF|<relation>|FAIL|…` line per relation
and ends with `WSF|result|PASS|3 relations` or
`WSF|result|FAIL|<n> of 3 relations failed`. It exits `0` when every relation
holds, `1` when a relation fails, and `2` when the broker, Upgrade or protocol
setup could not be reached.

Focused run, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel wsf'
```

## Setup

- **Actor:** a raw client speaking RFC 6455 and NATS protocol bytes itself.
- **Boundary:** one loopback TCP connection to a real `nats-server` 2.15.3
  plaintext WebSocket listener (`no_tls: true`), carrying a hand-built
  `HTTP/1.1` Upgrade request and masked binary WebSocket frames.
- **Given:** the broker's Upgrade answers `HTTP/1.1 101`; the server's
  post-upgrade `INFO` is consumed as a binary WebSocket frame; the raw client
  sends `CONNECT` and `PING` and reads the `PONG`; then sends
  `SUB wsf.subject 1` and `PING` and reads the second `PONG`. Each probe below
  runs on this same connection and sends a protocol `PING` after its split or
  batched frames, so the probe's `PONG` is the ordered sentinel that follows
  every delivery the probe caused.
- **Then:** the three relations below bind the server's returned application
  bytes on that connection.

## A1 — a split PUB header stays one message

- **When:** the raw client sends two consecutive masked binary WebSocket
  messages whose concatenated protocol bytes are
  `PUB wsf.subject 4\r\nabcd\r\n`: the first message carries
  `PUB wsf.subject ` and the second carries `4\r\nabcd\r\n`, then a third
  binary message carries `PING\r\n`.
- **Then:** after the probe baseline and up to the sentinel `PONG`, the server's
  response stream carries exactly one complete `MSG wsf.subject 1 4\r\nabcd\r\n`
  frame (`a1-mid-header`). The relation count binds absence of a duplicate or a
  truncated delivery, and the exact frame binds the full four-byte payload.

## A2 — a split PUB payload stays one message

- **When:** the raw client sends two consecutive masked binary WebSocket
  messages whose concatenated protocol bytes are
  `PUB wsf.subject 4\r\nabcd\r\n`: the first carries
  `PUB wsf.subject 4\r\nab` and the second carries `cd\r\n`, then a third
  binary message carries `PING\r\n`.
- **Then:** after the probe baseline and up to the sentinel `PONG`, the server's
  response stream carries exactly one complete `MSG wsf.subject 1 4\r\nabcd\r\n`
  frame (`a2-mid-payload`).

## B — batched PUB and PING answer in order

- **When:** the raw client sends one masked binary WebSocket message whose
  protocol bytes are `PUB wsf.subject 4\r\nabcd\r\nPING\r\n`.
- **Then:** after the probe baseline and up to the server's `PONG`, the
  response stream carries exactly one complete `MSG wsf.subject 1 4\r\nabcd\r\n`
  frame and that frame precedes `PONG\r\n` (`b-pub-ping-order`). The server may
  coalesce the `MSG` and `PONG` into one binary WebSocket message; the relation
  asserts the ordered concatenated protocol content, not the number of
  WebSocket messages.

## Recorded observations, not asserted

The probe was also observed on the same broker and build to:

- send its post-upgrade `INFO` immediately after the `101` as a **binary**
  (opcode `0x2`) WebSocket frame, not a text frame;
- accept `CONNECT {...}\r\n` over the raw path and emit a fresh `INFO`
  (`"connect_info":true`) after the first `PONG`;
- park its parser when a protocol payload has no terminating `\r\n`, replying
  nothing until the terminator arrives (`PUB wsf.subject 4\r\nabcd` sends no
  MSG), and surface a `PING\r\n` batched after an unterminated payload as the
  server log's `Client parser ERROR, state=41, i=17: proto='"PING\r"'` signature.

These are observations of `nats-server` 2.15.3's tolerance across WebSocket
message boundaries on this loopback listener; they do not establish a pump
behavior or a trust-store guarantee, and no relation in this contract depends
on them. The fresh-broker run of `wsf` observed a `101` Upgrade, a binary
`INFO` frame, and the three relations above passing against `nats-server`
2.15.3 with `websocket { no_tls: true }`.
