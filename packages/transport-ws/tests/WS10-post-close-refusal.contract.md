# A command after close is refused with the closed phase and sends nothing

- **Actor:** a NATS application using a WS client.
- **Boundary:** the public `Client.publish`, and the loopback peer's recorded
  command stream and raw command byte count.
- **Given:** a pre-close control publication on one subject was observed by the
  peer and acknowledged by a flush, the application has closed the client, and
  the peer's command-line and byte snapshots were taken after that close.
- **When:** the application calls `Client.publish` on a different subject.
- **Then:** the result is exactly a command-phase error whose phase is
  `.closed _`, and the peer's command line list and command byte count are
  unchanged from the values taken before that call.

**Why:** a closed client that accepts a publish reports a command it cannot
perform, and a caller that trusts the success loses the message. The refusal
must name the closed phase, because that is the condition the caller can act on;
a generic transport error, or a success, tells the caller something else
happened. The peer's own observation is what makes "nothing was sent"
affirmative: the pre-close `PUB` and flush `PING` prove the recording path sees
the client's commands and the byte counter works, so an unchanged count and line
list after the call mean the refused command produced no wire output, including
a partial write that never became a complete line.

## Fixture

`NatsTransportWsTest/ContractLifecyclePeer.lean` — its `RecordingPeer` is a
WebSocket listener bound to `127.0.0.1` on a port the OS chooses. It accepts the
upgrade through `leanws`'s server side, writes one binary `INFO` greeting, reads
the client's binary NATS commands, records every complete command line in
order, counts every binary command byte it received, skips a `PUB` body by its
declared length, and answers each `PING` with `PONG`. It reaches no broker
process and no other host.

`NatsTransportWsTest/ContractPostCloseRefusal.lean` drives the application's
side and states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractPostCloseRefusal.lean

A passing run prints one `PASS` line and exits `0`. A missing control `PUB` or
flush `PING`, a post-close publish that returns success or a phase other than
`.closed _`, a `PUB` line for the refused subject, or any change in the peer's
line list or command byte count prints `FAIL` with the observed result and the
peer's recorded lines, and exits `1`.
