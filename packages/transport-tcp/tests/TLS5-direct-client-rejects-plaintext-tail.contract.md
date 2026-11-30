# A direct-TLS client refuses bytes after the plaintext `INFO`

### TLS5 — a plaintext suffix after `INFO` is refused before TLS, with no reinterpretation

- **Actor:** a NATS application using only the public `Nats.Transport.TCP`
  client.
- **Boundary:** `Nats.Transport.TCP.start` against a test-controlled loopback
  TCP peer.
- **Given:** a loopback peer on a port the OS chooses that sends one plaintext
  `INFO {"max_payload":1048576,"tls_required":false}` line followed by a
  plaintext protocol suffix (`PUB tls.tail 4` and its body) in a single
  socket write, then records every byte the target sends; the application's
  configuration selecting TLS and naming the peer's loopback host and port; and
  the same run's two detectors over the peer's recorded bytes — a TLS
  handshake-record test and a `CONNECT` line parser — which must first
  recognize, on separate control connections, a valid TLS record header and a
  valid `CONNECT` line before the target's two absences are checked.
- **When:** the application calls `start` once with that configuration.
- **Then:** `start` returns `.error (.transport message)` where `message`
  contains the explicit pre-TLS tail diagnostic (that bytes followed the
  `INFO` line and were refused rather than treated as TLS); the control
  connections are both recognized by the same detectors; and the target
  connection sent neither a TLS handshake record nor a `CONNECT`, so the suffix
  was not discarded and reinterpreted as ciphertext, and no protocol byte was
  sent after the refusal. A successful start, a typed TLS `connect`/`timeout`
  failure, any other `ClientError.transport` text, a missing detector control,
  a target `ClientHello`, and a target `CONNECT` are each a failure of this
  scenario, not accepted in its place.
- **Why:** the server must not send plaintext NATS data before the handshake,
  and a client that quietly skipped or reinterpreted such bytes could carry its
  `CONNECT` over an unintended stream; the refusal must name the tail rather
  than report a generic socket failure.

## Fixture

`NatsTransportTest/DirectTlsFixture.lean` — `TlsTailPeer`, a plain loopback
listener that hands the greeting and suffix to the socket in one write and
records the target's subsequent bytes. Later connections serve as detector
controls: one carries a literal TLS record header, one a literal `CONNECT`
line, and the peer classifies both with the same functions it applies to the
target's bytes.

Nothing here reaches a broker, another host, or a network outside loopback. The
listener and its connections exist only while the run does.

`NatsTransportTest/ContractTlsPlaintextTail.lean` drives the application and
states the relations.

## Running

From `packages/transport-tcp`:

    nix develop -c lake build nats-transport-tcp-contract-tls-plaintext-tail
    nix develop -c timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-plaintext-tail

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead, and the run exits `1`.
