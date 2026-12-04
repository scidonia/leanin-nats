# A detailed close reports a peer's withheld close reply as a typed transport deadline failure

- **Actor:** a caller holding a public `Nats.Transport.WS.Channel`.
- **Boundary:** the public `Channel.closeDetailed`.
- **Given:** a deterministic loopback peer completes the RFC 6455 upgrade and
  parses the client's frames; no receive has been started, and the channel is
  configured with a short close bound. The peer records the client's CLOSE
  frame and withholds its own CLOSE reply while keeping the session open.
- **When:** the caller invokes `Channel.closeDetailed`.
- **Then:** the call returns the typed close failure `.error (.transport
  message)` — not `.ok ()` and not `.error (.tls …)` — where `message` contains
  the production rendering of `TransportStd.Error.toString .deadlineExpired`.
  The failure is reported no sooner than the configured bound elapsed and
  within the check's own observation bound. The peer's recorded CLOSE frame is
  the affirmative control.

  The outcome is the returned typed result: a close that raises an exception
  instead of returning it, that returns `.ok ()`, or that reports the failure
  through the `.tls` variant does not satisfy the outcome. The withheld reply
  is what makes the expired deadline the only cause available: with no
  answering CLOSE frame the close handshake cannot complete.

**Why:** a close the peer silently ignores must not look like a clean shutdown.
When the typed result is lost or its category flattened, a background shutdown
cannot preserve the primary cause of the failed teardown, and a caller that
needs to report or retry the failure has nothing to report. The configured
bound is the caller's only escape from a peer that stops answering, so the
detailed route must return that bound's expiration as a transport failure.

## Fixture

`NatsTransportWsTest/ContractChannelCloseDetailedDeadline.lean` — a loopback
WebSocket peer on `127.0.0.1` and an OS-chosen port. The peer completes the
RFC 6455 upgrade through the package's own frame and handshake modules, reads
the client's masked frames, records the first CLOSE frame it parses, and then
withholds its own CLOSE reply, leaving the session open until the check's
teardown. It reaches no broker and no network outside loopback.

## Running

From `packages/transport-ws`:

    nix develop -c lake env lean --run NatsTransportWsTest/ContractChannelCloseDetailedDeadline.lean

A passing run prints one `PASS` line and exits `0`. A detailed close that
returns normally, reports a typed TLS failure, reports a transport failure that
does not identify the expired close deadline, or reports it before the
configured bound elapsed prints `FAIL` with the outcome the check observed
instead, and the run exits `1`.
