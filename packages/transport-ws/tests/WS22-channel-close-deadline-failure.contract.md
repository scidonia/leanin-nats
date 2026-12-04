# Closing an idle channel surfaces a withheld close reply as a deadline failure

- **Actor:** a caller holding a public `Nats.Transport.WS.Channel`.
- **Boundary:** the public `Channel.close`.
- **Given:** a deterministic loopback peer completes the RFC 6455 upgrade and
  parses the client's frames; no receive has been started, and the channel is
  configured with a short close bound. The peer records the client's CLOSE
  frame and withholds its own CLOSE reply while keeping the session open.
- **When:** the caller invokes `Channel.close`.
- **Then:** the caller observes the close deadline failure: the close raises a
  failure that identifies the expired deadline, no sooner than the configured
  bound elapsed and within the check's own bound. The peer's recorded CLOSE
  frame is the affirmative control.

  A close that returns normally, that reports an unrelated failure, or that
  reports the deadline before the bound could have expired does not satisfy
  the outcome. The withheld reply is what makes the deadline the only cause
  available: with no answering CLOSE frame the handshake cannot complete.

**Why:** a close the peer silently ignores must not look like a clean shutdown.
If the deadline is treated as a completed close, the caller believes the session
ended with a closing handshake when the peer never answered it, and a caller
that needs to report or retry a failed teardown has nothing to report. The
configured bound is the caller's only escape from a peer that stops answering,
so the failure must identify that bound and reach the caller.

## Fixture

`NatsTransportWsTest/ContractChannelCloseDeadline.lean` — a loopback WebSocket
peer on `127.0.0.1` and an OS-chosen port. The peer completes the RFC 6455
upgrade through the package's own frame and handshake modules, reads the
client's masked frames, records the first CLOSE frame it parses, and then
withholds its own CLOSE reply, leaving the session open until the check's
teardown. It reaches no broker and no network outside loopback.

## Running

From `packages/transport-ws`:

    nix develop -c lake env lean --run NatsTransportWsTest/ContractChannelCloseDeadline.lean

A passing run prints one `PASS` line and exits `0`. A close that returns
normally, reports a failure that does not identify the expired close deadline,
or reports it before the configured bound elapsed prints `FAIL` with the
outcome the check observed instead, and the run exits `1`.
