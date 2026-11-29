# A recoverable server report reaches `nextEvent` with its exact text

- **Actor:** a NATS application using the WS client.
- **Boundary:** the public `Client.nextEvent`.
- **Given:** the deterministic event peer sends a valid `INFO` greeting and one
  recoverable `-ERR` carrying a distinctive text.
- **When:** the application calls `nextEvent`.
- **Then:** it returns `.report` with exactly that text, unchanged.

**Why:** a recoverable server report is the only way a caller learns about a
condition the server could continue past. A transport that drops the report ends
the caller's only channel for it; one that rewrites or truncates the wording
hides what the server actually said. Comparing the event's own field with the
text the peer's `-ERR` frame carried, rather than with a substring, keeps a
token-preserving near-miss from passing.

## Fixture

`NatsTransportWsTest/Checks.lean` — its existing `EventPeer` is the fixture: a
loopback WebSocket/NATS peer that completes the upgrade, sends one valid binary
`INFO`, reads the client's `CONNECT`, then sends one binary recoverable `-ERR`
with the configured text and holds the session open. The real broker's report
text depends on server configuration this suite does not install, so the peer is
what makes the exact-text relation deterministic and local.

`NatsTransportWsTest/ContractNextEvent.lean` drives the application's side and
states the relation.

## Running

From `packages/transport-ws`:

    timeout 60 nix develop -c lake env lean --run NatsTransportWsTest/ContractNextEvent.lean

A passing run prints one `PASS` line and exits `0`. An event that does not
arrive within the bounded wait, a client that ends before it, or an event whose
report text differs from the peer's prints `FAIL` with the observed event and
exits `1`.
