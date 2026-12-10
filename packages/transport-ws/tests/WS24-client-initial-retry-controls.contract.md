# A `ws://` client's initial-retry control decides whether a failed first handshake starts a retrying client

- **Actor:** a NATS application caller using the public `Nats.Transport.WS`
  client — `Client.start` (through the test-only
  `Client.Testing.startWithRecoveryClock` seam), `Client.nextReconnectEvent?`,
  and `Client.flush`.
- **Boundary:** the public startup and lifecycle results of those calls, and the
  loopback peer's accepted-connection count.
- **Given:** one scripted loopback WebSocket/NATS peer per row on `127.0.0.1` at
  a port the OS chooses, a fresh fake recovery clock per row, and the same
  public start boundary in three configurations:
  - *opt-in*: `retryOnFailedConnect := true`. The peer upgrades attempt one and
    withholds `INFO`; the fake clock releases that attempt's greeting deadline.
  - *default*: the field is omitted, so it is `false`. The peer withholds
    `INFO` on the same way to the greeting deadline; no replacement is scripted
    and none is permitted.
  - *terminal auth*: `retryOnFailedConnect := true`, and the peer answers its
    upgrade with a complete `INFO {"auth_required":true}` while the caller
    supplies no credential.
- **When:** the caller invokes the public start with that row's configuration,
  and then, only in the opt-in row, drives the lifecycle it returned.
- **Then:** in the opt-in row, public start returns `.ok client`; the caller
  pops `.reconnecting 1` with a retry-eligible transport cause before releasing
  the retry wait; the fake clock's retry arm is the fixed wait past its reading
  with a zero jitter sample; the peer accepts the replacement; `.reconnected`
  is the next lifecycle event; and a public `flush` is acknowledged. The peer
  accepted exactly two connections, the initial attempt and the replacement.
  In the default row, public start returns exactly the typed INFO-deadline
  failure, and the peer's live accept counter shows exactly one connection:
  the successful initial accept proves the detector while one accept
  establishes that no second attempt was made. In the terminal-auth row, public
  start returns exactly `.handshake .authRequired` and the peer's accept
  counter shows exactly one connection. A live client for an omitted or
  terminal configuration, a different error, a missing or reordered lifecycle
  event, an unexpected retry arm, a flush refusal, or a different accept count
  is a failure of this scenario, not accepted in its place.

**Why:** an application that wants an unreachable server to keep retrying at
startup must opt in, while the ordinary default and a credential the caller can
only supply itself stay terminal after one attempt; the peer's accept counter
is what makes "no second attempt" observable rather than inferred.

## Fixture

`NatsTransportWsTest/ContractReconnectPolicies.lean` — the scenario's local
peer and fake clock. The peer is built on the package's loopback WebSocket
server, numbers each accepted connection in acceptance order, and runs a
per-connection script: attempt one of the opt-in and default rows withholds
`INFO` and waits for the caller to close; the opt-in row's replacement sends
`INFO` and answers the final flush's `PING`; the terminal-auth row sends
`INFO {"auth_required":true}` and drains until the caller closes. The fake
recovery clock, supplied through `startWithRecoveryClock`, drives the initial
greeting deadline, the retry wait, and the replacement greeting deadline; it
samples zero jitter, records every arm with its kind and ordinal, and releases
exactly the arm the check names. Nothing retries before the opt-in row's
`.ok client` assertion, and no lifecycle decision reads a wall clock.

The harness's observation waits use `IO.monoMsNow` and short sleeps only to
bound how long the check watches the peer and the clock; they never advance
recovery, and a wait that runs out is a setup failure, not the expected failure
of this scenario. The check reaches no broker process, no other host, and no
filesystem beyond the temporary socket. Each row's peer is stopped in a
`finally` path and its client is closed once.

## Running

From the repository root:

    nix develop -c bash -c 'cd packages/transport-ws && timeout 300 lake env lean --run NatsTransportWsTest/ContractReconnectPolicies.lean c6'

A passing run prints `PASS` with the scenario's name and exits `0`. An
assertion failure prints `ASSERTION-FAILURE` with the row and the relation it
observed, and exits `1`; the decisive form is the opt-in public start returning
a refusal instead of `.ok client` with `.reconnecting 1`. A setup or watchdog
failure — an unobserved arm or event, a start that does not settle, or a
teardown failure — prints `SETUP-FAILURE` and exits `2`. The driver run without
a selector runs WS24 and WS25; the selector `c7` runs WS25 alone.
