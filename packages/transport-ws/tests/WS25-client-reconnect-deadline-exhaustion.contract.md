# A `ws://` client's reconnect budget is exhausted when every replacement misses its `INFO` deadline

- **Actor:** a NATS application caller using the public `Nats.Transport.WS`
  client — `Client.start` (through the test-only
  `Client.Testing.startWithRecoveryClock` seam) and
  `Client.nextReconnectEvent?`, awaiting the client's terminal result through
  that lifecycle stream.
- **Boundary:** the public lifecycle event sequence the caller pops, and the
  loopback peer's accepted-connection count.
- **Given:** one scripted loopback WebSocket/NATS peer on `127.0.0.1` at a port
  the OS chooses, and a fake recovery clock. The configuration sets
  `allowReconnect := true` and `maxReconnect := 2`. The peer completes the
  initial `INFO`/`CONNECT` dialogue, reads the caller's `CONNECT` line, and
  then drops that established session. Each replacement connection completes
  the WebSocket upgrade but withholds `INFO` until its own
  `connectTimeoutMs` greeting deadline.
- **When:** the caller consumes lifecycle events and releases the fake clock's
  arms in the order the record names: it pops `.reconnecting 1` before releasing
  the first retry arm; each replacement's greeting deadline is then released
  independently; it pops `.reconnecting 2` before releasing the second retry
  arm and the second replacement's greeting deadline.
- **Then:** the observed sequence is exactly `.reconnecting 1` with a
  retry-eligible transport cause, then `.reconnecting 2`, then the terminal
  `.closed (some .noServers) 2`. Every released retry arm is the fixed wait
  past the fake clock's reading with a zero jitter sample, and every released
  greeting deadline is the configured `connectTimeoutMs` past it. The peer
  accepted exactly three connections: the initial session and the two
  replacements. `ClientError.noServers` names the exhausted budget and `2` is
  the attempt count. No third retry, no fourth attempt, a different terminal
  cause or attempt count, a coalesced or reordered event, or a refusal at the
  initial start is a failure of this scenario, not accepted in its place.

**Why:** the retry budget bounds an outage, and an attempt that never receives
its greeting must count against that budget rather than retry forever; the
public lifecycle stream must end with the exhausted-budget cause and the exact
number of attempts, and the peer must see no attempt past the budget.

## Fixture

`NatsTransportWsTest/ContractReconnectPolicies.lean` — the scenario's local
peer and fake clock. The peer is built on the package's loopback WebSocket
server, numbers each accepted connection in acceptance order, sends the
initial connection one valid `INFO`, drops the carrier after reading that
connection's `CONNECT`, and withholds `INFO` on every replacement until the
caller closes. The fake recovery clock, supplied through
`startWithRecoveryClock`, drives each retry wait and each attempt's independent
greeting deadline; it samples zero jitter, records every arm with its kind and
ordinal, and releases exactly the arm the check names, so no recovery decision
reads a wall clock. The initial attempt's greeting arm is left in place, and
the check releases the replacements' arms by their recorded ordinals, so the
arm released is always the one the attempt under observation armed.

The harness's observation waits use `IO.monoMsNow` and short sleeps only to
bound how long the check watches the peer and the clock — including a short
settle after the terminal event that gives a stray fourth attempt a chance to
appear. They never advance recovery, and a wait that runs out is a setup
failure, not the expected failure of this scenario. The check reaches no broker
process, no other host, and no filesystem beyond the temporary socket. The peer
is stopped in a `finally` path and the scenario closes its client once after
the observed terminal event; the ended client's own `.noServers` cause is the
expected answer to that close.

## Running

From the repository root:

    nix develop -c bash -c 'cd packages/transport-ws && timeout 300 lake env lean --run NatsTransportWsTest/ContractReconnectPolicies.lean c7'

A passing run prints `PASS` with the scenario's name and exits `0`. An
assertion failure prints `ASSERTION-FAILURE` with the relation it observed, and
exits `1`; the decisive base form is the first expected `.reconnecting 1`
assertion meeting the base client's observed terminal `.closed` event instead.
A setup or watchdog failure — an unobserved arm or event, a start that does not
settle, or a teardown failure — prints `SETUP-FAILURE` and exits `2`. The driver
run without a selector runs WS24 and WS25; the selector `c6` runs WS24 alone.
