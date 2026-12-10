# A `ws://` client's reconnect budget is exhausted when every replacement misses its `INFO` deadline

- **Actor:** a NATS application caller using the public `Nats.Transport.WS`
  client — `Client.start` (through the test-only
  `Client.Testing.startWithRecoveryClock` seam) and
  `Client.nextReconnectEvent?`, awaiting the client's terminal result through
  that lifecycle stream.
- **Boundary:** the public lifecycle event sequence the caller pops, the
  injected fake clock's scheduled retry arms and pending retry ordinals, and
  the loopback peer's accepted-connection count.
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
**Then:** The observed sequence is exactly `.reconnecting 1` with a
retry-eligible transport cause, then `.reconnecting 2`, then the terminal
`.closed (some .noServers) 2`. The peer's accept counter is read at each causal
barrier and must be exact: one accepted connection before the first retry wait
is released, two before the first replacement's greeting deadline is released,
and three before the second replacement's. One detector reads a single
mutex-protected snapshot of the fake clock: the total number of retry arms it
has scheduled and the ordinals of the retry arms still pending. It is
positively controlled before each retry release — `(1, [0])` before the first
and `(2, [1])` before the second; the second retry arm is scheduled only once
the first replacement's greeting deadline has expired, so that control is read
when the arm is pending and before it is released. The two released retry waits
use the configured fixed wait with zero jitter, and both replacement greeting
deadlines use the configured `connectTimeoutMs`. At the instant the terminal
event is consumed the counter reads exactly three accepted connections and the
detector reads `(2, [])`: exactly the two released retry arms were ever
scheduled and neither remains pending. A full bounded 250 ms post-terminal
peer-accept observation then runs for its whole window, never stopping when
three connections are already present, and the counter still reads exactly the
initial session and the two replacements — never a fourth — while the detector
still reads `(2, [])`. That 250 ms window bounds only the peer-accept
observation; it is never evidence that no retry arm remains, which is the
detector's reading alone. A third scheduled retry arm, a pending retry wait at
the terminal event, a fourth accepted connection, a different terminal cause or
attempt count, a coalesced or reordered event, or refusal at initial start
fails this scenario.

**Why:** the retry budget bounds an outage, and an attempt that never receives
its greeting must count against that budget rather than retry forever; the
public lifecycle stream must end with the exhausted-budget cause and the exact
number of attempts, and the peer must see no attempt past the budget.

## Fixture

`./NatsTransportWsTest/ContractReconnectPolicies.lean` — the scenario's local
peer and fake clock. The peer is built on the package's loopback WebSocket
server, numbers each accepted connection in acceptance order, sends the
initial connection one valid `INFO`, drops the carrier after reading that
connection's `CONNECT`, and withholds `INFO` on every replacement until the
caller closes. The fake recovery clock, supplied through
`startWithRecoveryClock`, drives each retry wait and each attempt's independent
greeting deadline; it samples zero jitter, tracks each retry arm under one
mutex as a total-scheduled count plus the pending retry ordinals, and releases
exactly the arm the check names, so no recovery decision reads a wall clock.
The initial attempt's greeting arm is left in place, and the check releases the
replacements' arms by their known ordinals, so the arm released is always the
one the attempt under observation armed.

The harness's observation waits use `IO.monoMsNow` and short sleeps only to
bound how long the check waits for setup, a lifecycle event, a retry arm to be
scheduled, or a causal barrier's accept to arrive. They never advance recovery,
and a wait that runs out is a setup failure, never the expected failure of this
scenario. The post-terminal accept window is itself the observation: it samples
for the full bound and does not stop when the third connection is already
counted. The check reads the exact accept count before each release, reads the
retry-arm detector at the terminal event, and reads both again after the full
window. The check reaches no broker process, no other host, and no filesystem
beyond the temporary socket. The peer is stopped in a `finally` path and the
scenario closes its client once after the observed terminal event; the ended
client's own `.noServers` cause is the expected answer to that close.

## Running

From the repository root:

    nix develop -c bash -c 'cd packages/transport-ws && timeout 300 lake env lean --run ./NatsTransportWsTest/ContractReconnectPolicies.lean c7'

A passing run prints `PASS` with the scenario's name and exits `0`. An
assertion failure prints `ASSERTION-FAILURE` with the relation it observed, and
exits `1`; the decisive base form is the first expected `.reconnecting 1`
assertion meeting the base client's observed terminal `.closed` event instead.
A setup or watchdog failure — an unobserved arm or event, a start that does not
settle, or a teardown failure — prints `SETUP-FAILURE` and exits `2`. The driver
run without a selector runs WS24 and WS25; the selector `c6` runs WS24 alone.
