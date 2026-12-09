# The reconnect lifecycle is separately observable and its terminal shape is fixed

### TCP12a — NATS reports and reconnect lifecycle are independent

- **Actor:** an application caller holding one established plaintext
  `Nats.Transport.TCP.Client`, consuming its NATS event stream and its reconnect
  lifecycle on that same client.
- **Boundary:** that client's `Client.nextEvent`, `Client.waitClosedDetailed`,
  `Client.nextReconnectEvent?`, `Client.pollClosedDetailed`, and the caller's
  `Client.close`.
- **Given:** the scripted loopback peer positively parses connection 0's
  initial `CONNECT` before sending the recoverable
  `-ERR 'Invalid Subject'` on that connection, then answers replacement
  handshakes on connections 1 and 2. The fake clock's
  default zero jitter sample and `pingIntervalMs := 0` disable unrelated
  timing.
- **When:** after the caller observes `.report "Invalid Subject"` and
  `pollClosedDetailed = none` on the active client, it retains one
  `waitClosedDetailed` task, captures the fake clock's current arm cursor, and
  the peer write-half-closes connection 0. The caller races that same task
  against the first retry arm after the cursor, with no timeout or polling; it
  repeats the race from a fresh cursor on connection 1's loss.
- **Then:** the arm is selected while the retained task is still pending, the
  lifecycle yields `.reconnecting 1` with cause
  `.transport "the server closed the connection"`, and `pollClosedDetailed`
  stays `none`; after advancing to the arm's exact target and consuming
  `.reconnected`, the second loss again yields `.reconnecting 1` for the new
  outage. An explicit clean `Client.close` returns `.ok ()`, yields
  `.closed none 0`, resolves that same task as `none`, and makes
  `pollClosedDetailed` return `some none`. The earlier `.report` is a
  recoverable NATS report, distinct from the transport-loss assertion.
- **Why:** lifecycle status is a separate public stream; a recoverable server
  complaint leaves the transport wait pending, each recovery restarts the
  per-outage attempt count at one, and a clean close is the only terminal
  outcome here.

### TCP12b — one failed replacement ends the retained terminal wait with `noServers`

- **Actor:** a TCP application caller that retains one public
  `Nats.Transport.TCP.Client.waitClosedDetailed` task and does not poll
  reconnect events during one finite outage.
- **Boundary:** that same client's public `Client.waitClosedDetailed` and
  `Client.nextReconnectEvent?`.
- **Given:** the scripted loopback peer positively parses connection ID 0's
  initial `CONNECT` before loss. The plaintext client is configured with
  `connectTimeoutMs := 5000`, `maxReconnect := 1`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`, leaving
  `allowReconnect` and `retryOnFailedConnect` at their documented defaults.
  A fresh fake clock starts with its zero jitter sample.
- **When:** after that parsed `CONNECT` control, the caller starts the one
  retained terminal-wait task, captures the fake clock's current arm cursor,
  and the peer write-half-closes connection ID 0. The caller races that same
  task against the first retry arm after the cursor, with no timeout or
  polling. The arm wins; the caller leaves the reconnect-event mailbox unread,
  advances the fake clock only to that arm's exact target, and waits for the
  peer to accept connection ID 1. Its scripted greeting withholds `INFO` and
  immediately write-half-closes, and the caller does not advance the fake
  clock to the 5000 ms greeting deadline.
- **Then:** the retained task resolves as `.some .noServers`; the first
  `nextReconnectEvent?` poll on that same client returns an event whose
  `status` is `.closed (some .noServers) 1`; an immediate second poll returns
  `none`. The observed terminal event is the affirmative control for the same
  detector the second poll uses.
- **Why:** the terminal result and the terminal lifecycle event agree after a
  single failed replacement even when the caller never consumed the earlier
  reconnect event.

### TCP12c — three failed replacements end the retained terminal wait with `noServers`

- **Actor:** a TCP application caller that retains one public
  `Nats.Transport.TCP.Client.waitClosedDetailed` task and does not poll
  reconnect events during one finite outage.
- **Boundary:** that same client's public `Client.waitClosedDetailed` and
  `Client.nextReconnectEvent?`.  After the terminal completion the caller polls
  the mailbox once for the terminal event and immediately polls again to show
  that it is empty.
- **Given:** the scripted loopback peer positively parses connection ID 0's
  initial `CONNECT` before loss, then withholds `INFO` and write-half-closes on
  each replacement.  The plaintext client is configured with
  `connectTimeoutMs := 5000`, `maxReconnect := 3`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`, leaving
  `allowReconnect` and `retryOnFailedConnect` at their documented defaults.  A
  fresh fake clock starts with its zero jitter sample.
- **When:** after that parsed `CONNECT` control, the caller starts the one
  retained terminal-wait task, captures the fake clock's current arm cursor,
  and the peer write-half-closes connection ID 0.  The caller races that same
  task against the first retry arm after the cursor, with no timeout or
  polling.  If the public task settles before any retry arm, the caller retains
  that result and proceeds to the first mailbox poll.  Otherwise the arm wins;
  the caller leaves the reconnect-event mailbox unread, advances the fake clock
  only to that arm's exact target, and lets the peer accept connection ID 1,
  which withholds `INFO` and immediately write-half-closes.  The caller waits
  for the next retry arm before releasing it and accepting connection ID 2, and
  repeats that for the last arm and connection ID 3; each replacement fails at
  its no-`INFO` EOF before the following retry arm is released, and the fake
  clock is never advanced to a greeting deadline.  After connection ID 3's EOF
  the caller waits for no further arm, then polls the mailbox once.
- **Then:** the first `nextReconnectEvent?` poll on that same client returns an
  event whose `status` is `.closed (some .noServers) 3`, whose
  `coalescedEvents` is `3`, and whose `coalescedOverflow` is `false`.  Only
  after that first poll is the retained task's result asserted as
  `.some .noServers`, with its cause compared with the event's cause as fields
  on that same client.  An immediate second poll returns `none`.  The observed
  terminal event is the affirmative control for the same detector the second
  poll uses, and the attempt count and coalescing values are read from the
  parsed event.
- **Why:** three failed replacements distinguish the terminal `noServers` cause
  from the cause of the original loss and establish that the bounded
  latest-event slot retains the terminal event while folding the three unread
  lifecycle events it superseded.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` scripts the connections for these
scenarios: the recoverable `-ERR` and repeated losses TCP12a observes, and the
peer's write-half-close of connection 0.  For TCP12b it also scripts the
initial `INFO` on connection ID 0 and, on connection ID 1, a greeting that
withholds `INFO` and write-half-closes immediately.  For TCP12c it scripts the
initial `INFO` on connection ID 0 and a greeting that withholds `INFO` and
write-half-closes immediately on each of connection IDs 1, 2 and 3, so every
replacement fails at its no-`INFO` EOF.  The fake clock releases retry waits
at their recorded absolute targets and supplies the arm cursor and race.  The
Then values, not elapsed time, are asserted; bounded fixture waits are watchdogs.

`NatsTransportTest/ContractReconnectLifecycle.lean` drives the callers and
states the relations for `TCP12a`, `TCP12b` and `TCP12c`.

## Running

From the repository root, the focused TCP12a command is:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-lifecycle && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-lifecycle TCP12a'
```

The focused TCP12b command is:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-lifecycle && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-lifecycle TCP12b'
```

The focused TCP12c command is:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-lifecycle && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-lifecycle TCP12c'
```

`TCP12a`, `TCP12b` and `TCP12c` are the selectors the driver accepts; each runs
only its own scenario. Any other argument, or none, prints a usage error on standard
error and exits `2` without running a scenario. A passing run prints one `PASS`
line for the selected scenario and exits `0`. A scenario that does not hold
prints `FAIL` with the observation it made instead and the run exits `1`.