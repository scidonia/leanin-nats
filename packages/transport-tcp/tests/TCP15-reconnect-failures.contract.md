# Retryable and terminal server errors stay distinct

### TCP15a — an authorization error retries once and the same class after a successful recovery is retryable again

- **Actor:** a TCP application caller holding a started Client.
- **Boundary:** the public `Client.nextReconnectEvent?` lifecycle stream; the
  fake peer's accepted-connection count and parsed `CONNECT` trace; and the fake
  clock's recorded retry arm.
- **Given:** the fake loopback peer accepts connection 0 and sends
  `-ERR 'Authorization Violation'\r\n`. The fake clock starts at `t = 0` with
  `connectTimeoutMs := 5000`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`; the initial greeting read
  publishes its `5,000` preface arm, and the zero heartbeat interval publishes
  no heartbeat arms. The peer scripts a valid replacement `INFO` on connection
  1, and after the replacement's `.reconnected` it sends a server `PING` and
  waits for the client's `PONG`. The same selector also sets up the
  unknown-error control described below.
- **When:** the caller reads the initial error, observes
  `.reconnecting 1`, releases exactly the recorded retry arm, waits for the
  replacement handshake's public `.reconnected`, the peer sends a server
  `PING` and observes the client's `PONG`, and then the peer sends the same
  `-ERR 'Authorization Violation'\r\n` on connection 1.
- **Then:** the next public lifecycle event is
  `.reconnecting 1 (.transport "Authorization Violation")`. The PING/PONG
  exchange is positive server traffic proving the replacement is live; recovery
  reset the retry counter and the remembered authorization class, so this later
  same-class error starts a fresh retry sequence instead of closing. A merely
  sent replacement `CONNECT` is not enough: the auth-nkey wrong-credential case
  must still terminate. The pre-fix snapshot, which remembers the retry by raw
  text and does not clear it on recovery, emits
  `.closed (some (.transport "Authorization Violation"))` instead — the
  assertion-level red at this Then.
- **Why:** Go retries an authorization failure once per outage; a successful
  replacement handshake plus a positive server frame proves the outage is over,
  so the next authorization failure in that class is retried again rather than
  terminal. The positive frame distinguishes a recovered connection from one
  whose credential the broker is about to refuse.

The same selector also runs the unknown-error control as an independent
case: the peer's `waitAccepted 1` must affirmatively find the initial
connection before the peer sends `-ERR 'Unknown Protocol Operation'\r\n`. The
public terminal snapshot must then be exactly
`some (some (.transport "Unknown Protocol Operation"))`, and the same
accepted-count detector must confirm exactly one accepted connection. The
control is observed even when the auth subcase's assertion is red, so its
outcome is reported by the same command.

### TCP15b — a repeated authorization error inside one read reaches the caller as a terminal close

- **Actor:** a TCP application caller holding a started Client.
- **Boundary:** the public `Client.pollClosedDetailed` snapshot.
- **Given:** the fake loopback peer accepts the initial connection and writes the
  exact two identical frames `-ERR 'Authorization Violation'\r\n` twice.  The
  test-only read adapter collects the connection's own reads until they equal
  that exact target and returns the buffer once, so both frames reach the
  unchanged parser together; it confirms the target before returning it.
  `pingIntervalMs` is `0`, the fake retry clock is held so no retry can race,
  and the peer stays open.  The peer's observation of the client's own FIN on
  connection 1 is the settle barrier, not the outcome.
- **When:** after target confirmation and that FIN, the caller invokes
  `Client.pollClosedDetailed` once.
- **Then:** the snapshot is exactly
  `some (some (.transport "Authorization Violation"))` — the terminal close
  carrying the error text both identical frames carried.  The repeat supersedes
  the first frame's retry request rather than leaving the client reconnecting.
- **Why:** the authorization class is retried at its first occurrence, but a
  second occurrence in the same class inside one read must still reach the
  caller as a terminal close, whatever the wording.

### TCP15c — different wording in the same authorization class terminates with the second text

- **Actor:** a TCP application caller holding a started Client.
- **Boundary:** the public `Client.nextReconnectEvent?` lifecycle stream and the
  public `Client.pollClosedDetailed` snapshot.
- **Given:** the fake loopback peer accepts the initial connection and writes
  two exact `-ERR` frames in one read:
  `firstText := "Authorization Violation"` and
  `secondText := "Authorization Violation: second"`. Both are in the same class
  because `Nats/Connection.lean` classifies the `Authorization Violation` prefix
  and reports that class through the typed `.authFailure` effect. The test-only
  read adapter confirms both complete frames' bytes before returning them once
  to the unchanged parser. The fake retry clock is held, so a retry cannot dial
  and hide the pre-fix outcome.
- **When:** after target confirmation and after consuming the prior lifecycle
  events, the caller waits for the next public lifecycle event.
- **Then:** the event is
  `.closed (some (.transport "Authorization Violation: second")) _` — the
  terminal close carrying the second occurrence's own text — and
  `Client.pollClosedDetailed` is exactly
  `some (some (.transport "Authorization Violation: second"))`. On the pre-fix
  snapshot the raw-text comparison sees different wording and yields a
  retry/reconnecting outcome rather than this terminal result, so the status
  assertion itself is the red.
- **Why:** the authorization class, not the exact message text, decides that a
  repeated failure terminates; the terminal close must still carry the text of
  the occurrence that ended the client.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` scripts the error texts and
counts accepted connections. It also provides the race-safe fake clock with its
recorded arms and `waitNextArm`/`advanceTo` controls.  For TCP15a the caller
releases exactly the first retry arm after the initial `.reconnecting 1`; for
TCP15b and TCP15c the fake retry clock stays held.

`NatsTransportTest/ContractReconnectFailures.lean` drives the caller and states
the relation.  TCP15a runs its auth subcase and the unknown-error control even
when the auth assertion is red.  TCP15b and TCP15c share the exact-target read
adapter and its confirmation as the synchronization seam; the peer fixture's
`sendRaw`, `awaitClientFin`, `waitAccepted` and `accepted` are unchanged.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-failures && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-failures'
```

With no argument the run executes TCP15a, TCP15b and TCP15c in order.  Passing
`TCP15a`, `TCP15b` or `TCP15c` as the sole argument runs only that scenario; any
other argument is invalid.

Exit `0` means every relation held.  Exit `1` means a scenario's assertion did
not hold: the run prints the observation it made instead, and TCP15a's
post-recovery event or TCP15c's terminal status is that failure's decisive
form.  Exit `2` is a setup, positive-control or watchdog failure, including a
bounded wait expiring without the outcome it guards, a teardown `Client.close`
returning an error or raising, and a post-start action that raises.  A cleanup
diagnostic is appended to the primary outcome without changing it.  Exit `3` is
an invalid selector.  With no argument the run exits `2` if any scenario
reported a setup failure, otherwise `1` if any failed an assertion, otherwise
`0`.
