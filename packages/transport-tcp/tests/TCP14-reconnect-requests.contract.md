# A pending request keeps its inbox and returns the replayed reply

### TCP14a — a pending request keeps its inbox and returns the replayed reply

- **Actor:** a caller with one pending public Request.
- **Boundary:** that Request call's own result, plus the fake peer's parsed,
  connection-tagged `PUB`/`SUB` commands and the fake clock's observed wait
  arms.
- **Given:** a loopback plaintext fake peer and a Client started with
  `Client.Testing.startWithFetchClock`, `pingIntervalMs := 0`,
  `reconnectWaitMs := 200` and `reconnectJitterMs := 0`. The caller submits one
  public `Client.request "svc" "ask" 10000`, and the peer positively parses the
  original connection-0 `PUB` bound to subject `"svc"`, its reply inbox and the
  payload `"ask"`. The caller takes a fresh retry cursor.
- **When:** the peer closes connection 0 and the caller races the same Request
  task against the first arm after that cursor. If that arm is the Request's own
  `10000` ms timer (optional, depending on arm publication order), the caller
  consumes it and races once more against the next arm. It does not wait for the
  Client FIN, and it does not wait a timed interval in place of that race.
- **Then:** on the pre-fix baseline there is no reconnect loop and no `200` ms
  retry arm; the EOF ends the engine, so the public Request settles `.closed
  (some "the server closed the connection")` before any replacement wait. That
  settlement is loss control, and the exact-reply Then fails because the same
  Request call returned that close instead of the reply. On the fixed path the
  observed arm is `200` and the Request task is still pending; only then is that
  arm released, the peer accepts the replacement connection and parses the
  replay of the request's exact inbox `SUB`, the caller sends the reply on that
  parsed SID, and the same Request call returns exactly that reply. The
  original `PUB` detector sees exactly one `PUB` for subject `"svc"` across both
  connections, so no reissue and no automatic request `PUB` appears. The
  `10000` ms timer arm is skipped at most once and is not a failure; any other
  arm target, watchdog expiry and setup failure are not the red.
- **Why:** recovery restores the live reply route without reissuing a request
  the server may already have accepted.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` parses request PUBs with their
reply inboxes, replies on the parsed inbox SID, and records the replay order.
The fake clock records every absolute wait target and publishes every arm;
`FakeClock.raceWithArm` selects the same Request task against the first arm
after the fresh retry cursor. When the Request's own `10000` ms timer arm is the
first arm observed, the driver consumes it by advancing the cursor past that
position and races once more. Bounded watchdogs bound only waits for signals —
the original PUB parse, replacement acceptance, the replayed `SUB` and the
eventual reply — never the outcome itself; no `Then` uses elapsed time.

`NatsTransportTest/ContractReconnectRequestsTcp14a.lean` drives the caller and
states the relations.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-requests-tcp14a && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14a TCP14a'
```

A passing run prints TCP14a's `PASS` line and exits `0`. A scenario that does
not hold prints `FAIL` with the observation it made instead and the run exits
`1`. An unknown selector is rejected with exit `2` before any scenario runs.
