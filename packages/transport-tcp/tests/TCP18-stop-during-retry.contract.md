# Stop operations during an active retry

### TCP18a — drain during an active retry reports `ClientError.reconnecting`

- **Actor:** a TCP caller using public `Client.start`,
  `nextReconnectEvent?`, `drain` and `pollClosedDetailed`.
- **Boundary:** the drain result and the immediate terminal poll.
- **Given:** the scripted peer accepts connection 1, completes the ordinary
  `INFO`/`CONNECT` exchange, then closes it; the public attempt-1 reconnect
  event has been observed and the fake clock has armed its wait.
- **When:** the caller calls `drain` while that retry is active and observes its
  result, then immediately polls the terminal state.
- **Then:** drain closes the Client and returns the typed
  `ClientError.reconnecting` with the exact message
  `nats: connection reconnecting`; the immediately following
  `pollClosedDetailed` reports the same terminal cause.
- **Why:** a drain during reconnect cannot complete; the caller must see the
  reconnecting refusal rather than an ordinary transport result or a false
  success.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` provides the scripted peer,
the accepted-connection counter and the fake clock.

`NatsTransportTest/ContractReconnectStop.lean` drives the caller and states the
relations.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-stop && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-stop'
```

A passing run prints one `PASS` line per scenario and exits `0`. A scenario that
does not hold prints `FAIL` with the observation it made instead and the run
exits `1`. 
