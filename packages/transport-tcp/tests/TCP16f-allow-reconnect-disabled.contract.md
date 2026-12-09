# AllowReconnect=false ends a stale heartbeat instead of retrying

### TCP16f — a disabled client refuses a publish after its stale threshold

- **Actor:** a caller configuring the public TCP Client's `allowReconnect`.
- **Boundary:** public `Client.publish`, `Client.waitClosedDetailed`,
  `Client.pollClosedDetailed`, `Client.nextReconnectEvent?`, and the fake
  peer's parsed CONNECT and accepted-connection observations.
- **Given:** on each of the plaintext `nats://` and verified `tls://` routes,
  one same-peer run. An `allowReconnect=false` client and a default-true client
  each use `pingIntervalMs=120000` and `maxPingsOut=2` on a fake clock, and the
  peer withholds `PONG`s. The route snapshots `Peer.accepted` before a client's
  first connection and binds the default client's replacement to the next
  count with `Peer.waitAccepted`.
- **When:** the caller releases each heartbeat firing up to the stale threshold
  (`maxPingsOut + 1` firings), the client's own FIN ends that interval, and the
  caller publishes `stale-probe`; then the default-true client is driven
  through the same missed-`PONG` cause and its registered retry wait is
  released.
- **Then:** the disabled publish is exactly `.error .staleConnection` with
  message `nats: stale connection`; `waitClosedDetailed` and
  `pollClosedDetailed` both carry that same typed cause; and no second
  connection is accepted within a bounded check. On the same peer the default
  client accepts a publish while reconnecting, `nextReconnectEvent?` yields
  `.reconnecting 1 .staleConnection`, and after the retry wait is released
  `Peer.waitAccepted` observes the replacement connection and its parsed
  CONNECT. The accepted-count detector is negative over the disabled interval
  and positive for the default client's initial and replacement connections.
- **Why:** a disabled client's missed-`PONG` loss is terminal and typed, while
  the same cause on a default client is a reconnect event followed by an
  actual dial.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` scripts the `INFO` greetings,
withholds `PONG`, records every parsed command against its connection, counts
accepted connections and holds the fake clock; a wait is released only at its
recorded target.  The verified `tls://` route uses the authority that fixture
generates.  No `Then` uses elapsed time.

`NatsTransportTest/ContractReconnectHeartbeatTcp16f.lean` drives both routes
and states the relations; each route runs its disabled case and its
default-true control on the same peer.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16f && lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16f TCP16f'
```

The driver accepts no argument or the selector `TCP16f`, runs both routes even
when the first fails, and labels each route in its output.  A passing run
prints one `PASS` line per route and exits `0`.  A route that does not hold
prints `FAIL` with the observation it made instead and the run exits `1`.  An
unrecognised selector prints its usage and exits `2`.
