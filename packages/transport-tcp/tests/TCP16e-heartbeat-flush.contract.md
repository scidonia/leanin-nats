# TCP16e — a heartbeat PONG cannot settle a later public flush

### TCP16e — a heartbeat PONG cannot settle a later public flush

- **Actor:** an application caller using only the public `Client.flush` of a
  started client, independently on plaintext `nats://` and verified direct TLS
  `tls://`.
- **Boundary:** on each route, the submitted flush task's pending/finished
  state through one `IO.hasFinished` test of that same task, and the route's own
  fake peer's parsed, same-connection PING/PONG trace. No internal
  Session/Connection call is a scenario action.
- **Given:** each route starts its own loopback fake peer, its own fake clock
  and its own `Client`; the plaintext route configures no TLS, and the TLS route
  trusts only the fixture's generated certificate authority and verifies the
  peer certificate. The peer withholds every `PONG` (`setAutoPong false`) and
  positively parses the client's `CONNECT` on connection 0. The default
  120,000 ms heartbeat interval registers on the fake clock at exactly
  120,000 ms, is released at that recorded target, and the peer positively
  parses exactly one heartbeat `PING` on connection 0. Nothing is released by
  elapsed time, and no `Then` uses a timeout as its outcome.
- **When:** the caller submits public `Client.flush` as a task, signals that
  submission, and the peer parses the next client `PING` on that same
  connection, which follows the heartbeat `PING` in the parsed trace. The peer
  sends `PONG1` (the reply owed to the heartbeat `PING`), then sends its own
  `PING` and requires the client's parsed `PONG` as a read-loop barrier. Only
  then does it send `PONG2` (the reply owed to the flush `PING`).
- **Then:** after the barrier, the driver's same `IO.hasFinished` test on the
  submitted flush task finds it still pending. After `PONG2`, that same test
  finds the same task finished with `.ok ()`. The flush task is still pending
  when the peer parses its `PING`, so the trace and the submission signal bind
  that post-submission `PING` to this flush without concatenating tokens.
  Each route runs and reports under its own label in one invocation, and the
  second route still runs when the first fails.
- **Expected failure:** where the heartbeat `PING` is written without a
  purpose-tagged entry, `PONG1` settles the pending flush. Each route then
  reaches its own pending-result `Then` and fails there because the same flush
  task is already finished; the run still sends `PONG2` and performs the
  post-`PONG2` positive observation. A missing heartbeat or flush `PING`, a
  lost read barrier, a watchdog expiry, a build failure or a setup error is not
  this assertion.
- **Why:** the wire `PING` carries no identifier, so a heartbeat `PONG` must be
  consumed by the heartbeat's own purpose entry rather than satisfying a flush
  issued later in FIFO order.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, parses `CONNECT`, `PING` and `PONG` per connection in command order, and
scripts server `PING`/`PONG` writes on a chosen connection. It can stop
answering a client `PING`, so a withheld `PONG` is observed as its absence from
the trace rather than as elapsed time. Its fake clock records absolute wait
targets and releases a wait only at its recorded target. For TLS the peer
generates the certificate authority and a server certificate for
`127.0.0.1`, and the client's TLS configuration trusts that authority, so the
handshake is verified rather than bypassed.

`NatsTransportTest/ContractReconnectHeartbeatTcp16e.lean` drives the two route
cases under the labels `TCP16e (nats://)` and `TCP16e (verified tls://)`. It
accepts no argument or the selector `TCP16e`, and rejects any other argument
with a nonzero status before either route runs.

## Running

From the repository root:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16e && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16e TCP16e'
```

A run prints one `RUN`/`PASS` or `RUN`/`FAIL` pair per route and exits `0` only
when both cases hold. A failing route prints the observation it made instead
beneath its own label, and the other route still runs.
