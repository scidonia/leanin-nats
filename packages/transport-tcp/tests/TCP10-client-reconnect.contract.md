# The original client and subscription survive a recoverable loss

### TCP10a — the original Subscription's `next` task yields a post-recovery message over `nats://`

- **Actor:** a TCP application caller using only the public `Nats.Transport.TCP`
  `Client`/`Subscription` API.
- **Boundary:** the result of the original public `Subscription.next` task.
- **Given:** on the plaintext `nats://` connection 1 the scripted loopback peer
  sends `INFO`, positively parses the caller's `CONNECT`, then its `SUB foo`
  recording that SID, and closes that connection with `Peer.closeConnection`,
  which shuts the plaintext socket down; no Client-FIN barrier is required.
- **When:** the caller starts the original `Subscription.next` task and selects
  that same task against the fake clock's next registered retry wait-arm event.
- **Then:** the same original `next` task remains pending until the retry-arm
  event wins; the caller advances fake time to that exact recorded target. Only
  then does the peer accept connection 2, send a fresh `INFO`, positively parse
  the replayed `SUB foo` bound to that same SID, and send one exact
  `MSG foo <recorded sid> recovered`. The same original `next` task returns
  subject `foo` and payload `recovered`, bound to the subject and payload fields
  of that parsed `MSG`. A `none` result, including one settled at the loss
  before the retry arm, a different subject or payload, a message delivered only
  to a new task or handle, and a timeout or watchdog expiry do not satisfy this
  `Then`.
- **Why:** an established transport loss must leave the same public handle's
  in-flight wait usable rather than settling it empty, and the replayed interest
  must receive traffic on the replacement connection.

### TCP10b — the same recovery through verified `tls://`

- **Actor:** a TCP application caller using only the public `Nats.Transport.TCP`
  `Client`/`Subscription` API.
- **Boundary:** the result of the same public `Subscription.next` task started
  on the original handle before the loss. The public `Client.waitClosedDetailed`
  task is a loss and clean-close control, never a substitute message boundary.
- **Given:** a loopback peer runs the verified-TLS relay: its accepted socket
  carries the plaintext `INFO`, then a local `socat` terminates TLS in front of
  the plaintext peer on a test-generated authority and certificate that the
  caller trusts as `caFile`. The peer positively parses connection 1's
  `CONNECT` and `SUB foo`, and the original parsed SID is bound to that `SUB`.
  Before the loss the caller starts both the original `Subscription.next` task
  and the public `Client.waitClosedDetailed` task; the fake clock records the
  retry wait's absolute target and releases nothing by wall time.
- **When:** the peer abruptly terminates connection 1's local TLS terminator
  with `Peer.terminateTlsAbrupt`; it does not use `Peer.closeConnection`, wait
  for a backend EOF, or require a Client FIN.
- **Then:** the original `next` task and the `waitClosedDetailed` task remain
  pending until the selectable retry-arm event wins; the caller advances fake
  time to that exact recorded target. Only then does the peer accept
  connection 2, send a fresh `INFO`, positively parse the replayed `SUB foo`
  bound to the original SID, and send one exact `MSG foo <that SID> recovered`.
  The same original `next` task returns subject `foo` and payload `recovered`,
  bound to the subject and payload fields of that parsed `MSG`. The same
  `waitClosedDetailed` task stays pending through recovery and resolves to
  `none` after an explicit clean `Client.close`. A `none` result, including one
  settled at the loss before the retry arm, a different subject or payload, a
  message delivered only to a new task or handle, a settled control during
  recovery, and a timeout or watchdog expiry do not satisfy this `Then`.
- **Why:** plaintext recovery evidence does not establish the secure carrier;
  the advertised `tls://` route needs its own observation, and a verified-TLS
  loss must preserve the original caller's in-flight read rather than settle it
  empty.

## Fixture

`NatsTransportTest/ContractReconnectPeer.lean` binds loopback on an OS-chosen
port, accepts connections with per-connection ids and scripted `INFO` values,
parses `CONNECT`/`SUB`/`UNSUB`/`PUB`/`HPUB`/`PING` with their operands and
command order, and scripts `MSG`/`HMSG`/`PONG`/`PING`/`-ERR`/raw bytes, closes,
and accepted-connection counts.  For TLS it sends the plaintext `INFO`, starts a
local `socat` TLS terminator with a test-generated local certificate trusted by
the caller's `caFile`, and parses the decrypted dialogue on a plaintext backend
listener.  No `nats-server` and no host outside loopback is reached.  The fake
clock records absolute wait targets and releases them only when the driver
advances virtual time; no `Then` uses elapsed time.

Each route has its own driver: `NatsTransportTest/ContractReconnectClientTcp10a.lean`
drives the plaintext caller and states the TCP10a relation, and
`NatsTransportTest/ContractReconnectClientTcp10b.lean` drives the verified-TLS
caller and states the TCP10b relation.  Each driver runs only its own route and
accepts only its own selector.

## Running

From the repository root:

To run only TCP10a, pass the literal argument `TCP10a` to its driver:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-client-tcp10a && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10a TCP10a'
```

To run only TCP10b, pass the literal argument `TCP10b` to its driver:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-client-tcp10b && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10b TCP10b'
```

A passing run prints one `PASS` line and exits `0`. A scenario that does not
hold prints `FAIL` with the observation it made instead and the run exits `1`.
An unknown or additional argument, or a missing one, is rejected with a nonzero
status before any scenario runs.