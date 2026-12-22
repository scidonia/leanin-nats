# The public LeanIn client's initial-retry controls and exhausted replacement deadlines

Two contracts drive `Nats.Transport.LeanIn.Connection` through the reconnect
controls a caller configures on a plaintext `tcp` endpoint. `L6` covers the
`retryOnFailedConnect` policy at start: the default reports a retry-eligible
first handshake failure after one attempt, an explicit opt-in leaves a live
client that announces attempt one, retries, and reaches a usable session, and a
non-retryable authentication refusal stays terminal. `L7` covers the retry
budget: when the two configured replacement attempts each miss their greeting
deadline, no further attempt is made and the public terminal event is exactly
`.closed (some .noServers) 2`.

The four-carrier established-loss replay remains `L5`
(`L5-client-reconnect-replay.contract.md`); these two controls are the minimal
adapter-level check of the policy on `tcp` and add no carrier coverage of their
own.

Every action is a public `Connection` operation: `startOn` through the test-only
`Connection.Testing.startWithRecoveryClock e config recovery` seam,
`nextReconnectEvent?`, `flush`, `waitClosedDetailed` and `close`. The boundary is those results together with
the controlled peer's accepted-connection count and the NATS commands it
parses. The peer is one loopback listener per scenario in
`NatsTransportLeanInTest.ClientPeers`; it numbers each accepted connection in
acceptance order, records every parsed `CONNECT` and `PING`, and speaks the
dialogue its script selects. No case reaches a broker, a non-loopback service,
or a filesystem outside a temporary directory, and no peer outlives the
invocation that created it.

The fake recovery clock is supplied through `startWithRecoveryClock e config
recovery`. It reads
a fixed monotonic zero, samples zero jitter, and classifies each duration the
client asks to sleep against the two configured values: the fixed retry wait is
a retry arm and the connection budget is a replacement's greeting deadline. It
parks each wait on an arm the driver releases by kind and ordinal, and it
records the classification sequence so the scenario can assert the arms it
observed. The initial start's greeting and a caller flush keep the production
live clock. Wall-clock sleeps and poll bounds are harness bounds only: a wait
that runs out is a setup failure, never the behavior under test and never the
expected red.

The driver is `NatsTransportLeanInTest.ContractReconnectPolicies`, built into
the non-default `nats-transport-leanin-contract-client` target. Each scenario
prints one `CLIENT|<scenario>|<relation>|PASS|…` or
`CLIENT|<scenario>|<relation>|FAIL|…` line per relation and one
`CLIENT|result|PASS|<scenario>` or `CLIENT|result|FAIL|<scenario>` line. It
exits `0` when every relation holds, `1` when a relation fails, `2` when the
run could not reach its observations through a setup or watchdog failure, and
`3` for an invalid selector.

## Running

The focused route builds the client driver and runs one scenario at a time from
the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client reconnect-controls l6'
```

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client reconnect-controls l7'
```

The selector `reconnect-controls` without a subselector runs both scenarios.

## L6 — the initial-retry control decides whether a retry-eligible failed start retries

- **Actor:** a LeanIn application caller using the public
  `Nats.Transport.LeanIn` connection — `Connection.startOn e config` through the test-only
  `Connection.Testing.startWithRecoveryClock e config recovery` seam, `Connection.nextReconnectEvent?`,
  `Connection.flush` and `Connection.close`.
- **Boundary:** the public startup, lifecycle-event and flush results of those
  calls, and the loopback peer's cumulative accepted-connection count.
- **Given:** one scripted loopback TCP/NATS listener, a fresh fake recovery
  clock per row, and the same public start boundary in three row
  configurations:
  - *opt-in*: `retryOnFailedConnect := true`. The peer accepts attempt one and
    ends it before its greeting, then greets the replacement and answers its
    handshake and the caller's flush `PING`s.
  - *default*: the field is omitted, so it is `false`. The peer ends the same
    retry-eligible attempt before its greeting; no replacement is scripted and
    none is permitted.
  - *terminal auth*: `retryOnFailedConnect := true`, and the peer answers with a
    complete `INFO {"auth_required":true}` while the caller supplies no
    credential.
- **When:** the caller invokes the public start with that row's configuration,
  and then, only in the opt-in row, drives the lifecycle it returned: it pops
  the next event, releases the recorded retry arm, and awaits the replacement.
- **Then:** in the opt-in row, public start returns `.ok client`; the next
  lifecycle event is `.reconnecting 1` whose cause is the retry-eligible
  `.peerClosed`; exactly one retry arm is armed, the configured fixed retry
  wait with a zero jitter sample; the peer accepts the replacement; the next
  event is `.reconnected`; and a public `flush` is acknowledged. The peer
  accepted exactly two connections for this row, the initial attempt and the
  replacement, and the recorded arm sequence is the retry wait followed by the
  replacement's greeting deadline. In the default row, public start returns
  exactly `.peerClosed`, and at the moment that call returns the peer's
  cumulative accept counter has advanced by exactly one and the fake clock has
  recorded no arm: the accepted connection is the positive detector, and an
  attempt cannot be seconded without a retry arm the driver releases. In the
  terminal-auth row, public start returns exactly `.handshake .authRequired`,
  and the same observation reads exactly one further accept and no recorded
  arm. A live client for an omitted or terminal configuration, a different
  error, a missing or reordered lifecycle event, an unexpected retry arm, a
  flush refusal, or a different accept count is a failure of this scenario, not
  accepted in its place.

**Why:** an application that wants an unreachable server to keep retrying at
startup must opt in, while the ordinary default and a credential the caller can
only supply itself stay terminal after one attempt; the peer's accept counter
is what makes "no second attempt" observable rather than inferred.

## L7 — the reconnect budget is exhausted when every replacement misses its greeting deadline

- **Actor:** a LeanIn application caller using the public
  `Nats.Transport.LeanIn` connection — `Connection.startOn e config` through the test-only
  `Connection.Testing.startWithRecoveryClock e config recovery` seam, two `Connection.flush` calls,
  `Connection.nextReconnectEvent?`, `Connection.waitClosedDetailed` and `Connection.close`.
- **Boundary:** the public startup, lifecycle-event, flush and terminal-wait
  results of those calls, and the loopback peer's accepted-connection count.
- **Given:** one scripted loopback TCP/NATS listener and a fake recovery clock.
  The configuration sets `allowReconnect := true`, `maxReconnect := 2`,
  `connectTimeoutMs := 5000`, and `reconnectWaitMs := 17`, with a zero jitter
  sample. The peer completes the initial `INFO`/`CONNECT` handshake and answers
  the handshake `PING` and the first caller flush, then withholds the second
  flush's `PONG` and closes that established session. Each of the two
  replacement connections is accepted and left without a greeting until its own
  `connectTimeoutMs` greeting deadline ends it.
- **When:** the caller starts, completes one flush, starts a second flush and
  observes that in-flight flush fail as the loss barrier, then consumes
  lifecycle events and releases the fake clock's arms in the order this record
  names: it pops `.reconnecting 1` before releasing the first retry arm; the
  first replacement's greeting deadline is released once that connection is
  accepted; it pops `.reconnecting 2` before releasing the second retry arm and
  the second replacement's greeting deadline.
- **Then:** the observed sequence is exactly `.reconnecting 1` with the
  retry-eligible `.peerClosed` cause, then `.reconnecting 2` with
  `.connectTimeout 5000`, then the terminal `.closed (some .noServers) 2`.
  `Connection.waitClosedDetailed` returns `some .noServers`, and `2` is the attempt
  count. Every released retry arm is the configured `17` ms with a zero jitter
  sample, and every released greeting deadline is the configured `5000` ms. At
  the terminal event the peer has accepted exactly three connections — the
  initial session and the two replacements — and the fake clock's recorded arm
  sequence is exactly retry, greeting, retry, greeting; with no arm recorded
  beyond that sequence, no fourth attempt can start. A different terminal cause
  or attempt count, a coalesced or reordered event, a different arm sequence, or
  a refusal at the initial start is a failure of this scenario, not accepted in
  its place.

**Why:** the retry budget bounds an outage, and an attempt that never receives
its greeting must count against that budget rather than retry forever; the
public lifecycle stream must end with the exhausted-budget cause and the exact
number of attempts, and the peer must see no attempt past the budget.

## Fixture

`NatsTransportLeanInTest/ContractReconnectPolicies.lean` — the two scenarios'
driver, fake clock and relation reporting. The fake clock, supplied through
`startWithRecoveryClock e config recovery`, classifies each sleep duration against the configured
retry wait and connection budget, records the classification sequence, samples
zero jitter, and releases exactly the arm the driver names. Both scenarios poll
their public surfaces under wall-clock bounds and never advance recovery from a
wall clock.

`NatsTransportLeanInTest/ClientPeers.lean` — the shared loopback peers. The
`PolicyPeer` addition is one listener with a scripted accept dialogue, a
cumulative accept counter, an ordered event log, and a connection-tagged record
of every parsed `CONNECT` and `PING`. The `L6` listener serves the three rows
the driver selects in order and the `L7` listener serves its initial session
and the two withheld replacements. The driver stops the runtime on every path,
so no peer child or socket outlives its scenario.
