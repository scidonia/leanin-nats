# The public LeanIn client's cluster pool, failover, later advertisements and terminal close

Five behaviors of `Nats.Transport.LeanIn.Connection` drive this contract.
`CD1` starts two isolated `nats-server` v2.15.3 instances on one cluster,
connects a public client to the first, and reads the current endpoint and the
server pool built from the advertised `INFO.connect_urls`. `CD2` uses the same
live two-node cluster, stops the first node with `SIGTERM`, and requires the
client to fail over to the second node while a subscription made before the
stop keeps delivering. `CD3` drives three controlled loopback TCP NATS
listeners as seeds, with a duplicate seed and a retry-eligible initial
failure, and reads the deterministic selection and pool order across the
initial retry and an established loss. `CD4` drives one controlled loopback
NATS peer through an initial advertisement, a later advertisement carrying a
replacement list and an invalid entry, and a later `INFO` omitting the
member, reading the pool after each flush barrier. `CD5` drives a controlled
loopback peer and a counting other-server listener through a caller
`Connection.close` and a caller `Connection.drain`, requiring both ends to
stay terminal with no replacement dial to the known other server.

Every action is a public `Connection` or `Client` operation: `Connection.startOn`
with a `Connection.Config` (endpoint, and additional seeds in `CD3`), for
`CD2` and `CD3` `Connection.client`, `Client.subscribe`, `Subscription.next`
and `Client.publish`, plus `Connection.flush`, `Connection.serverPool`,
`Connection.currentEndpoint?`, `Connection.nextReconnectEvent?`,
`Connection.waitClosedDetailed`, `Connection.close` and `Connection.drain`.
The boundary is those typed results together with the controlled peers'
parsed commands, EOF records and accept counters, and the live brokers' ports
and debug/trace logs. `Connection.serverPool : IO (List Endpoint)` returns
the known server endpoints in selection order (the latest advertised addresses
first, configured seeds appended as fallback, deduplicated by host:port) and
`Connection.currentEndpoint? : IO (Option Endpoint)` returns the attached
carrier's endpoint or `none` when no carrier is attached or after the terminal
end. Both are lane-free reads.

The driver is `NatsTransportLeanInTest.ContractCluster`, built into the
non-default `nats-transport-leanin-contract-cluster` target. Each relation is
printed as `CLUSTER|<CDn>|<relation>|PASS|<detail>` or
`CLUSTER|<CDn>|<relation>|FAIL|<detail>`, each scenario ends with
`CLUSTER|result|PASS|CD<n>` or `CLUSTER|result|FAIL|CD<n>`, and the run ends
with `CLUSTER|result|PASS|cluster` or `CLUSTER|result|FAIL|cluster` (with
`cluster cd<n>` in place of `cluster` for a focused selector). The process
exits `0` when every relation holds, `1` when a relation fails, `2` when the
run could not reach its observations (a missing or different `nats-server`
reporting anything other than exactly `nats-server: v2.15.3`, a fixture or
setup failure, or a readiness/probe watchdog timing out), and `3` for an
unknown selector. Every valid selector checks the broker version first; a
fixture that cannot reach its observations exits `2` without printing a `FAIL`
relation line.

All fixtures are loopback-only. `CD1` and `CD2` run two `nats-server` children
in a temporary directory with explicit loopback configuration and stop them
with `SIGTERM` and, if needed, `SIGKILL` in a `finally` cleanup; `CD2` stops
the first broker mid-scenario to drive failover. `CD3` binds three controlled
loopback listener hosts on fresh loops of their own. `CD4` and `CD5` bind
controlled loopback listeners on the run's own carrier loop. No scenario
reaches a network outside loopback, and no child, listener or temporary
directory outlives the invocation that created it.

## Running

From the repository root, the build and the whole selector run CD1, CD2, CD3,
CD4 and CD5 in order:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster'
```

Each scenario runs on its own:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd1'
```

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd2'
```

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd3'
```

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd4'
```

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd5'
```

The driver with no arguments behaves like `cluster`. Any selector other than
`cluster` or `cluster cd1` through `cluster cd5` is rejected as unknown (exit
`3`).

## CD1 — pool contents and current server reflect INFO connect_urls on a live two-node cluster

- **Actor:** an application caller using the public `Nats.Transport.LeanIn`
  connection — `Connection.startOn e config` with `endpoint =
  .tcp "127.0.0.1" <portA>` and no additional seeds, then
  `Connection.flush`, `Connection.serverPool`, `Connection.currentEndpoint?`
  and `Connection.close`.
- **Boundary:** the public `serverPool` and `currentEndpoint?` results, their
  endpoint host and port, and the two brokers' configured ports and
  debug/trace logs. The advertised `connect_urls` list is parsed independently
  from a raw greeting `INFO` read from broker A by a separate probe connection.
- **Given:** two isolated `nats-server` v2.15.3 instances A and B on one
  cluster in a temporary directory: each has explicit loopback configuration
  (`host: "127.0.0.1"`, `port: -1`) and a cluster block (`name`, `host:
  "127.0.0.1"`, `port: -1`) with B configured with a route to A's cluster
  port. Both write their OS-assigned ports to a ports file, and A's log shows
  `Server is ready`. A bounded readiness watchdog probes A's greeting `INFO`
  until its `connect_urls` array parses to an entry equal to B's exact
  `127.0.0.1:<portB>`; the probe is setup, not the `Then`.
- **When:** the caller starts a public connection against A, completes a first
  `Connection.flush` (so the post-first-`PING` `connect_info` `INFO` repeating
  the greeting's `connect_urls` is processed), reads `currentEndpoint?` and
  `serverPool`, completes a further `Connection.flush`, reads both again, then
  closes.
- **Then:** `current-is-seed` — `currentEndpoint?` is `some` an endpoint whose
  parsed host and port equal A's exact client address on `127.0.0.1`, not
  merely any endpoint; `pool-contains-advertised` — `serverPool` parsed to
  host:port has length at least two, contains A and B exactly once each (A and
  B distinct), equals the deduplicated list parsed from A's `INFO`
  `connect_urls` plus the configured seed A, preserves the configured seed A's
  `Endpoint` shape (`.tcp "127.0.0.1" <portA> 65536`), and contains no
  duplicate; `connect-info-deduped` — after the post-handshake `connect_info`
  `INFO` repeated the greeting and a further flush returned, `serverPool` is
  unchanged with no duplicates and A and B once each and `currentEndpoint?` is
  still A. A single-entry pool, a duplicated entry, a wrong or `none` current
  endpoint, a pool that does not match the parsed advertisement, or a lost
  seed shape is a failure of this scenario, not accepted in its place.
  As an independent control, broker A's debug/trace log records an accepted
  client with parsed `CONNECT` and `PING` commands and a registered remote
  route; the advertised list itself is parsed from the probe's `INFO`, not
  asserted by token presence in a log.
- **Reachability / Base observation:** `new surface` at `b3a330f`. The
  intended external boundary — a configured seed pool, an advertised
  `connect_urls` pool, and a current-server observation — is genuinely absent
  at that revision under any name. **Absence evidence:** `Nats/Cluster.lean`
  does not exist; `grep -rn "connect_urls\|connectUrls" Nats
  packages/transport-leanin/NatsTransport` reports only the `Nats/Info.lean`
  docstring line that mentions `connect_urls` as an example unknown array
  member; `Nats/Info.lean` `ofMembers` has no `("connect_urls", …)` case (it
  ends at `("jetstream", …)`); `Nats/Connection.lean` `State` has no
  advertised-address field, `handshake` builds only `maxPayload`, `proto`,
  `headers` and `echo`, and `update` applies only `maxPayload`;
  `packages/transport-leanin/NatsTransport/LeanIn/Connection.lean` `Config`
  and `Dispatch.lean` `WorkerEngine.Config` each carry only one `endpoint :
  Endpoint` and no `seeds`; neither module defines `serverPool` or
  `currentEndpoint?`. **Detector-validity control (same source/search
  detector, base):** `Nats/Info.lean` `ofMembers` contains the
  `("max_payload", …)` and `("jetstream", …)` cases; `Nats/Connection.lean`
  defines `structure State`, `def handshake` and `def update` with
  `maxPayload`; transport `Connection.lean` defines `def config` and `def
  tlsFacts?` beside the `endpoint` field; the base pure checks include
  `NatsTest/Info.lean` `skipsAnArrayBeforeAKey` and
  `NatsTest/Connection.lean`'s later-`INFO` `max_payload` checks; and the
  accepted client `tcp`, `L5a` and `L6` controls are present. The
  equivalent-exposure check searches `Nats/` and
  `packages/transport-leanin/NatsTransport/` for every synonym of a server
  pool, seed list, selected server or current server (`serverPool`,
  `server_pool`, `currentEndpoint`, `selectedEndpoint`, `currentServer`,
  `current_server`, `seeds`, `connectUrls`, `servers : List`) and finds no
  accessor or configuration field; `Connection.config` returns one endpoint
  and the only `advertised` matches are prose and unrelated invariant names.
  No reconstructed cut or waiver is used, and the final bytes are pinned green.
- **Fixture:** the live two-node cluster helper in
  `packages/transport-leanin/NatsTransportLeanInTest/ContractCluster.lean`:
  temporary directory, explicit loopback brokers, `SIGTERM` stop and
  `SIGKILL` cleanup in a `finally`, bounded ports/log/readiness watchdogs, and
  a separate raw probe connection reading A's `INFO` to confirm membership.
  No mock broker stands in for the two live nodes.

## CD4 — later INFO advertisements update the pool; invalid entries ignored and omission retains

- **Actor:** an application caller using the public `Nats.Transport.LeanIn`
  connection — `Connection.startOn e config` with `endpoint =
  .tcp "127.0.0.1" <portA>` and no additional seeds, then
  `Connection.flush`, `Connection.serverPool`, `Connection.currentEndpoint?`
  and `Connection.close`.
- **Boundary:** the public pool and current-endpoint results after each flush
  barrier, the controlled loopback NATS peer A's parsed `CONNECT` and `PING`
  commands, and the accept counters of loopback listeners B and C.
- **Given:** controlled loopback TCP NATS peer A greets with
  `INFO {"server_id":…,"connect_urls":["127.0.0.1:<portA>","127.0.0.1:<portB>"], …}`
  and answers `CONNECT` and `PING`. B and C are counting loopback TCP
  listeners that are never dialed. No live broker is involved.
- **When:** the caller starts against A and completes a first flush, then
  reads `serverPool` and `currentEndpoint?`. On a later flush, peer A first
  writes an `INFO` advertising
  `["127.0.0.1:<portA>","127.0.0.1:<portC>","not-a-host-port"]` and then the
  `PONG` for that flush; the caller reads both accessors after the flush
  returns. On a further flush, peer A writes an `INFO` with no `connect_urls`
  member and then the `PONG`; the caller reads both accessors again and
  closes. The flush completion is the observation barrier: pool observation is
  published before the session settles a flush waiter, and the `PING` is
  answered by the `INFO` then the `PONG` in order.
- **Then:** `initial-b-present` — after the greeting and first flush,
  `serverPool` parsed to host:port has A (seed and current) and B once each
  with no duplicate and `currentEndpoint?` is A; `later-info-replaces-advertised`
  — after the later `INFO` and flush barrier, `serverPool` has A and C once
  each, B is absent (motion control: B was present before the update and is
  reported by `initial-b-present`), `"not-a-host-port"` contributes no entry,
  no duplicate appears, and `currentEndpoint?` is still A;
  `omitted-member-retains` — after the `INFO` omitting `connect_urls` and the
  flush barrier, `serverPool` is unchanged (A and C once each, no duplicate)
  and `currentEndpoint?` is A. A later `INFO` that omits `connect_urls`
  retains the previously advertised list; by contrast, a replacement
  greeting (a fresh connection's greeting `INFO`) that omits the member
  carries no advertisement and clears advertised membership back to the
  configured seeds, because the core sets the carried list from the greeting
  while a later `INFO` updates it only when the member is present. No CD4 row
  asserts that replacement-greeting edge. Any missing B initially, surviving
  B after the replacement, missing C, an invalid entry in the pool, a changed
  current endpoint, or a changed pool on omission is a failure of this
  scenario, not accepted in its place.
- **Reachability / Base observation:** `new surface` at `b3a330f`. **Absence
  evidence:** base `Nats/Info.lean` `ofMembers` has no `connect_urls` case and
  base `Nats.Info.Info` has no advertised-address field; base
  `Nats.Connection.update` applies only `max_payload`; no
  `Connection.serverPool` or `Connection.currentEndpoint?` accessor exists to
  observe a pool. **Detector-validity control (same source/search detector,
  base):** base `NatsTest/Info.lean` carries its parse checks including
  `skipsAnArrayBeforeAKey`, base `NatsTest/Connection.lean` carries the later
  `INFO` `max_payload` checks, and the base source contains `def update`,
  `def parse` and `maxPayload`; existing `tcp` and `L5a` accepted controls are
  present. The equivalent-exposure search for pool, advertised, current or
  `connectUrls` accessors or fields under the synonyms above finds none;
  `Nats.Info` has no field for the member and `Connection.Config` has one
  `endpoint`. No reconstructed cut or waiver is used, and the final bytes are
  pinned green.
- **Fixture:** one controlled loopback TCP NATS peer A in
  `packages/transport-leanin/NatsTransportLeanInTest/ContractCluster.lean`
  with a scripted greeting, later-`INFO`-then-`PONG` and omitted-member-
  `INFO`-then-`PONG` dialogue, connection-tagged parsed `CONNECT`/`PING`
  commands and an EOF record; plus loopback counting listeners B and C. No
  live broker is involved.

## CD5 — caller close and drain do not fail over to another known server

- **Actor:** an application caller using the public `Nats.Transport.LeanIn`
  connection — `Connection.startOn e config` with `endpoint =
  .tcp "127.0.0.1" <portA>` against controlled peer A, `Connection.flush`,
  `Connection.close` (close row) or `Connection.drain` with a timeout (drain
  row), `Connection.waitClosedDetailed`, `Connection.nextReconnectEvent?`,
  `Connection.serverPool` and `Connection.currentEndpoint?`.
- **Boundary:** those public results, peer A's accepted-connection EOF record,
  and the counting other-server listener B's accept counter.
- **Given:** controlled loopback TCP NATS peer A greets with
  `INFO {"server_id":…,"connect_urls":["127.0.0.1:<portA>","127.0.0.1:<portB>"], …}`
  and answers every `PING` with `PONG`. B is a counting loopback listener
  shown live by a pre-scenario raw probe connection: its accept counter
  increases by exactly one for the probe and that value becomes the row
  baseline, so a zero client-accept difference is a working detector. Each
  row uses a fresh public connection whose configuration keeps recovery
  enabled with a short two-attempt budget and zero jitter
  (`allowReconnect := true`, `maxReconnect := 2`, `reconnectWaitMs := 17`,
  `reconnectJitterMs := 0`), so an erroneous recovery would surface promptly
  while the connection remains recoverable. No live broker is involved.
- **When:** for each of the close row and the drain row, the caller starts,
  completes a flush, reads `serverPool` and `currentEndpoint?`, then invokes
  `Connection.close` (close row) or `Connection.drain connection 5000` (drain
  row), waits for the terminal result, and reads the drained lifecycle event
  stream, `currentEndpoint?`, `serverPool`, B's accept counter and peer A's
  EOF record for that row's accepted connection.
- **Then:** `detector-counts-probe` — B's accept counter increases by exactly
  one for the pre-scenario probe and is baselined; `pool-before-close` — after
  the flush in each row, `serverPool` parsed to host:port contains A and B
  once each with no duplicate and `currentEndpoint?` is A (same-run
  affirmative control that another known server exists); `close-no-failover`
  — after `Connection.close`, peer A records EOF for the close row, B's
  accept count remains at baseline (zero client accepts from the close), the
  drained event stream carries no `.reconnecting` event and no coalesced
  history, `Connection.waitClosedDetailed` returns `none` (clean terminal),
  `currentEndpoint?` is `none`, and `serverPool` still contains A and B once
  each; `drain-no-failover` — after `Connection.drain`, the drain returns
  `ok` (clean drain completion), `Connection.waitClosedDetailed` returns
  `none`, the drained event stream carries no `.reconnecting` event and no
  coalesced history, B's accept count stays at baseline, `currentEndpoint?` is
  `none`, `serverPool` retains A and B once each, and peer A records EOF for
  the drain row. A wrong terminal cause, a reconnecting or coalesced-reconnect
  event, a non-baseline accept count, a retained current endpoint, a lost
  pool entry or a missing peer EOF is a failure of this scenario, not
  accepted in its place.
- **Reachability / Base observation:** `new surface` at `b3a330f`. **Absence
  evidence:** base `packages/transport-leanin/NatsTransport/LeanIn/Connection.lean`
  `Config` and base `Dispatch.lean` `WorkerEngine.Config` have only one
  configured `endpoint : Endpoint`, no `seeds`, no advertised-address parsing
  or observation, and no `serverPool` or `currentEndpoint?` accessor, so
  "another known server" cannot exist to fail over to and the outcome has no
  pre-fix observation. **Detector-validity control (same source/search
  detector, base):** existing close and drain terminal behavior is present in
  base `Nats/Client/Session.lean` and the transport dispatch, pinned by C12
  (`drain waits for its gates and deadline`) and C13 (`explicit close is
  abrupt`) in
  `packages/transport-leanin/tests/L2-client-lifecycle.contract.md`; the base
  source search finds the existing `Connection.close`/`Connection.drain` and
  `finishTerminal` paths; and the counting-listener positive probe proves the
  accept detector in the same run. The equivalent-exposure search for any
  second-server, seed, pool or current-server accessor or configuration field
  under the synonyms above finds none; `Connection.config` returns one
  endpoint. No reconstructed cut or waiver is used, and the final bytes are
  pinned green.
- **Fixture:** controlled loopback TCP NATS peer A (`INFO` with `[A, B]`,
  handshake, per-connection EOF record) and loopback counting listener B with
  a pre-scenario probe and baseline, in
  `packages/transport-leanin/NatsTransportLeanInTest/ContractCluster.lean`;
  one fresh public connection per close/drain row.

## CD2 — stop the first cluster node: client fails over to the second and the subscription keeps delivering

- **Actor:** an application caller using public `Connection` and `Client`
  operations on two worker lanes. A subscriber lane calls
  `Connection.startOn e configA` (`endpoint = .tcp "127.0.0.1" <portA> 65536`,
  `allowReconnect := true`, `maxReconnect := 10`, `connectTimeoutMs := 5000`,
  `reconnectWaitMs := 17`, `reconnectJitterMs := 0`), then `Connection.client`,
  `Client.subscribe`, `Connection.flush`, `Connection.nextReconnectEvent?`,
  `Connection.serverPool`, `Connection.currentEndpoint?`, `Subscription.next`
  and `Connection.close`. A distinct publisher lane calls
  `Connection.startOn e configB` (`endpoint = .tcp "127.0.0.1" <portB> 65536`),
  `Connection.client`, `Client.publish` and `Connection.flush`.
- **Boundary:** the public accessor, lifecycle-event, subscription-delivery
  and flush results, the subscription subject and sid, and the two live
  brokers' configured ports and debug/trace logs parsed per connection id.
- **Given:** two isolated `nats-server` v2.15.3 instances A and B on one
  cluster in a temporary directory, each with explicit loopback configuration
  (`host: "127.0.0.1"`, `port: -1`, a cluster block with `port: -1`) and B
  configured with a route to A's cluster port. A bounded readiness probe of
  A's greeting `INFO` waits until `connect_urls` advertises B's exact
  `127.0.0.1:<portB>`; the probe is setup, not the `Then`. A subscriber public
  connection is established against A, a run-unique subject is subscribed
  through a public `Client` handle, and a completed flush has sent the initial
  `SUB` to A; the pool holds A and B.
- **When:** the caller reads `currentEndpoint?` and `serverPool`; stops broker
  A deliberately with `SIGTERM` (with `SIGKILL` fallback only in cleanup; B
  stays live); polls `nextReconnectEvent?` under a bounded watchdog until a
  `.reconnected` event is observed (the event slot coalesces, so `.reconnecting`
  may be superseded and only `.reconnected` is required); reads
  `currentEndpoint?` and `serverPool`; calls `Connection.flush` on the
  subscriber after `.reconnected` and before publishing; starts the publisher
  public connection to B; publishes the run-unique subject and payload with
  `Client.publish` and flushes it; awaits one delivery on the original
  `Subscription`; closes both clients and connections; and parses the broker
  logs.
- **Then:** `pool-before-stop` — before the stop, `currentEndpoint?` host and
  port equal A's exact `127.0.0.1:<portA>`, and `serverPool` parsed to
  host:port contains A and B once each with no duplicate;
  `reconnected-to-b` — a `.reconnected` lifecycle event is observed after the
  stop, and after it `currentEndpoint?` host and port equal B's exact
  `127.0.0.1:<portB>` and `serverPool` contains B once and the configured seed
  A once (fallback), with no duplicate and no required order;
  `subscription-delivers-after-failover` — the post-`.reconnected` subscriber
  `Connection.flush` returns ok, the publisher's `Client.publish` and flush
  return ok, and one delivery reaches the exact original `Subscription` handle
  with the delivered message's subject equal to the publisher's exact subject
  and its payload bytes equal to the publisher's exact payload bytes (message
  field binding, not token presence); `broker-trace-replay` — parsed
  per-connection broker log rows bind A's accepted subscriber connection to an
  initial `SUB` for the exact subject and its original sid, bind B's accepted
  replacement subscriber connection to a replayed `SUB` with the same exact
  subject and sid, and bind the publisher's `PUB` for the exact subject and
  payload byte count on B to a different accepted connection id, with the
  replayed `SUB` earlier in B's log than that `PUB`; no timeout or watchdog is
  the `Then`. A missing `.reconnected` event, a wrong or `none` current
  endpoint after reconnection, a duplicated or lost pool entry, a failed
  replayed flush, a wrong delivered subject or payload, or a missing or
  reordered broker trace binding is a failure of this scenario, not accepted in
  its place.
- **Reachability / Base observation:** `new surface` at `b3a330f`. **Absence
  evidence:** base `Dispatch.lean` `attachReplacementEngine` and
  `recoveryDriver` read `client.config.endpoint` and `config.endpoint`,
  `runReplacementEpisode` builds the replacement `EpisodeSetup` from
  `config.endpoint`, and `Nats.Client.Recovery` retries the same endpoint;
  there is no `Nats/Cluster.lean`, no `connectUrls`, `seeds`, `serverPool` or
  `currentEndpoint?` to select or observe a second server. **Detector-validity
  control (same source/search detector, base):** base `Dispatch.lean` and
  base `Nats/Client/Recovery.lean` contain the existing `recoveryDriver`,
  `runReplacementEpisode`, `completeReplacement` and `replayPlan`
  identifiers; the existing `L5a` one-established-loss replay control in
  `packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md`,
  the `L6` and `L7` retry controls in
  `packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md`
  and the `L2-client-tcp` accepted control are present at base. **Equivalent-
  exposure check:** base source search over `Nats/` and
  `packages/transport-leanin/NatsTransport/` for `serverPool`, `server_pool`,
  `currentEndpoint`, `selectedEndpoint`, `currentServer`, `current_server`,
  `seeds`, `connectUrls` and `servers : List` finds no match, and
  `Connection.Config` and `WorkerEngine.Config` each carry one `endpoint`. No
  reconstructed cut or waiver is used, and the final bytes are pinned green.
- **Fixture:** the new stoppable two-node cluster helper in
  `packages/transport-leanin/NatsTransportLeanInTest/ContractCluster.lean`,
  reusing the broker configuration, ports-file and log idioms, with a
  deliberate `SIGTERM` stop of A mid-scenario and `SIGTERM` to `SIGKILL`
  cleanup of both brokers in a `finally`; subscriber and publisher on distinct
  worker lanes through a minimal per-lane executor, carrier-loop and dedicated
  thread helper modeled on the existing `WorkerLane` idiom; run-unique
  subject and payload; parsed per-connection broker trace rows; no broker mock
  stands in for A or B.
- **Focused command:** from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd2'
```

## CD3 — multiple seeds and deterministic preference for another known server

- **Actor:** an application caller using the public `Nats.Transport.LeanIn`
  connection — `Connection.startOn e config` with
  `endpoint = .tcp "127.0.0.1" <port1> 65536`,
  `seeds = [.tcp "127.0.0.1" <port2> 65536, .tcp "127.0.0.1" <port3> 65536,
  .tcp "127.0.0.1" <port2> 65536]` (the duplicate seed2 deliberately
  configured), `retryOnFailedConnect := true`, `allowReconnect := true`,
  `maxReconnect := 5`, `connectTimeoutMs := 5000`, `reconnectWaitMs := 17`,
  `reconnectJitterMs := 0`, plus `Connection.currentEndpoint?`,
  `Connection.serverPool`, `Connection.nextReconnectEvent?`,
  `Connection.flush` and `Connection.close`; three controlled loopback
  listeners' accept counters and parsed `CONNECT`/`PING`.
- **Boundary:** the public current-endpoint, server-pool, lifecycle-event and
  flush results, and the three controlled loopback listeners' accept counters
  and parsed commands.
- **Given:** three controlled loopback TCP NATS listeners on `127.0.0.1`,
  each on its own fresh listener host loop: seed1 accepts one connection and
  closes it before any `INFO` (retry-eligible initial failure); seed2 greets
  with an `INFO` that omits `connect_urls` (keeping `max_payload`, `proto` and
  `headers`), answers `CONNECT`, and closes the connection without a `PONG` on
  the first `PING` it receives (the caller barrier flush; a replacement
  handshake sends `CONNECT` only, with no handshake `PING`); seed3 greets with
  an `INFO` omitting `connect_urls` and answers `CONNECT` and every `PING`
  with `PONG`. No live broker is involved;
  no fake recovery clock is used, with the short fixed 17 ms wait and zero
  jitter and no assertion on elapsed time.
- **When:** the caller starts the connection (seed1 fails; `startOn` returns a
  live connection in the initial-retry state because `retryOnFailedConnect`
  is true); polls `nextReconnectEvent?` under a bounded watchdog until the
  first `.reconnected` event (coalescing means `.reconnecting` may be
  superseded; only `.reconnected` is required); reads `currentEndpoint?` and
  `serverPool`; starts one barrier `Connection.flush` whose settlement is
  awaited under a bounded watchdog and recorded in the detail (seed2 closes on
  its first received `PING`, the barrier flush's `PING`, so a failure or loss
  is expected and not asserted as success);
  polls `nextReconnectEvent?` until a second `.reconnected` event is observed
  after the drop; reads `currentEndpoint?`, `serverPool` and the accept
  counters; runs a final `Connection.flush` and closes.
- **Then:** `initial-retry-next-seed` — seed1 accepted exactly one connection
  and closed it before `INFO`, and after the first `.reconnected` event
  `currentEndpoint?` host and port equal seed2's exact `127.0.0.1:<port2>`
  with accept counters seed1=1, seed2=1, seed3=0 (the first retry selected the
  next configured seed); `pool-seed-order-dedupe` — after the first
  reconnection, `serverPool` parsed to host:port is exactly
  `[seed1, seed2, seed3]` in configured seed order, length 3, with no duplicate
  (the configured duplicate seed2 is collapsed; seed2's omitted `connect_urls`
  leaves no advertised entry so known order is the configured seed order) and
  each endpoint has its configured `.tcp` host, port and `65536` read-size
  shape; `loss-next-seed` — after seed2 closes the established connection on
  the barrier flush `PING`, a second `.reconnected` event is observed,
  `currentEndpoint?` host and port equal seed3's exact `127.0.0.1:<port3>`,
  accept counters are seed1=1, seed2=1, seed3=1 (the cyclic next server after
  seed2 is seed3 directly; seed1 was not retried), and `serverPool` is still
  `[seed1, seed2, seed3]` with no duplicate; `final-flush-ok` — a final
  `Connection.flush` after reconnecting to seed3 completes; the barrier
  flush's loss outcome is expected and is not asserted as success. Events
  coalesce, so the rows require `.reconnected` per recovery, not
  `.reconnecting`. A wrong selected seed, a retried seed1, a duplicated or
  reordered pool, a missing second `.reconnected` event or a failed final
  flush is a failure of this scenario, not accepted in its place.
- **Reachability / Base observation:** `new surface` at `b3a330f`. **Absence
  evidence:** base transport `Connection.Config` and `WorkerEngine.Config`
  carry one `endpoint : Endpoint` and no `seeds`; there is no `Nats/Cluster`
  pool and no `serverPool` or `currentEndpoint?` accessor; base
  `enterInitialRetry` builds a fresh initial state from `client.config`
  (resetting to `config.endpoint`) and `recoveryDriver` reads
  `config.endpoint`, so the multi-seed selection boundary does not exist.
  **Detector-validity control (same source/search detector, base):** base
  `Dispatch.lean` and `Nats/Client/Recovery.lean` contain the existing
  `enterInitialRetry`, `recoveryDriver` and `Nats.Client.Recovery`
  identifiers; the existing `L6` initial-retry control in
  `packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md`,
  the `L7` budget control in the same file and the `L2-client-lifecycle`
  close and drain controls in
  `packages/transport-leanin/tests/L2-client-lifecycle.contract.md` are
  present at base; and the three listener accept counters are shown live in
  the same run (seed1, seed2 and seed3 each accept exactly when selected, and
  seed3's accept is the control detector that would fail if selection stayed
  on seed2 or seed1). **Equivalent-exposure check:** base source search over
  `Nats/` and `packages/transport-leanin/NatsTransport/` for the same pool,
  seed, selected-server and current-server synonyms finds no match, and
  `Connection.Config` carries one `endpoint`. No reconstructed cut or waiver
  is used, and the final bytes are pinned green.
- **Fixture:** three controlled loopback listener hosts in
  `packages/transport-leanin/NatsTransportLeanInTest/ContractCluster.lean`
  using the existing fresh-loop `startListenerHost` and
  `cleanupListenerHosts` helpers, with scripted seed1 close-before-`INFO`,
  seed2 greeting/`PING`-close and seed3 greeting/`PONG` dialogues, accept
  counters and parsed commands; short fixed 17 ms retry wait and zero jitter;
  no broker, no external service and no edit to `ClientPeers.lean`; `CD3`
  performs the same pinned broker-version prerequisite check as every other
  selector.
- **Focused command:** from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster cd3'
```
