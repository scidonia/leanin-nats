# The public LeanIn service responder over plaintext TCP and direct TLS

This contract covers `Nats.Transport.LeanIn.Service.start`,
`Nats.Transport.LeanIn.Service.startQueueGroup`,
`Nats.Transport.LeanIn.Service.startMachine` and
`Nats.Transport.LeanIn.Service.startWildcard`: behaviour scenarios drive requests
and their answers through the public service and client routes against a real
loopback `nats-server` 2.15.3 or the controlled loopback peer, and one
source-level conformance statement binds those routes to the core service
session rather than to a second model. The compiled `async def` machine-handler
surface is exercised by C3's `Service.startMachine` scenario. The `tls`
selector drives the same public `Service.start`, `Client.request`,
`Responder.drain` and `Connection.close` routes over verified direct TLS against a
TLS-required broker whose certificate the run generated (TLS7).

The behaviour actor is a NATS application with distinct worker lanes: on the
responder worker lane it starts a public connection and client handle with `Connection.startOn` and that
worker's executor, and on the caller worker lane it starts a second public
client with its own executor. Each worker owns one connection. The responder
worker creates a `Service` handle over its connection with `Connection.service`
and starts the public service route on that handle for one exact subject key;
its registration lives on that worker's connection with no separate responder
episode connection. The caller worker issues a public `Client.request` on that
key over its own connection. Both connections and client handles start before
the Service handle and route, and the request follows `Service.start`
immediately, with no wait:
`start` returns after every subscription is installed and one flush is
acknowledged, so a caller that already holds a started client finds the
interest at the broker. LeanIn negotiates `echo:false` with the server, so the
request must arrive on the caller's connection; a request published on the
responder connection would never reach its own subscription. The handler is
the core handler's existing `IO` callback, run through `Handler.io`; it answers
with the request payload plus a fixed suffix and one distinctive header block,
so the answer carries this request's own bytes and cannot be a constant
another responder could also have sent.

The same selector drives the publisher-aware `IO` route. A handler written with
`respondWithPublish` receives an invocation-local `publish(subject, payload)`
action: it appends a message while the callback runs, and the adapter, after the
callback returns its one ordinary `Answer`, sends the appended messages in
order on the responder connection before it completes the entry and publishes
the answer. The action is callback-scoped. Every call finishes during the
handler's execution; retaining the action or forking it for later use is
unsupported, because the adapter drains the queue once after the callback
returns and a later call has no promised effect. The action carries no client,
headers, reply or server acknowledgement, so the handler cannot request or
reply through it.

For every handler-publish scenario the responder worker first establishes the
detector: it publishes a known marker on the exact side subject through
`Responder.client` on the responder worker's own lane, the caller consumes
those exact bytes on its own subscription, and the parsed trace records that
`PUB` on the responder worker's accepted connection — the same connection that
carries the service subscriptions, the handler's queued publications and the
answer, distinct from the caller's request connection — before the handler's
request is issued. The handler's own message is then an additional delivery in
the expected order, never a reinterpretation of the marker. Payload equality
is the caller subscription's exact bytes; the trace supplies the accepted
connection, the subject and reply relation, the body sizes and the publication
order, and a trace size is never read as byte equality.

The broker is the observation surface for the subject relation: its
debug/trace log names the accepted connections, the parsed request `PUB` with
its reply field on the caller worker's connection, and the parsed response
`HPUB` with its subject, declared header-block size and declared body size on
the responder worker's connection — the same connection that carries the
service subscription and the handler's queued publications, so registration,
side publications and answer have one writer connection. The driver requires
the response subject to be the reply field parsed from that request, the
declared sizes to be the `Answer`'s own sizes, and the request and response
publications to be on the two workers' distinct accepted connections.

The `service-handle` selector drives the Service handle scenarios SH1 and SH2
below: per-handle `Service.Config` defaults, `Service.config`/`Service.client`
and `Responder.client`, queued-publication defaults, worker-bound creation and
operations, one connection per worker, and `Service.drain`/`Service.close`
isolation. It prints `SERVICE|<relation>|PASS|…` or
`SERVICE|<relation>|FAIL|…` lines ending in
`SERVICE|result|PASS|service-handle` or
`SERVICE|result|FAIL|service-handle`, and exits `0`, `1` or `2` on all-pass,
any-fail or setup failure.

The `wconn` selector drives WC1 over one plaintext broker, and the `topology`
selector drives WC3a–WC3d (real broker for WC3a–WC3c and the controlled peer
for WC3d). The driver is `NatsTransportLeanInTest.ContractService`, built as the
non-default `nats-transport-leanin-contract-service` target. The `service`
selector prints one `SERVICE|<relation>|PASS|…` or
`SERVICE|<relation>|FAIL|…` line per relation and ends with
`SERVICE|result|PASS|service` or `SERVICE|result|FAIL|service`. It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations — a missing or non-2.15.3 broker, a temporary
directory, a child process, or a runtime-loop failure. The `service` selector runs HP1 and HP2 against one
plaintext broker and HP3 and HP4 against a broker whose greeting advertises a
128-byte payload limit; every scenario closes its clients before its broker
stops. `service-without-hp4` runs every relation of the `service` selector
except HP4. The `c2` selector runs the source-level C2 relations described
below and prints `C2|<relation>|PASS|…` or `C2|<relation>|FAIL|…` lines ending
in `C2|result|PASS|c2` or `C2|result|FAIL|c2`, exiting `0`, `1` or `2` for
all-pass, any-fail or could-not-read. No broker outlives the invocation that
created it, and no scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service wconn'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service topology'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service service-handle'
```

## C1 — a request is answered with its own answer's bytes and headers

- **Actor:** an application with a responder worker lane and a caller worker
  lane, each starting its public TCP connection and client handle with `Connection.startOn` and its own
  executor, creates a `Service` handle over the responder worker's connection
  with `Connection.service` and starts public
  `Nats.Transport.LeanIn.Service.start` on that handle for one exact subject
  key, then calls public `Client.request` on the caller worker's client.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Service.start` and
  public `Client.request` at the caller's side, audited through the server's
  own debug/trace log.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command; both clients have
  started on that endpoint before the service; the handler's `Contract`
  accepts every payload, and its `relates` requires the response's header
  block to be `some answerHeaders` and the response bytes to be the request
  payload plus the handler's suffix; the inbound request header block is
  passed to the handler as callback metadata and is deliberately not one of
  the contract's operands; the request deadline is finite and below the
  driver's observation bound.
- **When:** the caller invokes public `Service.start` on the responder's
  `Service` handle for the exact key and, immediately on its return with no
  wait, invokes public `Client.request` on the caller with the request payload;
  once the request settles, the caller closes both clients.
- **Then:** the service start result is `.ok` (`service-start`); the request
  result is `.ok` and its payload equals the answer's bytes for this request —
  the request payload plus the handler's suffix (`request-answered`); the
  caller's parsed headers equal `some answerHeaders`, the `Answer`'s own block
  (`answer-headers`); the core handler's `IO` callback ran exactly once
  (`io-bridge-answered`); and the broker parsed the request `PUB` on the
  caller's accepted connection with a reply field, and parsed the response
  `HPUB` on the responder's distinct accepted connection whose subject is
  exactly that reply field, with a declared header-block size equal to
  `answerHeaders.encodedSize` and a declared body size equal to the answer's
  byte count, and the trace has exactly two accepted client connections, one
  per worker (`reply-subject`). Base observation: the base responder route
  dialled a separate responder episode connection, so three connections were
  accepted and the answer sat on the episode connection.

**Why:** the route's promise is that the answer is the handler's typed response
for the entry it accepted, published to that request's own reply subject with
its header block and bytes whole. An answer carrying only the request payload,
a dropped block, or a publication to another inbox could each still look like a
successful request. Binding the caller's result payload to the answer the
handler built from this request, the parsed headers to the `Answer`'s block,
the callback count to exactly one, and the broker's parsed reply field to the
response subject on a different accepted connection makes every part of that
promise observable.

## C2 — the responder is the core service session, not a second model

- **Boundary:** source-level conformance of
  `NatsTransport/LeanIn/Handler.lean` and `NatsTransport/LeanIn/Service.lean`
  to `Nats.Service.Session`, checked from the package source tree by the `c2`
  selector and by anchored review reading; it claims no runtime behaviour of
  its own.
- **Given:** the adapter keeps no second session model. `Service.lean`
  serializes the core session state and the next request id on the service
  handle's worker connection, and the removed shell is gone:
  `Service.lean` has no `Std.Mutex` over the core session model or accepted
  entries (the mutexes left in the module are the per-handle route/closed
  state, the per-invocation publication queue and the fault queue);
  `Handler.lean` and `Service.lean` contain no `LeanIn.Async.Service` import or
  reference; none of the removed identifiers `AcceptedEntries`, `Entry.cancel`,
  `fencedHandler`, `dispatchCapacity` appears; and no per-subscription
  `serveGuarded`/`serve` loop remains. Also, the removed shell no longer has a
  dedicated responder carrier lane: the route state is serialized on the
  service handle's worker connection via `spec.admit` and `completeOwner`,
  handler tasks run as non-blocking children on that worker, and no
  responder episode loop or handoff shell remains. The public `Responder` exposes the
  service's internal client handle plus the drain and fault routes with no
  accessor for the session state, a pending entry or the core phase, so no
  inspection API publishes a second session.
- **Then:** (R1, anchored review reading) `Reply.answer` has type
  `Nats.Service.Answer pending.handler.contract pending.payload` beside
  `pending : Nats.Service.Pending` (`Handler.lean:42-47`), so a reply cannot
  pair an answer with an entry it was not computed for. (R2, executable source
  relations in `Service.lean`) admission happens by
  `Nats.Service.Session.step` at the connection worker's request-admission
  site: the delivery hook calls `spec.admit patternsList current registration
  message`, the exact route binds `admit := exactAdmit service`, and
  `exactAdmit` applies `Nats.Service.Session.step service current.state
  (.request request)` (the machine route binds `admit := machineAdmit bundles`
  and `machineAdmit` applies `Nats.Service.Session.step (machineService
  bundles) current.state (.request request)`); completion happens by
  `Nats.Service.Session.completeWith` at the connection worker's completion
  site: `completeOwner` applies `spec.complete current res` on the
  connection's worker, the exact route binds its completion to
  `exactComplete`, and `exactComplete`
  applies `Nats.Service.Session.completeWith service current.state
  reply.pending reply.answer` followed by `keepState`. (R3, executable absence
  relations) the shell is gone: none of `Std.Mutex (Model`,
  `Std.Mutex AcceptedEntries`, `model : Std.Mutex`, `model.atomically` appears
  in `Service.lean`; no `LeanIn.Async.Service` occurs in `Handler.lean` or
  `Service.lean`; none of `AcceptedEntries`, `Entry.cancel`, `fencedHandler`,
  `dispatchCapacity` appears in either file; and no `def serve` or
  `serveGuarded` per-subscription loop remains in `Service.lean`. (R4, anchored
  review reading) the core session and its proofs are unchanged, and the
  package defines no second session model over them.

The `c2` selector reads `NatsTransport/LeanIn/Handler.lean` and
`NatsTransport/LeanIn/Service.lean` relative to the package root, prints one
`C2|<relation>|PASS|…` or `C2|<relation>|FAIL|…` line per executable relation
above, ends with `C2|result|PASS|c2` or `C2|result|FAIL|c2`, and exits `0` when
every relation holds, `1` when a relation fails, and `2` when a source file
could not be read. It reaches no runtime and no network.

Focused run, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service && lake env ./.lake/build/bin/nats-transport-leanin-contract-service c2'
```

### WC1 — one connection per worker with the service registration on that connection

- **Actor:** a NATS application with responder worker R and caller worker C,
  each a `Sched.Executor` on its own OS thread with one persistent
  `Runtime.withCarrierLoop`; each starts its public connection and client handle with `Connection.startOn`
  and its own executor and publishes a unique marker on its own connection.
- **Boundary:** public `Connection.startOn`, `Client.publish`, `Service.start` and
  `Client.request` against a real loopback `nats-server` 2.15.3, audited
  through the broker's parsed `CONNECT`/`SUB`/`PUB`/`HPUB` trace with each row's
  accepted-connection id.
- **Given:** the broker trace records accepted connection ids; R publishes
  `wc1.marker.r` and C publishes `wc1.marker.c` through their own public
  clients; R creates a `Service` handle over its connection with
  `Connection.service` and starts `Service.start` on that handle for one exact
  subject key; `echo:false` routes C's request to R's connection.
- **When:** C issues one public `Client.request` on the service key and the
  driver reads the trace after it settles.
- **Then:** exactly two `CONNECT` rows exist, their cids are the two marker
  `PUB` connections and every traced command is on one of those two
  connections, with no responder episode (`wc1-one-connection-per-worker`);
  the one service `SUB` is on R's marker connection and precedes the request
  `PUB` (`wc1-service-sub-on-worker-connection`); the one request `PUB` is on
  C's connection with C's cid distinct from R's and the request payload size
  (`wc1-request-on-caller-connection`); the one answer publication is on R's
  connection at the request's parsed reply field with the declared block/body
  sizes, the caller holds those exact bytes and block, and the core handler ran
  once (`wc1-answer-on-responder-connection`).
- **Why:** one connection per worker and registration on that connection are
  what let a worker's client and service work share one owner connection.
- **Reachability:** `red`. **Base observation:** the base responder route
  dialled a separate responder episode connection, so the trace carried three
  accepted connections and the service `SUB` and answer sat on the episode
  connection rather than R's marker connection; the request itself was already
  on C's connection.

### WC3a — queue-group registrations over worker connections load-balance one delivery per message

- **Actor:** three workers W1, W2 and caller C, each with its own executor,
  carrier loop and `Connection.startOn` connection with client handle; W1 and
  W2 each create a `Service` handle over their own connection with
  `Connection.service` and register `Service.startQueueGroup` on that handle
  for `wc3a.queue` in group `wc3a-group`.
- **Boundary:** public `Connection.startOn`/`Client.publish`/`Client.request` and public
  `Service.startQueueGroup` against the real broker trace.
- **Given:** markers `wc3a.w1.marker`, `wc3a.w2.marker`, `wc3a.c.marker`; both
  queue-group subscriptions installed; `echo:false`.
- **When:** C issues four sequential public requests with unique payloads.
- **Then:** exactly two `SUB` rows for `wc3a.queue` in group `wc3a-group`, one
  on each worker marker connection, accepted `CONNECT` count three and every
  row on one of those marker cids
  (`wc3a-subscriptions-on-worker-connections`); each request settles with its
  own payload plus one worker suffix, its parsed reply field carries exactly
  one answer on that worker's connection with the declared size, and total
  handler entries equal four (`wc3a-one-delivery-per-message`).
- **Why:** queue-group delivery must be one worker instance per message on
  per-worker connections, not per-episode subscriptions.
- **Reachability:** `red`. **Base observation:** five accepted connections
  (two responder episodes) with queue-group `SUB`s and answers on episode
  connections, not the worker marker connections.

### WC3b — separate subscriptions fan out to every worker

- **Actor:** three workers W1, W2 and caller C, each on its own worker
  connection; W1 and W2 each create a `Service` handle over their own worker
  connection with `Connection.service` and register separate `Service.start`
  routes on their handles for `wc3b.fanout` with distinct response suffixes and
  recorded payloads.
- **Boundary:** public `Connection.startOn`/`Client.publish`/`Client.request` and
  `Service.start` against the real broker trace.
- **Given:** markers `wc3b.w1.marker`, `wc3b.w2.marker`, `wc3b.c.marker`; two
  separate exact subscriptions; `echo:false`.
- **When:** C issues one public request on `wc3b.fanout`.
- **Then:** two non-queue `SUB` rows for `wc3b.fanout`, one on each worker
  marker connection, accepted count three and all rows on those marker cids
  (`wc3b-fanout-subscriptions-on-worker-connections`); W1 and W2 each entered
  once and recorded the request payload, the parsed reply field carries two
  answers one on each worker connection with that worker's declared size, and
  the caller holds one exact worker answer
  (`wc3b-fanout-reaches-every-worker`).
- **Why:** separate subscriptions must reach every worker's own connection.
- **Reachability:** `red`. **Base observation:** five accepted connections and
  fan-out `SUB`s/answers on responder episode connections.

### WC3c — ordered service stays on one worker's connection

- **Actor:** W1 on its own worker connection creates a `Service` handle over
  it with `Connection.service` and registers `Service.start` on that handle for
  `wc3c.ordered` with a handler recording payloads in order; C on its own
  worker connection issues three sequential requests.
- **Boundary:** public `Connection.startOn`/`Client.publish`/`Client.request` and
  `Service.start` against the real broker trace.
- **Given:** markers `wc3c.w1.marker` and `wc3c.c.marker`; W1's subscription
  installed; `echo:false`.
- **When:** C issues `wc3c-1`, `wc3c-2`, `wc3c-3` sequentially, awaiting each.
- **Then:** one `SUB` row for `wc3c.ordered` on W1's marker connection, W1 and
  C marker connections distinct, accepted count two and all rows on those two
  cids (`wc3c-single-worker-connection`); W1 recorded the three payloads in
  request order, all three answers are on W1's connection at each request's
  parsed reply field with the expected size, and each caller result holds its
  exact answer (`wc3c-ordered-delivery-in-order`).
- **Why:** ordered/stateful service stays on one worker's connection.
- **Reachability:** `red`. **Base observation:** three accepted connections
  (W1 client, episode, C client), with the `SUB` and answers on W1's episode
  connection.

### WC3d — stopping one worker closes its connection while the other keeps serving

- **Actor:** workers W1 and W2 on their own connections against the controlled
  loopback `RecordingPeer`, each starting its connection with public
  `Connection.startOn`, creating a `Service` handle with `Connection.service`
  and registering `wc3d.one` and `wc3d.two` through public `Service.start`;
  W1 stays live while the application stops W2's worker/executor without
  calling `Connection.close w2`.
- **Boundary:** public `Connection.startOn`/`Client.publish`/`Connection.onTerminal`/`Connection.nextReconnectEvent?`
  (the lane-free IO terminal observation), public `Service.start`, public
  `Sched.Executor.stop` on W2's worker, and the peer's ordered log, extended
  with `EOF|<cid>` on read-loop end and `MSG|<cid>|<subject>|<reply>` for
  delivered requests.
- **Given:** both clients have published markers `wc3d.w1.marker` and
  `wc3d.w2.marker`; both service `SUB` rows are on those marker connections;
  no other connections.
- **When:** after both markers and both service `SUB` rows are observed, a
  terminal hook on W2 (which records `Connection.nextReconnectEvent?` into a test
  cell) is registered; the driver stops W2's worker through public
  `Sched.Executor.stop` while W2's lane/carrier loop remains driven, without
  calling `Connection.close w2` and without releasing the lane root before
  observation; the driver waits boundedly for W2's peer `EOF` and the recorded
  terminal event, an expired bound leaving the relation false; then the peer
  delivers one request to W1's recorded subscription on `wc3d.one` with reply
  `wc3d.reply`.
- **Then:** accepted count is two with both marker cids accounted for and both
  service subscriptions on their own worker connections; peer `EOF` occurs on
  W2's marker connection and not on W1's; the recorded terminal observation is
  a parsed `ReconnectEvent.closed` carrying the typed
  `some (.transport (.transport .closed))` cause (constructor equality, never
  text) with no folded or later reconnecting event, proving stop-only terminal
  closure; no second `CONNECT`/new dial appears (accepted count stays two)
  (`wc3d-stop-closes-only-that-connection`); after W2's stop-triggered `EOF`
  and typed terminal are observed, W1's handler takes one entry and publishes
  the expected answer body on W1's own connection at the request's parsed reply
  field, W1 has no `EOF` and the accepted count remains two
  (`wc3d-remaining-worker-serves`).
- **Why:** stopping one worker owns and closes only that worker's connection.
- **Reachability:** `red`. **Base observation:** four accepted peer connections
  (W1 and W2 clients plus two responder episodes), subscriptions on episode
  connections rather than the worker marker connections, and no worker-owned
  stop-only closure or typed terminal exit; the answer appears on W1's episode
  connection, not W1's marker connection.

## C3 — a fast machine answer while the slow machine is still held

- **Actor:** a NATS application with distinct responder and caller worker
  lanes, each starting its public connection and client handle with `Connection.startOn` and its own executor,
  creates a `Service` handle over the responder worker's connection with
  `Connection.service` and calls public `Service.startMachine` on that handle
  with the slow bundle and then the fast bundle for their exact subjects, issues the
  slow public request on the caller worker, and then issues the fast public
  request before releasing the slow machine's gate on the responder worker.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Service.startMachine`
  and public `Client.request` at the caller's side, audited through the
  server's own debug/trace log. The gate and the entered cell are fixture
  controls the driver resolves; they are not the action boundary.
- **Given:** a broker whose trace log records each accepted connection and
  parsed command; both clients started on that endpoint before the service,
  with `echo:false` negotiated; the slow machine first resolves the entered
  cell and then awaits the driver's gate, so its public request stays
  unanswered while the gate is closed; the fast machine answers immediately;
  each bundle's contract binds its answer to that request's own payload plus
  its own suffix; the slow caller's request deadline is 30,000 ms, the fast
  caller's is 5,000 ms, and the driver waits at most 20,000 ms for the entry,
  the fast settlement and the slow settlement.
- **When:** the machine service start returns; the caller spawns the slow
  request; the driver waits for the slow machine's entered cell; the caller
  issues the fast request; the driver confirms the slow request is still
  unresolved when the fast one settles; only then does the driver resolve the
  slow machine's gate and await the slow request.
- **Then:** the start result is `.ok` (`concurrency-start`); the slow machine
  entered its suspension, the fast request settles `.ok` with the fast request
  payload plus the fast suffix, and the slow request is still unanswered at that
  moment (`fast-answered-while-slow-held`); releasing the gate settles the slow
  request `.ok` with the slow request payload plus the slow suffix
  (`slow-answered-after-release`); and for each request the broker parsed the
  request `PUB` with a reply field on the caller's connection and a response
  `HPUB` whose subject is exactly that reply field on the responder's distinct
  connection, with a zero-byte header block and a body size equal to that
  request's expected answer, on the responder worker connection distinct from
  the caller's request connection, with both accepted client connections
  accounted for (`concurrency-reply-subjects`). Base observation: the responder
  episode made three accepted connections.

**Why:** the route's promise is that one held machine does not block another
machine's service. A responder that served only the first configured
subscription would leave the slow machine held as expected but never answer the
fast one, and a caller-visible timeout still looks like a settled request; the
fast answer's own bytes, the slow request's unresolved state at that moment,
and the fast request's parsed reply field bound to its response subject on the
other connection are what distinguish a concurrent answer from a timeout or a
second answer on the wrong inbox. The slow request's later answer shows the
held machine was not abandoned.

## C4 — one responder answers a duplicate configured key once

- **Actor:** a NATS application with distinct responder and caller worker
  lanes, each starting its public connection and client handle with `Connection.startOn` and its own executor,
  creates a `Service` handle over the responder worker's connection with
  `Connection.service` and starts the public service route on that handle for
  one exact subject key supplied twice in the same configured subject list,
  then issues one public `Client.request` for that key from the caller worker.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Service.start` with
  the repeated key and public `Client.request` at the caller's side, audited
  through the server's own debug/trace log.
- **Given:** a broker whose trace log records each accepted connection and
  parsed command; a service that routes the key to one handler whose contract
  answers with the request payload plus a fixed suffix, and which counts each
  invocation; the configured subject list repeats that exact key rather than
  the scenario issuing two successive requests for one subscription.
- **When:** the service start returns and the caller issues one public
  `Client.request` on that key, then closes both clients.
- **Then:** the start result is `.ok` (`duplicate-start`); the request result
  is `.ok` and its payload equals the handler's answer for this request — the
  request payload plus the suffix (`duplicate-answered`); and the handler ran
  exactly once while the broker parsed exactly one response whose subject is
  the reply field parsed from that request's `PUB`, on the responder worker's
  connection distinct from the caller's request connection, with exactly two
  accepted client connections (`duplicate-one-answer`). Base observation: the
  responder episode made three accepted connections.

**Why:** a repeated configured key must not install a second subscription of
the same subject: the server would deliver the request to both and the
responder publish twice on the wire, and the caller can still see a single
successful answer. Counting the handler's invocations and the broker's parsed
responses, not only the caller's reply, makes the duplicate delivery visible.

## C5 — a wildcard or malformed service key is refused before its subscription

- **Actor:** an application with a worker lane that starts one client per
  sequential start on its own connection, creates a `Service` handle over that
  connection with `Connection.service`, and calls public `Service.start` on that
  handle for a wildcard subject, then for a malformed subject, then for an
  exact key as the positive control on the same controlled peer.
- **Boundary:** the controlled loopback peer's ordered parsed-command log: the
  `SUB`/`UNSUB` commands the peer received, not calls made to the fixture.
- **Given:** the controlled peer greets each accepted connection and records
  every parsed `SUB` and `UNSUB` with the connection id it arrived on; the peer
  answers the handshake and the setup flush, so the exact control's start can
  succeed; the wildcard subject carries a `*` token and the malformed subject
  carries an empty token.
- **When:** each start is invoked on its own connection's `Service` handle
  against that peer, and each client is closed after its start settles.
- **Then:** the wildcard start returns the typed `.command
  (.subscribeSubject subject)` error naming the wildcard, no `SUB` for the
  wildcard is recorded, and the peer saw exactly three accepted connections —
  one per start's client connection, with no responder episode —
  (`wildcard-refused`); the malformed start returns the same typed error naming
  the malformed subject with no `SUB` for it (`malformed-refused`); the exact
  control start returns `.ok` and its exact `SUB` is recorded on the control
  client connection, connection 2 (`refusal-control-subscribed`). Base
  observation: each base start opened a client and responder episode
  connection, so six were accepted and the control `SUB` was on episode
  connection 5.

**Why:** a wildcard subscription would accept requests no exact-key handler
owns and would never match the service's exact-key lookup, while a malformed
subject is not a publishable command the client can install. The peer's parsed
command log distinguishes a refusal that happens before any `SUB` from one that
merely reports an error after the subscription was attempted.

## C6a — a refusal during setup withdraws the subscription already made

- **Actor:** an application that starts its connection on the worker lane,
  creates a `Service` handle over it with `Connection.service`, and calls
  public `Service.start` on that handle with one exact key followed by a
  wildcard key on the controlled peer; the responder subscribes on that worker
  connection; the same run's exact-key start is the control.
- **Boundary:** the controlled loopback peer's one ordered log — its parsed
  `SUB`/`UNSUB` commands interleaved with the driver's
  `START_RETURNED|<cid>` marker — and the public start result; the bounded
  withdrawal gate is armed for the start.
- **Given:** the peer answers the control's setup flush and records every
  parsed `SUB`/`UNSUB` with the accepted-connection id; the bounded test gate
  in the successful subscription withdrawal is armed, and the driver holds it
  until the matching peer-parsed `UNSUB` is recorded; the exact key is
  subscribed before the wildcard is examined.
- **When:** the start returns with the wildcard's typed refusal after the
  driver observed the gate entry and the exact key's parsed `UNSUB`, released
  the gate, and observed the public start settle.
- **Then:** the start result is `.command (.subscribeSubject subject)` naming
  the wildcard; in that gate-controlled log the exact key's `SUB` on that
  start's client connection (connection 1) precedes its matching `UNSUB`, which
  precedes the `START_RETURNED|1` marker appended only after the public start
  settled, and no wildcard `SUB` is recorded (`setup-refusal-rollback`); the
  same run's exact-key control start returns `.ok`, its `SUB` is recorded on
  client connection 0, precedes its `START_RETURNED|0` marker, and the peer
  accepted exactly four connections across the four starts
  (`rollback-control-subscribed`). Base observation: each start opened a client
  and episode connection (eight acceptances), with the control and setup
  `SUB`s on episode connections 1 and 3.

**Why:** a start that fails after it already claimed a subscription must not
leave that claim live, or the process has a responder it cannot name and the
broker keeps delivering to it. The matching `SUB`/`UNSUB` pair on the same
connection, in that order, is what shows the earlier claim was withdrawn rather
than the start simply reporting its error.

## C6b — a withheld setup flush withdraws the subscription it installed

- **Actor:** an application that creates a `Service` handle over its own
  connection with `Connection.service` and calls public `Service.start` on that
  handle for one exact key on the controlled peer after the peer is set to
  withhold the post-subscription flush `PONG`.
- **Boundary:** the public start result and the peer's one ordered log of
  parsed `SUB`/`UNSUB` commands interleaved with the driver's
  `START_RETURNED|<cid>` marker; the bounded withdrawal gate is armed for the
  start.
- **Given:** the peer acknowledges the handshake `PING` but withholds later
  flush `PING`s; the exact key's `SUB` is recorded before the flush is sent;
  the bounded test gate in the successful subscription withdrawal is armed,
  and the driver holds it until the matching peer-parsed `UNSUB` is recorded.
- **When:** the start's setup flush reaches the peer and receives no
  acknowledgement within the client's flush deadline; after the driver has
  observed the gate entry and the exact key's parsed `UNSUB`, it releases the
  gate and observes the public start settle.
- **Then:** the start returns the typed `.flushTimeout 5000`; in that
  gate-controlled log the exact key's `SUB` on that start's client connection
  (connection 2) precedes its matching `UNSUB`, which precedes the
  `START_RETURNED|2` marker appended only after the public start settled
  (`flush-failure-rollback`). Base observation: the episode connection was 5
  and the client connection 4.

**Why:** the flush is what confirms the broker holds the subscription, so a
start that cannot get that acknowledgement has not established the responder
and must not leave the claim behind. The `UNSUB` matching the recorded `SUB`
shows the failed setup withdrew what it installed instead of returning a
timeout over a live subscription.

## C6c — the cleanup failure takes precedence after a fatal setup flush

- **Actor:** an application that creates a `Service` handle over its own
  connection with `Connection.service` and calls public `Service.start` on that
  handle for one exact key on the controlled peer while the peer answers the
  setup flush with a fatal `-ERR`.
- **Boundary:** the public start result and the same peer's ordered parsed
  `SUB`/`UNSUB` log.
- **Given:** the peer records the exact key's `SUB` and the fatal response;
  the server has ended the session, so the connection is closed when cleanup
  runs; the same run also performs the exact-key control and the setup-refusal
  start on their own connections, and its `setup-refusal-rollback` relation
  requires that connection's exact-key `SUB` to be followed by a matching
  `UNSUB`, so the same ordered log is shown to record a withdrawal when one is
  made.
- **When:** the start observes the fatal protocol error at its setup flush and
  attempts to withdraw the subscription it installed.
- **Then:** the peer records the exact-key `SUB` on client connection 3 and the
  fatal response (`FATAL|3`); the withdrawal cannot reach the now-closed
  connection, so no `UNSUB` for that subscription reaches the peer, while the
  same run's `setup-refusal-rollback` relation has a matching `SUB`/`UNSUB`
  pair on its own connection 1 as the positive control; and the start result is
  the cleanup `.command (.phase (.closed _))` error rather than the initiating
  protocol error (`cleanup-error-precedence`). Base observation: the fatal
  response and subscription sat on episode connection 7 after client
  connection 6.

**Why:** the caller must learn that the subscription may still be live, not the
protocol error that began the rollback. A start that returns the initiating
error claims a failure the cleanup did not observe, while a start that reports
success or a subscription error would have to explain how withdrawal reached a
closed connection. The same run's successful setup-refusal rollback shows the
peer log detects `UNSUB` on a connection where withdrawal is possible, so the
absent `UNSUB` here is evidence about the closed connection rather than about
the log; the fatal response, the recorded `SUB`, that absent `UNSUB` and the
closed-phase error together bind the reported failure to what cleanup actually
saw.

## C7 — an arrival is dispatched by the pattern it matches, not by another handler

- **Actor:** a LeanIn application that starts one public TCP connection and
  client handle, creates a `Service` handle over it with `Connection.service`,
  and calls public `Nats.Transport.LeanIn.Service.startWildcard` on that handle
  with the patterns `a.*` and `b.*`; a controlled loopback peer supplies the
  inbound messages and records the commands the responder sends.
- **Boundary:** public `Connection.startOn`, public `Connection.service`, public
  `Service.startWildcard` and public `Service.Responder.drain` over
  `NatsTransportLeanInTest.ServicePeers.RecordingPeer`'s loopback connection,
  with the same still-open client's public `Connection.flush` confirming the peer's
  reader had processed the responder's publications: the peer's parsed `SUB`
  rows, the `MSG` frame it sends for each delivery, and its parsed publication
  records with each publication's subject and complete body bytes. No broker is
  launched, and nothing outside loopback is reached.
- **Given:** a wildcard service with one `a.*` handler whose reply-bearing,
  headerless answer is the fixed bytes `matchedResponse`, and one `b.*` handler
  whose answer is the distinct fixed bytes `nonmatchingResponse`; the route's
  subscription list is `["a.*", "b.*"]`; the peer records every `SUB`'s
  subject, sid and accepted connection, and every publication's subject and
  body.
- **When:** `startWildcard` returns; the peer delivers the positive-control
  message at the concrete subject `b.example` over the subscription recorded
  for `b.*` with reply field `replyB` and its own payload, then delivers the
  target message at the concrete subject `a.example` over the subscription
  recorded for `a.*` with reply field `replyA` and its own payload. The returned
  `Responder` is retained: bounded response observations follow the deliveries
  as watchdogs only and may expire, and their outcome gates nothing that
  follows; the fixture then invokes its public `drain` and requires it to
  settle, requires the same still-open client's public `flush` to settle on its
  own `PONG`, and only then reads the peer's log for the final snapshot.
- **Then:** the start returns `.ok` (`wildcard-start`); each registered pattern
  is bound to its own recorded sid on the single client connection, with
  exactly one accepted connection and every pattern `SUB` on it
  (`wildcard-subscriptions`; base observation: two accepted connections with
  the `SUB`s on episode connection 1); the target `MSG` frame's subject is `a.example`,
  its sid and connection are those of the parsed `SUB` row whose subject is
  `a.*`, and its reply field is `replyA` (`wildcard-target-bound`); the public
  drain settles (`wildcard-drain-settled`) and the same client's flush settles
  on its `PONG` (`wildcard-flush-settled`); the responder's parsed publication
  subject equals that same `MSG` reply field and its body bytes equal
  `matchedResponse` (`wildcard-target-answered`); no parsed publication on that
  reply field has body bytes equal to `nonmatchingResponse` after both settled
  (`wildcard-target-no-nonmatching`); and, as the same-run positive control,
  the `b.example` `MSG` is bound to the recorded `b.*` `SUB` sid and its own
  `replyB`, and the same detector finds a publication on `replyB` whose body
  bytes equal `nonmatchingResponse` (`wildcard-control-answered`). The bounded
  starts, observations, drain and flush are watchdogs only: immediately after
  the client's flush `PONG` the consumer has already processed every `PUB` byte
  written before the flush, because a producer's sends cannot pass a message on
  the same connection to a consumer's read.

Focused run, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service wildcard'
```

**Why:** a concrete arrival that matches `a.*` must be admitted by that
pattern's own subscription, answered by its matching handler, and correlated to
that arrival's reply field. A responder that selected a handler by the
configured pattern rather than by the received subject, or that answered from
the other handler, could still publish on the right reply and look successful
to a caller that reads only the subject. Binding the `MSG` subject, sid,
connection and reply to the parsed `a.*` `SUB` row, requiring the matching
handler's body bytes on that reply, requiring the other handler's bytes to be
absent there, and then finding those bytes through the same detector on the
control's own reply is what shows the dispatch chose the handler the arrival
matches. The absent `b.*` body is claimed only once the retained responder's
drain settled every accepted entry and publication attempt and the same
client's flush settled on its `PONG`, so the absence is a property of the
completed run rather than of a quiet window; the positive control shows the
same detector finds the `b.*` bytes where they must appear.

## C8 — one arrival matching two registrations is answered exactly once per handler

- **Actor:** a LeanIn application that starts one public TCP connection and
  client handle, creates a `Service` handle over it with `Connection.service`,
  and calls public `Nats.Transport.LeanIn.Service.startWildcard` on that handle
  with the patterns `a.*`, `a.>` and `b.*`; a controlled loopback peer supplies
  the inbound messages and records the commands the responder sends.
- **Boundary:** public `Connection.startOn`, public `Connection.service`, public
  `Service.startWildcard` and public `Service.Responder.drain` over
  `RecordingPeer`'s loopback connection, with the
  same still-open client's public `Connection.flush` confirming the peer's reader
  had processed the responder's publications: the peer's parsed `SUB`, `MSG`
  and publication records, including each publication's subject and complete
  body bytes. No broker is launched, and nothing outside loopback is reached.
- **Given:** a wildcard service whose handlers and registration patterns are
  `a.*`, `a.>` and the nonmatching control `b.*`, each handler's reply-bearing,
  headerless answer being its own distinct fixed bytes — `a.*`'s, `a.>`'s and
  the control's; the route's subscription list is `["a.*", "a.>", "b.*"]`; the
  peer records every `SUB`'s subject, sid and accepted connection, and every
  publication's subject and complete body.
- **When:** `startWildcard` returns; the peer delivers one logical message at
  the concrete subject `a.example` twice, once over the subscription recorded
  for `a.*` and once over the subscription recorded for `a.>`, both times with
  the same fixed payload and the same reply field; then delivers the control
  message at the concrete subject `b.example` over the subscription recorded for
  `b.*` with its own separate reply. The returned `Responder` is retained:
  bounded response observations follow the deliveries as watchdogs only and may
  expire, and their outcome gates nothing that follows; the fixture then invokes
  its public `drain` and requires it to settle, requires the same still-open
  client's public `flush` to settle on its own `PONG`, and only then reads the
  peer's log for the final snapshot.
- **Then:** the start returns `.ok` (`overlap-start`); each registered pattern
  is bound to its own recorded sid on the single client connection, with the
  three sids distinct and exactly one accepted connection carrying every
  pattern `SUB` (`overlap-subscriptions`; base observation: two accepted
  connections with the `SUB`s on episode connection 1); each delivery's actual `MSG` subject,
  sid and connection are those of the parsed `SUB` row of the pattern the
  delivery selected, its reply field is the intended one, and the two target
  records agree on subject and reply (`overlap-deliveries-bound`); the public
  drain settles (`overlap-drain-settled`) and the same client's flush settles on
  its `PONG` (`overlap-flush-settled`); on the shared target reply, counted by
  each handler's own response body, the `a.*` handler's body appears exactly
  once and so does the `a.>` handler's (`overlap-exactly-once`); no publication
  on that reply carries the `b.*` handler's body (`overlap-target-no-b`); and,
  as the same-run positive control, the control delivery is bound to the parsed
  `b.*` `SUB` row and the same counter finds exactly one `b.*` body on the
  control's own reply (`overlap-control-answered`). The bounded waits are
  watchdogs only, and the claim holds only after the drain and flush settled.

Focused run, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service overlap'
```

**Why:** one logical arrival that matches two registered patterns must reach
each matching handler once and produce exactly one response for each on that
arrival's reply, not one response per subscription. A route that runs a serving
loop per registration, and has each loop admit every handler matching the
concrete subject, still gets the right reply subject and the right handler
bytes, and a caller that reads only the first answer cannot tell that each
handler answered twice. Counting the parsed publications on the shared reply by
each handler's own response bytes binds the outcome to the one arrival the
driver delivered, and a duplicate answer is visible as a count of two. The
nonmatching control's separate reply shows the same counter finding its one
answer where it must, and the counted publications are the complete log because
the retained responder's drain and the same client's flush both settled first.

## HP1 — `start` sends a handler's queued messages in order before its answer

- **Actor:** a NATS application with distinct responder and caller worker
  lanes, each starting its public TCP connection and client handle with `Connection.startOn` and its own
  executor, creates a `Service` handle over the responder worker's connection
  with `Connection.service` and starts public
  `Nats.Transport.LeanIn.Service.start` on that handle for one exact subject
  key whose handler queues, through its
  `respondWithPublish` publisher, two distinct side subject/payload pairs in
  that order and returns its one ordinary typed `Answer`, subscribes the caller
  worker to those exact side subjects, and issues one public `Client.request`
  on the caller worker.
- **Boundary:** two worker clients against one real loopback `nats-server`
  2.15.3: public `Connection.startOn`, public `Client.subscribe`/`Subscription.next`,
  public `Client.request`, public `Service.start`, public
  `Service.Responder.client` and public `Client.publish` for the marker, public
  `Service.Responder.drain`, audited through the server's own debug/trace log.
- **Given:** a broker whose trace log records each accepted connection and
  parsed command; both worker clients started on that endpoint before the
  service; the handler's contract binds its answer to this request's payload
  plus a fixed suffix and the answer carries no header block; each side subject
  is a distinct exact publish subject; the marker payload differs from both
  queued payloads and its body size differs from theirs, so a marker row and a
  handler row on the same subject cannot be confused; every publisher call the
  handler makes completes while the callback is running; the markers are
  published through `Responder.client` on the responder worker's connection,
  the same connection that carries the service subscription, the handler's
  queued publications and the answer, distinct from the caller worker's request
  connection, with accepted connection count two; the request deadline is
  finite and below the driver's observation bound.
- **When:** the caller publishes the marker on each side subject through the
  responder's public client and consumes those exact bytes on its own
  subscription; the driver then arms both side subscriptions' reads and waits
  until each read has registered, issues the public request, observes each side
  subscription's exact bytes as they arrive, and waits for the request's
  answer; the driver drains the responder and closes both clients.
- **Then:** the service start returned a responder and the request was issued
  (`hp1-start`); each marker was delivered with its exact bytes and the parsed
  trace carries its `PUB`, with no reply field, on the responder worker's
  connection (the same connection as the service subscription and answer,
  distinct from the caller's request connection) before this request's `PUB`
  (`hp1-marker`);
  each of the caller's side subscriptions then yields exactly its own queued
  handler payload (`hp1-side-deliveries`); the parsed trace carries exactly one
  `PUB` on each side subject with that payload's body size, no reply field, on
  the responder worker connection that also published the answer
  (`hp1-responder-publications`); in the same ordered parsed-publication list,
  this request's `PUB` precedes exactly one `PUB` on the first side subject
  carrying that queued payload's body size, which precedes exactly one `PUB` on
  the second side subject carrying that queued payload's body size, which
  precedes exactly one answer `PUB`, whose subject is the reply field parsed
  from this request's `PUB` on the caller's connection, on the responder worker
  connection shared by the handler's queued publications, with a body size
  equal to the answer's bytes and no header block (`hp1-fifo-before-answer`);
  and the
  request settled `.ok` carrying exactly the answer's bytes and no header
  block, with exactly one publication on its parsed reply field
  (`hp1-answer-once`).
- **Why:** the route's promise is that a message the handler asked for is on
  the wire before the answer that request receives. An answer that arrives
  without the side messages, a flush that sends only one of them, a reordering,
  or a side publication attributed to another connection would each still leave
  the caller with a successful answer. Exact bytes from the caller's own
  subscriptions plus the marker-bound responder worker connection, shared by
  the service subscription, side publications and the answer, and the parsed
  trace's two body sizes and their order before the reply field are what make
  the before-answer claim, and distinguish the handler's own messages from the
  control publication and from a second responder.

## HP2 — `startQueueGroup` keeps the same handler-publish order

- **Actor:** the same application, with the responder creating a `Service`
  handle over its connection with `Connection.service` and starting public
  `Nats.Transport.LeanIn.Service.startQueueGroup` on that handle for the exact
  key with one service and one explicit queue group.
- **Boundary:** the same two worker clients, public service route and parsed
  broker trace as HP1. The scenario makes no claim about queue-group topology,
  distribution or same-subject delivery: it observes one service instance and
  the messages that instance's handler queued.
- **Given:** the same broker, markers, queued payloads, handler contract and
  finite deadlines as HP1, with its own exact request key; the queue group
  names one group on that one configured subject.
- **When:** the caller publishes and consumes the same markers through
  `Responder.client`; the driver arms both side subscription reads and
  waits until each has registered, issues the same public request payload on
  its own request key, observes each side subscription's exact bytes as they
  arrive, and waits for the answer; the driver drains the responder and closes
  both clients.
- **Then:** the six HP1 relations hold under the queue-group route
  (`hp2-start`, `hp2-marker`, `hp2-side-deliveries`,
  `hp2-responder-publications`, `hp2-fifo-before-answer`, `hp2-answer-once`):
  each side subscription yields its exact queued payload, the markers bind to
  the responder worker connection and the handler's queued publications and the
  answer share that single responder connection, and the same ordered
  parsed-publication list places this request's `PUB` before exactly one `PUB`
  on the first side subject carrying that queued payload's body size, before
  exactly one `PUB` on the second side subject carrying that queued payload's
  body size, before exactly one answer `PUB` on the request's parsed reply
  field (`hp2-fifo-before-answer`).
- **Why:** both `IO` entry points promise the same handler-publish behavior, so
  the group route must serialize the invocation's queue the same way. Binding
  only the single-service route would leave the documented queue-group route
  unverified while both start successfully.

## HP3 — the first refused queued publication faults once, drops the tail, and answers nothing

- **Actor:** a NATS application that starts distinct public TCP connections
  with client handles for a responder and a caller, creates a `Service` handle
  over the responder connection with `Connection.service` and starts public
  `Nats.Transport.LeanIn.Service.start` on that handle for two exact keys — a
  control key and a key whose
  `respondWithPublish` handler queues a 512-byte payload on one valid side
  subject and then a small otherwise publishable pair on a second valid side
  subject before returning its ordinary answer — subscribes the caller to both
  side subjects, and issues the public in-limit control request and then the
  public failing request.
- **Boundary:** two worker clients against one real loopback `nats-server`
  2.15.3 whose greeting advertises `max_payload: 128`: public `Connection.startOn`,
  public `Client.subscribe`/`Subscription.next`, public `Client.request`,
  public `Service.start`, public `Service.Responder.client` and
  public `Client.publish` for the markers, public `Service.Responder.nextFault`
  and public `Service.Responder.drain`, audited through the server's own
  debug/trace log.
- **Given:** the broker's greeting advertises the 128-byte payload limit, so
  the client refuses the first queued 512-byte publication before any byte of
  it exists; the control handler answers within the limit with no header block;
  the failing handler queues the refused 512-byte message first and a small
  valid tail pair second, then returns its ordinary answer; the caller
  subscribes to both side subjects; both markers are in-limit bytes published,
  one on the refused message's subject and one on the exact tail subject,
  through `Responder.client`, the responder worker's connection, before
  the failing request, and their body sizes differ from the refused payload's
  and the tail payload's sizes, so a marker row and a would-be handler row
  cannot be confused; the failing request's deadline is finite and below the
  driver's fault bound.
- **When:** the caller publishes both markers through the responder's public
  client and consumes their exact bytes, issues the control request and reads
  its answer, then issues the failing request and observes its settlement; the
  driver reads `Responder.nextFault`, drains the responder, closes the
  responder client and performs one more bounded fault read.
- **Then:** the service start returned a responder (`hp3-start`); the control
  request settled `.ok` with exactly the control answer and the parsed trace
  carries its single answer `PUB` on that control request's parsed reply field,
  on the responder worker's connection shared by both keys of the one start
  (`hp3-control-answered`); both markers were delivered with their exact bytes
  and their parsed `PUB`s, with no reply field, appear on the responder
  worker connection (the same connection as both service registrations, distinct
  from the failing request's connection) before the failing request's `PUB`
  (`hp3-markers`); the failing request settled `.ok` as `.timeout` and the
  parsed trace carries no publication on its parsed reply field
  (`hp3-failing-request-unanswered`); `Responder.nextFault` returned exactly
  `the service publication failed: the session refused the command: Nats.Client.Session.CommandError.connection "publish: the payload is 512 bytes and the server accepts at most 128"`
  (`hp3-publication-fault`), and the bounded read after the drain and close
  observed the queue's end (`hp3-one-fault`); the caller received no delivery
  on either side subject after the failing request, and on this scenario's
  connections the parsed trace carries only the two markers there and no
  publication on the refused message's own subject beyond its marker
  (`hp3-no-tail-publication`); and the drain returned without error
  (`hp3-drain-returns`).
- **Why:** the accepted policy is that the first queued publication the client
  refuses ends the flush, releases the entry without an answer, and reports one
  typed fault. An implementation that attempted the tail would put a message on
  the wire after a failure the caller must not mistake for success; one that
  still completed the entry would answer a request whose side publishing
  failed; and one that reported the fault more than once would multiply the
  failure. The same run's in-limit control request and its two tail-side
  markers are the detectors: the control proves an accepted request's answer is
  published on its own reply field, and the markers prove a delivery on each
  side subject is observable at all, so the absent later publication is
  evidence rather than an unexercised detector.

## HP4 — drain waits for a held failing queued publication and its fault

- **Actor:** a NATS application with distinct responder and caller worker
  lanes, each starting its public TCP connection and client handle with `Connection.startOn` and its own
  executor, creates a `Service` handle over the responder worker's connection
  with `Connection.service` and starts public
  `Nats.Transport.LeanIn.Service.start` on that handle for a control key and
  reads one in-limit control answer, then arms the service's publication hold
  gate and starts public `Nats.Transport.LeanIn.Service.start` on a `Service`
  handle over that same responder worker connection for a second key (no extra
  connection), whose handler queues a 512-byte
  payload on one valid side subject and then a small otherwise publishable pair
  on a second valid side subject, subscribes the caller worker to both side
  subjects, and issues a public request and public `Service.Responder.drain`.
- **Boundary:** the same public clients and service routes as HP1, against a
  loopback `nats-server` 2.15.3 whose greeting advertises `max_payload: 128`,
  with two service seams as deterministic fixture controls: the publication
  seam reports entry after the handler has queued its messages and before the
  adapter's first `Client.publish`, and the fault-callback seam reports entry
  after the fault was reported on the responder's fault queue and before the
  callback leaves the fault fence. Each waits for the driver's release. The
  gates are not the action boundary; the scenario acts through the public
  request, drain, subscriptions and fault read.   Both services register on the
  responder worker's single connection; the control service is started and its
  request completes before the single shared `NatsTransport.Gate` is armed.
  The markers are published through `Responder.client` on the responder
  worker's connection, the same connection that carries both service
  registrations and the answer, distinct from the caller's request connection.
- **Given:** the control request is admitted and answered within the limit on
  its own parsed reply field before the single shared `NatsTransport.Gate` is
  armed; that gate's publication and fault-callback holds are armed before the
  second service starts; that handler queues the refused
  512-byte message first and a small valid tail second, then returns its
  ordinary answer; both markers are in-limit bytes published, one on the
  refused message's subject and one on the tail subject, through
  `Responder.client`, the responder worker's connection, before the request, and
  their body sizes differ from the queued payloads' sizes; the
  request deadline is finite and below the driver's observation bound.
- **When:** the caller publishes both markers through the responder's public
  client and consumes their exact bytes; the driver issues the request, waits
  for the publication gate's entry, starts public `Responder.drain` and
  executes one of its steps to observe that its continuation has not fired,
  releases the publication gate, waits for the fault-callback gate's entry,
  reads `Responder.nextFault`,
  executes one step of a computation awaiting that same drain task to observe
  whether its continuation fires while the callback is held, releases the
  callback gate, and observes the request settlement, the side subscriptions
  and the drain's return before closing both clients.
- **Then:** both service starts returned responders, the control request
  settled `.ok` with exactly the control answer and its single parsed `PUB` on
  its own reply field on the responder worker's single connection, and the
  request was issued (`hp4-start`, `hp4-control-answered`); both markers were
  delivered with their exact bytes and their parsed `PUB`s appear on that same
  responder worker connection (the control and failing services share it,
  distinct from the caller's request connection) before the
  request's `PUB` (`hp4-markers`); the publication gate reported its hold
  before release (`hp4-flush-held`); the drain's continuation had not fired
  while the first queued publication was held before its client write
  (`hp4-drain-still-pending`); after release `Responder.nextFault` returned
  exactly `the service publication failed: the session refused the command: Nats.Client.Session.CommandError.connection "publish: the payload is 512 bytes and the server accepts at most 128"`
  (`hp4-publication-fault`); the fault-callback gate reported its hold after
  that report (`hp4-fault-callback-held`); the same drain's continuation had
  not fired while the callback gate remained held, observed by executing one
  step of a computation that awaits that drain task (`hp4-drain-pending-during-fault`);
  the bounded read after the drain and close observed the queue's end
  (`hp4-one-fault`); the caller received no delivery on either side subject
  after the request and on this scenario's connections the parsed trace carries
  only the two markers there and no publication on the request's parsed reply
  field (`hp4-no-tail-or-answer`); and the drain returned without error only
  after the failed flush and its fault callback had settled
  (`hp4-drain-returns`).
- **Why:** a drain that returns while a handler's queued publication is still
  suspended claims the accepted work is finished while a message the handler
  asked for has not even been refused, and one that returns while the fault
  callback is still held reports the failure before the responder has finished
  with it. Holding the first queued send and then the callback deterministically
  at their seams, and observing that the same drain's continuation has not
  fired at each point, shows the drain is joined to both the failed publication
  and its fault callback rather than merely to the handler's return. After the
  callback releases, the one typed fault, the absent tail and answer, and the
  drained return show the same failure in flight completed through the
  responder's fault path rather than being abandoned or multiplied.

## SH1 — Service handle defaults, registration options and queued publications

- **Actor:** a NATS application on dedicated worker lanes that creates two
  `Service` handles over one `Connection` with distinct `Client.Config`
  defaults, registers service routes on `Service` handles with configured
  `subscriptionOptions` and `queueGroup`, publishes directly through
  `Service.client` and `Responder.client`, and issues requests through
  `Client.request` whose `respondWithPublish` handlers queue side
  publications.
- **Boundary:** public `Connection.service`, `Service.config`,
  `Service.client`, `Responder.client`, `Service.start`,
  `Service.startQueueGroup`, public `Client.publish`, `Client.subscribe`,
  `Client.request` and `Subscription.next`, driven against a real loopback
  `nats-server` 2.15.3 and the controlled loopback `RecordingPeer`, with
  structured deliveries and each broker/peer trace as observation surfaces.
- **Given:** two Service handles over one Connection carry distinct default
  header blocks and subject prefixes; another handle carries
  `subscriptionOptions := { queueCapacity := 0 }` beside a valid-options
  control handle; another carries `queueGroup := some "g-default"` beside an
  explicit `Service.startQueueGroup ... "g-explicit"` route and an ungrouped
  control; a responder handle carries the default header fields
  `[("A","1"),("B","2"),("A","3"),("c","4")]`; another carries
  `subjectPrefix := some "pre"`, an exact handler keyed at its prefixed route
  subject, and a wildcard service handler keyed at the effective prefixed
  wildcard pattern `pre.sh1.wild.*` started through `Service.startWildcard`
  with the unprefixed route subject `sh1.wild.*`; another queues two side
  publications before its answer.
- **When:** the application publishes through each handle's `Service.client`
  and through `Responder.client`, starts routes with valid and invalid
  options and with no-group, explicit-group and control groups, starts the
  prefixed wildcard route and issues a request on `pre.sh1.wild.one`, issues
  one request per handler-publish route, and reads the structured deliveries,
  parsed peer events and parsed broker trace.
- **Then:** the two handles' `Service.config` and `Service.client` configs
  report their own defaults, each direct publish carries that handle's
  default header block and prefix and no cross-bleed on the structured
  subscriber delivery (`sh1-service-client-defaults`); the zero-capacity
  `subscriptionOptions` start returns typed
  `ConnectionError.command (.capacity 0)` with no peer `SUB` for the route
  while the same-run valid-options control subscribes and answers a request
  (`sh1-subscription-options-default`); the no-group start registers a `SUB`
  with `g-default` and the explicit route registers one with `g-explicit`,
  with an ungrouped control, each sub row bound to its subject, group, sid
  and answering connection (`sh1-queue-group-default`); the queued side
  publication carries exactly the ordered statusless header fields
  `[("A","1"),("B","2"),("A","3"),("c","4")]` as a structured header block
  while the answer carries no default headers and settles the request
  (`sh1-queued-publish-header-merge`); the queued publication to `side` is
  delivered on `pre.side` while the answer is published on the caller's
  unprefixed reply subject and settles the request, and the prefixed
  wildcard route's parsed trace carries the wire subscription
  `pre.sh1.wild.*` exactly once with no `pre.pre...` or raw pattern while
  the request on `pre.sh1.wild.one` is admitted, its handler answer carries
  that delivered subject in its bytes and its own header block, exactly one
  answer publication on the request's reply settles the caller, and the
  exact-route prefix checks remain positive controls
  (`sh1-queued-publish-subject-prefix`); on one request the parsed trace
  places the queued publication(s) before the answer publication on the
  request's parsed reply subject and the caller settles with the answer bytes
  (`sh1-queued-publication-precedes-answer`); and `Responder.client` returns
  the internal client handle whose publishes carry the same default headers
  and prefix as `Service.client`, with `Service.config` matching those
  defaults and the handle closing with the service
  (`sh1-responder-client-defaults`).
- **Why:** a Service handle's defaults are the promise its routes, internal
  client and handler-side publications keep; a caller that receives a
  successful answer cannot tell whether defaults bled across handles, whether
  options were ignored, whether a queued side message carried different
  headers or an unprefixed subject, whether a prefixed wildcard route
  subscribed twice or dispatched the unprefixed pattern against the delivered
  prefixed subject, or whether the answer preceded the side publication.
  Binding each structured delivery and parsed trace row to its own handle,
  subject, header block, payload and request makes each default, dispatch and
  ordering rule observable, and same-run controls establish every absence.

## SH2 — Worker-bound Service operations, one connection per worker and lifecycle isolation

- **Actor:** a NATS application on dedicated worker lanes that creates
  `Service` handles through `Connection.service`, invokes public
  `Service.start`/`Service.startMachine`, `Service.drain` and `Service.close`
  from owning lanes, unbound contexts and foreign workers, serves and
  requests on one Connection per worker, holds an accepted `respondWithPublish`
  `IO` handler at its admitted-to-handler gate while closing a Service
  handle, holds a dedicated route's prepared `respondWithPublish` handler batch
  at the post-batch-preparation publication gate while closing that route's
  Service handle, and keeps a live control route whose queued publication is
  the positive control.
- **Boundary:** public `Connection.service`, `Service.start`,
  `Service.startMachine`, `Service.drain`, `Service.close`,
  `Service.client`, `Responder.client`, `Responder.nextFault`,
  `Client.request`, `Client.publish`,
  `Client.subscribe`, `Subscription.next` and `Connection.flush`/
  `Connection.close`, observed through the parsed broker trace and the
  controlled loopback `RecordingPeer`.
- **Given:** a worker-bound Connection and its Service handle; unbound
  `Task.Ctx` stepping for creation and operation; a worker B attempting
  creation and operations for worker A's Connection and handle; a handle
  drained or closed beside a control handle over the same connection; two
  worker lanes each opening one Connection on their own executor; a held
  machine handler admitted for a peer-delivered request while a sibling
  Service handle and Client handle share the Connection; a Service handle
  serving a live control `respondWithPublish` route and a held
  `respondWithPublish` `IO` route, with the live control's queued
  publication observed on the parsed peer trace with its exact subject and
  payload before the held route's request is admitted and held at its
  admitted-to-handler gate for `Service.close`; a dedicated Service handle over
  the same Connection whose `respondWithPublish` handler is started after
  arming the publication gate, queues a side publication and returns its answer
  immediately, and is held at the post-batch-preparation publication gate
  after its batch is prepared and before the owner write while the live control
  route still serves; a drained two-route Service
  handle with a parked `Responder.nextFault` read on one route's responder;
  and a sibling Client handle subscription with a scripted delivery beside a
  Service handle closed twice.
- **When:** the application steps `Connection.service` under an unbound
  context and from a foreign worker; starts and drains a handle from a
  foreign worker and an unbound context; drains or closes a handle and then
  starts and drains it again while closing it again; issues a single request
  from the caller worker to the responder worker's Service route; starts
  `Service.drain` while the accepted handler is held, releases the gate and
  observes the answer and registration withdrawal; parks a
  `Responder.nextFault` read on one route's responder before draining a
  two-route handle beside a sibling Client subscription and then reads
  `Responder.nextFault` again; closes a handle while its admitted
  `respondWithPublish` `IO` handler is held at the gate, then releases the
  gate so the handler completes and queues its side publication after close;
  closes the dedicated prepared-batch handle while its batch is held at the
  publication gate, releases that gate, and issues another request to the live
  control route; and closes a handle twice.
- **Then:** the unbound `Connection.service` returns typed `.workerUnbound`
  with no handle while the owning-lane control creates one
  (`sh2-service-create-unbound-refused`); the foreign-worker creation
  returns typed `.wrongWorker` while the owning-lane control succeeds
  (`sh2-service-create-wrong-worker-refused`); `Service.start` and
  `Service.drain` from worker B both return typed `.wrongWorker` with no peer
  `SUB`, state change or connection end and the owning-lane control starts,
  answers and drains (`sh2-service-operation-wrong-worker-refused`);
  `Service.start` under an unbound context returns typed `.workerUnbound`
  with no `SUB` while the owning-lane control works
  (`sh2-service-operation-unbound-refused`); after `Service.drain` or
  `Service.close`, `Service.start` and repeated `Service.drain` return typed
  `.handleClosed`, `Service.close` on the closed handle returns `.ok ()`,
  route registrations withdraw and no extra `SUB` appears beside a control
  start (`sh2-service-closed-refused`); the trace carries exactly two
  accepted connections with the responder `SUB` and answer publication on
  the responder connection, the request publication on the caller connection
  and the caller's answer bytes
  (`sh2-one-connection-per-worker-client-request-service-serve`);
  `Service.drain`'s continuation stays pending while the accepted handler is
  held and after release returns with the answer written and the route
  registration withdrawn while the sibling handle still serves
  (`sh2-drain-waits-accepted-work`); `Service.drain` resolves a parked
  `Responder.nextFault` read to `.none` (the fault queue end) and makes a
  subsequent `Responder.nextFault` return `.none`, while withdrawing each
  route registration with a peer `UNSUB`, closing the internal client,
  leaving a sibling Client subscription subscribed and receiving a scripted
  message with no connection end and a successful flush
  (`sh2-drain-releases-only-service-registrations`); the live control
  route's queued publication appears on the parsed peer trace with its exact
  subject and payload, is affirmatively detected by the same
  `peerPublicationExistsOn` detector the absence checks use, and its answer is
  observed, while `Service.close` on
  the held admitted `respondWithPublish` handler returns with the route
  registration withdrawn, no held side publication before release, no answer
  publication before or after the gate release, no queued side publication
  for the retired entry after the gate release and a bounded quiet
  observation, the internal client closed and the sibling Client handle and
  Connection still serving with no end event and a successful flush; for the
  dedicated prepared-batch route the publication gate reports entry after the
  handler queued its side publication, `Service.close` on that handle returns
  `.ok ()` with the route registration withdrawn and the internal client
  closed, no side publication and no answer for that retired entry appear on
  the wire before or after the gate release, the live control route still
  serves its queued publication and answer after the release, and the final
  trace carries no retired batch side or answer publication
  (`sh2-close-retires-in-flight-and-releases-only-service-state`); and a
  second `Service.close` on the owning lane returns `.ok ()` while the
  sibling subscription and Connection still serve
  (`sh2-close-second-succeeds`).
- **Why:** a Service handle is worker-bound and owns only its own routes,
  internal client and lifecycle. A refusal that still registers or mutates
  state, a drain that returns while accepted work is held, a drain that
  leaves a route's fault queue open so a parked `Responder.nextFault` read
  never observes the queue's end, a close that publishes an answer or a
  handler's queued side publication after retirement, or ends the neighbour
  Connection, or a second close that fails would each leave the caller with
  a different and unsafe lifecycle. Holding the handler at an observed gate,
  holding a prepared handler batch at the publication gate before its owner
  write, establishing the live queued-publication detector through the control
  route, checking the parsed peer registrations and publications, and keeping
  a sibling Client subscription and Connection serving in every same run
  establish both the isolation and the absence of side effects.

## TLS7 — a direct-TLS service answers requests then drains and closes

- **Actor:** two NATS applications on distinct worker lanes that start public
  `Connection.startOn` over `Endpoint.tls`, one creating a `Service` handle
  over its connection with `Connection.service` and serving public
  `Service.start` on that handle for the exact subject `tls7.contract` and one
  issuing two public `Client.request` calls.
- **Boundary:** public `Connection.startOn`, `Service.start`, `Client.request`,
  `Responder.drain` and `Connection.close` against a real TLS-required loopback
  `nats-server` 2.15.3 whose certificate the run generated, audited through the
  server's debug/trace log.
- **Given:** a broker configured with the run-generated self-signed leaf
  carrying `IP:127.0.0.1` (the caller's `caFile`); both clients configured with
  `endpoint = .tls "127.0.0.1" <port> { caFile := some cert } 65536`; the
  handler's contract accepts every payload and answers with the request payload
  plus the suffix ` | tls7` and no header block.
- **When:** the responder and caller start over TLS; the responder creates a
  `Service` handle over its connection with `Connection.service` and starts
  `Service.start` on that handle for `tls7.contract`; the caller requests payloads
  `tls7-request-a` and `tls7-request-b`; the driver drains the responder and
  closes the caller and responder clients; the broker log is read after the
  work settles.
- **Then:** the service start returns a responder (`tls7-start`); each request
  settles `.ok` with exactly its own payload plus the suffix and no header block
  (`tls7-request-a-answered`, `tls7-request-b-answered`); the handler observed
  exactly the subject key `tls7.contract` for both requests and accepted exactly
  the two request payloads in order (`tls7-handler-observed`); the broker's
  trace carries exactly two TLS handshake completions and exactly two parsed
  `CONNECT` commands on the TLS listener, exactly two of each one per worker
  connection, and `tls7-request-a-answered` and `tls7-request-b-answered` each
  bind the responder answer to the responder worker connection distinct from
  the caller's request connection (`tls7-tls-connection`); drain returns
  success (`tls7-drain-returns`); and both client closes return success
  (`tls7-close-returns`). Base observation: three TLS handshakes and CONNECTs
  because of the responder episode, and accepted connection count three.

**Why:** the service boundary must work on the verified direct-TLS route as it
does on plaintext TCP: both requests cross the TLS listener, the handler is
selected for the exact key and answers each request's own bytes, and the
graceful drain and close succeed after that work. Binding the answers and the
handler's recorded payloads together, plus the broker's own TLS handshake and
`CONNECT` rows, keeps a plaintext fallback or a constant answer from passing.
