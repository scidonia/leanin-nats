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
`Responder.drain` and `Client.close` routes over verified direct TLS against a
TLS-required broker whose certificate the run generated (TLS7).

The behaviour actor is a NATS application that starts two public clients — a
responder connection and a caller connection — starts the public service route
for one exact subject key on the responder, and then issues a public
`Client.request` on that key over the caller. Both clients start before the
service, and the request follows `Service.start` immediately, with no wait:
`start` returns after every subscription is installed and one flush is
acknowledged, so a caller that already holds a started client finds the
interest at the broker. LeanIn negotiates `echo:false` with the server, so the
request must arrive on the second connection; a request published on the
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

For every handler-publish scenario the caller first establishes the detector:
it publishes a known marker on the exact side subject through `Responder.client`,
the caller-supplied client's public connection, consumes those exact bytes on
its own subscription, and the parsed trace records that `PUB` on that
caller-supplied client's accepted connection — the connection before the
requesting client's, distinct from the responder's episode connection — before
the handler's request is issued. The handler's own message is then an
additional delivery in the expected order, never a reinterpretation of the
marker. Payload equality is the caller subscription's exact bytes; the trace
supplies the accepted connection, the subject and reply relation, the body
sizes and the publication order, and a trace size is never read as byte
equality.

The broker is the observation surface for the subject relation: its
debug/trace log names the accepted connections, the parsed request `PUB` with
its reply field on the caller's connection, and the parsed response `HPUB`
with its subject, declared header-block size and declared body size on the
responder episode connection — the same connection that carries the handler's
queued publications, so the answer and those publications have one writer
connection. The driver requires the response subject to be the reply field
parsed from that request, the declared sizes to be the `Answer`'s own sizes,
and the request and response publications to be on distinct accepted
connections.

The driver is `NatsTransportLeanInTest.ContractService`, built as the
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
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls'
```

## C1 — a request is answered with its own answer's bytes and headers

- **Actor:** an application caller that starts a public TCP client for the
  request and a second public TCP client for the responder, starts public
  `Nats.Transport.LeanIn.Service.start` for one exact subject key on the
  responder client, then calls public `Client.request` on the caller client.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3: public `Client.start`, public `Service.start` and public
  `Client.request` at the caller's side, audited through the server's own
  debug/trace log.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command; both clients have
  started on that endpoint before the service; the handler's `Contract`
  accepts every payload, and its `relates` requires the response's header
  block to be `some answerHeaders` and the response bytes to be the request
  payload plus the handler's suffix; the inbound request header block is
  passed to the handler as callback metadata and is deliberately not one of
  the contract's operands; the request deadline is finite and below the
  driver's observation bound.
- **When:** the caller invokes public `Service.start` on the responder for the
  exact key and, immediately on its return with no wait, invokes public
  `Client.request` on the caller with the request payload; once the request
  settles, the caller closes both clients.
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
  byte count (`reply-subject`).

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
- **Given:** the adapter keeps no second session model. `Service.lean` has one
  owner loop on the responder's dedicated carrier lane holding the core
  session state and the next request id, and the removed shell is gone:
  `Service.lean` has no `Std.Mutex` over service state (the only mutexes left
  in the module are the per-invocation publication queue and the fault queue);
  `Handler.lean` and `Service.lean` contain no `LeanIn.Async.Service` import or
  reference; none of the removed identifiers `AcceptedEntries`, `Entry.cancel`,
  `fencedHandler`, `dispatchCapacity` appears; and no per-subscription
  `serveGuarded`/`serve` loop remains. The public `Responder` exposes the
  caller-supplied client plus the drain and fault routes with no accessor for
  the session state, a pending entry or the core phase, so no inspection API
  publishes a second session.
- **Then:** (R1, anchored review reading) `Reply.answer` has type
  `Nats.Service.Answer pending.handler.contract pending.payload` beside
  `pending : Nats.Service.Pending` (`Handler.lean:42-47`), so a reply cannot
  pair an answer with an entry it was not computed for. (R2, executable source
  relations in `Service.lean`) admission happens by
  `Nats.Service.Session.step` at the owner loop's request-admission site: the
  owner delivery hook calls `spec.admit patternsList current registration
  message`, the exact route binds `admit := exactAdmit service`, and
  `exactAdmit` applies `Nats.Service.Session.step service current.state
  (.request request)` (the machine route binds `admit := machineAdmit bundles`
  and `machineAdmit` applies `Nats.Service.Session.step (machineService
  bundles) current.state (.request request)`); completion happens by
  `Nats.Service.Session.completeWith` at the owner's completion site:
  `completeOwner` applies `spec.complete current res` in the owner lane, the
  exact route binds its completion to `exactComplete`, and `exactComplete`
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

## C3 — a fast machine answer while the slow machine is still held

- **Actor:** a NATS application that starts distinct public TCP responder and
  caller clients, calls public `Service.startMachine` on the responder with the
  slow bundle and then the fast bundle for their exact subjects, issues the
  slow public request, and then issues the fast public request before releasing
  the slow machine's gate.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3: public `Service.startMachine` and public `Client.request` at the
  caller's side, audited through the server's own debug/trace log. The gate and
  the entered cell are fixture controls the driver resolves; they are not the
  action boundary.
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
  request's expected answer (`concurrency-reply-subjects`).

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

- **Actor:** a NATS application that starts the public service route for one
  exact subject key supplied twice in the same configured subject list, then
  issues one public `Client.request` for that key from a distinct caller.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3: public `Service.start` with the repeated key and public
  `Client.request` at the caller's side, audited through the server's own
  debug/trace log.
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
  the reply field parsed from that request's `PUB`, on an accepted connection
  other than the request's (`duplicate-one-answer`).

**Why:** a repeated configured key must not install a second subscription of
the same subject: the server would deliver the request to both and the
responder publish twice on the wire, and the caller can still see a single
successful answer. Counting the handler's invocations and the broker's parsed
responses, not only the caller's reply, makes the duplicate delivery visible.

## C5 — a wildcard or malformed service key is refused before its subscription

- **Actor:** an application that calls public `Service.start` for a wildcard
  subject and, on its own client connection, for a malformed subject, then
  starts the same public route for an exact key on a third client connection of
  the same controlled peer as the positive control.
- **Boundary:** the controlled loopback peer's ordered parsed-command log: the
  `SUB`/`UNSUB` commands the peer received, not calls made to the fixture.
- **Given:** the controlled peer greets each accepted connection and records
  every parsed `SUB` and `UNSUB` with the connection id it arrived on; the peer
  answers the handshake and the setup flush, so the exact control's start can
  succeed; the wildcard subject carries a `*` token and the malformed subject
  carries an empty token.
- **When:** each start is invoked on its own client against that peer, and each
  client is closed after its start settles.
- **Then:** the wildcard start returns the typed `.command
  (.subscribeSubject subject)` error naming the wildcard, no `SUB` for the
  wildcard is recorded, and the peer saw exactly six accepted connections —
  each of the three starts opens its client connection and its responder
  episode connection — (`wildcard-refused`); the malformed start returns the
  same typed error naming the malformed subject with no `SUB` for it
  (`malformed-refused`); the exact control start returns `.ok` and its exact
  `SUB` is recorded on the control episode's own connection, connection 5
  (`refusal-control-subscribed`).

**Why:** a wildcard subscription would accept requests no exact-key handler
owns and would never match the service's exact-key lookup, while a malformed
subject is not a publishable command the client can install. The peer's parsed
command log distinguishes a refusal that happens before any `SUB` from one that
merely reports an error after the subscription was attempted.

## C6a — a refusal during setup withdraws the subscription already made

- **Actor:** an application that calls public `Service.start` with one exact
  key followed by a wildcard key, on its own client connection to the
  controlled peer; the responder dials its episode connection and subscribes
  there; the same run's exact-key start is the control.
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
  start's episode connection (connection 3, after its client on connection 2)
  precedes its matching `UNSUB`, which precedes the `START_RETURNED|3` marker
  appended only after the public start settled, and no wildcard `SUB` is
  recorded (`setup-refusal-rollback`); the same run's exact-key control start
  returns `.ok`, its `SUB` is recorded on episode connection 1 (after its client
  on connection 0), and that `SUB` precedes its own `START_RETURNED|1` marker
  (`rollback-control-subscribed`).

**Why:** a start that fails after it already claimed a subscription must not
leave that claim live, or the process has a responder it cannot name and the
broker keeps delivering to it. The matching `SUB`/`UNSUB` pair on the same
connection, in that order, is what shows the earlier claim was withdrawn rather
than the start simply reporting its error.

## C6b — a withheld setup flush withdraws the subscription it installed

- **Actor:** an application that calls public `Service.start` for one exact key
  on its own connection to the controlled peer after the peer is set to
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
  gate-controlled log the exact key's `SUB` on that start's episode connection
  (connection 5, after its client on connection 4) precedes its matching
  `UNSUB`, which precedes the `START_RETURNED|5` marker appended only after the
  public start settled (`flush-failure-rollback`).

**Why:** the flush is what confirms the broker holds the subscription, so a
start that cannot get that acknowledgement has not established the responder
and must not leave the claim behind. The `UNSUB` matching the recorded `SUB`
shows the failed setup withdrew what it installed instead of returning a
timeout over a live subscription.

## C6c — the cleanup failure takes precedence after a fatal setup flush

- **Actor:** an application that calls public `Service.start` for one exact key
  on its own connection to the controlled peer while the peer answers the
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
- **Then:** the peer records the exact-key `SUB` on episode connection 7
  (after its client on connection 6) and the fatal response (`FATAL|7`); the
  withdrawal cannot reach the now-closed connection, so no `UNSUB` for that
  subscription reaches the peer, while the same run's `setup-refusal-rollback`
  relation has a matching `SUB`/`UNSUB` pair on its own episode connection 3
  as the positive control; and the start result is the cleanup
  `.command (.phase (.closed _))` error rather than the initiating protocol
  error (`cleanup-error-precedence`).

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

- **Actor:** a LeanIn application that starts one public TCP client and calls
  public `Nats.Transport.LeanIn.Service.startWildcard` with the patterns `a.*`
  and `b.*`; a controlled loopback peer supplies the inbound messages and
  records the commands the responder sends.
- **Boundary:** public `Client.start`, public `Service.startWildcard` and public
  `Service.Responder.drain` over
  `NatsTransportLeanInTest.ServicePeers.RecordingPeer`'s loopback connection,
  with the same still-open client's public `Client.flush` confirming the peer's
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
  is bound to its own recorded sid on the responder connection
  (`wildcard-subscriptions`); the target `MSG` frame's subject is `a.example`,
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

- **Actor:** a LeanIn application that starts one public TCP client and calls
  public `Nats.Transport.LeanIn.Service.startWildcard` with the patterns `a.*`,
  `a.>` and `b.*`; a controlled loopback peer supplies the inbound messages and
  records the commands the responder sends.
- **Boundary:** public `Client.start`, public `Service.startWildcard` and public
  `Service.Responder.drain` over `RecordingPeer`'s loopback connection, with the
  same still-open client's public `Client.flush` confirming the peer's reader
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
  is bound to its own recorded sid on the responder connection, with the three
  sids distinct (`overlap-subscriptions`); each delivery's actual `MSG` subject,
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

- **Actor:** a NATS application that starts distinct public TCP clients for a
  responder and a caller, starts public
  `Nats.Transport.LeanIn.Service.start` on the responder for one exact subject
  key whose handler queues, through its `respondWithPublish` publisher, two
  distinct side subject/payload pairs in that order and returns its one
  ordinary typed `Answer`, subscribes the caller to those exact side subjects,
  and issues one public `Client.request` on the caller.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3: public `Client.start`, public `Client.subscribe`/`Subscription.next`,
  public `Client.request`, public `Service.start`, public
  `Service.Responder.client` and public `Client.publish` for the marker, public
  `Service.Responder.drain`, audited through the server's own debug/trace log.
- **Given:** a broker whose trace log records each accepted connection and
  parsed command; both clients started on that endpoint before the service;
  the handler's contract binds its answer to this request's payload plus a
  fixed suffix and the answer carries no header block; each side subject is a
  distinct exact publish subject; the marker payload differs from both queued
  payloads and its body size differs from theirs, so a marker row and a handler
  row on the same subject cannot be confused; every publisher call the handler
  makes completes while the callback is running; the markers are published on
  the caller-supplied client connection, which is the accepted connection
  before the requesting client's and distinct from the responder episode
  connection that carries the handler's side publications and the answer; the
  request deadline is finite and below the driver's observation bound.
- **When:** the caller publishes the marker on each side subject through the
  responder's public client and consumes those exact bytes on its own
  subscription; the driver then arms both side subscriptions' reads and waits
  until each read has registered, issues the public request, observes each side
  subscription's exact bytes as they arrive, and waits for the request's
  answer; the driver drains the responder and closes both clients.
- **Then:** the service start returned a responder and the request was issued
  (`hp1-start`); each marker was delivered with its exact bytes and the parsed
  trace carries its `PUB`, with no reply field, on the caller-supplied client's
  accepted connection (before the request's connection and distinct from the
  responder episode connection) before this request's `PUB` (`hp1-marker`);
  each of the caller's side subscriptions then yields exactly its own queued
  handler payload (`hp1-side-deliveries`); the parsed trace carries exactly one
  `PUB` on each side subject with that payload's body size, no reply field, on
  the responder episode connection that also published the answer
  (`hp1-responder-publications`); in the same ordered parsed-publication list,
  this request's `PUB` precedes exactly one `PUB` on the first side subject
  carrying that queued payload's body size, which precedes exactly one `PUB` on
  the second side subject carrying that queued payload's body size, which
  precedes exactly one answer `PUB`, whose subject is the reply field parsed
  from this request's `PUB` on the caller's connection, on the responder episode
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
  subscriptions plus the marker-bound client connection, the responder episode
  connection shared by the side publications and the answer, and the parsed
  trace's two body sizes and their order before the reply field are what make
  the before-answer claim, and distinguish the handler's own messages from the
  control publication and from a second responder.

## HP2 — `startQueueGroup` keeps the same handler-publish order

- **Actor:** the same application, with the responder starting public
  `Nats.Transport.LeanIn.Service.startQueueGroup` for the exact key with one
  service and one explicit queue group.
- **Boundary:** the same two public clients, public service route and parsed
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
  the caller-supplied client connection and the handler's queued publications
  and the answer share the responder episode connection, and the same ordered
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

- **Actor:** a NATS application that starts distinct public TCP clients for a
  responder and a caller, starts public `Nats.Transport.LeanIn.Service.start`
  on the responder for two exact keys — a control key and a key whose
  `respondWithPublish` handler queues a 512-byte payload on one valid side
  subject and then a small otherwise publishable pair on a second valid side
  subject before returning its ordinary answer — subscribes the caller to both
  side subjects, and issues the public in-limit control request and then the
  public failing request.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3 whose greeting advertises `max_payload: 128`: public `Client.start`,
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
  through `Responder.client`, the caller-supplied client's connection, before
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
  on the responder episode connection shared by both keys of the one start
  (`hp3-control-answered`); both markers were delivered with their exact bytes
  and their parsed `PUB`s, with no reply field, appear on the caller-supplied
  client connection (the connection before the failing request's and distinct
  from the responder episode connection) before the failing request's `PUB`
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

- **Actor:** a NATS application that starts distinct public TCP clients for a
  responder and a caller, first starts public
  `Nats.Transport.LeanIn.Service.start` for a control key on the responder and
  reads one in-limit control answer, then arms the service's publication hold
  gate and starts public `Nats.Transport.LeanIn.Service.start` for a second key
  whose handler queues a 512-byte payload on one valid side subject and then a
  small otherwise publishable pair on a second valid side subject, subscribes
  the caller to both side subjects, and issues a public request and public
  `Service.Responder.drain`.
- **Boundary:** the same public clients and service routes as HP1, against a
  loopback `nats-server` 2.15.3 whose greeting advertises `max_payload: 128`,
  with two service seams as deterministic fixture controls: the publication
  seam reports entry after the handler has queued its messages and before the
  adapter's first `Client.publish`, and the fault-callback seam reports entry
  after the fault was reported on the responder's fault queue and before the
  callback leaves the fault fence. Each waits for the driver's release. The
  gates are not the action boundary; the scenario acts through the public
  request, drain, subscriptions and fault read. Each service start dials its
  own responder episode connection; the control service is started and its
  request completes before the single shared `NatsTransport.Gate` is armed, so
  its own answer is an ordinary publication on the control episode connection.
  The markers are published on the caller-supplied client connection.
- **Given:** the control request is admitted and answered within the limit on
  its own parsed reply field before the single shared `NatsTransport.Gate` is
  armed; that gate's publication and fault-callback holds are armed before the
  second service starts; that handler queues the refused
  512-byte message first and a small valid tail second, then returns its
  ordinary answer; both markers are in-limit bytes published, one on the
  refused message's subject and one on the tail subject, through
  `Responder.client`, the caller-supplied client's connection, before the
  request, and their body sizes differ from the queued payloads' sizes; the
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
  its own reply field on the control service's episode connection, and the
  request was issued (`hp4-start`, `hp4-control-answered`); both markers were
  delivered with their exact bytes and their parsed `PUB`s appear on the
  caller-supplied client connection (before the request's connection and
  distinct from the control and failing episode connections) before the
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

## TLS7 — a direct-TLS service answers requests then drains and closes

- **Actor:** two NATS applications that start public `Client.start` over
  `Endpoint.tls`, one serving public `Service.start` for the exact subject
  `tls7.contract` and one issuing two public `Client.request` calls.
- **Boundary:** public `Client.start`, `Service.start`, `Client.request`,
  `Responder.drain` and `Client.close` against a real TLS-required loopback
  `nats-server` 2.15.3 whose certificate the run generated, audited through the
  server's debug/trace log.
- **Given:** a broker configured with the run-generated self-signed leaf
  carrying `IP:127.0.0.1` (the caller's `caFile`); both clients configured with
  `endpoint = .tls "127.0.0.1" <port> { caFile := some cert } 65536`; the
  handler's contract accepts every payload and answers with the request payload
  plus the suffix ` | tls7` and no header block.
- **When:** the responder and caller start over TLS; the responder starts
  `Service.start` for `tls7.contract`; the caller requests payloads
  `tls7-request-a` and `tls7-request-b`; the driver drains the responder and
  closes the caller and responder clients; the broker log is read after the
  work settles.
- **Then:** the service start returns a responder (`tls7-start`); each request
  settles `.ok` with exactly its own payload plus the suffix and no header block
  (`tls7-request-a-answered`, `tls7-request-b-answered`); the handler observed
  exactly the subject key `tls7.contract` for both requests and accepted exactly
  the two request payloads in order (`tls7-handler-observed`); the broker's
  trace carries at least two TLS handshake completions and at least two parsed
  `CONNECT` commands on the TLS listener (`tls7-tls-connection`); drain returns
  success (`tls7-drain-returns`); and both client closes return success
  (`tls7-close-returns`).

**Why:** the service boundary must work on the verified direct-TLS route as it
does on plaintext TCP: both requests cross the TLS listener, the handler is
selected for the exact key and answers each request's own bytes, and the
graceful drain and close succeed after that work. Binding the answers and the
handler's recorded payloads together, plus the broker's own TLS handshake and
`CONNECT` rows, keeps a plaintext fallback or a constant answer from passing.
