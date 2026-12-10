# The public LeanIn service responder over plaintext TCP

This contract covers `Nats.Transport.LeanIn.Service.start` and
`Nats.Transport.LeanIn.Service.startMachine`: behaviour scenarios drive requests
and their answers through the public service and client routes against a real
loopback `nats-server` 2.15.3 or the controlled loopback peer, and one
source-level conformance statement binds those routes to the core service
session rather than to a second model. The compiled `async def` machine-handler
surface is exercised by C3's `Service.startMachine` scenario.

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

The broker is the observation surface for the subject relation: its
debug/trace log names the accepted connections, the parsed request `PUB` with
its reply field on the caller's connection, and the parsed response `HPUB`
with its subject, declared header-block size and declared body size on the
responder's connection. The driver requires the response subject to be the
reply field parsed from that request, the declared sizes to be the `Answer`'s
own sizes, and the two publications to be on distinct accepted connections.

The driver is `NatsTransportLeanInTest.ContractService`, built as the
non-default `nats-transport-leanin-contract-service` target. The `service`
selector prints one `SERVICE|<relation>|PASS|…` or
`SERVICE|<relation>|FAIL|…` line per relation and ends with
`SERVICE|result|PASS|service` or `SERVICE|result|FAIL|service`. It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations — a missing or non-2.15.3 broker, a temporary
directory, a child process, or a runtime-loop failure. No broker outlives the
invocation that created it, and no scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service service'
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
  to `Nats.Service.Session`; this contract is read from the source and claims
  no runtime behaviour of its own.
- **Given:** the adapter keeps only a `private` `Model` wrapper holding the
  core `Nats.Service.State` and the next request id (`Service.lean:106-113`),
  and the public `Responder` exposes the client plus the drain and fault routes
  with no accessor for that model, a pending entry or the core phase
  (`Service.lean:953-1064`), so no inspection API publishes a second session. It
  defines no parallel service-session semantics, so every admission and
  completion is the core session's own.
- **Then:** `Reply.answer` has type
  `Nats.Service.Answer pending.handler.contract pending.payload` beside
  `pending : Nats.Service.Pending` (`Handler.lean:46-51`), so a reply cannot
  pair an answer with an entry it was not computed for; both routes admit only
  by `Nats.Service.Session.step`: the `IO` route calls
  `Nats.Service.Session.step service current.state (.request request)` in
  `ioAdmit` (`Service.lean:172-191`) and the machine route calls
  `Nats.Service.Session.step (machineService bundles) current.state
  (.request request)` in `machineAdmit` (`Service.lean:866-951`); a
  handler-produced answer is completed only by
  `Nats.Service.Session.completeWith service current.state reply.pending
  `reply.answer` under the model mutex followed by `keepState`
  (`Service.lean:617-658`); a handler failure enters settlement through
  `AcceptedEntries.beginSettlement` before the retirement applies
  `Nats.Service.Session.step service current.state (.complete id none)` in
  `releasePending` (`Service.lean:424-446`, `494-508`, `149-162`, `1151-1154`), so the
  failed entry is retired before its fault is reported; a registration that
  finds its id already in `begun` consumes that id instead of recording a
  handle no sweep could use (`AcceptedEntries.register`,
  `Service.lean:467-492`); an entry is released from the core session only
  when the shell's `LeanIn.Async.Service.Entry.cancel` succeeds, both at late
  registration and in `cancelAll` (`Service.lean:467-492`, `510-529`, `149-162`, `670-753`, `770-795`, `1151-1154`); and the
  `.full` and `.closed` refusals release the admitted entry with the core
  session's own
  `Nats.Service.Session.step service current.state (.complete admitted.pending.id
  none)` and then `keepState` (`Service.lean:659-668`, `734-745`). The core session and
  its proofs are unchanged, and the package defines no second session model
  over them.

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
  subject and, on its own connection, for a malformed subject, then starts the
  same public route for an exact key on a third connection of the same
  controlled peer as the positive control.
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
  wildcard is recorded, and the peer saw exactly three accepted connections
  (`wildcard-refused`); the malformed start returns the same typed error naming
  the malformed subject with no `SUB` for it (`malformed-refused`); the exact
  control start returns `.ok` and its exact `SUB` is recorded on the control's
  own connection (`refusal-control-subscribed`).

**Why:** a wildcard subscription would accept requests no exact-key handler
owns and would never match the service's exact-key lookup, while a malformed
subject is not a publishable command the client can install. The peer's parsed
command log distinguishes a refusal that happens before any `SUB` from one that
merely reports an error after the subscription was attempted.

## C6a — a refusal during setup withdraws the subscription already made

- **Actor:** an application that calls public `Service.start` with one exact
  key followed by a wildcard key, on its own connection to the controlled peer;
  the same run's exact-key start on another connection is the control.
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
  connection precedes its matching `UNSUB`, which precedes the
  `START_RETURNED` marker appended only after the public start settled, and no
  wildcard `SUB` is recorded (`setup-refusal-rollback`); the same run's
  exact-key control start returns `.ok`, its `SUB` is recorded, and that `SUB`
  precedes its own `START_RETURNED` marker (`rollback-control-subscribed`).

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
  gate-controlled log the exact key's `SUB` on that connection precedes its
  matching `UNSUB`, which precedes the `START_RETURNED` marker appended only
  after the public start settled (`flush-failure-rollback`).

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
- **Then:** the peer records the exact-key `SUB` and the fatal response; the
  withdrawal cannot reach the now-closed connection, so no `UNSUB` for that
  subscription reaches the peer, while the same run's `setup-refusal-rollback`
  relation has a matching `SUB`/`UNSUB` pair on its own connection as the
  positive control; and the start result is
  the cleanup `.command (.phase (.closed _))` error rather than the initiating
  protocol error (`cleanup-error-precedence`).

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
