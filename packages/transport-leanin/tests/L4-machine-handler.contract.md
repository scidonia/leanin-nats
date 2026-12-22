# The compiled LeanIn machine handler over the public service responder

Two contracts cover `Nats.Transport.LeanIn.Service.startMachine`: one behaviour
scenario drives a request and its answer through the public machine-service and
client routes against a real loopback `nats-server` 2.15.3, and one source-level
conformance statement binds the machine's typed completion to the bound
handler's contract and to the shared answer path. Neither contract exercises a
second service model or a service-internal call.

The behaviour actor is a NATS application with distinct responder and caller
worker lanes, each starting its public connection and client handle with `Connection.startOn` and its own
executor, creates a `Service` handle over the responder worker's connection
with `Connection.service` and starts the public `Service.startMachine` route on
that handle for one exact subject key with the fixture's bound
`MachineHandler` bundle, and then issues a public `Client.request` on that key
over the caller worker. Both connections and client handles start before the
Service handle and route. The bundle's machine is an external compiled `async def`; the
application never calls the core handler's `IO` callback, and the answer comes
from the machine's own typed completion.

The fixture's machine crosses two controlled suspensions. Its first is a timer
on a `Runtime.HarnessClock` supplied through `MachineHandler.Controls.clock`;
the timer stays pending until the driver advances that clock. Its second is a
pending operation on `Controls.gate`, a `LeanIn.Task.Task Unit` whose cell stays
unresolved until the driver resolves it. The live clock is used only for the
driver's bounded observations. The machine's contract accepts every payload and
relates the response's header block to exactly `answerHeaders` and its bytes to
the request payload plus `answerSuffix`, so a published answer is bound to this
request's own bytes and to the `Answer` relation rather than to a constant
another responder could also have sent. The fixture's `coreHandler.respond`
returns that same block and bytes immediately, so the held-request relations
distinguish running the compiled machine from using the `IO` callback.

The broker is the observation surface for the subject relation: its
debug/trace log names the parsed request `PUB` with its reply field on the
caller's accepted connection, and the parsed response `HPUB` with its subject,
declared header-block size and declared body size on the responder's accepted
connection. The driver requires the response subject to be the reply field
parsed from that request, the declared sizes to be the `Answer`'s own sizes,
and the two publications to be on the responder and caller worker's distinct
connections, with exactly two accepted client connections.

The driver is `NatsTransportLeanInTest.ContractService`, built as the
non-default `nats-transport-leanin-contract-service` target. The `machine`
selector prints one `SERVICE|<relation>|PASS|…` or
`SERVICE|<relation>|FAIL|…` line per relation and ends with
`SERVICE|result|PASS|machine` or `SERVICE|result|FAIL|machine`. It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations — a missing or non-2.15.3 broker, a temporary
directory, a child process, or a runtime-loop failure. No broker outlives the
invocation that created it, and no scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service machine'
```

## C13 — the machine answers only after its timer and pending operation are released

- **Actor:** an application caller with distinct caller and responder worker
  lanes that start public TCP connections and client handles with `Connection.startOn` and their own
  executors, creates a `Service` handle over the responder worker's connection
  with `Connection.service` and calls public `Service.startMachine` on that
  handle with the bound `MachineHandler.bundle` for one exact subject key, then
  calls public `Client.request` on the caller client.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Connection.service`,
  public `Service.startMachine` and public `Client.request` at the caller's side, observed through the caller's parsed
  request result and the server's own debug/trace log. The machine enters only
  through the public responder route; the scenario calls no adapter internals.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command; both clients have
  started on that endpoint before the machine service; the bundle's machine is
  bound to `coreHandler`, whose `Contract` accepts every payload and whose
  `relates` requires the response's header block to be `some answerHeaders` and
  the response bytes to be the request payload plus `answerSuffix`; the
  machine's timer is pending in a harness clock the driver advances; its pending
  operation awaits an unresolved gate cell the driver resolves; a fixture-only
  `gateReached` signal is resolved once the machine's continuation is registered
  on that still-unresolved cell; the request deadline is finite.
- **When:** the application creates a `Service` handle over the responder
  connection with `Connection.service`, invokes public `Service.startMachine` on
  that handle and, immediately on its return with no wait, spawns public
  `Client.request` on the caller with the request payload; the driver waits for the machine's timer
  suspension to arm and observes the request unresolved, advances the harness
  clock, awaits `gateReached` to confirm the machine's continuation is
  registered on the still-unresolved gate, observes the same caller request
  still unresolved only after that acknowledgement, then resolves the gate;
  once the request settles, the caller closes both clients.
- **Then:** `startMachine` succeeds (`machine-start`); the machine's timer
  suspension was armed and the public request was unanswered while it remained
  pending (`timer-held`); advancing the harness clock fired that timer, the
  machine acknowledged its registered gate wait, and the public request was
  still unanswered while the machine awaited the unresolved gate
  (`gate-held`); after the gate is resolved the request result is `.ok`
  and its payload equals exactly `MachineHandler.requestPayload ++
  MachineHandler.answerSuffix`, the bytes the fixture's `Answer` relation
  requires (`machine-answered`); the caller's parsed headers equal
  `some MachineHandler.answerHeaders`, that `Answer`'s own block
  (`answer-headers`); and the broker parsed the request `PUB` on the caller's
  accepted connection with a reply field and parsed the response `HPUB` on the
  responder's distinct accepted connection whose subject is exactly that reply
  field, with a declared header-block size equal to
  `MachineHandler.answerHeaders.encodedSize` and a declared body size equal to
  `MachineHandler.expectedAnswer.size` on the responder worker connection
  distinct from the caller's, with exactly two accepted client connections
  (`reply-subject`; base observation: three accepted connections because of the
  responder episode).

**Why:** the route's promise is that the compiled machine runs for the entry it
accepted and that its typed answer — not the core handler's `IO` callback — is
published to that request's own reply subject with its block and bytes whole. A
route that called `coreHandler.respond` instead would answer immediately with
the same block and bytes, satisfying every result and broker relation while
never entering the machine; the two held-request relations are what the timer
and gate make observable, and binding the settled payload and parsed headers to
the `Answer`'s own values keeps the answer this request's rather than a
constant.

## C13 — the completion is typed at the bound handler's contract and the answer path is the session's

- **Boundary:** source-level conformance of
  `NatsTransport/LeanIn/Handler.lean`, `NatsTransport/LeanIn/Service.lean` and
  the machine fixture to the core service model; this part is read from the
  source and claims no runtime behaviour of its own.
- **Given:** `MachineHandler` pairs a core `Nats.Service.Handler` with the
  machine's `run` at that handler's contract (`Handler.lean:241-245`); the
  machine's runner receives the accepted proof and its final parameter is
  `LeanIn.Async.Completion (Nats.Service.Answer handler.contract payload)`
  (`Handler.lean:222-235`); admission pairs the exact scheduled `Pending` with the
  bundle whose handler the session used and a real equality
  `pending.handler = bundle.handler` (`Handler.lean:247-260`;
  `Service.lean:693-757`, `Service.lean:748`); `MachineHandler.lean:51-65`, `97-112` defines the concrete
  contract, the external `async def` at that contract, and the bundle.
- **Then:** `machineHandler` builds the machine's completion at
  `request.bundle.handler.contract`, and when the machine returns its typed
  answer the boundary returns a `Reply` carrying the same `Pending` with the
  answer rewritten along `handler_eq` (`Handler.lean:270-281`); the responder
  publishes only through `Nats.Service.Session.completeWith service
  current.state reply.pending reply.answer` (`Service.lean:618`);
  `startMachine` takes the `Service` handle and builds the core service from
  those same bundles (`Service.lean:1488-1492`, `Service.lean:681-691`,
  `Service.lean:781`) and
  serves it with `machineHandler env` and `machineAdmit bundles`
  (`Service.lean:772`, `Service.lean:693-757`, `Service.lean:776-789`); and
  the exact IO route (`exactIoRoute`'s `runHandler`) calls
  `pending.handler.respondWithPublish` (which defaults to `respond`) at
  `Service.lean:643`, while the machine route calls no `respond` and the
  compiled machine's runner receives the accepted proof and the typed
  completion instead.

**Why:** the type of the completion is what makes the machine's answer carry a
`relates` proof for its own handler's contract, and the answer path is what
makes the shell's `completeWith` the only answer transition. Reading these
anchors is the evidence for the compile-time invariant; no runtime observation
can show a proof's type, and a route that invoked `respond` would still compile.

## C14 — the machine publishes while held and encodes a refused publish in its answer

- **Actor:** a NATS application with a responder worker lane, a caller worker
  lane and an observer client. The responder creates a `Service` handle over
  its open connection with public `Connection.service`, builds a `Capability`
  with public `Service.capability` from that handle, its own handler-local push,
  a live clock and `HttpPool.unavailable`, and starts a machine service with
  public `Service.startMachine` for one exact subject. The observer subscribes
  with public `Client.subscribe`; the caller issues public `Client.request`.
- **Boundary:** public `Connection.service`, public `Service.capability` and
  `Service.client`, public `Service.startMachine`, public `Capability.publish`,
  public `Client.request` and `Client.subscribe` (including the observer's
  message receipt), and the real loopback `nats-server` 2.15.3's parsed
  debug/trace log.
- **Given:** a real broker whose listener the OS bound on loopback and whose
  trace log names accepted connections and parsed commands; the responder
  carrier has one worker whose handler-local push is pinned to that worker; the
  observer has subscribed and flushed on the side subject
  `transport.leanin.service.c14.side`; the caller has started on its own worker
  lane; the machine's contract accepts every payload and relates every answer
  to the request payload plus one of its branch suffixes; the handler's first
  path publishes the exact marker bytes
  `transport-leanin c14 published marker` on the side subject, signals the
  driver after `Capability.publish` returns, and waits on a driver-controlled
  gate before answering with the request bytes plus ` | published`; its second
  path publishes the same marker on the malformed subject
  `transport.leanin.service.c14..malformed` and answers with the request bytes
  plus ` | refused` only when the result is a typed
  `ConnectionError.command` naming that exact malformed subject; its third
  path answers with the request bytes plus ` | after`. The fixture's core
  handler `respond` answers immediately with the success suffix, so a route
  using the `IO` callback instead of the machine cannot hold the first request.
- **When:** the application creates the responder `Service` handle and
  capability on the responder worker, calls public `Service.startMachine` on it
  for the exact subject, and the caller issues three sequential public
  `Client.request`s on that subject: first the publish-then-hold request, then
  the malformed-subject request, then the following request. The driver waits
  for the handler's publish to return and its gate wait to be acknowledged,
  observes the first request still unresolved, receives the observer's message
  and polls the broker trace while the gate is held, releases the gate, awaits
  the first answer, issues the malformed-subject request and awaits its
  answer, issues the third request and awaits its answer, reads the final
  broker trace once, and closes the clients.
- **Then:** `Service.startMachine` returns a responder and the responder
  connection closes after the stop signal (`handler-publish-start`); the
  handler's publish returned and signalled the driver, the gate wait was
  acknowledged, the public request was unresolved while held, the observer
  received exactly the marker bytes on the side subject with no reply field
  and no header block, the broker trace parsed the side `PUB` on the responder
  connection while held, and no answer publication appeared on the request's
  reply while held (`publish-held-marker`); the broker trace indexes the first
  request `PUB` before exactly one side `PUB` on the responder connection with
  the marker body size, and that side `PUB` before the first answer `HPUB` on
  the request's parsed reply subject with the answer's declared body size, the
  first answer settled with exactly its request bytes plus ` | published` and
  no header block, and the second request's answer is on that same responder
  connection (`publish-true-during`); the handler matched the typed command
  refusal naming the malformed subject, the second answer settled with exactly
  its request bytes plus ` | refused` and no header block, its `HPUB` is on the
  request's parsed reply subject with the answer's declared body size, the
  broker trace parsed no publication on the malformed subject, and exactly
  seven publications were traced (`publish-refused-typed`); the third request
  settled with exactly its request bytes plus ` | after` and no header block
  on its parsed reply subject on the responder connection, all three request
  `PUB`s are on one caller connection with their own payload sizes and
  distinct reply subjects, the responder, observer and caller are three
  distinct accepted connections, and the first two answers and the side `PUB`
  are bound to that same responder connection
  (`publish-connection-keeps-serving`); and the near-miss controls hold: a
  deferred publication would leave the observer without bytes while held, so
  the held observer receipt, unresolved request, held side `PUB` and absent
  held answer reject it, and a swallowed refusal would not produce the
  error-branch answer, so the typed refusal, the exact error-branch answer and
  the absence of any malformed-subject publication reject it
  (`publish-near-miss-control`).
- **Why:** the capability environment's promise is that a compiled machine
  handler's awaited `Capability.publish` writes on the handler's worker
  connection while the handler still runs, before its answer is published, and
  that a local submit refusal is returned to the handler as a typed value that
  can condition its answer while the connection keeps serving. A deferred
  publication would leave the observer without the marker while the handler is
  held; a swallowed refusal would not produce the error-branch answer; and
  binding each answer, the side publication, the reply subject and the
  accepted connections to the broker's parsed trace keeps every answer this
  request's own rather than a constant another responder could send.

Focused run for this scenario, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-publish'
```

## C15 — the handler awaits a peer request on its worker lane and drains only after release

- **Actor:** a NATS application with two dedicated responder worker carriers on
  distinct single-worker executors and persistent carrier loops, a caller
  client on its own worker lane and a peer client on its own worker lane. Each
  responder creates its own `Service` handle over its own connection with
  public `Connection.service`, awaits effectful public `Service.capability` on
  its own worker lane (carrying that carrier's `Service.client`, handler-local
  push, live clock and `HttpPool.unavailable`), and starts a machine service
  with public `Service.startMachineQueueGroup` (worker A, one explicit group)
  or `Service.startMachine` (worker B) over the fixture's bound request machine
  for one exact subject. The peer subscribes with public `Client.subscribe` and
  answers on its own connection; the caller issues public `Client.request`.
- **Boundary:** public `Connection.startOn` and `Connection.service`, effectful
  public `Service.capability`, public `Service.startMachineQueueGroup` and
  `Service.startMachine`, public `Service.client`, public `Capability.request`
  and `Capability.currentOwnerLane?`, public `Client.request`, `Client.publish`
  and `Client.subscribe`, public `Responder.nextFault`, public `Responder.drain`,
  public `Connection.close`, and the real loopback `nats-server` 2.15.3's parsed
  debug/trace log.
- **Given:** a real broker whose listener the OS bound on loopback and whose
  trace log names accepted connections and parsed commands; the two responder
  carriers have one worker each and their handler-local pushes pin worker `0` of
  that carrier's executor; the peer has subscribed and flushed on
  `transport.leanin.service.c15.peer`; every handler's contract accepts every
  payload and relates its answer to its own request bytes plus either the peer
  reply bytes embedded in the peer-answer branch or one of its fixed branch
  suffixes; the request machine awaits `Capability.currentOwnerLane?` before
  and after `Capability.request` to the peer subject, awaits a driver gate after
  the request, observes `Capability.currentOwnerLane?` again at resume, and
  answers with the request bytes plus the returned reply bytes; its other path
  awaits `Capability.request` to the no-responder subject
  `transport.leanin.service.c15.no-responder`, matches the broker's status-503
  no-responders outcome, and answers with the no-responders branch suffix; a
  following path answers directly; another path awaits `Capability.request` to
  the no-subscriber subject `transport.leanin.service.c15.fault-await`, then
  raises the controlled error `transport-leanin controlled request failure
  after await`, so the failing request has no answer and exactly one fault must
  reach public `Responder.nextFault`; a further path answers a following request
  on the same connection with its own request bytes plus the fault-after suffix;
  the fixture's core handler `respond` answers immediately with the peer-answer
  shape, so a route using the `IO` callback would answer without holding,
  without a traced peer request, and with the wrong branch for the other paths.
- **When:** the application creates each responder's `Service` handle,
  capability and machine service on its own worker lane, has the peer subscribe
  and answer on its own connection, and has the caller issue a no-responder path
  request and then a following request on the same connection, issues a failing
  request to worker A and reads exactly one fault through public
  `Responder.nextFault`, then issues a following request on that same caller
  connection and awaits its answer; it then issues the two main requests to
  worker A and worker B concurrently. The driver waits
  for both handlers to reach their held gate, observes both main requests
  unresolved, launches each responder's own `Responder.drain` on its carrier
  loop, observes both drains pending while their handlers are held, releases
  both gates through each carrier's own capability push, awaits the main
  answers, the drain settlements, the peer answer loop, and the carriers'
  closes, reads the final broker trace once, and closes the caller and peer
  clients.
- **Then:** both machine services started on their own handles and both carrier
  connections closed only after their drains returned, as did the caller and
  peer (`handler-await-start`); each handler awaited its peer request and
  answered with its own request bytes plus the returned peer reply bytes, both
  matched the peer-answer outcome branch, and the peer answer loop completed
  (`handler-await-answered`); each service's `SUB` row names worker A's explicit
  queue group and worker B's no group, the handler's peer-request `PUB`, the
  peer's answer `PUB` and the handler's answer `HPUB` bind to that same
  responder connection, the responder, caller and peer connections are four
  distinct accepted connections, and every traced publication lies on them
  (`handler-await-topology`); each worker's before-request, after-request and
  at-resume lane observations all equal worker `0` of its own carrier's
  executor token and agree with each other, the two workers' lanes differ, and
  each executor has one worker (`handler-await-lane-locality`); both handlers
  acknowledged their held gate, both main requests were unresolved while held,
  each handler's gate cell was still unresolved and each drain still pending
  when observed, and both drains settled only after the gates were released
  through the capability pushes (`handler-await-drain`); the handler's request
  to the no-responder subject returned the typed `Nats.RequestError.noResponders`
  outcome to the handler, its answer carried the no-responders branch bytes, the
  broker traced that inner request `PUB` on worker A's service connection with
  no publication on its reply inbox, the following request on the same
  connection settled with its after-branch bytes, and its answer preceded the
  following request's `PUB` on the same connections
  (`handler-await-no-responders`); the failing handler awaited
  `Capability.request` to the no-subscriber subject
  `transport.leanin.service.c15.fault-await` and then raised the controlled
  error, exactly one fault read through `Responder.nextFault` returned the exact
  fault text `the service handler failed: transport-leanin controlled request
  failure after await`, the failing caller request settled unanswered as a
  timeout on the caller connection with no publication on its reply field, and
  the awaited fault-await request `PUB` was traced on worker A's service
  connection with no publication on its reply inbox (`handler-await-fault`); the
  following request on the same caller connection settled with its own request
  bytes plus the fault-after suffix, its `PUB` shared the failing request's
  caller connection, its answer `HPUB` was on worker A's service connection, the
  service subscription remained registered there, and the failing request `PUB`
  preceded the following request `PUB` (`handler-await-fault-keeps-serving`); and
  the near-miss controls hold: the two distinct per-request expected answers
  reject a canned constant answer, the per-worker own-lane equality and
  differing worker lanes reject a constant lane, the four distinct connections
  with responder-bound publications reject an extra connection or cross-worker
  hop, and a route that swallowed the raised error or dropped the subscription
  or connection after the failure is rejected because exactly one controlled
  fault must be read through `Responder.nextFault` and the following request on
  the same connection must settle with its exact bytes
  (`handler-await-near-miss-control`).
- **Why:** a compiled machine handler's promise is that an awaited
  `Capability.request` writes on the handler's own service worker connection,
  returns the peer's reply bytes to the handler, and resumes on that same
  worker lane; that both worker carriers complete their own held handlers while
  their drains wait and settle only after release; and that a no-responder
  outcome is returned to the handler as a typed value whose branch can condition
  its answer while the same connection keeps serving. Binding each handler's
  request and answer to the broker's parsed connection ids, each lane
  observation to its own executor's opaque token and worker `0`, and each answer
  to its own request bytes plus the peer reply bytes rejects a deferred request,
  a canned answer, a constant lane and an extra connection; and a handler that
  raises after an await reports exactly one fault to the responder while the
  same subscription and connection keep serving a following request.

Focused run for this scenario, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-await'
```

## C16 — the handler sends a real HTTP exchange on its lane and keeps serving after typed exchange failures

- **Actor:** a NATS application with two dedicated responder worker carriers on
  distinct single-worker executors and persistent carrier loops, a caller client
  on its own worker lane, and an independent loopback HTTP/1.1 peer on its own
  LeanIn TCP listener and worker lane. Each responder creates its own `Service`
  handle over its own connection with public `Connection.service`, awaits
  effectful public `Service.capability` on its own worker lane with a real
  supplied `HttpPool` built over the LeanIn TCP carrier and the loopback peer
  port (plus that carrier's own `Service.client`, handler-local push and live
  clock), and starts a machine service with public `Service.startMachine`. The
  caller issues public `Client.request`.
- **Boundary:** public `Connection.startOn` and `Connection.service`, effectful
  public `Service.capability`, public `Service.startMachine`, public
  `Capability.httpSend` through the supplied `HttpPool`, public
  `Capability.currentOwnerLane?`, public `Client.request`, public
  `Responder.drain`, the HTTP peer's own observed request bytes and emitted
  response bytes with the `sc-http-lean` `Http.Request`/`Http.Response` values
  and `Http.H1`/`Http.Wire` codecs, and the real loopback `nats-server` 2.15.3's
  parsed debug/trace log.
- **Given:** a real broker whose listener the OS bound on loopback and whose
  trace log names accepted connections and parsed commands; the peer listens on
  its own distinct loopback port and parses every request head and body with
  `Http.H1`, choosing its mode from the observed target; each responder carrier
  has one worker whose handler-local push pins worker `0` of that carrier's
  executor; the handler's contract accepts every payload and relates each answer
  to its request bytes plus the response prefix and returned status/body, the
  transport or protocol error prefix and detail, or the after suffix; the two
  main paths send the exact requests `httpMainRequestA` (method `POST`, target
  `/c16/a`, headers `X-C16-Nonce: nonce-a` and `X-C16-Status: 201`, body
  `transport-leanin c16 request A`) and `httpMainRequestB` (method `POST`,
  target `/c16/b`, headers `X-C16-Nonce: nonce-b` and `X-C16-Status: 202`, body
  `transport-leanin c16 request B`) through `Capability.httpSend`; the peer
  parses the observed request bytes and encodes a response whose status is the
  observed request's status header, whose echoed nonce and target headers bind
  to the received request, and whose body is the observed request body followed
  by ` | peer:`, the nonce, `|` and the target; the transport-failure path sends
  the exact request to `/c16/close` with nonce `nonce-close`, whose peer accepts
  the request and closes without a response, so the supplied pool returns
  `HttpExchangeError.transport` with detail `the HTTP peer closed before a
  complete response`; the protocol-failure path sends the exact request to
  `/c16/malformed` with nonce `nonce-protocol`, whose peer emits the malformed
  bytes `NOT-HTTP\r\n\r\n` that `Http.Wire` refuses, so the pool returns
  `HttpExchangeError.protocol` with detail `the HTTP response was not a valid
  HTTP/1.1 message`; a following request carries
  `transport-leanin c16 after request`; the fixture's core handler `respond`
  answers immediately with the after suffix, so a route using the `IO` callback
  would not hold a main request, would send no HTTP exchange, and would answer
  the failure paths with the wrong branch.
- **When:** the application starts each responder's `Service` handle,
  capability and machine service on its own worker lane; the caller issues the
  transport-failure request, the protocol-failure request and the following
  request sequentially through public `Client.request`; it then issues the two
  main requests concurrently. The driver waits for both handlers' held gates,
  checks both main requests unresolved and each handler still held, launches
  each responder's own `Responder.drain` on its carrier loop, observes both
  drains pending while their handlers are held, releases both gates through
  each carrier's own capability push, awaits the main answers and both drain
  settlements, reads the ground-truth HTTP peer observations and the final
  broker trace once, and closes the caller.
- **Then:** both machine services started, both carrier connections closed only
  after their drains returned, and the caller closed (`handler-http-start`);
  for each worker the rendered request bytes produced with
  `Http.Wire.renderRequestHead` plus its body equal the exact request bytes the
  peer read on its own accepted connection, the peer's response bytes decode
  with `Http.Wire` to the status chosen by the request header and the body built
  from the observed request body, nonce and target with the echoed nonce and
  target headers, and the handler's answer settles as its request bytes plus
  ` | http-response:`, the returned status code, `:` and the returned response
  body; the peer listener is distinct from the broker listener and accepted
  four distinct HTTP connections; both service subscriptions and all caller
  requests and answer `HPUB`s bind to the distinct responder and caller NATS
  connections, with exactly three accepted NATS connections and every traced
  publication on them (`handler-http-exchange`); each worker observes
  `Capability.currentOwnerLane?` before and after its HTTP await as worker `0`
  of its own carrier's executor token, each pair agrees, the two workers' lanes
  differ, and each executor has one worker (`handler-http-lane-locality`); both
  handlers acknowledged their held gate, both main requests were unresolved
  while held, each gate cell was still unresolved and each drain pending when
  observed, and both drains settled only after the gates were released through
  the capability pushes (`handler-http-drain`); the peer observed the exact
  rendered `/c16/close` request and sent no response, the handler encoded the
  exact transport branch and detail, and its answer `HPUB` binds to its reply on
  worker A's responder connection (`handler-http-transport-failure`); the peer
  observed the exact rendered `/c16/malformed` request and emitted the exact
  malformed bytes that the codec refuses, the handler encoded the exact
  protocol branch and detail, and its answer `HPUB` binds to its reply on
  worker A's responder connection (`handler-http-protocol-failure`); the
  following request on the same caller connection settles with its own bytes
  plus ` | after`, its answer `HPUB` is on worker A's responder connection, all
  caller requests share one caller connection, the service subscription
  remained registered, and both failure request `PUB`s preceded the following
  request `PUB` (`handler-http-keeps-serving`); and the near-miss controls hold:
  a canned constant response is rejected by the distinct per-request answers
  and the peer bodies bound to each observed request and nonce, a response not
  bound to the observed request bytes is rejected by the exact rendered
  request, observed request bytes, parsed response and answer binding, a
  fabricated exchange without real HTTP bytes on the peer carrier is rejected
  by the four distinct peer connections and exact peer observations, a constant
  or cross-worker lane is rejected by each worker's own lane equality and the
  differing worker lanes, a swallowed typed error is rejected by the exact
  transport and protocol branch answers, a dropped NATS connection or
  subscription after the failing exchange is rejected by the following
  request's settlement and retained subscription, and a drain settling before
  its handler is released is rejected by the pending-drain and held-gate
  relations (`handler-http-near-miss-control`).
- **Why:** a compiled machine handler's promise is that an awaited
  `Capability.httpSend` performs a real HTTP/1.1 exchange through the
  application-supplied pool and returns the parsed response or a typed exchange
  failure to the handler on its own worker lane; that the handler's answer is
  bound to the request it sent and the response bytes the independent peer
  emitted; and that typed transport and protocol failures condition the answer
  while the NATS connection keeps serving. A canned response, a response not
  derived from the observed request bytes, a fabricated exchange without bytes
  on the peer carrier, a constant lane, a swallowed error, a dropped connection
  and an early drain are each rejected by the exact-byte, connection, lane,
  error, keep-serving and drain relations.

Focused run for this scenario, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service handler-http'
```
