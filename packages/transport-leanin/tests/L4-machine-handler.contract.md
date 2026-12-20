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
  machine's `run` at that handler's contract (`Handler.lean:103-111`); the
  machine's runner receives the accepted proof and its final parameter is
  `LeanIn.Async.Completion (Nats.Service.Answer handler.contract payload)`
  (`Handler.lean:88-101`); admission pairs the exact scheduled `Pending` with the
  bundle whose handler the session used and a real equality
  `pending.handler = bundle.handler` (`Handler.lean:113-126`;
  `Service.lean:693-757`, `Service.lean:748`); `MachineHandler.lean:51-65`, `97-112` defines the concrete
  contract, the external `async def` at that contract, and the bundle.
- **Then:** `machineHandler` builds the machine's completion at
  `request.bundle.handler.contract`, and when the machine returns its typed
  answer the boundary returns a `Reply` carrying the same `Pending` with the
  answer rewritten along `handler_eq` (`Handler.lean:128-149`); the responder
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
