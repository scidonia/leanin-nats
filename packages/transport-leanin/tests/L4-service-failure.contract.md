# The public LeanIn responder's handler and publication failures

This contract covers failure reporting from the public `IO` `start` route:
`Nats.Transport.LeanIn.Service.start` and `startQueueGroup` run through
`publishingHandler`/`Handler.respondWithPublish`; failures are observed through `Responder.nextFault` and
`Responder.drain`, and the service routes' WebSocket carriers are served
instead of refused: all five public route entries answer a caller's request
over a loopback `ws://` websocket listener (C13) and over a loopback `wss://`
TLS websocket listener whose certificate the run generated (WS2).
Each handler and publication scenario starts its responder and caller
connections with client handles on distinct worker lanes with `Connection.startOn`
and each lane's executor, and creates a `Service` handle over the responder
worker's connection with `Connection.service` for the public service route, so
the service registration, handler execution and answer publication live on the
responder worker's single connection, with accepted connection count two and no
dedicated responder episode connection. The handler and publication scenarios
run against a real loopback `nats-server` 2.15.3 with distinct responder and
caller clients: a handler that raises, and a
handler whose answer exceeds the broker's advertised payload limit so the
LeanIn client session refuses to publish it. The C13 and WS2 route scenarios
each run a real loopback `nats-server` 2.15.3 whose websocket listener the OS
bound: C13 configures `websocket { host: "127.0.0.1", port: -1, no_tls: true }`
and WS2 configures a websocket listener with a run-generated certificate and
key whose loopback address the caller trusts through `caFile`. Each of the five
routes runs in its own sub-run with fresh responder and caller worker lanes and
closes both connections at the end. The handler-failure and publication-failure
scenarios exercise only the `IO` compatibility route; the C13 and WS2 route
scenarios also exercise the machine route through the existing
`MachineHandler.bundle` fixture.

Each broker scenario first completes an in-limit control request through the
same trace detector used on the failing request, so an absent response on the
failing request's parsed reply field is evidence from a detector shown to
observe publications in that same run rather than silence over an unobserved
surface. The control handler answers with the request payload plus a suffix,
which binds its answer to that request's own bytes. The failing handler is the
exact configured handler for the second subject: the handler-failure fixture
records its entry and then throws the fixed `IO.userError`, while the
publication-failure fixture returns the fixed 512-byte answer without writing
to the connection.

The broker is the publication surface: its debug/trace log records each
accepted connection and each parsed command, so the control request's `PUB`
carries its reply field on the caller's connection and the control response is
a publication whose subject is exactly that parsed reply field, on the
responder's distinct connection, with a zero-byte header block and the control
answer's declared size. A
publication on the failing request's own parsed reply field is the event the
scenario waits a quiet 500 ms to rule out after both requests have appeared in
the trace. `Responder.nextFault` is read through its public route within a
3,000-ms bound, and the public drain after the failure is bounded at 15,000 ms;
a missing fault or an unsettled drain is reported as the failed relation, not
as a hung run, and the caller's own request deadline is 5,000 ms.

The service routes' public entry points are the boundary under contract: the
typed public start result of `Service.start`, `startMachine`,
`startQueueGroup`, `startMachineQueueGroup` and `startWildcard`, and the
caller's parsed `Client.request` answer payload and headers over the loopback
websocket listener. Each start relation binds the returned responder and the
exact answer bytes and header block its handler fixture produces; the five
answer-bearing relations are the affirmative detector control in the same run,
showing that the public request/reply and answer-byte detector observes answers
over that listener when a route serves, so a failed start relation is not
inferred from silence. The `ws-no-unsupported-scheme` and
`wss-no-unsupported-scheme` relations check that none of the five typed start
results is `ConnectionError.unsupportedScheme`. The `tls` selector also drives
the same public `Service.start` route over a `Service` handle on `Endpoint.tls`
in TLS7 and binds its typed start and connection observations on the TLS
broker's trace.

The driver is `NatsTransportLeanInTest.ContractService`, built as the
non-default `nats-transport-leanin-contract-service` target. The `failure`
selector runs the handler-failure and publication-failure scenarios, each
against its own broker, and the C13 ws service route scenario against a
loopback websocket broker; the `tls` selector runs TLS7 and the WS2 wss service
route scenario against a loopback TLS websocket broker. The driver prints one
`SERVICE|<relation>|PASS|…` or `SERVICE|<relation>|FAIL|…` line per relation,
followed by `SERVICE|result|PASS|failure` or `SERVICE|result|FAIL|failure`
(`tls` for the slow selector). It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations — a missing or non-2.15.3 broker, a temporary
directory, a child process, or a runtime-loop failure. No broker outlives the
invocation that created it, and no scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service failure'
nix develop -c bash -c 'cd packages/transport-leanin && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls'
```

## C11 — raising handlers report their failures, answer nothing, and release drain

- **Actor:** a NATS application that starts a public TCP connection with a
  client handle for the responder and a distinct public TCP connection with a
  client handle for the caller, creates a `Service` handle over the responder
  connection with `Connection.service` and calls public
  `Nats.Transport.LeanIn.Service.start` on that handle for the control subject
  and the two failing subjects, then issues both public
  `Client.request` calls on the caller and reads public `Responder.nextFault`,
  public `Responder.drain` and public `Connection.close` on that same responder.
- **Boundary:** two public worker connections with client handles against one real loopback `nats-server`
  2.15.3: public `Connection.startOn`, public `Connection.service`, public
  `Service.start` on the `IO` compatibility route, public `Client.request`,
  public `Responder.nextFault`, public `Responder.drain` and public
  `Connection.close`, audited through the server's own debug/trace log.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command; both clients have
  started on that endpoint before the service, and the responder negotiates
  `echo:false`, so the requests must arrive from the caller's connection; the
  control handler accepts every payload and answers with the request payload
  plus ` | control`; two failing handlers own distinct exact subjects, accept
  every payload, increment their own entry counters, and throw the fixed
  `transport-leanin controlled handler failure` and
  `transport-leanin controlled handler failure b` respectively instead of
  returning an answer; the caller's request deadline is 5,000 ms, each bounded
  `Responder.nextFault` read and the trace polling are bounded at 3,000 ms,
  the parked reader's settlement and the public drain are bounded at
  15,000 ms, and the quiet window after both request publications is 500 ms.
- **When:** the service start returns with all three subscriptions installed
  and one flush acknowledged; the caller issues the control request; before
  any failing request exists, the driver makes one bounded public
  `Responder.nextFault` call and observes it expire without a value; it then
  starts a second real public `Responder.nextFault` read and executes exactly
  one of its steps on the driver's own context to observe that the read
  registered a waiter; only then does the caller issue the two failing
  requests concurrently on their distinct subjects; once both requests settle,
  the driver reads both failing handlers' entry counts, awaits the parked
  reader to receive one fault through its wake, and calls public
  `Responder.drain`; after the drain returns, the driver closes the responder
  connection with public `Connection.close`, reads the other exact fault retained in
  the queue, and makes one final bounded read.
- **Then:** the service start result is `.ok` (`failure-start`); the control
  request settles `.ok` with exactly the control answer — its own payload plus
  ` | control` (`control-answered`); the broker parsed the control request
  `PUB` on the caller's connection and a control response publication whose
  subject is exactly that request's parsed reply field, on the responder's
  distinct connection, with a zero-byte header block and the control answer's
  declared size (`control-published`); before either failing request existed,
  the bounded read returned no value after its bound expired
  (`fault-queue-empty`); the second read's single executed step delivered no
  value and so registered a waiter (`fault-reader-parked`); both failing
  handlers were entered exactly once each
  (`failing-handlers-entered`); both failing requests settle with the caller's
  `.timeout` rather than an answer (`failing-requests-unanswered`); no
  publication on either failing request's own parsed reply field appears
  before or during the 500-ms quiet window (`failing-no-publication`); the
  parked reader receives one of
  `the service handler failed: transport-leanin controlled handler failure`
  and
  `the service handler failed: transport-leanin controlled handler failure b`
  through its wake, and the read after the responder close returns the other
  exact fault retained in the queue, so the pair is exactly those two texts
  once each in either order (`faults-observed-once`); after the retained
  fault, the final bounded read returns `none` within the 3,000-ms bound,
  observing the queue's end (`fault-channel-closed`); and the bounded public
  drain returns without error within 15,000 ms after both requests settle and
  the active wake fault is read, before the responder close and the retained
  queued read (`drain-returns`).

**Why:** the route's promise is that each handler failure reaches the
application as a reported fault naming its cause, produces no answer for the
request that failed, and leaves the responder drainable. A handler exception
that vanished would leave its caller timing out with no cause; a shell that
published an error-shaped or empty answer would put bytes on that request's
reply field; a responder that held the failed entry would never finish its
drain. The early empty read shows an open, empty queue times out rather than
inventing a fault, and the timed-out first waiter is cancelled before either
failure exists, so the later observation of both exact faults shows it took
nothing. The step handshake proves the next real reader is registered
before any producer can exist, so the fault it receives through its wake
travelled the wake path rather than being taken from an already-queued fault.
The two concurrent failures on distinct subjects with distinct error texts are
checked as an unordered pair: the comparison requires both configured exact
texts once in either order, without attributing which request's failure is
delivered first. Reading the retained fault only after the responder closes, then
a bounded read that observes the queue's end, shows the close preserves queued
faults and only then ends the read. Binding the faults to the controlled errors
exactly, the request results to `.timeout`, the absence of publications to each
request's own parsed reply field while the same-run control publishes through
the same detector, and the drain to its bounded completion after both request
settlements and the active wake fault is read, before the responder close and
the retained queued read, makes each of those failure modes observable in one
run.

## C12 — an answer over the advertised limit is refused before publication and reports its cause

- **Actor:** a NATS application that starts a public TCP connection with a
  client handle for the responder and a distinct public TCP connection with a
  client handle for the caller, creates a `Service` handle over the responder
  connection with `Connection.service` and calls public
  `Nats.Transport.LeanIn.Service.start` on that handle for the in-limit control
  subject and the oversized-answer subject against a broker that advertises
  `max_payload=128`, then issues both public `Client.request` calls
  on the caller and reads public `Responder.nextFault` and `Responder.drain` on
  that same responder.
- **Boundary:** two public worker clients against one real loopback `nats-server`
  2.15.3 whose greeting advertises `max_payload: 128`: public `Connection.startOn`,
  public `Connection.service`, public `Service.start` on the `IO` compatibility
  route, public `Client.request`, public `Responder.nextFault` and public
  `Responder.drain`, audited through the server's own debug/trace log. The refusal is the LeanIn
  client session's own publication check, not a broker rejection: the scenario
  observes that no response bytes reach the connection.
- **Given:** a broker whose listener the OS bound on loopback, whose
  configuration advertises `max_payload: 128`, and whose trace log records each
  accepted connection and parsed command; both clients have started on that
  endpoint before the service, with `echo:false` negotiated; the control
  handler accepts every payload and answers with the request payload plus
  ` | small`, so the control answer is the 13 bytes `small | small`; the
  oversized-answer handler accepts every payload and returns the fixed answer
  of 512 `x` bytes; both request payloads stay within the advertised limit; the
  caller's request deadline is 5,000 ms, the fault read and trace polling are
  bounded at 3,000 ms, and the quiet window after both request publications is
  500 ms.
- **When:** the service start returns with both subscriptions installed and
  one flush acknowledged; the caller issues the control request and then the
  oversized-answer request on the caller connection; once both requests
  settle, the driver reads the responder's next fault, then calls public
  `Responder.drain`.
- **Then:** the service start result is `.ok` (`failure-start`); the control
  request settles `.ok` with exactly the 13-byte control answer `small | small`
  (`control-answered`); the broker parsed the control request `PUB` on the
  caller's connection and a control response publication whose subject is
  exactly that request's parsed reply field, on the responder's distinct
  connection, with a zero-byte header block and that 13-byte declared size
  (`control-published`); the oversized-answer request settles with the caller's
  `.timeout` rather than an answer (`failing-request-unanswered`); no
  publication on that request's own parsed reply field appears before or during
  the 500-ms quiet window (`failing-no-publication`); the responder's next
  fault, read within the 3,000-ms bound, starts with exactly
  `the service publication failed: ` and ends with exactly
  `the payload is 512 bytes and the server accepts at most 128"`
  (`publication-fault`); and the public drain then returns without error within
  15,000 ms (`drain-returns`).

**Why:** the route's promise is that an answer the client session cannot
publish is reported as a publication fault naming the refused answer and the
limit, sends no response bytes for that request, and does not strand the
responder's drain. A session that published a truncated or partial answer, one
that dropped the failure silently, or one that reported a fault for the wrong
cause would each still leave the caller with a timeout; the exact prefix and
payload/limit suffix bind the reported fault to this answer and this broker's
advertised limit, and the absence of any publication on the failing request's
parsed reply field shows the refusal happened before a response byte. The
same-run in-limit control, parsed through the same reply-subject detector with
its own 13-byte answer, shows that detector observes a publication in this run
when one is made. The refusal is the client session's check against the limit
the greeting advertised, so the scenario claims no broker-side rejection.

## C13 — a ws service route serves all five entry points over a loopback websocket listener instead of refusing the scheme

- **Actor:** a NATS application that starts public responder and caller
  connections against a loopback `nats-server` 2.15.3 websocket listener with
  `Connection.startOn` on worker lanes, creates a `Service` handle over the
  responder connection with `Connection.service`, starts each of the five public
  routes on it, and issues one public `Client.request` from the caller on the
  same broker.
- **Boundary:** the public service route entries `Service.start`,
  `Service.startMachine`, `Service.startQueueGroup`,
  `Service.startMachineQueueGroup` and `Service.startWildcard` over
  `Endpoint.ws "127.0.0.1" port "/" 65536`, plus the public caller request/reply
  through the same loopback websocket listener. No internal dispatch or read
  structure is read; the observation is the typed public start result and the
  caller's parsed answer payload and headers.
- **Given:** a freshly started loopback `nats-server` 2.15.3 configured with
  `host: "127.0.0.1"`, `port: -1`, `debug: true`, `trace: true`, `log_file`,
  and `websocket { host: "127.0.0.1", port: -1, no_tls: true }`; its port is
  read from the `.ports` file marker `ws://127.0.0.1:`. Each route sub-run
  starts its own responder and caller worker lanes with `Connection.startOn`
  configured for `.ws "127.0.0.1" port "/" 65536` with a 5,000-ms connect
  deadline, and closes both connections at the end. `Service.start` and
  `startQueueGroup` use the exact-subject `service calls` handler with
  `answerHeaders` and `request ++ answerSuffix`, and `startQueueGroup` uses a
  fixed nonempty group; `startMachine` and `startMachineQueueGroup` use the
  existing `MachineHandler.bundle` with its driver-controlled harness clock and
  gate released so the machine returns the proof-carrying
  `MachineHandler.expectedAnswer` and `MachineHandler.answerHeaders`, and the
  grouped route uses a fixed nonempty group; `startWildcard` uses the existing
  `wildcardService` (`a.*` and `b.*`) with request subject `a.example` and
  answer `wildcardMatchedResponse` and no header block.
- **When:** for each of the five route entries in a separate sub-run on the same
  websocket broker, the application starts the route on a `Service` handle over
  the ws responder connection, waits for the route's typed start result, and
  (when it started) issues one public `Client.request` on the caller connection
  for the route's subject and payload with a finite 5,000-ms deadline, then
  closes the caller and responder connections.
- **Then:** the relations, named as the rows printed by the `failure` selector,
  are: `ws-start-serves` — public `Service.start` returns `.ok responder`
  (pattern-matched, not `.error`), and the caller's public request receives
  exactly `expectedAnswer` bytes with `answerHeaders`; `ws-start-machine-serves`
  — public `Service.startMachine` returns `.ok responder` and the caller's
  request receives exactly `MachineHandler.expectedAnswer` with
  `MachineHandler.answerHeaders`; `ws-start-queue-group-serves` — public
  `Service.startQueueGroup` with a fixed nonempty group returns `.ok responder`
  and the caller's request receives exactly `expectedAnswer` with
  `answerHeaders`; `ws-start-machine-queue-group-serves` — public
  `Service.startMachineQueueGroup` with a fixed nonempty group returns
  `.ok responder` and the caller's request receives exactly
  `MachineHandler.expectedAnswer` with `MachineHandler.answerHeaders`;
  `ws-start-wildcard-serves` — public `Service.startWildcard` returns
  `.ok responder` and the caller's request on `a.example` receives exactly
  `wildcardMatchedResponse` bytes and no header block; and
  `ws-no-unsupported-scheme` — none of the five public route start results is
  `.error (.unsupportedScheme _)`. The five answer-bearing relations are the
  affirmative detector control in the same run: they prove the public
  request/reply and answer-byte detector observes answers over the ws listener
  when the route serves, so a failed start relation is not inferred from
  silence.

**Why:** the service routes promise to start and serve over the worker
connection's carrier for all five public entry points, and a `ws://` endpoint
must no longer be refused as an unsupported scheme. Binding each typed start
(result `.ok responder`, not `.error`) and its exact answer bytes and header
block to the same-run public request/reply makes a route that refuses the
scheme, starts without registering, or answers with the wrong bytes or block
distinguishable; the five answer-bearing relations are the affirmative detector
control, and the no-unsupported-scheme relation catches a remaining typed
refusal even if a different failure replaces it. The loopback broker's OS-bound
websocket listener keeps the observation local and bounded, with no network
outside loopback.

## WS2 — a wss service route serves all five entry points over a loopback TLS websocket listener instead of refusing the scheme

- **Actor:** a NATS application that starts public responder and caller
  connections against a loopback `nats-server` 2.15.3 TLS websocket listener
  with `Connection.startOn` on worker lanes, creates a `Service` handle over the
  responder connection with `Connection.service`, starts each of the five
  public routes on it, and issues one public `Client.request` from the caller on
  the same broker.
- **Boundary:** the public service route entries `Service.start`,
  `Service.startMachine`, `Service.startQueueGroup`,
  `Service.startMachineQueueGroup` and `Service.startWildcard` over
  `Endpoint.wss "127.0.0.1" port { caFile := some caFile } "/" 65536`, plus the
  public caller request/reply through the same loopback TLS websocket listener.
  No internal dispatch or read structure is read; the observation is the typed
  public start result and the caller's parsed answer payload and headers.
- **Given:** a freshly started loopback `nats-server` 2.15.3 whose websocket
  listener uses a run-generated RSA-2048 self-signed certificate with
  `/CN=127.0.0.1` and `subjectAltName=IP:127.0.0.1`, configured with
  `host: "127.0.0.1"`, `port: -1`, `debug: true`, `trace: true`, `log_file`,
  and `websocket { host: "127.0.0.1", port: -1, tls { cert_file, key_file } }`;
  its port is read from the `.ports` file marker `wss://127.0.0.1:`. Each route
  sub-run starts its own responder and caller worker lanes with
  `Connection.startOn` configured for
  `.wss "127.0.0.1" port { caFile := some caFile } "/" 65536` with a 5,000-ms
  connect deadline, and closes both connections at the end. `Service.start` and
  `startQueueGroup` use the exact-subject `service calls` handler with
  `answerHeaders` and `request ++ answerSuffix`, and `startQueueGroup` uses a
  fixed nonempty group; `startMachine` and `startMachineQueueGroup` use the
  existing `MachineHandler.bundle` with its driver-controlled harness clock and
  gate released so the machine returns the proof-carrying
  `MachineHandler.expectedAnswer` and `MachineHandler.answerHeaders`, and the
  grouped route uses a fixed nonempty group; `startWildcard` uses the existing
  `wildcardService` (`a.*` and `b.*`) with request subject `a.example` and
  answer `wildcardMatchedResponse` and no header block.
- **When:** for each of the five route entries in a separate sub-run on the same
  TLS websocket broker, the application starts the route on a `Service` handle
  over the wss responder connection, waits for the route's typed start result,
  and (when it started) issues one public `Client.request` on the caller
  connection for the route's subject and payload with a finite 5,000-ms
  deadline, then closes the caller and responder connections.
- **Then:** the relations, named as the rows printed by the `tls` selector and
  added after the unchanged TLS7 rows, are: `wss-start-serves` — public
  `Service.start` returns `.ok responder` (pattern-matched, not `.error`), and
  the caller's public request receives exactly `expectedAnswer` bytes with
  `answerHeaders`; `wss-start-machine-serves` — public `Service.startMachine`
  returns `.ok responder` and the caller's request receives exactly
  `MachineHandler.expectedAnswer` with `MachineHandler.answerHeaders`;
  `wss-start-queue-group-serves` — public `Service.startQueueGroup` with a
  fixed nonempty group returns `.ok responder` and the caller's request
  receives exactly `expectedAnswer` with `answerHeaders`;
  `wss-start-machine-queue-group-serves` — public
  `Service.startMachineQueueGroup` with a fixed nonempty group returns
  `.ok responder` and the caller's request receives exactly
  `MachineHandler.expectedAnswer` with `MachineHandler.answerHeaders`;
  `wss-start-wildcard-serves` — public `Service.startWildcard` returns
  `.ok responder` and the caller's request on `a.example` receives exactly
  `wildcardMatchedResponse` bytes and no header block; and
  `wss-no-unsupported-scheme` — none of the five public route start results is
  `.error (.unsupportedScheme _)`. The five answer-bearing relations are the
  affirmative detector control in the same run: they prove the public
  request/reply and answer-byte detector observes answers over the wss listener
  when the route serves, so a failed start relation is not inferred from
  silence.

**Why:** the service routes promise to start and serve over the worker
connection's carrier for all five public entry points, and a verified `wss://`
endpoint must no longer be refused as an unsupported scheme. Binding each typed
start (result `.ok responder`, not `.error`) and its exact answer bytes and
header block to the same-run public request/reply makes a route that refuses
the scheme, starts without registering, or answers with the wrong bytes or
block distinguishable; the five answer-bearing relations are the affirmative
detector control, and the no-unsupported-scheme relation catches a remaining
typed refusal even if a different failure replaces it. The run-generated
certificate and trust anchor keep the TLS websocket listener local and the
observation bounded, with no network outside loopback.
