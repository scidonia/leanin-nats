# The public LeanIn responder's drain and direct close

This contract covers `Nats.Transport.LeanIn.Service.Responder.drain` and the
direct close of the same responder connection: behaviour scenarios drive the
drain through the public responder route and the public connection actions
against a real loopback `nats-server` 2.15.3 or the controlled loopback peer, and the relations
below are the drain's own observable effects — a pending drain while accepted
work runs, a late request refused without an answer, a client left open for its
caller to close, and accepted work retired without a late answer when the client
is closed abruptly instead of drained.

Each scenario starts its connection or connections with client handles on
distinct worker lanes with `Connection.startOn` and that worker's executor, and
creates a `Service` handle over the responder worker's connection with
`Connection.service` for the service route; the service registration, handler
execution and answer publication live on the responder worker's single
connection, with no dedicated responder episode connection or handler pool. The
caller uses its own worker connection where a caller is present. Each
scenario's trace relations therefore require accepted client connections equal
to its worker connections (two with a caller, one in the single-worker peer
scenarios) and the responder's `SUB`/answer/publications on the responder
worker connection distinct from the caller's request connection where present.

The drain has two waits that look alike from outside and must not be confused:
the accepted handler running, and that handler's response publication attempt.
The handler-and-publication scenario makes the second wait visible through the
service's own publication seam, a test-only in-process gate that runs in the
service's handler publication batch computation on the connection's worker
before each publication write. The driver arms
one `NatsTransport.Gate` (from `NatsTransport.S3Gate`) before the service
starts, and that start consumes the one armed gate; with a gate the batch
computation releases `publicationEntered` before each publication attempt and
parks on `publicationRelease` under a 20,000 ms watchdog until the driver
supplies a release permit, while an ordinary start arms no gate and publishes
directly. The held-batch scenario additionally observes the responder's worker
connection remaining live while the publication batch is parked on that gate.
This is the service's publication seam, not network backpressure: no byte is
withheld by a peer, and the scenario never claims that a broker or a socket was
slow.

The controlled peer is `NatsTransportLeanInTest.ServicePeers.RecordingPeer`. It
greets each accepted connection, answers the handshake and the setup flush,
records every parsed `SUB` and `UNSUB` with its connection id, and records the
responder's own publications as their parsed kind, connection and subject, with
the reply field when the frame carries one and with the declared payload size
(`PUB`) or the declared header-block size and declared total (`HPUB`).
Delivering a request to the peer is a fixture action that writes the request
frame the peer would have received; the answer is the public service's own
publication, identified by the reply subject that request carried. The drain
machine is `NatsTransportLeanInTest.ServicePeers.drainMachine` bound as
`drainBundle` to the core handler for one exact subject key; it counts its
entries, resolves the `entered` cell on its first entry, then awaits the
driver's gate and answers with the accepted payload plus `drainAnswerSuffix`.

The driver is `NatsTransportLeanInTest.ContractService`, built as the
non-default `nats-transport-leanin-contract-service` target. The `drain`
selector prints one `SERVICE|<relation>|PASS|…` or `SERVICE|<relation>|FAIL|…`
line per relation and ends with `SERVICE|result|PASS|drain` or
`SERVICE|result|FAIL|drain`. It exits `0` when every relation holds, `1` when a
relation fails, and `2` when the run could not reach its observations — a
missing or non-2.15.3 broker, a temporary directory, a child process, or a
runtime-loop failure. No broker outlives the invocation that created it, and no
scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
LEAN_NUM_THREADS=2 nix develop -c bash -c 'cd packages/transport-leanin && timeout 60 lake env ./.lake/build/bin/nats-transport-leanin-contract-service drain'
```

## C7 — the drain waits for the accepted handler and its publication attempt

- **Actor:** an application with distinct responder and caller worker lanes,
  each starting its public TCP connection and client handle with `Connection.startOn` and its own
  executor, creates a `Service` handle over the responder worker's connection
  with `Connection.service` and calls public
  `Nats.Transport.LeanIn.Service.startMachine` on that handle with `drainBundle`
  for the drain machine's exact subject key, then calls public `Client.request`
  on the caller worker with `drainPayload`; the driven service starts with the
  publication seam set to `hold`.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Connection.service`,
  public `Service.startMachine`, public `Client.request` and public
  `Responder.drain` at the application's side,
  observed through the caller's parsed request result and the service's
  publication-callback hold signal. The machine's gate cell and entry cell are
  fixture controls the driver resolves; they are not the action boundary.
- **Given:** a broker whose listener the OS bound on loopback and whose
  trace log records each accepted connection and parsed command; both clients
  started on that endpoint before the service, with `echo:false` negotiated; the
  drain machine counts its entries, signals `entered` on its first entry, and
  then awaits the driver's gate, so the request stays unanswered while the gate
  is closed; the machine's contract accepts every payload and the machine
  answers with this request's bytes plus `drainAnswerSuffix`; the caller's
  request deadline is 30,000 ms; the driver waits at most 10,000 ms for the
  entry signal and for the publication callback's hold signal, and at most
  5,000 ms for each drain, request, flush and close observation.
- **When:** the machine service start returns and the caller spawns the request;
  once the machine's entry is signalled, the application calls public
  `Responder.drain` and, after 50 ms, records whether the drain is still
  unsettled; the driver then resolves the machine's gate, waits for the
  publication callback to signal `entered`, records whether the drain is still
  unsettled with that callback held, and sets the seam to `released`.
- **Then:** the machine service start returned a responder and the request was
  issued (`drain-start`); the machine entered its handler and the drain was
  still pending while that handler was held (`drain-pending-handler`); the
  counted publication callback signalled its hold and the drain was still
  pending with that callback held (`drain-pending-publication`); releasing the
  callback settles the request `.ok` with exactly `drainPayload ++
  drainAnswerSuffix`, the bytes the fixture's answer carries, and the drain then
  returns without error (`drain-returns-after-release`).

**Why:** the route's promise is that a graceful drain has finished only when
every accepted handler and its response publication attempt have finished. A
drain that returned at once, one that waited only for handlers, and one that
waited only for publications would all look the same in the request's eventual
answer; the two pending observations at the handler and at the publication
callback are what separate them, and the caller's answer binds the run to the
real publication path rather than to the hold itself.

### C7 handoff — the drain waits for a core-admitted entry before shell acceptance

- **Actor:** an application that starts the same responder and caller worker
  connections with client handles with `Connection.startOn`, creates a `Service`
  handle over the responder connection with `Connection.service`, calls public
  `Nats.Transport.LeanIn.Service.startMachine` on that handle with `drainBundle`
  for the drain machine's exact subject key, and calls public `Client.request`
  on the caller worker with `drainPayload`; the driven service starts with the
  admitted-to-shell handoff seam set to `hold`, and the machine's own gate is
  resolved before this request.
- **Boundary:** two public worker clients against one real loopback
  `nats-server` 2.15.3: public `Connection.startOn`, public `Connection.service`,
  public `Service.startMachine`, public `Client.request` and public
  `Responder.drain` at the application's side,
  observed through the caller's parsed request result and the service's
  admitted-to-shell handoff gate signal. The handoff gate is a fixture control
  the driver releases; it is not the action boundary.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command; both clients started
  on that endpoint before the service, with `echo:false` negotiated; the
  service starts under `NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE=hold`, so the
  bounded handoff seam signals `entered` on
  `NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE` after the core session has scheduled
  the entry and waits up to 20,000 ms for that value to become `released`
  before the shell accepts it; with the mode unset the seam does not wait; the
  drain machine counts its entries and answers with this request's bytes plus
  `drainAnswerSuffix`; the caller's request deadline is 30,000 ms; the driver
  waits at most 10,000 ms for the handoff gate's hold signal, probes the public
  drain task after 200 ms, and bounds the request and drain observations at
  5,000 ms each.
- **When:** the machine service start returns and the caller spawns the
  request; once the handoff gate signals `entered`, the application calls
  public `Responder.drain`, records after the 200-ms probe whether that same
  drain task is still unsettled, then sets the gate to `released` and waits for
  the request and the drain.
- **Then:** the machine service start returned a responder and the request was
  issued (`handoff-start`); the admitted-to-shell handoff gate reported its hold
  (`handoff-gate-entered`); the handoff gate held and the same public drain task
  was still pending before the shell accepted the entry
  (`drain-pending-handoff`); after the gate released, the request received this
  machine's answer with exactly `drainPayload ++ drainAnswerSuffix`, the bytes
  the fixture's answer carries (`handoff-request-answered`); and the responder
  drain returned without error (`handoff-drain-returns`).

**Why:** a core-admitted entry that has not yet reached the shell is accepted
work, so a drain that ends before that handoff closes the shell under an entry
still on its way in; the shell accept then sees an early close, the entry is
refused, and the caller gets no answer rather than this request's answer. The
pending observation is made on the same public drain task the release later
settles, and it positively records that the drain wait spans the
admission-to-shell handoff. After the gate releases, the pre-drain core
`Pending` is accepted and registered while the shell remains open, and its
handler and publication complete normally with the caller's answer; `.closed`,
a fault, or no answer is the pre-fix path this scenario distinguishes from the
accepted behavior.
`handoff-drain-returns` asserts only that drain returned without error; it makes
no temporal publication claim, and the existing `drain-pending-publication`
relation remains the control for accepted publication work.

## C8 — a request arriving during the drain is refused without an answer

- **Actor:** an application with one responder worker lane that starts its
  connection with `Connection.startOn`, creates a `Service` handle over it with
  `Connection.service`, starts the public machine service on that handle for the
  drain machine's exact subject key, calls public `Responder.drain`, then
  delivers one accepted request and, while that handler is held, a second
  request on the same subject with a distinct reply subject.
- **Boundary:** the controlled loopback peer's ordered parsed-command and
  publication log plus the public service actions: the peer delivers requests
  and records the responder's publications, while the public LeanIn service
  performs every admission and answer.
- **Given:** the peer records each subscription and every publication's parsed
  subject; the drain machine resolves `entered` only on its first entry, so the
  accepted request is the only one that signals entry; the drain machine counts
  its handler entries; the accepted request carries `drainReply` and
  `drainPayload`, the late request carries a distinct reply subject and its own
  payload; the driver waits at most 5,000 ms for the subscription, at most
  10,000 ms for the entry signal, and at most 5,000 ms for each drain and close
  observation.
- **When:** the machine service start returns and the driver waits for the
  exact-key `SUB`; the peer delivers the accepted request; once its handler
  entry is signalled, the application calls public `Responder.drain` and, after
  50 ms, records whether the drain is still unsettled; the peer then delivers
  the late request, the driver waits 200 ms and reads the machine's entry count,
  resolves the accepted handler's gate, and waits for the drain.
- **Then:** the machine service start returned a responder and the accepted
  request was delivered (`late-start`); the accepted request entered its
  handler and the drain was still pending before the late delivery
  (`late-drain-pending`); the late request was delivered and the machine took
  exactly one handler entry, so only the accepted request reached a handler
  (`late-request-not-handled`); the late request's own reply field received no
  publication (`late-request-no-response`); the same publication detector fired
  for the accepted request's reply (`late-request-control-published`); and the
  drain returns after the accepted work releases (`late-drain-returns`).

**Why:** a draining responder must stop admitting new work, not only stop
answering it later. A drain that admitted the late request would run a handler
for a caller it can no longer serve, and the caller would see a publication on
its own reply field or no publication at all depending on timing. Counting the
handler entries and binding the absence and the control to their own parsed
reply fields on the same peer log makes both the refusal and the detector's
reach observable in one run.

## C9 — a completed graceful drain leaves the same client open

- **Actor:** the same application, after the handler-and-publication scenario's
  request settles and its public drain returns, calls public `Connection.flush` and
  then public `Connection.close` on that same responder connection.
- **Boundary:** the public connection actions on the responder connection after the
  drain: public `Connection.flush` and public `Connection.close` against the same real
  loopback broker.
- **Given:** the drain has returned without error and the responder connection
  and its client handle are the ones the caller started and the service served
  on; the caller's later close is its own deliberate action, not the drain's.
- **When:** the application flushes that connection with the connection's
  bounded flush deadline, then closes it.
- **Then:** the public flush after the drain succeeds (`drain-post-flush`); the
  caller then closes that same connection successfully (`drain-post-close`).

**Why:** a graceful drain stops admission and waits for accepted work; it does
not end the connection. A drain that closed the connection would leave the
caller unable to flush the bytes it still owns or to close on its own terms,
and the connection's own close would become the route that decides when it
ends. The post-drain flush and close results are what distinguish a drain that
left the connection open from one that consumed it.

## C10 — an abrupt close retires accepted work without stranding the drain

- **Actor:** an application with one responder worker lane that starts its
  connection with `Connection.startOn`, creates a `Service` handle over it with
  `Connection.service`, starts the public machine service on that handle with
  the fast and slow bundles for their exact subject keys, delivers the fast
  request, observes its answer,
  delivers the slow request, waits for the slow handler's entry, then calls
  public `Connection.close` on the responder and public `Responder.drain`; after the
  bounded drain observation it releases the slow handler's gate.
- **Boundary:** the controlled loopback peer's ordered parsed-command and
  publication log plus the public connection actions: public `Service.startMachine`,
  public `Connection.close` and public `Responder.drain`. The peer delivers each
  request at a driver-chosen reply subject and records the responder's
  publications; the fast and slow machines are the fixture bundles the
  application starts.
- **Given:** the peer records each subscription and every publication's parsed
  subject and reply field; the fast machine answers immediately with
  `fastRequestPayload ++ fastAnswerSuffix`; the slow machine signals `entered`,
  then awaits the driver's gate and answers with `slowRequestPayload ++
  slowAnswerSuffix`; the control request carries `drainControlReply` and the fast
  payload, the slow request carries `drainSlowReply` and the slow payload; the
  driver waits at most 5,000 ms for each subscription, publication and drain
  observation, at most 10,000 ms for the slow handler's entry signal, and after
  the gate release watches the peer's live log for the slow request's reply
  field until it appears or that same 5,000 ms elapses.
- **When:** the machine service start returns and both exact-key `SUB`s are
  recorded; the peer delivers the fast request and the driver waits for a
  publication on the control's own reply field; the peer delivers the slow
  request and the driver waits for the slow handler's entry; the application
  then calls public `Connection.close` on the responder and public `Responder.drain`
  while that handler is still held; the driver waits up to the bound for the
  drain, and only after that wait releases the slow gate.
- **Then:** the machine service start returned a responder and both requests
  were delivered (`cancel-start`); the fast control request's own reply field
  received a publication (`cancel-control-published`); the drain after the close
  returned without error while the slow handler's gate was still held
  (`cancel-drain-returns-while-held`); and after the release no publication
  appears on the slow request's own reply field during the full 5,000 ms live
  interval (`cancel-no-answer`).

**Why:** closing the responder ends the connection's ability to answer, so the
adapter must settle the accepted work it still holds or a later drain waits for
an answer that can never be sent. This scenario observes lifecycle effects only
— the public close, the public drain and the peer's publications — and neither
invokes nor counts an internal cancellation; no application-facing cancellation
or acquisition handle is involved. The control's publication shows the
publication detector fires for a request answered in this same run, so the
absent publication after the release is evidence about the closed responder's
accepted work rather than about the log, and the drain returning while the
handler is still held is what separates settled work from a responder still
waiting on it.

## C15 — a direct close is the abrupt route, distinct from a graceful drain

- **Actor:** the same application, in the same controlled-peer lifecycle run,
  that directly closes the responder connection while the accepted slow handler
  is still held and then calls public `Responder.drain` before that handler's
  gate is released.
- **Boundary:** the public connection actions on the responder connection — public
  `Connection.close` and public `Responder.drain` — bound to the same unreleased
  handler gate, with the peer's log showing the earlier control publication.
- **Given:** the slow request has entered its handler and that handler awaits
  the driver's gate, which stays unresolved through both the close and the
  drain; the close is the application's own action and is not made by a drain;
  the driver waits at most 5,000 ms for the close, then at most 5,000 ms for the
  drain, and only releases the gate after the drain wait.
- **When:** the application closes the responder connection directly while the
  handler is held and, once that close returns, calls public `Responder.drain`
  while the same handler still awaits its gate.
- **Then:** the slow handler entered and the public close returned before the
  handler's gate was released (`close-returns-while-handler-held`); and the
  subsequent public drain returned without error while that same handler was
  still held (`cancel-drain-returns-while-held`). The post-release no-answer
  observation belongs to C10's outcome, not to this one.

**Why:** the two ways to end a responder differ, and the caller must be able to
tell which it got. A graceful drain stays pending while accepted work runs, as
C7 observes; a direct close is abrupt, so it returns while the handler is held
and a later drain must also return because the close settled the work the
connection could no longer answer. The close-return relation alone would pass
for an adapter that left the work outstanding, so the `Then` includes the
post-close drain settlement; neither an internal cancellation count nor a
retrospective publication is claimed.

### D5 — same-worker progress while a publication batch is held

- **Actor:** a NATS application with distinct responder and caller worker
  lanes, each starting its connection with `Connection.startOn` and its own
  executor, creates a `Service` handle over the responder worker's connection
  with `Connection.service`, arms the service's publication hold gate, calls
  public `Nats.Transport.LeanIn.Service.start` on that handle for two exact
  subject keys, arms public `Responder.nextFault` as a liveness probe after the
  gate is held, issues a public `Client.request` for the first key on the caller
  worker whose handler queues two side publications and then returns this
  request's answer, and then, while that worker publication batch is held,
  issues a public `Client.request` for the second key on the same caller.
- **Boundary:** two public worker clients against one real loopback `nats-server`
  2.15.3: public `Connection.startOn`, public `Connection.service`, public
  `Service.start` with the two-subject handler list, public `Responder.nextFault`,
  and public `Client.request` at
  the caller's side, audited through the broker's own debug/trace log. The
  publication gate is the
  service's in-process test seam in the handler publication batch computation
  on the connection's worker before each publication attempt: the batch
  computation releases
  `publicationEntered` and parks on `publicationRelease` under its 20,000 ms
  watchdog until the driver supplies a release permit. It is a fixture control,
  not the action boundary; no service worker-loop internal is asserted.
- **Given:** a broker whose listener the OS bound on loopback and whose trace
  log records each accepted connection and parsed command, including each
  connection's `PUB`/`HPUB` and its `PING`/`PONG`; both clients started on that
  endpoint before the service, with `echo:false` negotiated; the first handler's
  contract accepts every payload and its answer is this request's bytes plus
  ` | batch`, while its `respondWithPublish` queues side A with its own payload
  and then side B with its own payload before returning that answer; the second
  subject's handler signals test-owned entry and completion cells and returns an
  immediate distinct answer (its request's bytes plus ` | batch second`);
  `Responder.nextFault` parks while the responder's fault queue is live and
  resolves `none` when that queue closes; the one armed gate is consumed by the
  service start; the request deadline is 30,000 ms; the driver arms
  `Responder.nextFault` by executing one step on its own context and requires
  that step to report parked on the open empty fault queue, retaining that same
  read's `Task.Task (Option String)` handle for both the race and the release
  checkpoint (no unarmed spawn); the driver waits at most 10,000 ms for the
  gate's hold signal, the entry-cell vs same-handle completion race is awaited
  without a per-event timeout assertion (a whole-run watchdog only guards the
  run, never supplies a relation failure), and broker trace polling is bounded
  with its sample judged by the relation.
- **When:** the public service start returns a responder and the caller spawns
  the first request; once the publication gate signals its hold, while that
  gate is still held and before issuing the second request, the driver arms
  public `Responder.nextFault` with a single step on its own context, requires
  that step to park on the open empty fault queue, retains the exact returned
  handle, issues the second request on the caller to the same responder worker
  connection, and races the second handler's entry cell against that same
  handle's completion. On the correct implementation the handler entry wins while the
  armed read remains parked; after the second handler's completion cell and
  after the broker trace has recorded both request `PUB` rows on the caller
  connection, the driver samples that same handle's `Task.Join.value?` at the
  release checkpoint immediately before releasing the gate and requires it
  unresolved; it also samples whether the second request is still unanswered
  and that the held trace carries no responder publication, and only then
  releases the gate once per publication attempt (the two queued side
  publications and answer for the first batch, plus the second answer); the
  driver awaits both requests and reads the post-release trace.
- **Then:** the publication gate reported its hold, the armed `nextFault` read
  handle was still unresolved at the release checkpoint after handler
  completion and held trace polling (and its completion lost the race to the
  second handler entry), proving the responder stayed live throughout the held
  interval while accepted work was held; the second handler entered and
  completed while the gate was held, the second request was still unanswered,
  and the trace bound to the caller connection carried both requests and no
  responder side, queued or answer publication
  (`same-episode-progress-while-batch-held`); after release the first request
  received this handler's answer with no header block, the second request
  received its distinct answer with no header block, and the parsed trace
  carried both queued side publications in order before exactly one first
  answer and the second answer after release on the responder's accepted
  connection distinct from the caller's (`queued-before-answer-after-release`).
  Each request, answer and publication row is bound to its parsed connection,
  reply field and subject by value equality.

**Why:** a drain must wait for accepted work without freezing the worker
connection that keeps draining controls and read events on the same responder
worker. `Responder.nextFault` is a deterministic public liveness witness: the armed
read is stepped once and must park on the open empty fault queue, and the same
handle is raced against the second handler's entry and sampled unresolved at
the release checkpoint after handler completion and held trace polling. While
the connection's worker processes the read/control path the second handler
enters before the fault queue closes and the same armed read stays pending at
that release checkpoint, whereas a worker connection that stopped on the held
active batch closes the fault queue and resolves the same handle `none` first,
so the race resolves on a wrong typed public result without relying on a
watchdog expiry.
Admitting the second request through the same connection's worker handler
admission and completing its handler while the first publication batch seam is
held shows the worker connection made progress while accepted work was held.
This scenario does not claim that the second handler's return was queued before
release: handler completion precedes the service's return submission, and
queued-return admission while the batch is held is pinned by the companion
`return-queued` contract at the public return-submission boundary. The held
trace carrying both requests and no responder publication shows the first batch
did not publish while held and the second answer did not escape early; the
post-release order of both queued publications before the first answer and the
second answer after release shows the held invocation completed with
queued-before-answer preserved.

### WC6 — a blocking handler is worker-local

- **Actor:** an application with three worker lanes — responder R, companion S
  and caller C — each with its own executor, carrier loop and `Connection.startOn`
  connection with client handle; R creates a `Service` handle over its
  connection with `Connection.service` and starts `Service.start` on that handle
  for the blocking subject `offload.blocking` and sibling subject
  `offload.sibling`; S creates a `Service` handle over its connection with
  `Connection.service` and starts `Service.start` on that handle for companion
  control subject `wc6.control`; C issues every public `Client.request`.
- **Boundary:** public `Connection.startOn`/`Client.publish`/`Client.request`/`Connection.close` and public
  `Service.start` against one real loopback `nats-server` 2.15.3, audited through
  its parsed trace with a marker `PUB` per worker naming that worker's
  connection. The `SpinGate` entry cell and release mutex are fixture controls
  the driver resolves; they are not the action boundary.
- **Given:** markers `wc6.r.marker`, `wc6.s.marker`, `wc6.c.marker` bind the
  three accepted worker connections; the blocking handler body announces entry
  through `SpinGate.entered` and busy-waits synchronously on the release mutex
  without sleeping or yielding; the sibling handler answers immediately and
  records its answer; every request C issues is traced as a `PUB` row on C's
  marker connection; `echo:false`.
- **When:** C spawns the blocking request; once `SpinGate.entered` resolves, C
  spawns the sibling request and the driver waits for the sibling request `PUB`
  on C's marker connection; while the gate is unreleased it samples the blocking
  and sibling requests, the sibling handler record and the sibling reply field,
  then issues and awaits the companion control request, samples the blocking
  request and accepted count, releases the gate, and awaits both requests.
- **Then:** accepted connections are three (R, S, C marker connections, no
  responder episode); both blocking and sibling `SUB` rows are on R's
  connection, and the blocking and sibling request `PUB` rows are on C's marker
  connection; while the gate is held the blocking and sibling requests are
  pending, the sibling handler has recorded nothing and no publication appears
  on the sibling reply; after release both settle `.ok` with their own exact
  bytes, the sibling handler recorded exactly that answer, and the final trace
  has the sibling answer on R's connection at the sibling request's parsed reply
  field (`worker-local-sibling-blocked-during-block`). The blocking handler
  entered (`SpinGate.entered`) before the sibling request, and the control
  request `PUB` row is on C's marker connection; while the gate remains
  unreleased the control request settles `.ok` with its exact own bytes, S's
  handler ran once and the control answer is on S's connection distinct from R
  and C; the blocking request is still pending; after release it completes with
  its own exact bytes on R's connection while accepted connections remain three
  (`cross-worker-progress-during-block`).
- **Why:** a synchronously blocking handler occupies its own worker connection,
  so its same-worker sibling stays unanswered while another worker's connection
  continues serving.
- **Reachability:** `red`. **Base observation:** the base route ran handler
  bodies in the responder's handler pool off the owner lane, so the blocking
  handler was offloaded and the sibling answered while the gate was held; the
  base also accepted five connections (R and S clients plus two responder
  episodes), with subscriptions and answers on episode connections not the
  worker marker connections.
