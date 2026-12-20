import Std.Sync.Mutex
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Sync
import Nats.Msg
import Nats.Headers.Builder
import NatsTransport.LeanIn.Connection
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Handler
import NatsTransport.LeanIn.Dispatch
import NatsTransport.S3Gate

/-!
# The service responder on the worker connection

`Nats.Transport.LeanIn.Service.start` serves the core's responder model over a
`Service` handle's worker connection. `Connection.service` creates a short-lived
worker-bound `Service` handle over an open `Connection`; the handle owns an
internal `Client` handle created with the service's `clientDefaults` and
exposes it through `Service.client` and `Responder.client`. The five routes
(`start`, `startMachine`, `startQueueGroup`, `startMachineQueueGroup`,
`startWildcard`) take the `Service` handle and register durable handler
subscriptions on that connection using the service's `subscriptionOptions` and
`queueGroup` defaults; no route dials a connection, starts an executor or
carrier loop, or creates a handler pool. Plain `tcp` and direct `tls` routes are
served on the worker's own established carrier; `ws` and `wss` remain refused
with the typed `ConnectionError.unsupportedScheme` until a later service carrier
milestone.

Every admission and every answer is the core's own transition —
`Nats.Service.Session.step` for a request and
`Nats.Service.Session.completeWith` (or the wildcard session's own completion)
for the accepted entry's typed `Answer` — so this module adds no second service
model.

**One worker, no service mutex.** The connection's worker is the responder's
sole owner lane. The route state, request id counter and live accepted ids are
read or advanced only on that worker: each registration's delivery callback runs
on the connection's worker, its admitted entries are recorded there, and each
entry's ordered publication batch and completion transition run through the
engine's connection-ordered batch path on the same worker. The callback runs as
a non-blocking task child of the worker, so a machine handler's awaited
continuation stays on its own worker; a synchronously blocking handler body
occupies that worker and its same-worker siblings while another worker's
connection keeps serving. No per-responder executor, carrier loop, external
worker home or handler pool exists.

**Admission.** Each route subject becomes an engine durable handler
registration on the service handle's worker connection; the registration's
mailbox
hands one message at a time to the route's admission callback, which applies
the route's admission transition on the worker and records each accepted entry
as live and outstanding. A request the core session refuses schedules no entry
and is dropped without a response. A replyless wildcard request is an accepted
notification whose completion has no reply publication.

**Completion.** Each accepted entry's handler computation returns an ordered
batch: the handler-issued queued publications in append order, then the route's
completion transition (`Session.completeWith` for the exact routes) whose
answer publications follow, or its handler fault. The connection's engine runs
one batch at a time: it encodes and writes each queued publication in order on
the same connection, awaits each write, then applies the completion transition
and writes the answer publications afterwards. The peer therefore sees queued
messages before the answer, from one ordered list. A refused or failed
publication stops the tail immediately: the entry is retired without an answer
(or settled after the completion transition when the answer write fails) and
one publication fault is reported, while the connection and other
subscriptions keep serving. Handler publications are never written by a second
writer.

**Handler routes.** `start` and `startQueueGroup` run an `IO` handler through
the publisher-aware core action: `respondWithPublish` runs with a publisher that
appends to a per-invocation FIFO, and those queued messages are written before
the entry is completed. Each queued publication carries the service handle's
client defaults: its subject is prefixed when a nonempty `subjectPrefix` is set
and its header block is the handle's default headers merged with no call
headers by exact byte key (empty and statusless defaults yield no header block).
Answer publications keep their core-session answer block and are not prefixed.
`startMachine` builds the core service from the bound
`Handler.machineHandler` bundles and serves it through the same registration
path: the machine's `Completion` at `handler.contract` is rewritten along the
real `handler_eq` equality before the shared completion transition, and the
core `respond` is not called on that route. `startWildcard` serves the wildcard
service's matching handlers; its completion transition is the wildcard
session's own `step` using the accepted `Pending`.

**Faults and drain.** A handler that raises and a response or queued
publication the connection refuses are reported on the responder's fault queue,
read with `Responder.nextFault`; a handler fault retires its entry once and
reports one fault, while the subscription stays registered and the connection
keeps serving. A route drain stops admission in the route state and waits
asynchronously for the accepted entries' handler, publication and completion
units and for the fault fence while the connection stays open and subscribed, so
a caller may flush and close the client afterwards; a request arriving after
the drain is refused by the draining phase and produces no answer. A service
drain closes each route's fault queue after its fence has settled, so a parked
`Responder.nextFault` observes the queue end, while already reported faults
remain readable before it.

**Service lifecycle and abrupt ends.** `Service` owns the routes it starts and
their durable registrations. `Service.drain` (owning worker only) seals new
starts and route admission, waits every accepted entry's handler, publication
and completion units and the fault fence, closes each route's fault queue,
withdraws the registrations and closes its internal `Client` handle;
`Service.close` abruptly retires live accepted entries, settles their
outstanding units, closes the fault queues after the fault fence, withdraws the
registrations and closes its internal `Client` handle. Both leave the
`Connection` serving, refuse an unbound, foreign-worker or closed handle with
the typed error before changing state, and a repeated owning-lane
`Service.close` succeeds. `Responder.client` returns the service's internal
`Client` handle.

The responder's registrations and publications live on the service's worker
connection, so an abrupt connection close still ends them: the connection's
terminal hook retires every live accepted entry and settles its outstanding
unit, the fault queue closes once the fault fence settles, and a later
`Responder.drain` returns without waiting for a held handler. A handler that
finishes after the connection ended finds its entry no longer live and writes
no answer.

The no-group routes, `start`, `startMachine`, and `startWildcard`, use the
service's `queueGroup` default when it is set; the grouped routes use their
explicit queue-group argument. The internal client handle is never used to
close or drain the connection.
-/

namespace Nats.Transport.LeanIn

open Nats
open Nats.Transport.LeanIn.WorkerEngine

namespace Service

/-- The defaults a service handle applies to its routes and handler-side
outbound operations.

Defaults are immutable per handle; two service handles over one connection keep
independent defaults and independent route and close state. -/
structure Config where
  /-- The client defaults of the service handle's internal client handle. -/
  clientDefaults : Client.Config := {}
  /-- The subscription options used when a route registers its durable
  handlers. A route start overrides the internal client handle's default
  subscription options with this value. -/
  subscriptionOptions : Nats.Options := {}
  /-- The queue group the no-group routes use when it is present; the grouped
  routes use their explicit queue-group argument instead. -/
  queueGroup : Option String := none

end Service

/-- One route started through a service handle: its admission seal, accepted
work wait, abrupt retirement actions and durable registrations. -/
private structure TrackedRoute where
  /-- Stop admitting requests in the route's state. -/
  sealAdmission : IO Unit
  /-- Retire every live accepted entry and settle its outstanding unit. -/
  retireLive : IO Unit
  /-- Wait for accepted entries' work and the route's fault fence. -/
  wait : LeanIn.Task.EAsync ConnectionError Unit
  /-- Close the route's fault queue after its fence has settled. -/
  closeFaults : IO Unit
  /-- The route's durable handler registrations. -/
  registrations : List (String × HandlerRegistration)

private structure ServiceState where
  closed : Bool := false
  routes : List TrackedRoute := []

private structure ServiceImpl where
  connection : Connection
  config : Service.Config
  client : Client
  state : Std.Mutex ServiceState

private structure ServiceSpec where
  ty : Type
  ofImpl : ServiceImpl → ty
  toImpl : ty → ServiceImpl

private def serviceSpecImpl : ServiceSpec where
  ty := ServiceImpl
  ofImpl := id
  toImpl := id

private opaque serviceSpec : ServiceSpec := serviceSpecImpl

/-- A service handle: a cheap, short-lived, worker-bound handle over a
connection that owns its route registrations and an internal client handle
carrying the handle's client defaults. Construction is sealed: only
`Connection.service` makes a value of this type. -/
def Service : Type := (serviceSpec).ty

namespace Service

private def liftIO {ε : Type} {α : Type} (act : IO α) :
    LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

private def wrap (connection : Connection) (config : Config) (client : Client)
    (state : Std.Mutex ServiceState) : Service :=
  (serviceSpec).ofImpl { connection, config, client, state }

private def impl (service : Service) : ServiceImpl :=
  (serviceSpec).toImpl service

private def connectionOf (service : Service) : Connection :=
  (impl service).connection

private def clientOf (service : Service) : Client :=
  (impl service).client

private def stateOf (service : Service) : Std.Mutex ServiceState :=
  (impl service).state

/-- The configuration this service handle was built from, read-only. -/
def config (service : Service) : Config :=
  (impl service).config

/-- The client handle this service handle owns; its defaults apply to the
service's handler-side outbound operations. -/
def client (service : Service) : Client :=
  clientOf service

/-- Verify the calling worker lane against the service's connection and refuse
a closed service handle. -/
private def ensureOpen (service : Service) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  Nats.Transport.LeanIn.Connection.verifyWorker (connectionOf service)
  let closed ← liftIO (stateOf service |>.atomically do
    let st ← get
    return st.closed)
  if closed then throw .handleClosed else pure ()

/-! ## Publications and handler results -/

/-- One wire publication a transition emitted: the subject, the optional header
block and the payload bytes. -/
private structure Publication where
  /-- The subject the response is published to. -/
  subject : String
  /-- The response's header block, when it carries one. -/
  headers : Option Nats.Headers.HeaderBlock
  /-- The response's payload bytes. -/
  bytes : Nats.Wire.Bytes

/-- One message a handler queued while it ran: the subject to publish on and the
payload bytes, retained rather than copied. -/
private structure QueuedPublish where
  subject : String
  payload : Nats.Wire.Bytes

/-- The wire publication for one handler-queued message with no configured
defaults: no headers and the message's subject unchanged. -/
private def defaultQueuedPublication (message : QueuedPublish) : HandlerPublication :=
  { subject := message.subject, headers := none, payload := message.payload }

/-- Apply a nonempty subject prefix to an application subject, matching the
client handle's subject-prefix rule. -/
private def prefixSubject (prefix? : Option String) (subject : String) : String :=
  match prefix? with
  | some p =>
    if p.isEmpty then subject else p ++ "." ++ subject
  | none => subject

/-- The wire publication for one handler-queued message under a client handle's
defaults: the subject is prefixed when configured and the default header block
is merged with no call headers by exact byte key. -/
private def configuredQueuedPublication (config : Client.Config)
    (message : QueuedPublish) : HandlerPublication :=
  { subject := prefixSubject config.subjectPrefix message.subject
    headers := Nats.Headers.mergeHeaders (some config.defaultHeaders)
      (none : Option Nats.Headers.HeaderBlock)
    payload := message.payload }

/-- One handler invocation's queued publications, newest first.

The publisher a handler receives appends under the queue's lock and returns;
the publication path drains the queue once, in append order, after the handler
has returned its answer. -/
private structure PublishQueue where
  queued : Std.Mutex (List QueuedPublish)

namespace PublishQueue

private def new : IO PublishQueue :=
  return { queued := ← Std.Mutex.new ([] : List QueuedPublish) }

private def append (queue : PublishQueue) (subject : String)
    (payload : Nats.Wire.Bytes) : IO Unit :=
  queue.queued.atomically do
    let entries ← get
    set ({ subject := subject, payload := payload } :: entries)

private def drain (queue : PublishQueue) : IO (List QueuedPublish) :=
  queue.queued.atomically do
    let entries ← get
    set ([] : List QueuedPublish)
    return entries.reverse

end PublishQueue

/-- One handler's result on the publisher-aware route: the exact accepted
`Pending`, the typed `Answer` computed for it, and the messages the handler
queued while it ran. -/
private structure PublishingReply where
  pending : Nats.Service.Pending
  answer : Nats.Service.Answer pending.handler.contract pending.payload
  queued : PublishQueue

/-- A fault in words. -/
private def handlerFaultText (error : IO.Error) : String :=
  s!"the service handler failed: {error}"

private def publishFaultText (error : ConnectionError) : String :=
  s!"the service publication failed: {error.message}"

/-! ## The fault queue -/

/-- One parked fault reader: the computation's cancellation token, the context
its retry is delivered under, and the retry itself. -/
private structure FaultWaiter where
  token : LeanIn.Task.Cancel
  ctx : LeanIn.Task.Ctx
  retry : LeanIn.Task.Ctx → IO Unit

private inductive FaultRead
  | fault (text : String)
  | ended
  | parked

private structure FaultState where
  front : List String := []
  back : List String := []
  closed : Bool := false
  waiters : List FaultWaiter := []

private structure FaultQueue where
  state : Std.Mutex FaultState
  push : LeanIn.Task.Item → BaseIO Unit

namespace FaultQueue

private def new (push : LeanIn.Task.Item → BaseIO Unit) : IO FaultQueue :=
  return { state := ← Std.Mutex.new ({} : FaultState), push }

private def liveWaiters {m : Type → Type} [Monad m] [MonadLiftT BaseIO m]
    (waiters : List FaultWaiter) : m (List FaultWaiter) :=
  waiters.filterM fun waiter => do
    let gone ← liftM (waiter.token.isSet : BaseIO Bool)
    return !gone

private def wake (queue : FaultQueue) (waiters : List FaultWaiter) : IO Unit :=
  for waiter in waiters do
    queue.push (LeanIn.Task.Item.ofDeferred waiter.ctx waiter.retry)

private def report (queue : FaultQueue) (text : String) : IO Unit := do
  let waiters ← queue.state.atomically do
    let st ← get
    if st.closed then
      return []
    else
      let live ← liveWaiters st.waiters
      set { st with back := text :: st.back, waiters := [] }
      return live
  wake queue waiters

private def close (queue : FaultQueue) : IO Unit := do
  let waiters ← queue.state.atomically do
    let st ← get
    if st.closed then
      return []
    else
      let live ← liveWaiters st.waiters
      set { st with closed := true, waiters := [] }
      return live
  wake queue waiters

end FaultQueue

private def takeOrPark (queue : FaultQueue) (ctx : LeanIn.Task.Ctx)
    (retry : LeanIn.Task.Ctx → IO Unit) : IO FaultRead := do
  let found ← queue.state.atomically do
    let st ← get
    match st.front with
    | text :: rest =>
      set { st with front := rest }
      return some (FaultRead.fault text)
    | [] =>
      match st.back.reverse with
      | text :: rest =>
        set { st with front := rest, back := [] }
        return some (FaultRead.fault text)
      | [] =>
        if st.closed then
          set st
          return some FaultRead.ended
        else
          let waiter : FaultWaiter := { token := ctx.cancel, ctx, retry }
          set { st with waiters := waiter :: st.waiters }
          return none
  match found with
  | some read => pure read
  | none => pure .parked

private partial def awaitFaultStep (queue : FaultQueue)
    (k : Option String → LeanIn.Task.Ctx → IO Unit) (ctx : LeanIn.Task.Ctx) :
    IO Unit := do
  match ← takeOrPark queue ctx (fun ctx' => awaitFaultStep queue k ctx') with
  | .fault text => k (some text) ctx
  | .ended => k none ctx
  | .parked => pure ()

private def awaitFault (queue : FaultQueue) :
    LeanIn.Task.Async (Option String) :=
  ⟨awaitFaultStep queue⟩

/-! ## The bounded seams (test-only)

The withdrawal seam, the admitted-to-handler seam and the publication/fault
gate are the service's own test seams, not network backpressure; each is inert
in an ordinary run. -/

private def seamValueE (name : String) :
    LeanIn.Task.EAsync ConnectionError (Option String) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.getEnv name))

private partial def awaitSeamReleaseE (clock : LeanIn.Runtime.Clock) (name : String)
    (deadlineMs : Nat) : LeanIn.Task.EAsync ConnectionError Unit := do
  let now ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO IO.monoMsNow)
  if now ≥ deadlineMs then pure ()
  else
    match ← seamValueE name with
    | some "released" => pure ()
    | _ =>
      LeanIn.Task.EAsync.ofAsync
        (LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 1))
      awaitSeamReleaseE clock name deadlineMs

private partial def awaitSeamReleaseA (clock : LeanIn.Runtime.Clock) (name : String)
    (remaining : Nat) : LeanIn.Task.Async Unit := do
  if remaining == 0 then pure ()
  else
    let value ← LeanIn.Task.Async.ofIO (IO.getEnv name)
    match value with
    | some "released" => pure ()
    | _ =>
      let _ ← LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 1)
      awaitSeamReleaseA clock name (remaining - 1)

private def holdHandoff (handoffHold : Bool) (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.Async Unit := do
  if handoffHold then
    LeanIn.Task.Async.ofIO
      (Std.Async.System.setEnvVar "NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE" "entered")
    awaitSeamReleaseA clock "NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE" 20000
  else pure ()

private def holdWithdrawal : LeanIn.Task.EAsync ConnectionError Unit := do
  match ← seamValueE "NATS_LEANIN_SERVICE_WITHDRAW_TEST_MODE" with
  | some "hold" => do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (Std.Async.System.setEnvVar "NATS_LEANIN_SERVICE_WITHDRAW_TEST_ENTERED" "entered"))
    match ← seamValueE "NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED" with
    | some "released" => pure ()
    | _ => do
      let hooks ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new)
      let now ← LeanIn.Task.EAsync.ofAsync
        (LeanIn.Task.Async.ofIO IO.monoMsNow)
      awaitSeamReleaseE (LeanIn.Runtime.Clock.live hooks)
        "NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED" (now + 6000)
  | _ => pure ()

/-- Hold one real publication attempt when the contract driver armed a gate. -/
private def holdPublication (gate? : Option NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock)
    (wakePush : LeanIn.Task.Item → BaseIO Unit) : LeanIn.Task.Async Unit := do
  match gate? with
  | none => pure ()
  | some gate => do
    LeanIn.Task.Async.ofIO
      (LeanIn.Task.Sync.Semaphore.release gate.publicationEntered wakePush)
    let _ ← LeanIn.Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 20000)
      (LeanIn.Task.Sync.Semaphore.acquire gate.publicationRelease)
    pure ()

private partial def awaitFaultGateRelease (gate : NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock) (remaining : Nat) : LeanIn.Task.Async Unit := do
  if remaining == 0 then pure ()
  else
    if ← LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.Semaphore.tryAcquire gate.faultRelease) then
      pure ()
    else do
      LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 1)
      awaitFaultGateRelease gate clock (remaining - 1)

private def faultLeave (fence : LeanIn.Task.Sync.WaitGroup) : IO Unit :=
  LeanIn.Task.Sync.WaitGroup.done fence

private def faultWaitE (fence : LeanIn.Task.Sync.WaitGroup) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait fence)

/-! ## Small async helpers -/

/-- Re-expose an `EAsync` computation's failure as its `Except` value. -/
private def captureE {ε α : Type} (a : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.Async (Except ε α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k r ctx') ctx⟩

/-- Re-expose a client computation's failure as its `Except` value inside the
route's own error channel, so a scan can inspect the failure without losing the
route's error type. -/
private def captureClientE {α : Type} (a : LeanIn.Task.EAsync ConnectionError α) :
    LeanIn.Task.EAsync ConnectionError (Except ConnectionError α) :=
  LeanIn.Task.EAsync.ofAsync (captureE a)

private def awaitJoin {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-! ## Route state and transitions -/

/-- The worker-local service state: the core session state and the next request
id. Only the connection's worker reads or advances it. -/
private structure RouteState (σ : Type) where
  state : σ
  nextId : Nat := 0

/-- Everything a route supplies to the shared serving loop: its admission and
completion transitions, its handler execution, and the grammar its subscription
subjects must satisfy. -/
private structure RouteSpec (σ Req Res : Type) where
  /-- The initial owner state. -/
  initial : RouteState σ
  /-- Admit one delivered message given the registered patterns, the pattern
  the receiving subscription was registered with, and the message. -/
  admit : List String → RouteState σ → String → Nats.Msg → RouteState σ × List Req
  /-- Apply one accepted entry's completion: the next state and wire
  publications, in order. -/
  complete : RouteState σ → Res → RouteState σ × List Publication
  /-- Retire one pending id without an answer. -/
  retire : RouteState σ → Nat → RouteState σ
  /-- Stop admitting requests. -/
  drain : RouteState σ → RouteState σ
  /-- The pending id a request's entry carries. -/
  idOf : Req → Nat
  /-- The pending id a result answers. -/
  idOfRes : Res → Nat
  /-- Whether a subject may be subscribed on this route. -/
  subjectValid : String → Bool
  /-- Run one accepted request's handler body on the connection's worker. -/
  runHandler : (LeanIn.Task.Item → BaseIO Unit) → Req → LeanIn.Task.Async (Except IO.Error Res)
  /-- Drain the handler's queued publications, in append order. -/
  takeQueued : Res → LeanIn.Task.Async (List QueuedPublish)
  /-- Map one queued handler publication to its wire publication, applying the
  route's publication defaults. -/
  queuedPublication : QueuedPublish → HandlerPublication

/-- One inbound message as the core `Request`, with the model advanced by one id. -/
private def requestFor (current : RouteState Nats.Service.State) (message : Nats.Msg)
    (subject : String) : Nats.Service.Request :=
  { id := current.nextId
    subject
    reply := message.reply.bind (fun view => Nats.Wire.viewText? view)
    payload := message.payload.toByteArray
    headers := message.headers }

/-- Keep a transition's state under the responder's bounded-history rule. -/
private def keepState (current : RouteState Nats.Service.State)
    (next : Nats.Service.State) : RouteState Nats.Service.State :=
  { current with
      state :=
        if next.pending.isEmpty &&
            current.state.phase = Nats.Service.Session.Phase.open then
          {}
        else next }

private def keepWildcardState (current : RouteState Nats.Service.Wildcard.State)
    (next : Nats.Service.Wildcard.State) : RouteState Nats.Service.Wildcard.State :=
  { current with
      state :=
        if next.pending.isEmpty &&
            current.state.phase = Nats.Service.Wildcard.Session.Phase.open then
          {}
        else next }

private def exactRetire (service : Nats.Service.Service)
    (current : RouteState Nats.Service.State) (id : Nat) :
    RouteState Nats.Service.State :=
  let released := Nats.Service.Session.step service current.state (.complete id none)
  keepState current released.state

private def exactAdmit (service : Nats.Service.Service) :
    List String → RouteState Nats.Service.State → String → Nats.Msg →
      RouteState Nats.Service.State × List Nats.Service.Pending :=
  fun _ current _ message =>
    match Nats.Wire.viewText? message.subject with
    | none => (current, [])
    | some subject =>
      let request := requestFor current message subject
      let advanced : RouteState Nats.Service.State :=
        { current with nextId := current.nextId + 1 }
      let outcome := Nats.Service.Session.step service current.state (.request request)
      let next : RouteState Nats.Service.State :=
        { advanced with state := outcome.state }
      match outcome.scheduled with
      | none => (next, [])
      | some pending => (next, [pending])

private def exactComplete (service : Nats.Service.Service) :
    RouteState Nats.Service.State → Reply →
      RouteState Nats.Service.State × List Publication :=
  fun current reply =>
    let completed :=
      Nats.Service.Session.completeWith service current.state reply.pending reply.answer
    (keepState current completed.state, completed.effects.filterMap fun effect =>
      match effect with
      | .publish _ subject headers bytes => some { subject, headers, bytes }
      | .closed => none)

private def exactIoRoute (service : Nats.Service.Service)
    (clientConfig : Client.Config) :
    RouteSpec Nats.Service.State Nats.Service.Pending PublishingReply where
  initial := { state := {} }
  admit := exactAdmit service
  complete := fun current reply =>
    exactComplete service current { pending := reply.pending, answer := reply.answer }
  retire := exactRetire service
  drain := fun current =>
    { current with
        state := (Nats.Service.Session.step service current.state .drain).state }
  idOf := fun pending => pending.id
  idOfRes := fun reply => reply.pending.id
  subjectValid := Nats.isPublishSubject
  runHandler := fun _ pending => do
    let queued ← LeanIn.Task.Async.ofIO PublishQueue.new
    let result : Except IO.Error (Nats.Service.Answer pending.handler.contract pending.payload) ←
      LeanIn.Task.Async.ofIO
        (try
          let answer ← pending.handler.respondWithPublish
            (fun subject payload => queued.append subject payload)
            pending.payload pending.headers pending.accepted
          pure (.ok answer : Except IO.Error
            (Nats.Service.Answer pending.handler.contract pending.payload))
        catch error =>
          pure (.error error : Except IO.Error
            (Nats.Service.Answer pending.handler.contract pending.payload)))
    match result with
    | .ok answer =>
      pure (.ok { pending := pending, answer := answer, queued := queued })
    | .error error => pure (.error error)
  takeQueued := fun reply => LeanIn.Task.Async.ofIO reply.queued.drain
  queuedPublication := configuredQueuedPublication clientConfig

/-! ## The exact machine route -/

private def lookupBundle {Env : Type} (bundles : List (MachineHandler Env))
    (subject : String) : Option (MachineHandler Env) :=
  match bundles with
  | [] => none
  | bundle :: rest =>
    if bundle.handler.subject = subject then some bundle else lookupBundle rest subject

private theorem lookupBundle_subject {Env : Type} (bundles : List (MachineHandler Env))
    (subject : String) (bundle : MachineHandler Env)
    (h : lookupBundle bundles subject = some bundle) : bundle.handler.subject = subject := by
  induction bundles with
  | nil => simp [lookupBundle] at h
  | cons head rest ih =>
    simp only [lookupBundle] at h
    split at h
    · rename_i hhead
      simp only [Option.some.injEq] at h
      subst h
      exact hhead
    · exact ih h

private def machineService {Env : Type} (bundles : List (MachineHandler Env)) :
    Nats.Service.Service where
  handlerFor := fun subject => (lookupBundle bundles subject).map (·.handler)
  handlerFor_is_keyed := by
    intro subject handler hfound
    cases hlookup : lookupBundle bundles subject with
    | none => simp [hlookup] at hfound
    | some bundle =>
      simp [hlookup] at hfound
      rw [← hfound]
      exact lookupBundle_subject bundles subject bundle hlookup

private def machineAdmit {Env : Type} (bundles : List (MachineHandler Env)) :
    List String → RouteState Nats.Service.State → String → Nats.Msg →
      RouteState Nats.Service.State × List (MachineRequest Env) :=
  fun _ current _ message =>
    match Nats.Wire.viewText? message.subject with
    | none => (current, [])
    | some subject =>
      let request := requestFor current message subject
      let advanced : RouteState Nats.Service.State :=
        { current with nextId := current.nextId + 1 }
      match hlookup : lookupBundle bundles subject with
      | none => (advanced, [])
      | some bundle =>
        match hreply : request.reply with
        | none => (advanced, [])
        | some reply =>
          if hphase : current.state.phase = Nats.Service.Session.Phase.open then
            if hseen : request.id ∈ current.state.seenIds then
              (advanced, [])
            else
              if haccepted : bundle.handler.contract.accepts request.payload = true then
                let outcome :=
                  Nats.Service.Session.step (machineService bundles) current.state
                    (.request request)
                let next := { advanced with state := outcome.state }
                match hstep : outcome.scheduled with
                | none => (next, [])
                | some pending =>
                  have hsubject : request.subject = subject := rfl
                  have hlookupHandler :
                      (machineService bundles).handlerFor request.subject =
                        some bundle.handler := by
                    simp [machineService, hsubject, hlookup]
                  have hscheduleAll :=
                    Nats.Service.Session.request_adds_one_pending (machineService bundles)
                      current.state request bundle.handler reply hphase hseen
                      hlookupHandler hreply haccepted
                  have hschedule :
                      outcome.scheduled =
                        some { id := request.id
                               reply := reply
                               payload := request.payload
                               headers := request.headers
                               handler := bundle.handler
                               accepted := haccepted } :=
                    hscheduleAll.2.1
                  have hpending :
                      pending =
                        { id := request.id
                          reply := reply
                          payload := request.payload
                          headers := request.headers
                          handler := bundle.handler
                          accepted := haccepted } :=
                    (Option.some.inj (hschedule.symm.trans hstep)).symm
                  have hhandler : pending.handler = bundle.handler := by
                    rw [hpending]
                  (next,
                    [{ pending := pending
                       bundle := bundle
                       handler_eq := hhandler }])
              else
                (advanced, [])
          else
            (advanced, [])

private def machineRunHandler {Env : Type} (env : Env) :
    (LeanIn.Task.Item → BaseIO Unit) → MachineRequest Env →
      LeanIn.Task.Async (Except IO.Error Reply) :=
  fun push request => do
    let cell ← LeanIn.Task.Async.ofIO
      (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except IO.Error Reply)))
    let deliver (result : Except IO.Error Reply) : IO Unit := do
      let _ ← LeanIn.Task.Join.resolveFirst? cell push result
      pure ()
    let completion : LeanIn.Async.Completion Reply :=
      { done := fun reply => deliver (.ok reply)
        fail := fun error => deliver (.error error) }
    LeanIn.Task.Async.ofIO
      (try machineHandler env request push completion
       catch error => deliver (.error error))
    awaitJoin cell

private def exactMachineRoute {Env : Type} (env : Env)
    (bundles : List (MachineHandler Env)) :
    RouteSpec Nats.Service.State (MachineRequest Env) Reply where
  initial := { state := {} }
  admit := machineAdmit bundles
  complete := fun current reply => exactComplete (machineService bundles) current reply
  retire := exactRetire (machineService bundles)
  drain := fun current =>
    { current with
        state := (Nats.Service.Session.step (machineService bundles) current.state .drain).state }
  idOf := fun request => request.pending.id
  idOfRes := fun reply => reply.pending.id
  subjectValid := Nats.isPublishSubject
  runHandler := machineRunHandler env
  takeQueued := fun _ => pure []
  queuedPublication := defaultQueuedPublication

/-! ## The wildcard route -/

private theorem wildcard_mem_handlers_of_handlersFor
    (service : Nats.Service.Wildcard.Service) (subject : String)
    (handler : Nats.Service.Wildcard.Handler)
    (h : handler ∈ service.handlersFor subject) : handler ∈ service.handlers := by
  unfold Nats.Service.Wildcard.Service.handlersFor at h
  exact (List.mem_filter.mp h).1

private def matchingHandlers (service : Nats.Service.Wildcard.Service)
    (subject : String) :
    List { handler : Nats.Service.Wildcard.Handler //
      handler ∈ service.handlers ∧
        Nats.subjectMatches handler.subject subject } :=
  (service.handlersFor subject).attach.map fun entry =>
    ⟨entry.1, wildcard_mem_handlers_of_handlersFor service subject entry.1 entry.2,
      Nats.Service.Wildcard.Service.handlersFor_sound service subject entry.1 entry.2⟩

private partial def wildcardAdmitFold
    (service : Nats.Service.Wildcard.Service) (subject : String)
    (reply : Option String) (payload : Nats.Wire.Bytes)
    (headers : Option Nats.Headers.HeaderBlock)
    (handlers : List { handler : Nats.Service.Wildcard.Handler //
      handler ∈ service.handlers ∧
        Nats.subjectMatches handler.subject subject })
    (nextId : Nat) (state : Nats.Service.Wildcard.State)
    (admitted : List Nats.Service.Wildcard.Pending) :
    Nat × Nats.Service.Wildcard.State × List Nats.Service.Wildcard.Pending :=
  match handlers with
  | [] => (nextId, state, admitted.reverse)
  | ⟨handler, hproperties⟩ :: rest =>
    let hmember : handler ∈ service.handlers := hproperties.1
    let hmatch : Nats.subjectMatches handler.subject subject := hproperties.2
    let request : Nats.Service.Wildcard.Request :=
      { id := nextId, subject, reply, payload, headers }
    match hphase : state.phase with
    | .open =>
      if hseen : request.id ∈ state.seenIds then
        wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
          state admitted
      else if hpolicy :
          Nats.Service.Wildcard.ReplyPolicy.permits handler.replyPolicy reply = true then
        if haccepted : handler.contract.accepts subject payload = true then
          let outcome :=
            Nats.Service.Wildcard.Session.step service state
              (.request request handler hmember)
          let pending : Nats.Service.Wildcard.Pending :=
            { id := request.id
              subject := request.subject
              reply := request.reply
              payload := request.payload
              headers := request.headers
              handler
              subject_matches := hmatch
              reply_policy_accepted := hpolicy
              accepted := haccepted }
          have _stored : outcome.state.pending = state.pending ++ [pending] :=
            (Nats.Service.Wildcard.Session.request_adds_one_pending service state
              request handler hphase hseen hmember hmatch hpolicy haccepted).1
          wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
            outcome.state (pending :: admitted)
        else
          wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
            state admitted
      else
        wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
          state admitted
    | .draining =>
      wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
        state admitted
    | .closed =>
      wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
        state admitted

section

local instance (pattern subject : String) : Decidable (Nats.subjectMatches pattern subject) := by
  unfold Nats.subjectMatches
  infer_instance

private def owningPattern (patterns : List String) (subject : String) : Option String :=
  patterns.find? fun pattern => decide (Nats.subjectMatches pattern subject)

end

private def wildcardAdmit (service : Nats.Service.Wildcard.Service) :
    List String → RouteState Nats.Service.Wildcard.State → String → Nats.Msg →
      RouteState Nats.Service.Wildcard.State × List Nats.Service.Wildcard.Pending :=
  fun patterns current registration message =>
    match Nats.Wire.viewText? message.subject with
    | none => (current, [])
    | some subject =>
      if owningPattern patterns subject != some registration then (current, [])
      else
        let reply := message.reply.bind (fun view => Nats.Wire.viewText? view)
        let payload := message.payload.toByteArray
        let headers := message.headers
        let handlers := matchingHandlers service subject
        if handlers.isEmpty then (current, [])
        else
          let (nextId, state, admitted) :=
            wildcardAdmitFold service subject reply payload headers handlers
              current.nextId current.state []
          ({ state := state, nextId := nextId }, admitted)

private def wildcardRetire (service : Nats.Service.Wildcard.Service)
    (current : RouteState Nats.Service.Wildcard.State) (id : Nat) :
    RouteState Nats.Service.Wildcard.State :=
  let released := Nats.Service.Wildcard.Session.step service current.state (.complete id)
  keepWildcardState current released.state

/-- The wildcard completion transition. A replyless wildcard request is an
accepted notification: the core emits `.handled` with no `.publish`, so no
answer publication is produced. -/
private def wildcardComplete (service : Nats.Service.Wildcard.Service) :
    RouteState Nats.Service.Wildcard.State → Nats.Service.Wildcard.Pending →
      RouteState Nats.Service.Wildcard.State × List Publication :=
  fun current pending =>
    let completed :=
      Nats.Service.Wildcard.Session.step service current.state (.complete pending.id)
    (keepWildcardState current completed.state, completed.effects.filterMap fun effect =>
      match effect with
      | .publish _ subject headers bytes => some { subject, headers, bytes }
      | .handled _ _ => none
      | .closed => none)

private def wildcardRoute (service : Nats.Service.Wildcard.Service) :
    RouteSpec Nats.Service.Wildcard.State Nats.Service.Wildcard.Pending
      Nats.Service.Wildcard.Pending where
  initial := { state := {} }
  admit := wildcardAdmit service
  complete := wildcardComplete service
  retire := wildcardRetire service
  drain := fun current =>
    { current with
        state := (Nats.Service.Wildcard.Session.step service current.state .drain).state }
  idOf := fun pending => pending.id
  idOfRes := fun pending => pending.id
  subjectValid := Nats.isSubscribeSubject
  runHandler := fun _ pending => pure (.ok pending)
  takeQueued := fun _ => pure []
  queuedPublication := defaultQueuedPublication

/-! ## Owner-side actions and handler execution -/

/-- The owner-lane completion transition: it runs only after every queued
handler publication has been written, applies the route's completion (which is
`Nats.Service.Session.completeWith` on the exact routes), and returns the
answer publications for the same owner batch to write. `none` means the entry
was already retired by cancellation. -/
private def completeOwner {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (id : Nat) (res : Res) :
    IO (Option (List Publication)) := do
  let live ← liveRef.get
  if live.contains id then
    let current ← stateRef.get
    let (next, publications) := spec.complete current res
    stateRef.set next
    pure (some publications)
  else pure none

/-- Retire one accepted entry without an answer in the owner lane, settling its
outstanding unit exactly once. Returns whether this call claimed the entry. -/
private def retireOwner {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding : LeanIn.Task.Sync.WaitGroup) (id : Nat) : IO Bool := do
  let live ← liveRef.get
  if live.contains id then
    let current ← stateRef.get
    stateRef.set (spec.retire current id)
    liveRef.set (live.filter (fun other => other != id))
    LeanIn.Task.Sync.WaitGroup.done outstanding
    pure true
  else pure false

/-- Settle one accepted entry after its answer publication path, removing it
from the live set and releasing its outstanding unit. Returns whether this call
claimed the entry. -/
private def settleOwner (liveRef : IO.Ref (List Nat))
    (outstanding : LeanIn.Task.Sync.WaitGroup) (id : Nat) : IO Bool := do
  let live ← liveRef.get
  if live.contains id then
    liveRef.set (live.filter (fun other => other != id))
    LeanIn.Task.Sync.WaitGroup.done outstanding
    pure true
  else pure false

/-- Report one fault from the batch path without blocking the connection's
worker: the gate-armed form spawns the reporting callback and its held fence as
a non-blocking child task on the same worker, and the ordinary form queues the
fault and releases the fence in place. -/
private def reportFaultOwner (faults : FaultQueue) (text : String)
    (fence : LeanIn.Task.Sync.WaitGroup) (gate? : Option NatsTransport.Gate)
    (wakePush : LeanIn.Task.Item → BaseIO Unit) (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.Async Unit := do
  match gate? with
  | some gate =>
      let _ ← LeanIn.Task.Async.spawn (do
        LeanIn.Task.Async.ofIO (FaultQueue.report faults text)
        LeanIn.Task.Async.ofIO
          (LeanIn.Task.Sync.Semaphore.release gate.faultEntered wakePush)
        awaitFaultGateRelease gate clock 20000
        LeanIn.Task.Async.ofIO (faultLeave fence))
      pure ()
  | none =>
      LeanIn.Task.Async.ofIO (FaultQueue.report faults text)
      LeanIn.Task.Async.ofIO (faultLeave fence)

/-- The one batch failure path for an accepted entry. The outstanding fence is
entered before the entry's outstanding unit is released, so a drain cannot pass
the handler/publication unit while the fault callback is still held.
`completed` selects the completion-failure settlement (answer write refusal
after the completion transition ran) versus retirement before an answer. -/
private def failOwner {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (gate? : Option NatsTransport.Gate)
    (wakePush : LeanIn.Task.Item → BaseIO Unit) (clock : LeanIn.Runtime.Clock)
    (completed : Bool) (id : Nat) (text : String) : LeanIn.Task.Async Unit := do
  let live ← LeanIn.Task.Async.ofIO liveRef.get
  if live.contains id then
    LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.add fence)
    let claimed ← LeanIn.Task.Async.ofIO
      (if completed then settleOwner liveRef outstanding id
       else retireOwner spec stateRef liveRef outstanding id)
    if claimed then
      reportFaultOwner faults text fence gate? wakePush clock
    else
      LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.done fence)
  else pure ()

/-- The public fault text for a batch publication failure, mapped through the
same client-error vocabulary the old publication path used. -/
private def returnFailureText : HandlerFailure → String
  | .handler text => text
  | .publicationCommand error => publishFaultText (.command error)
  | .publicationWrite error => publishFaultText (.transport error)
  | .publicationRefused error =>
      s!"the service publication failed: {(ConnectionError.fromWorkerEngine error).message}"

/-- One accepted entry's handler computation. It runs on the connection's
worker as a non-blocking task child and returns its ordered batch: queued
handler publications in append order plus the completion transition, or the
handler failure. The connection's batch path writes those publications in
order, applies the completion, writes the answer, and settles the entry; the
handler never mutates route state or writes the socket. -/
private def runHandlerTask {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (push wakePush : LeanIn.Task.Item → BaseIO Unit)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (gate? : Option NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock) (handoffHold : Bool) (req : Req) :
    LeanIn.Task.Async HandlerCompletion := do
  let id := spec.idOf req
  holdHandoff handoffHold clock
  let failAction : Bool → HandlerFailure → LeanIn.Task.Async Unit :=
    fun completed failure =>
      failOwner spec stateRef liveRef outstanding fence faults gate? wakePush clock
        completed id (returnFailureText failure)
  let beforePublication := holdPublication gate? clock wakePush
  let result ← spec.runHandler push req
  match result with
  | .error error =>
      pure (.fault (handlerFaultText error) failAction)
  | .ok res =>
      let queued ← spec.takeQueued res
      let live ← LeanIn.Task.Async.ofIO liveRef.get
      let publications :=
        if live.contains id then queued.map spec.queuedPublication else []
      let completeAction : IO (Option (List HandlerPublication)) := do
        match ← completeOwner spec stateRef liveRef id res with
        | none => pure none
        | some pubs =>
            pure (some (pubs.map fun publication =>
              ({ subject := publication.subject
                 headers := publication.headers
                 payload := publication.bytes } : HandlerPublication)))
      let commitAction : IO Unit := do
        let _ ← settleOwner liveRef outstanding id
        pure ()
      pure (.batch
        { publications := publications
          complete := completeAction
          commit := commitAction
          fail := failAction
          beforePublication := beforePublication
          publicationAllowed := do
            let live ← liveRef.get
            pure (live.contains id) })

/-! ## Subscription setup and rollback -/

/-- The subjects with repeated subscriptions removed, keeping their first order. -/
private def uniqueSubjects (subjects : List String) : List String :=
  let (kept, _) := subjects.foldl (fun (kept, seen) subject =>
    if seen.contains subject then (kept, seen)
    else (subject :: kept, subject :: seen)) ([], ([] : List String))
  kept.reverse

/-- Withdraw every registration already made, keeping the first withdrawal that
failed. Each successful withdrawal passes the route's withdrawal seam. -/
private partial def withdrawAllRegistrations (client : Client)
    (claimed : List (String × HandlerRegistration))
    (firstFailure : Option ConnectionError) :
    LeanIn.Task.EAsync ConnectionError (Option ConnectionError) := do
  match claimed with
  | [] => pure firstFailure
  | (_, registration) :: rest =>
    match ← captureClientE (Nats.Transport.LeanIn.Client.unregisterHandler client registration) with
    | .ok () => do
      holdWithdrawal
      withdrawAllRegistrations client rest firstFailure
    | .error error =>
      let kept := match firstFailure with
        | some _ => firstFailure
        | none => some error
      withdrawAllRegistrations client rest kept

/-- Register each subject as a durable handler on the client's worker
connection, withdrawing the claims already made if one is refused or the route's
grammar does not accept it. -/
private partial def subscribeAllRegistrations (client : Client)
    (subscriptionOptions : Nats.Options)
    (valid : String → Bool)
    (callbackFor : String → HandlerCallback)
    (patternOf : String → String)
    (subjects : List String) (queueGroup : Option String)
    (claimed : List (String × HandlerRegistration)) :
    LeanIn.Task.EAsync ConnectionError (List (String × HandlerRegistration)) := do
  match subjects with
  | [] => pure claimed.reverse
  | subject :: rest =>
    if valid subject then
      let pattern := patternOf subject
      match ← captureClientE
          (Nats.Transport.LeanIn.Client.registerHandler client subject
            (callbackFor pattern) queueGroup (some subscriptionOptions)) with
      | .ok registration =>
        subscribeAllRegistrations client subscriptionOptions valid callbackFor
          patternOf rest queueGroup ((pattern, registration) :: claimed)
      | .error error =>
        match ← withdrawAllRegistrations client claimed none with
        | some cleanup => throw cleanup
        | none => throw error
    else
      match ← withdrawAllRegistrations client claimed none with
      | some cleanup => throw cleanup
      | none => throw (.command (.subscribeSubject subject))

/-- Whether a registration withdrawal error only reports that the connection or
the service's internal client handle has already ended. -/
private def withdrawalEnded : ConnectionError → Bool
  | .command (.phase (.closed _)) => true
  | .transport _ => true
  | .tls _ => true
  | .peerClosed => true
  | .protocol _ => true
  | .handleClosed => true
  | _ => false

/-- Withdraw a service route's registrations, attempting every withdrawal and
keeping the first failure that is not an already-ended connection or closed
internal handle. -/
private partial def withdrawServiceRegistrations (client : Client)
    (registrations : List (String × HandlerRegistration))
    (firstFailure : Option ConnectionError) :
    LeanIn.Task.EAsync ConnectionError (Option ConnectionError) := do
  match registrations with
  | [] => pure firstFailure
  | (_, registration) :: rest =>
    match ← captureClientE
        (Nats.Transport.LeanIn.Client.unregisterHandler client registration) with
    | .ok () => withdrawServiceRegistrations client rest firstFailure
    | .error error =>
      let kept := match firstFailure with
        | some _ => firstFailure
        | none => if withdrawalEnded error then none else some error
      withdrawServiceRegistrations client rest kept

private def sealRoutes (routes : List TrackedRoute) : IO Unit :=
  for route in routes do
    route.sealAdmission

/-- Withdraw every route's durable registrations and close the service's
internal client handle, reporting the first real failure after attempting all. -/
private def finishService (service : Service) (routes : List TrackedRoute)
    (first : Option ConnectionError) : LeanIn.Task.EAsync ConnectionError Unit := do
  let client := clientOf service
  let withdrawn ← withdrawServiceRegistrations client
    (routes.flatMap fun route => route.registrations) first
  match ← captureClientE (Nats.Transport.LeanIn.Client.close client) with
  | .ok () =>
    match withdrawn with
    | some error => throw error
    | none => pure ()
  | .error error =>
    match withdrawn with
    | some earlier => throw earlier
    | none => throw error

/-- Gracefully stop this service handle: verify the lane and open state, seal
new starts and route admission, wait every trusted route's accepted work and
fault fence, close each route's fault queue, withdraw its registrations, and
close its internal client handle. The connection keeps serving. A second drain
or any start on the closed handle is refused with `handleClosed`. -/
def drain (service : Service) : LeanIn.Task.EAsync ConnectionError Unit := do
  Nats.Transport.LeanIn.Connection.verifyWorker (connectionOf service)
  let routes? ← liftIO (stateOf service |>.atomically do
    let st ← get
    if st.closed then
      return none
    else
      set { st with closed := true, routes := [] }
      return some st.routes)
  match routes? with
  | none => throw .handleClosed
  | some routes => do
    liftIO (sealRoutes routes)
    for route in routes do
      route.wait
      liftIO route.closeFaults
    finishService service routes none

/-- Abruptly close this service handle: verify the lane and open state, seal
new starts and route admission, retire live accepted entries, wait their
outstanding units and fault fence, close the fault queues, withdraw its
registrations, and close its internal client handle. The connection keeps
serving, and a repeated owning-lane close succeeds. -/
def close (service : Service) : LeanIn.Task.EAsync ConnectionError Unit := do
  Nats.Transport.LeanIn.Connection.verifyWorker (connectionOf service)
  let routes? ← liftIO (stateOf service |>.atomically do
    let st ← get
    if st.closed then
      return none
    else
      set { st with closed := true, routes := [] }
      return some st.routes)
  match routes? with
  | none => pure ()
  | some routes => do
    liftIO (sealRoutes routes)
    for route in routes do
      liftIO route.retireLive
    for route in routes do
      route.wait
      liftIO route.closeFaults
    finishService service routes none

/-! ## The responder handle -/

namespace Responder

private structure ResponderImpl where
  client : Client
  faults : FaultQueue
  drainAction : LeanIn.Task.EAsync ConnectionError Unit

private structure Spec where
  ty : Type
  ofImpl : ResponderImpl → ty
  client : ty → Client
  drain : ty → LeanIn.Task.EAsync ConnectionError Unit
  nextFault : ty → LeanIn.Task.Async (Option String)

private def specImpl : Spec where
  ty := ResponderImpl
  ofImpl := id
  client := fun responder => responder.client
  drain := fun responder => responder.drainAction
  nextFault := fun responder => awaitFault responder.faults

private opaque spec : Spec := specImpl

end Responder

/-- A running responder started by a service route. It is bound to the service
handle's worker connection; `Responder.client` returns that service handle's
internal client handle, `drain` is the graceful stop that seals admission and
waits for accepted work and its fault fence, and `nextFault` reads the fault
queue. The owning service handle's `Service.drain`/`Service.close` withdraw its
registrations, close the fault queue and close the internal client handle. -/
def Responder : Type := (Responder.spec).ty

namespace Responder

/-- The service handle's internal `Client` handle, whose `clientDefaults` apply
to the service's handler-side outbound operations. -/
def client (responder : Responder) : Client :=
  (spec).client responder

/-- Stop admitting requests and wait until every accepted handler and its
publication path have finished, then wait the fault fence. -/
def drain (responder : Responder) : LeanIn.Task.EAsync ConnectionError Unit :=
  (spec).drain responder

/-- The next fault a handler or publication path reported, or `none` once the
fault queue ends, including when the owning service handle's `Service.drain` or
`Service.close` closes the queue. -/
def nextFault (responder : Responder) : LeanIn.Task.Async (Option String) :=
  (spec).nextFault responder

end Responder

/-! ## Route delivery, cancellation, and start -/

/-- One registration's delivery callback: admit the delivered message in the
route state on the connection's worker, record every accepted entry as live and
outstanding, and run each accepted entry's handler to its completion. A message
that admits no entry returns an empty completion list. -/
private def deliverRegistration {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (patternsList : List String) (stateRef : IO.Ref (RouteState σ))
    (liveRef : IO.Ref (List Nat))
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (gate? : Option NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock) (handoffHold : Bool)
    (registration : String) (message : Nats.Msg) :
    LeanIn.Task.Async (List HandlerCompletion) := do
  let admittedRef ← LeanIn.Task.Async.ofIO (IO.mkRef ([] : List Req))
  LeanIn.Task.Async.ofIO do
    let current ← stateRef.get
    let (next, admitted) :=
          spec.admit patternsList current registration message
    stateRef.set next
    for req in admitted do
      let id := spec.idOf req
      LeanIn.Task.Sync.WaitGroup.add outstanding
      liveRef.modify (fun live => id :: live)
    admittedRef.set admitted
  let admitted ← LeanIn.Task.Async.ofIO admittedRef.get
  let push ← LeanIn.Task.Async.push
  let wakePush ← LeanIn.Task.Async.resumeShared
  let rec run : List Req → LeanIn.Task.Async (List HandlerCompletion)
    | [] => pure []
    | req :: rest => do
      let completion ← runHandlerTask spec push wakePush stateRef liveRef
        outstanding fence faults gate? clock handoffHold req
      let tail ← run rest
      pure (completion :: tail)
  run admitted

/-- Retire every live accepted entry in the route state and settle its
outstanding unit, so an abrupt client end or a failed setup leaves no entry
waiting. Idempotent. -/
private def cancelLive {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding : LeanIn.Task.Sync.WaitGroup) : IO Unit := do
  let live ← liveRef.get
  if !live.isEmpty then
    liveRef.set []
    let mut current ← stateRef.get
    for id in live do
      current := spec.retire current id
    stateRef.set current
    for _ in live do
      LeanIn.Task.Sync.WaitGroup.done outstanding

/-- Whether a route may serve the service handle connection's endpoint: plain TCP
and direct TLS are served on the worker's connection; `ws` and `wss` are refused
with the typed scheme name. -/
private def checkEndpointScheme (config : Connection.Config) :
    Except ConnectionError Unit :=
  match config.endpoint with
  | .tcp _ _ _ => .ok ()
  | .tls _ _ _ _ => .ok ()
  | .ws _ _ _ _ => .error (.unsupportedScheme "ws")
  | .wss _ _ _ _ _ => .error (.unsupportedScheme "wss")

/-- Register a route's subscriptions on the service handle's worker connection,
flush them before returning so the server sees them before the caller's first
request, and return the responder over the live route state. A refused scheme,
an unbound or foreign worker, a closed service handle, or a refused
subscription/flush rolls the route back without closing the service's internal
client handle or the connection. -/
private def startWithRoute {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (service : Service) (subjects : List String) (queueGroup : Option String) :
    LeanIn.Task.EAsync ConnectionError Responder := do
  let connection := connectionOf service
  let client := clientOf service
  let serviceConfig := config service
  match checkEndpointScheme (Nats.Transport.LeanIn.Connection.config connection) with
  | .error error => throw error
  | .ok () => pure ()
  ensureOpen service
  let effectivePatternOf := prefixSubject serviceConfig.clientDefaults.subjectPrefix
  let rawPatterns := uniqueSubjects subjects
  let patternsList := rawPatterns.map effectivePatternOf
  let stateRef ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (IO.mkRef (spec.initial : RouteState σ)))
  let liveRef ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (IO.mkRef ([] : List Nat)))
  let faultPush ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let faults ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (FaultQueue.new faultPush))
  let outstanding ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.new :
      IO LeanIn.Task.Sync.WaitGroup))
  let fence ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.new :
      IO LeanIn.Task.Sync.WaitGroup))
  let handoffHold ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
    let value ← IO.getEnv "NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE"
    pure (value == some "hold"))
  let seamHooks ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new)
  let seamClock := LeanIn.Runtime.Clock.live seamHooks
  let gate? ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO NatsTransport.take)
  let cleanupFailure {α : Type} (error : ConnectionError) :
      LeanIn.Task.EAsync ConnectionError α := do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (cancelLive spec stateRef liveRef outstanding))
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait outstanding)
    faultWaitE fence
    LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Async.ofIO (FaultQueue.close faults))
    throw error
  let callbackFor : String → HandlerCallback := fun pattern message =>
    deliverRegistration spec patternsList stateRef liveRef outstanding fence faults
      gate? seamClock handoffHold pattern message
  match ← captureClientE
      (subscribeAllRegistrations client serviceConfig.subscriptionOptions
        spec.subjectValid callbackFor effectivePatternOf rawPatterns queueGroup []) with
  | .error error => cleanupFailure error
  | .ok claimed =>
    match ← captureClientE
        (Nats.Transport.LeanIn.Connection.flush connection 5000) with
    | .ok () => pure ()
    | .error error =>
      if match error with
        | .protocol _ => true
        | _ => false then
        let _ ← captureClientE
          (Nats.Transport.LeanIn.Connection.waitClosedDetailed connection)
        pure ()
      else pure ()
      let failure ←
        match ← captureClientE (withdrawAllRegistrations client claimed none) with
        | .error err => pure err
        | .ok cleanup => pure (cleanup.getD error)
      cleanupFailure failure
    let sealAction : IO Unit := do
      let current ← stateRef.get
      stateRef.set (spec.drain current)
    let waitAction : LeanIn.Task.EAsync ConnectionError Unit := do
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait outstanding)
      faultWaitE fence
    let retireAction : IO Unit :=
      cancelLive spec stateRef liveRef outstanding
    let closeFaultsAction : IO Unit := FaultQueue.close faults
    let drainAction : LeanIn.Task.EAsync ConnectionError Unit := do
      Nats.Transport.LeanIn.Connection.verifyWorker connection
      liftIO sealAction
      waitAction
    let trackedRoute : TrackedRoute :=
      { sealAdmission := sealAction
        retireLive := retireAction
        wait := waitAction
        closeFaults := closeFaultsAction
        registrations := claimed }
    let tracked ← liftIO (stateOf service |>.atomically do
      let st ← get
      if st.closed then
        return false
      else
        set { st with routes := trackedRoute :: st.routes }
        return true)
    if !tracked then
      let _ ← captureClientE (withdrawAllRegistrations client claimed none)
      cleanupFailure .handleClosed
    else
      let impl : Responder.ResponderImpl :=
        { client := client, faults := faults, drainAction := drainAction }
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
        (Nats.Transport.LeanIn.Connection.onTerminal connection
          (cancelLive spec stateRef liveRef outstanding)))
      let watcher : LeanIn.Task.Async Unit := do
        let _ ← captureE
          (Nats.Transport.LeanIn.Connection.waitClosedDetailed connection)
        LeanIn.Task.Async.ofIO (cancelLive spec stateRef liveRef outstanding)
        let _ ← LeanIn.Task.Sync.WaitGroup.wait outstanding
        let _ ← LeanIn.Task.Sync.WaitGroup.wait fence
        LeanIn.Task.Async.ofIO (FaultQueue.close faults)
      LeanIn.Task.background (LeanIn.Task.EAsync.ofAsync watcher)
      pure ((Responder.spec).ofImpl impl)

/-- Start serving a core service over a service handle: subscribe to each exact
subject key once and answer every request with the core session's response. -/
def start (handle : Service) (service : Nats.Service.Service) (subjects : List String) :
    LeanIn.Task.EAsync ConnectionError Responder :=
  startWithRoute (exactIoRoute service (config handle).clientDefaults) handle subjects
    (config handle).queueGroup

/-- Start serving a machine entry: the core service is built from the same bundles
the machines are bound to, so each admitted entry's handler is the bundle's
handler by `Session.request_adds_one_pending`. -/
def startMachine {Env : Type} (handle : Service) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String) :
    LeanIn.Task.EAsync ConnectionError Responder :=
  startWithRoute (exactMachineRoute env bundles) handle subjects
    (config handle).queueGroup

/-- Takes a `queueGroup : String` parameter. -/
def startQueueGroup (handle : Service) (service : Nats.Service.Service)
    (subjects : List String) (queueGroup : String) :
    LeanIn.Task.EAsync ConnectionError Responder :=
  startWithRoute (exactIoRoute service (config handle).clientDefaults) handle subjects
    (some queueGroup)

/-- Takes a `queueGroup : String` parameter. -/
def startMachineQueueGroup {Env : Type} (handle : Service) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String)
    (queueGroup : String) :
    LeanIn.Task.EAsync ConnectionError Responder :=
  startWithRoute (exactMachineRoute env bundles) handle subjects (some queueGroup)

/-- Start serving a wildcard service over the service handle's connection: one
subscription per supplied pattern, so every matching registration receives each
arrival and the owning registration admits it once per matching handler. The
service's queue-group default is used when it is set. -/
def startWildcard (handle : Service) (service : Nats.Service.Wildcard.Service)
    (subjects : List String) : LeanIn.Task.EAsync ConnectionError Responder :=
  startWithRoute (wildcardRoute service) handle subjects (config handle).queueGroup

end Service

namespace Connection

/-- Create a short-lived service handle over this connection with the supplied
per-handle defaults.

The calling step must run on the connection's worker lane: an unbound context
is refused with `workerUnbound`, and a call from another worker with
`wrongWorker`. The handle owns an internal client handle created with
`config.clientDefaults`; this call allocates only handle state and issues no
network or engine command. -/
def service (connection : Connection) (config : Service.Config := {}) :
    LeanIn.Task.EAsync ConnectionError Service := do
  Nats.Transport.LeanIn.Connection.verifyWorker connection
  let client ← Nats.Transport.LeanIn.Connection.client connection config.clientDefaults
  let state ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (Std.Mutex.new ({} : ServiceState)))
  pure (Service.wrap connection config client state)

end Connection

namespace Service

/-- Build a machine's `Capability` environment from a service handle: verify
the calling worker lane against the handle's connection and refuse a closed
handle, then bind the capability to that calling worker-lane context.

The capability carries the handle's own `Service.client` handle, so handler-side
`Capability.publish` and `Capability.request` run on the service's worker
connection with the handle's client defaults under the captured lane. `http`
defaults to `HttpPool.unavailable`, which reaches a typed
`HttpExchangeError.unavailable` refusal. An unbound or foreign lane or a closed
handle returns the typed `ConnectionError` before any capability is produced. -/
def capability (handle : Service) (push : LeanIn.Task.Item → BaseIO Unit)
    (clock : LeanIn.Runtime.Clock)
    (http : HttpPool := HttpPool.unavailable) :
    LeanIn.Task.EAsync ConnectionError Capability := do
  ensureOpen handle
  LeanIn.Task.EAsync.ofAsync (Capability.bind push (client handle) http clock)

end Service

end Nats.Transport.LeanIn
