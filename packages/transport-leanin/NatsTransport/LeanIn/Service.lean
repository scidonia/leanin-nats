import Std.Sync.Mutex
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Sync
import Nats.Msg
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Handler
import NatsTransport.LeanIn.Dispatch
import NatsTransport.S3Gate

/-!
# The service responder over the dispatch episode

`Nats.Transport.LeanIn.Service.start` serves the core's responder model over a
dispatch episode, whose byte transport is plain TCP or direct TLS selected from
the caller client's endpoint. The transport supplies only what the model
deliberately lacks: subscriptions and the service connection installed on the
episode's single carried connection, the publication of the session's response
effects on that same connection, and one handler computation per accepted
entry. Every admission and every answer is the core's own transition —
`Nats.Service.Session.step` for a request and
`Nats.Service.Session.completeWith` (or the wildcard session's own completion)
for the accepted entry's typed `Answer` — so this module adds no second service
model.

**One owner lane, no service mutex.** Each route owns a dispatch episode
(`NatsTransport.LeanIn.Dispatch`) on a dedicated one-carrier executor and
carrier loop, because the public route signatures take a caller `Client` rather
than an executor and the episode's owner lane must stay bound to the carrier
that dials its transport (`PinnedClient` or `Tls.Stream`). That dedicated loop
is the responder connection's sole reader and sole writer. The service session
state, the request id counter
and the subscription registry live in owner-lane state: during service they are
read or advanced only inside the admission action each subscription home
submits to the owner through `Episode.runHost`, the other owner-lane control
actions, the owner's return-batch computation, and the owner's terminal hook.
Handlers never read or mutate that state: an accepted entry is admitted in the
owner lane and handed to its own computation off the owner, and every
completion, retirement or settlement reaches the owner as one typed return item
on the connection's bounded returns handoff. The post-episode finalizer clears
any accepted entries left when a terminal connection loss stopped the owner
loop before its terminal hook could run, and runs no concurrent owner.

**Admission.** Each service subscription is bound to an owner-created push
home on the episode (`Episode.subscribeWithHandler`); the home's receiving
computation hands one message at a time to the route's admission callback,
which submits the admission action to the owner lane and acknowledges only after
the owner ran it. Generic subscription delivery is fire-and-forget: the home's
acknowledgement consumes no pending entry and emits no answer publication. A
service message becomes a request only through the core session's
`Session.step`; the owner counts the scheduled `Pending` entry as outstanding,
records its id as live, and spawns one computation for it. A replyless wildcard
request is an accepted notification - its completion has no reply publication.
The handler
computation receives the accepted entry itself, so it carries no route state. A
request the core session refuses schedules no entry and is dropped without a
response.

**Completion.** A handler result returns to the owner as one typed item on the
connection's bounded returns handoff: the correlation (its accepted pending id),
the handler-issued publication list in append order, and either the completion
transition or the handler fault. The owner drains one item at a time and runs
its batch on the owner lane: it encodes and writes each queued publication in
order, awaiting completion, then applies the route's completion transition —
`Session.completeWith` for the exact routes — and writes the answer's
publications afterwards. The peer therefore sees queued messages before the
answer, sourced from one ordered list rather than from channel order. A refused
or failed publication stops the tail immediately: the owner retires the entry
without an answer (or settles it after a completion transition when the answer
write fails) and reports exactly one publication fault, while the connection and
other subscriptions keep serving. The per-invocation publication queue stays
the handler's own ordered list; the owner's batch computation is the only
writer.

**Handler routes.** `start` and `startQueueGroup` run an `IO` handler through
the publisher-aware core action: `respondWithPublish` runs with a publisher that
appends to a per-invocation FIFO, and those queued messages are written before
the entry is completed. `startMachine` builds the core service from the bound
`Handler.machineHandler` bundles and serves it through the same episode: the
machine's `Completion` at `handler.contract` is rewritten along the real
`handler_eq` equality before the shared completion transition, and the core
`respond` is not called on that route. `startWildcard` serves the wildcard
service's matching handlers; its completion transition is the wildcard session's
own `step` using the accepted `Pending`.

**Faults and drain.** A handler that raises and a response or queued
publication the connection refuses are reported on the responder's fault queue,
read with `Responder.nextFault`; the return batch's failure path enters the
outstanding fence, retires or settles the entry once, drops the tail and
publishes no answer, and reports one fault without blocking the owner loop. A
drain stops admission in the owner lane, waits asynchronously for the accepted
entries' handler, publication and completion units and for the fault fence while
the owner keeps draining controls and return items. The connection stays open
and subscribed, so a caller may flush and close the client afterwards; a request
arriving after the drain is refused by the service session's draining phase and
produces no answer.

**Abrupt ends.** The caller owns the supplied `Client` handle; `Responder.client`
returns it. The responder's subscriptions and publications live on its own
dispatch episode, but the episode observes the supplied client's terminal state
through `Client.waitClosedDetailed` and ends itself when that client ends, so an
abrupt `Client.close` still ends the responder: the owner cancels every live
accepted entry, the fault queue closes after the fault fence settles, and a
later `Responder.drain` returns without waiting for a held handler. The
dedicated carrier loop is shut down when the episode ends.

The no-group routes, `start`, `startMachine`, and `startWildcard`, use the
episode connection as the responder connection, built from the supplied client's
configuration. The supplied client is the caller-side handle and is never
closed by the responder.

**The dedicated-loop decision.** `Dispatch.start` requires the executor lane it
was called on (`Tcp.PinnedClient.connect` binds the carrier that dials it as the
transport owner), while every public route keeps its `Client`-taking signature.
Each responder therefore creates one single-worker executor and one carrier loop
on a dedicated thread, runs the episode and the service's completions/reads on
that loop, and releases the loop when the episode ends. The extra thread and
loop are the per-responder cost of the owner-bound transport without changing
the public route signatures. The responder client's terminal hook waits for
the episode teardown to finish (unless the hook already runs on the responder
thread), so a public close does not outrun the carrier loop's own close work.
-/

namespace Nats.Transport.LeanIn.Service

open Nats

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

private def publishFaultText (error : ClientError) : String :=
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
    LeanIn.Task.EAsync ClientError (Option String) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.getEnv name))

private partial def awaitSeamReleaseE (clock : LeanIn.Runtime.Clock) (name : String)
    (deadlineMs : Nat) : LeanIn.Task.EAsync ClientError Unit := do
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

private def holdWithdrawal : LeanIn.Task.EAsync ClientError Unit := do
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
    (remaining : Nat) : IO Unit := do
  if remaining == 0 then pure ()
  else
    if ← LeanIn.Task.Sync.Semaphore.tryAcquire gate.faultRelease then pure ()
    else do
      IO.sleep 1
      awaitFaultGateRelease gate (remaining - 1)

private def faultLeave (fence : LeanIn.Task.Sync.WaitGroup) : IO Unit :=
  LeanIn.Task.Sync.WaitGroup.done fence

private def faultWaitE (fence : LeanIn.Task.Sync.WaitGroup) :
    LeanIn.Task.EAsync ClientError Unit :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait fence)

/-! ## Small async helpers -/

/-- Re-expose an `EAsync` computation's failure as its `Except` value. -/
private def captureE {ε α : Type} (a : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.Async (Except ε α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k r ctx') ctx⟩

private def runDispatchE {α : Type} (a : LeanIn.Task.EAsync Dispatch.Error α) :
    LeanIn.Task.EAsync ClientError (Except Dispatch.Error α) :=
  LeanIn.Task.EAsync.ofAsync (captureE a)

private def runIOE {α : Type} (a : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync ClientError (Except IO.Error α) :=
  LeanIn.Task.EAsync.ofAsync (captureE a)

private def awaitJoin {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

private def withTimeoutE {ε α : Type} (clock : LeanIn.Runtime.Clock)
    (ms : Std.Time.Millisecond.Offset) (a : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync ε (Option α) :=
  ⟨fun k ctx =>
    (LeanIn.Runtime.Time.withTimeout clock ms (show LeanIn.Task.Async (Except ε α) from a)).step
      (fun r ctx' =>
        match r with
        | none => k (.ok none) ctx'
        | some (.ok v) => k (.ok (some v)) ctx'
        | some (.error e) => k (.error e) ctx') ctx⟩

private def runHostIgnoring (episode : Dispatch.Episode) (action : IO Unit) :
    LeanIn.Task.EAsync ClientError Unit :=
  ⟨fun k ctx =>
    (Dispatch.Episode.runHost episode action).step
      (fun _ ctx' => k (.ok ()) ctx') ctx⟩

/-- Map a dispatch episode failure onto the route's public error vocabulary. -/
private def toClientError : Dispatch.Error → ClientError
  | .tls error => .tls error
  | .command error => .command error
  | .protocol reason => .protocol reason
  | .closed => .command (.phase (.closed none))
  | .connect failure =>
    match failure with
    | .timedOut => .connect .deadline
    | .failed message => .connect (.io message)
    | .local message => .connect (.io message)
  | .connectionLost error =>
    match error with
    | .userError message => .protocol message
    | other => .protocol (toString other)

/-! ## Route state and transitions -/

/-- The owner-lane service state: the core session state and the next request
id. Only the owner loop reads or advances it. -/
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
  /-- Run one accepted request's handler body off the owner. -/
  runHandler : (LeanIn.Task.Item → BaseIO Unit) → Req → LeanIn.Task.Async (Except IO.Error Res)
  /-- Drain the handler's queued publications, in append order. -/
  takeQueued : Res → LeanIn.Task.Async (List QueuedPublish)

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

private def exactIoRoute (service : Nats.Service.Service) :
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

/-- Report one fault from the owner batch path without blocking the owner loop:
the gate-armed form runs the reporting callback and its held fence on a
dedicated blocking task, and the ordinary form queues the fault and leaves the
fence in place. -/
private def reportFaultOwner (faults : FaultQueue) (text : String)
    (fence : LeanIn.Task.Sync.WaitGroup) (gate? : Option NatsTransport.Gate)
    (wakePush : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  match gate? with
  | some gate =>
      let _ ← IO.asTask (do
        try
          FaultQueue.report faults text
          LeanIn.Task.Sync.Semaphore.release gate.faultEntered wakePush
          awaitFaultGateRelease gate 20000
        finally
          faultLeave fence) _root_.Task.Priority.dedicated
      pure ()
  | none =>
      FaultQueue.report faults text
      faultLeave fence

/-- The one owner-batch failure path for an accepted entry. The outstanding
fence is entered before the entry's outstanding unit is released, so a drain
cannot pass the handler/publication unit while the fault callback is still
held. `completed` selects the completion-failure settlement (answer write
refusal after the completion transition ran) versus retirement before an
answer. -/
private def failOwner {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (gate? : Option NatsTransport.Gate)
    (wakePush : LeanIn.Task.Item → BaseIO Unit)
    (completed : Bool) (id : Nat) (text : String) : IO Unit := do
  let live ← liveRef.get
  if live.contains id then
    LeanIn.Task.Sync.WaitGroup.add fence
    let claimed ←
      if completed then settleOwner liveRef outstanding id
      else retireOwner spec stateRef liveRef outstanding id
    if claimed then
      reportFaultOwner faults text fence gate? wakePush
    else
      LeanIn.Task.Sync.WaitGroup.done fence
  else pure ()

/-- The public fault text for a return-batch publication failure, mapped
through the same client-error vocabulary the old publication path used. -/
private def returnFailureText : Dispatch.ReturnFailure → String
  | .handler text => text
  | .publication (.command error) => publishFaultText (.command error)
  | .publication (.write error) =>
      publishFaultText (.protocol
        (match error with
          | .userError message => message
          | other => toString other))

/-- One accepted entry's handler computation. It runs off the owner lane and
returns exactly one typed item on the connection's bounded returns handoff:
queued handler publications in append order plus the completion transition, or
the handler failure. The owner batch writes those publications in order, applies
the completion, writes the answer, and settles the entry; the handler never
mutates route state or writes the socket. -/
private def runHandlerTask {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (episode : Dispatch.Episode)
    (push wakePush : LeanIn.Task.Item → BaseIO Unit)
    (stateRef : IO.Ref (RouteState σ)) (liveRef : IO.Ref (List Nat))
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (gate? : Option NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock) (handoffHold : Bool) (req : Req) :
    LeanIn.Task.Async Unit := do
  let id := spec.idOf req
  holdHandoff handoffHold clock
  let failAction : Bool → Dispatch.ReturnFailure → IO Unit := fun completed failure =>
    failOwner spec stateRef liveRef outstanding fence faults gate? wakePush
      completed id (returnFailureText failure)
  let beforePublication := holdPublication gate? clock wakePush
  let sendItem (item : Dispatch.ReturnItem) : LeanIn.Task.Async Unit := do
    match ← captureE (Dispatch.Episode.sendReturn episode item) with
    | .ok () => pure ()
    | .error _ => pure ()
  let result ← spec.runHandler push req
  match result with
  | .error error =>
      sendItem
        { correlation := .pending id
          publications := []
          outcome := .fault (handlerFaultText error)
          fail := failAction
          beforePublication := beforePublication }
  | .ok res =>
      let queued ← spec.takeQueued res
      let publications := queued.map fun message =>
        ({ subject := message.subject, headers := none, payload := message.payload } :
          Dispatch.ReturnPublication)
      let completeAction : IO (Option (List Dispatch.ReturnPublication)) := do
        match ← completeOwner spec stateRef liveRef id res with
        | none => pure none
        | some pubs =>
            pure (some (pubs.map fun publication =>
              ({ subject := publication.subject
                 headers := publication.headers
                 payload := publication.bytes } : Dispatch.ReturnPublication)))
      let commitAction : IO Unit := do
        let _ ← settleOwner liveRef outstanding id
        pure ()
      sendItem
        { correlation := .pending id
          publications := publications
          outcome := .completion completeAction
          commit := commitAction
          fail := failAction
          beforePublication := beforePublication }

/-! ## Subscription setup and rollback -/

/-- The subjects with repeated subscriptions removed, keeping their first order. -/
private def uniqueSubjects (subjects : List String) : List String :=
  let (kept, _) := subjects.foldl (fun (kept, seen) subject =>
    if seen.contains subject then (kept, seen)
    else (subject :: kept, subject :: seen)) ([], ([] : List String))
  kept.reverse

/-- Withdraw every subscription already made, keeping the first withdrawal that
failed. Each successful withdrawal passes the route's withdrawal seam. -/
private partial def withdrawAllEpisode (episode : Dispatch.Episode)
    (claimed : List (String × String))
    (firstFailure : Option ClientError) :
    LeanIn.Task.EAsync ClientError (Option ClientError) := do
  match claimed with
  | [] => pure firstFailure
  | (_, sid) :: rest =>
    match ← runDispatchE (Dispatch.Episode.unsubscribe episode sid) with
    | .ok () => do
      holdWithdrawal
      withdrawAllEpisode episode rest firstFailure
    | .error error =>
      let kept := match firstFailure with
        | some _ => firstFailure
        | none => some (toClientError error)
      withdrawAllEpisode episode rest kept

/-- Subscribe to each subject, binding its owner-created home to the route's
delivery handler, and withdrawing the claims already made if one is refused or
the route's grammar does not accept it. -/
private partial def subscribeAllEpisode (episode : Dispatch.Episode)
    (valid : String → Bool)
    (handlerFor : String → Dispatch.DeliveryHandler)
    (subjects : List String) (queueGroup : Option String)
    (claimed : List (String × String)) :
    LeanIn.Task.EAsync ClientError (List (String × String)) := do
  match subjects with
  | [] => pure claimed.reverse
  | subject :: rest =>
    if valid subject then
      let pattern := subject
      match ← runDispatchE
          (Dispatch.Episode.subscribeWithHandler episode subject (handlerFor pattern)
            (affinity := .bound) queueGroup {}) with
      | .ok sid =>
        subscribeAllEpisode episode valid handlerFor rest queueGroup
          ((pattern, sid) :: claimed)
      | .error error =>
        match ← withdrawAllEpisode episode claimed none with
        | some cleanup => throw cleanup
        | none => throw (toClientError error)
    else
      match ← withdrawAllEpisode episode claimed none with
      | some cleanup => throw cleanup
      | none => throw (.command (.subscribeSubject subject))

/-! ## The responder handle -/

namespace Responder

private structure ResponderImpl where
  client : Client
  faults : FaultQueue
  drainAction : LeanIn.Task.EAsync ClientError Unit

private structure Spec where
  ty : Type
  ofImpl : ResponderImpl → ty
  client : ty → Client
  drain : ty → LeanIn.Task.EAsync ClientError Unit
  nextFault : ty → LeanIn.Task.Async (Option String)

private def specImpl : Spec where
  ty := ResponderImpl
  ofImpl := id
  client := fun responder => responder.client
  drain := fun responder => responder.drainAction
  nextFault := fun responder => awaitFault responder.faults

private opaque spec : Spec := specImpl

end Responder

/-- A running responder. The caller owns the supplied client and closes it when
the responder is no longer wanted; `drain` is the graceful stop and leaves that
client open for the caller to close afterwards. -/
def Responder : Type := (Responder.spec).ty

namespace Responder

/-- The client the responder was started with. -/
def client (responder : Responder) : Client :=
  (spec).client responder

/-- Stop admitting requests and wait until every accepted handler and its
publication path have finished, then wait the fault fence. -/
def drain (responder : Responder) : LeanIn.Task.EAsync ClientError Unit :=
  (spec).drain responder

/-- The next fault a handler or publication path reported, or `none` once the
fault queue ends. -/
def nextFault (responder : Responder) : LeanIn.Task.Async (Option String) :=
  (spec).nextFault responder

end Responder

/-! ## The route start procedure -/

/-- Fixed number of one-worker handler-body executors one responder starts.
Each executor has its own carrier thread and single worker; handler bodies
therefore run off the connection owner lane, and a blocking handler occupies
only one handler worker while a sibling handler can run on another. -/
private def serviceHandlerPoolWidth : Nat := 2

private structure ServiceHandlerPool where
  executors : List (LeanIn.Runtime.Executor 1024)
  stops : List (IO Unit)
  next : Std.Mutex Nat

private def ServiceHandlerPool.create (width : Nat) : IO ServiceHandlerPool := do
  let mut executors : List (LeanIn.Runtime.Executor 1024) := []
  let mut stops : List (IO Unit) := []
  for _ in List.range width do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 1024 1
    let carriers ← LeanIn.Runtime.startCarriers executor 1
    executors := executor :: executors
    let stopAction : IO Unit := do
      LeanIn.Runtime.Carriers.stop carriers
      LeanIn.Runtime.Carriers.join carriers
    stops := stopAction :: stops
  let next ← Std.Mutex.new 0
  pure { executors := executors.reverse, stops, next }

private def ServiceHandlerPool.pick (pool : ServiceHandlerPool) :
    IO (LeanIn.Runtime.Executor 1024) := do
  let index ← pool.next.atomically do
    let current ← get
    set (current + 1)
    pure current
  match pool.executors[index % pool.executors.length]? with
  | some executor => pure executor
  | none => throw (IO.userError "Service.HandlerPool: no handler worker is available")

private def ServiceHandlerPool.stop (pool : ServiceHandlerPool) : IO Unit := do
  for stop in pool.stops do
    let _ ← stop

/-- The signal that the responder's serving program has finished its episode
teardown. The supplied client's terminal hook resolves the responder's stop
cell and then waits for this signal unless it is already running on the
responder's own dedicated thread; so a public close of that client does not
return while the episode is still closing a TLS stream on its carrier loop. -/
private structure ResponderTeardown where
  finished : Std.Mutex Bool
  cv : Std.Condvar
  ownerTid : Std.Mutex (Option Nat)

private def ResponderTeardown.new : IO ResponderTeardown := do
  let finished <- Std.Mutex.new false
  let cv <- Std.Condvar.new
  let ownerTid <- Std.Mutex.new (none : Option Nat)
  pure { finished, cv, ownerTid }

private def ResponderTeardown.setOwner (teardown : ResponderTeardown) : IO Unit :=
  teardown.ownerTid.atomically do
    set (some (← IO.getTID).toNat)

private def ResponderTeardown.finish (teardown : ResponderTeardown) : IO Unit := do
  teardown.finished.atomically do set true
  teardown.cv.notifyAll

private def ResponderTeardown.waitUnlessOwner (teardown : ResponderTeardown) : IO Unit := do
  let tid := (← IO.getTID).toNat
  let owner <- teardown.ownerTid.atomically do get
  if owner == some tid then pure ()
  else
    teardown.finished.atomicallyOnce teardown.cv
      (pred := do
        let done <- get
        return done)
      (k := do pure ())

/-- One route's serving program on the dedicated responder loop. -/
private def runServing {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (client : Client) (dispatchConfig : Dispatch.Config)
    (subjects : List String) (queueGroup : Option String)
    (faults : FaultQueue)
    (outstanding fence : LeanIn.Task.Sync.WaitGroup)
    (callerPush : LeanIn.Task.Item → BaseIO Unit)
    (ready : LeanIn.Task.Join (Except ClientError (Responder.ResponderImpl × Dispatch.Episode)))
    (e : LeanIn.Runtime.Executor 1024)
    (handlerPool : ServiceHandlerPool)
    (wakePush : LeanIn.Task.Item → BaseIO Unit)
    (teardown : ResponderTeardown) :
    LeanIn.Task.Async Unit := do
  let patterns := uniqueSubjects subjects
  let patternsList := patterns
  let stateRef ← LeanIn.Task.Async.ofIO
    (IO.mkRef (spec.initial : RouteState σ))
  let liveRef ← LeanIn.Task.Async.ofIO (IO.mkRef ([] : List Nat))
  let episodeRef ← LeanIn.Task.Async.ofIO
    (IO.mkRef (none : Option Dispatch.Episode))
  let handoffHold ← LeanIn.Task.Async.ofIO do
    let value ← IO.getEnv "NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE"
    pure (value == some "hold")
  let seamHooks ← LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new
  let seamClock := LeanIn.Runtime.Clock.live seamHooks
  let gate? ← LeanIn.Task.Async.ofIO NatsTransport.take
  let ownerPush : LeanIn.Task.Item → BaseIO Unit := LeanIn.Runtime.sharedPush e
  -- Push-form subscription delivery: admit one message in the owner lane and
  -- start one handler computation per accepted entry. The home receiver awaits
  -- this action, so the fire-and-forget delivery is acknowledged only after
  -- admission and the entry's computation has been started; the acknowledgement
  -- itself emits no answer and consumes no service pending entry.
  let admitRegistration (registration : String) (message : Nats.Msg) :
      LeanIn.Task.Async Unit := do
    match ← episodeRef.get with
    | none => pure ()
    | some episode =>
      let action : IO Unit := do
        let current ← stateRef.get
        let (next, admitted) :=
          spec.admit patternsList current registration message
        stateRef.set next
        for req in admitted do
          let id := spec.idOf req
          LeanIn.Task.Sync.WaitGroup.add outstanding
          liveRef.modify (fun live => id :: live)
          match ← episodeRef.get with
          | some episode =>
            let handlerExecutor ← ServiceHandlerPool.pick handlerPool
            let handlerPush := LeanIn.Runtime.sharedPush handlerExecutor
            let task := runHandlerTask spec episode handlerPush wakePush stateRef liveRef
              outstanding fence faults gate? seamClock handoffHold req
            let _ ← LeanIn.Runtime.spawnShared handlerExecutor task
            LeanIn.Runtime.wakeOwnerLoops
            pure ()
          | none =>
            -- No episode was attached; an admission before subscriptions exist
            -- is impossible, but keep the accounting loud rather than stranded.
            stateRef.modify (fun current => spec.retire current id)
            liveRef.modify (fun live => live.filter (fun other => other != id))
            LeanIn.Task.Sync.WaitGroup.done outstanding
      match ← captureE (Dispatch.Episode.runHost episode action) with
      | _ => pure ()
  let ownerHooks : Dispatch.OwnerHooks :=
    { onEnd := do
        let live ← liveRef.get
        if !live.isEmpty then
          liveRef.set []
          let mut current ← stateRef.get
          for id in live do
            current := spec.retire current id
          stateRef.set current
          for _ in live do
            LeanIn.Task.Sync.WaitGroup.done outstanding
    }
  let resolveReady (result : Except ClientError (Responder.ResponderImpl × Dispatch.Episode)) :
      LeanIn.Task.Async Unit :=
    LeanIn.Task.Async.ofIO do
      let _ ← LeanIn.Task.Join.resolveFirst? ready callerPush result
      pure ()
  let cancelLive (stRef : IO.Ref (RouteState σ)) (lRef : IO.Ref (List Nat))
      (outstanding : LeanIn.Task.Sync.WaitGroup) : IO Unit := do
    let live ← lRef.get
    if !live.isEmpty then
      lRef.set []
      let mut current ← stRef.get
      for id in live do
        current := spec.retire current id
      stRef.set current
      for _ in live do
        LeanIn.Task.Sync.WaitGroup.done outstanding
  let started ← captureE
    (Dispatch.startWithHooks e dispatchConfig ownerHooks : LeanIn.Task.EAsync Dispatch.Error Dispatch.Episode)
  match started with
  | .error error =>
    resolveReady (.error (toClientError error))
    pure ()
  | .ok episode =>
    episodeRef.set (some episode)
    let handlerFor : String → Dispatch.DeliveryHandler :=
      fun pattern message => admitRegistration pattern message
    let setup : LeanIn.Task.Async (Except ClientError (List (String × String))) := do
      match ← captureE
          (subscribeAllEpisode episode spec.subjectValid handlerFor
            patterns queueGroup []) with
      | .error error => pure (.error error)
      | .ok claimed =>
        match ← captureE (withTimeoutE seamClock (Std.Time.Millisecond.Offset.ofNat 5000)
            (Dispatch.Episode.flush episode)) with
        | .ok none =>
          match ← captureE (withdrawAllEpisode episode claimed none) with
          | .error error => pure (.error error)
          | .ok cleanup => pure (.error (cleanup.getD (.flushTimeout 5000)))
        | .ok (some ()) => pure (.ok claimed)
        | .error error =>
          -- A protocol failure ended the session: wait for the episode's terminal
          -- state so the withdrawal observes the closed connection as the cleanup
          -- error, as the client route does.
          match error with
          | .protocol _ => discard (captureE (Dispatch.Episode.waitClosed episode))
          | _ => pure ()
          match ← captureE (withdrawAllEpisode episode claimed none) with
          | .error err => pure (.error err)
          | .ok cleanup => pure (.error (cleanup.getD (toClientError error)))
    let setupResult ← setup
    match setupResult with
    | .error error =>
      let _ ← captureE (Dispatch.Episode.close episode)
      let _ ← captureE (Dispatch.Episode.waitClosed episode)
      LeanIn.Task.Async.ofIO (cancelLive stateRef liveRef outstanding)
      let _ ← LeanIn.Task.Sync.WaitGroup.wait outstanding
      let _ ← LeanIn.Task.Sync.WaitGroup.wait fence
      LeanIn.Task.Async.ofIO (FaultQueue.close faults)
      resolveReady (.error error)
    | .ok _ =>
      let drainAction : LeanIn.Task.EAsync ClientError Unit := do
        let action : IO Unit := do
          let current ← stateRef.get
          stateRef.set (spec.drain current)
        runHostIgnoring episode action
        LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait outstanding)
        faultWaitE fence
      let impl : Responder.ResponderImpl :=
        { client := client, faults := faults, drainAction := drainAction }
      resolveReady (.ok (impl, episode))
      let stopCell ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
      LeanIn.Task.Async.ofIO
        (Nats.Transport.LeanIn.Client.onTerminal client
          (do
            let _ ← LeanIn.Task.Join.resolveFirst? stopCell ownerPush ()
            teardown.waitUnlessOwner))
      let endWatcher : LeanIn.Task.Async Unit := do
        let _ ← captureE (Dispatch.Episode.waitClosed episode)
        LeanIn.Task.Async.ofIO do
          let _ ← LeanIn.Task.Join.resolveFirst? stopCell ownerPush ()
          pure ()
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.spawnShared e endWatcher)
      let _ ← awaitJoin stopCell
      let _ ← captureE (Dispatch.Episode.close episode)
      let _ ← captureE (Dispatch.Episode.waitClosed episode)
      LeanIn.Task.Async.ofIO (cancelLive stateRef liveRef outstanding)
      let _ ← LeanIn.Task.Sync.WaitGroup.wait outstanding
      let _ ← LeanIn.Task.Sync.WaitGroup.wait fence
      LeanIn.Task.Async.ofIO (FaultQueue.close faults)
      LeanIn.Task.Async.ofIO teardown.finish
      pure ()

/-! ## The public route start -/

/-- Read the connection addressing and TLS parameters a route's episode uses
from the caller client's configuration. `tls` carries the direct-TLS trust
configuration for a `tls://` endpoint; `ws`/`wss` remain outside the carrier. -/
private def endpointOf (config : Nats.Transport.LeanIn.Config) :
    Except ClientError (String × UInt16 × UInt64 × Option Nats.Transport.LeanIn.Tls.Config) :=
  match config.endpoint with
  | .tcp host port readSize => .ok (host, port, readSize, none)
  | .tls host port tlsConfig readSize => .ok (host, port, readSize, some tlsConfig)
  | .ws _ _ _ _ => .error (.unsupportedScheme "ws")
  | .wss _ _ _ _ _ => .error (.unsupportedScheme "wss")

/-- Start a route on a dedicated one-carrier executor and loop, wait for the
episode and its subscriptions, and return the responder. The caller's client is
the handle the responder reports and whose terminal state ends the episode. -/
private def startWithRoute {σ Req Res : Type} (spec : RouteSpec σ Req Res)
    (client : Client) (subjects : List String) (queueGroup : Option String) :
    LeanIn.Task.EAsync ClientError Responder := do
  let config := Nats.Transport.LeanIn.Client.config client
  let (host, port, readSize, tlsConfig?) ←
    match endpointOf config with
    | .ok values => pure values
    | .error error => throw error
  let addresses ←
    match ← runIOE (LeanIn.Runtime.Io.resolveHost host port) with
    | .ok values => pure values
    | .error error =>
      throw (.protocol s!"the responder address could not be resolved: {error}")
  let address ←
    match addresses[0]? with
    | some address => pure address
    | none => throw (.protocol s!"the responder address {host} resolved to no record")
  let dispatchConfig : Dispatch.Config :=
    { address
      tls := tlsConfig?.map (fun tlsConfig => (host, tlsConfig))
      connectTimeoutMs := config.connectTimeoutMs.toUInt32
      credential := config.credential
      signer := config.signer
      inboxId := config.inboxId
      carrierTlsEstablished := tlsConfig?.isSome
      recovery :=
        { allowReconnect := config.allowReconnect
          retryOnFailedConnect := config.retryOnFailedConnect
          maxReconnect := config.maxReconnect
          reconnectWaitMs := config.reconnectWaitMs
          reconnectJitterMs := config.reconnectJitterMs
          reconnectJitterTlsMs := config.reconnectJitterTlsMs
          reconnectBufferBytes := config.reconnectBufferBytes }
      readSize }
  let faultPush ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let callerPush ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let faults ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (FaultQueue.new faultPush))
  let outstanding ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.new :
      IO LeanIn.Task.Sync.WaitGroup))
  let fence ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.WaitGroup.new :
      IO LeanIn.Task.Sync.WaitGroup))
  let ready ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join
        (Except ClientError (Responder.ResponderImpl × Dispatch.Episode)))))
  let teardown <- LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO ResponderTeardown.new)
  let _thread ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
    IO.asTask (do
      teardown.setOwner
      let lp ← LeanIn.Runtime.Io.CarrierLoop.new
      try
        lp.bootstrap
        LeanIn.Runtime.Io.registerCarrierLoop lp
        let handlerPool ← ServiceHandlerPool.create serviceHandlerPoolWidth
        try
          let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 1024 1
          let program := runServing spec client dispatchConfig subjects queueGroup
            faults outstanding fence callerPush ready e handlerPool callerPush teardown
          LeanIn.Runtime.runOn lp e program
        finally
          handlerPool.stop
      catch error =>
        let _ ← LeanIn.Task.Join.resolveFirst? ready callerPush
          (.error (.protocol s!"the responder carrier loop failed: {error}"))
        pure ()
      finally
        teardown.finish
        lp.shutdownAndFree) _root_.Task.Priority.dedicated)
  let (impl, _) ← awaitJoin ready
  pure ((Responder.spec).ofImpl impl)

/-- Start serving a core service over a client: subscribe to each exact subject
key once and answer every request with the core session's response. -/
def start (client : Client) (service : Nats.Service.Service) (subjects : List String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWithRoute (exactIoRoute service) client subjects none

/-- Start serving a machine entry: the core service is built from the same bundles
the machines are bound to, so each admitted entry's handler is the bundle's
handler by `Session.request_adds_one_pending`. -/
def startMachine {Env : Type} (client : Client) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWithRoute (exactMachineRoute env bundles) client subjects none

/-- Takes a `queueGroup : String` parameter. -/
def startQueueGroup (client : Client) (service : Nats.Service.Service)
    (subjects : List String) (queueGroup : String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWithRoute (exactIoRoute service) client subjects (some queueGroup)

/-- Takes a `queueGroup : String` parameter. -/
def startMachineQueueGroup {Env : Type} (client : Client) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String)
    (queueGroup : String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWithRoute (exactMachineRoute env bundles) client subjects (some queueGroup)

/-- Start serving a wildcard service over the responder connection: one
subscription per supplied pattern, without a queue group, so every matching
registration receives each arrival and the owning registration admits it once
per matching handler. -/
def startWildcard (client : Client) (service : Nats.Service.Wildcard.Service)
    (subjects : List String) : LeanIn.Task.EAsync ClientError Responder :=
  startWithRoute (wildcardRoute service) client subjects none

end Nats.Transport.LeanIn.Service
