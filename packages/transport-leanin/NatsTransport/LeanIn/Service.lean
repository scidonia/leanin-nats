import Std.Sync.Mutex
import LeanIn.Task.Sync
import Nats.Msg
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Handler
import NatsTransport.S3Gate

/-!
# The service responder over the LeanIn client

`Nats.Transport.LeanIn.Service.start` serves the core's responder model over a
started LeanIn client. The transport supplies only what the model deliberately
lacks: a subscription that receives requests on the supplied client, the
publication of the session's response effect on that same responder connection,
and the shell that runs one handler per accepted entry and counts it. Every
admission and every answer is the core's own transition —
`Nats.Service.Session.step` for a request and
`Nats.Service.Session.completeWith` for the accepted entry's typed `Answer` — so
this module adds no second service model.

**Admission.** One serving loop reads each service subscription. For every
message it builds the core `Request` (the subject and reply as text, the payload
and inbound header block as they arrived), advances the session under one model
mutex, and hands the exact `Pending` entry it scheduled to the LeanIn service
shell. A scheduled entry is counted until that handoff completes — the shell
accepted and registered the entry, or refused it and the loop released its
pending id with the refusal's fault — so a drain that starts in the handoff
window waits for it rather than draining the shell out from under it. A request
the core session refuses schedules no entry and is dropped without a response,
which is the protocol's own behaviour: the caller's request settles as its
timeout. The request id is the responder's own counter and never reaches the
wire.

**Completion.** The shell dispatches one reply value — the exact `Pending` with
the `Answer` computed for it, and on the publisher-aware route the messages the
handler queued — and its publication computation applies `Session.completeWith`
under the same model mutex and publishes the effect that transition emitted, on
the reply subject stored with that entry. On the publisher-aware route the
queued messages are flushed first, in append order on the responder connection,
each write awaited, so the peer sees them before the answer. The shell counts
the handler and its publication as one unit, so the flush, the completion and
the publication are the answer's one transition.

**Header blocks.** The answer's `Response` is published whole: its optional
header block travels with its bytes in the client's `HPUB` form, so the caller
parses exactly the block and payload the `Answer` proved for the entry's
contract.

**Handler routes.** `start` and `startQueueGroup` run an `IO` handler
through the publisher-aware bridge: the core handler's `respondWithPublish` runs
with a publisher that appends to a per-invocation FIFO, and the queued messages
are flushed before the entry is completed. `startMachine` builds the core service
from the bound `Handler.machineHandler` bundles and serves it through the same
executor, model mutex, shell and publication path: admission selects the bundle
owning the subject, `Session.request_adds_one_pending` pairs the scheduled entry
with that bundle's handler, and the machine's `Completion` at `handler.contract`
is rewritten along that real equality before the shared `completeWith`. The core
`respond` is not called on the machine route, and there is no second serving
loop or transition.

The no-group routes, `start`, `startMachine`, and `startWildcard`, use the supplied client
as the responder connection: all three subscribe on it and publish every answer on it.
A LeanIn client negotiates `echo:false` with a protocol-1 server, so the
responder does not receive a request published on the same connection; the
caller must use another client.

Route names: `start`, `startMachine`, `startWildcard`, `startQueueGroup`,
and `startMachineQueueGroup`.

The no-group routes return the running responder after their subscriptions are
installed and one connection flush is acknowledged. The caller owns and closes
the responder client.

**Graceful and abrupt ends.** `Responder.drain` stops admission under the model
mutex, waits until every request the session already scheduled has either
reached the shell or been released after its refusal, closes the shell's
accepted channel, waits until every accepted handler and its response
publication attempt have finished, and then waits for the fault-callback fence.
It does not close the client or withdraw the
subscriptions, so a caller may flush and close that same client after a
successful drain; a request arriving later is refused by the session's draining
phase and produces no answer. Closing the client directly is the abrupt route.
The adapter owns the accepted entries' lifecycle: after every serving loop has
ended with the client, one finalizer runs. It stops the core session, cancels
the entries the loops still hold through the shell's existing `Entry.cancel`,
and retires each of those ids from the core session exactly when that
cancellation succeeds, so a handler whose answer can no longer be published is
settled rather than stranding the outstanding count and its late completion is
dropped by the shell. It then waits the shell's accepted work and the
fault-callback fence before closing the fault queue; a cancellation the shell
refuses means a publication path already owns that entry's core transition. No
application-facing cancellation or acquisition handle is exposed.

**Faults.** A handler that raises and a response the client refuses are
reported on the responder's fault queue, read with `Responder.nextFault`.
A queued handler publication the client refuses is a publication fault as well:
the remaining queued messages are not attempted, the entry is released without
an answer, and the fault carries that typed error.
Either way the accepted entry is settled without an answer, its lifecycle
handle is retired so an abrupt close does not sweep it again, and its pending
id is retired from the core session under the model mutex: the caller's request
times out, the fault names why, and a later `Responder.drain` does not wait for
work that can no longer produce a response. The shell settles an entry's
outstanding unit before it invokes the fault callback, so the responder keeps a
second fence: a path that can produce a fault enters it before the settlement
that can produce it, and the callback leaves it after the fault is reported.
`Responder.drain` waits that fence, and the finalizer waits it before closing
the queue. A fault already queued stays readable after the close, and no path
can report one afterwards. The queue holds the faults and the readers' wakes
apart: a fault is dequeued only inside the reading computation's own step, so a
read that a deadline cancels takes nothing away from the next reader. -/

namespace Nats.Transport.LeanIn.Service

/-- The model a route keeps: its core session state and the next request id.
Admission and completion advance it under one mutex, so the pure session is
never observed between an accepted entry and the shell handoff that runs it. -/
private structure Model (σ : Type) where
  /-- The core responder session's own state. -/
  state : σ
  /-- The id the next request receives. -/
  nextId : Nat := 0

/-- One inbound message as the core `Request`, with the model advanced by one id.

The subject must be UTF-8 to name a handler; a view that is not becomes a
conversion error and the message is dropped, because no handler can be named. A
reply that is not UTF-8 cannot name a subject and becomes `none`, which the
session refuses as its own `noReply`. The inbound header block is passed through
as metadata, never as a contract operand. -/
private def requestFor (model : Model Nats.Service.State) (message : Nats.Msg)
    (subject : String) : Nats.Service.Request :=
  { id := model.nextId
    subject
    reply := message.reply.bind (fun view => Nats.Wire.viewText? view)
    payload := message.payload.toByteArray
    headers := message.headers }

private def requestOf (model : Model Nats.Service.State) (message : Nats.Msg) :
    Except String (Nats.Service.Request × Model Nats.Service.State) :=
  match Nats.Wire.viewText? message.subject with
  | none => .error "the subject is not UTF-8"
  | some subject =>
    .ok (requestFor model message subject, { model with nextId := model.nextId + 1 })

/-- Keep a transition's state under the responder's bounded-history rule: a
completed open session with nothing pending resets to the initial state, because
the monotonic id keeps request ids fresh and the accepted-id history needs no
growth beyond the pending window. -/
private def keepState (current : Model Nats.Service.State) (next : Nats.Service.State) :
    Model Nats.Service.State :=
  { current with
      state :=
        if next.pending.isEmpty &&
            current.state.phase = Nats.Service.Session.Phase.open then
          {}
        else next }

/-- The wildcard session's form of the same bounded-history rule. Its accepted
ids are the only per-request history it keeps, and the responder's id remains
monotonic across a reset, so the initial state is again a safe reset point. -/
private def keepWildcardState (current : Model Nats.Service.Wildcard.State)
    (next : Nats.Service.Wildcard.State) : Model Nats.Service.Wildcard.State :=
  { current with
      state :=
        if next.pending.isEmpty &&
            current.state.phase = Nats.Service.Wildcard.Session.Phase.open then
          {}
        else next }

/-- Retire one exact entry without an answer: the session's own no-answer
transition, under the responder's bounded-history rule. -/
private def exactRetire (service : Nats.Service.Service)
    (current : Model Nats.Service.State) (id : Nat) : Model Nats.Service.State :=
  let released := Nats.Service.Session.step service current.state (.complete id none)
  keepState current released.state

/-- Retire one accepted entry from the core session without an answer.

A completion of an id that is not pending is the session's own `stale` refusal
and leaves the state unchanged, and a retired id is never accepted again because
the responder's ids are monotonic. The transition is therefore idempotent: a
handler failure and an abrupt cancellation that race over one entry apply the
same retirement, and a publication that already completed the entry is left as
it stands. -/
private def releasePending {σ : Type} (retire : Model σ → Nat → Model σ)
    (model : Std.Mutex (Model σ)) (id : Nat) : IO Unit :=
  model.atomically do
    let current ← get
    set (retire current id)

/-- One admitted message: the handler's request value and the id of the core
entry that releases it if the shell refuses the handoff. -/
private structure Admitted (Req : Type) where
  /-- What the route's handler receives. -/
  request : Req
  /-- The core entry `Session.step` scheduled for this message. -/
  id : Nat

/-- Admit one message for the `IO` route: the core session schedules the entry
and the handler receives that exact `Pending`. A scheduled entry is added to
the handoff count in the same critical section as the session transition, so a
concurrent drain either waits for that handoff or refuses the request outright.

The registration the message was read from does not affect the decision: an
exact key matches only itself, so no two of this route's subscriptions receive
one arrival. -/
private def ioAdmit (service : Nats.Service.Service) (model : Std.Mutex (Model Nats.Service.State))
    (handoffs : LeanIn.Task.Sync.WaitGroup) (_registration : String) (message : Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Option (List (Admitted Request))) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
    model.atomically do
      let current ← get
      match requestOf current message with
      | .error _ => return none
      | .ok (request, advanced) =>
        let outcome := Nats.Service.Session.step service current.state (.request request)
        set { advanced with state := outcome.state }
        match outcome.scheduled with
        | none => return none
        | some pending =>
          LeanIn.Task.Sync.WaitGroup.add handoffs
          return some [{ request := pending, id := pending.id }])

/-- A handler or publication fault in words. -/
private def faultText : LeanIn.Async.Service.Fault ClientError → String
  | .handler error => s!"the service handler failed: {error}"
  | .publish error => s!"the service publication failed: {error.message}"

/-- One parked fault reader: the computation's cancellation token, the context
its retry is delivered under, and the retry itself.

The token is what makes a waiter a wake rather than a handoff. The retry is
delivered as an `Item.ofDeferred`, whose step is stamped with this token, so a
reader that a deadline cancelled has its retry skipped by the executor before it
runs: the reader takes no fault, and the queue keeps every fault it had not
already handed to a live step. -/
private structure FaultWaiter where
  /-- The waiting computation's cancellation token. -/
  token : LeanIn.Task.Cancel
  /-- The waiting computation's context; a delivery re-binds its route at the
  worker that fires the retry. -/
  ctx : LeanIn.Task.Ctx
  /-- The retry: the waiting read's continuation, which inspects the queue
  again. -/
  retry : LeanIn.Task.Ctx → IO Unit

/-- What one inspection of the fault queue found. -/
private inductive FaultRead
  /-- The oldest queued fault, already removed from the FIFO. -/
  | fault (text : String)
  /-- The queue is closed and has nothing left to read. -/
  | ended
  /-- The queue is open and empty, and this reader is registered as a waiter. -/
  | parked

/-- The fault queue's guarded state: the FIFO's two halves, the closed bit, and
the readers parked for a wake.

The FIFO keeps its oldest fault at the head of `front` and its newest at the head
of `back`, so appending is one cons and removing is one cons except when `front`
empties, which reverses `back` once. Neither operation copies the other list, so
the queue is unbounded without the quadratic cost a single list would pay at one
end. -/
private structure FaultState where
  /-- The FIFO's read side, the oldest queued fault at the head. -/
  front : List String := []
  /-- The FIFO's write side, the newest queued fault at the head. -/
  back : List String := []
  /-- `close` was called: later reports are refused and the end is observable. -/
  closed : Bool := false
  /-- The parked readers, newest registration first. -/
  waiters : List FaultWaiter := []

/-- The responder's fault queue: everything the fault paths reported, in order,
and the readers waiting for one.

The queue exists because a fault read must survive its own cancellation. The
faults live in the FIFO and the wakes are separate hints: a producer appends the
fault and then schedules each parked reader whose computation is still live; the
reader's retry inspects the queue again and is what dequeues. A wake whose step
is skipped therefore costs nothing and takes nothing, because nothing was
transferred to it, and the fault stays at the head of the FIFO for the next live
reader. A reader cancelled while it is parked leaves at most one stale entry,
which the next report or close drops from the waiter list instead of waking. -/
private structure FaultQueue where
  /-- The FIFO, its closed bit and its parked readers. -/
  state : Std.Mutex FaultState
  /-- The shared route a wake is delivered on. A report may be issued from a
  handler's completion callback or from a finalizer's `IO` step, so the delivery
  takes the inject rather than any one worker's queue. -/
  push : LeanIn.Task.Item → BaseIO Unit

namespace FaultQueue

/-- Create an empty, open queue whose wakes take `push`. -/
private def new (push : LeanIn.Task.Item → BaseIO Unit) : IO FaultQueue :=
  return { state := ← Std.Mutex.new ({} : FaultState), push }

/-- The parked readers whose computations are still live.

A dying waiter is discovered here, under the state lock, by the same
`Cancel.isSet` read the runtime's own waiter lists use. Pruning is garbage
collection rather than a correctness step: a waiter that dies after this read
has its retry skipped by the executor, which loses nothing because a wake
transfers nothing. -/
private def liveWaiters {m : Type → Type} [Monad m] [MonadLiftT BaseIO m]
    (waiters : List FaultWaiter) : m (List FaultWaiter) :=
  waiters.filterM fun waiter => do
    let gone ← liftM (waiter.token.isSet : BaseIO Bool)
    return !gone

/-- Deliver one retry per waiter, outside the state lock: each is stamped with
its own token, so the executor decides whether it runs. -/
private def wake (queue : FaultQueue) (waiters : List FaultWaiter) : IO Unit :=
  for waiter in waiters do
    queue.push (LeanIn.Task.Item.ofDeferred waiter.ctx waiter.retry)

/-- Append one fault and wake the parked readers.

The append and the waiter handoff are one critical section, so a fault appended
concurrently with a reader's inspection is either found by that inspection or
wakes the waiter it registered. The wake delivery happens after the lock is
released: scheduling under the state lock would nest it inside another
primitive's critical section. A report after the close is dropped rather than
thrown, because the queue is the responder's own sink and a fault that arrives
after its end has no reader to name it to. -/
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

/-- Close the queue and wake every parked reader.

A reader woken by the close finds the faults queued before it and only then the
end, so the close loses nothing that was already reported. Reports after it are
refused and enqueue nothing. Idempotent: the second call finds the bit set and
wakes no one a second time. -/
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

/-- Inspect the fault queue, parking `retry` as this reader's wake when the
queue is open and empty.

The check and the registration are one critical section, so a fault a producer
appends concurrently is either dequeued here or wakes the waiter registered
here; there is no window in which both miss it. The inspection runs inside the
reader's own step, so the dequeue happens only for a computation the executor
still runs: a cancelled reader's step is skipped before it reaches the FIFO, and
a woken reader that finds the fault taken by a concurrent reader simply parks
again. -/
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

/-- The fault read's loop: take a queued fault, observe the end, or register and
return from the step.

A parked round ends the step here, so the read has exactly one path forward: the
single wake the producer took for the registration. Each wake re-inspects the
queue, and a wake that finds nothing (the fault was taken by a concurrent
reader, or the queue is still open) registers again instead of reporting a fault
it never saw. Because nothing is ever handed to a wake, a reader that a deadline
cancelled leaves the fault queued for the next live reader. -/
private partial def awaitFaultStep (queue : FaultQueue)
    (k : Option String → LeanIn.Task.Ctx → IO Unit) (ctx : LeanIn.Task.Ctx) :
    IO Unit := do
  match ← takeOrPark queue ctx (fun ctx' => awaitFaultStep queue k ctx') with
  | .fault text => k (some text) ctx
  | .ended => k none ctx
  | .parked => pure ()

/-- Read fault after fault: each step either returns the next queued fault, the
end of a closed and drained queue, or parks for a report's wake. The queued
faults are read in the order they were reported. -/
private def awaitFault (queue : FaultQueue) :
    LeanIn.Task.Async (Option String) :=
  ⟨awaitFaultStep queue⟩

/-! ## Handler failures and the fault fence

The shell settles an entry's outstanding-work unit *before* it invokes
`onFault`, so a drain that waits only the shell's group can return in the window
between that settlement and the callback. The fence is a second wait group: a
path that can produce a fault enters it before the settlement that can produce
it, and the callback leaves it after reporting. A waiter therefore observes
every callback the settled units could still produce. Once the shell drain
returns, no path that can still report a fault can enter the fence; a late
failure of an entry that cancellation already settled enters only to have the
shell drop it, and reports nothing.

A handler failure is also a core transition: the exact accepted entry is retired
from the lifecycle registry and with `Session.step … (.complete id none)` before
the failure is forwarded, so a request with no answer cannot stay pending and
hold the session's drain open. -/

/-- Enter the fault fence before the settlement that can produce a fault. -/
private def faultEnter (fence : LeanIn.Task.Sync.WaitGroup) : IO Unit :=
  LeanIn.Task.Sync.WaitGroup.add fence

/-- Leave the fault fence once the callback it protects has reported. -/
private def faultLeave (fence : LeanIn.Task.Sync.WaitGroup) : IO Unit :=
  LeanIn.Task.Sync.WaitGroup.done fence

/-- Wait until every fault callback the settled units could produce has reported. -/
private def faultWait (fence : LeanIn.Task.Sync.WaitGroup) :
    LeanIn.Task.EAsync ClientError Unit :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait fence)

/-- Wrap one route's handler: a handler failure retires the exact accepted entry
from the lifecycle registry and the core session, and the shell's fault callback
runs inside the fence.

The per-run flag separates a failure, where no answer transition happened and
this wrapper owns the retirement, from a late exception after a completion was
delivered, where the success and publication path owns it. A thrown error that
arrives before a completion is forwarded as `done.fail`, so it takes the same
retirement and the same fence as the handler's own failure callback. -/
private def fencedHandler {Req Res : Type} (fence : LeanIn.Task.Sync.WaitGroup)
    (handler : LeanIn.Async.Service.Handler Req Res)
    (idOf : Req → Nat) (retire : Nat → IO Unit) :
    LeanIn.Async.Service.Handler Req Res where
  run := fun push accepted done => do
    let id := idOf accepted.payload.payload
    let completed ← IO.mkRef false
    let failCompletion (error : IO.Error) : IO Unit := do
      let answered ← completed.modifyGet fun seen => (seen, true)
      if !answered then retire id
      faultEnter fence
      try
        done.fail error
      finally
        faultLeave fence
    try
      handler.run push accepted
        { done := fun answer => do
            completed.set true
            done.done answer
          fail := failCompletion }
    catch error =>
      failCompletion error

/-- The dispatch queue's capacity. `Service.accept` never parks: a full queue is
reported as `.full` and the serving loop releases the entry it had admitted. -/
private def dispatchCapacity : Nat := 64

/-- The accepted entries the servicing loops still hold for the lifecycle they
serve. `retired` is set when that lifecycle ends: an entry admitted after that
point is cancelled at once, so a close that races the handoff cannot leave work
behind the cancellation swept. -/
private structure AcceptedEntries where
  /-- Whether the lifecycle these entries belong to has ended. -/
  retired : Bool := false
  /-- The outstanding entries, by their core request id. -/
  entries : List (Nat × LeanIn.Async.Service.Entry) := []
  /-- Ids whose answer publication or failure settlement began before the
  accepted entry was registered. Such an entry is no longer cancellable, so
  registration consumes the id instead of recording a handle no sweep could
  use. -/
  begun : List Nat := []

/-- Keep one accepted entry under the responder's lifecycle.

An entry admitted after the lifecycle ended is cancelled immediately rather than
recorded: no later finalizer will run for it, and settling it is what keeps the
abrupt close from stranding the shell's outstanding count. A cancellation that
succeeds means the shell no longer owns the entry's answer transition, so its
core pending id is retired here; a `false` result means the success or failure
publication path already owns that transition and must not be pre-empted. -/
private def AcceptedEntries.register {Req Res : Type}
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries) (release : Nat → IO Unit) (id : Nat)
    (entry : LeanIn.Async.Service.Entry) : IO Unit := do
  let late ← entries.atomically do
    let current ← get
    if current.retired then
      return some entry
    else if current.begun.contains id then
      set { current with begun := current.begun.filter fun other => other != id }
      return none
    else
      set { current with entries := (id, entry) :: current.entries }
      return none
  match late with
  | some entry =>
    if ← LeanIn.Async.Service.Entry.cancel shell entry then release id
  | none => pure ()

/-- Forget one entry once its answer publication or failure settlement begins.
Such a path cannot be cancelled, so the entry no longer needs a lifecycle handle;
the shell keeps counting that path to its own settlement. Settlement can begin
before the accepting loop has registered the entry, so an id that is not present
yet is remembered and consumed by that registration. -/
private def AcceptedEntries.beginSettlement (entries : Std.Mutex AcceptedEntries)
    (id : Nat) : IO Unit :=
  entries.atomically do
    let current ← get
    if current.retired then
      set current
    else if current.entries.any fun pair => pair.1 == id then
      set { current with entries := current.entries.filter fun pair => pair.1 != id }
    else
      set { current with begun := id :: current.begun }

/-- Cancel every accepted entry the finalizer still holds.

This is the adapter's abrupt-exit rule: the client ended, so no answer can be
published on it, and settling each running entry is what lets the finalizer's
shell drain return instead of waiting for a handler whose answer has nowhere to
go. Each entry is cancelled once; the registry is retired and cleared before the
cancellations, so a concurrent registration cancels itself rather than escaping
the sweep. A successful cancellation transfers the entry's core transition to
this sweep, so its pending id is retired without an answer; a refused
cancellation means a publication already owns that transition. -/
private def AcceptedEntries.cancelAll {Req Res : Type}
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries) (release : Nat → IO Unit) : IO Unit := do
  let held ← entries.atomically do
    let current ← get
    set { current with retired := true, entries := [], begun := [] }
    return current.entries
  for (id, entry) in held do
    if ← LeanIn.Async.Service.Entry.cancel shell entry then release id

/-- Reveal a computation's typed failure as its `Except` value, so a serving
loop can classify it without a second error channel. -/
private def capture {ε α : Type} (a : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-! ## The bounded seams (test-only)

Two environment gates hold a boundary for the service contract scenarios; both
are unset in every ordinary run, so those paths pass straight through. With
`NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE=hold`, the serving loop signals `entered`
on `NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE` after the core session scheduled the
entry and before the shell accepts it, and waits for `released`. With
`NATS_LEANIN_SERVICE_WITHDRAW_TEST_MODE=hold`, a successful subscription
withdrawal writes `entered` once on `NATS_LEANIN_SERVICE_WITHDRAW_TEST_ENTERED`
after the client's `UNSUB` write completed and before the start can return, and
waits for `released` on `NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED`. The driver
owns `RELEASED` and that value is terminal: an entry after a release returns
immediately instead of waiting again.

The two held boundaries are in-process instead: the C7 drain fixture
arms `NatsTransport.S3Gate` before `startMachine`, and `startMachine`
consumes that one-shot registration through `startWith`. The armed
gate's `publicationEntered`/`publicationRelease` cells hold each real
publication write, and its `faultEntered`/`faultRelease` cells hold the
publication-fault callback after the fault is reported and before the fence
leaves. An ordinary start has no armed gate, so both paths pass straight
through. Each wait is bounded so a missing release cannot hang the process.
These are the service's own seams, not network backpressure; the Client's close
and drain seams are the established pattern. -/

/-- Read one seam environment variable. -/
private def seamValue (name : String) :
    LeanIn.Task.EAsync ClientError (Option String) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.getEnv name))

/-- Poll one release seam until it is `released`, or the bound expires. The
wait parks on the live clock rather than occupying a carrier. -/
private partial def awaitSeamRelease (clock : LeanIn.Runtime.Clock) (name : String)
    (remaining : Nat) : LeanIn.Task.EAsync ClientError Unit := do
  if remaining == 0 then pure ()
  else
    match ← seamValue name with
    | some "released" => pure ()
    | _ =>
      LeanIn.Task.EAsync.ofAsync
        (LeanIn.Runtime.sleep clock (Std.Time.Millisecond.Offset.ofNat 1))
      awaitSeamRelease clock name (remaining - 1)

/-- Hold one real publication attempt when the contract driver armed a gate.

The carrier signals `publicationEntered`, then parks on `publicationRelease`
under a 20 s watchdog; the timeout cancels the acquire, so a cancelled
publication takes no release permit. An ordinary start has no armed gate, so
this is one match and no waiting. -/
private def holdPublication (gate? : Option NatsTransport.Gate)
    (clock : LeanIn.Runtime.Clock) : LeanIn.Task.EAsync ClientError Unit := do
  match gate? with
  | none => pure ()
  | some gate => do
    let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (LeanIn.Task.Sync.Semaphore.release gate.publicationEntered push))
    let _ ← LeanIn.Task.EAsync.ofAsync
      (LeanIn.Runtime.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 20000)
        (LeanIn.Task.Sync.Semaphore.acquire gate.publicationRelease))
    pure ()

/-- Hold one admitted entry before the shell accepts it when the service was
started under the handoff test mode. The core session has already scheduled the
entry and the admission count already includes it, so this is exactly the
admitted-to-shell handoff boundary a drain must wait for. With the mode unset
this is one boolean check and no waiting. -/
private def holdHandoff (handoffHold : Bool) (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync ClientError Unit := do
  if handoffHold then
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (Std.Async.System.setEnvVar "NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE" "entered"))
    awaitSeamRelease clock "NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE" 20000
  else pure ()

/-- Hold one successful subscription withdrawal when the service runs under the
withdrawal test mode. The hold sits after the client's `UNSUB` write completed
and before the caller can return, so a driver that releases it only after the
peer parsed that `UNSUB` observes the withdrawal ahead of the start's return.
Entry is one-shot on `..._ENTERED`; the driver's `..._RELEASED` is terminal and
this path never writes it, so a delayed entry after a release returns
immediately instead of waiting again. With the mode unset this is one
environment read and no waiting. -/
private def holdWithdrawal : LeanIn.Task.EAsync ClientError Unit := do
  match ← seamValue "NATS_LEANIN_SERVICE_WITHDRAW_TEST_MODE" with
  | some "hold" => do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (Std.Async.System.setEnvVar "NATS_LEANIN_SERVICE_WITHDRAW_TEST_ENTERED" "entered"))
    match ← seamValue "NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED" with
    | some "released" => pure ()
    | _ => do
      let hooks ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new)
      awaitSeamRelease (LeanIn.Runtime.Clock.live hooks)
        "NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED" 20000
  | _ => pure ()

/-- One wire publication a transition emitted: the subject, the optional header
block and the payload bytes. -/
private structure Publication where
  /-- The subject the response is published to. -/
  subject : String
  /-- The response's header block, when it carries one. -/
  headers : Option Nats.Headers.HeaderBlock
  /-- The response's payload bytes. -/
  bytes : Nats.Wire.Bytes
/-- Poll the fault gate's release cell until it yields a permit, or the bound
expires. The fault callback is an `IO` task, so this polls `tryAcquire` with a
1 ms sleep; a missing driver release cannot strand the fence. -/
private partial def awaitFaultGateRelease (gate : NatsTransport.Gate)
    (remaining : Nat) : IO Unit := do
  if remaining == 0 then pure ()
  else
    if ← LeanIn.Task.Sync.Semaphore.tryAcquire gate.faultRelease then pure ()
    else do
      IO.sleep 1
      awaitFaultGateRelease gate (remaining - 1)

/-- Report one publication fault and leave its fault fence, detaching that work
when the contract driver armed a gate.

With a gate, a dedicated task reports the fault on its queue, signals
`faultEntered` through the captured shared push, and polls `faultRelease` for at
most 20,000 ms before it leaves the fence in a `finally`; the callback returns as
soon as that task is dispatched, so the carrier that invoked it stays runnable
while the fence is still held. Without a gate this is the original inline report
followed by the fence leave. -/
private def reportPublishFault (faults : FaultQueue)
    (fault : LeanIn.Async.Service.Fault ClientError)
    (fence : LeanIn.Task.Sync.WaitGroup)
    (gate? : Option NatsTransport.Gate)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  match gate? with
  | some gate => do
    let _ ← IO.asTask (do
        try
          FaultQueue.report faults (faultText fault)
          LeanIn.Task.Sync.Semaphore.release gate.faultEntered push
          awaitFaultGateRelease gate 20000
        finally
          faultLeave fence)
      _root_.Task.Priority.dedicated
    pure ()
  | none => do
    FaultQueue.report faults (faultText fault)
    faultLeave fence

/-- One message a handler queued while it ran: the subject to publish on and the
payload bytes, retained rather than copied. -/
private structure QueuedPublish where
  /-- The subject the handler asked for. -/
  subject : String
  /-- The payload bytes the handler asked for. -/
  payload : Nats.Wire.Bytes

/-- One handler invocation's queued publications, newest first.

The publisher a handler receives appends under the queue's lock and returns;
the publication path drains the queue once, in append order, after the handler
has returned its answer. -/
private structure PublishQueue where
  /-- The queued publishes, newest first. -/
  queued : Std.Mutex (List QueuedPublish)

namespace PublishQueue

/-- An empty queue. -/
private def new : IO PublishQueue :=
  return { queued := ← Std.Mutex.new ([] : List QueuedPublish) }

/-- Append one message to be published after the handler's answer. -/
private def append (queue : PublishQueue) (subject : String)
    (payload : Nats.Wire.Bytes) : IO Unit :=
  queue.queued.atomically do
    let entries ← get
    set ({ subject := subject, payload := payload } :: entries)

/-- Take every queued message in append order, leaving the queue empty. -/
private def drain (queue : PublishQueue) : IO (List QueuedPublish) :=
  queue.queued.atomically do
    let entries ← get
    set ([] : List QueuedPublish)
    return entries.reverse

end PublishQueue

/-- One handler's result on the publisher-aware route: the exact accepted
`Pending`, the typed `Answer` computed for it, and the messages the handler
queued while it ran.

The queue travels with the answer so the publication path can flush it in order
before it completes the entry; nothing else can observe or drain it. -/
private structure PublishingReply where
  /-- The core entry this answer completes. -/
  pending : Nats.Service.Pending
  /-- The answer for exactly that entry. -/
  answer : Nats.Service.Answer pending.handler.contract pending.payload
  /-- The messages the handler queued during this invocation. -/
  queued : PublishQueue

/-- The publisher-aware `IO` route: the core handler's `respondWithPublish` runs
as one executor step with a per-invocation queue behind the publisher it is
given.  Each call appends the subject and payload and returns at once; the
queued messages travel back with the answer so the publication path can flush
them before it completes the entry. -/
private def publishingHandler : LeanIn.Async.Service.Handler Request PublishingReply :=
  LeanIn.Async.Service.Handler.io fun accepted => do
    let pending := accepted.payload.payload
    let queued ← PublishQueue.new
    let answer ← pending.handler.respondWithPublish
      (fun subject payload => queued.append subject payload)
      pending.payload pending.headers pending.accepted
    pure { pending := pending, answer := answer, queued := queued }

/-- Apply one accepted entry's completion and publish the effects it emitted.

The completion is the route's own transition on the exact entry the handler ran
for, under the model mutex, so the entry's own proof is what ties the published
response to its contract. The lock is released before the client write, so a
stalled publication cannot stop other requests from being admitted or
completed. A refused or failed write enters the fault fence before that failure
is returned to the shell, because the shell settles the entry and only then
invokes the fault callback. -/
private def publishAnswer {σ Res : Type} (client : Client)
    (complete : Model σ → Res → Model σ × List Publication)
    (replyId : Res → Nat)
    (model : Std.Mutex (Model σ)) (entries : Std.Mutex AcceptedEntries)
    (fence : LeanIn.Task.Sync.WaitGroup)
    (gate? : Option NatsTransport.Gate) (seamClock : LeanIn.Runtime.Clock) :
    Res → LeanIn.Task.EAsync ClientError Unit :=
  fun reply => do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (AcceptedEntries.beginSettlement entries (replyId reply)))
    let outcome ← capture do
      let publications ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        model.atomically do
          let current ← get
          let (next, publications) := complete current reply
          set next
          return publications)
      for publication in publications do
        holdPublication gate? seamClock
        Nats.Transport.LeanIn.Client.publish client publication.subject
          publication.bytes publication.headers
    match outcome with
    | .ok () => pure ()
    | .error error => do
      -- The shell settles the entry and only then calls `onFault`; entering the
      -- fence before the failure is returned keeps a concurrent drain from
      -- closing the fault queue ahead of that callback.
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (faultEnter fence))
      throw error

/-- Release one admitted entry the shell refused without an answer, then report
the refusal. The route's own no-answer transition retires the scheduled id; the
fault names why the caller receives no response. -/
private def refuseAdmission (release : Nat → IO Unit) (faults : FaultQueue)
    (id : Nat) (message : String) : IO Unit := do
  release id
  FaultQueue.report faults message

/-- Complete one admitted-to-shell handoff exactly once.

The first call retires the core pending id only when the shell never took the
entry, then decrements the handoff count. Later calls are no-ops, so an error
after the shell accepted the entry cannot release the core transition the
handler and publication path owns, and cannot decrement the count twice. The
`finally` is what makes the decrement run even when the release itself fails. -/
private def handoffFinish (release : Nat → IO Unit)
    (handoffs : LeanIn.Task.Sync.WaitGroup) (settled : IO.Ref Bool)
    (releaseId : Option Nat) : IO Unit := do
  let first ← settled.modifyGet fun done => (!done, true)
  if first then
    try
      match releaseId with
      | some id => release id
      | none => pure ()
    finally
      LeanIn.Task.Sync.WaitGroup.done handoffs

/-- Release one admission the handoff will never reach and retire its handoff
unit. A message that fanned out to several handlers is admitted in one critical
section, so a failure partway through its handoff must settle the rest rather
than strand them in the pending count. -/
private def abandonAdmission (release : Nat → IO Unit)
    (handoffs : LeanIn.Task.Sync.WaitGroup) (id : Nat) : IO Unit := do
  try release id
  finally LeanIn.Task.Sync.WaitGroup.done handoffs

/-- Release every admission one failed handoff left unprocessed. -/
private partial def abandonAll {α : Type} (release : Nat → IO Unit)
    (handoffs : LeanIn.Task.Sync.WaitGroup) :
    List (Admitted α) → LeanIn.Task.EAsync ClientError Unit
  | [] => pure ()
  | admitted :: rest => do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (abandonAdmission release handoffs admitted.id))
    abandonAll release handoffs rest

/-- Hand one admitted entry to the shell, releasing it if the shell refuses it.

The admission is counted before this handoff, so a concurrent drain waits for
it to finish instead of shell-draining past it. A `.full` or `.closed` refusal
means the shell did not take the request, so the admission is released with the
route's own no-answer completion and the fault names the refusal: the caller
times out, and no accepted work is stranded. An error in the handoff releases
the admission when the shell never took it and always decrements the count
before the error propagates. -/
private def acceptAdmission {Req Res : Type}
    (handoffs : LeanIn.Task.Sync.WaitGroup)
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries)
    (faults : FaultQueue) (release : Nat → IO Unit)
    (handoffHold : Bool) (seamClock : LeanIn.Runtime.Clock)
    (admitted : Admitted Req) : LeanIn.Task.EAsync ClientError Unit := do
  let settled ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.mkRef false))
  let shellOwns ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.mkRef false))
  let finish (releaseId : Option Nat) : LeanIn.Task.EAsync ClientError Unit :=
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (handoffFinish release handoffs settled releaseId))
  let handoff : LeanIn.Task.EAsync ClientError Unit := do
    holdHandoff handoffHold seamClock
    match ← LeanIn.Task.EAsync.ofAsync
        (LeanIn.Async.Service.accept shell admitted.request) with
    | .accepted entry =>
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (shellOwns.set true))
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
        (AcceptedEntries.register shell entries release admitted.id entry))
      finish none
    | .full =>
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
        (refuseAdmission release faults admitted.id
          "the service dispatch queue was full; the request was released without an \
answer"))
      finish none
    | .closed =>
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
        (refuseAdmission release faults admitted.id
          "the service stopped accepting requests; the request was released without an \
answer"))
      finish none
  match ← capture handoff with
  | .ok () => pure ()
  | .error error =>
    let owns ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (shellOwns.get))
    finish (if owns then none else some admitted.id)
    throw error

/-- Hand every entry one admitted message fanned out to the shell, in order.

A route that dispatches one message to several handlers admits them together;
this loop is what hands each to the shell. When one handoff fails the entries
after it were admitted and counted but were never handed over, so their ids are
released before the failure propagates. -/
private partial def handoffAll {Req Res : Type}
    (handoffs : LeanIn.Task.Sync.WaitGroup)
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries)
    (faults : FaultQueue) (release : Nat → IO Unit)
    (handoffHold : Bool) (seamClock : LeanIn.Runtime.Clock) :
    List (Admitted Req) → LeanIn.Task.EAsync ClientError Unit
  | [] => pure ()
  | admitted :: rest => do
    match ← capture (acceptAdmission handoffs shell entries faults release handoffHold
        seamClock admitted) with
    | .ok () =>
      handoffAll handoffs shell entries faults release handoffHold seamClock rest
    | .error error => do
      abandonAll release handoffs rest
      throw error

/-- Serve one subscription until the client ends it.

An inbound message is admitted by the route's `admit`, which is told the pattern
this reading subscription was registered with, and every entry it scheduled is
handed to the shell in order. A request the session refuses is dropped
silently, which is the model's protocol behaviour. -/
private partial def serve {Req Res : Type}
    (handoffs : LeanIn.Task.Sync.WaitGroup)
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries)
    (admit : String → Nats.Msg →
      LeanIn.Task.EAsync ClientError (Option (List (Admitted Req))))
    (faults : FaultQueue) (release : Nat → IO Unit)
    (handoffHold : Bool) (seamClock : LeanIn.Runtime.Clock)
    (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit := do
  match ← capture (Nats.Transport.LeanIn.Subscription.next subscription) with
  | .error error =>
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (FaultQueue.report faults s!"the service subscription failed: {error.message}"))
  | .ok none => pure ()
  | .ok (some message) =>
    match ← admit (Nats.Transport.LeanIn.Subscription.subject subscription) message with
    | none =>
      serve handoffs shell entries admit faults release handoffHold seamClock subscription
    | some admitted =>
      handoffAll handoffs shell entries faults release handoffHold seamClock admitted
      serve handoffs shell entries admit faults release handoffHold seamClock subscription

/-- Count one serving loop's end; `true` only for the last one.

The lifecycle starts with one unit per subscription, so the finalizer runs
exactly once, after every loop has stopped reading its subscription and has
reported the faults that end could produce. -/
private def finishLoop (lifecycle : Std.Mutex Nat) : IO Bool :=
  lifecycle.atomically do
    let remaining ← get
    if remaining == 0 then
      return false
    else
      let next := remaining - 1
      set next
      return next == 0

/-- The one finalizer, after every serving loop has ended.

It stops the core session, cancels the entries the loops still held (retiring
each id whose cancellation succeeded from the core session), waits the shell's
accepted work, then waits the fault fence and closes the queue. The fence is
what makes the close safe: the shell settles an entry before it invokes the
callback, so waiting the shell alone could close the queue in that window and
drop a fault the test reads as queued. A fault queued before the close stays
readable, and no producer can report one afterwards. -/
private def finalize {Req Res : Type} (drainState : IO Unit)
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries) (fence : LeanIn.Task.Sync.WaitGroup)
    (faults : FaultQueue) (release : Nat → IO Unit) :
    LeanIn.Task.EAsync ClientError Unit := do
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO drainState)
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (AcceptedEntries.cancelAll shell entries release))
  LeanIn.Task.EAsync.ofAsync (LeanIn.Async.Service.drain shell)
  faultWait fence
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (FaultQueue.close faults))

/-- Serve one subscription, then let the last loop run the finalizer.

A loop ends when the client ends the subscription — the abrupt route — so the
answers the entries it still holds would have carried can no longer be published
on that client. The per-loop cancellation it used to perform is now the one
finalizer's: it must run after *every* subscription's loop has ended, because a
close retires the shared registry and only then can no other subscription admit
or report. An ordinary graceful drain does not end a subscription: it refuses
admission and waits, so the entries it accepted reach their own publication and
no finalizer runs. -/
private def serveGuarded {Req Res : Type}
    (handoffs : LeanIn.Task.Sync.WaitGroup)
    (shell : LeanIn.Async.Service.Service Req Res ClientError)
    (entries : Std.Mutex AcceptedEntries)
    (admit : String → Nats.Msg →
      LeanIn.Task.EAsync ClientError (Option (List (Admitted Req))))
    (faults : FaultQueue) (release : Nat → IO Unit)
    (handoffHold : Bool) (seamClock : LeanIn.Runtime.Clock)
    (lifecycle : Std.Mutex Nat) (finalizer : LeanIn.Task.EAsync ClientError Unit)
    (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit := do
  try
    serve handoffs shell entries admit faults release handoffHold seamClock subscription
  catch error =>
    if ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (finishLoop lifecycle)) then
      finalizer
    throw error
  if ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (finishLoop lifecycle)) then
    finalizer

/-- The first bundle whose core handler owns `subject`. -/
private def lookupBundle {Env : Type} (bundles : List (MachineHandler Env))
    (subject : String) : Option (MachineHandler Env) :=
  match bundles with
  | [] => none
  | bundle :: rest =>
    if bundle.handler.subject = subject then some bundle else lookupBundle rest subject

/-- A bundle returned by `lookupBundle` owns the subject it was found for. -/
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

/-- The core service a machine entry serves: each subject routes to the handler
of the first bundle that owns it. Building the service from the same bundles the
machines are bound to is what makes the handler equality at admission a real
one. -/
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

/-- Admit one message for the machine route.

The bundle owning the subject is selected, the core's own admission predicates
are read (open phase, a fresh id, a reply subject, and the contract's `accepts`),
and `Session.step` performs the transition. `Session.request_adds_one_pending`
then states that the scheduled entry carries that bundle's handler, so the
`MachineRequest` pairs the exact `Pending` with the bundle and a real equality
rather than a cast between unrelated contracts.

The predicates are read only to instantiate that core theorem: a failing one
admits nothing and leaves the state as the session's own refusal would, and
`Session.step` remains the transition that schedules the entry. A scheduled
entry is added to the handoff count in the same critical section as the session
transition, so a concurrent drain waits for the handoff.

The registration the message was read from is ignored for the same reason the
`IO` route ignores it: this route is exact-key, so no two of its subscriptions
receive one arrival. -/
private def machineAdmit {Env : Type} (bundles : List (MachineHandler Env))
    (model : Std.Mutex (Model Nats.Service.State))
    (handoffs : LeanIn.Task.Sync.WaitGroup)
    (_registration : String)
    (message : Nats.Msg) :
    LeanIn.Task.EAsync ClientError
      (Option (List (Admitted (MachineRequest Env)))) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
    model.atomically do
      let current ← get
      match Nats.Wire.viewText? message.subject with
      | none => return none
      | some subject =>
        let request := requestFor current message subject
        -- The id advances for every well-formed message, refused or not, so
        -- the responder's ids stay monotonic exactly as the `IO` route's do.
        let advanced : Model Nats.Service.State :=
          { current with nextId := current.nextId + 1 }
        set advanced
        match hlookup : lookupBundle bundles subject with
          | none => return none
          | some bundle =>
            match hreply : request.reply with
            | none => return none
            | some reply =>
              if hphase : current.state.phase = Nats.Service.Session.Phase.open then
                if hseen : request.id ∈ current.state.seenIds then
                  return none
                else
                  if haccepted : bundle.handler.contract.accepts request.payload = true then
                    let outcome :=
                      Nats.Service.Session.step (machineService bundles) current.state
                        (.request request)
                    set { advanced with state := outcome.state }
                    match hstep : outcome.scheduled with
                    | none => return none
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
                      LeanIn.Task.Sync.WaitGroup.add handoffs
                      return some
                        [{ request := { pending := pending
                                        bundle := bundle
                                        handler_eq := hhandler }
                           id := pending.id }]
                  else
                    return none
              else
                return none)

namespace Responder

/-- The operations behind a responder, kept in a private spec so the public type
has no public eliminator: no `casesOn` can hand out the client, the fault queue,
or the drain computation behind an instance. -/
private structure ResponderImpl where
  /-- The client the responder serves on. -/
  client : Client
  /-- Faults the handler and publication paths reported, in order. -/
  faults : FaultQueue
  /-- The graceful stop: stop admitting, wait for every accepted handler and
  publication, wait the fault fence, and leave the client open. -/
  drainAction : LeanIn.Task.EAsync ClientError Unit

/-- The responder's representation and the read-only operations over it.

The type is the spec's `ty`, so the public declaration below is an abstract type:
its implementation is not exposed, and every operation a caller can perform is
one of the closures here. -/
private structure Spec where
  /-- The responder value's own type. -/
  ty : Type
  /-- Wrap an implementation as the public value. -/
  ofImpl : ResponderImpl → ty
  /-- The client the responder serves on. -/
  client : ty → Client
  /-- The graceful stop. -/
  drain : ty → LeanIn.Task.EAsync ClientError Unit
  /-- The next fault a handler or publication path reported. -/
  nextFault : ty → LeanIn.Task.Async (Option String)

private def specImpl : Spec where
  ty := ResponderImpl
  ofImpl := id
  client := fun responder => responder.client
  drain := fun responder => responder.drainAction
  nextFault := fun responder => awaitFault responder.faults

private opaque spec : Spec := specImpl

end Responder

/-- A running responder.

The caller owns the responder client and closes it when the responder is no
longer wanted; `start` leaves it open because later accepted work may still be
publishing on it. `drain` is the graceful stop and leaves that same client open
for the caller to close afterwards.

Construction is sealed: only the routes in this module make a value of this
type, and its representation and operations are the private spec above, so a
caller can read the client, wait for the drain, or read the next fault, and
nothing else. -/
def Responder : Type := (Responder.spec).ty

namespace Responder

/-- The client the responder serves on.

The caller owns this client and closes it when the responder is no longer
wanted. `start` leaves it open because later accepted work may still publish on
it, and `drain` leaves it open for the caller to close afterwards. -/
def client (responder : Responder) : Client :=
  (spec).client responder

/-- Stop admitting requests and wait until every accepted handler and its
response publication attempt have finished, then wait the fault fence.

Admission is closed under the model mutex first, so a request the serving loop
reports afterwards is refused by the core session's own draining phase and
never reaches a handler. Every request the session had already scheduled is
then waited for: the serving loop either hands the entry to the shell or
releases it after a refusal, and only once that count is zero is the shell's
accepted channel closed and its count waited. That keeps this pending while a
handler runs and, separately, while that handler's answer is being published.
The fence is waited last: the
shell settles an entry before it invokes the fault callback, so this is what
makes a fault produced by the work just awaited already reported when this
returns. The client is not closed and the subscriptions are left in place: a
request arriving after this returns is refused without an answer, and a caller
may still flush and close this same client.

There is no deadline. The fault queue stays open while the client does, and is
closed only by the finalizer after every serving loop ends, so a drain that
leaves the client open keeps the queue readable. An accepted entry an abrupt
close cancelled is already settled, so this returns without waiting for its late
completion. -/
def drain (responder : Responder) : LeanIn.Task.EAsync ClientError Unit :=
  (spec).drain responder

/-- The next fault a handler or publication path reported, or `none` once the
fault queue ends.

A handler fault carries the handler's own error text; a publication fault
carries the typed `ClientError` the response write was refused or failed with.
Reading a fault does not change the affected request: a request with no answer
settles on its own deadline either way, and the accepted entry is already
released by the time its fault is reported. The queue ends only after every
serving loop has ended and the fault fence has been waited, so a fault already
queued is returned before `none`; after the ending close no producer can report
again.

The read waits without losing a fault to its own cancellation. The waiting
computation parks on a wake that is only a hint, and the loop it continues
inspects the queue in its own step: a cancelled wait has that step skipped, so
it dequeues nothing, leaves the fault queued for the next reader, and leaves one
stale waiter entry that the next report or close prunes. A bounded read
(`Runtime.withTimeout`) therefore progresses its deadline without taking a fault
whose reader is gone, and a reader that wakes to find the fault taken by a
concurrent reader parks again rather than reporting a fault it never saw. -/
def nextFault (responder : Responder) : LeanIn.Task.Async (Option String) :=
  (spec).nextFault responder

end Responder

/-- Withdraw every subscription already made, keeping the first withdrawal that
failed.

Every claim is attempted even after one withdrawal is refused, so one failure
does not leave the remaining subscriptions behind. The first refusal is the one
returned: the earliest withdrawal the client could not complete. -/
private partial def withdrawAll (client : Client) (claimed : List Subscription)
    (firstFailure : Option ClientError) :
    LeanIn.Task.EAsync ClientError (Option ClientError) := do
  match claimed with
  | [] => pure firstFailure
  | subscription :: rest =>
    match ← capture (Nats.Transport.LeanIn.Client.unsubscribe client subscription) with
    | .ok () => do
      holdWithdrawal
      withdrawAll client rest firstFailure
    | .error error =>
      let kept := match firstFailure with
        | some _ => firstFailure
        | none => some error
      withdrawAll client rest kept

/-- Subscribe to each subject, withdrawing the claims already made if one is
refused or the route's own grammar does not accept it.

`valid` is the route's subscription grammar: the exact route accepts only publish
subjects, because a wildcard is not an exact key the service lookup matches, and
the wildcard route accepts subscription subjects. A subject the grammar refuses
is refused before it is subscribed; a service that subscribed it would receive
requests no handler can own. The claims already made are withdrawn by the same
rule as a subscription error, and a withdrawal that itself fails is returned
instead of the error that began the rollback, because a caller must not be told a
subscription is gone when it may still be live. -/
private partial def subscribeAll (client : Client) (valid : String → Bool)
    (subjects : List String) (queueGroup : Option String) (claimed : List Subscription) :
    LeanIn.Task.EAsync ClientError (List Subscription) := do
  match subjects with
  | [] => pure claimed.reverse
  | subject :: rest =>
    if valid subject then
      match ← capture (Nats.Transport.LeanIn.Client.subscribe client subject
          (queueGroup := queueGroup)) with
      | .ok subscription => subscribeAll client valid rest queueGroup (subscription :: claimed)
      | .error error =>
        match ← withdrawAll client claimed none with
        | some cleanup => throw cleanup
        | none => throw error
    else
      match ← withdrawAll client claimed none with
      | some cleanup => throw cleanup
      | none => throw (.command (.subscribeSubject subject))

/-- The subjects with repeated subscriptions removed, keeping their first order.

Each subject is subscribed once: a repeated entry would make the server deliver
every message to both subscriptions and the responder answer twice on the wire. -/
private def uniqueSubjects (subjects : List String) : List String :=
  let (kept, _) := subjects.foldl (fun (kept, seen) subject =>
    if seen.contains subject then (kept, seen)
    else (subject :: kept, subject :: seen)) ([], ([] : List String))
  kept.reverse

/-- The model operations a route shares across its public entry points: how its
core session starts, retires one unanswered entry, and stops admitting. -/
private structure ModelOps (σ : Type) where
  /-- The initial model. -/
  initial : Model σ
  /-- Retire one pending id without publishing an answer. -/
  retire : Model σ → Nat → Model σ
  /-- Stop admitting requests. -/
  drain : Model σ → Model σ

/-- Everything one route supplies to the shared executor: its model operations,
its admission, its completion transition, the id a handler's result answers, and
the grammar its subscription subjects must satisfy.

The executor, serving loop, handoff accounting, fault queue and lifecycle are the
same for every route; only these five values differ between the exact and the
wildcard route. -/
private structure Route (σ Req Res : Type) where
  /-- The route's model operations. -/
  ops : ModelOps σ
  /-- Admit one inbound message, read from the subscription whose registered
  pattern is given, into the entries it schedules. -/
  admit : Std.Mutex (Model σ) → LeanIn.Task.Sync.WaitGroup → String → Nats.Msg →
    LeanIn.Task.EAsync ClientError (Option (List (Admitted Req)))
  /-- Apply one accepted entry's completion: the next model and the wire
  publications it emitted, in order. -/
  complete : Model σ → Res → Model σ × List Publication
  /-- The pending id a handler's result answers. -/
  replyId : Res → Nat
  /-- Whether a subject may be subscribed on this route. -/
  subjectValid : String → Bool

/-- How one route settles one accepted entry's result: settle the entry,
complete or release it, and write the wire publications in order on the
responder connection. -/
private abbrev PublishRunner (σ Req Res : Type) :=
  Route σ Req Res → Client → Std.Mutex (Model σ) → Std.Mutex AcceptedEntries →
    LeanIn.Task.Sync.WaitGroup → Option NatsTransport.Gate → LeanIn.Runtime.Clock →
      Res → LeanIn.Task.EAsync ClientError Unit

/-- Apply one accepted entry's result on the publisher-aware route: flush the
messages the handler queued while it ran, then complete the entry and publish
the answer's effects.

Every queued message is written on the responder connection and awaited in
append order before the entry's completion, so the peer sees them before the
answer and the entry's transition happens only after they all succeeded. A
refused or failed write stops the remaining queued messages, retires this
entry's pending id without an answer, and enters the fault fence before the
typed error is returned, so the shell reports it as a publication fault and no
answer is published for a request whose queued publishing failed. The entry is
still pending at that point, which is why the no-answer retirement is applied
here; the answer's own completion has not run. -/
private def publishQueuedAnswer (route : Route Nats.Service.State Request PublishingReply)
    (client : Client) (model : Std.Mutex (Model Nats.Service.State))
    (entries : Std.Mutex AcceptedEntries)
    (fence : LeanIn.Task.Sync.WaitGroup)
    (gate? : Option NatsTransport.Gate) (seamClock : LeanIn.Runtime.Clock) :
    PublishingReply → LeanIn.Task.EAsync ClientError Unit :=
  fun reply => do
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (AcceptedEntries.beginSettlement entries (route.replyId reply)))
    let flush ← capture do
      let queued ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO reply.queued.drain)
      for message in queued do
        holdPublication gate? seamClock
        Nats.Transport.LeanIn.Client.publish client message.subject message.payload none
    match flush with
    | .error error => do
      -- The entry is still pending: no completion ran, so the no-answer
      -- transition retires it and the request cannot stay outstanding.
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
        (releasePending route.ops.retire model (route.replyId reply)))
      -- The shell settles the entry and only then calls `onFault`; entering the
      -- fence before the failure is returned keeps a concurrent drain from
      -- closing the fault queue ahead of that callback.
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (faultEnter fence))
      throw error
    | .ok () => do
      let outcome ← capture do
        let publications ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
          model.atomically do
            let current ← get
            let (next, publications) := route.complete current reply
            set next
            return publications)
        for publication in publications do
          holdPublication gate? seamClock
          Nats.Transport.LeanIn.Client.publish client publication.subject
            publication.bytes publication.headers
      match outcome with
      | .ok () => pure ()
      | .error error => do
        LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (faultEnter fence))
        throw error

/-- The exact session's model operations over one core service. -/
private def exactOps (service : Nats.Service.Service) : ModelOps Nats.Service.State where
  initial := { state := {} }
  retire := exactRetire service
  drain := fun current =>
    { current with state := (Nats.Service.Session.step service current.state .drain).state }

/-- Complete one exact entry with its typed answer and project the session's
publish effects to wire publications. -/
private def exactComplete (service : Nats.Service.Service) :
    Model Nats.Service.State → Reply → Model Nats.Service.State × List Publication :=
  fun current reply =>
    let completed :=
      Nats.Service.Session.completeWith service current.state reply.pending reply.answer
    (keepState current completed.state, completed.effects.filterMap fun effect =>
      match effect with
      | .publish _ subject headers bytes => some { subject, headers, bytes }
      | .closed => none)

/-- The exact-key route around one handler shape and result type. -/
private def exactRoute {Req Res : Type} (service : Nats.Service.Service)
    (toReply : Res → Reply)
    (admit : Std.Mutex (Model Nats.Service.State) → LeanIn.Task.Sync.WaitGroup →
      String → Nats.Msg → LeanIn.Task.EAsync ClientError (Option (List (Admitted Req)))) :
    Route Nats.Service.State Req Res where
  ops := exactOps service
  admit
  complete := fun current result => exactComplete service current (toReply result)
  replyId := fun result => (toReply result).pending.id
  subjectValid := Nats.isPublishSubject

/-! ## The wildcard route

The wildcard route serves `Nats.Service.Wildcard.Service` over the same executor
and serving loop. A received subject is matched against the service's own handler
list; every handler whose pattern matches receives the request as its own pending
entry, and a handler whose pattern does not match is never selected.

Registrations may overlap: one concrete subject can match several registered
patterns, and the server then delivers that request once per matching
subscription. Admission therefore owns each concrete subject through exactly one
registration — the first registered pattern that matches it — and the other
matching registrations drop the copies they receive. Every matching handler
still runs exactly once per request, and this is not a content comparison: two
distinct requests that share a subject, reply, and payload are two deliveries
owned by the same registration, and each one is admitted.

The core wildcard handler's `respond` is pure, so the route runs it in the
model's own completion transition: the shell carries the accepted entry to
`Session.step`'s `complete`, which emits the handler's typed responses, and the
loop publishes each one to the reply subject stored with that entry. A shell
handler therefore does no work beyond handing the entry over, and no response is
computed twice. -/

/-- A handler the wildcard service's own lookup returns is in its handler list. -/
private theorem wildcard_mem_handlers_of_handlersFor
    (service : Nats.Service.Wildcard.Service) (subject : String)
    (handler : Nats.Service.Wildcard.Handler)
    (h : handler ∈ service.handlersFor subject) : handler ∈ service.handlers := by
  unfold Nats.Service.Wildcard.Service.handlersFor at h
  exact (List.mem_filter.mp h).1

/-- The handlers the wildcard service's own lookup returns for one arrival
subject, in its order, each with the membership and matching evidence the
session's admission takes. The matching evidence is the model's own
`handlersFor_sound` at the lookup's result. -/
private def matchingHandlers (service : Nats.Service.Wildcard.Service)
    (subject : String) :
    List { handler : Nats.Service.Wildcard.Handler //
      handler ∈ service.handlers ∧
        Nats.subjectMatches handler.subject subject } :=
  (service.handlersFor subject).attach.map fun entry =>
    ⟨entry.1, wildcard_mem_handlers_of_handlersFor service subject entry.1 entry.2,
      Nats.Service.Wildcard.Service.handlersFor_sound service subject entry.1 entry.2⟩

/-- Admit one received message: every matching handler gets its own pending entry.

The fold advances the responder's id per handler, so the entries scheduled for
one message carry distinct ids and the session's seen-id rule keeps them
distinct. A handler whose reply policy or contract refuses the message is
skipped, exactly as the wildcard session's own admission refuses it, and the
remaining matching handlers still receive the message.

For each accepted handler the record handed to the shell is the one
`Session.request_adds_one_pending` names for the transition just applied: the
session stores exactly these subject, reply, payload, handler and evidence. -/
private partial def wildcardAdmitFold
    (service : Nats.Service.Wildcard.Service) (subject : String)
    (reply : Option String) (payload : Nats.Wire.Bytes)
    (headers : Option Nats.Headers.HeaderBlock)
    (handlers : List { handler : Nats.Service.Wildcard.Handler //
      handler ∈ service.handlers ∧
        Nats.subjectMatches handler.subject subject })
    (nextId : Nat) (state : Nats.Service.Wildcard.State)
    (admitted : List (Admitted Nats.Service.Wildcard.Pending)) :
    Nat × Nats.Service.Wildcard.State ×
      List (Admitted Nats.Service.Wildcard.Pending) :=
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
          -- The model's admission theorem states that the session stored
          -- exactly this record, so the entry handed to the shell is the one
          -- the completion will name.
          have _stored : outcome.state.pending = state.pending ++ [pending] :=
            (Nats.Service.Wildcard.Session.request_adds_one_pending service state
              request handler hphase hseen hmember hmatch hpolicy haccepted).1
          wildcardAdmitFold service subject reply payload headers rest (nextId + 1)
            outcome.state ({ request := pending, id := pending.id } :: admitted)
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

/-- `Nats.subjectMatches` is a definition, so type-class search does not unfold
it; this scoped instance makes the ownership filter's proposition decidable. -/
local instance (pattern subject : String) : Decidable (Nats.subjectMatches pattern subject) := by
  unfold Nats.subjectMatches
  infer_instance

/-- The registration that owns one concrete arrival: the earliest registered
pattern that matches the subject.

An arrival subject can be matched by more than one registered pattern, and the
server then delivers the one request once per matching subscription. Deciding
ownership from the registered patterns and the arrival subject alone — never
from the body, the reply, or which loop read the message first — gives every
serving loop the same answer, so exactly one of those deliveries is admitted. It
is not a content deduplication: two distinct requests that happen to share a
subject, reply, and payload are two deliveries owned by this same registration,
and each one is admitted. -/
private def owningPattern (patterns : List String) (subject : String) : Option String :=
  patterns.find? fun pattern => decide (Nats.subjectMatches pattern subject)

end

/-- Admit one message for the wildcard route.

The subject must be UTF-8 to be matched; a view that is not cannot name a
handler and the message is dropped. The matching handlers are selected before the
lock is taken, and every entry the session schedules is added to the handoff
count in the same critical section as the transitions, so a concurrent drain
either waits for those handoffs or refuses the requests outright.

`registration` is the pattern of the subscription this message was read from.
Only the registration `owningPattern` names for the concrete subject admits the
message; a copy read from another matching registration is the same delivery and
is dropped, so each matching handler is scheduled once rather than once per
matching subscription. -/
private def wildcardAdmit (service : Nats.Service.Wildcard.Service)
    (patterns : List String)
    (model : Std.Mutex (Model Nats.Service.Wildcard.State))
    (handoffs : LeanIn.Task.Sync.WaitGroup) (registration : String) (message : Nats.Msg) :
    LeanIn.Task.EAsync ClientError
      (Option (List (Admitted Nats.Service.Wildcard.Pending))) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
    match Nats.Wire.viewText? message.subject with
    | none => return none
    | some subject =>
      if owningPattern patterns subject != some registration then return none
      let reply := message.reply.bind (fun view => Nats.Wire.viewText? view)
      let payload := message.payload.toByteArray
      let headers := message.headers
      let handlers := matchingHandlers service subject
      if handlers.isEmpty then return none
      model.atomically do
        let current ← get
        let (nextId, state, admitted) :=
          wildcardAdmitFold service subject reply payload headers handlers
            current.nextId current.state []
        set ({ state := state, nextId := nextId } : Model Nats.Service.Wildcard.State)
        for _ in admitted do
          LeanIn.Task.Sync.WaitGroup.add handoffs
        return some admitted)

/-- The wildcard session's model operations over one wildcard service. -/
private def wildcardOps (service : Nats.Service.Wildcard.Service) :
    ModelOps Nats.Service.Wildcard.State where
  initial := { state := {} }
  retire := fun current id =>
    -- Retiring an entry that was never answered takes the session's transition
    -- only; its responses are not published.
    let released := Nats.Service.Wildcard.Session.step service current.state (.complete id)
    keepWildcardState current released.state
  drain := fun current =>
    { current with
        state := (Nats.Service.Wildcard.Session.step service current.state .drain).state }

/-- Complete one wildcard entry and project the session's publish effects to
wire publications. A replyless entry's `handled` effect and the terminal
`closed` effect carry no response. -/
private def wildcardComplete (service : Nats.Service.Wildcard.Service) :
    Model Nats.Service.Wildcard.State → Nats.Service.Wildcard.Pending →
      Model Nats.Service.Wildcard.State × List Publication :=
  fun current pending =>
    let completed :=
      Nats.Service.Wildcard.Session.step service current.state (.complete pending.id)
    (keepWildcardState current completed.state, completed.effects.filterMap fun effect =>
      match effect with
      | .publish _ subject headers bytes => some { subject, headers, bytes }
      | .handled _ _ => none
      | .closed => none)

/-- The wildcard route around one wildcard service and the patterns actually
registered. The same list both decides which subscriptions are installed and
which registration owns an arrival, so overlapping registrations cannot disagree
about the owner of a concrete subject. -/
private def wildcardRoute (service : Nats.Service.Wildcard.Service)
    (patterns : List String) :
    Route Nats.Service.Wildcard.State Nats.Service.Wildcard.Pending
      Nats.Service.Wildcard.Pending where
  ops := wildcardOps service
  admit := wildcardAdmit service patterns
  complete := wildcardComplete service
  replyId := fun pending => pending.id
  subjectValid := Nats.isSubscribeSubject

/-- The wildcard route's shell handler: the accepted entry itself. The core
handler's pure `respond` is the completion transition, so the entry reaches it
through `Session.step`'s `complete` and its responses are the model's effects. -/
private def wildcardHandler :
    LeanIn.Async.Service.Handler Nats.Service.Wildcard.Pending
      Nats.Service.Wildcard.Pending :=
  LeanIn.Async.Service.Handler.io fun accepted => pure accepted.payload.payload

/-- The one executor and serving loop every route shares.

The route is built from the registrations actually installed: `subjects` is
deduplicated once, and the same list both builds the route and is subscribed, so
a route that owns an arrival by registration order decides from the list the
executor really installed. -/
private def startWith {σ Req Res : Type} (client : Client)
    (routeOf : List String → Route σ Req Res)
    (subjects : List String) (handler : LeanIn.Async.Service.Handler Req Res)
    (idOf : Req → Nat) (runner : PublishRunner σ Req Res)
    (queueGroup : Option String) :
    LeanIn.Task.EAsync ClientError Responder := do
  let patterns := uniqueSubjects subjects
  let route := routeOf patterns
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.resumeShared
  let faults ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (FaultQueue.new push))
  let model ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (Std.Mutex.new route.ops.initial))
  -- The admitted-to-shell handoff count: one unit per entry the core session
  -- scheduled, added under the model mutex with that transition and retired by
  -- the serving loop once the shell took the entry or the loop released it.
  let handoffs ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (LeanIn.Task.Sync.WaitGroup.new : IO LeanIn.Task.Sync.WaitGroup))
  let entries ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (Std.Mutex.new ({} : AcceptedEntries)))
  let fence ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (LeanIn.Task.Sync.WaitGroup.new : IO LeanIn.Task.Sync.WaitGroup))
  let release : Nat → IO Unit := releasePending route.ops.retire model
  let retire : Nat → IO Unit := fun id => do
    AcceptedEntries.beginSettlement entries id
    release id
  -- The live clock's leaf registry: the held handoff, the withdrawal wait and
  -- the publication watchdog register there, so the seam's own clock needs the
  -- hooks and nothing else does.
  let seamHooks ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    LeanIn.Runtime.Hooks.new)
  let seamClock := LeanIn.Runtime.Clock.live seamHooks
  let gate? ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO NatsTransport.take)
  let handoffHold ← match ← seamValue "NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE" with
    | some "hold" => pure true
    | _ => pure false
  let shell ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (LeanIn.Async.Service.new (fencedHandler fence handler idOf retire)
      (runner route client model entries fence gate? seamClock)
      (fun fault => do
        match fault with
        | .publish _ => reportPublishFault faults fault fence gate? push
        | .handler _ => FaultQueue.report faults (faultText fault))
      push dispatchCapacity))
  let subscriptions ← subscribeAll client route.subjectValid patterns queueGroup []
  match ← capture (Nats.Transport.LeanIn.Client.flush client) with
  | .error error =>
    match ← withdrawAll client subscriptions none with
    | some cleanup => throw cleanup
    | none => throw error
  | .ok () =>
    -- Closing admission under the model mutex first is what makes the later
    -- waits complete: every admission that could still count itself has done
    -- so, and every later request is refused by the session's draining phase.
    let drainState : IO Unit := model.atomically do
      let current ← get
      set (route.ops.drain current)
    let drainAction : LeanIn.Task.EAsync ClientError Unit := do
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO drainState)
      LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.WaitGroup.wait handoffs)
      LeanIn.Task.EAsync.ofAsync (LeanIn.Async.Service.drain shell)
      faultWait fence
    let lifecycle ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (Std.Mutex.new (subscriptions.length : Nat)))
    let finalizer := finalize drainState shell entries fence faults release
    -- No subscription means no serving loop to end, so the lifecycle is
    -- already complete and the finalizer runs here.
    if subscriptions.isEmpty then
      finalizer
    for subscription in subscriptions do
      LeanIn.Task.background
        (serveGuarded handoffs shell entries (route.admit model handoffs) faults
          release handoffHold seamClock lifecycle finalizer subscription)
    return (Responder.spec).ofImpl { client, faults, drainAction }

/-- Start serving a core service over a client: subscribe to each exact subject
key once and answer every request with the core session's response.

Every subject must be an exact key — a publish subject, which is what the
service's lookup matches — and a wildcard or malformed token is refused before
it is subscribed, with the client's own command error naming that subject.
Repeated exact keys are subscribed once, so one request cannot be delivered to
two subscriptions of the same service and answered twice. A failed subscription
or a setup flush withdraws every subscription already made before this returns;
a withdrawal that itself fails is returned in place of the error that began the
rollback, never as a successful start.

The subscriptions are installed and one connection flush is acknowledged before
this returns, so a caller that requests on a separate client immediately
afterwards finds them at the broker. A request must come from another client:
the responder connection negotiates `echo:false`, so it does not receive its own
publishes. A flush failure leaves no serving loop running. The responder serves
until the client ends; the caller owns and closes the responder client.

This is the publisher-aware `IO` route: the core handler's
`respondWithPublish` runs with a publisher that appends to a per-invocation
FIFO, and the queued subject/payload messages are flushed in append order on
this same client before the entry is completed and its answer published. Its
answer is the typed `Answer` for the exact `Pending` entry the session accepted.
`startMachine` serves the compiled-machine route through the same executor and
serving loop. -/
def start (client : Client) (service : Nats.Service.Service) (subjects : List String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWith client
    (fun _ => exactRoute service
      (fun (reply : PublishingReply) => { pending := reply.pending, answer := reply.answer })
      (ioAdmit service))
    subjects publishingHandler (fun pending => pending.id) publishQueuedAnswer none

/-- Start serving a machine entry: the core service is built from the same
bundles the machines are bound to, so each admitted entry's handler is the
bundle's handler by `Session.request_adds_one_pending`.

`env` is the machine environment supplied by the application (a clock, a gate,
counters); every bundle in `bundles` shares that environment type. The machine
route does not call the core `respond`: the machine produces its own typed
`Answer` at its handler's contract, and the shell completes the entry with
`Session.completeWith` exactly as the `IO` route does.

The environment is also where an application-supplied push value may travel.
The `push` every machine's `run` receives is the shell's shared route — the
shell uses the same value for acceptance, publication, and cancellation, whose
completions may arrive on a thread that owns no carrier queue. A
`Capability.push` value supplied in the environment has that same type; the
service forwards the environment it is given without reading this field, and
keeps its own cross-thread routes. Whether such a value keeps a handler's
continuation on its own carrier is unverified. -/
def startMachine {Env : Type} (client : Client) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWith client
    (fun _ => exactRoute (machineService bundles) (fun (reply : Reply) => reply)
      (machineAdmit bundles))
    subjects (machineHandler env) (fun request => request.pending.id)
    (fun route client model entries fence gate? clock =>
      publishAnswer client route.complete route.replyId model entries fence gate? clock)
    none

/-- Takes a `queueGroup : String` parameter. -/
def startQueueGroup (client : Client) (service : Nats.Service.Service)
    (subjects : List String) (queueGroup : String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWith client
    (fun _ => exactRoute service
      (fun (reply : PublishingReply) => { pending := reply.pending, answer := reply.answer })
      (ioAdmit service))
    subjects publishingHandler (fun pending => pending.id) publishQueuedAnswer
    (some queueGroup)

/-- Takes a `queueGroup : String` parameter. -/
def startMachineQueueGroup {Env : Type} (client : Client) (env : Env)
    (bundles : List (MachineHandler Env)) (subjects : List String)
    (queueGroup : String) :
    LeanIn.Task.EAsync ClientError Responder :=
  startWith client
    (fun _ => exactRoute (machineService bundles) (fun (reply : Reply) => reply)
      (machineAdmit bundles))
    subjects (machineHandler env) (fun request => request.pending.id)
    (fun route client model entries fence gate? clock =>
      publishAnswer client route.complete route.replyId model entries fence gate? clock)
    (some queueGroup)

-- The wildcard route: one subscription per supplied pattern. One concrete
-- subject can arrive once per registration whose pattern matches it, so the
-- first such registration admits it and every handler whose pattern matches the
-- subject still runs exactly once. This is separate from the exact-key `start`,
-- which admits only whole subject keys and refuses a wildcard registration.
-- The route subscribes without a queue group, so every matching registration
-- receives each matching request and the owning registration's copy is always
-- present; a queue group, which would deliver a request to only one matching
-- registration, is therefore not available here.
def startWildcard (client : Client) (service : Nats.Service.Wildcard.Service)
    (subjects : List String) : LeanIn.Task.EAsync ClientError Responder :=
  startWith client (wildcardRoute service) subjects wildcardHandler
    (fun pending => pending.id)
    (fun route client model entries fence gate? clock =>
      publishAnswer client route.complete route.replyId model entries fence gate? clock)
    none

end Nats.Transport.LeanIn.Service
