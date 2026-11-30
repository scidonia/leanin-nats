/-
  The transport-neutral service responder runtime.

  `Nats.Service` separates a pure model from the effectful work that answers a
  request.  `Contract.accepts` and `Contract.relates` are pure decisions, and the
  responder session (`Session.step`) is a pure transition: it holds accepted
  requests as pending entries, enforces the lifecycle, and emits the publish
  effect.  A handler's `respond` is concrete `IO` —
  `(payload : Wire.Bytes) → (requestHeaders : Option HeaderBlock) →
  contract.accepts payload = true → IO (Answer contract payload)` — so a handler
  may do its own `IO`, may inspect the inbound header block, and its `Answer`
  carries the `Response` — an optional header block and the bytes — to publish
  together with the proof that it satisfies the contract.  This module is what runs that work and carries the emitted
  effect to the wire: it supplies what the model deliberately lacks — the
  subscription that
  receives requests and the transport that carries the responses — without
  adding a second copy of the model's semantics: every inbound message is
  admitted as a `Nats.Service.Request` for `Session.step` under one model
  mutex, its handler's `IO` work runs in a task of its own with the mutex
  released, and the pure completion is applied under the mutex before the
  response it produced is published on the transport.

  A slow handler therefore delays only its own request: unrelated requests are
  admitted and answered while it runs, because the serving loop does not wait
  for handler work to finish.  Completions may consequently reach the transport
  in an order other than arrival, and each published response is the answer of
  exactly the pending entry its own completion consumed.

  The transport is an explicit `Ops` record parameterized by the client, the
  subscription, and the error type.  Each transport package supplies its own
  operations and its own error-to-text projection, so the two client error
  types stay nominally distinct and this module depends only on the core and
  the toolchain's standard library.

  The id is the responder's own counter.  NATS request/reply correlates on the
  reply subject and carries no request id, so the model's id is a local
  scheduling key: it names the pending entry a completion consumes, and it
  never reaches the wire as an extra field.

  A request the model refuses — no reply subject, a payload the contract
  rejects, or a subject no handler owns — produces no response.  That is the
  protocol's own behaviour: the caller's request settles as its timeout, and
  the service invents no answer.  A handler that raises an exception is reported
  on the responder's fault channel and completes its pending entry without an
  answer, so the accepted work is released rather than stranded.  A response the
  transport refuses is reported on the same channel and serving continues: the
  caller times out either way, and the fault names why the answer never reached
  the socket.

  Serving ends in one of two ways.  A caller stops admitting and lets accepted
  work finish with `Responder.drain`: under the model mutex it stops admission,
  moving the pure session to its draining phase when accepted work is still
  pending and closing it immediately when none is; it then withdraws the
  service's subscriptions and orders that withdrawal with the same bounded
  5000 ms flush, and then waits — with no model lock held — until every accepted
  handler task has finished and its
  response publication attempt has completed.  A withdrawal or flush the
  transport refuses is returned as its typed error, after the work already
  accepted has still been awaited, rather than reported as a successful drain.
  A successful drain promises no broker delivery or acknowledgement: it
  promises that no accepted handler task remains and every publish attempt has
  finished.  Drain keeps the client open, so the caller closes that same client
  afterwards.  Closing the client directly remains the abrupt route, and the
  runtime only observes that end through `waitClosed`.
-/
import Nats.Msg
import Nats.Service.Session
import Std.Data.HashSet
import Std.Sync.Channel
import Std.Sync.Mutex

namespace Nats.Service.Runtime

open Nats.Service

/-- The transport operations the responder drives, at the smallest surface it
needs.

Each subject must be an exact key — one a publisher can name, which is what the
service's lookup matches — and a wildcard or malformed token is refused at
start rather than subscribed.  `invalidSubject` renders that refusal, and
`errorMessage` renders a transport error for the fault channel, so each
transport keeps its own error type rather than sharing one nominal type.
`flush` takes the timeout the runtime passes: both the setup flush and the
flush that orders a drain's withdrawal are bounded, so a transport that never
acknowledges cannot hang `start` or `drain`. -/
structure Ops (Client Subscription Error : Type) where
  /-- Subscribe to one exact subject key. -/
  subscribe : Client → String → IO (Except Error Subscription)
  /-- The transport's error for a subject the responder cannot route: a subject
  that is not an exact key. -/
  invalidSubject : String → Error
  /-- Withdraw a subscription. -/
  unsubscribe : Client → Subscription → IO (Except Error Unit)
  /-- Publish one response — its optional header block and bytes — on the exact
  reply subject. -/
  publish : Client → String → Response → IO (Except Error Unit)
  /-- Wait for the transport's acknowledgement, up to the given milliseconds. -/
  flush : Client → Nat → IO (Except Error Unit)
  /-- The next message a subscription received, or `none` once it ended. -/
  next : Subscription → IO (Option Nats.Msg)
  /-- The cause the client ended with, once it has; `none` for a clean end. -/
  waitClosed : Client → IO (Option String)
  /-- A transport error in words, for the fault channel. -/
  errorMessage : Error → String

/-- The responder's model state and its next request id. -/
private structure Model where
  /-- The session the model keeps across requests. -/
  state : State := {}
  /-- The id the next request receives. -/
  nextId : Nat := 0

/-- One inbound message as the model's request, with the model advanced by one id.

The subject must be UTF-8 to name a handler; a view that is not becomes a
conversion error below and the message is dropped, because no handler can be
named.  The reply stays optional and is passed to the model as it arrived: a
message without one is the model's own `noReply` refusal, not a reason for this
layer to skip the transition.  A reply that is not UTF-8 cannot name a subject,
so it becomes `none`, and the model refuses it as `noReply` for the same
reason: nothing can be answered. -/
private def requestOf (model : Model) (message : Nats.Msg) :
    Except String (Request × Model) :=
  match Nats.Wire.viewText? message.subject with
  | none => .error "the subject is not UTF-8"
  | some subject =>
    .ok ({ id := model.nextId
           subject
           reply := message.reply.bind (fun view => Nats.Wire.viewText? view)
           payload := message.payload.toByteArray
           headers := message.headers },
         { model with nextId := model.nextId + 1 })

/-- Report one fault on the responder's fault channel, when it is still open.

The channel closes when the client ends, which is what ends the responder.  A
handler or publication that finishes after that has no reader left, so the
report is dropped rather than thrown from its own task: the caller has already
ended serving, and an exception raised here would only be lost with the task. -/
private def reportFault (faults : Std.CloseableChannel.Sync String) (fault : String) :
    IO Unit := do
  let _ ← Std.CloseableChannel.Sync.trySend faults fault
  pure ()

/-- Answer one accepted request: run its handler's work with no model lock held,
then reacquire the mutex only for the pure completion and publish afterwards.

The entry comes from admission, so its handler, payload, header block and
acceptance proof are fixed before this task starts.  An `Answer` completes that
same entry with its own response: those headers and bytes are what the session
publishes, and the answer's own proof is what ties them to the entry's
contract.  A handler that raises an
exception is reported on the fault channel and completes the entry with `none`,
releasing the accepted work without an answer.  A publish the transport refuses
is reported on the same channel and the task ends, so serving continues.

The publish runs after the mutex is released: a transport that stalls writing a
response must not stop other requests from being admitted or completed.  Order
across responses is completion order, not arrival order, and concurrent
publishers are serialized by the client's own write path.

The task releases its outstanding count last, after the completion, the fault
handling and the publish attempt: a drain that observes the count at zero
therefore knows this task's response publication is behind it.  The release is
the task's own `finally`, so a transport failure that escapes the publish call
cannot leave the drain waiting on a task that has already ended. -/
private def answerOne {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (service : Service)
    (model : Std.Mutex Model) (faults : Std.CloseableChannel.Sync String)
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar)
    (pending : Pending) : IO Unit := do
  try
    let answered :
        Option (Answer pending.handler.contract pending.payload) ←
      try
        pure (some (← pending.handler.respond pending.payload pending.headers
          pending.accepted))
      catch error => do
        reportFault faults s!"the service handler failed: {error}"
        pure none
    let completed ← model.atomically do
      let current ← get
      let completed :=
        match answered with
        | some answer => Session.completeWith service current.state pending answer
        | none => Session.step service current.state (.complete pending.id none)
      -- The runtime assigns its own monotonically increasing ids, so the model's
      -- accepted-id history is never needed by it: once an open session has
      -- nothing pending the state resets to the initial one, keeping the
      -- bookkeeping bounded to the pending window.  A session that is draining
      -- instead keeps the phase its completion produced (draining, or closed
      -- once the last entry is gone): resetting it to the initial one would
      -- reopen admission while a drain is still in progress.  The state's
      -- invariant is the type's own (the initial state carries it), and the
      -- fresh ids are the counter's.
      set { current with
            state :=
              if completed.state.pending.isEmpty &&
                  current.state.phase = Session.Phase.open then
                {}
              else completed.state }
      return completed
    for effect in completed.effects do
      match effect with
      | .publish _ reply headers bytes =>
        match ← ops.publish client reply { headers := headers, bytes := bytes } with
        | .ok () => pure ()
        | .error error => reportFault faults (ops.errorMessage error)
      | .closed => pure ()
  finally do
    outstanding.atomically (modify fun count => count - 1)
    idle.notifyAll

/-- Admit one inbound message and hand an accepted request to its own task.

Only the pure transition runs here, under the model mutex.  Handler work must
not hold that mutex: the serving loop reads the next message only after this
returns, so a slow handler would otherwise stop every other request from even
being admitted.  Admission assigns the id and stores the pending entry before
the task starts, so a handler that finishes out of arrival order still completes
exactly its own entry.  A refused request schedules no pending entry: no
response is emitted, which is the protocol's own behaviour (the caller's request
times out).

Storing the entry and counting its task are one critical section: a drain that
takes the model mutex afterwards can only see either an admitted request whose
count was incremented before the mutex was released, or a request the draining
phase refuses.  A count incremented after the mutex was released could let a
drain observe zero while an accepted task was still about to start. -/
private def serveOne {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (service : Service)
    (model : Std.Mutex Model) (faults : Std.CloseableChannel.Sync String)
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar)
    (message : Nats.Msg) : IO Unit := do
  let admitted : Option Pending ← model.atomically do
    let current ← get
    match requestOf current message with
    | .error _ => return none
    | .ok (request, advanced) =>
      let accepted := Session.step service current.state (.request request)
      match accepted.scheduled with
      | none =>
        set advanced
        return none
      | some pending =>
        outstanding.atomically (modify fun count => count + 1)
        set { advanced with state := accepted.state }
        return some pending
  match admitted with
  | none => pure ()
  | some pending => do
    let _ ← IO.asTask
      (answerOne ops client service model faults outstanding idle pending)
    pure ()

/-- The loop one subscription runs: hand every message to the model until the
subscription ends (the client closed or the connection failed). -/
private partial def serveSubscription {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (service : Service)
    (model : Std.Mutex Model) (faults : Std.CloseableChannel.Sync String)
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar)
    (subscription : Subscription) : IO Unit := do
  match ← ops.next subscription with
  | some message => do
    serveOne ops client service model faults outstanding idle message
    serveSubscription ops client service model faults outstanding idle subscription
  | none => pure ()

/-- A running responder.

Closing its client stops it, and `faults` reads block until a serving loop
reports a handler that raised, a response the transport refused, or the
responder ends.  `drain` is the graceful stop: it refuses new requests,
withdraws the service's subscriptions, and returns once every accepted handler
task has finished and its response publication attempt has completed, leaving
the client open for the caller to close. -/
structure Responder (Client Subscription Error : Type) where
  /-- The client the responder serves on. -/
  client : Client
  /-- Faults the serving loops observed, in order: a handler that raised, or a
  response the transport refused. -/
  faults : Std.CloseableChannel.Sync String
  private service : Service
  private ops : Ops Client Subscription Error
  private model : Std.Mutex Model
  private subscriptions : List Subscription
  private outstanding : Std.Mutex Nat
  private idle : Std.Condvar

namespace Responder

/-- The next fault a serving loop observed, or `none` once the responder ended.

A fault is a handler that raised, with its own exception's message, or a
response the transport refused — a payload over the server's limit, an invalid
reply subject — with the transport's own message. The caller's request times out
whether or not the fault is read. -/
def nextFault {Client Subscription Error : Type}
    (responder : Responder Client Subscription Error) : IO (Option String) :=
  Std.CloseableChannel.Sync.recv responder.faults

end Responder

/-- Withdraw every subscription already made, keeping the first withdrawal that
failed.

Every claim is attempted even after one withdrawal is refused, so one failure
does not leave the remaining subscriptions behind.  The first refusal is the
one returned: it is the earliest withdrawal the transport could not complete. -/
private partial def withdrawAll {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (claimed : List Subscription) (firstFailure : Option Error) : IO (Option Error) := do
  match claimed with
  | [] => return firstFailure
  | subscription :: rest =>
    match ← ops.unsubscribe client subscription with
    | .ok () => withdrawAll ops client rest firstFailure
    | .error error =>
      let kept := match firstFailure with
        | some _ => firstFailure
        | none => some error
      withdrawAll ops client rest kept

/-- Stop admitting requests, withdraw the service's subscriptions, and wait
until every accepted handler task has finished.

Admission closes first, under the model mutex, so a request the serving loops
report afterwards is refused by the pure session's own draining phase rather
than admitted behind the wait.  Withdrawing the subscriptions then takes the
responder off the wire, and the bounded flush orders that withdrawal before the
wait finishes.  The wait itself holds no model lock, so a handler that needs
the model to complete its own entry is not blocked by the drain.

`withdrawAll` attempts every withdrawal, so one refusal does not leave interest
behind.  A withdrawal or flush the transport refuses is returned as its typed
error — the first failure, never success — and the already accepted work is
still awaited before the error is returned: a caller must not close a client on
the strength of a `drain` that reported failure while a handler's publication
was still in flight.

There is no deadline.  A handler that never returns keeps the drain pending,
which is the cost of never abandoning accepted work.  On success no accepted
handler task remains and every response publication attempt has finished;
nothing is promised about the broker's delivery or acknowledgement, and the
client is not closed — the caller closes that same client. -/
def Responder.drain {Client Subscription Error : Type}
    (responder : Responder Client Subscription Error) : IO (Except Error Unit) := do
  -- Every accepted request counted its task inside the model mutex, so closing
  -- admission here is what makes the count below complete: later admissions
  -- are refused, and none of the earlier ones can still be uncounted.
  let _ ← responder.model.atomically do
    let current ← get
    let outcome := Session.step responder.service current.state .drain
    set { current with state := outcome.state }
  let withdrawal ←
    withdrawAll responder.ops responder.client responder.subscriptions (none : Option Error)
  let flushFailure ← match ← responder.ops.flush responder.client 5000 with
    | .ok () => pure none
    | .error error => pure (some error)
  responder.outstanding.atomicallyOnce responder.idle
    (fun count => return (← count.get) == 0)
    (fun _ => pure ())
  match withdrawal with
  | some error => return .error error
  | none =>
    match flushFailure with
    | some error => return .error error
    | none => return .ok ()

/-- Subscribe to every subject, withdrawing the ones already made if one fails.

A subject that is not an exact key is refused by `invalidSubject` before it is
subscribed: the exact-key service lookup could never match a wildcard, so
subscribing one would deliver requests no handler can own.  The claims already
made are withdrawn by the same rule as a subscription error, and the refusal
stands in that error's place.

Every claim is withdrawn before this returns.  A withdrawal that fails is
returned instead of the subscription error that triggered the rollback: the
transport's own error is passed through unchanged as the reason cleanup failed,
and the caller must not be told a subscription is gone when it may still be
live.  The subscription error is returned only when every withdrawal succeeded,
so an error never stands for a cleanup that did not finish. -/
private partial def subscribeAll {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (subjects : List String)
    (claimed : List Subscription) : IO (Except Error (List Subscription)) := do
  match subjects with
  | [] => return .ok claimed.reverse
  | subject :: rest =>
    if Nats.isPublishSubject subject then
      match ← ops.subscribe client subject with
      | .error error =>
        match ← withdrawAll ops client claimed none with
        | some cleanup => return .error cleanup
        | none => return .error error
      | .ok subscription => subscribeAll ops client rest (subscription :: claimed)
    else
      match ← withdrawAll ops client claimed none with
      | some cleanup => return .error cleanup
      | none => return .error (ops.invalidSubject subject)

/-- The subjects with repeated exact keys removed, keeping their first order.

Each key is subscribed once: a repeated entry would make the server deliver
every request to both subscriptions and the runtime answer twice on the wire. -/
private def uniqueSubjects (subjects : List String) : List String :=
  let (kept, _) := subjects.foldl (fun (kept, seen) subject =>
    if seen.contains subject then (kept, seen)
    else (subject :: kept, seen.insert subject)) ([], (∅ : Std.HashSet String))
  kept.reverse

/-- Start serving a service over a client: subscribe to each exact subject key
once and answer every request with the model's response, until the client ends.

Every subject must be an exact key — a publish subject, which is what the
service's lookup matches — and a wildcard or malformed token is refused at
start, before anything is subscribed for it, with `ops.invalidSubject`.

Every subscription is made first and the flush runs before this returns, so the
server has processed the interest and a request sent after `start` cannot race
it.  A failed setup withdraws every subscription it made; if a withdrawal
fails, `start` returns that withdrawal's error, unchanged, rather than the
setup error that began the rollback, because the caller must not be told
nothing is left running when a subscription may still be live.  The error is
the transport's own, carrying whatever detail its type defines — including, for
a transport whose error names it, the subject the withdrawal concerned; this
module adds no constructor to it.  The setup error is returned only when every
withdrawal succeeded.  A caller stops a responder gracefully with `drain`, which
keeps the client open until accepted work has finished and its response
publication attempt has completed — not until the broker has delivered or
acknowledged it; closing the client directly is the abrupt route and ends serving. -/
def start {Client Subscription Error : Type} (ops : Ops Client Subscription Error)
    (client : Client) (service : Service) (subjects : List String) :
    IO (Except Error (Responder Client Subscription Error)) := do
  let model ← Std.Mutex.new ({} : Model)
  let faults ← Std.CloseableChannel.new (capacity := none)
  let outstanding ← Std.Mutex.new (0 : Nat)
  let idle ← Std.Condvar.new
  match ← subscribeAll ops client (uniqueSubjects subjects) [] with
  | .error error => return .error error
  | .ok subscriptions =>
    match ← ops.flush client 5000 with
    | .error error =>
      match ← withdrawAll ops client subscriptions none with
      | some cleanup => return .error cleanup
      | none => return .error error
    | .ok () =>
      for subscription in subscriptions do
        let _ ← IO.asTask
          (serveSubscription ops client service model faults outstanding idle subscription)
        pure ()
      let _ ← IO.asTask do
        let _ ← ops.waitClosed client
        Std.CloseableChannel.Sync.close faults
      return .ok
        { client, faults, service, ops, model, subscriptions, outstanding, idle }

end Nats.Service.Runtime
