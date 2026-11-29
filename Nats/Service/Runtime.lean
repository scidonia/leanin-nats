/-
  The transport-neutral service responder runtime.

  `Nats.Service` is a pure model: a subject-keyed handler and the responder
  session that accepts a request, completes it, and emits one response.  This
  module supplies what the model deliberately lacks — the subscription that
  receives requests and the transport that carries the responses — without
  adding a second copy of the model's semantics: every inbound message becomes
  a `Nats.Service.Request` for `Session.step`, and every `publish` effect is
  carried out on the transport in the model's own order.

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
  the service invents no answer.  A response the transport refuses is reported
  on the responder's fault channel and serving continues: the caller times out
  either way, and the fault names why the answer never reached the socket.

  The runtime adds no public close route.  The caller owns the client, closing
  it is what ends serving, and the runtime only observes that end through
  `waitClosed`.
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
`flush` takes the timeout the runtime passes: the setup flush is bounded, so a
transport that never acknowledges cannot hang `start`. -/
structure Ops (Client Subscription Error : Type) where
  /-- Subscribe to one exact subject key. -/
  subscribe : Client → String → IO (Except Error Subscription)
  /-- The transport's error for a subject the responder cannot route: a subject
  that is not an exact key. -/
  invalidSubject : String → Error
  /-- Withdraw a subscription. -/
  unsubscribe : Client → Subscription → IO (Except Error Unit)
  /-- Publish one response on the exact reply subject. -/
  publish : Client → String → ByteArray → IO (Except Error Unit)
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
           payload := message.payload.toByteArray },
         { model with nextId := model.nextId + 1 })

/-- Serve one inbound message: accept it, complete it, and carry out the effects.

The model's transition and its publish happen under one lock, so two
subscriptions cannot interleave an accept and a completion, and the answers
reach the transport in the order the model emitted them.  A publish the
transport refuses is sent to the fault channel and the loop continues; a
transport that has ended ends the subscription, which is what stops the loop. -/
private def serveOne {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (service : Service)
    (model : Std.Mutex Model) (faults : Std.CloseableChannel.Sync String)
    (message : Nats.Msg) : IO Unit :=
  model.atomically do
    let current ← get
    match requestOf current message with
    | .error _ => return ()
    | .ok (request, advanced) =>
      let accepted := Session.step service current.state (.request request)
      match accepted.refusal with
      | some _ =>
        -- The model refused the request; no response is emitted, which is the
        -- protocol's own behaviour (the caller's request times out).
        set advanced
      | none =>
        let completed := Session.step service accepted.state (.complete request.id)
        -- The runtime assigns its own monotonically increasing ids, so the
        -- model's accepted-id history is never needed by it: once nothing is
        -- pending the state resets to the initial one, keeping the bookkeeping
        -- bounded to the pending window.  The state's invariant is the type's
        -- own (the initial state carries it), and the fresh ids are the
        -- counter's.
        set { advanced with
              state := if completed.state.pending.isEmpty then {} else completed.state }
        for effect in completed.effects do
          match effect with
          | .publish _ reply response =>
            match ← ops.publish client reply response with
            | .ok () => pure ()
            | .error error =>
              Std.CloseableChannel.Sync.send faults (ops.errorMessage error)
              pure ()
          | .closed => pure ()

/-- The loop one subscription runs: hand every message to the model until the
subscription ends (the client closed or the connection failed). -/
private partial def serveSubscription {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (service : Service)
    (model : Std.Mutex Model) (faults : Std.CloseableChannel.Sync String)
    (subscription : Subscription) : IO Unit := do
  match ← ops.next subscription with
  | some message => do
    serveOne ops client service model faults message
    serveSubscription ops client service model faults subscription
  | none => pure ()

/-- A running responder.

Closing its client stops it, and `faults` reads block until a serving loop
reports a response the transport refused or the responder ends. -/
structure Responder (Client : Type) where
  /-- The client the responder serves on. -/
  client : Client
  /-- Faults the serving loops observed, in order. -/
  faults : Std.CloseableChannel.Sync String

namespace Responder

/-- The next fault a serving loop observed, or `none` once the responder ended.

A fault is a response the transport refused — a payload over the server's
limit, an invalid reply subject — with the transport's own message. The
caller's request times out whether or not the fault is read. -/
def nextFault {Client : Type} (responder : Responder Client) : IO (Option String) :=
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
withdrawal succeeded.  The caller owns the client and its end is what stops the
loops, so a caller stops a responder by closing the client. -/
def start {Client Subscription Error : Type} (ops : Ops Client Subscription Error)
    (client : Client) (service : Service) (subjects : List String) :
    IO (Except Error (Responder Client)) := do
  let model ← Std.Mutex.new ({} : Model)
  let faults ← Std.CloseableChannel.new (capacity := none)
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
        let _ ← IO.asTask (serveSubscription ops client service model faults subscription)
        pure ()
      let _ ← IO.asTask do
        let _ ← ops.waitClosed client
        Std.CloseableChannel.Sync.close faults
      return .ok { client, faults }

end Nats.Service.Runtime
