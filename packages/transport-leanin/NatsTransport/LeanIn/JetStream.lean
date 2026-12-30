import NatsTransport.LeanIn.Client
import Nats.JetStream.Submit
import LeanIn.Runtime.Time
import LeanIn.Task.Error

/-!
# Publish-with-acknowledgement and submit-and-wait over the LeanIn carrier

`publishWithAck` uses the client's bounded request: the session subscribes to a
generated reply inbox and publishes the ordered header block in the same
transition, so the `Nats-Msg-Id` header and the inbox the stream acknowledges
on travel together.  The header block may also carry a typed per-message
`Nats-TTL` duration, built by `Nats.JetStream.Submit.publishHeaders?`: the
`Nats-Msg-Id` field stays first and `Nats-TTL` follows when present, and a
sub-second TTL is refused before any exchange.  That is the operation that
carries a reply subject and a header block together; `Client.publish` also
accepts an optional `headers : Option Nats.Headers.HeaderBlock := none` (`PUB`
for `none` and `HPUB` for a present block), and this module changes neither
client operation.

A submit has two answers on two inboxes.  `submit` subscribes the application
inbox the caller supplied before publishing, starts the bounded request on the
work subject in its own task so the stream's acknowledgement arrives on a
generated reply inbox, and waits on the application subscription for the
caller's result concurrently, under one absolute deadline that both waits
enforce themselves: an application delivery observed at or after that deadline
never settles the outcome, and an acknowledgement the client supplies at or
after it settles the acknowledgement field as the deadline.  An acknowledgement
supplied before it stays settled even when the application outcome runs to the
deadline.

The decisions are `Nats.JetStream.Submit`'s.  This module builds the header
block, subscribes, calls the client, feeds the acknowledgement and each
application delivery into `Route.step`, and returns the joined
`SubmitResult`; no correlation or duplicate-window state lives here.

A client operation's typed `ConnectionError` is the outer failure, because that is
the client's own channel.  A reply that is not a publish acknowledgement and a
withdrawal that was refused are the inner `String`, which is the split the TCP
and WebSocket adapters use: neither is the session ending on bad input, so
neither is reported as `ConnectionError.protocol`.

This is a transport adapter, not an advertised route.
-/

namespace Nats
namespace Transport
namespace LeanIn
namespace JetStream

open _root_.LeanIn

/-- Lift a plain `Async` computation onto this module's typed error channel. -/
private def liftAsync {ε α : Type} (computation : Task.Async α) :
    Task.EAsync ε α :=
  Task.EAsync.ofAsync computation

/-- Run a plain `IO` action on this module's typed error channel. -/
private def liftIO {ε α : Type} (action : IO α) : Task.EAsync ε α :=
  Task.EAsync.ofAsync (Task.Async.ofIO action)

/-- Re-expose a computation's typed failure as its `Except` value, so a failure
can be handed to a cleanup path without its type being lost. -/
private def captureClient {α : Type} (computation : Task.EAsync ConnectionError α) :
    Task.EAsync ConnectionError (Except ConnectionError α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- The production live clock the client's own deadlines use.

`Clock.live` reads the same monotone clock and arms the same libuv timing wheel
as the client's internal deadlines, so a submit's budget and the request's own
timeout advance together.  The hooks value is part of `Clock.live`'s signature
and is not read by it. -/
private def liveClock : Task.EAsync ConnectionError Runtime.Clock := do
  liftIO do
    let hooks ← Runtime.Hooks.new
    return Runtime.Clock.live hooks

/-- The monotonic-millisecond budget left until an absolute deadline. -/
private def remainingMs (deadline : Nat) : Task.EAsync ConnectionError Nat := do
  let now ← liftIO IO.monoMsNow
  return if deadline ≤ now then 0 else deadline - now

/-- Publish one message with a `Nats-Msg-Id` header and an optional per-message
`Nats-TTL`, and return the stream's classified acknowledgement.

The header block is `Nats.JetStream.Submit.publishHeaders? messageId ttlNs`:
`Nats-Msg-Id` first and `Nats-TTL` appended when `ttlNs` is present.  A refused
TTL — shorter than one second — is returned as the inner error before any
exchange.  The acknowledgement arrives on the request's generated reply inbox,
and the wait is bounded by `timeoutMs`.  The request operation's own settlement
is the model's typed `PublishOutcome`: an acknowledgement, the deadline, a
no-responders status or a close.  A reply that is not a publish acknowledgement
is an error text rather than a guessed outcome. -/
def publishWithAck (client : Client) (subject : String) (payload : ByteArray)
    (messageId : String) (timeoutMs : Nat := 5000) (ttlNs : Option Nat := none) :
    Task.EAsync ConnectionError (Except String Nats.JetStream.Submit.PublishOutcome) := do
  match Nats.JetStream.Submit.publishHeaders? messageId ttlNs with
  | .error problem => pure (.error problem)
  | .ok headers =>
    match ← captureClient
        (Client.request client subject payload (some timeoutMs) (some headers)) with
    | .error error => throw error
    | .ok result => pure (Nats.JetStream.Submit.publishOutcomeOfResult? result)

/-- The text a client's typed failure reports beside a submit's answer. -/
private def errorText (error : ConnectionError) : String :=
  error.message

/-- Withdraw the application subscription as the submit's cleanup, reporting a
refusal the submit should carry.

A client that has ended refuses the withdrawal because the subscription went
with it; the refusal is the session's own `Phase.closed` command error, and an
end is not a cleanup failure.  An end observed during the withdrawal — the
channel or session failing, the peer closing, the session ending on bad input —
has already ended the subscription's mailbox in the terminal finalizer, so it
is not a cleanup failure either.  Any other refusal — the session rejecting the
command, or a subject the exact-key lookup cannot match — is returned so the
submit can report it beside the answer it was already returning. -/
private def withdrawApplication (client : Client) (subscription : Subscription) :
    Task.EAsync ConnectionError (Option String) := do
  match ← captureClient (Client.unsubscribe client subscription) with
  | .ok () => return none
  | .error error =>
    match error with
    | .command (.phase (.closed _)) => return none
    | .transport _ => return none
    | .tls _ => return none
    | .peerClosed => return none
    | .protocol _ => return none
    | .handleClosed => return none
    | _ => return some (errorText error)

/-- An operation's failure with the cleanup's own failure appended when the
application inbox could not be withdrawn. -/
private def withCleanupContext (problem : String) (cleanup : Option String) : String :=
  match cleanup with
  | none => problem
  | some failure =>
    s!"{problem} (withdrawing the application inbox also failed: {failure})"

/-- Wait for the caller's application result until the absolute `deadline`,
racing the subscription's inbox against the time left and feeding each
delivery, the subscription's end and the deadline into the route.

The deadline is a strict cutoff for the outcome: it is read before every
receive and again whenever a delivery or the subscription's end is observed, so
a delivery observed at or after it is discarded rather than entering the route.
That intentionally drops an answer that arrived just before the deadline but was
only observed after it: the deadline is the cutoff, not the arrival time.  A
delivery on exactly the route's application inbox settles the outcome; a
delivery on any other subject leaves it pending and the wait continues with a
fresh race.  A subscription that has ended is the client's close, carrying the
cause the client reports, unless the deadline has already passed.  The expired
deadline settles a pending outcome as `Outcome.deadline`; the acknowledgement
field is left as it is.  The bounded receive is cancelled when its budget wins,
so a deadline leaves no `next` parked on the mailbox. -/
private partial def awaitApplicationResult (clock : Runtime.Clock) (client : Client)
    (subscription : Subscription)
    (deadline : Nat) (route : Nats.JetStream.Submit.Route) :
    Task.EAsync ConnectionError Nats.JetStream.Submit.Route := do
  if route.outcome.isSome then
    return route
  -- The deadline is read before the receive: a delivery the client hands over
  -- after it is not taken, so a late answer cannot settle as `.replied`.
  let now ← liftIO IO.monoMsNow
  if deadline ≤ now then
    return Nats.JetStream.Submit.Route.step route .resultDeadline
  let bounded ← liftAsync
    (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat (deadline - now))
      (Subscription.next subscription))
  match bounded with
  | none =>
    -- The deadline settles the outcome directly: the mailbox is not read
    -- again, so a delivery that arrived after it cannot become the result.
    return Nats.JetStream.Submit.Route.step route .resultDeadline
  | some (.error error) => throw error
  | some (.ok none) =>
    -- An end observed at or after the deadline is the deadline, not a close.
    let now ← liftIO IO.monoMsNow
    if deadline ≤ now then
      return Nats.JetStream.Submit.Route.step route .resultDeadline
    let cause ← Connection.waitClosedDetailed (Client.connection client)
    return Nats.JetStream.Submit.Route.step route (.closed (cause.map errorText))
  | some (.ok (some message)) =>
    -- The race resolves at the moment the message is taken; that moment is
    -- checked against the deadline before the message enters the route.
    let now ← liftIO IO.monoMsNow
    if deadline ≤ now then
      return Nats.JetStream.Submit.Route.step route .resultDeadline
    awaitApplicationResult clock client subscription deadline
      (Nats.JetStream.Submit.Route.step route (.result message))

/-- Settle the route's acknowledgement from the acknowledgement task's result
or the shared deadline.

The application wait's close settles both fields in the pure route, because a
close ends both waits; the acknowledgement task's own result must not be
preempted by that close.  The acknowledgement field is therefore cleared first,
so this settlement — the task's result or `.deadline` — is the field's first
settlement.  The outcome field, including a close, is preserved. -/
private def mergeAcknowledgement (route : Nats.JetStream.Submit.Route)
    (acknowledgement : Nats.JetStream.Submit.PublishOutcome) :
    Nats.JetStream.Submit.Route :=
  Nats.JetStream.Submit.Route.step
    { route with acknowledgement := none } (.acknowledgement acknowledgement)

/-- The acknowledgement request's settlement and the monotonic instant the
client returned it.

The instant is the cutoff evidence: an acknowledgement the client supplied
before the shared deadline settles the field even when the application wait
only consumes the result after that deadline.  It is an observed timestamp, not
another correlation or retry state. -/
private structure AcknowledgementSettlement where
  /-- The monotonic-millisecond instant `Client.request` returned. -/
  instant : Nat
  /-- The request's own settlement. -/
  result : Nats.RequestResult

/-- Settle the route's acknowledgement from one request settlement, applying the
shared deadline as a strict cutoff to the settlement's own instant.

An acknowledgement the client supplied before the deadline remains the field's
value; one supplied at or after it is the deadline.  The application outcome is
left as the route already holds it. -/
private def acknowledgementOf (route : Nats.JetStream.Submit.Route)
    (settlement : AcknowledgementSettlement) (deadline : Nat) :
    Task.EAsync ConnectionError (Except String Nats.JetStream.Submit.Route) := do
  if deadline ≤ settlement.instant then
    pure (.ok (mergeAcknowledgement route .deadline))
  else
    match Nats.JetStream.Submit.publishOutcomeOfResult? settlement.result with
    | .error problem => pure (.error problem)
    | .ok acknowledgement => pure (.ok (mergeAcknowledgement route acknowledgement))

/-- The settlement the acknowledgement task already supplied, if any, without
waiting. -/
private def suppliedSettlement
    (handle : Task.Task (Except ConnectionError AcknowledgementSettlement)) :
    Task.EAsync ConnectionError (Option AcknowledgementSettlement) := do
  match ← liftIO (Task.Join.value? handle.cell) with
  | some (.error error) => throw error
  | some (.ok settlement) => return some settlement
  | none => return none

/-- Wait for the acknowledgement task's settlement until the absolute
`deadline`, or report `none` when no settlement is available by then.

A settlement the task already supplied is taken without waiting, even at the
deadline's edge: it carries its own instant, and `acknowledgementOf` decides
whether that instant is before the cutoff.  A bounded await that loses to the
clock is rechecked for the same reason, so a result supplied just before the
deadline is not dropped merely because the await observed the clock first. -/
private def awaitAcknowledgement (clock : Runtime.Clock)
    (handle : Task.Task (Except ConnectionError AcknowledgementSettlement))
    (deadline : Nat) :
    Task.EAsync ConnectionError (Option AcknowledgementSettlement) := do
  match ← suppliedSettlement handle with
  | some settlement => return some settlement
  | none =>
    let budget ← remainingMs deadline
    if budget == 0 then
      -- The application wait consumed the whole budget; a settlement the task
      -- supplied while the last check ran is still taken.
      suppliedSettlement handle
    else
      let waited ← liftAsync
        (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat budget)
          (Task.Async.await handle))
      match waited with
      | none =>
        -- The bounded await lost at the deadline; a settlement the task had
        -- already supplied is still taken, and its own instant decides.
        suppliedSettlement handle
      | some (.error error) => throw error
      | some (.ok settlement) => return some settlement

/-- Submit one message and wait for the application's result on the inbox the
caller supplied.

`clock` is the live clock the two waits share, `deadline` is the absolute
instant both budgets end at, and the application subscription is already live.
The acknowledgement request is started in its own task, so the application wait
begins immediately rather than after the request settles.

The stream's acknowledgement is classified into `SubmitResult.acknowledgement`
and never settles the application outcome.  The outcome settles on the first
message whose subject is exactly `applicationInbox`, on the shared absolute
deadline, or on the client's close.  A pending acknowledgement at that deadline
is `PublishOutcome.deadline`, and so is one the client supplies at or after it.
An acknowledgement supplied before the deadline remains the field's value even
when the application outcome reaches that deadline, because the settlement
carries the instant the client returned it.  A client close that settles the
outcome does not settle the acknowledgement: the acknowledgement task's own
result, or the deadline, settles that field.  A client refusal or a reply that
is not a publish acknowledgement is the failure this returns; a withdrawal
failure is reported beside the answer being returned. -/
private def submitBody (clock : Runtime.Clock) (client : Client)
    (subscription : Subscription)
    (submission : Nats.JetStream.Submit.Submission)
    (headers : Nats.Headers.HeaderBlock)
    (applicationInbox : String) (deadline : Nat) :
    Task.EAsync ConnectionError (Except String Nats.JetStream.Submit.SubmitResult) := do
  let budget ← remainingMs deadline
  -- The request runs in its own task so the application wait starts now rather
  -- than after the request settles; both share the one deadline.  The task
  -- stamps the instant the client returned the settlement, so a value supplied
  -- before the cutoff is not mistaken for a late one just because the
  -- application wait consumed until after it.
  let ackHandle ← Task.MonadAsync.spawn
    (show Task.EAsync ConnectionError AcknowledgementSettlement from do
      let result ← captureClient
        (Client.request client submission.subject submission.payload (some budget)
          (some headers))
      let instant ← liftIO IO.monoMsNow
      match result with
      | .error error => throw error
      | .ok result => pure { instant, result })
  let route ←
    awaitApplicationResult clock client subscription deadline
      ({ applicationInbox } : Nats.JetStream.Submit.Route)
  let settlement ← awaitAcknowledgement clock ackHandle deadline
  let merged : Except String Nats.JetStream.Submit.Route ←
    match settlement with
    | none =>
      -- No settlement was available by the deadline: the acknowledgement field
      -- is the deadline, never a value the cutoff has already passed.
      pure (.ok (mergeAcknowledgement route .deadline))
    | some settlement => acknowledgementOf route settlement deadline
  match merged with
  | .error problem => pure (.error problem)
  | .ok route =>
    match Nats.JetStream.Submit.Route.result? route with
    | some settled => pure (.ok settled)
    | none =>
      pure (.error
        ("the submit route settled without both an application outcome and " ++
          "an acknowledgement"))

/-- Submit one message and wait for the application's result on the inbox the
caller supplied.

The submission's header block is validated by
`Nats.JetStream.Submit.Submission.headers?` before the application inbox is
subscribed or anything is published: a
sub-second `Nats-TTL` is returned as the inner error with no subscription and no
exchange.  The validated block carries the `Nats-Msg-Id` header and, when
present, `Nats-TTL`; a retry that reuses the message id within the stream's
duplicate window stores no second message.  The application inbox is subscribed
before the work is published, so a result that arrives while the stream's
acknowledgement is still pending is held rather than missed.

The acknowledgement request and the application wait run concurrently under one
absolute deadline of `timeoutMs`, started when the subscription is live.  Both
treat the deadline as a strict cutoff: an application delivery observed at or
after it is rejected, and an acknowledgement the client supplies at or after it
settles that field as the deadline.  An acknowledgement the client supplied
before it is retained even when the application outcome reaches the deadline;
the two fields settle independently on the same cutoff.

The stream's acknowledgement is classified into `SubmitResult.acknowledgement`
and never settles the application outcome.  A client refusal is the outer typed
failure; a reply that is not a publish acknowledgement is an inner error text.
A withdrawal that fails is reported beside the answer being returned, and a
settled submit whose inbox withdrawal is refused is an inner error rather than
a silent success.  A client failure from the body is not replaced by a cleanup
refusal: the body's typed failure is the actionable one, and the cleanup is
still attempted before it is rethrown. -/
def submit (client : Client) (submission : Nats.JetStream.Submit.Submission)
    (applicationInbox : String) (timeoutMs : Nat := 5000) :
    Task.EAsync ConnectionError (Except String Nats.JetStream.Submit.SubmitResult) := do
  match Nats.JetStream.Submit.Submission.headers? submission with
  | .error problem => pure (.error problem)
  | .ok headers => do
    let subscription ← Client.subscribe client applicationInbox
    -- Match the effective subscribed subject, including any handle subject prefix.
    let effectiveInbox := Subscription.subject subscription
    let clock ← liveClock
    let now ← liftIO IO.monoMsNow
    let deadline := now + timeoutMs
    let captured ← captureClient
      (submitBody clock client subscription submission headers effectiveInbox deadline)
    let cleanup ← withdrawApplication client subscription
    match captured with
    | .error error =>
      -- The body's typed failure is the operation's failure.  A cleanup refusal
      -- is attempted but cannot replace it: this channel carries one typed value.
      throw error
    | .ok (.error problem) =>
      pure (.error (withCleanupContext problem cleanup))
    | .ok (.ok settled) =>
      match cleanup with
      | none => pure (.ok settled)
      | some failure =>
        pure (.error
          s!"the submit settled but withdrawing the application inbox failed: {failure}")

end JetStream
end LeanIn
end Transport
end Nats
