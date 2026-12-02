/-
  Publish-with-acknowledgement and submit-and-wait over the TCP transport.

  `publishWithAck` uses the transport's bounded request: it subscribes to a
  generated reply inbox before publishing, carries the ordered header block in
  the same frame, and settles the attempt with the first answer or the
  caller's deadline.  That is the existing operation that carries a reply
  subject and a header block together, and an acknowledged publish needs both —
  the reply inbox receives the stream's acknowledgement, and the `Nats-Msg-Id`
  header carries the identity a retry reuses.  `Client.publishWithReply` has no
  header parameter, so it cannot carry that identity; this module does not use
  it and changes neither client module.

  A submit has two answers on two inboxes.  `submit` subscribes the
  application inbox the caller supplied before publishing, starts the bounded
  request on the work subject in its own task so the stream's acknowledgement
  arrives on a generated reply inbox, and waits on the application
  subscription for the caller's result concurrently, under one absolute
  deadline that both waits enforce themselves: an application delivery or an
  acknowledgement observed at or after that deadline never settles the route.

  The decisions are `Nats.JetStream.Submit`'s.  This module builds the header
  block, subscribes and calls the client, feeds the acknowledgement and each
  application delivery into `Route.step`, and returns the joined
  `SubmitResult`; no correlation or duplicate-window state lives here.

  This is a transport adapter, not an advertised route. Its `submit` path is
  exercised by the service example's JS1–JS3 scenarios through
  `JetStreamServiceCaller` against a local `nats-server` v2.15.3; that is
  service-composition coverage, not a dedicated adapter-package broker contract.
-/
import NatsTransport.Client
import Nats.JetStream.Submit

namespace Nats
namespace Transport
namespace TCP
namespace JetStream

open Std
open Std.Async

/-- Publish one message with a `Nats-Msg-Id` header and return the stream's
classified acknowledgement.

The acknowledgement arrives on the request's generated reply inbox and the wait
is bounded by `timeoutMs`.  A client refusal is the outer error; the
acknowledgement, the deadline, a no-responders status and a close are the
model's typed `PublishOutcome`.  A reply that is not a publish acknowledgement
is an error text rather than a guessed outcome. -/
def publishWithAck (client : Client) (subject : String) (payload : ByteArray)
    (messageId : String) (timeoutMs : Nat := 5000) :
    IO (Except String Nats.JetStream.Submit.PublishOutcome) := do
  let headers := Nats.JetStream.Submit.messageIdHeaders messageId
  match ← client.request subject payload timeoutMs (some headers) with
  | .error error => return .error error.message
  | .ok result =>
    match Nats.JetStream.Submit.publishOutcomeOfResult? result with
    | .error problem => return .error problem
    | .ok outcome => return .ok outcome

/-- Withdraw the application subscription as the submit's cleanup, reporting a
refusal the submit should carry.

A client that has ended refuses the withdrawal because the subscription went
with it, so an end (`.transport` or `.tls`) is not a cleanup failure.  Any
other refusal — the session rejecting the command, or a subject the exact-key
lookup cannot match — is returned so the submit can report it beside the
answer it was already returning. -/
private def withdrawApplication (client : Client) (subscription : Subscription) :
    IO (Option String) := do
  match ← client.unsubscribe subscription with
  | .ok () => return none
  | .error (.transport _) => return none
  | .error (.tls _) => return none
  | .error error => return some error.message

/-- An operation's failure with the cleanup's own failure appended when the
application inbox could not be withdrawn. -/
private def withCleanupContext (problem : String) (cleanup : Option String) : String :=
  match cleanup with
  | none => problem
  | some failure =>
    s!"{problem} (withdrawing the application inbox also failed: {failure})"

/-- What one race on a submit's application inbox produced: a delivery, the
client's end, or the shared deadline. -/
private inductive ApplicationWait where
  /-- The application inbox handed over a message. -/
  | message (msg : Nats.Msg)
  /-- The client ended, closing the inbox with nothing left in it. -/
  | ended
  /-- The shared deadline elapsed. -/
  | deadline

/-- Wait for the caller's application result until the absolute `deadline`,
racing the subscription's inbox against the time left and feeding each
delivery, the subscription's end and the deadline into the route.

The deadline is a strict cutoff for the outcome: it is read before every
receive and again whenever a delivery or the subscription's end is observed,
so a delivery observed at or after it is discarded rather than entering the
route.  That intentionally drops an answer that arrived just before the
deadline but was only observed after it: the deadline is the cutoff, not the
arrival time.  A delivery on exactly the route's application inbox settles the
outcome; a delivery on any other subject leaves it pending and the wait
continues with a fresh race.  A subscription that has ended is the client's
close, carrying the cause the client reports, unless the deadline has already
passed.  The expired deadline settles a pending outcome as `Outcome.deadline`;
the acknowledgement field is left as it is.  The race is armed only while time
remains, and the losing selector is cancelled, so a deadline leaves no receive
waiting in the mailbox. -/
private partial def awaitApplicationResult (client : Client)
    (subscription : Subscription)
    (deadline : Nat) (route : Nats.JetStream.Submit.Route) :
    IO (Except String Nats.JetStream.Submit.Route) := do
  if route.outcome.isSome then
    return .ok route
  -- The deadline is read before the receive: a delivery the transport hands
  -- over after it is not taken, so a late answer cannot settle as `.replied`.
  let now ← IO.monoMsNow
  if deadline ≤ now then
    return .ok (Nats.JetStream.Submit.Route.step route .resultDeadline)
  match ← Std.CloseableChannel.tryRecv subscription.mailbox with
  | some message =>
    -- The message is already taken, so the deadline is read again: one
    -- observed at or after it is discarded rather than settling `.replied`.
    let now ← IO.monoMsNow
    if deadline ≤ now then
      return .ok (Nats.JetStream.Submit.Route.step route .resultDeadline)
    awaitApplicationResult client subscription deadline
      (Nats.JetStream.Submit.Route.step route (.result message))
  | none =>
    let wait ← Async.block do
      let arriving : Selectable ApplicationWait :=
        { selector := Std.CloseableChannel.recvSelector subscription.mailbox
          cont := fun
            | some message => pure (.message message)
            | none => pure .ended }
      let expiring : Selectable ApplicationWait :=
        { selector := ← Selector.sleep
            (Time.Millisecond.Offset.ofNat (deadline - now))
          cont := fun () => pure .deadline }
      Selectable.one #[arriving, expiring]
    match wait with
    | .message message =>
      -- The race resolves at the moment the message is taken; that moment is
      -- checked against the deadline before the message enters the route.
      let now ← IO.monoMsNow
      if deadline ≤ now then
        return .ok (Nats.JetStream.Submit.Route.step route .resultDeadline)
      awaitApplicationResult client subscription deadline
        (Nats.JetStream.Submit.Route.step route (.result message))
    | .deadline =>
      -- The deadline settles the outcome directly: the mailbox is not read
      -- again, so a delivery that arrived after it cannot become the result.
      return .ok (Nats.JetStream.Submit.Route.step route .resultDeadline)
    | .ended =>
      -- An end observed at or after the deadline is the deadline, not a close.
      let now ← IO.monoMsNow
      if deadline ≤ now then
        return .ok (Nats.JetStream.Submit.Route.step route .resultDeadline)
      let cause ← client.waitClosed
      return .ok (Nats.JetStream.Submit.Route.step route (.closed cause))

/-- What the acknowledgement task itself produced: an I/O failure, or the
request's settlement (an error text or the classified outcome). -/
private abbrev AcknowledgementTaskResult :=
  Except IO.Error (Except String Nats.JetStream.Submit.PublishOutcome)

/-- What the bounded wait on the acknowledgement task produced: the task's own
result, or the shared deadline. -/
private inductive AcknowledgementWait where
  /-- The acknowledgement request finished before the deadline. -/
  | finished (result : AcknowledgementTaskResult)
  /-- The shared deadline elapsed first. -/
  | deadline

/-- Wait for the acknowledgement task's result until the absolute `deadline`,
cancelling the task when the deadline passes first.

The deadline is a strict cutoff for the acknowledgement: it is read before the
task's completion is checked and again once a completion is observed, so a task
that finishes at or after the deadline is not accepted as the reply and the
route records `PublishOutcome.deadline` instead.  That intentionally rejects a
task that completed just before the deadline but is only observed after it: the
deadline is the cutoff, not the completion time.  The task is cancelled on that
path so the request's own bounded wait does not outlive the submit.

`nowMs` is the reading both checks use, so a check can drive the wait with a
scripted clock and reach a completion observed exactly at the deadline, which
a wall clock cannot be relied on to hit. -/
private partial def awaitAckUntilWith (nowMs : IO Nat)
    (ackTask : Task AcknowledgementTaskResult) (deadline : Nat) :
    IO AcknowledgementWait := do
  let now ← nowMs
  if deadline ≤ now then
    IO.cancel ackTask
    return .deadline
  if ← IO.hasFinished ackTask then
    -- Completion is observed here, so the deadline is read again: one that
    -- passed between the check above and this observation rejects the task.
    let now ← nowMs
    if deadline ≤ now then
      IO.cancel ackTask
      return .deadline
    return .finished ackTask.get
  IO.sleep 5
  awaitAckUntilWith nowMs ackTask deadline

/-- Wait for the acknowledgement task's result until the absolute `deadline`,
reading the system clock. -/
private def awaitAckUntil (ackTask : Task AcknowledgementTaskResult)
    (deadline : Nat) : IO AcknowledgementWait :=
  awaitAckUntilWith IO.monoMsNow ackTask deadline

/-- Settle the route's acknowledgement from the acknowledgement task's result
or the shared deadline.

The application wait's close settles both fields in the pure route, because a
close ends both waits; the acknowledgement task's own result must not be
preempted by that close.  The acknowledgement field is therefore cleared
first, so this settlement — the task's result or `.deadline` — is the field's
first settlement.  The outcome field, including a close, is preserved. -/
private def mergeAcknowledgement (route : Nats.JetStream.Submit.Route)
    (acknowledgement : Nats.JetStream.Submit.PublishOutcome) :
    Nats.JetStream.Submit.Route :=
  Nats.JetStream.Submit.Route.step
    { route with acknowledgement := none } (.acknowledgement acknowledgement)

/-- Submit one message and wait for the application's result on the inbox the
caller supplied.

The application inbox is subscribed before the work is published, so a result
that arrives while the stream's acknowledgement is still pending is held
rather than missed.  The publication's `Nats-Msg-Id` header travels with it, so
a retry that reuses the message id within the stream's duplicate window stores
no second message.

The acknowledgement request runs in its own task, while the application wait
runs immediately under the same absolute deadline and the acknowledgement wait
polls that task against it.  Both waits treat the deadline as a strict cutoff:
an application delivery or an acknowledgement task result observed at or after
it is rejected, so neither settles on an answer the deadline has already
passed.

The stream's acknowledgement is classified into `SubmitResult.acknowledgement`
and never settles the application outcome.  The outcome settles on the first
message whose subject is exactly `applicationInbox`, on the shared absolute
deadline of `timeoutMs`, or on the client's close.  A pending acknowledgement
at that deadline is `PublishOutcome.deadline`, and so is an acknowledgement
task that finishes at or after it.  A client close that settles the outcome
does not settle the acknowledgement: the acknowledgement task's own result, or
the deadline, settles that field.  A client refusal or a reply
that is not a publish acknowledgement is the outer error, and a withdrawal
that fails is reported beside the answer being returned.  A settled submit
whose inbox withdrawal is refused is an outer error rather than a silent
success. -/
def submit (client : Client) (submission : Nats.JetStream.Submit.Submission)
    (applicationInbox : String) (timeoutMs : Nat := 5000) :
    IO (Except String Nats.JetStream.Submit.SubmitResult) := do
  match ← client.subscribe applicationInbox with
  | .error error => return .error error.message
  | .ok subscription =>
    let now ← IO.monoMsNow
    let deadline := now + timeoutMs
    -- The request runs in its own task so the application wait starts now
    -- rather than after the request settles; both share the one deadline.
    let ackTask ← IO.asTask do
      match ← client.request submission.subject submission.payload timeoutMs
          (some submission.headers) with
      | .error error => return .error error.message
      | .ok result => return Nats.JetStream.Submit.publishOutcomeOfResult? result
    let route : Nats.JetStream.Submit.Route := { applicationInbox }
    let waited ←
      try
        pure (← awaitApplicationResult client subscription deadline route)
      catch error =>
        pure (.error s!"waiting for the application result failed: {error}")
    match waited with
    | .error problem =>
      -- The acknowledgement task is left to its own bounded wait: its answer
      -- cannot change the failure already being reported.
      let cleanup ← withdrawApplication client subscription
      return .error (withCleanupContext problem cleanup)
    | .ok route =>
      let route ←
        match ← awaitAckUntil ackTask deadline with
        | .finished (.error error) =>
          let cleanup ← withdrawApplication client subscription
          return .error
            (withCleanupContext s!"the acknowledgement request failed: {error}" cleanup)
        | .finished (.ok (.error problem)) =>
          let cleanup ← withdrawApplication client subscription
          return .error (withCleanupContext problem cleanup)
        | .finished (.ok (.ok acknowledgement)) =>
          pure (mergeAcknowledgement route acknowledgement)
        | .deadline =>
          -- The task finished at or after the deadline, or has not finished:
          -- its answer is not the acknowledgement, which was never accepted.
          pure (mergeAcknowledgement route .deadline)
      let cleanup ← withdrawApplication client subscription
      match Nats.JetStream.Submit.Route.result? route with
      | some settled =>
        match cleanup with
        | none => return .ok settled
        | some failure =>
          return .error
            s!"the submit settled but withdrawing the application inbox failed: {failure}"
      | none =>
        return .error
          (withCleanupContext
            "the submit route settled without both an application outcome and an acknowledgement"
            cleanup)

/- Focused checks for the two wait edges: the acknowledgement cutoff and the
application close's effect on a known acknowledgement.

They call the wait helpers directly, so they exercise the same code `submit`
uses rather than a copy of it.  Each returns whether the edge behaved as
documented; a driver prints the results and exits nonzero on a false. -/
namespace Testing

/-- An acknowledgement task observed as finished at the deadline is rejected:
the reading taken before the completion check is below the deadline and the
reading taken after it is the deadline itself, so the wait returns `.deadline`
rather than the task's own result.

The task is waited to completion first, so `IO.hasFinished` is already true and
the post-check reading decides.  The scripted clock returns `9` and then `10`
for the deadline `10`; a wall clock cannot be relied on to land a completion
exactly on the deadline. -/
def staleAcknowledgementIsDeadline : IO Bool := do
  let ackTask ← IO.asTask (return (.ok (.acknowledged (.stored "ORDERS" 1)) :
    Except String Nats.JetStream.Submit.PublishOutcome))
  let _ ← IO.wait ackTask
  let readings ← IO.mkRef ([9, 10] : List Nat)
  let scriptedClock : IO Nat := do
    let remaining ← readings.get
    match remaining with
    | [] => return 10
    | reading :: rest =>
      readings.set rest
      return reading
  match ← awaitAckUntilWith scriptedClock ackTask 10 with
  | .deadline => return true
  | .finished _ => return false

/-- An acknowledgement task that finishes before the deadline is accepted with
its own result. -/
def timelyAcknowledgementIsAccepted : IO Bool := do
  let now ← IO.monoMsNow
  let ackTask ← IO.asTask (do
    return (.ok (.acknowledged (.stored "ORDERS" 1)) :
      Except String Nats.JetStream.Submit.PublishOutcome))
  match ← awaitAckUntil ackTask (now + 1000) with
  | .finished (.ok (.ok (.acknowledged (.stored "ORDERS" 1)))) => return true
  | _ => return false

/-- A route the application wait closed keeps the acknowledgement the task
reported, while the close still settles the outcome. -/
def closedRouteKeepsKnownAcknowledgement : IO Bool := do
  let closed := Nats.JetStream.Submit.Route.step
    ({ applicationInbox := "app.inbox" } : Nats.JetStream.Submit.Route)
    (.closed (some "shutdown"))
  let known : Nats.JetStream.Submit.PublishOutcome :=
    .acknowledged (.stored "ORDERS" 1)
  let merged := mergeAcknowledgement closed known
  return closed.acknowledgement == some (.closed (some "shutdown"))
    && merged.acknowledgement == some known
    && merged.outcome == some (.closed (some "shutdown"))

end Testing

end JetStream
end TCP
end Transport
end Nats
