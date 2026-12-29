/-
  Checks for `Nats.JetStream.Submit`: the publish acknowledgement's
  classification, the submit attempt's settlement, and the retry identity the
  stream's duplicate window deduplicates on.

  The classification check pairs a stored acknowledgement, a duplicate
  acknowledgement that differs from it only in the `duplicate` member, a stored
  acknowledgement of another stream and sequence, and a refusal whose error
  object is distinct from all three, so a classifier that read the wrong member
  or ignored one could not pass.

  The settlement checks drive an attempt whose inbox is a literal subject: an
  answer on exactly that inbox settles it and carries the answer, a subject that
  only shares the inbox's prefix leaves it pending, a deadline settles it as the
  typed deadline, and every event after the first settlement is ignored.  The
  bounded request's settled result keeps each failure as its own typed outcome.

  The retry check asserts that a retry keeps the submission — and so its
  `Nats-Msg-Id` header block — and changes only the inbox and the settled flag.
  The header check pins `publishHeaders?` and `Submission.headers?`: a no-TTL
  block is byte-identical to `messageIdHeaders`, a TTL block keeps
  `Nats-Msg-Id` first and appends `Nats-TTL` with the shared encoder's seconds
  spelling, and a sub-second TTL is refused with the encoder's message before
  any publish.
  The window check absorbs the acknowledgement that stores the retried
  submission, then the duplicate and the refusal, and asserts the
  acknowledgements report one stored message; a second message id stored
  afterwards is the control that the count recognizes a genuinely new stored
  message.

  The route check drives the two-answer route with scripted acknowledgement,
  application-result and deadline events in both orders.  It asserts that an
  acknowledgement settles only the acknowledgement field, that a result settles
  the outcome only when its subject is exactly the application inbox, that an
  acknowledgement and a result do not settle each other's field, and that the
  joined result appears only once both fields have settled.

  Every check is pure and deterministic: it supplies its own literal messages,
  deadline and acknowledgements and reads no clock, socket or broker.
-/
import Nats.JetStream.Submit
import NatsTest.Harness

namespace NatsTest.JetStream.Submit

open NatsTest
open Nats
open Nats.Headers
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Submit

/-! ## Acknowledgement classification -/

/-- A stored acknowledgement for `ORDERS` at sequence 7. -/
private def storedOrders : PubAckResult :=
  .ok { stream := "ORDERS", seq := 7, duplicate := false }

/-- The same acknowledgement marked as a duplicate: it differs from
`storedOrders` only in the `duplicate` member. -/
private def duplicateOrders : PubAckResult :=
  .ok { stream := "ORDERS", seq := 7, duplicate := true }

/-- A stored acknowledgement of another stream at another sequence. -/
private def storedPayments : PubAckResult :=
  .ok { stream := "PAYMENTS", seq := 41, duplicate := false }

/-- The refusal the acknowledgement classification reports. -/
private def refusalError : ApiError :=
  { code := 400, err_code := some 10003, description := some "bad request" }

/-- The refused acknowledgement: it carries `refusalError`. -/
private def refused : PubAckResult := .error refusalError

/-- Each acknowledgement classifies from its own members.  The duplicate
differs from the first stored acknowledgement only in the `duplicate` member,
and the second stored acknowledgement differs from it in both the stream and
the sequence, so a classifier reading another member or a constant cannot
produce all four classifications. -/
def classification : IO Result :=
  let name :=
    "a publish acknowledgement classifies as stored, duplicate or refused from its own members"
  let stored := classify storedOrders
  let duplicate := classify duplicateOrders
  let otherStream := classify storedPayments
  let refusedReceipt := classify refused
  check name
    (stored == .stored "ORDERS" 7 &&
      duplicate == .duplicate "ORDERS" 7 &&
      otherStream == .stored "PAYMENTS" 41 &&
      refusedReceipt == .refused refusalError)
    s!"stored {repr stored}, duplicate {repr duplicate}, \
      other stream {repr otherStream}, refused {repr refusedReceipt}"

/-! ## Submit settlement -/

/-- The inbox a caller's answer must arrive on. -/
private def callerInbox : String := "_INBOX.r5.caller.7"

/-- A subject that shares `callerInbox`'s prefix but is not the inbox. -/
private def nearInbox : String := callerInbox ++ ".late"

/-- A subject unrelated to the attempt's inbox. -/
private def unrelatedInbox : String := "_INBOX.r5.caller.8"

/-- The submission the settlement checks attempt. -/
private def workSubmission : Submission :=
  { subject := "jobs.run"
    payload := "echo this".toUTF8
    messageId := "job-4711" }

/-- An attempt that has not settled. -/
private def pendingAttempt : Attempt :=
  { submission := workSubmission, inbox := callerInbox, settled := false }

/-- A delivered message with its own subject and body. -/
private def answer (subject body : String) : Msg :=
  { subject := Wire.viewOfString subject, payload := Wire.viewOfString body }

/-- A reply settles an attempt only when its subject is exactly the attempt's
inbox, a deadline settles it as the typed deadline, and a settled attempt
ignores every later event.  The near and unrelated subjects leave the attempt
unchanged in the same run. -/
def settlement : IO Result :=
  let name := "a submit settles only on its exact reply inbox and only once"
  let reply := answer callerInbox "the answer"
  let matched := step pendingAttempt (.reply reply)
  let near := step pendingAttempt (.reply (answer nearInbox "a late answer"))
  let unrelated := step pendingAttempt (.reply (answer unrelatedInbox "somebody else"))
  let expired := step pendingAttempt .deadline
  let secondAnswer := step matched.1 (.reply (answer callerInbox "a second answer"))
  let deadlineAfter := step matched.1 .deadline
  check name
    (matched.2 == some (.replied reply) &&
      matched.1.settled &&
      matched.1.inbox == callerInbox &&
      matched.1.submission == workSubmission &&
      near.2.isNone && near.1 == pendingAttempt &&
      unrelated.2.isNone && unrelated.1 == pendingAttempt &&
      expired.2 == some Outcome.deadline && expired.1.settled &&
      secondAnswer.2.isNone && secondAnswer.1 == matched.1 &&
      deadlineAfter.2.isNone && deadlineAfter.1 == matched.1)
    s!"matched {repr matched.2}, near {repr near.2}, unrelated {repr unrelated.2}, \
      deadline {repr expired.2}, after settlement {repr secondAnswer.2}, \
      deadline after settlement {repr deadlineAfter.2}"

/-- An answered bounded request. -/
private def answeredResult : RequestResult := .ok (answer callerInbox "the answer")

/-- A bounded request whose deadline elapsed. -/
private def timeoutResult : RequestResult := .error .timeout

/-- A bounded request that nothing answered. -/
private def noRespondersResult : RequestResult := .error .noResponders

/-- A bounded request settled by a clean close. -/
private def cleanCloseResult : RequestResult := .error (.closed none)

/-- A bounded request settled by a close carrying a cause. -/
private def causedCloseResult : RequestResult := .error (.closed (some "shutdown"))

/-- A bounded request's settled result maps to its typed outcome: the answer is
the caller's result, and the deadline, no-responders status and close keep their
own variants, with the close's cause preserved. -/
def requestOutcomes : IO Result :=
  let name :=
    "a settled request maps its answer, deadline, no-responders status and close to typed outcomes"
  let answered := outcomeOfResult answeredResult
  let timedOut := outcomeOfResult timeoutResult
  let nobody := outcomeOfResult noRespondersResult
  let cleanClose := outcomeOfResult cleanCloseResult
  let causedClose := outcomeOfResult causedCloseResult
  check name
    (answered == .replied (answer callerInbox "the answer") &&
      timedOut == .deadline &&
      nobody == .noResponders &&
      cleanClose == .closed none &&
      causedClose == .closed (some "shutdown"))
    s!"answered {repr answered}, deadline {repr timedOut}, \
      no responders {repr nobody}, clean close {repr cleanClose}, \
      caused close {repr causedClose}"

/-! ## Retry identity and the duplicate window -/

/-- An attempt that already settled, so a retry also resets the flag. -/
private def settledAttempt : Attempt :=
  { submission := workSubmission, inbox := callerInbox, settled := true }

/-- The retry's fresh inbox. -/
private def retryInbox : String := "_INBOX.r5.caller.9"

/-- A retry keeps the submission — subject, payload, message id and TTL — and so
publishes exactly the header block the first attempt published; it changes only
the inbox and the settled flag. -/
def retryIdentity : IO Result :=
  let name :=
    "a retry keeps the submission's message id and header block and changes only the inbox"
  let retried := Attempt.retry settledAttempt retryInbox
  let before := Submission.headers? workSubmission
  let after := Submission.headers? retried.submission
  let id := after.toOption.bind messageIdOf
  let ttlSubmission : Submission := { workSubmission with ttlNs := some 1500000000 }
  let ttlRetried := Attempt.retry
    { settledAttempt with submission := ttlSubmission } retryInbox
  check name
    (retried.submission == workSubmission &&
      retried.submission.messageId == "job-4711" &&
      retried.submission.ttlNs == none &&
      after.toOption == before.toOption &&
      after.toOption.isSome &&
      id == some "job-4711" &&
      messageIdField == "Nats-Msg-Id" &&
      retried.inbox == retryInbox &&
      retried.settled == false &&
      ttlRetried.submission.ttlNs == some 1500000000 &&
      (Submission.headers? ttlRetried.submission).toOption ==
        (Submission.headers? ttlSubmission).toOption &&
      (Submission.headers? ttlRetried.submission).toOption.isSome)
    s!"submission kept {retried.submission == workSubmission}, \
      message id {repr retried.submission.messageId}, \
      header block kept {after.toOption == before.toOption}, \
      header id {repr id}, inbox {repr retried.inbox}, settled {retried.settled}, \
      ttl kept {ttlRetried.submission.ttlNs == some 1500000000}, \
      ttl header kept {(Submission.headers? ttlRetried.submission).toOption == (Submission.headers? ttlSubmission).toOption}"

/-- The encoded wire text of a header block, when it encodes. -/
private def encodedText (block : HeaderBlock) : Option String :=
  match HeaderBlock.encode block with
  | .ok bytes => String.fromUTF8? bytes
  | .error _ => none

/-- Publish headers bind `Nats-Msg-Id` first and append `Nats-TTL` from the
shared encoder when a TTL is present: no TTL is byte-identical to
`messageIdHeaders`, a TTL block carries the exact ordered wire text, and a
sub-second or zero TTL is refused with the encoder's one-second message while
the minimum accepted value and a TTL-bearing submission encode in the same run. -/
def ttlHeaders : IO Result :=
  let name :=
    "publish headers keep Nats-Msg-Id first, append Nats-TTL only when present and refuse sub-second TTLs"
  let baseBlock := messageIdHeaders "job-4711"
  let baseWire := "NATS/1.0\r\nNats-Msg-Id: job-4711\r\n\r\n"
  let ttlWire := "NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1.5s\r\n\r\n"
  let noTtl := publishHeaders? "job-4711"
  let ttlBlock := publishHeaders? "job-4711" (some 1500000000)
  let minimum := publishHeaders? "job-4711" (some 1000000000)
  let defaultSubmission := Submission.headers? workSubmission
  let ttlSubmission : Submission := { workSubmission with ttlNs := some 1500000000 }
  let submissionTtl := Submission.headers? ttlSubmission
  let tupleOk :=
    match noTtl, ttlBlock, minimum, defaultSubmission, submissionTtl with
    | .ok base, .ok withTtl, .ok minBlock, .ok defaultBlock, .ok submissionBlock =>
      base == baseBlock &&
        encodedText base == some baseWire &&
        base.fields.length == 1 &&
        withTtl.fields.length == 2 &&
        encodedText withTtl == some ttlWire &&
        withTtl.fields.head? ==
          some (Wire.viewOfString messageIdField, Wire.viewOfString "job-4711") &&
        withTtl.fields.getLast? ==
          some (Wire.viewOfString Ttl.header, Wire.viewOfString "1.5s") &&
        encodedText minBlock ==
          some "NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1s\r\n\r\n" &&
        defaultBlock == baseBlock &&
        submissionBlock == withTtl
    | _, _, _, _, _ => false
  let refused :=
    [publishHeaders? "job-4711" (some 0),
      publishHeaders? "job-4711" (some 999999999),
      Submission.headers? { workSubmission with ttlNs := some 500000000 }].all fun result =>
      match result with
      | .error message =>
        message.contains "at least one second" &&
          message.contains "1000000000"
      | .ok _ => false
  check name (tupleOk && refused)
    s!"no TTL {repr noTtl}, ttl {repr ttlBlock}, minimum {repr minimum}, \
      submission {repr submissionTtl}, refused {refused}"

/-- The stream's duplicate window as the acknowledgements report it: storing the
message stores one entry, the duplicate answer for the same message id adds no
second entry, and a refusal adds none.  Storing a second message id adds the
second entry, which is the control that the count recognizes a genuinely new
stored message rather than returning a constant. -/
def duplicateWindow : IO Result :=
  let name := "a retry's duplicate acknowledgement reports one stored message"
  let retried := Attempt.retry settledAttempt retryInbox
  let empty : Window := {}
  let first := empty.absorb retried.submission.messageId (.stored "ORDERS" 7)
  let afterDuplicate := first.absorb retried.submission.messageId (.duplicate "ORDERS" 7)
  let afterRefusal := afterDuplicate.absorb retried.submission.messageId (.refused refusalError)
  let afterNew := afterRefusal.absorb "job-4712" (.stored "ORDERS" 8)
  let expected : List Stored :=
    [ { messageId := retried.submission.messageId, stream := "ORDERS", seq := 7 }
    , { messageId := "job-4712", stream := "ORDERS", seq := 8 } ]
  check name
    (first.count == 1 &&
      afterDuplicate.count == 1 &&
      afterDuplicate.stored == first.stored &&
      afterRefusal.count == 1 &&
      afterNew.count == 2 &&
      afterNew.stored == expected)
    s!"first {first.count}, after duplicate {afterDuplicate.count}, \
      after refusal {afterRefusal.count}, after new message {afterNew.count}, \
      stored {repr afterNew.stored}"

/-! ## The two-answer route -/

/-- The acknowledgement the route check settles with. -/
private def storedAck : PublishOutcome := .acknowledged (.stored "ORDERS" 7)

/-- The application result the route check delivers on the caller's inbox. -/
private def listedResult : Msg := answer callerInbox "the answer"

/-- The route after a scripted event list, starting on the caller's application
inbox. -/
private def settledRoute (events : List RouteEvent) : Route :=
  events.foldl Route.step { applicationInbox := callerInbox }

/-- An acknowledgement and an application result settle separate fields of the
submit route in either event order: the acknowledgement alone never settles the
application outcome, a result settles it only on the exact application inbox,
each field keeps its first settlement, and the joined result appears only once
both fields have settled.  A shared-budget expiry settles whichever field is
still pending as `deadline`. -/
def routeDistinguishesAckFromResult : IO Result :=
  let name :=
    "an acknowledgement and an application result settle separate submit fields in either order"
  let ackOnly := settledRoute [.acknowledgement storedAck]
  let resultOnly := settledRoute [.result listedResult]
  let ackFirst := settledRoute [.acknowledgement storedAck, .result listedResult]
  let resultFirst := settledRoute [.result listedResult, .acknowledgement storedAck]
  let near := settledRoute [.acknowledgement storedAck, .result (answer nearInbox "a late answer")]
  let unrelated := settledRoute [.result (answer unrelatedInbox "somebody else")]
  let ackExpired := settledRoute [.acknowledgementDeadline]
  let resultExpired := settledRoute [.resultDeadline]
  let expired := settledRoute [.acknowledgementDeadline, .resultDeadline]
  let lateAck := settledRoute [.acknowledgementDeadline, .acknowledgement storedAck]
  let lateDeadline := settledRoute [.result listedResult, .resultDeadline]
  check name
    (ackOnly.acknowledgement == some storedAck &&
      ackOnly.outcome.isNone &&
      Route.result? ackOnly == none &&
      resultOnly.outcome == some (.replied listedResult) &&
      resultOnly.acknowledgement.isNone &&
      Route.result? resultOnly == none &&
      Route.result? ackFirst == some
        { outcome := .replied listedResult, acknowledgement := storedAck } &&
      Route.result? resultFirst == some
        { outcome := .replied listedResult, acknowledgement := storedAck } &&
      near.outcome.isNone &&
      near.acknowledgement == some storedAck &&
      unrelated.outcome.isNone &&
      unrelated.acknowledgement.isNone &&
      ackExpired.acknowledgement == some .deadline &&
      ackExpired.outcome.isNone &&
      resultExpired.outcome == some .deadline &&
      resultExpired.acknowledgement.isNone &&
      Route.result? expired == some
        { outcome := .deadline, acknowledgement := .deadline } &&
      lateAck.acknowledgement == some .deadline &&
      lateDeadline.outcome == some (.replied listedResult))
    s!"ack only {repr (Route.result? ackOnly)}, \
      result only {repr (Route.result? resultOnly)}, \
      ack first {repr (Route.result? ackFirst)}, \
      result first {repr (Route.result? resultFirst)}, \
      near {repr (Route.result? near)}, unrelated {repr (Route.result? unrelated)}, \
      ack deadline {repr (Route.result? ackExpired)}, \
      result deadline {repr (Route.result? resultExpired)}, \
      shared expiry {repr (Route.result? expired)}, \
      late ack {repr (Route.result? lateAck)}, \
      late deadline {repr (Route.result? lateDeadline)}"

/-- Every submit check. -/
def run : IO (List Result) := do
  let classified ← classification
  let settled ← settlement
  let outcomes ← requestOutcomes
  let retried ← retryIdentity
  let headers ← ttlHeaders
  let windowed ← duplicateWindow
  let routed ← routeDistinguishesAckFromResult
  return [classified, settled, outcomes, retried, headers, windowed, routed]

end NatsTest.JetStream.Submit
