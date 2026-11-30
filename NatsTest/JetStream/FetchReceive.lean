/-
  Checks for `Nats.JetStream.Fetch.Receive`: the batch bound, heartbeat
  handling, terminal statuses, and the batch view an adapter returns.

  Every check drives `step` with literal states and events and compares the
  retained array itself, so a transition that recorded the right count while
  keeping the wrong messages could not pass.  The overflow check keeps the full
  three-message array beside the dropped fourth delivery as the positive control
  for the same comparison: the first three are retained and the fourth leaves the
  state unchanged.  The heartbeat check delivers a third message after the
  heartbeat, which shows the heartbeat consumed no slot.  The terminal check
  sends a further delivery after the status, and the delivered-status check
  hands a status message to the delivery event, so classification is exercised
  through the same transition an adapter calls.  The batch view check compares
  the whole `Batch` value, messages and ending status together.
-/
import Nats.JetStream.Fetch.Receive
import NatsTest.Harness

namespace NatsTest.JetStream.FetchReceive

open NatsTest
open Nats
open Nats.Wire
open Nats.JetStream.Fetch
open Nats.JetStream.Fetch.Receive

/-- The request the ordered-delivery checks fill: three messages wanted. -/
private def request : FetchRequest := { batch := 3 }

/-- A delivered message with its own acknowledgement subject and body, so a
retained list records the arrival order. -/
private def delivered (name : String) : Nats.Msg :=
  { subject := viewOfString "deliver.ORDERS.worker"
    reply := some (viewOfString s!"$JS.ACK.ORDERS.worker.1.{name}.9.9.1")
    payload := viewOfString name }

/-- A message whose header block carries only a status, as the server sends one
on a fetch inbox. -/
private def statusMessage (code : Nat) (description : String) : Nats.Msg :=
  { subject := viewOfString "deliver.ORDERS.worker"
    headers := some
      { status := some { code, description := viewOfString description } }
    payload := default }

/-- The four distinct deliveries the ordered checks use. -/
private def first : Nats.Msg := delivered "one"
private def second : Nats.Msg := delivered "two"
private def third : Nats.Msg := delivered "three"
private def fourth : Nats.Msg := delivered "four"

/-- The statuses the terminal and heartbeat checks use, with the exact
description bytes a server would send. -/
private def deleted : Status := Status.consumerDeleted (viewOfString "Consumer Deleted")
private def timeout : Status := Status.requestTimeout (viewOfString "Request Timeout")
private def heartbeat : Status := Status.idleHeartbeat (viewOfString "Idle Heartbeat")

/-- Batch 3 accepts three deliveries in arrival order, leaves the request
unchanged, and records no ending status. -/
def acceptsBatchInOrder : IO Result :=
  let name := "a batch of 3 retains three deliveries in arrival order"
  let afterFirst := step (State.initial request) (.delivery first)
  let afterSecond := step afterFirst (.delivery second)
  let afterThird := step afterSecond (.delivery third)
  check name
    (afterThird.messages == #[first, second, third] &&
      afterThird.messages.size == 3 &&
      afterThird.request == request &&
      afterThird.status == none)
    s!"messages {repr afterThird.messages}, size {afterThird.messages.size}, \
      request {repr afterThird.request}, status {repr afterThird.status}"

/-- A fourth delivery past batch 3 is not retained: the state after it is the
full batch unchanged, while the same comparison retained the first three. -/
def fourthNotRetained : IO Result :=
  let name := "a fourth delivery past batch 3 is not retained"
  let full :=
    step (step (step (State.initial request) (.delivery first)) (.delivery second))
      (.delivery third)
  let afterFourth := step full (.delivery fourth)
  check name
    (full.messages == #[first, second, third] &&
      afterFourth == full &&
      afterFourth.messages == #[first, second, third] &&
      afterFourth.messages.size == 3)
    s!"full {repr full.messages}, after fourth messages {repr afterFourth.messages}, \
      unchanged {afterFourth == full}"

/-- An idle heartbeat changes nothing and consumes no slot: after it the state
is unchanged, and a third delivery is still retained. -/
def idleHeartbeatIgnored : IO Result :=
  let name := "an idle heartbeat changes nothing and does not consume a slot"
  let twoDelivered :=
    step (step (State.initial request) (.delivery first)) (.delivery second)
  let afterHeartbeat := step twoDelivered (.status heartbeat)
  let afterThird := step afterHeartbeat (.delivery third)
  check name
    (afterHeartbeat == twoDelivered &&
      afterHeartbeat.status == none &&
      afterThird.messages == #[first, second, third] &&
      afterThird.messages.size == 3)
    s!"after heartbeat {repr afterHeartbeat}, third messages {repr afterThird.messages}, \
      size {afterThird.messages.size}"

/-- A terminal status is recorded with its description, and a later delivery is
not retained. -/
def terminalStatusRecorded : IO Result :=
  let name := "a terminal status is recorded and later deliveries are not retained"
  let oneDelivered := step (State.initial request) (.delivery first)
  let ended := step oneDelivered (.status timeout)
  let afterDelivery := step ended (.delivery second)
  check name
    (ended.status == some timeout &&
      ended.messages == #[first] &&
      afterDelivery == ended &&
      afterDelivery.messages == #[first] &&
      afterDelivery.status == some timeout)
    s!"ended status {repr ended.status}, messages {repr ended.messages}, \
      after delivery {repr afterDelivery}"

/-- A status message handed to the delivery event is classified as its status:
the status is recorded and no message is retained for it. -/
def deliveredStatusRecorded : IO Result :=
  let name :=
    "a delivery event carrying a status header records the status instead of a message"
  let arrived := statusMessage 409 "Consumer Deleted"
  let ended := step (State.initial request) (.delivery arrived)
  check name
    (ended.messages == #[] &&
      ended.messages.size == 0 &&
      ended.status == some deleted)
    s!"messages {repr ended.messages}, status {repr ended.status}"

/-- A batch 1 request retains exactly the one delivery, so the retained count
equals the requested batch. -/
def tightBound : IO Result :=
  let name := "a batch of 1 retains exactly one delivery and the bound is tight"
  let single : FetchRequest := { batch := 1 }
  let after := step (State.initial single) (.delivery first)
  check name
    (after.messages == #[first] &&
      after.messages.size == 1 &&
      after.messages.size == single.batch)
    s!"messages {repr after.messages}, size {after.messages.size}, \
      batch {single.batch}"

/-- The batch view binds the state's retained messages and ending status: an
empty state is the empty batch, and an ended state carries both parts. -/
def batchView : IO Result :=
  let name :=
    "the batch view carries the retained messages and the status that ended the batch"
  let ended := step (step (State.initial request) (.delivery first)) (.status deleted)
  let expected : Batch := { messages := [first], status := some deleted }
  let empty : Batch := {}
  check name
    (ended.toBatch == expected && (State.initial request).toBatch == empty)
    s!"ended {repr ended.toBatch}, expected {repr expected}, \
      initial {repr (State.initial request).toBatch}"

/-- Every receive-check. -/
def run : IO (List Result) := do
  let ordered ← acceptsBatchInOrder
  let overflow ← fourthNotRetained
  let idle ← idleHeartbeatIgnored
  let terminal ← terminalStatusRecorded
  let deliveredStatus ← deliveredStatusRecorded
  let tight ← tightBound
  let batch ← batchView
  return [ordered, overflow, idle, terminal, deliveredStatus, tight, batch]

end NatsTest.JetStream.FetchReceive
