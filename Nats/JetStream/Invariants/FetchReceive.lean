/-
  The receive transition's batch-bound invariant.

  `step_preserves_batchBound` says a state that has retained no more messages
  than its request asked for still has retained no more after one event.  The
  statement is about `Nats.JetStream.Fetch.Receive.step`, so a proof talks about
  the state an adapter receives rather than a second model of it.

  Only the branch that accepts a delivery can lengthen the retained array, and
  it appends only when the array is shorter than `FetchRequest.batch`; every
  other branch leaves it alone.  Because no transition rewrites `request`, the
  bound the post-state is held to is the pre-state's own.

  The literal witness after the statement starts from the empty initial state of
  a request for one message, delivers one concrete message, and checks that the
  step retains exactly that message in the array and that the list-valued batch
  view holds the same one message, so the count is one and the bound is tight.
-/
import Nats.JetStream.Fetch.Receive

namespace Nats
namespace JetStream
namespace Invariants
namespace FetchReceive

open Nats
open Nats.Wire
open Nats.JetStream.Fetch
open Nats.JetStream.Fetch.Receive

/-! ## The branch lemmas -/

/-- The `true` half of a `Bool`-conditioned `if`. -/
private theorem ite_bool_true {α : Sort u} (b : Bool) (x y : α) (h : b = true) :
    (if b then x else y) = x := by
  subst h
  rfl

/-- The `false` half of a `Bool`-conditioned `if`. -/
private theorem ite_bool_false {α : Sort u} (b : Bool) (x y : α) (h : b = false) :
    (if b then x else y) = y := by
  subst h
  rfl

/-- A boolean condition that is not `true` is `false`. -/
private theorem eq_false_of_ne_true {b : Bool} (h : b ≠ true) : b = false := by
  cases b
  · rfl
  · exact absurd rfl h

/-- Recording a status leaves the retained messages exactly as they were. -/
private theorem recordStatus_messages (state : State) (status : Status) :
    (recordStatus state status).messages = state.messages := by
  unfold recordStatus
  by_cases h : (status.endsBatch && !state.finished) = true
  · rw [ite_bool_true _ _ _ h]
  · rw [ite_bool_false _ _ _ (eq_false_of_ne_true h)]

/-- A status transition preserves the bound, because it never appends. -/
private theorem recordStatus_preserves (state : State) (status : Status)
    (hstate : state.messages.size ≤ state.request.batch) :
    (recordStatus state status).messages.size ≤ state.request.batch := by
  rw [recordStatus_messages]
  exact hstate

/-- An accepted delivery preserves the bound: `hasRoom` is exactly the
condition that the count after the push stays within the batch, and a dropped
delivery leaves the count untouched. -/
private theorem acceptDelivery_preserves (state : State) (message : Msg)
    (hstate : state.messages.size ≤ state.request.batch) :
    (acceptDelivery state message).messages.size ≤ state.request.batch := by
  unfold acceptDelivery
  by_cases h : (!state.finished && state.hasRoom) = true
  · rw [ite_bool_true _ _ _ h]
    have hparts : !state.finished = true ∧ state.hasRoom = true :=
      Eq.mp (Bool.and_eq_true _ _) h
    have hlt : state.messages.size < state.request.batch :=
      of_decide_eq_true hparts.2
    rw [Array.size_push]
    exact Nat.succ_le_of_lt hlt
  · rw [ite_bool_false _ _ _ (eq_false_of_ne_true h)]
    exact hstate

/-- Applying a received message preserves the bound: classification sends it to
the status branch, which never appends, or to the delivery branch, which the
room condition bounds. -/
private theorem stepMessage_preserves (state : State) (message : Msg)
    (hstate : state.messages.size ≤ state.request.batch) :
    (stepMessage state message).messages.size ≤ state.request.batch := by
  unfold stepMessage
  split
  · exact acceptDelivery_preserves state _ hstate
  · exact recordStatus_preserves state _ hstate

/-! ## The batch-bound claim -/

/-- One receive event never leaves more messages retained than the request
asked for: a state within its batch bound stays within it. -/
theorem step_preserves_batchBound
    (state : Nats.JetStream.Fetch.Receive.State)
    (event : Nats.JetStream.Fetch.Receive.Event)
    (hstate : state.messages.size ≤ state.request.batch) :
    (Nats.JetStream.Fetch.Receive.step state event).messages.size ≤
      state.request.batch := by
  rcases event with message | status
  · exact stepMessage_preserves state message hstate
  · exact recordStatus_preserves state status hstate

/-! ## A concrete witness -/

/-- The delivered message: subject and body set, no header block. -/
private def witnessMessage : Msg :=
  { subject := viewOfString "deliver.ORDERS.worker"
    reply := some (viewOfString "$JS.ACK.ORDERS.worker.1.9.9.9.1")
    payload := viewOfString "work" }

/-- The witness request asks for exactly one message. -/
private def witnessRequest : FetchRequest := { batch := 1 }

/-- The witness state is the empty initial state of that request. -/
private def witnessState : State := State.initial witnessRequest

/-- The witness: the state starts with an empty array and within the bound, one
`.delivery` event for a concrete message is retained exactly once, the theorem
applies to it, the count equals the requested batch so the bound is tight, and
the list-valued batch view carries that same one message. -/
example :
    witnessState.messages = #[] ∧
      witnessState.messages.size ≤ witnessRequest.batch ∧
      (step witnessState (.delivery witnessMessage)).messages.size ≤
        witnessRequest.batch ∧
      (step witnessState (.delivery witnessMessage)).messages.size = 1 ∧
      (step witnessState (.delivery witnessMessage)).messages.size =
        witnessRequest.batch ∧
      (step witnessState (.delivery witnessMessage)).toBatch.messages =
        [witnessMessage] ∧
      (step witnessState (.delivery witnessMessage)).toBatch.messages.length = 1 := by
  refine ⟨rfl, by decide, ?_, by decide, by decide, ?_, ?_⟩
  · exact step_preserves_batchBound witnessState (.delivery witnessMessage) (by decide)
  · show ((#[] : Array Nats.Msg).push witnessMessage).toList = [witnessMessage]
    rw [Array.toList_push]
    rfl
  · show ((#[] : Array Nats.Msg).push witnessMessage).toList.length = 1
    rw [Array.toList_push]
    rfl

end FetchReceive
end Invariants
end JetStream
end Nats
