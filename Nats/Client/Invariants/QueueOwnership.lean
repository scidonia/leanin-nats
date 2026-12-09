/-
  The queue's ownership statement for an ordinary delivery.

  When a delivery matches no pending request, `deliverTo` builds one `Msg` from
  the delivery's frame-backed views and hands it to the subscription whose sid
  the delivery names.  `deliverTo_queue_retains_exact_msg` says the arrival the
  queue accepts is retained unchanged: that exact `Msg` is either an element of
  the resulting interest's queue or the message held in its `block` slot.
-/
import Nats.Client.Session

namespace Nats
namespace Client
namespace Invariants
namespace QueueOwnership

open Nats
open Nats.Client.Session

/-! ## The accepted arrival is retained -/

/-- An arrival the queue accepts is retained: it is either in the resulting
queue or it is the message in the single `block` slot.  Only the room, the
drop-oldest replacement, and the `block` policy accept an arrival, and each
keeps the accepting message where the conclusion names it. -/
private theorem receive_accepted_mem (options : Options) (subscription : Subscription)
    (msg : Msg)
    (haccept : (Queue.receive options subscription msg).accepted = some msg) :
    msg ∈ (Queue.receive options subscription msg).subscription.queue ∨
      (Queue.receive options subscription msg).subscription.blocked = some msg := by
  unfold Queue.receive at haccept ⊢
  repeat' split
  all_goals simp_all [List.mem_append]

/-- An accepted ordinary delivery is retained as the exact `Msg` built from its
frame-backed views, either in the subscription's queue or in its block slot. -/
theorem deliverTo_queue_retains_exact_msg (state : State)
    (headers : Option Headers.HeaderBlock) (delivery : Connection.Delivery)
    (interest : Interest)
    (hnotRequest : state.requests.findByInboxView delivery.subject = none)
    (hinterest : state.findInterestView delivery.sid = some interest)
    (hnotRetired : interest.retired = false) :
    let msg : Msg :=
      { subject := delivery.subject, reply := delivery.replyTo,
        headers := headers, payload := delivery.payload }
    (Queue.receive interest.options interest.subscription msg).accepted = some msg →
    ∃ next, next ∈ (deliverTo state headers delivery).1.interests ∧
      (msg ∈ next.subscription.queue ∨ next.subscription.blocked = some msg) := by
  dsimp only
  intro haccept
  have hfind : state.interests.find?
      (fun other => Wire.viewEqString delivery.sid other.subscription.sid) =
        some interest := by
    simpa only [State.findInterestView] using hinterest
  have hpred : Wire.viewEqString delivery.sid interest.subscription.sid = true :=
    List.find?_some (p := fun (other : Interest) =>
      Wire.viewEqString delivery.sid other.subscription.sid) hfind
  have hmemInterest : interest ∈ state.interests :=
    List.mem_of_find?_eq_some hfind
  unfold deliverTo
  rw [hnotRequest]
  dsimp only []
  unfold receiveInto
  rw [hinterest]
  dsimp only []
  rw [hnotRetired]
  let received : Queue.StepResult :=
    Queue.receive interest.options interest.subscription
      { subject := delivery.subject, reply := delivery.replyTo,
        headers := headers, payload := delivery.payload }
  let next : Interest :=
    { interest with
        subscription := received.subscription
        retired := interest.retired ||
          (Nats.Connection.findSub state.connection.subscriptions
            interest.subscription.sid).isNone }
  refine ⟨next, ?_, ?_⟩
  · refine List.mem_map.mpr ⟨interest, hmemInterest, ?_⟩
    simp only [next, received, hpred, hnotRetired, ite_true]
  · dsimp only [next, received]
    exact receive_accepted_mem interest.options interest.subscription _ haccept

/-! ## Witnesses

One delivery names ranges of one literal owner.  An interest with room receives
it and keeps the exact constructed `Msg` in its queue; an interest whose queue
is full under the `block` policy holds the same `Msg` in its blocked slot.
-/

/-- A nonempty literal owner; every delivered field is a range of it. -/
private def witnessOwner : Wire.Bytes := "x7ordersAB".toUTF8

/-- The viewed sid, the owner's byte `1`: the text `7`. -/
private def witnessSid : Wire.View := Wire.viewRange (Wire.viewOfBytes witnessOwner) 1 2

/-- The subject view, the owner's bytes `2` through `8`: `orders`. -/
private def witnessSubject : Wire.View := Wire.viewRange (Wire.viewOfBytes witnessOwner) 2 8

/-- The reply subject view, the owner's byte `8`: `A`. -/
private def witnessReply : Wire.View := Wire.viewRange (Wire.viewOfBytes witnessOwner) 8 9

/-- The payload view, the owner's byte `9`: `B`. -/
private def witnessPayload : Wire.View := Wire.viewRange (Wire.viewOfBytes witnessOwner) 9 10

/-- The delivery the session routes, without a header block. -/
private def witnessDelivery : Connection.Delivery :=
  { subject := witnessSubject, sid := witnessSid,
    replyTo := some witnessReply, payload := witnessPayload }

/-- The `Msg` the ordinary path constructs from those views. -/
private def witnessMsg : Msg :=
  { subject := witnessSubject, reply := some witnessReply,
    headers := none, payload := witnessPayload }

/-- The message already queued in the full-queue witness. -/
private def witnessPrevious : Msg :=
  { subject := Wire.viewOfString "previous" }

/-- The viewed sid names an interest with room for one arrival. -/
private def roomSubscription : Subscription :=
  { subject := "orders", sid := "7" }

/-- The interest with room, under the default queue options. -/
private def roomInterest : Interest :=
  { subscription := roomSubscription }

/-- An open session holding exactly that interest and no pending request, with
the interest's own subscription live at the connection level so receiving the
delivery does not mark the interest retired. -/
private def roomState : State :=
  { connection := { subscriptions := [{ subject := "orders", sid := "7" }] }
    interests := [roomInterest] }

/-- The viewed sid's text is the interest's sid. -/
private theorem room_sid_text : Wire.viewEqString witnessSid "7" = true := by decide

/-- The viewed sid names the sole interest. -/
private theorem room_find :
    roomState.findInterestView witnessDelivery.sid = some roomInterest := by
  simp [State.findInterestView, roomState, roomInterest, roomSubscription,
    witnessDelivery, room_sid_text]

/-- The delivery's subject names no pending request. -/
private theorem room_no_request :
    roomState.requests.findByInboxView witnessDelivery.subject = none := by
  simp [Request.State.findByInboxView, roomState]

/-- The default options accept the constructor's exact message. -/
private theorem room_accepted :
    (Queue.receive roomInterest.options roomInterest.subscription witnessMsg).accepted =
      some witnessMsg := by
  rfl

/-- The interest the ordinary path installs after the accepted arrival. -/
private def roomNext : Interest :=
  { roomInterest with
      subscription :=
        (Queue.receive roomInterest.options roomInterest.subscription witnessMsg).subscription }

/-- The delivered session holds that single updated interest. -/
private theorem room_after :
    (deliverTo roomState none witnessDelivery).1.interests = [roomNext] := by
  unfold deliverTo
  rw [room_no_request]
  dsimp only []
  unfold receiveInto
  rw [room_find]
  dsimp only []
  simp [roomState, roomNext, roomInterest, roomSubscription, room_sid_text,
    witnessMsg, witnessDelivery] <;> decide

/-- The updated interest's queue holds exactly the constructed message. -/
private theorem room_queue_value : roomNext.subscription.queue = [witnessMsg] := rfl

/-- The exact message is in the updated interest's queue. -/
private theorem room_queued : witnessMsg ∈ roomNext.subscription.queue := by
  rw [room_queue_value]
  exact List.mem_singleton.mpr rfl

/-- The viewed sid names an interest whose queue is full under `block`. -/
private def fullSubscription : Subscription :=
  { subject := "orders", sid := "7", queue := [witnessPrevious] }

/-- The full-profile interest: one item of capacity and the `block` policy. -/
private def fullInterest : Interest :=
  { subscription := fullSubscription
    options := { queueCapacity := 1, queuePolicy := .block } }

/-- An open session holding exactly that interest and no pending request, with
the interest's own subscription live at the connection level so receiving the
delivery does not mark the interest retired. -/
private def fullState : State :=
  { connection := { subscriptions := [{ subject := "orders", sid := "7" }] }
    interests := [fullInterest] }

/-- The viewed sid names the sole full interest. -/
private theorem full_find :
    fullState.findInterestView witnessDelivery.sid = some fullInterest := by
  simp [State.findInterestView, fullState, fullInterest, fullSubscription,
    witnessDelivery, room_sid_text]

/-- The delivery's subject names no pending request. -/
private theorem full_no_request :
    fullState.requests.findByInboxView witnessDelivery.subject = none := by
  simp [Request.State.findByInboxView, fullState]

/-- The full queue's `block` policy accepts the constructor's exact message. -/
private theorem full_accepted :
    (Queue.receive fullInterest.options fullInterest.subscription witnessMsg).accepted =
      some witnessMsg := by
  rfl

/-- The interest the ordinary path installs after the blocked arrival. -/
private def fullNext : Interest :=
  { fullInterest with
      subscription :=
        (Queue.receive fullInterest.options fullInterest.subscription witnessMsg).subscription }

/-- The delivered session holds that single updated interest. -/
private theorem full_after :
    (deliverTo fullState none witnessDelivery).1.interests = [fullNext] := by
  unfold deliverTo
  rw [full_no_request]
  dsimp only []
  unfold receiveInto
  rw [full_find]
  dsimp only []
  simp [fullState, fullNext, fullInterest, fullSubscription, room_sid_text,
    witnessMsg, witnessDelivery] <;> decide

/-- The exact message is the updated interest's blocked message. -/
private theorem full_blocked : fullNext.subscription.blocked = some witnessMsg := by
  rfl

/-- Witness: an accepting interest retains the exact constructed `Msg` in its
queue. -/
example :
    ∃ next, next ∈ (deliverTo roomState none witnessDelivery).1.interests ∧
      witnessMsg ∈ next.subscription.queue := by
  obtain ⟨next, hmem, _⟩ :=
    deliverTo_queue_retains_exact_msg roomState none witnessDelivery roomInterest
      room_no_request room_find (by rfl) room_accepted
  refine ⟨next, hmem, ?_⟩
  have hnext : next = roomNext := by
    rw [room_after] at hmem
    exact List.mem_singleton.mp hmem
  rw [hnext]
  exact room_queued

/-- Witness: a full queue under `block` keeps the exact constructed `Msg` in
its blocked slot. -/
example :
    ∃ next, next ∈ (deliverTo fullState none witnessDelivery).1.interests ∧
      next.subscription.blocked = some witnessMsg := by
  obtain ⟨next, hmem, _⟩ :=
    deliverTo_queue_retains_exact_msg fullState none witnessDelivery fullInterest
      full_no_request full_find (by rfl) full_accepted
  refine ⟨next, hmem, ?_⟩
  have hnext : next = fullNext := by
    rw [full_after] at hmem
    exact List.mem_singleton.mp hmem
  rw [hnext]
  exact full_blocked

end QueueOwnership
end Invariants
end Client
end Nats
