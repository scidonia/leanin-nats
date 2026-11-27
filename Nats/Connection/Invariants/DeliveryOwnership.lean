import Nats.Connection

namespace Nats.Connection.Invariants.DeliveryOwnership

open Nats.Wire

/-- A successful sid lookup routes the message's own frame-backed views into the
emitted connection delivery unchanged. -/
theorem deliver_emits_exact_views_after_sub_lookup (state : State)
    (subject sid : View) (replyTo header : Option View) (payload : View)
    (subscription : Subscription)
    (hfind : findSubView state.subscriptions sid = some subscription) :
    ∃ delivery, Effect.deliver delivery ∈
        (deliver state subject sid replyTo header payload).effects ∧
      delivery.subject = subject ∧ delivery.sid = sid ∧
      delivery.replyTo = replyTo ∧ delivery.header = header ∧
      delivery.payload = payload := by
  unfold deliver
  rw [hfind]
  exact ⟨_, List.mem_singleton.mpr rfl, rfl, rfl, rfl, rfl, rfl⟩

/-! ## Witness

One live subscription whose sid is the literal text `7`, and five field views
that are ranges of one nonempty literal owner.  The lookup succeeds, and the
emitted connection delivery is the literal record built from those same views.
-/

/-- A nonempty literal owner; every delivered field is a range of it. -/
private def witnessOwner : Bytes := "7subjrephdrbody".toUTF8

/-- The sid view: the first byte of the owner, the text `7`. -/
private def witnessSid : View := viewRange (viewOfBytes witnessOwner) 0 1

/-- The subject view, the owner's bytes `1` through `5`. -/
private def witnessSubject : View := viewRange (viewOfBytes witnessOwner) 1 5

/-- The reply subject view, the owner's bytes `5` through `8`. -/
private def witnessReply : View := viewRange (viewOfBytes witnessOwner) 5 8

/-- The header view, the owner's bytes `8` through `11`. -/
private def witnessHeader : View := viewRange (viewOfBytes witnessOwner) 8 11

/-- The payload view, the owner's bytes `11` through `15`. -/
private def witnessPayload : View := viewRange (viewOfBytes witnessOwner) 11 15

/-- The one live subscription, named by the sid the view covers. -/
private def witnessSubscription : Subscription :=
  { subject := "subj", sid := "7" }

/-- A state holding exactly that subscription. -/
private def witnessState : State := { subscriptions := [witnessSubscription] }

/-- The viewed sid names the live subscription. -/
private theorem witness_find :
    findSubView witnessState.subscriptions witnessSid = some witnessSubscription :=
  rfl

/-- Witness: the successful lookup emits the exact delivery record whose five
fields are the ranges of the one literal owner. -/
example :
    Effect.deliver
        { subject := witnessSubject, sid := witnessSid,
          replyTo := some witnessReply, header := some witnessHeader,
          payload := witnessPayload } ∈
      (deliver witnessState witnessSubject witnessSid
        (some witnessReply) (some witnessHeader) witnessPayload).effects := by
  obtain ⟨delivery, hmem, hsubject, hsid, hreply, hheader, hpayload⟩ :=
    deliver_emits_exact_views_after_sub_lookup witnessState witnessSubject witnessSid
      (some witnessReply) (some witnessHeader) witnessPayload witnessSubscription
      witness_find
  have hdelivery : delivery =
      { subject := witnessSubject, sid := witnessSid,
        replyTo := some witnessReply, header := some witnessHeader,
        payload := witnessPayload } := by
    cases delivery
    simp_all
  rwa [hdelivery] at hmem

end Nats.Connection.Invariants.DeliveryOwnership
