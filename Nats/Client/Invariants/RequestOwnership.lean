/-
  The request settlement's ownership statement for a response delivery.

  When a delivery's subject names a pending request instance and the headers do
  not carry a status-503 answer, `deliverTo` settles that instance through
  `Request.respond` with the one `Msg` built from the delivery's frame-backed
  views.  `deliverTo_request_settlement_preserves_msg` says the settlement the
  session emits carries that exact `Msg`: the pending handle and sid identify
  the instance, and the result is `.ok` of the message built above, not a copy
  of its fields.
-/
import Nats.Client.Session

namespace Nats
namespace Client
namespace Invariants
namespace RequestOwnership

open Nats
open Nats.Client.Session

/-! ## The response settlement is the constructed message -/

/-- A delivery that names a pending inbox settles that instance with `.ok` of
the exact `Msg` built from the delivery's views, unless the headers make it a
status-503 `noResponders` answer.  The settlement keeps the instance's handle
and sid; the message is the same one `deliverTo` constructs, with its subject
and reply views unchanged. -/
theorem deliverTo_request_settlement_preserves_msg (state : State)
    (headers : Option Headers.HeaderBlock) (delivery : Connection.Delivery)
    (pending : Request.Pending)
    (hrequest : state.requests.findByInboxView delivery.subject = some pending)
    (hnotNoResponders : match headers with
      | none => True
      | some block => Headers.isNoResponders block = false) :
    let msg : Msg :=
      { subject := delivery.subject, reply := delivery.replyTo,
        headers := headers, payload := delivery.payload }
    ∃ settlement ∈ settlementsOf (deliverTo state headers delivery).2,
      settlement.handle = pending.handle ∧ settlement.sid = pending.sid ∧
        settlement.result = .ok msg := by
  dsimp only
  let msg : Msg :=
    { subject := delivery.subject, reply := delivery.replyTo,
      headers := headers, payload := delivery.payload }
  have hlookup : state.requests.findByInboxView msg.subject = some pending := by
    dsimp only [msg]
    exact hrequest
  have hsettled : Request.settledResult msg = .ok msg := by
    dsimp only [Request.settledResult, msg]
    cases headers with
    | none => rfl
    | some block =>
      have hnr : Headers.isNoResponders block = false := hnotNoResponders
      simp [hnr]
  have hrespond : Request.respond state.requests msg =
      ({ state.requests with
          pending := state.requests.pending.filter
            (fun other => other.handle != pending.handle) },
        [.settle { handle := pending.handle, sid := pending.sid, result := .ok msg },
          .unsubscribe pending.sid]) := by
    unfold Request.respond
    dsimp only
    rw [hlookup]
    rw [hsettled]
  have hdeliver : deliverTo state headers delivery =
      ({ state with requests := (Request.respond state.requests msg).1 },
        translateRequestEffects (Request.respond state.requests msg).2) := by
    unfold deliverTo
    dsimp only
    rw [hrequest]
  rw [hdeliver, hrespond]
  refine ⟨{ handle := pending.handle, sid := pending.sid, result := .ok msg },
    ?_, rfl, rfl, rfl⟩
  simp [translateRequestEffects, settlementsOf]

/-! ## Witness

One pending request with the literal inbox `INBOX.s1.0`, and a response
delivery whose subject, reply and payload are ranges of one literal owner.
The response carries no headers, so the instance settles as `.ok` of the exact
message built from those views.
-/

/-- A nonempty literal owner holding the inbox, reply and payload bytes. -/
private def witnessOwner : Wire.Bytes := "INBOX.s1.0AB".toUTF8

/-- The inbox view, the owner's bytes `0` through `10`. -/
private def witnessInbox : Wire.View :=
  Wire.viewRange (Wire.viewOfBytes witnessOwner) 0 10

/-- The reply subject view, the owner's byte `10`: `A`. -/
private def witnessReply : Wire.View :=
  Wire.viewRange (Wire.viewOfBytes witnessOwner) 10 11

/-- The payload view, the owner's byte `11`: `B`. -/
private def witnessPayload : Wire.View :=
  Wire.viewRange (Wire.viewOfBytes witnessOwner) 11 12

/-- The response delivery the session routes, without a header block. -/
private def witnessDelivery : Connection.Delivery :=
  { subject := witnessInbox, sid := witnessReply,
    replyTo := some witnessReply, payload := witnessPayload }

/-- The `Msg` the response path constructs from those views. -/
private def witnessMsg : Msg :=
  { subject := witnessInbox, reply := some witnessReply,
    headers := none, payload := witnessPayload }

/-- The one waiting request instance, bound to the literal inbox. -/
private def witnessPending : Request.Pending :=
  { handle := 7, inbox := "INBOX.s1.0", sid := "9" }

/-- An open session holding exactly that pending instance. -/
private def witnessState : State :=
  { connection := {}, requests := { pending := [witnessPending] } }

/-- The viewed subject is exactly the pending instance's inbox text. -/
private theorem witness_inbox_eq :
    Wire.viewEqString witnessInbox "INBOX.s1.0" = true := by decide

/-- The response subject names the sole pending instance. -/
private theorem witness_request :
    witnessState.requests.findByInboxView witnessDelivery.subject =
      some witnessPending := by
  simp [Request.State.findByInboxView, witnessState, witnessPending,
    witnessDelivery, witness_inbox_eq]

/-- Witness: the successful response emits a settlement that names the
pending instance and carries `.ok` of the exact constructed message. -/
example :
    ∃ settlement ∈ settlementsOf (deliverTo witnessState none witnessDelivery).2,
      settlement.handle = 7 ∧ settlement.sid = "9" ∧
        settlement.result = .ok witnessMsg := by
  obtain ⟨settlement, hmem, hhandle, hsid, hresult⟩ :=
    deliverTo_request_settlement_preserves_msg witnessState none witnessDelivery
      witnessPending witness_request trivial
  exact ⟨settlement, hmem, hhandle, hsid, hresult⟩

end RequestOwnership
end Invariants
end Client
end Nats
