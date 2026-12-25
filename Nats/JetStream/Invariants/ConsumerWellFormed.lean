/-
  The consumer state machine's well-formedness invariant.

  `step_preserves_wellFormed` says every transition preserves
  `State.wellFormed`: the pending stream sequences stay distinct after a
  delivery, an acknowledgement, or a change of acknowledgement policy.  The
  statement is about the transition in `Nats.JetStream.Consumer`, so a proof
  talks about the state a caller receives rather than a second model of it.

  The deliver branch either refreshes a pending record in place — which keeps
  that record's stream sequence — or appends a delivery whose sequence was not
  pending anywhere in the list.  The acknowledgement branches of `explicit` and
  `all` filter the pending list, and a filtered list is a sublist.  The literal
  witness after the statement starts from a two-record state, acknowledges one
  of the two sequences, and checks the resulting one-record state.
-/
import Nats.JetStream.Consumer

namespace Nats
namespace JetStream
namespace Invariants
namespace Consumer

open Nats.JetStream
open Nats.JetStream.Consumer

/-! ## The deliver branch -/

/-- Refreshing an already pending record in place leaves the pending
stream-sequence list exactly as it was. -/
private theorem refresh_map_in_place (pending : List Delivery) (d : Delivery) :
    (pending.map (fun current =>
        if current.streamSeq == d.streamSeq then d else current)).map Delivery.streamSeq =
      pending.map Delivery.streamSeq := by
  rw [List.map_map]
  refine List.map_congr_left ?_
  intro current _
  show (if current.streamSeq == d.streamSeq then d else current).streamSeq =
    current.streamSeq
  cases h : current.streamSeq == d.streamSeq with
  | true => exact (beq_iff_eq.mp h).symm
  | false => rfl

/-- A delivery for a sequence that is not pending anywhere in the list appends
one sequence key that was not there before. -/
private theorem refresh_appends_nodup (pending : List Delivery) (d : Delivery)
    (h : (pending.map Delivery.streamSeq).Nodup)
    (hany : pending.any (fun current => current.streamSeq == d.streamSeq) = false) :
    ((pending ++ [d]).map Delivery.streamSeq).Nodup := by
  rw [List.map_append, List.map_cons, List.map_nil, List.nodup_append]
  refine ⟨h, ?_, ?_⟩
  · exact List.nodup_cons.mpr ⟨by simp, List.nodup_nil⟩
  · intro a ha b hb heq
    simp only [List.mem_singleton] at hb
    subst hb
    rcases List.mem_map.mp ha with ⟨current, hcurrent, rfl⟩
    exact (List.any_eq_false.mp hany current hcurrent) (beq_iff_eq.mpr heq)

/-- The branch is a boolean condition on the pending list: `true` takes the
in-place refresh, `false` appends. -/
private theorem ite_bool_true {α : Sort u} (b : Bool) (x y : α) (h : b = true) :
    (if b then x else y) = x := by
  subst h
  rfl

/-- The `false` half of the same branch. -/
private theorem ite_bool_false {α : Sort u} (b : Bool) (x y : α) (h : b = false) :
    (if b then x else y) = y := by
  subst h
  rfl

/-- Refreshing a well-formed pending list — in place or by appending — keeps
its stream sequences distinct. -/
private theorem refresh_nodup (pending : List Delivery) (d : Delivery)
    (h : (pending.map Delivery.streamSeq).Nodup) :
    (((if pending.any (fun current => current.streamSeq == d.streamSeq) then
          pending.map (fun current => if current.streamSeq == d.streamSeq then d else current)
        else pending ++ [d])).map Delivery.streamSeq).Nodup := by
  by_cases hany : pending.any (fun current => current.streamSeq == d.streamSeq) = true
  · rw [ite_bool_true _ _ _ hany, refresh_map_in_place]
    exact h
  · have hfalse : pending.any (fun current => current.streamSeq == d.streamSeq) = false := by
      cases hb : pending.any (fun current => current.streamSeq == d.streamSeq) <;> simp_all
    rw [ite_bool_false _ _ _ hfalse]
    exact refresh_appends_nodup pending d h hfalse

/-! ## The transition -/

/-- Every transition preserves the pending-key invariant: after a delivery, an
acknowledgement, or a change of policy, no two pending deliveries share a
stream sequence. -/
theorem step_preserves_wellFormed
    (policy : AckPolicy) (state : State) (input : Input)
    (hstate : State.wellFormed state) :
    State.wellFormed (step policy state input).state := by
  unfold State.wellFormed at hstate ⊢
  cases policy with
  | none => simp only [step]; exact hstate
  | explicit =>
    cases input with
    | deliver d =>
      simp only [step]
      exact refresh_nodup state.ackPending d hstate
    | ack sequence =>
      simp only [step]
      exact List.Sublist.nodup (List.Sublist.map Delivery.streamSeq List.filter_sublist) hstate
  | all =>
    cases input with
    | deliver d =>
      simp only [step]
      exact refresh_nodup state.ackPending d hstate
    | ack sequence =>
      simp only [step]
      exact List.Sublist.nodup (List.Sublist.map Delivery.streamSeq List.filter_sublist) hstate
  | flowControl =>
    cases input with
    | deliver d =>
      simp only [step]
      exact refresh_nodup state.ackPending d hstate
    | ack sequence =>
      simp only [step]
      exact List.Sublist.nodup (List.Sublist.map Delivery.streamSeq List.filter_sublist) hstate

/-! ## A concrete witness -/

/-- A first pending delivery. -/
private def witnessFirst : Delivery :=
  { streamSeq := 1, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.1.1.1.1" }

/-- A second pending delivery on a different stream sequence. -/
private def witnessSecond : Delivery :=
  { streamSeq := 2, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.2.2.2.1" }

/-- The witness: a well-formed state with two distinct pending stream
sequences, an `explicit` acknowledgement of sequence 1 that changes it to the
one-record state holding sequence 2, and the resulting state well formed. -/
example :
    State.wellFormed { ackPending := [witnessFirst, witnessSecond] } ∧
      (step AckPolicy.explicit { ackPending := [witnessFirst, witnessSecond] }
          (.ack 1)).state = { ackPending := [witnessSecond] } ∧
      State.wellFormed
        (step AckPolicy.explicit { ackPending := [witnessFirst, witnessSecond] }
          (.ack 1)).state := by
  refine ⟨?_, ?_, ?_⟩
  · unfold State.wellFormed
    decide
  · decide
  · exact step_preserves_wellFormed AckPolicy.explicit _ (.ack 1) (by
      unfold State.wellFormed
      decide)

end Consumer
end Invariants
end JetStream
end Nats
