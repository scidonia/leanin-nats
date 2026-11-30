/-
  The consumer's acknowledgement-settlement claims.

  `explicit_ack_membership_iff` and `all_ack_membership_iff` say what each
  acknowledging policy settles: under `explicit` the post-state pending list
  holds exactly the pre-state records whose stream sequence differs from the
  acknowledged one, and under `all` exactly those whose stream sequence is
  strictly later.  Both statements are about the transition in
  `Nats.JetStream.Consumer`, so a proof talks about the state a caller receives
  rather than a second model of it.

  Each acknowledgement branch of `step` filters the pending list with a
  `Bool`-valued predicate, so membership is derived through `List.mem_filter`
  and a bridge from that predicate's `true` value to the corresponding
  proposition: `bne_iff_ne` for the `!=` of `explicit`, and
  `decide_eq_true_iff` for the `decide` of `all`.  The literal witnesses after
  the statements start from well-formed pending states and check, through the
  theorems themselves, which records survive an acknowledgement.
-/
import Nats.JetStream.Consumer

namespace Nats
namespace JetStream
namespace Invariants
namespace Consumer

open Nats.JetStream
open Nats.JetStream.Consumer

/-! ## Explicit settlement -/

/-- Under `explicit`, an acknowledgement settles exactly its own stream
sequence: the post-state pending list holds precisely the pre-state records
whose stream sequence differs from the acknowledged one. -/
theorem explicit_ack_membership_iff
    (state : State) (sequence : Nat) (delivery : Delivery)
    (hstate : State.wellFormed state) :
    delivery ∈ (step AckPolicy.explicit state (.ack sequence)).state.ackPending ↔
      delivery ∈ state.ackPending ∧ delivery.streamSeq ≠ sequence := by
  have := hstate
  show delivery ∈
      state.ackPending.filter (fun current => current.streamSeq != sequence) ↔
    delivery ∈ state.ackPending ∧ delivery.streamSeq ≠ sequence
  rw [List.mem_filter]
  constructor
  · rintro ⟨hmem, hne⟩
    exact ⟨hmem, bne_iff_ne.mp hne⟩
  · rintro ⟨hmem, hne⟩
    exact ⟨hmem, bne_iff_ne.mpr hne⟩

/-! ## Cumulative settlement -/

/-- Under `all`, an acknowledgement settles the acknowledged prefix: the
post-state pending list holds precisely the pre-state records whose stream
sequence is strictly later than the acknowledged one. -/
theorem all_ack_membership_iff
    (state : State) (sequence : Nat) (delivery : Delivery)
    (hstate : State.wellFormed state) :
    delivery ∈ (step AckPolicy.all state (.ack sequence)).state.ackPending ↔
      delivery ∈ state.ackPending ∧ sequence < delivery.streamSeq := by
  have := hstate
  show delivery ∈
      state.ackPending.filter (fun current => decide (sequence < current.streamSeq)) ↔
    delivery ∈ state.ackPending ∧ sequence < delivery.streamSeq
  rw [List.mem_filter]
  constructor
  · rintro ⟨hmem, hlt⟩
    exact ⟨hmem, decide_eq_true_iff.mp hlt⟩
  · rintro ⟨hmem, hlt⟩
    exact ⟨hmem, decide_eq_true_iff.mpr hlt⟩

/-! ## Concrete witnesses -/

/-- A first pending delivery, for stream sequence 1. -/
private def witnessFirst : Delivery :=
  { streamSeq := 1, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.1.1.1.1" }

/-- A second pending delivery, for stream sequence 2. -/
private def witnessSecond : Delivery :=
  { streamSeq := 2, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.2.2.2.1" }

/-- A third pending delivery, for stream sequence 3. -/
private def witnessThird : Delivery :=
  { streamSeq := 3, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.3.3.3.1" }

/-- The explicit witness state: sequences 1 and 2 are pending. -/
private def explicitWitnessState : State :=
  { ackPending := [witnessFirst, witnessSecond] }

/-- The cumulative witness state: sequences 1, 2 and 3 are pending. -/
private def allWitnessState : State :=
  { ackPending := [witnessFirst, witnessSecond, witnessThird] }

/-- The explicit witness: a well-formed two-record state, an `explicit`
acknowledgement of sequence 1, and the resulting one-record state.  The
sequence-1 record is absent and the sequence-2 record present by
`explicit_ack_membership_iff`; the resulting list being the singleton of the
original second record shows that the retained record keeps its delivery count
and acknowledgement subject unchanged. -/
example :
    State.wellFormed explicitWitnessState ∧
      explicitWitnessState.ackPending.map Delivery.streamSeq = [1, 2] ∧
      (step AckPolicy.explicit explicitWitnessState (.ack 1)).state.ackPending =
        [witnessSecond] ∧
      witnessFirst ∉
        (step AckPolicy.explicit explicitWitnessState (.ack 1)).state.ackPending ∧
      witnessSecond ∈
        (step AckPolicy.explicit explicitWitnessState (.ack 1)).state.ackPending := by
  have hstate : State.wellFormed explicitWitnessState := by
    unfold State.wellFormed
    decide
  refine ⟨hstate, by decide, by decide, ?_, ?_⟩
  · intro hmem
    have hsettled :=
      (explicit_ack_membership_iff explicitWitnessState 1 witnessFirst hstate).mp hmem
    exact hsettled.2 rfl
  · exact
      (explicit_ack_membership_iff explicitWitnessState 1 witnessSecond hstate).mpr
        ⟨by simp [explicitWitnessState], by decide⟩

/-- The cumulative witness: a well-formed three-record state, an `all`
acknowledgement of sequence 2, and the resulting one-record state.  The
sequences 1 and 2 are settled and sequence 3 survives, each by
`all_ack_membership_iff`; the resulting list being the singleton of the
original third record shows that the retained record keeps its delivery count
and acknowledgement subject unchanged. -/
example :
    State.wellFormed allWitnessState ∧
      allWitnessState.ackPending.map Delivery.streamSeq = [1, 2, 3] ∧
      (step AckPolicy.all allWitnessState (.ack 2)).state.ackPending =
        [witnessThird] ∧
      witnessFirst ∉ (step AckPolicy.all allWitnessState (.ack 2)).state.ackPending ∧
      witnessSecond ∉ (step AckPolicy.all allWitnessState (.ack 2)).state.ackPending ∧
      witnessThird ∈ (step AckPolicy.all allWitnessState (.ack 2)).state.ackPending := by
  have hstate : State.wellFormed allWitnessState := by
    unfold State.wellFormed
    decide
  refine ⟨hstate, by decide, by decide, ?_, ?_, ?_⟩
  · intro hmem
    have hsettled :=
      (all_ack_membership_iff allWitnessState 2 witnessFirst hstate).mp hmem
    exact absurd hsettled.2 (by decide)
  · intro hmem
    have hsettled :=
      (all_ack_membership_iff allWitnessState 2 witnessSecond hstate).mp hmem
    exact absurd hsettled.2 (by decide)
  · exact
      (all_ack_membership_iff allWitnessState 2 witnessThird hstate).mpr
        ⟨by simp [allWitnessState], by decide⟩

end Consumer
end Invariants
end JetStream
end Nats
