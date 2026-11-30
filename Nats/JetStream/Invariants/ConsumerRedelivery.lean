/-
  The consumer's redelivery-refresh claim.

  A server redelivery repeats a stream sequence that is already pending, with
  new delivery metadata: an incremented delivery count and a new
  acknowledgement subject.  `redelivery_replaces_one_pending_record` says the
  transition in `Nats.JetStream.Consumer` refreshes that one record in place —
  the sequence stays represented exactly once and the redelivered record is
  pending afterwards — so a redelivery cannot duplicate a pending key.

  The `explicit` deliver branch either maps the pending list in place, when the
  delivered sequence is already pending, or appends the delivery.  The
  hypothesis that some pending record carries the delivered sequence selects
  the in-place mapping, and `State.wellFormed` — distinct pending stream
  sequences — bounds the number of records carrying that sequence to one.  The
  literal witness after the statement starts from a single pending record at
  delivery count 1, delivers the same sequence at count 2 under a new
  acknowledgement subject, and checks, through the theorem, that the refreshed
  record is pending exactly once and the old record is gone.
-/
import Nats.JetStream.Consumer

namespace Nats
namespace JetStream
namespace Invariants
namespace Consumer

open Nats.JetStream
open Nats.JetStream.Consumer

/-! ## The redelivery claim -/

/-- The `true` half of a `Bool`-conditioned `if`. -/
private theorem ite_bool_true {α : Sort u} (b : Bool) (x y : α) (h : b = true) :
    (if b then x else y) = x := by
  subst h
  rfl

/-- A redelivery for a stream sequence that is already pending refreshes that
record instead of duplicating its key: the post-state pending list holds the
redelivered record exactly once, so a server redelivery updates delivery
metadata without growing the pending set. -/
theorem redelivery_replaces_one_pending_record
    (state : State) (incoming : Delivery)
    (hstate : State.wellFormed state)
    (hexists : ∃ current ∈ state.ackPending,
      current.streamSeq = incoming.streamSeq) :
    let result := step AckPolicy.explicit state (.deliver incoming)
    result.state.ackPending.countP
        (fun current => current.streamSeq == incoming.streamSeq) = 1 ∧
      incoming ∈ result.state.ackPending := by
  unfold State.wellFormed at hstate
  obtain ⟨carried, hcarried, hseq⟩ := hexists
  have hbeq : (carried.streamSeq == incoming.streamSeq) = true := beq_iff_eq.mpr hseq
  have hany :
      state.ackPending.any (fun current => current.streamSeq == incoming.streamSeq) = true :=
    List.any_eq_true.mpr ⟨carried, hcarried, hbeq⟩
  have hcount : (state.ackPending.map Delivery.streamSeq).count incoming.streamSeq = 1 :=
    hstate.count_of_mem (List.mem_map.mpr ⟨carried, hcarried, hseq⟩)
  have hcountP : (state.ackPending.map Delivery.streamSeq).countP
      (fun sequence => sequence == incoming.streamSeq) = 1 := hcount
  have hrefresh : (step AckPolicy.explicit state (.deliver incoming)).state.ackPending =
      state.ackPending.map (fun current =>
        if current.streamSeq == incoming.streamSeq then incoming else current) := by
    simp only [step]
    exact ite_bool_true _ _ _ hany
  dsimp only
  rw [hrefresh]
  constructor
  · rw [List.countP_map]
    have hcomp : ((fun current : Delivery => current.streamSeq == incoming.streamSeq) ∘
        (fun current => if current.streamSeq == incoming.streamSeq then incoming else current)) =
        (fun current : Delivery => current.streamSeq == incoming.streamSeq) := by
      funext current
      show ((if current.streamSeq == incoming.streamSeq then incoming else current).streamSeq ==
          incoming.streamSeq) = (current.streamSeq == incoming.streamSeq)
      cases h : current.streamSeq == incoming.streamSeq with
      | true => exact beq_iff_eq.mpr rfl
      | false => simp [h]
    rw [hcomp]
    show List.countP ((fun sequence => sequence == incoming.streamSeq) ∘ Delivery.streamSeq)
      state.ackPending = 1
    rw [← List.countP_map]
    exact hcountP
  · exact List.mem_map.mpr ⟨carried, hcarried, ite_bool_true _ _ _ hbeq⟩

/-! ## A concrete witness -/

/-- The pending record before the redelivery: stream sequence 7, delivery
count 1, acknowledgement subject A. -/
private def witnessOld : Delivery :=
  { streamSeq := 7, deliveryCount := 1, ackSubject := "$JS.ACK.ORDERS.C.1.7.7.7.1" }

/-- The redelivered record: the same stream sequence 7 at delivery count 2,
with the distinct acknowledgement subject B. -/
private def witnessRedelivered : Delivery :=
  { streamSeq := 7, deliveryCount := 2, ackSubject := "$JS.ACK.ORDERS.C.2.7.7.7.2" }

/-- The witness state: one pending record, for stream sequence 7. -/
private def witnessState : State :=
  { ackPending := [witnessOld] }

/-- The redelivery witness: a well-formed one-record state, the redelivery of
the same stream sequence at the next delivery count under a new
acknowledgement subject, and the resulting state.  The refreshed record B is
pending exactly once and the old record A is gone, each by
`redelivery_replaces_one_pending_record`; the resulting list being the
singleton of B shows the refresh replaced the record in place rather than
appending a second entry for sequence 7. -/
example :
    State.wellFormed witnessState ∧
      witnessOld ≠ witnessRedelivered ∧
      (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending =
        [witnessRedelivered] ∧
      (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending.countP
          (fun current => current.streamSeq == witnessRedelivered.streamSeq) = 1 ∧
      witnessRedelivered ∈
        (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending ∧
      witnessOld ∉
        (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending := by
  have hstate : State.wellFormed witnessState := by
    unfold State.wellFormed
    decide
  have hexists : ∃ current ∈ witnessState.ackPending,
      current.streamSeq = witnessRedelivered.streamSeq :=
    ⟨witnessOld, by simp [witnessState], rfl⟩
  have hrefresh :
      (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending.countP
          (fun current => current.streamSeq == witnessRedelivered.streamSeq) = 1 ∧
        witnessRedelivered ∈
          (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending :=
    redelivery_replaces_one_pending_record witnessState witnessRedelivered hstate hexists
  have hresult :
      (step AckPolicy.explicit witnessState (.deliver witnessRedelivered)).state.ackPending =
        [witnessRedelivered] := by
    decide
  refine ⟨hstate, by decide, hresult, hrefresh.1, hrefresh.2, ?_⟩
  intro hmem
  rw [hresult] at hmem
  exact absurd (by simpa using hmem) (by decide)

end Consumer
end Invariants
end JetStream
end Nats
