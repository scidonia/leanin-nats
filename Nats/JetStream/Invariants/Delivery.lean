/-
  The delivery engine's invariant and its settlement results.

  `step_preserves_delivery_invariant_and_exact_settlements_advance_floor` says
  two things about one transition.  First, a valid state stays valid: pending
  stream sequences stay distinct, a finite `maxAckPending` keeps bounding the
  pending list, the delivered frontier stays strictly increasing and entirely
  above the floor, every pending sequence stays in that frontier, and a
  nonempty frontier is still headed by a pending sequence.  Second, each event
  relates the state the engine returns to the state it was given: with
  `AckPolicy.none` the state is unchanged; an explicit `ack` and a `term`
  remove exactly the pending delivery carrying the address's stream sequence
  and advance the floor over the remaining frontier; an `all` acknowledgement
  removes exactly the pending records at or below the address's consumer
  sequence and advances the same way; a `nak`, a `working` acknowledgement, and
  an acknowledgement-wait observation that exhausts nothing keep the floor and
  frontier; and an observation that exhausts deliveries removes exactly the
  expired exhausted pending records before advancing the floor.

  The proof is about the transition in `Nats.JetStream.Delivery`, so a caller
  reasons about the state the engine returns rather than a second model of it.
  A take either refreshes a pending record in place, admits a new sequence by
  inserting it into the ordered frontier, or is stale and ignored.  The
  settlement branches filter the pending list and advance the floor over the
  frontier's unblocked prefix; the redelivery branches map it with a function
  that keeps each stream sequence, and an advance leaves a nonempty frontier
  headed by the pending delivery that stopped it.

  The literal witness after the statement starts from a two-record state with
  limit two, pending deliveries at stream sequences 11 and 12, and frontier
  [11, 12].  Acknowledging or terminating sequence 11 leaves only the
  sequence-12 record, moves the floor to 11, and leaves frontier [12]; the same
  result follows from exhausting sequence 11 under a one-delivery limit.  Under
  `all`, acknowledging consumer sequence 1 removes the sequence-12 record,
  keeps the floor at 10 behind pending sequence 11, and retains frontier
  [11, 12].  Its hypotheses hold, and the results follow from the transition
  branches rather than from the hypotheses alone.
-/
import Nats.Connection.Invariants
import Nats.JetStream.Delivery

namespace Nats
namespace JetStream
namespace Invariants
namespace Delivery

open Nats.JetStream
open Nats.JetStream.Delivery
open Nats.JetStream.Ack

/-! ## Boolean branches -/

/-- The `true` half of a `Bool`-conditioned `if`. -/
private theorem ite_bool_true {α : Sort u} (b : Bool) (x y : α) (h : b = true) :
    (if b then x else y) = x := by
  subst h
  rfl

/-- The `false` half of the same branch. -/
private theorem ite_bool_false {α : Sort u} (b : Bool) (x y : α) (h : b = false) :
    (if b then x else y) = y := by
  subst h
  rfl

/-- A boolean condition that is not `true` is `false`. -/
private theorem eq_false_of_ne_true {b : Bool} (h : b ≠ true) : b = false := by
  cases b
  · rfl
  · exact absurd rfl h

/-! ## Stream sequences under a mapping -/

/-- Mapping every pending record to a record with the same stream sequence
leaves the list of pending stream sequences unchanged. -/
private theorem map_streamSeq_of_preserves (pending : List Pending) (f : Pending → Pending)
    (hf : ∀ delivery, (f delivery).ackAddress.streamSeq = delivery.ackAddress.streamSeq) :
    (pending.map f).map (fun delivery => delivery.ackAddress.streamSeq) =
      pending.map (fun delivery => delivery.ackAddress.streamSeq) := by
  rw [List.map_map]
  exact List.map_congr_left (fun delivery _ => hf delivery)

/-- Taking a delivery over a stream sequence that is already pending refreshes
that record in place, so the pending stream sequences are unchanged. -/
private theorem take_streamSeq (pending : List Pending) (address : AckAddress)
    (deadline : Nat) :
    (pending.map (fun current =>
        if current.ackAddress.streamSeq == address.streamSeq then
          ({ ackAddress := address, deadline := deadline } : Pending)
        else current)).map (fun delivery => delivery.ackAddress.streamSeq) =
      pending.map (fun delivery => delivery.ackAddress.streamSeq) := by
  apply map_streamSeq_of_preserves
  intro current
  show (if current.ackAddress.streamSeq == address.streamSeq then
      ({ ackAddress := address, deadline := deadline } : Pending) else current).ackAddress.streamSeq
    = current.ackAddress.streamSeq
  cases h : current.ackAddress.streamSeq == address.streamSeq with
  | true => exact (beq_iff_eq.mp h).symm
  | false => rfl

/-- A redelivery keeps its stream sequence: only the delivery count and the
deadline change. -/
private theorem redelivered_streamSeq (config : Config) (now : Nat) (delivery : Pending) :
    (delivery.redelivered config now).ackAddress.streamSeq =
      delivery.ackAddress.streamSeq := rfl

/-- Appending a delivery for a sequence that is not pending keeps the list
distinct. -/
private theorem append_streamSeq_nodup (pending : List Pending) (delivery : Pending)
    (h : (pending.map (fun current => current.ackAddress.streamSeq)).Nodup)
    (hany : pending.any
        (fun current => current.ackAddress.streamSeq == delivery.ackAddress.streamSeq) = false) :
    ((pending ++ [delivery]).map (fun current => current.ackAddress.streamSeq)).Nodup := by
  rw [List.map_append, List.map_cons, List.map_nil, List.nodup_append]
  refine ⟨h, ?_, ?_⟩
  · exact List.nodup_cons.mpr ⟨by simp, List.nodup_nil⟩
  · intro a ha b hb heq
    simp only [List.mem_singleton] at hb
    subst hb
    rcases List.mem_map.mp ha with ⟨current, hcurrent, rfl⟩
    exact (List.any_eq_false.mp hany current hcurrent) (beq_iff_eq.mpr heq)

/-! ## The delivered frontier -/

/-- A sequence appears in an inserted frontier exactly when it is the inserted
sequence or was already present. -/
private theorem insertSeq_mem (sequence value : Nat) (seqs : List Nat) :
    value ∈ insertSeq sequence seqs ↔ value = sequence ∨ value ∈ seqs := by
  induction seqs with
  | nil => simp [insertSeq]
  | cons current rest ih =>
    by_cases hlt : sequence < current
    · simp [insertSeq, hlt]
    · simp [insertSeq, hlt, ih]
      constructor
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)

/-- Inserting a sequence that is not already present keeps a strictly
increasing list strictly increasing. -/
private theorem insertSeq_pairwise (sequence : Nat) (seqs : List Nat)
    (hsorted : seqs.Pairwise (fun left right => left < right))
    (hnot : sequence ∉ seqs) :
    (insertSeq sequence seqs).Pairwise (fun left right => left < right) := by
  induction seqs with
  | nil => simp [insertSeq]
  | cons current rest ih =>
    have htail : rest.Pairwise (fun left right => left < right) := hsorted.tail
    have hhead : ∀ value ∈ rest, current < value := (List.pairwise_cons.mp hsorted).1
    have hnotRest : sequence ∉ rest :=
      fun hmem => hnot (List.mem_cons_of_mem current hmem)
    have hne : sequence ≠ current := by
      intro hseq
      exact hnot (by simp [hseq])
    by_cases hlt : sequence < current
    · have hless : ∀ value ∈ current :: rest, sequence < value := by
        intro value hvalue
        rcases List.mem_cons.mp hvalue with rfl | hmem
        · exact hlt
        · exact Nat.lt_trans hlt (hhead value hmem)
      have hstep : insertSeq sequence (current :: rest) = sequence :: current :: rest := by
        simp [insertSeq, hlt]
      rw [hstep]
      exact List.pairwise_cons.mpr ⟨hless, hsorted⟩
    · have hle : current ≤ sequence := Nat.le_of_not_gt hlt
      have hcurrentLt : current < sequence :=
        Nat.lt_of_le_of_ne hle (Ne.symm hne)
      have hrest : (insertSeq sequence rest).Pairwise (fun left right => left < right) :=
        ih htail hnotRest
      have hstep : insertSeq sequence (current :: rest) = current :: insertSeq sequence rest := by
        simp [insertSeq, hlt]
      rw [hstep]
      refine List.pairwise_cons.mpr ⟨?_, hrest⟩
      intro value hvalue
      rcases (insertSeq_mem sequence value rest).mp hvalue with hseq | hmem
      · rw [hseq]
        exact hcurrentLt
      · exact hhead value hmem

/-- Inserting a sequence above the floor keeps every frontier entry above the
floor. -/
private theorem insertSeq_above (sequence floor : Nat) (seqs : List Nat)
    (habove : ∀ value ∈ seqs, floor < value) (hfloor : floor < sequence) :
    ∀ value ∈ insertSeq sequence seqs, floor < value := by
  intro value hmem
  rcases (insertSeq_mem sequence value seqs).mp hmem with hseq | hmem
  · rw [hseq]
    exact hfloor
  · exact habove value hmem

/-- Advancing the floor over a strictly increasing frontier keeps the
remaining frontier strictly increasing. -/
private theorem advanceFloor_pairwise (floor : Nat) (pending : List Pending)
    (seqs : List Nat) (hsorted : seqs.Pairwise (fun left right => left < right)) :
    (advanceFloor floor pending seqs).2.Pairwise (fun left right => left < right) := by
  induction seqs generalizing floor with
  | nil => simp [advanceFloor]
  | cons sequence rest ih =>
    have htail : rest.Pairwise (fun left right => left < right) := hsorted.tail
    by_cases hblocked :
        pending.any (fun current => current.ackAddress.streamSeq == sequence) = true
    · have hresult :
          (advanceFloor floor pending (sequence :: rest)).2 = sequence :: rest := by
        simp [advanceFloor, hblocked]
      rw [hresult]
      exact hsorted
    · have hresult :
          advanceFloor floor pending (sequence :: rest) =
            advanceFloor sequence pending rest := by
        simp [advanceFloor, eq_false_of_ne_true hblocked]
      rw [hresult]
      exact ih sequence htail

/-- Advancing the floor over a strictly increasing frontier leaves every entry
of the remaining frontier above the new floor. -/
private theorem advanceFloor_above (floor : Nat) (pending : List Pending)
    (seqs : List Nat) (hsorted : seqs.Pairwise (fun left right => left < right))
    (habove : ∀ value ∈ seqs, floor < value) :
    ∀ value ∈ (advanceFloor floor pending seqs).2,
      (advanceFloor floor pending seqs).1 < value := by
  induction seqs generalizing floor with
  | nil => simp [advanceFloor]
  | cons sequence rest ih =>
    have htail : rest.Pairwise (fun left right => left < right) := hsorted.tail
    have hhead : ∀ value ∈ rest, sequence < value := (List.pairwise_cons.mp hsorted).1
    by_cases hblocked :
        pending.any (fun current => current.ackAddress.streamSeq == sequence) = true
    · have hresult :
          advanceFloor floor pending (sequence :: rest) = (floor, sequence :: rest) := by
        simp [advanceFloor, hblocked]
      rw [hresult]
      intro value hvalue
      rcases List.mem_cons.mp hvalue with hseq | hmem
      · rw [hseq]
        exact habove sequence (by simp)
      · exact habove value (List.mem_cons_of_mem sequence hmem)
    · have hresult :
          advanceFloor floor pending (sequence :: rest) =
            advanceFloor sequence pending rest := by
        simp [advanceFloor, eq_false_of_ne_true hblocked]
      rw [hresult]
      exact ih sequence htail hhead

/-- Advancing the floor over the frontier keeps every pending stream sequence
in the remaining frontier: the advance consumes only sequences that are not
pending. -/
private theorem advanceFloor_pending_mem (floor : Nat) (pending : List Pending)
    (seqs : List Nat)
    (hsubset : ∀ delivery ∈ pending, delivery.ackAddress.streamSeq ∈ seqs) :
    ∀ delivery ∈ pending,
      delivery.ackAddress.streamSeq ∈ (advanceFloor floor pending seqs).2 := by
  induction seqs generalizing floor with
  | nil =>
    intro delivery hdelivery
    have hmem := hsubset delivery hdelivery
    simp at hmem
  | cons sequence rest ih =>
    by_cases hblocked :
        pending.any (fun current => current.ackAddress.streamSeq == sequence) = true
    · have hresult :
          (advanceFloor floor pending (sequence :: rest)).2 = sequence :: rest := by
        simp [advanceFloor, hblocked]
      rw [hresult]
      intro delivery hdelivery
      exact hsubset delivery hdelivery
    · have hresult :
          advanceFloor floor pending (sequence :: rest) =
            advanceFloor sequence pending rest := by
        simp [advanceFloor, eq_false_of_ne_true hblocked]
      rw [hresult]
      have hsubsetRest : ∀ delivery ∈ pending, delivery.ackAddress.streamSeq ∈ rest := by
        intro delivery hdelivery
        have hmem := hsubset delivery hdelivery
        rcases List.mem_cons.mp hmem with hseq | hmemRest
        · exfalso
          have htrue : pending.any
              (fun current => current.ackAddress.streamSeq == sequence) = true :=
            List.any_eq_true.mpr ⟨delivery, hdelivery, beq_iff_eq.mpr hseq⟩
          rw [eq_false_of_ne_true hblocked] at htrue
          exact Bool.false_ne_true htrue
        · exact hmemRest
      exact ih sequence hsubsetRest

/-- Advancing the floor over the frontier leaves a nonempty remaining frontier
headed by a pending delivery: the advance returns at the first frontier
sequence that is still pending. -/
private theorem advanceFloor_head_mem (floor : Nat) (pending : List Pending)
    (seqs : List Nat) :
    ∀ sequence, (advanceFloor floor pending seqs).2.head? = some sequence →
      sequence ∈ pending.map (fun delivery => delivery.ackAddress.streamSeq) := by
  induction seqs generalizing floor with
  | nil =>
    intro sequence hhead
    simp [advanceFloor] at hhead
  | cons current rest ih =>
    intro sequence hhead
    by_cases hblocked :
        pending.any
          (fun delivery => delivery.ackAddress.streamSeq == current) = true
    · have hresult :
          advanceFloor floor pending (current :: rest) = (floor, current :: rest) := by
        simp [advanceFloor, hblocked]
      rw [hresult] at hhead
      simp at hhead
      subst hhead
      rcases List.any_eq_true.mp hblocked with ⟨delivery, hdelivery, hbeq⟩
      exact List.mem_map.mpr ⟨delivery, hdelivery, beq_iff_eq.mp hbeq⟩
    · have hresult :
          advanceFloor floor pending (current :: rest) =
            advanceFloor current pending rest := by
        simp [advanceFloor, eq_false_of_ne_true hblocked]
      rw [hresult] at hhead
      exact ih current sequence hhead

/-- Inserting a sequence into the frontier preserves a normalized head: the
head of the inserted list is either the inserted sequence or the previous
head. -/
private theorem insertSeq_head_mem (sequence : Nat) (seqs : List Nat)
    (pending : List Pending) (delivery : Pending)
    (hstream : delivery.ackAddress.streamSeq = sequence)
    (hhead : ∀ value, seqs.head? = some value →
      value ∈ pending.map (fun current => current.ackAddress.streamSeq)) :
    ∀ value, (insertSeq sequence seqs).head? = some value →
      value ∈ (pending ++ [delivery]).map
        (fun current => current.ackAddress.streamSeq) := by
  intro value hvalue
  have hdelivery : delivery.ackAddress.streamSeq ∈
      (pending ++ [delivery]).map
        (fun current => current.ackAddress.streamSeq) := by
    rw [List.map_append, List.map_singleton]
    exact List.mem_append_right _ (by simp)
  cases seqs with
  | nil =>
    have hinsert : insertSeq sequence [] = [sequence] := rfl
    rw [hinsert] at hvalue
    simp at hvalue
    subst hvalue
    rw [← hstream]
    exact hdelivery
  | cons current rest =>
    by_cases hlt : sequence < current
    · have hinsert : insertSeq sequence (current :: rest) =
          sequence :: current :: rest := by
        simp [insertSeq, hlt]
      rw [hinsert] at hvalue
      simp at hvalue
      subst hvalue
      rw [← hstream]
      exact hdelivery
    · have hinsert : insertSeq sequence (current :: rest) =
          current :: insertSeq sequence rest := by
        simp [insertSeq, hlt]
      rw [hinsert] at hvalue
      simp at hvalue
      subst hvalue
      rw [List.map_append]
      exact List.mem_append_left _ (hhead current rfl)

/-- A settling branch that filters pending and then advances preserves the
whole invariant. -/
private theorem advance_wellFormed (config : Config) (state : State)
    (pending' : List Pending) (hstate : State.wellFormed config state)
    (hnodup : (pending'.map (fun delivery => delivery.ackAddress.streamSeq)).Nodup)
    (hbound : match config.maxAckPending with
      | some limit => pending'.length ≤ limit
      | none => True)
    (hsubset : ∀ delivery ∈ pending',
      delivery.ackAddress.streamSeq ∈ state.deliveredSeqs) :
    State.wellFormed config
      { pending := pending'
        ackFloor := (advanceFloor state.ackFloor pending' state.deliveredSeqs).1
        deliveredSeqs := (advanceFloor state.ackFloor pending' state.deliveredSeqs).2 } := by
  obtain ⟨-, -, hsorted, habove, -, -⟩ := hstate
  refine ⟨hnodup, hbound, ?_, ?_, ?_, ?_⟩
  · exact advanceFloor_pairwise state.ackFloor pending' state.deliveredSeqs hsorted
  · exact advanceFloor_above state.ackFloor pending' state.deliveredSeqs hsorted habove
  · exact advanceFloor_pending_mem state.ackFloor pending' state.deliveredSeqs hsubset
  · exact advanceFloor_head_mem state.ackFloor pending' state.deliveredSeqs

/-- Filtering pending and advancing preserves the invariant. -/
private theorem filter_advance_wellFormed (config : Config) (state : State)
    (keep : Pending → Bool) (hstate : State.wellFormed config state) :
    State.wellFormed config
      { pending := state.pending.filter keep
        ackFloor := (advanceFloor state.ackFloor (state.pending.filter keep)
          state.deliveredSeqs).1
        deliveredSeqs := (advanceFloor state.ackFloor (state.pending.filter keep)
          state.deliveredSeqs).2 } := by
  have hcopy := hstate
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  obtain ⟨hnodup, hbound, -, -, hsubset, -⟩ := hcopy
  refine advance_wellFormed _ state (state.pending.filter keep) hstate ?_ ?_ ?_
  · have hsub : List.Sublist (state.pending.filter keep) state.pending :=
      List.filter_sublist
    exact List.Sublist.nodup
      (hsub.map (fun delivery : Pending => delivery.ackAddress.streamSeq)) hnodup
  · cases maxAckPending with
    | none => trivial
    | some limit =>
      exact Nat.le_trans (List.length_filter_le keep state.pending) hbound
  · intro delivery hdelivery
    exact hsubset delivery (List.mem_filter.mp hdelivery).1

/-! ## The branches preserve well-formedness -/

/-- Taking a delivery preserves the whole invariant: a stale take is ignored,
a refresh keeps the frontier, and an admitted new sequence is inserted into it
when the bound allows. -/
private theorem take_wellFormed (config : Config) (state : State) (address : AckAddress)
    (now : Nat) (hstate : State.wellFormed config state) :
    State.wellFormed config (take config state address now) := by
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  obtain ⟨hnodup, hbound, hsorted, habove, hsubset, hhead⟩ := hstate
  unfold take
  split
  · exact ⟨hnodup, hbound, hsorted, habove, hsubset, hhead⟩
  · rename_i hstale
    by_cases hknown : state.deliveredSeqs.contains address.streamSeq = true
    · rw [ite_bool_true _ _ _ hknown]
      by_cases hrefresh :
          state.pending.any
            (fun current => current.ackAddress.streamSeq == address.streamSeq) = true
      · rw [ite_bool_true _ _ _ hrefresh]
        refine ⟨?_, ?_, hsorted, habove, ?_, ?_⟩
        · rw [take_streamSeq]
          exact hnodup
        · simpa using hbound
        · intro delivery hdelivery
          rcases List.mem_map.mp hdelivery with ⟨original, horiginal, rfl⟩
          split
          · rename_i hseq
            have hsame : original.ackAddress.streamSeq = address.streamSeq :=
              beq_iff_eq.mp hseq
            rw [← hsame]
            exact hsubset original horiginal
          · exact hsubset original horiginal
        · intro sequence hsequence
          rw [take_streamSeq]
          exact hhead sequence hsequence
      · rw [ite_bool_false _ _ _ (eq_false_of_ne_true hrefresh)]
        exact ⟨hnodup, hbound, hsorted, habove, hsubset, hhead⟩
    · rw [ite_bool_false _ _ _ (eq_false_of_ne_true hknown)]
      by_cases hroom :
          (⟨policy, ackWait, maxDeliver, maxAckPending⟩ : Config).hasAckPendingRoom state =
            true
      · rw [ite_bool_true _ _ _ hroom]
        have hnotmem : address.streamSeq ∉ state.deliveredSeqs := by
          intro hmem
          have htrue : state.deliveredSeqs.contains address.streamSeq = true :=
            List.contains_iff_mem.mpr hmem
          rw [eq_false_of_ne_true hknown] at htrue
          exact Bool.false_ne_true htrue
        have hanyFalse :
            state.pending.any
              (fun current => current.ackAddress.streamSeq == address.streamSeq) = false := by
          by_cases hsome :
              state.pending.any
                (fun current => current.ackAddress.streamSeq == address.streamSeq) = true
          · rcases List.any_eq_true.mp hsome with ⟨delivery, hdelivery, hbeq⟩
            have hseq : delivery.ackAddress.streamSeq = address.streamSeq :=
              beq_iff_eq.mp hbeq
            have hmem : address.streamSeq ∈ state.deliveredSeqs := by
              rw [← hseq]
              exact hsubset delivery hdelivery
            exact (hnotmem hmem).elim
          · exact eq_false_of_ne_true hsome
        refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
        · exact append_streamSeq_nodup state.pending _ hnodup hanyFalse
        · cases maxAckPending with
          | none => trivial
          | some limit =>
            have hlt : state.pending.length < limit := by
              simpa [Config.hasAckPendingRoom] using hroom
            simpa [List.length_append] using Nat.succ_le_of_lt hlt
        · exact insertSeq_pairwise address.streamSeq state.deliveredSeqs hsorted hnotmem
        · exact insertSeq_above address.streamSeq state.ackFloor state.deliveredSeqs
            habove (Nat.lt_of_not_le hstale)
        · intro delivery hdelivery
          rcases List.mem_append.mp hdelivery with hmemOld | hmemNew
          · exact (insertSeq_mem address.streamSeq delivery.ackAddress.streamSeq
              state.deliveredSeqs).mpr (Or.inr (hsubset delivery hmemOld))
          · rw [List.mem_singleton] at hmemNew
            rw [hmemNew]
            exact (insertSeq_mem address.streamSeq address.streamSeq
              state.deliveredSeqs).mpr (Or.inl rfl)
        · intro sequence hsequence
          exact insertSeq_head_mem address.streamSeq state.deliveredSeqs state.pending
            { ackAddress := address, deadline := now + ackWait } rfl hhead sequence hsequence
      · rw [ite_bool_false _ _ _ (eq_false_of_ne_true hroom)]
        exact ⟨hnodup, hbound, hsorted, habove, hsubset, hhead⟩



/-- An in-place redelivery preserves the whole invariant: pending keeps its
stream sequences and the frontier is unchanged. -/
private theorem map_wellFormed (config : Config) (state : State) (f : Pending → Pending)
    (hstream : ∀ delivery, (f delivery).ackAddress.streamSeq =
      delivery.ackAddress.streamSeq)
    (hstate : State.wellFormed config state) :
    State.wellFormed config { state with pending := state.pending.map f } := by
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  obtain ⟨hnodup, hbound, hsorted, habove, hsubset, hhead⟩ := hstate
  refine ⟨?_, ?_, hsorted, habove, ?_, ?_⟩
  · rw [map_streamSeq_of_preserves state.pending f hstream]
    exact hnodup
  · cases maxAckPending with
    | none => trivial
    | some limit =>
      simpa using hbound
  · intro delivery hdelivery
    rcases List.mem_map.mp hdelivery with ⟨original, horiginal, hseq⟩
    have hmoved : delivery.ackAddress.streamSeq = original.ackAddress.streamSeq := by
      rw [← hseq, hstream original]
    rw [hmoved]
    exact hsubset original horiginal
  · intro sequence hsequence
    rw [map_streamSeq_of_preserves state.pending f hstream]
    exact hhead sequence hsequence

/-- A negative acknowledgement preserves the whole invariant: it keeps the
pending record and only moves its deadline. -/
private theorem nak_wellFormed (config : Config) (state : State) (address : AckAddress)
    (now : Nat) (hstate : State.wellFormed config state) :
    State.wellFormed config (nak state address now) := by
  unfold nak
  exact map_wellFormed config state
    (fun current =>
      if current.ackAddress.streamSeq == address.streamSeq then
        { current with deadline := now }
      else current)
    (fun current => by
      show (if current.ackAddress.streamSeq == address.streamSeq then
          { current with deadline := now } else current).ackAddress.streamSeq =
        current.ackAddress.streamSeq
      split <;> rfl)
    hstate

/-- A working acknowledgement preserves the whole invariant: it keeps the
pending record and only resets its deadline. -/
private theorem working_wellFormed (config : Config) (state : State) (address : AckAddress)
    (now : Nat) (hstate : State.wellFormed config state) :
    State.wellFormed config (working config state address now) := by
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  unfold working
  dsimp only
  exact map_wellFormed _ state
    (fun current =>
      if current.ackAddress.streamSeq == address.streamSeq then
        { current with deadline := now + ackWait }
      else current)
    (fun current => by
      show (if current.ackAddress.streamSeq == address.streamSeq then
          { current with deadline := now + ackWait } else current).ackAddress.streamSeq =
        current.ackAddress.streamSeq
      split <;> rfl)
    hstate

/-- The five structural components of well-formedness for an observed
acknowledgement wait: unique pending sequences, an increasing frontier, a
frontier above the floor, every pending sequence in the frontier, and a
pending frontier head.  The configured bound is handled separately. -/
private theorem expiry_components (config : Config) (state : State) (now : Nat)
    (hstate : State.wellFormed config state) :
    ((expiry config state now).pending.map
        (fun delivery => delivery.ackAddress.streamSeq)).Nodup ∧
      (expiry config state now).deliveredSeqs.Pairwise
        (fun left right => left < right) ∧
      (∀ sequence ∈ (expiry config state now).deliveredSeqs,
        (expiry config state now).ackFloor < sequence) ∧
      (∀ delivery ∈ (expiry config state now).pending,
        delivery.ackAddress.streamSeq ∈ (expiry config state now).deliveredSeqs) ∧
      (∀ sequence, (expiry config state now).deliveredSeqs.head? = some sequence →
        sequence ∈ (expiry config state now).pending.map
          (fun delivery => delivery.ackAddress.streamSeq)) := by
  let red :=
    (state.pending.filter (fun current =>
      !(decide (current.deadline ≤ now) && config.deliveryExhausted current))).map
      (fun current =>
        if decide (current.deadline ≤ now) then current.redelivered config now
        else current)
  obtain ⟨hnodup, -, hsorted, habove, hsubset, hhead⟩ := hstate
  have hstream : ∀ current : Pending,
      (if decide (current.deadline ≤ now) then current.redelivered config now
        else current).ackAddress.streamSeq = current.ackAddress.streamSeq := by
    intro current
    split
    · exact redelivered_streamSeq config now current
    · rfl
  have hnodupRed : (red.map (fun delivery => delivery.ackAddress.streamSeq)).Nodup := by
    dsimp only [red]
    rw [map_streamSeq_of_preserves _ _ hstream]
    exact List.Sublist.nodup
      ((List.filter_sublist (l := state.pending)).map
        (fun delivery : Pending => delivery.ackAddress.streamSeq))
      hnodup
  have hsubRed : ∀ delivery ∈ red,
      delivery.ackAddress.streamSeq ∈ state.deliveredSeqs := by
    intro delivery hdelivery
    dsimp only [red] at hdelivery
    rcases List.mem_map.mp hdelivery with ⟨original, horiginal, rfl⟩
    have horiginal' : original ∈ state.pending := (List.mem_filter.mp horiginal).1
    rw [hstream original]
    exact hsubset original horiginal'
  unfold expiry
  dsimp only
  split
  · refine ⟨hnodupRed, ?_, ?_, ?_, ?_⟩
    · exact advanceFloor_pairwise state.ackFloor red state.deliveredSeqs hsorted
    · exact advanceFloor_above state.ackFloor red state.deliveredSeqs hsorted habove
    · exact advanceFloor_pending_mem state.ackFloor red state.deliveredSeqs hsubRed
    · exact advanceFloor_head_mem state.ackFloor red state.deliveredSeqs
  · rename_i hnotshort
    have hfilter : (state.pending.filter (fun current =>
        !(decide (current.deadline ≤ now) &&
          config.deliveryExhausted current))) = state.pending := by
      apply List.filter_eq_self.mpr
      have hlenFilter : (state.pending.filter (fun current =>
          !(decide (current.deadline ≤ now) &&
            config.deliveryExhausted current))).length = state.pending.length :=
        Nat.le_antisymm
          (List.length_filter_le
            (fun current => !(decide (current.deadline ≤ now) &&
              config.deliveryExhausted current)) state.pending)
          (Nat.le_of_not_gt hnotshort)
      exact List.length_filter_eq_length_iff.mp hlenFilter
    have hredEq : red = (state.pending.map (fun current =>
        if decide (current.deadline ≤ now) then current.redelivered config now
        else current)) := by
      dsimp only [red]
      rw [hfilter]
    have hredMap : red.map (fun delivery => delivery.ackAddress.streamSeq) =
        state.pending.map (fun delivery => delivery.ackAddress.streamSeq) := by
      rw [hredEq]
      exact map_streamSeq_of_preserves state.pending _ hstream
    refine ⟨hnodupRed, hsorted, habove, ?_, ?_⟩
    · intro delivery hdelivery
      rcases List.mem_map.mp hdelivery with ⟨original, horiginal, rfl⟩
      have horiginal' : original ∈ state.pending := (List.mem_filter.mp horiginal).1
      rw [hstream original]
      exact hsubset original horiginal'
    · intro sequence hsequence
      rw [hredMap]
      exact hhead sequence hsequence

/-- Observing the acknowledgement wait cannot grow the pending list beyond the
finite bound the state satisfied. -/
private theorem expiry_pending_length_le (config : Config) (state : State) (now : Nat)
    (limit : Nat) (hbound : state.pending.length ≤ limit) :
    (expiry config state now).pending.length ≤ limit := by
  let keep : Pending → Bool := fun current =>
    !(decide (current.deadline ≤ now) && config.deliveryExhausted current)
  let red := (state.pending.filter keep).map (fun current =>
    if decide (current.deadline ≤ now) then current.redelivered config now else current)
  have hlen : red.length = (state.pending.filter keep).length := List.length_map _
  have hle : red.length ≤ state.pending.length := by
    rw [hlen]
    exact List.length_filter_le keep state.pending
  unfold expiry
  dsimp only
  split
  · exact Nat.le_trans hle hbound
  · exact Nat.le_trans hle hbound

/-- Observing the acknowledgement wait preserves the whole invariant.  An
ordinary expiry keeps every pending delivery and leaves the floor; an
exhausted delivery is removed, so the frontier is advanced over the remaining
pending list. -/
private theorem expiry_wellFormed (config : Config) (state : State) (now : Nat)
    (hstate : State.wellFormed config state) :
    State.wellFormed config (expiry config state now) := by
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  cases maxAckPending with
  | none =>
    obtain ⟨h1, h2, h3, h4, h5⟩ :=
      expiry_components ⟨policy, ackWait, maxDeliver, none⟩ state now hstate
    exact ⟨h1, trivial, h2, h3, h4, h5⟩
  | some limit =>
    obtain ⟨h1, h2, h3, h4, h5⟩ :=
      expiry_components ⟨policy, ackWait, maxDeliver, some limit⟩ state now hstate
    obtain ⟨-, hbound, -, -, -, -⟩ := hstate
    have hb : (expiry ⟨policy, ackWait, maxDeliver, some limit⟩ state now).pending.length ≤
        limit :=
      expiry_pending_length_le ⟨policy, ackWait, maxDeliver, some limit⟩ state now limit hbound
    exact ⟨h1, hb, h2, h3, h4, h5⟩

/-- An exhausted observation keeps exactly the non-exhausted pending records
and derives its floor and frontier from the advance over them. -/
private theorem expiry_pending_of_exhausted (config : Config) (state : State) (now : Nat)
    (hex : ∃ delivery ∈ state.pending,
      delivery.deadline ≤ now ∧ config.deliveryExhausted delivery = true) :
    (expiry config state now).pending.map
        (fun delivery => delivery.ackAddress.streamSeq) =
      (state.pending.filter
        (fun delivery =>
          !(decide (delivery.deadline ≤ now) &&
            config.deliveryExhausted delivery))).map
        (fun delivery => delivery.ackAddress.streamSeq) ∧
    ((expiry config state now).ackFloor,
        (expiry config state now).deliveredSeqs) =
      advanceFloor state.ackFloor (expiry config state now).pending
        state.deliveredSeqs := by
  have hstream : ∀ current : Pending,
      (if decide (current.deadline ≤ now) then current.redelivered config now
        else current).ackAddress.streamSeq = current.ackAddress.streamSeq := by
    intro current
    split
    · exact redelivered_streamSeq config now current
    · rfl
  rcases hex with ⟨delivery, hdelivery, hdeadline, hexhausted⟩
  have hkeepFalse :
      (!(decide (delivery.deadline ≤ now) &&
        config.deliveryExhausted delivery)) = false := by
    have hdecide : decide (delivery.deadline ≤ now) = true :=
      decide_eq_true hdeadline
    simp [hdecide, hexhausted]
  have hshort :
      (state.pending.filter (fun current =>
        !(decide (current.deadline ≤ now) && config.deliveryExhausted current))).length <
        state.pending.length := by
    have hle : (state.pending.filter (fun current =>
        !(decide (current.deadline ≤ now) && config.deliveryExhausted current))).length ≤
        state.pending.length :=
      List.length_filter_le _ state.pending
    have hne : (state.pending.filter (fun current =>
        !(decide (current.deadline ≤ now) && config.deliveryExhausted current))).length ≠
        state.pending.length := by
      intro heq
      have hall := List.length_filter_eq_length_iff.mp heq
      have htrue := hall delivery hdelivery
      rw [hkeepFalse] at htrue
      exact Bool.false_ne_true htrue
    exact Nat.lt_of_le_of_ne hle hne
  unfold expiry
  dsimp only
  split
  · refine ⟨?_, rfl⟩
    exact map_streamSeq_of_preserves _ _ hstream
  · rename_i hnotshort
    exact absurd hshort hnotshort

/-- An observation that exhausts nothing keeps the floor and the frontier. -/
private theorem expiry_unchanged_of_not_exhausted (config : Config) (state : State) (now : Nat)
    (hnex : ¬ ∃ delivery ∈ state.pending,
      delivery.deadline ≤ now ∧ config.deliveryExhausted delivery = true) :
    (expiry config state now).ackFloor = state.ackFloor ∧
      (expiry config state now).deliveredSeqs = state.deliveredSeqs := by
  have hkeep : ∀ delivery ∈ state.pending,
      (!(decide (delivery.deadline ≤ now) &&
        config.deliveryExhausted delivery)) = true := by
    intro delivery hdelivery
    cases hb : (decide (delivery.deadline ≤ now) &&
        config.deliveryExhausted delivery) with
    | false => rfl
    | true =>
      rw [Bool.and_eq_true] at hb
      have hdec : delivery.deadline ≤ now := of_decide_eq_true hb.1
      exact absurd ⟨delivery, hdelivery, hdec, hb.2⟩ hnex
  have hret : state.pending.filter (fun current =>
      !(decide (current.deadline ≤ now) && config.deliveryExhausted current)) =
      state.pending :=
    List.filter_eq_self.mpr hkeep
  unfold expiry
  dsimp only
  rw [hret]
  simp

/-! ## The theorem -/

/-- One event preserves the delivery invariant, and each event's exact
settlement result follows from the transition: an acknowledgement, a term, and
max-deliver exhaustion settle and advance the floor, while the events that
retain a delivery leave the floor and frontier in place. -/
theorem step_preserves_delivery_invariant_and_exact_settlements_advance_floor
    (config : Config) (state : State) (event : Event)
    (hstate : State.wellFormed config state) :
    let next := step config state event
    State.wellFormed config next ∧
      (config.ackPolicy = AckPolicy.none → next = state) ∧
      (match event with
       | .settle address .ack =>
           (config.ackPolicy = AckPolicy.explicit →
             next.pending = state.pending.filter
               (fun delivery =>
                 delivery.ackAddress.streamSeq != address.streamSeq) ∧
             (next.ackFloor, next.deliveredSeqs) =
               advanceFloor state.ackFloor next.pending
                 state.deliveredSeqs) ∧
           (config.ackPolicy = AckPolicy.all →
             next.pending = state.pending.filter
               (fun delivery =>
                 decide (address.consumerSeq <
                   delivery.ackAddress.consumerSeq)) ∧
             (next.ackFloor, next.deliveredSeqs) =
               advanceFloor state.ackFloor next.pending
                 state.deliveredSeqs)
       | .settle address .term =>
           (config.ackPolicy ≠ AckPolicy.none →
             next.pending = state.pending.filter
               (fun delivery =>
                 delivery.ackAddress.streamSeq != address.streamSeq) ∧
             (next.ackFloor, next.deliveredSeqs) =
               advanceFloor state.ackFloor next.pending
                 state.deliveredSeqs)
       | .settle _ (.nak _) =>
           next.ackFloor = state.ackFloor ∧
             next.deliveredSeqs = state.deliveredSeqs
       | .settle _ (.working _) =>
           next.ackFloor = state.ackFloor ∧
             next.deliveredSeqs = state.deliveredSeqs
       | .ackWaitExpiry now =>
           ((config.ackPolicy ≠ AckPolicy.none →
             (∃ delivery ∈ state.pending,
               delivery.deadline ≤ now ∧
                 config.deliveryExhausted delivery = true) →
               next.pending.map
                 (fun delivery => delivery.ackAddress.streamSeq) =
                 (state.pending.filter
                   (fun delivery =>
                     !(decide (delivery.deadline ≤ now) &&
                       config.deliveryExhausted delivery))).map
                   (fun delivery => delivery.ackAddress.streamSeq) ∧
               (next.ackFloor, next.deliveredSeqs) =
                 advanceFloor state.ackFloor next.pending
                   state.deliveredSeqs) ∧
             ((¬ ∃ delivery ∈ state.pending,
               delivery.deadline ≤ now ∧
                 config.deliveryExhausted delivery = true) →
               next.ackFloor = state.ackFloor ∧
                 next.deliveredSeqs = state.deliveredSeqs))
       | _ => True) := by
  rcases config with ⟨policy, ackWait, maxDeliver, maxAckPending⟩
  cases event with
  | take address now =>
    cases policy with
    | none => exact ⟨hstate, (fun _ => rfl), trivial⟩
    | explicit =>
      refine ⟨take_wellFormed _ state address now hstate, ?_, trivial⟩
      intro h
      cases h
    | all =>
      refine ⟨take_wellFormed _ state address now hstate, ?_, trivial⟩
      intro h
      cases h
    | flowControl =>
      refine ⟨take_wellFormed _ state address now hstate, ?_, trivial⟩
      intro h
      cases h
  | ackWaitExpiry now =>
    cases policy with
    | none =>
      refine ⟨hstate, (fun _ => rfl), ?_⟩
      refine ⟨?_, ?_⟩
      · intro h
        exact absurd rfl h
      · intro _
        exact ⟨rfl, rfl⟩
    | explicit =>
      refine ⟨expiry_wellFormed _ state now hstate, ?_, ?_⟩
      · intro h
        cases h
      · exact ⟨fun _ hex => expiry_pending_of_exhausted _ state now hex,
          fun hnex => expiry_unchanged_of_not_exhausted _ state now hnex⟩
    | all =>
      refine ⟨expiry_wellFormed _ state now hstate, ?_, ?_⟩
      · intro h
        cases h
      · exact ⟨fun _ hex => expiry_pending_of_exhausted _ state now hex,
          fun hnex => expiry_unchanged_of_not_exhausted _ state now hnex⟩
    | flowControl =>
      refine ⟨expiry_wellFormed _ state now hstate, ?_, ?_⟩
      · intro h
        cases h
      · exact ⟨fun _ hex => expiry_pending_of_exhausted _ state now hex,
          fun hnex => expiry_unchanged_of_not_exhausted _ state now hnex⟩
  | settle address settlement =>
    cases settlement with
    | ack =>
      cases policy with
      | none =>
        refine ⟨hstate, (fun _ => rfl), ?_⟩
        refine ⟨?_, ?_⟩
        · intro h
          cases h
        · intro h
          cases h
      | explicit =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => current.ackAddress.streamSeq != address.streamSeq) hstate, ?_, ?_⟩
        · intro h
          cases h
        · refine ⟨?_, ?_⟩
          · intro _
            exact ⟨rfl, rfl⟩
          · intro h
            cases h
      | all =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => decide (address.consumerSeq < current.ackAddress.consumerSeq)) hstate,
          ?_, ?_⟩
        · intro h
          cases h
        · refine ⟨?_, ?_⟩
          · intro h
            cases h
          · intro _
            exact ⟨rfl, rfl⟩
      | flowControl =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => decide (address.consumerSeq < current.ackAddress.consumerSeq)) hstate,
          ?_, ?_⟩
        · intro h
          cases h
        · refine ⟨?_, ?_⟩
          · intro h
            cases h
          · intro h
            cases h
    | term =>
      cases policy with
      | none =>
        refine ⟨hstate, (fun _ => rfl), ?_⟩
        intro h
        exact absurd rfl h
      | explicit =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => current.ackAddress.streamSeq != address.streamSeq) hstate, ?_, ?_⟩
        · intro h
          cases h
        · intro _
          exact ⟨rfl, rfl⟩
      | all =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => current.ackAddress.streamSeq != address.streamSeq) hstate, ?_, ?_⟩
        · intro h
          cases h
        · intro _
          exact ⟨rfl, rfl⟩
      | flowControl =>
        refine ⟨filter_advance_wellFormed _ state
          (fun current => current.ackAddress.streamSeq != address.streamSeq) hstate, ?_, ?_⟩
        · intro h
          cases h
        · intro _
          exact ⟨rfl, rfl⟩
    | nak now =>
      cases policy with
      | none => exact ⟨hstate, (fun _ => rfl), ⟨rfl, rfl⟩⟩
      | explicit =>
        refine ⟨nak_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h
      | all =>
        refine ⟨nak_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h
      | flowControl =>
        refine ⟨nak_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h
    | working now =>
      cases policy with
      | none => exact ⟨hstate, (fun _ => rfl), ⟨rfl, rfl⟩⟩
      | explicit =>
        refine ⟨working_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h
      | all =>
        refine ⟨working_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h
      | flowControl =>
        refine ⟨working_wellFormed _ state address now hstate, ?_, ⟨rfl, rfl⟩⟩
        intro h
        cases h

/-! ## The axiom audit -/

#assert_core_axioms
  Nats.JetStream.Invariants.Delivery.step_preserves_delivery_invariant_and_exact_settlements_advance_floor

/-! ## A concrete witness -/

/-- The witness configuration: `explicit` acknowledgement, a finite bound of
two pending deliveries, and no delivery limit. -/
private def witnessConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := none, maxAckPending := some 2 }

/-- An acknowledgement address for a delivered message.  Only the stream
sequence and the delivery count identify the delivery here; the remaining
fields are carried so the record is a literal address. -/
private def witnessAddress (streamSeq consumerSeq delivery : Nat) : AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery := delivery
    streamSeq := streamSeq
    consumerSeq := consumerSeq
    timestamp := 0
    pending := 0 }

/-- The first pending delivery, at stream sequence 11. -/
private def witnessFirst : Pending :=
  { ackAddress := witnessAddress 11 1 1, deadline := 30 }

/-- The second pending delivery, at stream sequence 12. -/
private def witnessSecond : Pending :=
  { ackAddress := witnessAddress 12 2 1, deadline := 30 }

/-- The witness state: two distinct pending stream sequences under a bound of
two, with the floor below the first delivery and the frontier holding both. -/
private def witnessState : State :=
  { pending := [witnessFirst, witnessSecond], ackFloor := 10, deliveredSeqs := [11, 12] }

/-- The exhaustion configuration: one delivery at most, and the same bound. -/
private def witnessExhaustionConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := some 1, maxAckPending := some 2 }

/-- The cumulative configuration: `all` acknowledgement and the same bound. -/
private def witnessAllConfig : Config :=
  { ackPolicy := .all, ackWait := 30, maxDeliver := none, maxAckPending := some 2 }

/-- The exhaustion witness state's first delivery: sequence 11 is due at 10 and
already at the one-delivery limit. -/
private def witnessExpiry : Pending :=
  { ackAddress := witnessAddress 11 1 1, deadline := 10 }

/-- The exhaustion witness state's second delivery: sequence 12 is not yet due. -/
private def witnessPendingSecond : Pending :=
  { ackAddress := witnessAddress 12 2 1, deadline := 1000 }

/-- The exhaustion witness state: sequence 11 is expired at its delivery limit
and sequence 12 is not yet due. -/
private def witnessExhaustionState : State :=
  { pending := [witnessExpiry, witnessPendingSecond], ackFloor := 10,
    deliveredSeqs := [11, 12] }

/-- The `all` witness state's first delivery: stream sequence 11 at consumer
sequence 2. -/
private def witnessAllFirst : Pending :=
  { ackAddress := witnessAddress 11 2 1, deadline := 30 }

/-- The `all` witness state's second delivery: stream sequence 12 at consumer
sequence 1. -/
private def witnessAllSecond : Pending :=
  { ackAddress := witnessAddress 12 1 1, deadline := 30 }

/-- The `all` witness state: the lower stream sequence carries the higher
consumer sequence, so consumer order and stream order disagree. -/
private def witnessAllState : State :=
  { pending := [witnessAllFirst, witnessAllSecond], ackFloor := 10,
    deliveredSeqs := [11, 12] }

/-- A state whose pending stream sequences are exactly `[11, 12]`, whose
frontier is `[11, 12]`, and whose floor is 10 is well formed under a bound of
two. -/
private theorem witnessWellFormed (config : Config) (state : State) (limit : Nat)
    (hpolicy : config.maxAckPending = some limit) (hlimit : 2 ≤ limit)
    (hpending : state.pending.map (fun delivery => delivery.ackAddress.streamSeq) =
      [11, 12])
    (hfrontier : state.deliveredSeqs = [11, 12])
    (hfloor : state.ackFloor = 10) :
    State.wellFormed config state := by
  unfold State.wellFormed
  rw [hpolicy]
  dsimp only
  have hlen : state.pending.length = 2 := by
    have := congrArg List.length hpending
    simpa [List.length_map] using this
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [hpending]
    decide
  · rw [hlen]
    exact hlimit
  · rw [hfrontier]
    decide
  · intro sequence hsequence
    rw [hfloor]
    rw [hfrontier] at hsequence
    simp at hsequence
    rcases hsequence with h | h
    · rw [h]; decide
    · rw [h]; decide
  · intro delivery hdelivery
    rw [hfrontier]
    have hmem : delivery.ackAddress.streamSeq ∈ state.pending.map
        (fun current => current.ackAddress.streamSeq) :=
      List.mem_map.mpr ⟨delivery, hdelivery, rfl⟩
    rw [hpending] at hmem
    exact hmem
  · intro sequence hsequence
    rw [hfrontier] at hsequence
    simp only [List.head?_cons, Option.some.injEq] at hsequence
    subst hsequence
    rw [hpending]
    decide

/-- The witness: each state is well formed; an acknowledgement, a term and an
exhaustion each settle sequence 11, advance the floor to it, and leave the
sequence-12 frontier entry; an `all` acknowledgement of consumer sequence 1
settles only sequence 12 and keeps the floor behind pending sequence 11. -/
example :
    State.wellFormed witnessConfig witnessState ∧
      State.wellFormed witnessExhaustionConfig witnessExhaustionState ∧
      State.wellFormed witnessAllConfig witnessAllState ∧
      step witnessConfig witnessState (.settle (witnessAddress 11 1 1) .ack) =
        { pending := [witnessSecond], ackFloor := 11, deliveredSeqs := [12] } ∧
      step witnessConfig witnessState (.settle (witnessAddress 11 1 1) .term) =
        { pending := [witnessSecond], ackFloor := 11, deliveredSeqs := [12] } ∧
      step witnessExhaustionConfig witnessExhaustionState (.ackWaitExpiry 10) =
        { pending := [witnessPendingSecond], ackFloor := 11, deliveredSeqs := [12] } ∧
      step witnessAllConfig witnessAllState (.settle (witnessAddress 12 1 1) .ack) =
        { pending := [witnessAllFirst], ackFloor := 10, deliveredSeqs := [11, 12] } := by
  refine ⟨?_, ?_, ?_, by decide, by decide, by decide, by decide⟩
  · exact witnessWellFormed witnessConfig witnessState 2 rfl (by decide) (by decide) rfl rfl
  · exact witnessWellFormed witnessExhaustionConfig witnessExhaustionState 2 rfl (by decide)
      (by decide) rfl rfl
  · exact witnessWellFormed witnessAllConfig witnessAllState 2 rfl (by decide) (by decide)
      rfl rfl

end Delivery
end Invariants
end JetStream
end Nats
