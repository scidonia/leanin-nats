/-
  The service delivery policy's dedupe-log invariant.

  A dedupe store with a capacity must never grow past that capacity, must still
  answer for the key it just recorded, and must never change the settlement it
  has recorded for a different key: eviction may forget an entry, never rewrite
  one.  The three theorems below state exactly that about `Log.record` and
  `Log.lookup?` from `Nats.JetStream.Service.Policy.Model`.

  `Log.record_lookup_self` needs a positive capacity, because a log that holds
  nothing records nothing; `Log.record_lookup_other` needs the two keys to
  differ, because recording a key replaces that key's entry; and
  `Log.record_bounded` needs no hypothesis, because the recorded list is a
  `List.take` of `capacity`.  Each statement therefore depends on the operation,
  not on the absence of its hypotheses.

  The two witnesses after the statements exercise the eviction branch: a log of
  capacity two holding two recorded decisions, recording a third, keeps the
  newest two and forgets the oldest, while the surviving bound still answers for
  the key it holds.  They are closed by `decide`, not `native_decide`, so they
  add no axiom of their own.

  The audit registration is the last declaration: the theorems are held to
  `{propext, Classical.choice, Quot.sound}` by `#assert_core_axioms` from
  `Nats.Connection.Invariants`, and compilation fails if any theorem rests on
  `sorryAx` or another axiom.  This module is imported by nothing in the
  runtime; `Nats.JetStream.Service.Policy` deliberately does not import it.
-/
import Nats.Connection.Invariants
import Nats.JetStream.Service.Policy.Model

namespace Nats
namespace JetStream
namespace Service
namespace Policy

/-- A match found in a list's prefix is a match in the whole list. -/
private theorem find?_take_eq_some {α : Type} (p : α → Bool) (l : List α) (n : Nat) {x : α}
    (h : (l.take n).find? p = some x) : l.find? p = some x := by
  induction l generalizing n with
  | nil => simp at h
  | cons a rest ih =>
    cases n with
    | zero => simp at h
    | succ m =>
      rw [List.take_succ_cons, List.find?_cons] at h
      cases hp : p a with
      | true =>
        simp only [hp] at h
        rw [List.find?_cons, hp]
        exact h
      | false =>
        simp only [hp] at h
        rw [List.find?_cons, hp]
        exact ih m h

/-- A match the filter keeps is a match in the whole list: when every element
the match selects is one the filter keeps, the first match is the same one.

The recorded log removes an entry only when its key is the key being recorded,
and the match selects a different key, so a surviving match in the filtered
list is the original list's match. -/
private theorem find?_filter_eq_some {α : Type} (keep match? : α → Bool) (l : List α)
    {x : α} (hkeep : ∀ a, match? a = true → keep a = true)
    (h : (l.filter keep).find? match? = some x) : l.find? match? = some x := by
  induction l with
  | nil => simp at h
  | cons a rest ih =>
    rw [List.filter_cons] at h
    cases hp : keep a with
    | true =>
      simp only [hp, ite_true] at h
      rw [List.find?_cons] at h
      cases hm : match? a with
      | true =>
        simp only [hm] at h
        rw [List.find?_cons, hm]
        exact h
      | false =>
        simp only [hm] at h
        rw [List.find?_cons, hm]
        exact ih h
    | false =>
      simp only [hp] at h
      have hm : match? a = false := by
        cases hm : match? a with
        | false => rfl
        | true =>
          have := hkeep a hm
          rw [hp] at this
          exact Bool.noConfusion this
      rw [List.find?_cons, hm]
      exact ih h

/-- The recorded log never holds more decisions than its capacity. -/
theorem Log.record_bounded (log : Log) (key : String) (outcome : Outcome) :
    (log.record key outcome).entries.length ≤ log.capacity := by
  simp only [Log.record]
  exact List.length_take_le log.capacity _

/-- A log with room for at least one recorded decision answers for the key it
just recorded with the outcome it recorded. -/
theorem Log.record_lookup_self (log : Log) (key : String) (outcome : Outcome)
    (h : 0 < log.capacity) :
    (log.record key outcome).lookup? key = some outcome := by
  obtain ⟨n, hn⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.pos_iff_ne_zero.mp h)
  simp only [Log.record, Log.lookup?]
  rw [hn]
  simp only [List.take_succ_cons, List.find?_cons]
  simp

/-- Recording one key never changes the settlement recorded for a different
key: a surviving recorded decision means the log already held it. -/
theorem Log.record_lookup_other (log : Log) (key other : String) (outcome settled : Outcome)
    (h : other ≠ key) :
    (log.record key outcome).lookup? other = some settled → log.lookup? other = some settled := by
  intro hfound
  simp only [Log.record, Log.lookup?] at hfound ⊢
  obtain ⟨entry, hfind, houtcome⟩ := Option.map_eq_some_iff.mp hfound
  have htake :=
    find?_take_eq_some (fun (entry : Entry) => decide (entry.key = other)) _ log.capacity hfind
  have hhead : decide (({ key := key, outcome := outcome } : Entry).key = other) = false :=
    decide_eq_false_iff_not.mpr fun hk => h hk.symm
  have htail : (log.entries.filter fun entry => !decide (entry.key = key)).find?
      (fun entry => decide (entry.key = other)) = some entry := by
    rw [List.find?_cons, hhead] at htake
    exact htake
  have hkeep : ∀ entry : Entry, decide (entry.key = other) = true →
      !decide (entry.key = key) = true := by
    intro entry hm
    have hother : entry.key = other := of_decide_eq_true hm
    have hne : decide (entry.key = key) = false :=
      decide_eq_false_iff_not.mpr fun hk => h (hother ▸ hk)
    rw [hne]
    rfl
  have hwhole := find?_filter_eq_some _ _ log.entries hkeep htail
  rw [hwhole]
  exact congrArg some houtcome

/-- The witness log: capacity two holding two recorded decisions, `"b"` newest
and `"a"` oldest. -/
private def witnessLog : Log :=
  { capacity := 2
    entries := [{ key := "b", outcome := .term }, { key := "a", outcome := .ack }] }

/-- Recording a third decision into a full log keeps the newest two and forgets
the oldest, so the bound is exercised and the eviction branch is reached. -/
example :
    (witnessLog.record "c" .ack).entries
      = [{ key := "c", outcome := .ack }, { key := "b", outcome := .term }] := by
  decide

/-- The surviving decisions are unchanged and the forgotten key is absent:
`"b"`'s recorded `term` survives, `"c"` answers with what it recorded, and the
evicted `"a"` answers nothing. -/
example :
    (witnessLog.record "c" .ack).lookup? "b" = some .term
      ∧ (witnessLog.record "c" .ack).lookup? "c" = some .ack
      ∧ (witnessLog.record "c" .ack).lookup? "a" = none := by
  decide

/- Hold the three store theorems to the repository's core axioms.  The command
prints one line per theorem; compilation fails if any rests on `sorryAx` or an
axiom outside `{propext, Classical.choice, Quot.sound}`. -/
#assert_core_axioms
  Log.record_bounded
  Log.record_lookup_self
  Log.record_lookup_other

end Policy
end Service
end JetStream
end Nats
