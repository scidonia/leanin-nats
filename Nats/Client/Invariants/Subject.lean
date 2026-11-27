/-
  Soundness of the subject, queue-group and inbox grammar.

  `Nats.Subject` decides in `Bool`; the statements here say what an accepted
  name is, so a caller that checks first cannot smuggle an empty token, a
  misplaced wildcard or a publish wildcard into a protocol frame.

  The subscription statement names the tokens of the subject:
  `Nats.splitTokens` keeps a leading, trailing or adjacent period as an empty
  token, so "every token is valid" is what refuses those forms.  The `>` token
  is admitted only by the last-token clause; every earlier token is a valid
  token or `*`.

  The inbox statement is about `String` composition.  It uses `String.toList`
  and `List.append_cancel_left` to strip the shared `prefix.id.` text, then
  `Nat.repr_inj` (from Lean's shipped `Std.Data.String.ToNat`) to conclude the
  counters are equal, which contradicts `m ≠ n`.
-/
import Std.Data.String.ToNat
import Nats.Subject

namespace Nats
namespace Client
namespace Invariants
namespace Subject

open Nats

/-! ## Character and token lemmas -/

/-- A token character is neither separator nor wildcard. -/
private theorem isTokenChar_ne {c : Char} (h : isTokenChar c = true) :
    c ≠ '.' ∧ c ≠ '*' ∧ c ≠ '>' := by
  simp only [isTokenChar, decide_eq_true_eq] at h
  exact ⟨h.2.2.1, h.2.2.2.1, h.2.2.2.2⟩

/-- Every character of a valid token is a token character. -/
private theorem isToken_char {t : String} (h : isToken t = true) {c : Char}
    (hc : c ∈ t.toList) : isTokenChar c = true := by
  simp only [isToken, Bool.and_eq_true] at h
  exact List.all_eq_true.mp h.2 c hc

/-- A subscription token is a valid token or the whole-token `*`. -/
private theorem isSubscribeToken_iff {t : String} :
    isSubscribeToken t = true ↔ isToken t = true ∨ t = "*" := by
  simp [isSubscribeToken, Bool.or_eq_true, beq_iff_eq]

/-! ## The token list of an accepted subscription -/

/-- Every token before the last of an accepted subscription is valid or `*`. -/
private theorem valid_dropLast {toks : List String}
    (h : validSubscribeTokens toks = true) :
    ∀ t ∈ toks.dropLast, isToken t = true ∨ t = "*" := by
  induction toks with
  | nil => simp [validSubscribeTokens] at h
  | cons t rest ih =>
    cases rest with
    | nil => simp
    | cons u us =>
      have hh : isSubscribeToken t = true ∧ validSubscribeTokens (u :: us) = true := by
        simpa [validSubscribeTokens] using h
      intro v hv
      rw [List.dropLast_cons_of_ne_nil (by simp)] at hv
      rcases List.mem_cons.mp hv with rfl | hv
      · exact isSubscribeToken_iff.mp hh.1
      · exact ih hh.2 v hv

/-- The last token of an accepted subscription is valid, `*`, or `>`. -/
private theorem valid_getLast {toks : List String}
    (h : validSubscribeTokens toks = true) :
    ∀ t, toks.getLast? = some t → isToken t = true ∨ t = "*" ∨ t = ">" := by
  induction toks with
  | nil => simp [validSubscribeTokens] at h
  | cons t rest ih =>
    cases rest with
    | nil =>
      intro v hv
      simp only [List.getLast?_singleton, Option.some.injEq] at hv
      subst hv
      have hh : isSubscribeToken t = true ∨ (t == ">") = true := by
        simpa [validSubscribeTokens] using h
      rcases hh with h1 | h2
      · rcases isSubscribeToken_iff.mp h1 with htok | hstar
        · exact Or.inl htok
        · exact Or.inr (Or.inl hstar)
      · exact Or.inr (Or.inr (by simpa [beq_iff_eq] using h2))
    | cons u us =>
      intro v hv
      have hh : isSubscribeToken t = true ∧ validSubscribeTokens (u :: us) = true := by
        simpa [validSubscribeTokens] using h
      have hv' : (u :: us).getLast? = some v := by
        simpa [List.getLast?_cons_cons] using hv
      exact ih hh.2 v hv'

/-! ## The statements -/

/-- An accepted subscription subject consists only of nonempty valid tokens,
with wildcards only in their protocol positions: `*` may be any whole token and
`>` only the last. -/
theorem valid_subject_tokens_sound (s : String) (h : isSubscribeSubject s = true) :
    splitTokens s ≠ [] ∧
    (∀ t ∈ (splitTokens s).dropLast, isToken t = true ∨ t = "*") ∧
    (∀ t, (splitTokens s).getLast? = some t →
      isToken t = true ∨ t = "*" ∨ t = ">") := by
  unfold isSubscribeSubject at h
  cases hsp : splitTokens s with
  | nil => simp [validSubscribeTokens, hsp] at h
  | cons t ts =>
    refine ⟨by simp, ?_, ?_⟩
    · exact valid_dropLast (by simpa [hsp] using h)
    · exact valid_getLast (by simpa [hsp] using h)

/-- Every accepted publish subject contains neither wildcard character. -/
theorem publish_subject_has_no_wildcards (s : String)
    (h : isPublishSubject s = true) :
    ∀ c ∈ s.toList, c ≠ '*' ∧ c ≠ '>' := by
  intro c hc
  unfold isPublishSubject at h
  cases hsp : splitTokens s with
  | nil => simp [hsp] at h
  | cons t ts =>
    have hall : (t :: ts).all isToken = true := by
      simpa only [hsp] using h
    rcases mem_splitTokens_of_mem hc with hd | ⟨u, hu, hcu⟩
    · subst hd
      exact ⟨by decide, by decide⟩
    · have hu' : u ∈ t :: ts := by simpa [hsp] using hu
      exact (isTokenChar_ne (isToken_char (List.all_eq_true.mp hall u hu') hcu)).2

/-- For a fixed inbox prefix and id, unequal counters give unequal inbox
subjects. -/
theorem inbox_injective_counter (pre ident : String) {m n : Nat} (h : m ≠ n) :
    inbox pre ident m ≠ inbox pre ident n := by
  intro heq
  have hlist : (inbox pre ident m).toList = (inbox pre ident n).toList := by rw [heq]
  simp only [inbox, String.toList_append, toString] at hlist
  have htail : (Nat.repr m).toList = (Nat.repr n).toList :=
    List.append_cancel_left hlist
  have hrepr : Nat.repr m = Nat.repr n := String.toList_inj.mp htail
  exact h (Nat.repr_inj.mp hrepr)

/-! ## Literal witnesses -/

/-- A plain publish subject is accepted, and the no-wildcard statement holds of
it. -/
example : isPublishSubject "orders.created" = true := rfl

example : ∀ c ∈ "orders.created".toList, c ≠ '*' ∧ c ≠ '>' :=
  publish_subject_has_no_wildcards "orders.created" rfl

/-- A subscription subject with a whole-token `*` is accepted, and its tokens
satisfy the grammar. -/
example : isSubscribeSubject "orders.*.created" = true := rfl

example : splitTokens "orders.*.created" ≠ [] ∧
    (∀ t ∈ (splitTokens "orders.*.created").dropLast, isToken t = true ∨ t = "*") ∧
    (∀ t, (splitTokens "orders.*.created").getLast? = some t →
      isToken t = true ∨ t = "*" ∨ t = ">") :=
  valid_subject_tokens_sound "orders.*.created" rfl

/-- A final whole-token `>` is the other wildcard position the statement
admits. -/
example : isSubscribeSubject "orders.>" = true := rfl

example : splitTokens "orders.>" ≠ [] ∧
    (∀ t ∈ (splitTokens "orders.>").dropLast, isToken t = true ∨ t = "*") ∧
    (∀ t, (splitTokens "orders.>").getLast? = some t →
      isToken t = true ∨ t = "*" ∨ t = ">") :=
  valid_subject_tokens_sound "orders.>" rfl

/-- Two counters for one fixed prefix and id give distinct inbox subjects, and
the default prefix spells the subject exactly. -/
example : inbox "INBOX" "abc" 1 ≠ inbox "INBOX" "abc" 2 :=
  inbox_injective_counter "INBOX" "abc" (by decide)

example : inbox defaultInboxPrefix "abc" 7 = "INBOX.abc.7" := rfl

end Subject
end Invariants
end Client
end Nats
