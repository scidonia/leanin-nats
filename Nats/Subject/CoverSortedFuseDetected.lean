/-
  A fusable pair in a sorted interest list is detected by the left-to-right
  one-step fusion scan.
-/
import Nats.Subject

namespace Nats

/-- In a sorted list, any fusable pair is detected by one-step fusion. -/
theorem coverSorted_fuse_detected {J : List String}
    (hJsorted : coverSorted J) {q r m : String}
    (hq : q ∈ J) (hr : r ∈ J)
    (hfuse : coverFuse q r = some m) :
    coverFuseOne J ≠ none := by
  -- The closed member of the pair precedes the open one lexicographically.
  have fuse_le : coverLexLe q r = true := coverFuse_le_inputs hfuse
  have hne : q ≠ r := by
    intro h
    obtain ⟨c, hqc, hrc, _⟩ := coverFuse_spec hfuse
    have hlen : (splitTokens q).length = (splitTokens r).length := by rw [h]
    rw [hqc, hrc] at hlen
    simp only [List.length_append, List.length_cons, List.length_nil] at hlen
    omega
  -- Every member splits its list around itself.
  have mem_split : ∀ {a : String} {l : List String}, a ∈ l →
      ∃ p s, l = p ++ a :: s := by
    intro a l
    induction l with
    | nil => intro h; simp at h
    | cons x xs ih =>
      intro h
      rcases List.mem_cons.mp h with hx | hxs
      · exact ⟨[], xs, by rw [hx]; rfl⟩
      · obtain ⟨p, s, hs⟩ := ih hxs
        exact ⟨x :: p, s, by rw [hs]; rfl⟩
  -- A member of the tail of a `Pairwise` cons is related to the head.
  have rel_of_left : ∀ (u v : List String) (a b : String),
      List.Pairwise (fun x y => coverLexLe x y = true) (u ++ a :: v) →
      b ∈ v → coverLexLe a b = true := by
    intro u
    induction u with
    | nil =>
      intro v a b hp hb
      exact (List.pairwise_cons.mp hp).1 b hb
    | cons x xs ih =>
      intro v a b hp hb
      exact ih v a b (List.pairwise_cons.mp hp).2 hb
  -- Sortedness places the closed member before the open one.
  have horder : ∃ pre mid post, J = pre ++ q :: mid ++ r :: post := by
    obtain ⟨pre, qpost, hJ⟩ := mem_split hq
    have hr' : r ∈ pre ++ q :: qpost := by rw [← hJ]; exact hr
    rcases List.mem_append.mp hr' with hrpre | hrcons
    · obtain ⟨u, v, hpre⟩ := mem_split hrpre
      have hpw := hJsorted.2
      rw [hJ, hpre, List.append_assoc] at hpw
      have hle : coverLexLe r q = true :=
        rel_of_left u (v ++ q :: qpost) r q hpw (by simp)
      exact absurd (coverLexLe_antisymm fuse_le hle) hne
    · rcases List.mem_cons.mp hrcons with hreq | hrpost
      · exact absurd hreq.symm hne
      · obtain ⟨mid, post, hmid⟩ := mem_split hrpost
        exact ⟨pre, mid, post, by rw [hJ, hmid]; simp⟩
  -- The scan fuses the head with any later member that fuses with it.
  have scan_with : ∀ (qs : List String) {q r m : String},
      r ∈ qs → coverFuse q r = some m → coverFuseWith q qs ≠ none := by
    intro qs
    induction qs with
    | nil => intro q r m hr _; simp at hr
    | cons a as ih =>
      intro q r m hr hf
      simp only [coverFuseWith]
      cases hfa : coverFuse q a with
      | some m' => simp
      | none =>
        rcases List.mem_cons.mp hr with hra | hras
        · rw [hra] at hf
          rw [hfa] at hf
          exact absurd hf (by simp)
        · cases hws : coverFuseWith q as with
          | none => exact absurd hws (ih hras hf)
          | some ys => simp
  have one_head : ∀ {q : String} {qs : List String},
      coverFuseWith q qs ≠ none → coverFuseOne (q :: qs) ≠ none := by
    intro q qs h
    simp only [coverFuseOne]
    cases hws : coverFuseWith q qs with
    | some ys => simp
    | none => exact absurd hws h
  have one_cons : ∀ {x : String} {xs : List String},
      coverFuseOne xs ≠ none → coverFuseOne (x :: xs) ≠ none := by
    intro x xs h
    simp only [coverFuseOne]
    cases hf : coverFuseWith x xs with
    | some ys => simp
    | none =>
      cases hfo : coverFuseOne xs with
      | none => exact absurd hfo h
      | some ys => simp
  obtain ⟨pre, mid, post, hJeq⟩ := horder
  have hwith : coverFuseWith q (mid ++ r :: post) ≠ none :=
    scan_with (mid ++ r :: post) (by simp) hfuse
  have hone : coverFuseOne (q :: (mid ++ r :: post)) ≠ none := one_head hwith
  have peel : ∀ (pre : List String) {ys : List String},
      coverFuseOne ys ≠ none → coverFuseOne (pre ++ ys) ≠ none := by
    intro pre
    induction pre with
    | nil => intro ys h; simpa using h
    | cons x xs ih =>
      intro ys h
      exact one_cons (ih h)
  rw [hJeq]
  have hmain : coverFuseOne (pre ++ q :: (mid ++ r :: post)) ≠ none := peel pre hone
  simpa using hmain

example : coverFuseOne ["a.*", "a.*.>"] ≠ none :=
  coverSorted_fuse_detected (J := ["a.*", "a.*.>"]) (q := "a.*") (r := "a.*.>") (m := "a.>")
    ⟨by decide, by decide⟩ (by simp) (by simp) (by decide)

end Nats
