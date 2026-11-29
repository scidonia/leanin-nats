/-
  Sortedness of bounded fusion: each one-step rewrite of a sorted valid
  pairwise-disjoint interest list keeps the list sorted.
-/
import Nats.Subject

namespace Nats

/-- Fusion preserves sortedness on valid disjoint interest lists. -/
theorem coverFuseAll_sorted {xs : List String} (n : Nat)
    (hxs : coverSorted xs)
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true)
    (hdisj : interestsDisjoint xs = true) :
    coverSorted (coverFuseAll n xs) := by
  -- Two members of a sorted list are comparable.
  have pairRel : ∀ {l : List String} {x y : String},
      l.Pairwise (fun a b => coverLexLe a b = true) → x ∈ l → y ∈ l → x ≠ y →
      coverLexLe x y = true ∨ coverLexLe y x = true := by
    intro l
    induction l with
    | nil => intro x y _ hx; exact absurd hx (by simp)
    | cons z zs ih =>
      intro x y hpw hx hy hxy
      obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hpw
      rcases List.mem_cons.mp hx with rfl | hx'
      · rcases List.mem_cons.mp hy with rfl | hy'
        · exact absurd rfl hxy
        · exact Or.inl (hhead y hy')
      · rcases List.mem_cons.mp hy with rfl | hy'
        · exact Or.inr (hhead x hx')
        · exact ih htail hx' hy' hxy

  -- Composition of two comparisons inside one sorted list.
  have order3 : ∀ {l : List String} {a b c : String},
      l.Pairwise (fun x y => coverLexLe x y = true) → l.Nodup →
      a ∈ l → b ∈ l → c ∈ l → a ≠ b → a ≠ c →
      coverLexLe a b = true → coverLexLe b c = true → coverLexLe a c = true := by
    intro l
    induction l with
    | nil => intro a b c _ _ ha; exact absurd ha (by simp)
    | cons z zs ih =>
      intro a b c hpw hnd ha hb hc hab hac rab rbc
      obtain ⟨hhead, htail⟩ := List.pairwise_cons.mp hpw
      obtain ⟨hznot, hndtail⟩ := List.nodup_cons.mp hnd
      by_cases haz : a = z
      · have hcz : c ≠ z := fun h => hac (haz.trans h.symm)
        have hc' : c ∈ zs := by
          rcases List.mem_cons.mp hc with h | h
          · exact absurd h hcz
          · exact h
        rw [haz]
        exact hhead c hc'
      · have ha' : a ∈ zs := by
          rcases List.mem_cons.mp ha with h | h
          · exact absurd h haz
          · exact h
        have hbz : b ≠ z := by
          intro hbz'
          have hza : coverLexLe z a = true := hhead a ha'
          exact haz (coverLexLe_antisymm (hbz' ▸ rab) hza)
        have hb' : b ∈ zs := by
          rcases List.mem_cons.mp hb with h | h
          · exact absurd h hbz
          · exact h
        have hcz : c ≠ z := by
          intro hcz'
          have hzb : coverLexLe z b = true := hhead b hb'
          exact hbz (coverLexLe_antisymm (hcz' ▸ rbc) hzb)
        have hc' : c ∈ zs := by
          rcases List.mem_cons.mp hc with h | h
          · exact absurd h hcz
          · exact h
        exact ih htail hndtail ha' hb' hc' hab hac rab rbc

  -- Membership of a sorted list.
  have memSort : ∀ {l : List String} {x : String}, x ∈ l → x ∈ coverSort l := by
    intro l x hx
    obtain ⟨y, hy, hyx⟩ :=
      (exists_mem_coverSort (xs := l) (P := fun y => y = x)).mpr ⟨x, hx, rfl⟩
    rw [← hyx]
    exact hy

  -- Valid token prefix of a star-terminated list.
  have allSub : ∀ (l : List String), validSubscribeTokens (l ++ ["*"]) = true →
      ∀ t ∈ l, isSubscribeToken t = true := by
    intro l
    induction l with
    | nil => intro _ t ht; simp at ht
    | cons u us ih =>
      intro h t ht
      rcases List.mem_cons.mp ht with rfl | ht'
      · cases us with
        | nil =>
          have h' := h
          simp [validSubscribeTokens] at h'
          exact h'.1
        | cons v vs =>
          have h' := h
          simp only [List.cons_append, validSubscribeTokens, Bool.and_eq_true] at h'
          exact h'.1
      · cases us with
        | nil => exact absurd ht' (by simp)
        | cons v vs =>
          have h' := h
          simp only [List.cons_append, validSubscribeTokens, Bool.and_eq_true] at h'
          exact ih (by simpa [List.cons_append] using h'.2) t ht'

  -- Appending the final `>` to subscribe tokens keeps a valid token list.
  have gtValid : ∀ (l : List String), (∀ t ∈ l, isSubscribeToken t = true) →
      validSubscribeTokens (l ++ [">"]) = true := by
    intro l
    induction l with
    | nil => intro _; decide
    | cons u us ih =>
      intro hl
      have hu : isSubscribeToken u = true := hl u (by simp)
      have hus : ∀ x ∈ us, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      have hval : validSubscribeTokens (us ++ [">"]) = true := ih hus
      cases us with
      | nil => simpa [validSubscribeTokens] using hu
      | cons v vs =>
        have hval' : validSubscribeTokens (v :: (vs ++ [">"])) = true := by
          simpa [List.cons_append] using hval
        simp only [List.cons_append, validSubscribeTokens, hu, hval', Bool.and_eq_true]
        exact ⟨trivial, trivial⟩

  -- A fused interest is valid when the first input is.
  have fuseMSub : ∀ {q r m : String}, isSubscribeSubject q = true →
      coverFuse q r = some m → isSubscribeSubject m = true := by
    intro q r m hq hf
    obtain ⟨c, hqt, _hrt, hmj⟩ := coverFuse_spec hf
    have hstar : validSubscribeTokens (c ++ ["*"]) = true := by
      have hh := hq
      unfold isSubscribeSubject at hh
      rwa [hqt] at hh
    have hgt : validSubscribeTokens (c ++ [">"]) = true := gtValid c (allSub c hstar)
    rw [hmj]
    unfold isSubscribeSubject
    rw [splitTokens_joinTokens_of_valid (c ++ [">"]) hgt]
    exact hgt

  -- One fusion step keeps every interest a valid subscription pattern.
  have fuseOne_valid' : ∀ {xs ys : List String},
      (∀ x ∈ xs, isSubscribeSubject x = true) → coverFuseOne xs = some ys →
      ∀ y ∈ ys, isSubscribeSubject y = true := by
    intro xs ys hvalid h
    obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec h
    have hqSub : isSubscribeSubject q = true := hvalid q (by rw [hxs]; simp)
    have hmSub : isSubscribeSubject m = true := fuseMSub hqSub hfuse
    intro y hy
    rw [hys] at hy
    rcases List.mem_append.mp hy with hpm | htail
    · rcases List.mem_append.mp hpm with hpre | hmid
      · exact hvalid y (by rw [hxs]; exact List.mem_append_left _ (List.mem_append_left _ hpre))
      · exact hvalid y (by
          rw [hxs]
          exact List.mem_append_left _ (List.mem_append_right _ (List.mem_cons_of_mem q hmid)))
    · rcases List.mem_cons.mp htail with hmy | hpost
      · rw [hmy]; exact hmSub
      · exact hvalid y (by rw [hxs]; exact List.mem_append_right _ (List.mem_cons_of_mem r hpost))

  -- One fusion step keeps sortedness.
  have fuseOne_sorted : ∀ {xs ys : List String},
      coverSorted xs → (∀ x ∈ xs, isSubscribeSubject x = true) →
      interestsDisjoint xs = true → coverFuseOne xs = some ys → coverSorted ys := by
    intro xs ys hsorted hvalid hdisj h
    obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec h
    obtain ⟨hnd_xs0, hpw_xs0⟩ := hsorted
    have hnd_xs : ((pre ++ q :: mid) ++ r :: post).Nodup := hxs ▸ hnd_xs0
    have hpw_xs : ((pre ++ q :: mid) ++ r :: post).Pairwise
        (fun a b => coverLexLe a b = true) := hxs ▸ hpw_xs0
    have mem_xs_of_pre : ∀ y, y ∈ pre → y ∈ xs := by
      intro y hy
      rw [hxs]
      exact List.mem_append_left _ (List.mem_append_left _ hy)
    have mem_xs_of_mid : ∀ y, y ∈ mid → y ∈ xs := by
      intro y hy
      rw [hxs]
      exact List.mem_append_left _ (List.mem_append_right _ (List.mem_cons_of_mem q hy))
    have mem_xs_of_post : ∀ y, y ∈ post → y ∈ xs := by
      intro y hy
      rw [hxs]
      exact List.mem_append_right _ (List.mem_cons_of_mem r hy)
    have hqSub : isSubscribeSubject q = true := hvalid q (by rw [hxs]; simp)
    have hrSub : isSubscribeSubject r = true := hvalid r (by rw [hxs]; simp)
    obtain ⟨c, hqt, hrt, hmj⟩ := coverFuse_spec hfuse
    have hqj : q = joinTokens (c ++ ["*"]) := by
      have hh := joinTokens_splitTokens_of_valid (p := q) hqSub
      rw [hqt] at hh
      exact hh.symm
    have hrj : r = joinTokens (c ++ ["*", ">"]) := by
      have hh := joinTokens_splitTokens_of_valid (p := r) hrSub
      rw [hrt] at hh
      exact hh.symm
    have hmSub : isSubscribeSubject m = true := fuseMSub hqSub hfuse
    -- `ys` is valid and hence duplicate-free by the disjointness of the step.
    have ysValid : ∀ y ∈ ys, isSubscribeSubject y = true := fuseOne_valid' hvalid h
    have hdys : interestsDisjoint ys = true := coverFuseOne_disjoint hvalid hdisj h
    have hnd_ys : ys.Nodup := ((interestsDisjoint_iff ys ysValid).mp hdys).1
    have hpair_xs : ∀ left, left ∈ xs → ∀ right, right ∈ xs → left ≠ right →
        ¬ (∃ subject, isPublishSubject subject = true ∧ subjectMatches left subject ∧
          subjectMatches right subject) :=
      ((interestsDisjoint_iff xs hvalid).mp hdisj).2
    -- Decompose the two Nodup facts.
    have hnd_xs_alt : (pre ++ q :: (mid ++ r :: post)).Nodup := by
      have hh := hnd_xs
      rw [List.append_assoc] at hh
      exact hh
    obtain ⟨hnd_pre, hnd_qrest, hdisj_pre_rest⟩ := List.nodup_append.mp hnd_xs_alt
    obtain ⟨hq_not_rest, hnd_midrest⟩ := List.nodup_cons.mp hnd_qrest
    obtain ⟨hnd_mid, hnd_rpost, hdisj_mid_rpost⟩ := List.nodup_append.mp hnd_midrest
    obtain ⟨hr_not_post, _hnd_post_xs⟩ := List.nodup_cons.mp hnd_rpost
    have hq_not_post : q ∉ post := fun hqin =>
      hq_not_rest (List.mem_append_right mid (List.mem_cons_of_mem r hqin))
    have hnd_ys' : ((pre ++ mid) ++ m :: post).Nodup := hys ▸ hnd_ys
    obtain ⟨hnd_premid, hnd_mpost, hdisj_premid_mpost⟩ := List.nodup_append.mp hnd_ys'
    obtain ⟨hm_not_post, _hnd_post_ys⟩ := List.nodup_cons.mp hnd_mpost
    -- Decompose the Pairwise fact of the source list.
    obtain ⟨hpw_preq, hpw_rpost, hcross_preq⟩ := List.pairwise_append.mp hpw_xs
    obtain ⟨hpw_pre, hpw_qmid, hcross_pre⟩ := List.pairwise_append.mp hpw_preq
    obtain ⟨hq_le, hpw_mid⟩ := List.pairwise_cons.mp hpw_qmid
    obtain ⟨hr_le, hpw_post⟩ := List.pairwise_cons.mp hpw_rpost
    have hFuse := coverFuse_le_fused hfuse
    -- The fused interest sits after both fusion inputs.
    have hprem : ∀ a, a ∈ pre ++ mid → coverLexLe a m = true := by
      intro a ha
      rcases List.mem_append.mp ha with hpre | hmid
      · have hq : q ∈ coverSort [a, q, m] := memSort (by simp)
        have ha' : a ∈ coverSort [a, q, m] := memSort (by simp)
        have hm' : m ∈ coverSort [a, q, m] := memSort (by simp)
        have hsort := coverSort_sorted [a, q, m]
        have haq : coverLexLe a q = true := hcross_pre a hpre q (by simp)
        have haqm : a ≠ q := fun he => hdisj_pre_rest a hpre q (by simp) he
        have ham : a ≠ m := hdisj_premid_mpost a (List.mem_append_left mid hpre) m (by simp)
        exact order3 hsort.2 hsort.1 ha' hq hm' haqm ham haq hFuse.1
      · have hr' : r ∈ coverSort [a, r, m] := memSort (by simp)
        have ha' : a ∈ coverSort [a, r, m] := memSort (by simp)
        have hm' : m ∈ coverSort [a, r, m] := memSort (by simp)
        have hsort := coverSort_sorted [a, r, m]
        have har : coverLexLe a r = true :=
          hcross_preq a (List.mem_append_right pre (List.mem_cons_of_mem q hmid)) r (by simp)
        have har' : a ≠ r := fun he =>
          hdisj_mid_rpost a hmid r (by simp) he
        have ham : a ≠ m := hdisj_premid_mpost a (List.mem_append_right pre hmid) m (by simp)
        exact order3 hsort.2 hsort.1 ha' hr' hm' har' ham har hFuse.2
    -- Every post element is at or after the fused interest, by the interval lemma.
    have hmpost : ∀ b, b ∈ post → coverLexLe m b = true := by
      intro b hb
      have hmb_ne : m ≠ b := by
        intro he; subst he; exact hm_not_post hb
      rcases pairRel (coverSort_sorted [m, b]).2 (memSort (by simp)) (memSort (by simp))
        hmb_ne with hmb | hbm
      · exact hmb
      · exfalso
        have hbSub : isSubscribeSubject b = true := hvalid b (mem_xs_of_post b hb)
        have hbr : coverLexLe r b = true := hr_le b hb
        have h1 : coverLexLe (joinTokens (c ++ ["*", ">"])) b = true := by
          rw [← hrj]; exact hbr
        have h2 : coverLexLe b (joinTokens (c ++ [">"])) = true := by
          rw [← hmj]; exact hbm
        have hstar : validSubscribeTokens (c ++ ["*"]) = true := by
          have hh := hqSub
          unfold isSubscribeSubject at hh
          rwa [hqt] at hh
        have hcAll : c.all isSubscribeToken = true := List.all_eq_true.mpr (allSub c hstar)
        obtain ⟨s, hpub, hsb, hsqr⟩ :=
          coverLex_fuse_interval_overlaps (c := c) (s := b) hcAll hbSub h1 h2
        have hb_xs : b ∈ xs := mem_xs_of_post b hb
        have hq_xs : q ∈ xs := by rw [hxs]; exact List.mem_append_left _ (List.mem_append_right _ List.mem_cons_self)
        have hr_xs : r ∈ xs := by rw [hxs]; exact List.mem_append_right _ List.mem_cons_self
        have hq_ne_b : q ≠ b := by intro he; subst he; exact hq_not_post hb
        have hr_ne_b : r ≠ b := by intro he; subst he; exact hr_not_post hb
        rcases hsqr with hsq | hsr
        · exact hpair_xs q hq_xs b hb_xs hq_ne_b ⟨s, hpub, by rw [hqj]; exact hsq, hsb⟩
        · exact hpair_xs r hr_xs b hb_xs hr_ne_b ⟨s, hpub, by rw [hrj]; exact hsr, hsb⟩
    -- Assemble the sortedness of the rewritten list.
    refine ⟨hnd_ys, ?_⟩
    rw [hys]
    refine List.pairwise_append.mpr ⟨?_, ?_, ?_⟩
    · refine List.pairwise_append.mpr ⟨hpw_pre, hpw_mid, ?_⟩
      intro a ha b hb
      exact hcross_pre a ha b (List.mem_cons_of_mem q hb)
    · refine List.pairwise_cons.mpr ⟨?_, hpw_post⟩
      intro b hb
      exact hmpost b hb
    · intro a ha b hb
      rcases List.mem_cons.mp hb with hbm | hbp
      · rw [hbm]
        exact hprem a ha
      · exact hcross_preq a
          (by rcases List.mem_append.mp ha with h | h
              · exact List.mem_append_left (q :: mid) h
              · exact List.mem_append_right pre (List.mem_cons_of_mem q h))
          b (List.mem_cons_of_mem r hbp)

  induction n generalizing xs with
  | zero => simpa [coverFuseAll] using hxs
  | succ n ih =>
    simp only [coverFuseAll]
    split
    · rename_i ys hf
      exact ih (fuseOne_sorted hxs hvalid hdisj hf) (fuseOne_valid' hvalid hf)
        (coverFuseOne_disjoint hvalid hdisj hf)
    · exact hxs

example : coverSorted (coverFuseAll 2 ["a.*", "a.*.>"]) :=
  coverFuseAll_sorted (xs := ["a.*", "a.*.>"]) 2 (⟨by decide, by decide⟩) (by decide) (by decide)

end Nats
