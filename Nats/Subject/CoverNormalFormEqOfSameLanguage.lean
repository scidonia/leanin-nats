/-
  Canonicity of the fusion normal form: two valid pairwise-disjoint interest
  lists with the same publish-subject language have the same normal form.
-/
import Nats.Subject
import Nats.Subject.CoverFuseAllSorted
import Nats.Subject.CoverSortedFuseDetected
import Nats.Subject.InterestContainsPatternOfCover

namespace Nats

/-- Two valid pairwise-disjoint interest lists with the same publish-subject
language have the same normal form. -/
theorem coverNormalForm_eq_of_same_language (left right : List String) (hleftValid : ∀ pattern ∈ left, isSubscribeSubject pattern = true) (hrightValid : ∀ pattern ∈ right, isSubscribeSubject pattern = true) (hleftDisjoint : interestsDisjoint left = true) (hrightDisjoint : interestsDisjoint right = true) (hlanguage : ∀ subject, isPublishSubject subject = true → ((∃ pattern, pattern ∈ left ∧ subjectMatches pattern subject) ↔ (∃ pattern, pattern ∈ right ∧ subjectMatches pattern subject))) : coverNormalForm left = coverNormalForm right := by
  -- Sorting and fusion keep the list valid, disjoint and sorted, and after one
  -- step per member there is no fusable pair left.
  have hFLvalid : ∀ x ∈ coverFuseAll (coverSort left).length (coverSort left),
      isSubscribeSubject x = true :=
    coverFuseAll_valid (coverSort left).length (coverSort left) (coverSort_valid hleftValid)
  have hFRvalid : ∀ x ∈ coverFuseAll (coverSort right).length (coverSort right),
      isSubscribeSubject x = true :=
    coverFuseAll_valid (coverSort right).length (coverSort right) (coverSort_valid hrightValid)
  have hFLdisj :
      interestsDisjoint (coverFuseAll (coverSort left).length (coverSort left)) = true :=
    coverFuseAll_disjoint (coverSort left).length (coverSort_valid hleftValid)
      (coverSort_disjoint hleftDisjoint)
  have hFRdisj :
      interestsDisjoint (coverFuseAll (coverSort right).length (coverSort right)) = true :=
    coverFuseAll_disjoint (coverSort right).length (coverSort_valid hrightValid)
      (coverSort_disjoint hrightDisjoint)
  have hFLsorted : coverSorted (coverFuseAll (coverSort left).length (coverSort left)) :=
    coverFuseAll_sorted (coverSort left).length (coverSort_sorted left)
      (coverSort_valid hleftValid) (coverSort_disjoint hleftDisjoint)
  have hFRsorted : coverSorted (coverFuseAll (coverSort right).length (coverSort right)) :=
    coverFuseAll_sorted (coverSort right).length (coverSort_sorted right)
      (coverSort_valid hrightValid) (coverSort_disjoint hrightDisjoint)
  have hFLnormal :
      coverFuseOne (coverFuseAll (coverSort left).length (coverSort left)) = none :=
    coverFuseAll_normal (coverSort left)
  have hFRnormal :
      coverFuseOne (coverFuseAll (coverSort right).length (coverSort right)) = none :=
    coverFuseAll_normal (coverSort right)
  have hNFvalidL : ∀ p ∈ coverNormalForm left, isSubscribeSubject p = true :=
    coverSort_valid hFLvalid
  have hNFvalidR : ∀ p ∈ coverNormalForm right, isSubscribeSubject p = true :=
    coverSort_valid hFRvalid
  have hNFdisjL : interestsDisjoint (coverNormalForm left) = true :=
    coverSort_disjoint hFLdisj
  have hNFdisjR : interestsDisjoint (coverNormalForm right) = true :=
    coverSort_disjoint hFRdisj
  -- Each normal form matches exactly the subjects its input list matches.
  have hNFL : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ coverNormalForm left ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ left ∧ subjectMatches r subject)) := by
    intro subject hsub
    exact (coverNormalForm_preserves_language left hleftValid subject hsub).symm
  have hNFR : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ coverNormalForm right ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ right ∧ subjectMatches r subject)) := by
    intro subject hsub
    exact (coverNormalForm_preserves_language right hrightValid subject hsub).symm
  -- The sorted fusion list of one side, before the final sort reorders it,
  -- matches exactly that side's input.
  have hfuseR : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ right ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ coverFuseAll (coverSort right).length (coverSort right) ∧
          subjectMatches r subject)) := by
    intro subject hsub
    exact ((coverFuseAll_language (coverSort right).length (coverSort right)
        (coverSort_valid hrightValid) subject hsub).trans
      (exists_mem_coverSort (xs := right) (P := fun x => subjectMatches x subject))).symm
  have hfuseL : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ left ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ coverFuseAll (coverSort left).length (coverSort left) ∧
          subjectMatches r subject)) := by
    intro subject hsub
    exact ((coverFuseAll_language (coverSort left).length (coverSort left)
        (coverSort_valid hleftValid) subject hsub).trans
      (exists_mem_coverSort (xs := left) (P := fun x => subjectMatches x subject))).symm
  have hsameLR : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ coverNormalForm left ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ coverFuseAll (coverSort right).length (coverSort right) ∧
          subjectMatches r subject)) := by
    intro subject hsub
    exact (hNFL subject hsub).trans ((hlanguage subject hsub).trans (hfuseR subject hsub))
  have hsameRL : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ coverNormalForm right ∧ subjectMatches r subject) ↔
        (∃ r, r ∈ coverFuseAll (coverSort left).length (coverSort left) ∧
          subjectMatches r subject)) := by
    intro subject hsub
    exact (hNFR subject hsub).trans ((hlanguage subject hsub).symm.trans (hfuseL subject hsub))
  -- Containment: a normal-form member is matched only where some member of the
  -- other side's sorted disjoint fusion-normal list matches.
  have hcontL : ∀ p ∈ coverNormalForm left,
      ∃ q, q ∈ coverFuseAll (coverSort right).length (coverSort right) ∧
        ∀ subject, isPublishSubject subject = true →
          (subjectMatches p subject → subjectMatches q subject) := by
    intro p hp
    exact interest_contains_pattern_of_cover (p := p)
      (I := coverNormalForm left)
      (J := coverFuseAll (coverSort right).length (coverSort right))
      hp hNFvalidL hFRvalid hNFdisjL hFRdisj hFRsorted hFRnormal hsameLR
  have hcontR : ∀ p ∈ coverNormalForm right,
      ∃ q, q ∈ coverFuseAll (coverSort left).length (coverSort left) ∧
        ∀ subject, isPublishSubject subject = true →
          (subjectMatches p subject → subjectMatches q subject) := by
    intro p hp
    exact interest_contains_pattern_of_cover (p := p)
      (I := coverNormalForm right)
      (J := coverFuseAll (coverSort left).length (coverSort left))
      hp hNFvalidR hFLvalid hNFdisjR hFLdisj hFLsorted hFLnormal hsameRL
  -- Read a member of one normal form through the other's fusion list and back.
  -- Distinct members of a normal form have disjoint languages, yet the chain
  -- would put one subject in both, so the member is unchanged.
  have hsubLR : ∀ p, p ∈ coverNormalForm left → p ∈ coverNormalForm right := by
    intro p hp
    obtain ⟨q, hq, hpq⟩ := hcontL p hp
    have hqNF : q ∈ coverNormalForm right := mem_coverSort.mpr hq
    obtain ⟨q', hq', hqq'⟩ := hcontR q hqNF
    have hq'NF : q' ∈ coverNormalForm left := mem_coverSort.mpr hq'
    have hpq' : p = q' := by
      apply Classical.byContradiction
      intro hne
      obtain ⟨-, hpair⟩ :=
        (interestsDisjoint_iff (coverNormalForm left) hNFvalidL).mp hNFdisjL
      obtain ⟨s, hpub, hms⟩ := subscribe_subject_exists (hNFvalidL p hp)
      exact hpair p hp q' hq'NF hne ⟨s, hpub, hms, hqq' s hpub (hpq s hpub hms)⟩
    have hlangs : ∀ subject, isPublishSubject subject = true →
        (subjectMatches p subject ↔ subjectMatches q subject) := by
      intro subject hsub
      constructor
      · intro h
        exact hpq subject hsub h
      · intro h
        exact hpq'.symm ▸ hqq' subject hsub h
    have hpqeq : p = q :=
      language_injective (p := p) (q := q) (hNFvalidL p hp) (hFRvalid q hq) hlangs
    rw [hpqeq]
    exact hqNF
  have hsubRL : ∀ p, p ∈ coverNormalForm right → p ∈ coverNormalForm left := by
    intro p hp
    obtain ⟨q, hq, hpq⟩ := hcontR p hp
    have hqNF : q ∈ coverNormalForm left := mem_coverSort.mpr hq
    obtain ⟨q', hq', hqq'⟩ := hcontL q hqNF
    have hq'NF : q' ∈ coverNormalForm right := mem_coverSort.mpr hq'
    have hpq' : p = q' := by
      apply Classical.byContradiction
      intro hne
      obtain ⟨-, hpair⟩ :=
        (interestsDisjoint_iff (coverNormalForm right) hNFvalidR).mp hNFdisjR
      obtain ⟨s, hpub, hms⟩ := subscribe_subject_exists (hNFvalidR p hp)
      exact hpair p hp q' hq'NF hne ⟨s, hpub, hms, hqq' s hpub (hpq s hpub hms)⟩
    have hlangs : ∀ subject, isPublishSubject subject = true →
        (subjectMatches p subject ↔ subjectMatches q subject) := by
      intro subject hsub
      constructor
      · intro h
        exact hpq subject hsub h
      · intro h
        exact hpq'.symm ▸ hqq' subject hsub h
    have hpqeq : p = q :=
      language_injective (p := p) (q := q) (hNFvalidR p hp) (hFLvalid q hq) hlangs
    rw [hpqeq]
    exact hqNF
  -- Equal membership in two sorted lists forces equality, and each normal form
  -- is already sorted.
  have hmem : ∀ p, p ∈ coverNormalForm left ↔ p ∈ coverNormalForm right :=
    fun p => ⟨hsubLR p, hsubRL p⟩
  have hidemL : coverSort (coverNormalForm left) = coverNormalForm left := by
    show coverSort (coverSort (coverFuseAll (coverSort left).length (coverSort left))) =
      coverSort (coverFuseAll (coverSort left).length (coverSort left))
    exact coverSort_idempotent _
  have hidemR : coverSort (coverNormalForm right) = coverNormalForm right := by
    show coverSort (coverSort (coverFuseAll (coverSort right).length (coverSort right))) =
      coverSort (coverFuseAll (coverSort right).length (coverSort right))
    exact coverSort_idempotent _
  rw [← hidemL, ← hidemR]
  exact coverSort_eq_of_mem_iff hmem

/-- Both orderings of the `a.>` refinement split are valid subscription-pattern
lists. -/
example : ∀ pattern ∈ ["a.*", "a.*.>"], isSubscribeSubject pattern = true := by
  decide

example : ∀ pattern ∈ ["a.*.>", "a.*"], isSubscribeSubject pattern = true := by
  decide

/-- Both orderings of the `a.>` refinement split are pairwise disjoint. -/
example : interestsDisjoint ["a.*", "a.*.>"] = true := by
  decide

example : interestsDisjoint ["a.*.>", "a.*"] = true := by
  decide

/-- The two orderings of the `a.>` refinement split have the same normal form;
the language equivalence is the exchange of the two list members. -/
example : coverNormalForm ["a.*", "a.*.>"] = coverNormalForm ["a.*.>", "a.*"] :=
  coverNormalForm_eq_of_same_language ["a.*", "a.*.>"] ["a.*.>", "a.*"]
    (by decide) (by decide) (by decide) (by decide)
    (by
      intro subject _hp
      simp only [List.mem_cons, List.not_mem_nil, or_false]
      constructor
      · rintro ⟨p, (hp | hp), hP⟩
        · exact ⟨p, Or.inr hp, hP⟩
        · exact ⟨p, Or.inl hp, hP⟩
      · rintro ⟨p, (hp | hp), hP⟩
        · exact ⟨p, Or.inr hp, hP⟩
        · exact ⟨p, Or.inl hp, hP⟩)

end Nats
