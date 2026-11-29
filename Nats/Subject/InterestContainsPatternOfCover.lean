/-
  Pattern containment between two equal-language sorted fusion-normal
  disjoint covers: each source interest lies inside one target interest.
-/
import Nats.Subject
import Nats.Subject.CoverFuseAllSorted
import Nats.Subject.CoverSortedFuseDetected

namespace Nats

/-! ## Matching and containment helpers -/

/-- The token test the matcher applies to two tokens: compatible when either is
the wildcard or they are equal. -/
private def compatible (a b : String) : Bool := a == "*" || b == "*" || a == b

/-- The token-wise implication, arithmetically: the target is a wildcard or the
two tokens are the same non-wildcard. -/
private theorem tokenImplies_true_iff {a b : String} :
    tokenImplies a b = true ↔ b = "*" ∨ (a ≠ "*" ∧ a = b) := by
  unfold tokenImplies
  by_cases hb : b = "*"
  · simp [hb]
  · have hb' : (b == "*") = false := by simp [hb]
    simp [hb', hb, beq_iff_eq, bne_iff_ne]

/-- `tokenImplies` is reflexive. -/
private theorem tokenImplies_self (t : String) : tokenImplies t t = true := by
  rw [tokenImplies_true_iff]
  by_cases h : t = "*"
  · exact Or.inl h
  · exact Or.inr ⟨h, rfl⟩

/-- `tokenImplies` is transitive. -/
private theorem tokenImplies_trans {a b c : String}
    (hab : tokenImplies a b = true) (hbc : tokenImplies b c = true) :
    tokenImplies a c = true := by
  rw [tokenImplies_true_iff] at hab hbc ⊢
  rcases hbc with hc | ⟨hbne, hbc'⟩
  · exact Or.inl hc
  · rcases hab with hb | ⟨hane, heq⟩
    · exact absurd hb hbne
    · exact Or.inr ⟨hane, heq.trans hbc'⟩

/-- A token implied by another is compatible with it, in the zip orientation. -/
private theorem compatible_of_tokenImplies {a b : String}
    (h : tokenImplies a b = true) : compatible b a = true := by
  rw [tokenImplies_true_iff] at h
  unfold compatible
  rcases h with hb | ⟨hane, heq⟩
  · subst hb; simp
  · subst heq; simp

/-- A token accepted by a pattern token and implied by that token's target passes
to the target. -/
private theorem tokenAccepts_of_implies {a b s : String}
    (himp : tokenImplies a b = true) (ha : tokenAccepts a s = true) :
    tokenAccepts b s = true := by
  rw [tokenImplies_true_iff] at himp
  unfold tokenAccepts at ha ⊢
  rcases himp with hb | ⟨hane, heq⟩
  · subst hb; simp
  · subst heq
    rcases Bool.or_eq_true .. |>.mp ha with h1 | h2
    · exact absurd (beq_iff_eq.mp h1) hane
    · simp [h2]

/-- A subscribe token is not `>`. -/
private theorem subscribe_token_ne_gt {t : String} (h : isSubscribeToken t = true) : t ≠ ">" := by
  rcases isToken_or_star_of_isSubscribeToken h with h' | h'
  · exact isToken_ne_gt h'
  · subst h'
    exact by decide

/-- The wildcard token list consists of subscribe tokens. -/
private theorem star_all_subscribe (j : Nat) :
    (List.replicate j "*").all isSubscribeToken = true := by
  induction j with
  | zero => rfl
  | succ n ih =>
    rw [List.replicate_succ, List.all_cons, Bool.and_eq_true]
    exact ⟨by decide, ih⟩

/-- A list of subscribe tokens is a valid subscription-token list. -/
private theorem validSubscribeTokens_of_all_subscribe {l : List String}
    (hne : l ≠ []) (h : l.all isSubscribeToken = true) :
    validSubscribeTokens l = true := by
  induction l with
  | nil => exact absurd rfl hne
  | cons a as ih =>
    cases as with
    | nil =>
      have ha : isSubscribeToken a = true := List.all_eq_true.mp h a (List.mem_cons_self ..)
      show (isSubscribeToken a || (a == ">")) = true
      rw [Bool.or_eq_true]
      exact Or.inl ha
    | cons b bs =>
      have ha : isSubscribeToken a = true := List.all_eq_true.mp h a (List.mem_cons_self ..)
      have htail : (b :: bs).all isSubscribeToken = true :=
        List.all_eq_true.mpr (fun t ht => List.all_eq_true.mp h t (List.mem_cons_of_mem a ht))
      have hrec := ih (by simp) htail
      show (isSubscribeToken a && validSubscribeTokens (b :: bs)) = true
      rw [Bool.and_eq_true]
      exact ⟨ha, hrec⟩

/-- Appending `*` and `>` to a subscribe-token list is valid. -/
private theorem valid_append_star_gt {c : List String}
    (hc : c.all isSubscribeToken = true) :
    validSubscribeTokens (c ++ ["*", ">"]) = true := by
  induction c with
  | nil => decide
  | cons a as ih =>
    have ha : isSubscribeToken a = true := List.all_eq_true.mp hc a (List.mem_cons_self ..)
    have htail : as.all isSubscribeToken = true :=
      List.all_eq_true.mpr (fun t ht => List.all_eq_true.mp hc t (List.mem_cons_of_mem a ht))
    rw [List.cons_append]
    cases as with
    | nil =>
      show (isSubscribeToken a && validSubscribeTokens ["*", ">"]) = true
      rw [Bool.and_eq_true]; exact ⟨ha, by decide⟩
    | cons b bs =>
      show (isSubscribeToken a && validSubscribeTokens ((b :: bs) ++ ["*", ">"])) = true
      rw [Bool.and_eq_true]; exact ⟨ha, ih htail⟩

/-- `coverOpen p = false` says the token list does not end in `>`. -/
private theorem coverOpen_false_iff {p : String} :
    coverOpen p = false ↔ ¬ ∃ rest, (splitTokens p).reverse = ">" :: rest := by
  unfold coverOpen
  cases h : (splitTokens p).reverse with
  | nil => simp
  | cons a as =>
    by_cases ha : a = ">"
    · subst ha; simp
    · simp [ha]

/-- Joining a token list with a final `*` is closed. -/
private theorem coverOpen_joinTokens_star {c : List String}
    (hc : c.all isSubscribeToken = true) :
    coverOpen (joinTokens (c ++ ["*"])) = false := by
  have hall : (c ++ ["*"]).all isSubscribeToken = true := by
    rw [List.all_append, Bool.and_eq_true]; exact ⟨hc, by decide⟩
  have hv : validSubscribeTokens (c ++ ["*"]) = true :=
    validSubscribeTokens_of_all_subscribe (by simp) hall
  have hsplit := splitTokens_joinTokens_of_valid (c ++ ["*"]) hv
  apply coverOpen_false_iff.mpr
  rintro ⟨rest, hrest⟩
  rw [hsplit] at hrest
  have hrev : (c ++ ["*"]).reverse = "*" :: c.reverse := by simp
  rw [hrev] at hrest
  have hhead : ("*" : String) = ">" := by injection hrest
  exact absurd hhead (by decide)

/-- The closed-layer cell at a base token list and a positive depth. -/
private def padCell (base : List String) (j : Nat) : String :=
  joinTokens (base ++ List.replicate j "*")

/-- The token list of `padCell` consists of subscribe tokens. -/
private theorem padCell_all_subscribe {base : List String} {j : Nat}
    (hb : base.all isSubscribeToken = true) :
    (base ++ List.replicate j "*").all isSubscribeToken = true := by
  rw [List.all_append, Bool.and_eq_true]
  exact ⟨hb, star_all_subscribe j⟩

/-- `padCell` at a positive depth is a valid subscription-token list. -/
private theorem padCell_valid {base : List String} {j : Nat}
    (hb : base.all isSubscribeToken = true) (hj : 1 ≤ j) :
    validSubscribeTokens (base ++ List.replicate j "*") = true := by
  have hall := padCell_all_subscribe (j := j) hb
  have hlen : (base ++ List.replicate j "*").length = base.length + j := by simp
  have hne : base ++ List.replicate j "*" ≠ [] := by
    intro h
    rw [h] at hlen
    simp at hlen
    omega
  exact validSubscribeTokens_of_all_subscribe hne hall

/-- `padCell` at a positive depth is a subscribe subject. -/
private theorem padCell_sub {base : List String} {j : Nat}
    (hb : base.all isSubscribeToken = true) (hj : 1 ≤ j) :
    isSubscribeSubject (padCell base j) = true := by
  unfold isSubscribeSubject
  rw [show padCell base j = joinTokens (base ++ List.replicate j "*") from rfl,
    splitTokens_joinTokens_of_valid _ (padCell_valid hb hj)]
  exact padCell_valid hb hj

/-- The token list of a positive-depth `padCell`. -/
private theorem padCell_split {base : List String} {j : Nat}
    (hb : base.all isSubscribeToken = true) (hj : 1 ≤ j) :
    splitTokens (padCell base j) = base ++ List.replicate j "*" :=
  splitTokens_joinTokens_of_valid _ (padCell_valid hb hj)

/-- A positive-depth `padCell` is closed. -/
private theorem padCell_closed {base : List String} {j : Nat}
    (hb : base.all isSubscribeToken = true) (hj : 1 ≤ j) :
    coverOpen (padCell base j) = false := by
  obtain ⟨k, rfl⟩ : ∃ k, j = k + 1 := ⟨j - 1, by omega⟩
  have hc : (base ++ List.replicate k "*").all isSubscribeToken = true := by
    rw [List.all_append, Bool.and_eq_true]; exact ⟨hb, star_all_subscribe k⟩
  have hdecomp : base ++ List.replicate (k + 1) "*" =
      (base ++ List.replicate k "*") ++ ["*"] := by
    rw [List.replicate_succ', List.append_assoc]
  rw [padCell, hdecomp]
  exact coverOpen_joinTokens_star hc

/-- An open interest's prefix is a strict prefix of the cells it is checked at. -/
private theorem cellInLanguage_open_parts {cell : List String} {q : String}
    (hopen : coverOpen q = true) (h : cellInLanguage cell q = true) :
    (coverPrefix q).length < cell.length ∧
      ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1) = true := by
  have hdef : cellInLanguage cell q =
      (decide ((coverPrefix q).length < cell.length) &&
        ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) := by
    unfold cellInLanguage
    simp only [hopen]
    simp
  rw [hdef] at h
  rw [Bool.and_eq_true] at h
  exact ⟨of_decide_eq_true h.1, h.2⟩

/-- A closed interest has the cell's length and implies its tokens pointwise. -/
private theorem cellInLanguage_closed_parts {cell : List String} {q : String}
    (hclosed : coverOpen q = false) (h : cellInLanguage cell q = true) :
    (splitTokens q).length = cell.length ∧
      ((splitTokens q).zip cell).all (fun pair => tokenImplies pair.2 pair.1) = true := by
  have hcp := coverPrefix_eq_of_closed hclosed
  have hdef : cellInLanguage cell q =
      (decide (cell.length = (splitTokens q).length) &&
        ((splitTokens q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) := by
    unfold cellInLanguage
    simp only [hclosed, hcp]
    simp
  rw [hdef] at h
  rw [Bool.and_eq_true] at h
  exact ⟨(of_decide_eq_true h.1).symm, h.2⟩

/-- A pointwise test lifts to the all-over-zip test, reversed pairs. -/
private theorem zip_all_rev {l m : List String} {f : String → String → Bool}
    (h : ∀ i (hl : i < l.length) (hm : i < m.length), f (m[i]) (l[i]) = true) :
    (l.zip m).all (fun pair => f pair.2 pair.1) = true := by
  rw [List.all_eq_true]
  intro pr hpr
  obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpr
  rw [← heq, List.getElem_zip]
  have hl : i < l.length := by
    have h0 : i < (l.zip m).length := hi
    rw [List.length_zip] at h0
    exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
  have hm : i < m.length := by
    have h0 : i < (l.zip m).length := hi
    rw [List.length_zip] at h0
    exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
  exact h i hl hm

/-- The padded prefix cell of an open pattern lies in that pattern's language. -/
private theorem cellInLanguage_self_pad {q : String} (hopen : coverOpen q = true)
    {k : Nat} (hk : 1 ≤ k) :
    cellInLanguage (coverPrefix q ++ List.replicate k "*") q = true := by
  have hdef : cellInLanguage (coverPrefix q ++ List.replicate k "*") q =
      (decide ((coverPrefix q).length < (coverPrefix q ++ List.replicate k "*").length) &&
        ((coverPrefix q).zip (coverPrefix q ++ List.replicate k "*")).all
          (fun pair => tokenImplies pair.2 pair.1)) := by
    unfold cellInLanguage
    simp only [hopen]
    simp
  rw [hdef, Bool.and_eq_true]
  refine ⟨decide_eq_true (by simp only [List.length_append, List.length_replicate]; omega), ?_⟩
  apply zip_all_rev
  intro i hi hi'
  rw [List.getElem_append_left hi]
  exact tokenImplies_self _

/-- Semantic containment of a closed cell in an interest gives the cell Boolean. -/
private theorem cellInLanguage_of_subset {cell : List String} {q : String}
    (hcellValid : validSubscribeTokens cell = true)
    (hclosed : coverOpen (joinTokens cell) = false)
    (hq : isSubscribeSubject q = true)
    (hsub : ∀ subject, isPublishSubject subject = true →
        subjectMatches (joinTokens cell) subject → subjectMatches q subject) :
    cellInLanguage cell q = true := by
  have hsplit := splitTokens_joinTokens_of_valid cell hcellValid
  have hpat : isSubscribeSubject (joinTokens cell) = true := by
    unfold isSubscribeSubject
    rw [hsplit]
    exact hcellValid
  have hpc : patternCovered (joinTokens cell) [q] = true :=
    (patternCovered_iff (joinTokens cell) [q] hpat (by
      intro i hi
      simp only [List.mem_singleton] at hi
      rw [hi]
      exact hq)).mpr (fun subject hpub hsm => ⟨q, by simp, hsub subject hpub hsm⟩)
  unfold patternCovered at hpc
  simp only [hclosed] at hpc
  have hany : ([q].any (fun i => cellInLanguage (splitTokens (joinTokens cell)) i)) = true := hpc
  rw [hsplit] at hany
  simpa using hany

/-- A cell contained in an open pattern lies inside that pattern's language. -/
private theorem cell_in_open_of_cellInLanguage {p : String} {cell : List String}
    (hp : isSubscribeSubject p = true) (hopen : coverOpen p = true)
    (hcellNe : cell ≠ [])
    (hcellSub : cell.all isSubscribeToken = true)
    (h : cellInLanguage cell p = true) :
    ∀ subject, isPublishSubject subject = true →
      subjectMatches (joinTokens cell) subject → subjectMatches p subject := by
  have hsplitP := splitTokens_eq_coverPrefix_append_gt_of_open hopen
  have hgtValid : validSubscribeTokens (coverPrefix p ++ [">"]) = true := by
    rw [← hsplitP]; exact hp
  obtain ⟨hlt, hzip⟩ := cellInLanguage_open_parts hopen h
  have hcellValid := validSubscribeTokens_of_all_subscribe hcellNe hcellSub
  have hcellNoGt : cell.all (fun t => t != ">") = true :=
    List.all_eq_true.mpr (fun t ht => by
      have hs := List.all_eq_true.mp hcellSub t ht
      exact bne_iff_ne.mpr (subscribe_token_ne_gt hs))
  have hppNoGt : (coverPrefix p).all (fun t => t != ">") = true :=
    List.all_eq_true.mpr (fun t ht => bne_iff_ne.mpr
      (subscribe_token_ne_gt (coverPrefix_tokens_subscribe hp t ht)))
  intro subject hpub hsm
  unfold subjectMatches at hsm ⊢
  obtain ⟨-, -, hmatch⟩ := hsm
  rw [splitTokens_joinTokens_of_valid cell hcellValid] at hmatch
  obtain ⟨hlen, hzipCS⟩ := (matchSubjectTokens_closed_zip hcellNoGt).mp hmatch
  have hltS : (coverPrefix p).length < (splitTokens subject).length := by
    rw [hlen]; exact hlt
  have hzipPS : ((coverPrefix p).zip (splitTokens subject)).all
      (fun pair => tokenAccepts pair.1 pair.2) = true := by
    apply zip_all_of_getElem
    intro i hi hi'
    have hiCell : i < cell.length := Nat.lt_trans hi hlt
    have hacc : tokenAccepts (cell[i]) ((splitTokens subject)[i]) = true :=
      zip_all_getElem hzipCS hiCell hi'
    have himp : tokenImplies (cell[i]) ((coverPrefix p)[i]) = true :=
      zip_all_getElem (l := coverPrefix p) (m := cell) (f := fun a b => tokenImplies b a) hzip hi hiCell
    exact tokenAccepts_of_implies himp hacc
  refine ⟨hp, hpub, ?_⟩
  rw [hsplitP]
  exact (matchSubjectTokens_open_zip hppNoGt hgtValid).mpr ⟨hltS, hzipPS⟩

/-- An open interest with a shorter, pointwise-implied prefix contains the
language of another open interest. -/
private theorem open_contains_of_prefix_le {p q : String}
    (hp : isSubscribeSubject p = true) (hq : isSubscribeSubject q = true)
    (hopenP : coverOpen p = true) (hopenQ : coverOpen q = true)
    (hle : (coverPrefix q).length ≤ (coverPrefix p).length)
    (himp : ∀ i (hi : i < (coverPrefix q).length) (hi' : i < (coverPrefix p).length),
        tokenImplies ((coverPrefix p)[i]) ((coverPrefix q)[i]) = true) :
    ∀ subject, isPublishSubject subject = true →
      subjectMatches p subject → subjectMatches q subject := by
  have hsplitP := splitTokens_eq_coverPrefix_append_gt_of_open hopenP
  have hsplitQ := splitTokens_eq_coverPrefix_append_gt_of_open hopenQ
  have hgtP : validSubscribeTokens (coverPrefix p ++ [">"]) = true := by rw [← hsplitP]; exact hp
  have hgtQ : validSubscribeTokens (coverPrefix q ++ [">"]) = true := by rw [← hsplitQ]; exact hq
  have noGt : ∀ {r : String}, isSubscribeSubject r = true →
      (coverPrefix r).all (fun t => t != ">") = true := by
    intro r hr
    exact List.all_eq_true.mpr (fun t ht => bne_iff_ne.mpr
      (subscribe_token_ne_gt (coverPrefix_tokens_subscribe hr t ht)))
  intro subject hpub hsm
  unfold subjectMatches at hsm ⊢
  obtain ⟨-, -, hmatch⟩ := hsm
  rw [hsplitP] at hmatch
  obtain ⟨hlt, hzip⟩ := (matchSubjectTokens_open_zip (noGt hp) hgtP).mp hmatch
  have hltQ : (coverPrefix q).length < (splitTokens subject).length :=
    Nat.lt_of_le_of_lt hle hlt
  have hzipQ : ((coverPrefix q).zip (splitTokens subject)).all
      (fun pair => tokenAccepts pair.1 pair.2) = true := by
    apply zip_all_of_getElem
    intro i hi hi'
    have hiP : i < (coverPrefix p).length := Nat.lt_of_lt_of_le hi hle
    exact tokenAccepts_of_implies (himp i hi hiP) (zip_all_getElem hzip hiP hi')
  refine ⟨hq, hpub, ?_⟩
  rw [hsplitQ]
  exact (matchSubjectTokens_open_zip (noGt hq) hgtQ).mpr ⟨hltQ, hzipQ⟩

/-- A closed pattern whose language is covered by a valid interest list has a
member containing it. -/
private theorem closed_cover_member {p : String} {J : List String}
    (hp : isSubscribeSubject p = true) (hclosed : coverOpen p = false)
    (hJvalid : ∀ q ∈ J, isSubscribeSubject q = true)
    (hcov : ∀ subject, isPublishSubject subject = true →
        subjectMatches p subject → ∃ q, q ∈ J ∧ subjectMatches q subject) :
    ∃ q, q ∈ J ∧ ∀ subject, isPublishSubject subject = true →
      (subjectMatches p subject → subjectMatches q subject) := by
  have hpc : patternCovered p J = true :=
    (patternCovered_iff p J hp hJvalid).mpr hcov
  unfold patternCovered at hpc
  simp only [hclosed] at hpc
  have hany : (J.any (fun q => cellInLanguage (splitTokens p) q)) = true := hpc
  obtain ⟨q, hqJ, hqcell⟩ := List.any_eq_true.mp hany
  have hpcq : patternCovered p [q] = true := by
    unfold patternCovered
    simp only [hclosed]
    have hanyq : ([q].any (fun i => cellInLanguage (splitTokens p) i)) = true := by
      simpa using hqcell
    exact hanyq
  refine ⟨q, hqJ, ?_⟩
  intro subject hpub hsm
  obtain ⟨interest, hinter, hmat⟩ :=
    (patternCovered_iff p [q] hp (by
      intro i hi
      simp only [List.mem_singleton] at hi
      rw [hi]
      exact hJvalid q hqJ)).mp hpcq subject hpub hsm
  simp only [List.mem_singleton] at hinter
  rw [← hinter]
  exact hmat

/-- Extract the pointwise token implication from a cell containment fact. -/
private theorem cell_token_get {l m : List String} {f : String → String → Bool}
    (h : (l.zip m).all (fun pair => f pair.2 pair.1) = true)
    {i : Nat} (hl : i < l.length) (hm : i < m.length) :
    f (m.get ⟨i, hm⟩) (l.get ⟨i, hl⟩) = true :=
  zip_all_getElem (l := l) (m := m) (f := fun a b => f b a) h hl hm

/-- A cell token implies the open interest's prefix token. -/
private theorem cellInLanguage_open_token {cell : List String} {q : String}
    (hopen : coverOpen q = true) (h : cellInLanguage cell q = true)
    {i : Nat} (hi : i < (coverPrefix q).length) (hi' : i < cell.length) :
    tokenImplies (cell.get ⟨i, hi'⟩) ((coverPrefix q).get ⟨i, hi⟩) = true := by
  have hdef : cellInLanguage cell q =
      (decide ((coverPrefix q).length < cell.length) &&
        ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) := by
    unfold cellInLanguage
    simp only [hopen]
    simp
  rw [hdef, Bool.and_eq_true] at h
  exact cell_token_get (l := coverPrefix q) (m := cell) (f := fun a b => tokenImplies a b)
    h.2 hi hi'

/-- A cell token implies the closed interest's token. -/
private theorem cellInLanguage_closed_token {cell : List String} {q : String}
    (hclosed : coverOpen q = false) (h : cellInLanguage cell q = true)
    {i : Nat} (hi : i < (splitTokens q).length) (hi' : i < cell.length) :
    tokenImplies (cell.get ⟨i, hi'⟩) ((splitTokens q).get ⟨i, hi⟩) = true := by
  have hcp := coverPrefix_eq_of_closed hclosed
  have hdef : cellInLanguage cell q =
      (decide (cell.length = (splitTokens q).length) &&
        ((splitTokens q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) := by
    unfold cellInLanguage
    simp only [hclosed, hcp]
    simp
  rw [hdef, Bool.and_eq_true] at h
  exact cell_token_get (l := splitTokens q) (m := cell) (f := fun a b => tokenImplies a b)
    h.2 hi hi'

/-- A cell token at a base position agrees with the base token. -/
private theorem cell_base_get {base : List String} {j : Nat} {i : Nat}
    (hi : i < base.length)
    (hiD : i < (base ++ List.replicate j "*").length) :
    (base ++ List.replicate j "*").get ⟨i, hiD⟩ = base.get ⟨i, hi⟩ :=
  List.getElem_append_left hi

/-- A cell token beyond the base is `*`. -/
private theorem cell_tail_get {base : List String} {j : Nat} {i : Nat}
    (hi : base.length ≤ i)
    (hiD : i < (base ++ List.replicate j "*").length) :
    (base ++ List.replicate j "*").get ⟨i, hiD⟩ = "*" := by
  have hbnd : i - base.length < j := by
    simp only [List.length_append, List.length_replicate] at hiD
    omega
  rw [List.get_eq_getElem, List.getElem_append_right hi]
  exact List.getElem_replicate (by simpa using hbnd)

/-- The containment goal for a source pattern and a target list. -/
private def containsMember (J : List String) (p : String) : Prop :=
  ∃ q, q ∈ J ∧ ∀ subject, isPublishSubject subject = true →
    (subjectMatches p subject → subjectMatches q subject)

/-- Front compatibility suffices for two patterns to share a subject. -/
private theorem pattern_intersect_of_front {p s : String} {ts : List String}
    (hopenP : coverOpen p = true)
    (hts : coverPrefix s = ts)
    (hfront : ∀ i (hi : i < (coverPrefix p).length) (hi' : i < ts.length),
      compatible (ts.get ⟨i, hi'⟩) ((coverPrefix p).get ⟨i, hi⟩) = true)
    (hlong : coverOpen s = true ∨ (coverPrefix p).length < (splitTokens s).length) :
    patternLanguagesIntersect s p = true := by
  have hdef : patternLanguagesIntersect s p =
      ((if coverOpen s then
          (if coverOpen p then true else decide ((coverPrefix s).length < (splitTokens p).length))
        else
          (if coverOpen p then decide ((coverPrefix p).length < (splitTokens s).length)
            else decide ((splitTokens s).length = (splitTokens p).length))) &&
        ((coverPrefix s).zip (coverPrefix p)).all
          (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2)) := by
    unfold patternLanguagesIntersect
    dsimp only
  rw [hdef, hts, Bool.and_eq_true]
  refine ⟨?_, ?_⟩
  · rw [hopenP]
    cases hs : coverOpen s with
    | true => simp only [ite_true]
    | false =>
      have hlt := hlong.resolve_left (by simpa using hs)
      simp only [Bool.false_eq_true]
      exact decide_eq_true hlt
  · exact zip_all_of_getElem (l := ts) (m := coverPrefix p)
      (f := fun a b => a == "*" || b == "*" || a == b)
      (by intro i hi hi'; exact hfront i hi' hi)

/-- A member of a disjoint interest list that shares a subject with another
member is that other member. -/
private theorem eq_of_intersect_member {I : List String} {s p : String}
    (hIvalid : ∀ r ∈ I, isSubscribeSubject r = true)
    (hIdisjoint : interestsDisjoint I = true)
    (hs : s ∈ I) (hp : p ∈ I)
    (hinter : patternLanguagesIntersect s p = true) : s = p := by
  obtain ⟨-, hpair⟩ := (interestsDisjoint_iff I hIvalid).mp hIdisjoint
  by_cases heq : s = p
  · exact heq
  · exfalso
    obtain ⟨subject, hpub, hms, hmp⟩ :=
      (patternLanguagesIntersect_iff s p (hIvalid s hs) (hIvalid p hp)).mp hinter
    exact hpair s hs p hp heq ⟨subject, hpub, hms, hmp⟩

/-- Fusing the closed layer `c.*` with the open layer `c.*.>` gives `c.>`. -/
private theorem coverFuse_star_gt {c : List String}
    (hc : c.all isSubscribeToken = true) :
    coverFuse (joinTokens (c ++ ["*"])) (joinTokens (c ++ ["*", ">"])) =
      some (joinTokens (c ++ [">"])) := by
  have hstar : (c ++ ["*"]).all isSubscribeToken = true := by
    rw [List.all_append, Bool.and_eq_true]; exact ⟨hc, by decide⟩
  have hv1 : validSubscribeTokens (c ++ ["*"]) = true :=
    validSubscribeTokens_of_all_subscribe (by simp) hstar
  have hv2 : validSubscribeTokens (c ++ ["*", ">"]) = true := valid_append_star_gt hc
  have hsplit1 := splitTokens_joinTokens_of_valid (c ++ ["*"]) hv1
  have hsplit2 := splitTokens_joinTokens_of_valid (c ++ ["*", ">"]) hv2
  unfold coverFuse
  rw [hsplit1, hsplit2]
  have hrev1 : (c ++ ["*"]).reverse = "*" :: c.reverse := by simp
  have hrev2 : (c ++ ["*", ">"]).reverse = ">" :: "*" :: c.reverse := by simp
  rw [hrev1, hrev2]
  simp

/-- Every step of the longest-member fold keeps the accumulator. -/
private theorem fold_max_ge : ∀ (l : List String) (acc : Nat),
    acc ≤ l.foldl (fun m i => Nat.max m (splitTokens i).length) acc := by
  intro l
  induction l with
  | nil => intro acc; exact Nat.le_refl acc
  | cons a as ih =>
    intro acc
    simp only [List.foldl_cons]
    exact Nat.le_trans (Nat.le_max_left acc (splitTokens a).length)
      (ih (Nat.max acc (splitTokens a).length))

/-- Every member's token length is bounded by the longest-member fold. -/
private theorem fold_max_bound : ∀ (l : List String) (acc : Nat) (q : String), q ∈ l →
    (splitTokens q).length ≤
      l.foldl (fun m i => Nat.max m (splitTokens i).length) acc := by
  intro l
  induction l with
  | nil => intro acc q hq; simp at hq
  | cons hd tl ih =>
    intro acc q hq
    simp only [List.foldl_cons]
    rcases List.mem_cons.mp hq with hqa | hq
    · rw [hqa]
      exact Nat.le_trans (Nat.le_max_right acc (splitTokens hd).length)
        (fold_max_ge tl (Nat.max acc (splitTokens hd).length))
    · exact ih (Nat.max acc (splitTokens hd).length) q hq

set_option maxHeartbeats 1000000 in
/-- Each source interest is contained in one member of an equal sorted fusion-normal cover. -/
theorem interest_contains_pattern_of_cover {p : String} {I J : List String}
    (hp : p ∈ I)
    (hIvalid : ∀ r ∈ I, isSubscribeSubject r = true)
    (hJvalid : ∀ q ∈ J, isSubscribeSubject q = true)
    (hIdisjoint : interestsDisjoint I = true)
    (hJdisjoint : interestsDisjoint J = true)
    (hJsorted : coverSorted J)
    (hJnormal : coverFuseOne J = none)
    (hsame : ∀ subject, isPublishSubject subject = true →
      ((∃ r, r ∈ I ∧ subjectMatches r subject) ↔
        (∃ q, q ∈ J ∧ subjectMatches q subject))) :
    ∃ q, q ∈ J ∧ ∀ subject, isPublishSubject subject = true →
      (subjectMatches p subject → subjectMatches q subject) := by
  have hcovJ : ∀ subject, isPublishSubject subject = true →
      subjectMatches p subject → ∃ q, q ∈ J ∧ subjectMatches q subject := by
    intro subject hpub hsm
    exact (hsame subject hpub).mp ⟨p, hp, hsm⟩
  have hpValid : isSubscribeSubject p = true := hIvalid p hp
  by_cases hclosedP : coverOpen p = false
  · exact closed_cover_member hpValid hclosedP hJvalid hcovJ
  · have hopenP : coverOpen p = true := by
      cases h : coverOpen p with
      | false => exact absurd h hclosedP
      | true => rfl
    have hbaseAll : (coverPrefix p).all isSubscribeToken = true :=
      List.all_eq_true.mpr (coverPrefix_tokens_subscribe hpValid)
    have hpadIn : ∀ (j : Nat), 1 ≤ j → ∀ subject, isPublishSubject subject = true →
        subjectMatches (padCell (coverPrefix p) j) subject → subjectMatches p subject := by
      intro j hj subject hpub hsm
      have hcell : cellInLanguage (coverPrefix p ++ List.replicate j "*") p = true :=
        cellInLanguage_self_pad hopenP hj
      have hne : coverPrefix p ++ List.replicate j "*" ≠ [] := by
        intro h
        have hlen : (coverPrefix p ++ List.replicate j "*").length =
            (coverPrefix p).length + j := by simp
        rw [h] at hlen
        simp at hlen
        omega
      exact cell_in_open_of_cellInLanguage hpValid hopenP hne
        (padCell_all_subscribe hbaseAll) hcell subject hpub hsm
    have hcovCell : ∀ (j : Nat), 1 ≤ j → ∀ subject, isPublishSubject subject = true →
        subjectMatches (padCell (coverPrefix p) j) subject → ∃ q, q ∈ J ∧ subjectMatches q subject := by
      intro j hj subject hpub hsm
      exact hcovJ subject hpub (hpadIn j hj subject hpub hsm)
    have P : ∀ j, 1 ≤ j → containsMember J p ∨ padCell (coverPrefix p) j ∈ J := by
      intro j
      induction j using Nat.strongRecOn with
      | ind j ih =>
        intro hj
        have hDsub : isSubscribeSubject (padCell (coverPrefix p) j) = true :=
          padCell_sub hbaseAll hj
        have hDclosed : coverOpen (padCell (coverPrefix p) j) = false :=
          padCell_closed hbaseAll hj
        have hDvalid : validSubscribeTokens (coverPrefix p ++ List.replicate j "*") = true :=
          padCell_valid hbaseAll hj
        obtain ⟨r, hrJ, hrcont⟩ := closed_cover_member hDsub hDclosed hJvalid (hcovCell j hj)
        have hrValid : isSubscribeSubject r = true := hJvalid r hrJ
        have hcellD : cellInLanguage (coverPrefix p ++ List.replicate j "*") r = true := by
          apply cellInLanguage_of_subset (cell := coverPrefix p ++ List.replicate j "*")
          · exact hDvalid
          · rw [show joinTokens (coverPrefix p ++ List.replicate j "*") =
                padCell (coverPrefix p) j from rfl]
            exact hDclosed
          · exact hrValid
          · intro subject hpub hsm
            exact hrcont subject hpub hsm
        by_cases hro : coverOpen r = true
        · obtain ⟨hmLT, -⟩ := cellInLanguage_open_parts hro hcellD
          obtain ⟨m, hmDef⟩ : ∃ m : Nat, m = (coverPrefix r).length := ⟨_, rfl⟩
          have rAtBase : ∀ i (hi : i < (coverPrefix p).length)
              (hiR : i < (coverPrefix r).length),
              tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((coverPrefix r).get ⟨i, hiR⟩) = true := by
            intro i hi hiR
            have hiD : i < (coverPrefix p ++ List.replicate j "*").length := by
              simp only [List.length_append, List.length_replicate]
              omega
            have h := cellInLanguage_open_token hro hcellD hiR hiD
            rwa [cell_base_get (base := coverPrefix p) (j := j) hi hiD] at h
          have rAtTail : ∀ i (hi : (coverPrefix p).length ≤ i)
              (hiR : i < (coverPrefix r).length), (coverPrefix r).get ⟨i, hiR⟩ = "*" := by
            intro i hi hiR
            have hiD : i < (coverPrefix p ++ List.replicate j "*").length :=
              Nat.lt_trans hiR hmLT
            have h := cellInLanguage_open_token hro hcellD hiR hiD
            rw [cell_tail_get (base := coverPrefix p) (j := j) hi hiD] at h
            rcases tokenImplies_true_iff.mp h with h' | ⟨hne, -⟩
            · exact h'
            · exact absurd rfl hne
          have hmLT' : m < (coverPrefix p ++ List.replicate j "*").length := by
            simpa [hmDef] using hmLT
          by_cases hmle : m ≤ (coverPrefix p).length
          · exact Or.inl ⟨r, hrJ, open_contains_of_prefix_le hpValid hrValid hopenP hro
              (by simpa [hmDef] using hmle)
              (by
                intro i hi hi'
                exact rAtBase i hi' (by simpa [hmDef] using hi))⟩
          · have hmn : (coverPrefix p).length < m := by
              simpa [hmDef] using Nat.lt_of_not_le hmle
            have hEsub : (coverPrefix r ++ List.replicate 2 "*").all isSubscribeToken = true := by
              rw [List.all_append, Bool.and_eq_true]
              exact ⟨List.all_eq_true.mpr (coverPrefix_tokens_subscribe hrValid),
                star_all_subscribe 2⟩
            have hEvalid : validSubscribeTokens (coverPrefix r ++ List.replicate 2 "*") = true :=
              padCell_valid (base := coverPrefix r)
                (List.all_eq_true.mpr (coverPrefix_tokens_subscribe hrValid)) (by decide)
            have hEclosed : coverOpen (joinTokens (coverPrefix r ++ List.replicate 2 "*")) = false := by
              rw [show joinTokens (coverPrefix r ++ List.replicate 2 "*") =
                  padCell (coverPrefix r) 2 from rfl]
              exact padCell_closed (base := coverPrefix r)
                (List.all_eq_true.mpr (coverPrefix_tokens_subscribe hrValid)) (by decide)
            have hEsubj : isSubscribeSubject (joinTokens (coverPrefix r ++ List.replicate 2 "*")) = true := by
              rw [show joinTokens (coverPrefix r ++ List.replicate 2 "*") =
                  padCell (coverPrefix r) 2 from rfl]
              exact padCell_sub (base := coverPrefix r)
                (List.all_eq_true.mpr (coverPrefix_tokens_subscribe hrValid)) (by decide)
            have hER : cellInLanguage (coverPrefix r ++ List.replicate 2 "*") r = true :=
              cellInLanguage_self_pad hro (by decide : 1 ≤ 2)
            have hERIn : ∀ subject, isPublishSubject subject = true →
                subjectMatches (joinTokens (coverPrefix r ++ List.replicate 2 "*")) subject →
                subjectMatches r subject := by
              have hne : coverPrefix r ++ List.replicate 2 "*" ≠ [] := by
                intro h
                have hlen : (coverPrefix r ++ List.replicate 2 "*").length =
                    (coverPrefix r).length + 2 := by simp
                rw [h] at hlen
                simp at hlen
              exact cell_in_open_of_cellInLanguage hrValid hro hne hEsub hER
            have hERcov : ∀ subject, isPublishSubject subject = true →
                subjectMatches (joinTokens (coverPrefix r ++ List.replicate 2 "*")) subject →
                ∃ s, s ∈ I ∧ subjectMatches s subject := by
              intro subject hpub hsm
              exact (hsame subject hpub).mpr ⟨r, hrJ, hERIn subject hpub hsm⟩
            obtain ⟨s, hsI, hscont⟩ := closed_cover_member hEsubj hEclosed hIvalid hERcov
            have hsValid : isSubscribeSubject s = true := hIvalid s hsI
            have hcellE : cellInLanguage (coverPrefix r ++ List.replicate 2 "*") s = true := by
              apply cellInLanguage_of_subset (cell := coverPrefix r ++ List.replicate 2 "*")
              · exact hEvalid
              · exact hEclosed
              · exact hsValid
              · intro subject hpub hsm
                exact hscont subject hpub hsm
            have hsp : s = p := by
              by_cases hsopen : coverOpen s = true
              · have hchain : ∀ i (hi : i < (coverPrefix p).length)
                    (hiR : i < (coverPrefix r).length)
                    (hiE : i < (coverPrefix r ++ List.replicate 2 "*").length)
                    (hiS : i < (coverPrefix s).length),
                    tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((coverPrefix s).get ⟨i, hiS⟩) = true := by
                  intro i hi hiR hiE hiS
                  have hRS : tokenImplies ((coverPrefix r).get ⟨i, hiR⟩)
                      ((coverPrefix s).get ⟨i, hiS⟩) = true := by
                    have h := cellInLanguage_open_token hsopen hcellE hiS hiE
                    rwa [cell_base_get (base := coverPrefix r) (j := 2) hiR hiE] at h
                  exact tokenImplies_trans (rAtBase i hi hiR) hRS
                have frontAt : ∀ i (hi : i < (coverPrefix p).length)
                    (hi' : i < (coverPrefix s).length),
                    compatible ((coverPrefix s).get ⟨i, hi'⟩) ((coverPrefix p).get ⟨i, hi⟩) = true := by
                  intro i hi hi'
                  have hiR : i < (coverPrefix r).length := by
                    have : i < m := Nat.lt_of_lt_of_le hi (Nat.le_of_lt hmn)
                    simpa [hmDef] using this
                  have hiE : i < (coverPrefix r ++ List.replicate 2 "*").length := by
                    simp only [List.length_append, List.length_replicate]
                    omega
                  exact compatible_of_tokenImplies (hchain i hi hiR hiE hi')
                by_cases hsle : (coverPrefix s).length ≤ (coverPrefix p).length
                · apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                  exact pattern_intersect_of_front (ts := coverPrefix s) (hts := rfl) hopenP frontAt
                    (Or.inl hsopen)
                · have hsp' : s = p := by
                    apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                    exact pattern_intersect_of_front (ts := coverPrefix s) (hts := rfl) hopenP frontAt
                      (Or.inl hsopen)
                  exfalso
                  apply hsle
                  rw [hsp']
                  omega
              · have hsc : coverOpen s = false := by
                  cases h : coverOpen s with
                  | false => rfl
                  | true => exact absurd h hsopen
                have hcpS := coverPrefix_eq_of_closed hsc
                obtain ⟨hlenS, -⟩ := cellInLanguage_closed_parts hsc hcellE
                have hchainC : ∀ i (hi : i < (coverPrefix p).length)
                    (hiR : i < (coverPrefix r).length)
                    (hiE : i < (coverPrefix r ++ List.replicate 2 "*").length)
                    (hiS : i < (splitTokens s).length),
                    tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((splitTokens s).get ⟨i, hiS⟩) = true := by
                  intro i hi hiR hiE hiS
                  have hRS : tokenImplies ((coverPrefix r).get ⟨i, hiR⟩)
                      ((splitTokens s).get ⟨i, hiS⟩) = true := by
                    have h := cellInLanguage_closed_token hsc hcellE hiS hiE
                    rwa [cell_base_get (base := coverPrefix r) (j := 2) hiR hiE] at h
                  exact tokenImplies_trans (rAtBase i hi hiR) hRS
                have frontAt : ∀ i (hi : i < (coverPrefix p).length)
                    (hi' : i < (splitTokens s).length),
                    compatible ((splitTokens s).get ⟨i, hi'⟩) ((coverPrefix p).get ⟨i, hi⟩) = true := by
                  intro i hi hi'
                  have hiR : i < (coverPrefix r).length := by
                    have : i < m := Nat.lt_of_lt_of_le hi (Nat.le_of_lt hmn)
                    simpa [hmDef] using this
                  have hiE : i < (coverPrefix r ++ List.replicate 2 "*").length := by
                    simp only [List.length_append, List.length_replicate]
                    omega
                  exact compatible_of_tokenImplies (hchainC i hi hiR hiE hi')
                have hsp' : s = p := by
                  apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                  exact pattern_intersect_of_front (ts := splitTokens s) (hts := hcpS) hopenP frontAt
                    (Or.inr (by rw [hlenS]; simp only [List.length_append, List.length_replicate]; omega))
                exfalso
                have hcontra : coverOpen p = false := by
                  rw [← hsp']
                  exact hsc
                rw [hopenP] at hcontra
                exact Bool.noConfusion hcontra
            have hEcellP : cellInLanguage (coverPrefix r ++ List.replicate 2 "*") p = true := by
              apply cellInLanguage_of_subset (cell := coverPrefix r ++ List.replicate 2 "*")
              · exact hEvalid
              · exact hEclosed
              · exact hpValid
              · intro subject hpub hsm
                rw [← hsp]
                exact hscont subject hpub hsm
            have hprefix_eq : coverPrefix r =
                coverPrefix p ++ List.replicate (m - (coverPrefix p).length) "*" := by
              apply List.ext_getElem
              · simp only [List.length_append, List.length_replicate]
                omega
              · intro i h1 h2
                by_cases hi : i < (coverPrefix p).length
                · have hiE : i < (coverPrefix r ++ List.replicate 2 "*").length := by
                    simp only [List.length_append, List.length_replicate]
                    have hiML : i < m := Nat.lt_of_lt_of_le hi (Nat.le_of_lt hmn)
                    omega
                  have hri : tokenImplies ((coverPrefix p).get ⟨i, hi⟩)
                      ((coverPrefix r).get ⟨i, h1⟩) = true := rAtBase i hi h1
                  have hir : tokenImplies ((coverPrefix r).get ⟨i, h1⟩)
                      ((coverPrefix p).get ⟨i, hi⟩) = true := by
                    have h := cellInLanguage_open_token hopenP hEcellP hi hiE
                    rwa [cell_base_get (base := coverPrefix r) (j := 2) h1 hiE] at h
                  have hrhs : (coverPrefix p ++ List.replicate (m - (coverPrefix p).length) "*").get
                      ⟨i, h2⟩ = (coverPrefix p).get ⟨i, hi⟩ :=
                    cell_base_get (base := coverPrefix p) (j := m - (coverPrefix p).length) hi h2
                  by_cases hb : (coverPrefix p).get ⟨i, hi⟩ = "*"
                  · have hr : (coverPrefix r).get ⟨i, h1⟩ = "*" := by
                      rcases tokenImplies_true_iff.mp hri with h' | ⟨hne, -⟩
                      · exact h'
                      · exact absurd hb hne
                    exact (hr.trans hb.symm).trans hrhs.symm
                  · have hr : (coverPrefix r).get ⟨i, h1⟩ = (coverPrefix p).get ⟨i, hi⟩ := by
                      rcases tokenImplies_true_iff.mp hir with h' | ⟨-, heq⟩
                      · exact absurd h' hb
                      · exact heq
                    exact hr.trans hrhs.symm
                · have hiTail : (coverPrefix p).length ≤ i := Nat.le_of_not_lt hi
                  exact (rAtTail i hiTail h1).trans
                    (cell_tail_get (base := coverPrefix p)
                      (j := m - (coverPrefix p).length) hiTail h2).symm
            have hjlt : m - (coverPrefix p).length < j := by
              simp only [List.length_append, List.length_replicate] at hmLT'
              omega
            have hjle : 1 ≤ m - (coverPrefix p).length := by omega
            rcases ih (m - (coverPrefix p).length) hjlt hjle with hgoal | hmem
            · exact Or.inl hgoal
            · exfalso
              have hcSub : (coverPrefix p ++
                  List.replicate (m - (coverPrefix p).length - 1) "*").all isSubscribeToken = true := by
                rw [List.all_append, Bool.and_eq_true]
                exact ⟨hbaseAll, star_all_subscribe _⟩
              have hpadEq : padCell (coverPrefix p) (m - (coverPrefix p).length) =
                  joinTokens ((coverPrefix p ++
                    List.replicate (m - (coverPrefix p).length - 1) "*") ++ ["*"]) := by
                unfold padCell
                obtain ⟨k, hk⟩ : ∃ k, m - (coverPrefix p).length = k + 1 :=
                  ⟨m - (coverPrefix p).length - 1, by omega⟩
                have harg : coverPrefix p ++ List.replicate (m - (coverPrefix p).length) "*" =
                    (coverPrefix p ++ List.replicate k "*") ++ ["*"] := by
                  rw [hk, List.replicate_succ', List.append_assoc]
                have hk' : k = m - (coverPrefix p).length - 1 := by omega
                rw [harg, hk']
              have hrEq : r = joinTokens ((coverPrefix p ++
                  List.replicate (m - (coverPrefix p).length - 1) "*") ++ ["*", ">"]) := by
                rw [← joinTokens_splitTokens_of_valid hrValid]
                rw [splitTokens_eq_coverPrefix_append_gt_of_open hro, hprefix_eq]
                obtain ⟨k, hk⟩ : ∃ k, m - (coverPrefix p).length = k + 1 :=
                  ⟨m - (coverPrefix p).length - 1, by omega⟩
                have harg : coverPrefix p ++ List.replicate (m - (coverPrefix p).length) "*" =
                    (coverPrefix p ++ List.replicate k "*") ++ ["*"] := by
                  rw [hk, List.replicate_succ', List.append_assoc]
                have hk' : k = m - (coverPrefix p).length - 1 := by omega
                rw [harg, hk', List.append_assoc]
                rfl
              have hfuse : coverFuse (padCell (coverPrefix p) (m - (coverPrefix p).length)) r =
                  some (joinTokens ((coverPrefix p ++
                    List.replicate (m - (coverPrefix p).length - 1) "*") ++ [">"])) := by
                rw [hpadEq, hrEq]
                exact coverFuse_star_gt hcSub
              exact (coverSorted_fuse_detected hJsorted hmem hrJ hfuse) hJnormal
        · have hrc : coverOpen r = false := by
            cases h : coverOpen r with
            | false => rfl
            | true => exact absurd h hro
          obtain ⟨hlenR, -⟩ := cellInLanguage_closed_parts hrc hcellD
          have hcpR := coverPrefix_eq_of_closed hrc
          have hrvalid : validSubscribeTokens (splitTokens r) = true := hrValid
          have hcovR : ∀ subject, isPublishSubject subject = true →
              subjectMatches r subject → ∃ s, s ∈ I ∧ subjectMatches s subject := by
            intro subject hpub hsm
            exact (hsame subject hpub).mpr ⟨r, hrJ, hsm⟩
          obtain ⟨s, hsI, hscontR⟩ := closed_cover_member hrValid hrc hIvalid hcovR
          have hsValid : isSubscribeSubject s = true := hIvalid s hsI
          have hcellR : cellInLanguage (splitTokens r) s = true := by
            apply cellInLanguage_of_subset (cell := splitTokens r)
            · exact hrvalid
            · rw [show joinTokens (splitTokens r) = r from
                joinTokens_splitTokens_of_valid hrValid]
              exact hrc
            · exact hsValid
            · intro subject hpub hsm
              rw [show joinTokens (splitTokens r) = r from
                joinTokens_splitTokens_of_valid hrValid] at hsm
              exact hscontR subject hpub hsm
          have hriBase : ∀ i (hi : i < (coverPrefix p).length)
              (hiR : i < (splitTokens r).length),
              tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((splitTokens r).get ⟨i, hiR⟩) = true := by
            intro i hi hiR
            have hiD : i < (coverPrefix p ++ List.replicate j "*").length := by
              simp only [List.length_append, List.length_replicate]
              omega
            have h := cellInLanguage_closed_token hrc hcellD hiR hiD
            rwa [cell_base_get (base := coverPrefix p) (j := j) hi hiD] at h
          have hsp : s = p := by
            by_cases hsopen : coverOpen s = true
            · have hchain : ∀ i (hi : i < (coverPrefix p).length)
                  (hiR : i < (splitTokens r).length)
                  (hiS : i < (coverPrefix s).length),
                  tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((coverPrefix s).get ⟨i, hiS⟩) = true := by
                intro i hi hiR hiS
                have hRS : tokenImplies ((splitTokens r).get ⟨i, hiR⟩)
                    ((coverPrefix s).get ⟨i, hiS⟩) = true :=
                  cellInLanguage_open_token hsopen hcellR hiS hiR
                exact tokenImplies_trans (hriBase i hi hiR) hRS
              have frontAt : ∀ i (hi : i < (coverPrefix p).length)
                  (hi' : i < (coverPrefix s).length),
                  compatible ((coverPrefix s).get ⟨i, hi'⟩) ((coverPrefix p).get ⟨i, hi⟩) = true := by
                intro i hi hi'
                exact compatible_of_tokenImplies (hchain i hi (by
                  rw [hlenR]
                  simp only [List.length_append, List.length_replicate]
                  omega) hi')
              by_cases hsle : (coverPrefix s).length ≤ (coverPrefix p).length
              · apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                exact pattern_intersect_of_front (ts := coverPrefix s) (hts := rfl) hopenP frontAt
                  (Or.inl hsopen)
              · have hsp' : s = p := by
                  apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                  exact pattern_intersect_of_front (ts := coverPrefix s) (hts := rfl) hopenP frontAt
                    (Or.inl hsopen)
                exfalso
                apply hsle
                rw [hsp']
                omega
            · have hsc : coverOpen s = false := by
                cases h : coverOpen s with
                | false => rfl
                | true => exact absurd h hsopen
              have hcpS := coverPrefix_eq_of_closed hsc
              obtain ⟨hlenS, -⟩ := cellInLanguage_closed_parts hsc hcellR
              have hchainC : ∀ i (hi : i < (coverPrefix p).length)
                  (hiR : i < (splitTokens r).length)
                  (hiS : i < (splitTokens s).length),
                  tokenImplies ((coverPrefix p).get ⟨i, hi⟩) ((splitTokens s).get ⟨i, hiS⟩) = true := by
                intro i hi hiR hiS
                have hRS : tokenImplies ((splitTokens r).get ⟨i, hiR⟩)
                    ((splitTokens s).get ⟨i, hiS⟩) = true :=
                  cellInLanguage_closed_token hsc hcellR hiS hiR
                exact tokenImplies_trans (hriBase i hi hiR) hRS
              have frontAt : ∀ i (hi : i < (coverPrefix p).length)
                  (hi' : i < (splitTokens s).length),
                  compatible ((splitTokens s).get ⟨i, hi'⟩) ((coverPrefix p).get ⟨i, hi⟩) = true := by
                intro i hi hi'
                exact compatible_of_tokenImplies (hchainC i hi (by
                  rw [hlenR]
                  simp only [List.length_append, List.length_replicate]
                  omega) hi')
              have hsp' : s = p := by
                apply eq_of_intersect_member hIvalid hIdisjoint hsI hp
                exact pattern_intersect_of_front (ts := splitTokens s) (hts := hcpS) hopenP frontAt
                  (Or.inr (by
                    have hlenS' : (splitTokens s).length = (splitTokens r).length := hlenS
                    have hlenR' : (splitTokens r).length = (coverPrefix p).length + j := by
                      simpa only [List.length_append, List.length_replicate] using hlenR
                    omega))
              exfalso
              have hcontra : coverOpen p = false := by
                rw [← hsp']
                exact hsc
              rw [hopenP] at hcontra
              exact Bool.noConfusion hcontra
          have hrEq : r = padCell (coverPrefix p) j := by
            have hcellP : cellInLanguage (splitTokens r) p = true := by
              apply cellInLanguage_of_subset (cell := splitTokens r)
              · exact hrvalid
              · rw [show joinTokens (splitTokens r) = r from
                  joinTokens_splitTokens_of_valid hrValid]
                exact hrc
              · exact hpValid
              · intro subject hpub hsm
                rw [show joinTokens (splitTokens r) = r from
                  joinTokens_splitTokens_of_valid hrValid] at hsm
                rw [← hsp]
                exact hscontR subject hpub hsm
            have hseq : splitTokens r = coverPrefix p ++ List.replicate j "*" := by
              apply List.ext_getElem
              · rw [hlenR]
              · intro i h1 h2
                by_cases hi : i < (coverPrefix p).length
                · have hir : tokenImplies ((splitTokens r).get ⟨i, h1⟩)
                      ((coverPrefix p).get ⟨i, hi⟩) = true :=
                    cellInLanguage_open_token hopenP hcellP hi h1
                  have hri : tokenImplies ((coverPrefix p).get ⟨i, hi⟩)
                      ((splitTokens r).get ⟨i, h1⟩) = true := hriBase i hi h1
                  have hrhs : (coverPrefix p ++ List.replicate j "*").get ⟨i, h2⟩ =
                      (coverPrefix p).get ⟨i, hi⟩ :=
                    cell_base_get (base := coverPrefix p) (j := j) hi h2
                  by_cases hb : (coverPrefix p).get ⟨i, hi⟩ = "*"
                  · have hr : (splitTokens r).get ⟨i, h1⟩ = "*" := by
                      rcases tokenImplies_true_iff.mp hri with h' | ⟨hne, -⟩
                      · exact h'
                      · exact absurd hb hne
                    exact (hr.trans hb.symm).trans hrhs.symm
                  · have hr : (splitTokens r).get ⟨i, h1⟩ = (coverPrefix p).get ⟨i, hi⟩ := by
                      rcases tokenImplies_true_iff.mp hir with h' | ⟨-, heq⟩
                      · exact absurd h' hb
                      · exact heq
                    exact hr.trans hrhs.symm
                · have hiTail : (coverPrefix p).length ≤ i := Nat.le_of_not_lt hi
                  have hlenR' : (splitTokens r).length = (coverPrefix p).length + j := by
                    simpa only [List.length_append, List.length_replicate] using hlenR
                  have hiD : i < (coverPrefix p ++ List.replicate j "*").length := by
                    simp only [List.length_append, List.length_replicate]
                    omega
                  have hDstar : (coverPrefix p ++ List.replicate j "*").get ⟨i, hiD⟩ = "*" :=
                    cell_tail_get hiTail hiD
                  have h := cellInLanguage_closed_token hrc hcellD h1 hiD
                  rw [hDstar] at h
                  have hrim : (splitTokens r).get ⟨i, h1⟩ = "*" := by
                    rcases tokenImplies_true_iff.mp h with h' | ⟨hne, -⟩
                    · exact h'
                    · exact absurd rfl hne
                  exact hrim.trans (cell_tail_get (base := coverPrefix p) (j := j) hiTail h2).symm
            rw [← joinTokens_splitTokens_of_valid hrValid]
            rw [hseq]
            rfl
          exact Or.inr (by rw [← hrEq]; exact hrJ)
    obtain ⟨K, hK⟩ : ∃ K : Nat,
        K = J.foldl (fun m i => Nat.max m (splitTokens i).length) 0 := ⟨_, rfl⟩
    rcases P (K + 1) (by omega) with hgoal | hmem
    · exact hgoal
    · exfalso
      have hbound := fold_max_bound J 0 (padCell (coverPrefix p) (K + 1)) hmem
      have hlenpad : (splitTokens (padCell (coverPrefix p) (K + 1))).length =
          (coverPrefix p).length + (K + 1) := by
        rw [padCell_split hbaseAll (by omega)]
        simp
      omega

example :
    ∃ q, q ∈ ["a.>"] ∧
      ∀ subject, isPublishSubject subject = true →
        (subjectMatches "a.*" subject → subjectMatches q subject) :=
  interest_contains_pattern_of_cover
    (p := "a.*") (I := ["a.*", "a.*.>"]) (J := ["a.>"])
    (by simp) (by decide) (by decide) (by decide) (by decide) (⟨by decide, by decide⟩) (by decide)
    (by
      intro subject hpub
      have hf : coverFuseOne ["a.*", "a.*.>"] = some ["a.>"] := by decide
      exact (coverFuseOne_language (by decide) hf subject hpub).symm)

example : subjectMatches "a.>" "a.b.c" ∧ ¬ subjectMatches "a.*" "a.b.c" :=
  ⟨⟨by decide, by decide, by decide⟩,
   fun h => (by decide : (matchSubjectTokens (splitTokens "a.*") (splitTokens "a.b.c") = true) → False) h.2.2⟩

end Nats
