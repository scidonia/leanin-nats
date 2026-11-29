/-
  NATS subjects, queue groups and reply inboxes.

  <https://docs.nats.io/nats-concepts/subjects>

  A subject is a nonempty sequence of tokens separated by periods.  A token is
  a nonempty run of printable, non-whitespace ASCII characters other than `.`,
  `*` and `>`.  The two wildcards are whole tokens only: `*` may stand in any
  token position of a subscription, and `>` only as the final token.  A publish
  subject may contain neither.  A queue-group name and an inbox id are a single
  token.

  This module is the pure grammar.  It says which names a caller may use.  It
  owns no state and reads no clock or random source: an inbox is a fixed prefix,
  a caller-supplied id, and a counter the caller advances.

  Tokens are split over `String.toList` rather than `String.splitOn`, because
  the proofs in `Nats.Client.Invariants.Subject` step through the definition
  character by character; `String.splitOn` is irreducible.
-/

namespace Nats

/-- A character allowed inside a token: printable, non-whitespace ASCII, except
the separator `.` and the wildcards `*` and `>`.

The range starts at `0x21` so space, tab, carriage return and line feed are
excluded along with the control characters below them. -/
def isTokenChar (c : Char) : Bool :=
  decide (0x21 ≤ c.toNat ∧ c.toNat ≤ 0x7E ∧ c ≠ '.' ∧ c ≠ '*' ∧ c ≠ '>')

/-- A valid single token: nonempty, with every character a token character.
This is also the grammar of a queue-group name and an inbox id. -/
def isToken (s : String) : Bool :=
  !s.isEmpty && s.toList.all isTokenChar

/-- Split a subject's characters at periods, keeping empty pieces, so a
leading, trailing or adjacent period shows up as an empty token and is refused
by `isToken`. -/
private def splitChars : List Char → List (List Char)
  | [] => []
  | c :: cs =>
    if c = '.' then
      if cs = [] then [[], []]
      else [] :: splitChars cs
    else
      match splitChars cs with
      | [] => [[c]]
      | t :: ts => (c :: t) :: ts

/-- The tokens of a subject, in order, with empty pieces preserved.

`splitTokens "" = []`, `splitTokens "." = ["", ""]`, `splitTokens "a..b" =
["a", "", "b"]` and `splitTokens "a.b" = ["a", "b"]`. -/
def splitTokens (s : String) : List String :=
  (splitChars s.toList).map String.ofList

private theorem eq_nil_of_splitChars_eq_nil {cs : List Char}
    (h : splitChars cs = []) : cs = [] := by
  cases cs with
  | nil => rfl
  | cons a as =>
    rw [splitChars] at h
    split at h
    · split at h
      · cases h
      · cases h
    · cases hsp : splitChars as with
      | nil => simp [hsp] at h
      | cons t ts => simp [hsp] at h

private theorem mem_splitChars_of_mem {cs : List Char} {x : Char} (h : x ∈ cs) :
    x = '.' ∨ ∃ t ∈ splitChars cs, x ∈ t := by
  induction cs with
  | nil => simp at h
  | cons a as ih =>
    rw [splitChars]
    split
    · split
      · rename_i ha has
        rcases List.mem_cons.mp h with hx | h
        · exact Or.inl (hx.trans ha)
        · rw [has] at h
          simp at h
      · rename_i ha has
        rcases List.mem_cons.mp h with hx | h
        · exact Or.inl (hx.trans ha)
        · rcases ih h with hd | ⟨t, ht, hc⟩
          · exact Or.inl hd
          · exact Or.inr ⟨t, List.mem_cons_of_mem _ ht, hc⟩
    · rename_i hna
      cases hsp : splitChars as with
      | nil =>
        rcases List.mem_cons.mp h with hx | h
        · exact Or.inr ⟨[a], by simp, by rw [hx]; exact List.mem_singleton_self a⟩
        · have has : as ≠ [] := by rintro rfl; simp at h
          exact absurd hsp (by
            intro h0
            exact has (eq_nil_of_splitChars_eq_nil h0))
      | cons t ts =>
        rcases List.mem_cons.mp h with hx | h
        · exact Or.inr ⟨a :: t, by simp, by rw [hx]; exact List.mem_cons_self ..⟩
        · rcases ih h with hd | ⟨u, hu, hc⟩
          · exact Or.inl hd
          · rcases List.mem_cons.mp (by simpa [hsp] using hu) with rfl | hu
            · exact Or.inr ⟨a :: u, by simp, List.mem_cons_of_mem _ hc⟩
            · exact Or.inr ⟨u, by simp [hu], hc⟩

/-- Every character of a subject is either a period or a character of one of
its tokens.  This is how a token-level acceptance becomes a character-level
claim, such as the absence of wildcards in a publish subject. -/
theorem mem_splitTokens_of_mem {s : String} {c : Char} (h : c ∈ s.toList) :
    c = '.' ∨ ∃ t ∈ splitTokens s, c ∈ t.toList := by
  rcases mem_splitChars_of_mem h with hd | ⟨t, ht, hc⟩
  · exact Or.inl hd
  · refine Or.inr ⟨String.ofList t, List.mem_map_of_mem ht, ?_⟩
    rwa [String.toList_ofList]

/-- Whether `s` may be published on: one or more dot-separated valid tokens,
with no wildcard in any position. -/
def isPublishSubject (s : String) : Bool :=
  match splitTokens s with
  | [] => false
  | tokens => tokens.all isToken

/-- A subscription token before the last: a valid token or the whole-token `*`
wildcard. -/
def isSubscribeToken (s : String) : Bool :=
  isToken s || s == "*"

/-- The tokens of a subscription subject: at least one, every token before the
last valid or `*`, and the last valid, `*` or the whole-token `>` wildcard. -/
def validSubscribeTokens : List String → Bool
  | [] => false
  | [last] => isSubscribeToken last || last == ">"
  | t :: rest => isSubscribeToken t && validSubscribeTokens rest

/-- Whether `s` may be subscribed to: one or more dot-separated valid tokens,
with `*` allowed as a whole token anywhere and `>` only as the last token. -/
def isSubscribeSubject (s : String) : Bool :=
  validSubscribeTokens (splitTokens s)

/-- Whether `pattern` matches `subject`, both given as token lists.  An
ordinary pattern token matches an equal subject token and consumes one token
from each list; `*` consumes exactly one subject token; a final `>` matches one
or more remaining subject tokens. -/
def matchSubjectTokens (pattern subject : List String) : Bool :=
  match pattern with
  | [] => subject.isEmpty
  | p :: ps =>
    match subject with
    | [] => false
    | s :: ss =>
      if p == ">" then ps.isEmpty
      else if p == "*" then matchSubjectTokens ps ss
      else p == s && matchSubjectTokens ps ss

/-! ## Literal witnesses -/

/-- A `*` pattern token consumes exactly one subject token: the two tokens of
`orders.created` fill the pattern, and a third subject token has no pattern
token left to consume it. -/
example : matchSubjectTokens ["orders", "*"] ["orders", "created"] = true := rfl

example : matchSubjectTokens ["orders", "*"] ["orders", "created", "eu"] = false := rfl

/-- A final `>` matches one or more remaining subject tokens, and not zero. -/
example : matchSubjectTokens ["orders", ">"] ["orders", "created", "eu"] = true := rfl

example : matchSubjectTokens ["orders", ">"] ["orders"] = false := rfl

/-- A non-final `>` is not a wildcard position, so it matches nothing. -/
example : matchSubjectTokens [">", "orders"] ["orders", "orders"] = false := rfl

/-- Equal ordinary tokens consume one token from each list, so subject tokens
exhausted together match and a differing token does not. -/
example : matchSubjectTokens ["orders", "created"] ["orders", "created"] = true := rfl

example : matchSubjectTokens ["orders", "created"] ["orders", "paid"] = false := rfl

/-- The empty cases: an empty pattern matches only an empty subject, and a
nonempty pattern matches no empty subject. -/
example : matchSubjectTokens [] [] = true := rfl

example : matchSubjectTokens [] ["orders"] = false := rfl

example : matchSubjectTokens ["orders"] [] = false := rfl

/-- A pattern matches a published subject when the pattern is a valid
subscription subject (which already rejects the empty pattern), the subject is a
valid publish subject, and the token matcher accepts their tokens. -/
def subjectMatches (pattern subject : String) : Prop :=
  isSubscribeSubject pattern = true ∧
    isPublishSubject subject = true ∧
    matchSubjectTokens (splitTokens pattern) (splitTokens subject) = true

example : subjectMatches "orders.*" "orders.created" := ⟨rfl, rfl, rfl⟩

/-- Whether a token pattern matches at least one subject: every ordinary token
and `*` consumes one subject token, while a `>` may only be the last token; a
pattern with a non-final `>` matches nothing. -/
private def patternSatisfiable : List String → Bool
  | [] => true
  | [">"] => true
  | ">" :: _ :: _ => false
  | _ :: rest => patternSatisfiable rest

/-- Whether two token patterns overlap: some subject is accepted by the token
matcher for both lists.  `*` consumes exactly one subject token and a final `>`
one or more, so two patterns overlap when their first tokens are compatible
(equal, or either is `*`) and their remainders overlap; a pattern with a
non-final `>` matches nothing, and the empty pattern matches only the empty
subject. -/
private def subjectPatternsOverlap (left right : List String) : Bool :=
  match left, right with
  | [], [] => true
  | [], _ :: _ => false
  | _ :: _, [] => false
  | ">" :: ps, r :: rs =>
    if ps.isEmpty then
      if r == ">" then rs.isEmpty else patternSatisfiable rs
    else false
  | _ :: ps, ">" :: rs =>
    if rs.isEmpty then patternSatisfiable ps else false
  | p :: ps, r :: rs =>
    (p == r || p == "*" || r == "*") && subjectPatternsOverlap ps rs

example : subjectPatternsOverlap ["orders", "*"] ["orders", "created"] = true := rfl

example : subjectPatternsOverlap ["orders", "created"] ["orders", "shipped"] = false := rfl

/-- The empty pattern matches exactly the empty subject. -/
private theorem matchSubjectTokens_nil_eq_true {ts : List String} :
    matchSubjectTokens [] ts = true ↔ ts = [] := by
  cases ts with
  | nil => simp [matchSubjectTokens]
  | cons s ss => simp [matchSubjectTokens]

/-- A one-token `>` pattern matches exactly the nonempty subjects. -/
private theorem matchSubjectTokens_gt_eq_true {ts : List String} :
    matchSubjectTokens [">"] ts = true ↔ ts ≠ [] := by
  cases ts with
  | nil => simp [matchSubjectTokens]
  | cons s ss => simp [matchSubjectTokens]

/-- A whole-token `*` consumes exactly one subject token. -/
private theorem matchSubjectTokens_cons_star {ps : List String} {s : String} {ss : List String} :
    matchSubjectTokens ("*" :: ps) (s :: ss) = matchSubjectTokens ps ss := rfl

/-- An ordinary pattern token matches an equal subject token and consumes one
token from each list. -/
private theorem matchSubjectTokens_cons_cons {p : String} {ps : List String}
    {s : String} {ss : List String} (hgt : (p == ">") = false)
    (hstar : (p == "*") = false) :
    (matchSubjectTokens (p :: ps) (s :: ss) = true) ↔
      ((p == s) = true ∧ matchSubjectTokens ps ss = true) := by
  simp [matchSubjectTokens, hgt, hstar, Bool.and_eq_true]

/-- A valid token is not the whole-token `>` wildcard. -/
theorem isToken_ne_gt {s : String} (h : isToken s = true) : s ≠ ">" := by
  intro hs
  rw [hs] at h
  exact absurd h (by decide)

/-- A valid token is not the whole-token `*` wildcard. -/
private theorem isToken_ne_star {s : String} (h : isToken s = true) : s ≠ "*" := by
  intro hs
  rw [hs] at h
  exact absurd h (by decide)

/-- A subscribe token is a valid token or the whole-token `*`. -/
theorem isToken_or_star_of_isSubscribeToken {t : String}
    (h : isSubscribeToken t = true) : isToken t = true ∨ t = "*" := by
  have h' : isToken t = true ∨ (t == "*") = true := by
    simpa only [isSubscribeToken, Bool.or_eq_true] using h
  rcases h' with h1 | h2
  · exact Or.inl h1
  · exact Or.inr (beq_iff_eq.mp h2)

/-- The grammar's acceptance of a cons with a nonempty tail splits into the head
token and the tail. -/
private theorem validSubscribeTokens_tail {p : String} {ps : List String}
    (hne : ps ≠ []) (h : validSubscribeTokens (p :: ps) = true) :
    isSubscribeToken p = true ∧ validSubscribeTokens ps = true := by
  cases ps with
  | nil => exact absurd rfl hne
  | cons q qs => simpa [validSubscribeTokens] using h

/-- Only the empty pattern matches the empty subject. -/
private theorem matchSubjectTokens_nil_right {P : List String}
    (h : matchSubjectTokens P [] = true) : P = [] := by
  cases P with
  | nil => rfl
  | cons p ps => simp [matchSubjectTokens] at h

/-- A nonempty pattern accepts no empty subject. -/
private theorem matchSubjectTokens_subject_ne_nil {P S : List String} (hP : P ≠ [])
    (h : matchSubjectTokens P S = true) : S ≠ [] := by
  intro hS
  subst hS
  exact hP (matchSubjectTokens_nil_right h)

/-- A pattern the matcher accepts on some subject is satisfiable: a non-final `>`
would make the matcher fail wherever it is reached. -/
private theorem patternSatisfiable_of_matchSubjectTokens {P S : List String}
    (h : matchSubjectTokens P S = true) : patternSatisfiable P = true := by
  induction P generalizing S with
  | nil => rfl
  | cons p ps ih =>
    cases ps with
    | nil =>
      by_cases hp : p = ">"
      · subst hp
        rfl
      · simp [patternSatisfiable, hp]
    | cons q qs =>
      by_cases hpgt : p = ">"
      · subst hpgt
        cases S with
        | nil => simp [matchSubjectTokens] at h
        | cons s ss => simp [matchSubjectTokens] at h
      · have hps : patternSatisfiable (q :: qs) = true := by
          cases S with
          | nil => simp [matchSubjectTokens] at h
          | cons s ss =>
            by_cases hstar : p = "*"
            · subst hstar
              exact ih (by simpa [matchSubjectTokens] using h)
            · have h' : matchSubjectTokens (q :: qs) ss = true := by
                have h0 := h
                simp only [matchSubjectTokens] at h0
                simp [hpgt, hstar, Bool.and_eq_true] at h0
                simpa only [matchSubjectTokens, beq_iff_eq] using h0.2
              exact ih h'
        simpa [patternSatisfiable, hpgt] using hps

/-- A token the matcher accepts for a single-token pattern, from the token's
subscribe-validity. -/
private theorem exists_token_of_isSubscribeToken {p : String}
    (hp : isSubscribeToken p = true) :
    ∃ t, isToken t = true ∧ matchSubjectTokens [p] [t] = true := by
  rcases isToken_or_star_of_isSubscribeToken hp with h | h
  · refine ⟨p, h, ?_⟩
    have hgt : p ≠ ">" := isToken_ne_gt h
    have hstar : p ≠ "*" := isToken_ne_star h
    simp [matchSubjectTokens, hgt, hstar]
  · subst h
    exact ⟨"x", by decide, by decide⟩

/-- A token both single-token patterns accept, when their heads are compatible. -/
private theorem exists_token_both {p r : String}
    (hp : isSubscribeToken p = true) (hr : isSubscribeToken r = true)
    (hc : (p == r || p == "*" || r == "*") = true) :
    ∃ t, isToken t = true ∧ matchSubjectTokens [p] [t] = true ∧
      matchSubjectTokens [r] [t] = true := by
  have hcases : ((p == r) = true ∨ (p == "*") = true) ∨ (r == "*") = true := by
    simpa only [Bool.or_eq_true] using hc
  rcases hcases with h | h
  · rcases h with h | h
    · have hpr : p = r := beq_iff_eq.mp h
      obtain ⟨t, ht, hm⟩ := exists_token_of_isSubscribeToken hp
      exact ⟨t, ht, hm, by rw [← hpr]; exact hm⟩
    · have hstar : p = "*" := beq_iff_eq.mp h
      subst hstar
      by_cases hstar' : r = "*"
      · subst hstar'
        exact ⟨"x", by decide, by decide, by decide⟩
      · rcases isToken_or_star_of_isSubscribeToken hr with hrt | hrt
        · refine ⟨r, hrt, by simp [matchSubjectTokens], ?_⟩
          simp [matchSubjectTokens, isToken_ne_gt hrt, hstar']
        · exact absurd hrt hstar'
  · have hstar : r = "*" := beq_iff_eq.mp h
    subst hstar
    by_cases hstar' : p = "*"
    · subst hstar'
      exact ⟨"x", by decide, by decide, by decide⟩
    · rcases isToken_or_star_of_isSubscribeToken hp with hpt | hpt
      · refine ⟨p, hpt, ?_, by simp [matchSubjectTokens]⟩
        simp [matchSubjectTokens, isToken_ne_gt hpt, hstar']
      · exact absurd hpt hstar'

/-- A single-token pattern's match extends over a matched tail. -/
private theorem matchSubjectTokens_cons_of_singleton {p : String} {t : String}
    {ps S : List String} (hpgt : p ≠ ">")
    (h : matchSubjectTokens [p] [t] = true)
    (hps : matchSubjectTokens ps S = true) :
    matchSubjectTokens (p :: ps) (t :: S) = true := by
  by_cases hstar : p = "*"
  · subst hstar
    simp [matchSubjectTokens, hps]
  · have h0 := h
    simp only [matchSubjectTokens] at h0
    simp [hpgt, hstar] at h0
    subst h0
    simp [matchSubjectTokens, hpgt, hstar, hps]

/-- A satisfiable subscribe-valid pattern matches some all-valid-token subject. -/
private theorem patternSatisfiable_witness {P : List String}
    (hvalid : validSubscribeTokens P = true) (hsat : patternSatisfiable P = true) :
    ∃ S, S.all isToken = true ∧ matchSubjectTokens P S = true := by
  induction P with
  | nil => exact ⟨[], rfl, rfl⟩
  | cons p ps ih =>
    cases ps with
    | nil =>
      have hpv : isSubscribeToken p = true ∨ p = ">" := by
        have h0 := hvalid
        simp only [validSubscribeTokens, Bool.or_eq_true] at h0
        rcases h0 with h | h
        · exact Or.inl h
        · exact Or.inr (beq_iff_eq.mp h)
      rcases hpv with hpv | hpv
      · obtain ⟨t, ht, hm⟩ := exists_token_of_isSubscribeToken hpv
        exact ⟨[t], by simpa using ht, hm⟩
      · subst hpv
        exact ⟨["x"], by decide, by decide⟩
    | cons q qs =>
      have hdecomp := validSubscribeTokens_tail (p := p) (ps := q :: qs) (by simp) hvalid
      have hpv := hdecomp.1
      have hvalid_tail := hdecomp.2
      have hpgt : p ≠ ">" := by
        rcases isToken_or_star_of_isSubscribeToken hpv with h | h
        · exact isToken_ne_gt h
        · rw [h]; decide
      have hsat' : patternSatisfiable (q :: qs) = true := by
        simpa [patternSatisfiable, hpgt] using hsat
      obtain ⟨S, hS, hm⟩ := ih hvalid_tail hsat'
      have hx : isToken "x" = true := by decide
      rcases isToken_or_star_of_isSubscribeToken hpv with hpt | hpt
      · have hstar : p ≠ "*" := isToken_ne_star hpt
        have hsingle : matchSubjectTokens [p] [p] = true := by
          simp [matchSubjectTokens, isToken_ne_gt hpt, hstar]
        refine ⟨p :: S, by simp [hpt, hS], ?_⟩
        exact matchSubjectTokens_cons_of_singleton hpgt hsingle hm
      · subst hpt
        have hsingle : matchSubjectTokens ["*"] ["x"] = true := by
          simp [matchSubjectTokens]
        refine ⟨"x" :: S, by simp [hx, hS], ?_⟩
        exact matchSubjectTokens_cons_of_singleton (by decide) hsingle hm

/-- The matcher consumes one head token of each side. -/
private theorem matchSubjectTokens_tail_of_cons {p : String} {ps : List String}
    {s : String} {ss : List String} (hpgt : p ≠ ">")
    (h : matchSubjectTokens (p :: ps) (s :: ss) = true) :
    matchSubjectTokens ps ss = true := by
  have h0 := h
  simp only [matchSubjectTokens] at h0
  by_cases hstar : p = "*"
  · simp [hstar] at h0
    simpa only [matchSubjectTokens, beq_iff_eq] using h0
  · simp [hpgt, hstar, Bool.and_eq_true] at h0
    simpa only [matchSubjectTokens, beq_iff_eq] using h0.2

/-- Two patterns matching one nonempty subject have compatible heads. -/
private theorem matchSubjectTokens_head_compatible {p r : String} {ps rs : List String}
    {s : String} {ss : List String} (hpgt : p ≠ ">") (hrgt : r ≠ ">")
    (hp : matchSubjectTokens (p :: ps) (s :: ss) = true)
    (hr : matchSubjectTokens (r :: rs) (s :: ss) = true) :
    (p == r || p == "*" || r == "*") = true := by
  have hp' : (p == s) = true ∨ p = "*" := by
    by_cases hstar : p = "*"
    · exact Or.inr hstar
    · left
      have h0 := hp
      simp only [matchSubjectTokens] at h0
      simp [hpgt, hstar] at h0
      exact beq_iff_eq.mpr h0.1
  have hr' : (r == s) = true ∨ r = "*" := by
    by_cases hstar : r = "*"
    · exact Or.inr hstar
    · left
      have h0 := hr
      simp only [matchSubjectTokens] at h0
      simp [hrgt, hstar] at h0
      exact beq_iff_eq.mpr h0.1
  rcases hp' with hp' | hp'
  · rcases hr' with hr' | hr'
    · have hps : p = s := beq_iff_eq.mp hp'
      have hrs : r = s := beq_iff_eq.mp hr'
      have hpr : p = r := by rw [hps, hrs]
      simp [beq_iff_eq.mpr hpr]
    · subst hr'
      simp
  · subst hp'
    simp

/-- Overlap on the empty left pattern is true exactly for the empty right. -/
private theorem subjectPatternsOverlap_nil_left {rs : List String} :
    subjectPatternsOverlap [] rs = true ↔ rs = [] := by
  cases rs with
  | nil => simp [subjectPatternsOverlap]
  | cons r rs => simp [subjectPatternsOverlap]

/-- A nonempty left pattern never overlaps the empty right one. -/
private theorem subjectPatternsOverlap_cons_nil {p : String} {ps : List String} :
    subjectPatternsOverlap (p :: ps) [] = false := by
  simp [subjectPatternsOverlap]

/-- A non-`>` head does not change satisfiability. -/
private theorem patternSatisfiable_cons_of_ne_gt {p : String} {ps : List String} (hpgt : p ≠ ">") :
    patternSatisfiable (p :: ps) = patternSatisfiable ps := by
  cases ps with
  | nil => simp [patternSatisfiable, hpgt]
  | cons q qs => simp [patternSatisfiable, hpgt]

/-- Two non-`>` heads overlap only with compatible heads and overlapping tails. -/
private theorem subjectPatternsOverlap_cons_cons_true {p r : String} {ps rs : List String}
    (hpgt : p ≠ ">") (hrgt : r ≠ ">")
    (h : subjectPatternsOverlap (p :: ps) (r :: rs) = true) :
    (p == r || p == "*" || r == "*") = true ∧ subjectPatternsOverlap ps rs = true := by
  have h0 := h
  simp only [subjectPatternsOverlap] at h0
  simp only [Bool.and_eq_true] at h0
  exact h0

/-- A `>`-headed left pattern against a non-`>` head requires the right tail be
satisfiable. -/
private theorem subjectPatternsOverlap_gt_true {r : String} {rs : List String}
    (hrgt : r ≠ ">") (h : subjectPatternsOverlap [">"] (r :: rs) = true) :
    patternSatisfiable rs = true := by
  have h0 := h
  simp only [subjectPatternsOverlap] at h0
  by_cases hb : (r == ">") = true
  · exact absurd (beq_iff_eq.mp hb) hrgt
  · simpa [hb] using h0

/-- A non-`>` left pattern against the singleton `>` needs its tail satisfiable. -/
private theorem subjectPatternsOverlap_cons_gt_true {p : String} {ps : List String}
    (hpgt : p ≠ ">") (h : subjectPatternsOverlap (p :: ps) [">"] = true) :
    patternSatisfiable ps = true := by
  have h0 := h
  simp only [subjectPatternsOverlap] at h0
  by_cases hb : (p == ">") = true
  · exact absurd (beq_iff_eq.mp hb) hpgt
  · simpa [hb] using h0

/-- Two subscription-valid token patterns overlap exactly when some nonempty
subject of valid tokens is accepted by the matcher for both. -/
theorem subjectPatternsOverlap_iff (left right : List String)
    (hleft : validSubscribeTokens left = true)
    (hright : validSubscribeTokens right = true) :
    subjectPatternsOverlap left right = true ↔
      ∃ subject, subject ≠ [] ∧ subject.all isToken = true ∧
        matchSubjectTokens left subject = true ∧ matchSubjectTokens right subject = true := by
  constructor
  · intro h
    induction left generalizing right with
    | nil => simp [validSubscribeTokens] at hleft
    | cons p ps ih =>
      cases right with
      | nil => simp [validSubscribeTokens] at hright
      | cons r rs =>
        by_cases hpgt : p = ">"
        · subst hpgt
          cases ps with
          | cons q qs =>
            have h0 := hleft
            simp only [validSubscribeTokens] at h0
            simp only [Bool.and_eq_true] at h0
            exact absurd h0.1 (by decide)
          | nil =>
            by_cases hrgt : r = ">"
            · subst hrgt
              have hrs : rs = [] := by
                cases rs with
                | nil => rfl
                | cons r' rs' =>
                  have h0 := hright
                  simp only [validSubscribeTokens] at h0
                  simp only [Bool.and_eq_true] at h0
                  exact absurd h0.1 (by decide)
              subst hrs
              exact ⟨["x"], by decide, by decide, by decide, by decide⟩
            · have hsat : patternSatisfiable rs = true :=
                subjectPatternsOverlap_gt_true hrgt h
              have hsat' : patternSatisfiable (r :: rs) = true := by
                simpa [patternSatisfiable, hrgt] using hsat
              obtain ⟨S, hS, hm⟩ := patternSatisfiable_witness hright hsat'
              have hne : S ≠ [] := matchSubjectTokens_subject_ne_nil (by simp) hm
              exact ⟨S, hne, hS, matchSubjectTokens_gt_eq_true.mpr hne, hm⟩
        · cases ps with
          | nil =>
            have hpv : isSubscribeToken p = true := by
              have h0 := hleft
              simp only [validSubscribeTokens, Bool.or_eq_true] at h0
              rcases h0 with h | h
              · exact h
              · exact absurd (beq_iff_eq.mp h) hpgt
            by_cases hrgt : r = ">"
            · subst hrgt
              have hrs : rs = [] := by
                cases rs with
                | nil => rfl
                | cons r' rs' =>
                  have h0 := hright
                  simp only [validSubscribeTokens] at h0
                  simp only [Bool.and_eq_true] at h0
                  exact absurd h0.1 (by decide)
              subst hrs
              obtain ⟨t, ht, hm⟩ := exists_token_of_isSubscribeToken hpv
              exact ⟨[t], by simp, by simpa using ht, hm,
                matchSubjectTokens_gt_eq_true.mpr (by simp)⟩
            · obtain ⟨hcompat, hrec⟩ := subjectPatternsOverlap_cons_cons_true hpgt hrgt h
              have hrs : rs = [] := subjectPatternsOverlap_nil_left.mp hrec
              subst hrs
              have hrv : isSubscribeToken r = true := by
                have h0 := hright
                simp only [validSubscribeTokens, Bool.or_eq_true] at h0
                rcases h0 with h | h
                · exact h
                · exact absurd (beq_iff_eq.mp h) hrgt
              obtain ⟨t, ht, hmp, hmr⟩ := exists_token_both hpv hrv hcompat
              exact ⟨[t], by simp, by simpa using ht, hmp, hmr⟩
          | cons q qs =>
            have hparts := validSubscribeTokens_tail (p := p) (ps := q :: qs) (by simp) hleft
            have hpv := hparts.1
            have hvalid_tail := hparts.2
            have hpne : p ≠ ">" := by
              rcases isToken_or_star_of_isSubscribeToken hpv with h | h
              · exact isToken_ne_gt h
              · rw [h]; decide
            by_cases hrgt : r = ">"
            · subst hrgt
              have hrs : rs = [] := by
                cases rs with
                | nil => rfl
                | cons r' rs' =>
                  have h0 := hright
                  simp only [validSubscribeTokens] at h0
                  simp only [Bool.and_eq_true] at h0
                  exact absurd h0.1 (by decide)
              subst hrs
              have hsat : patternSatisfiable (q :: qs) = true :=
                subjectPatternsOverlap_cons_gt_true hpne h
              obtain ⟨S, hS, hm⟩ := patternSatisfiable_witness hvalid_tail hsat
              rcases isToken_or_star_of_isSubscribeToken hpv with hpt | hstar
              · have hstar' : p ≠ "*" := isToken_ne_star hpt
                have hsingle : matchSubjectTokens [p] [p] = true := by
                  simp [matchSubjectTokens, isToken_ne_gt hpt, hstar']
                have hmall : matchSubjectTokens (p :: q :: qs) (p :: S) = true :=
                  matchSubjectTokens_cons_of_singleton hpne hsingle hm
                exact ⟨p :: S, by simp, by simp [hpt, hS], hmall,
                  matchSubjectTokens_gt_eq_true.mpr (by simp)⟩
              · subst hstar
                have hx : isToken "x" = true := by decide
                have hsingle : matchSubjectTokens ["*"] ["x"] = true := by
                  simp [matchSubjectTokens]
                have hmall : matchSubjectTokens ("*" :: q :: qs) ("x" :: S) = true :=
                  matchSubjectTokens_cons_of_singleton (by decide) hsingle hm
                exact ⟨"x" :: S, by simp, by simp [hx, hS], hmall,
                  matchSubjectTokens_gt_eq_true.mpr (by simp)⟩
            · obtain ⟨hcompat, hrec⟩ := subjectPatternsOverlap_cons_cons_true hpne hrgt h
              have hrs_ne : rs ≠ [] := by
                intro hnil
                subst hnil
                simp [subjectPatternsOverlap] at hrec
              have hvalid_rs : validSubscribeTokens rs = true := by
                cases rs with
                | nil => exact absurd rfl hrs_ne
                | cons r' rs' =>
                  exact (validSubscribeTokens_tail (p := r) (ps := r' :: rs') (by simp) hright).2
              have hrv : isSubscribeToken r = true := by
                cases rs with
                | nil => exact absurd rfl hrs_ne
                | cons r' rs' =>
                  exact (validSubscribeTokens_tail (p := r) (ps := r' :: rs') (by simp) hright).1
              obtain ⟨S, hne, hS, hml, hmr⟩ := ih rs hvalid_tail hvalid_rs hrec
              obtain ⟨t, ht, hmp, hmrp⟩ := exists_token_both hpv hrv hcompat
              have hmall : matchSubjectTokens (p :: q :: qs) (t :: S) = true :=
                matchSubjectTokens_cons_of_singleton hpne hmp hml
              have hmr' : matchSubjectTokens (r :: rs) (t :: S) = true :=
                matchSubjectTokens_cons_of_singleton hrgt hmrp hmr
              exact ⟨t :: S, by simp, by simp [ht, hS], hmall, hmr'⟩
  · intro hsub
    obtain ⟨subject, hne, hall, hl, hr⟩ := hsub
    induction left generalizing right subject with
    | nil => simp [validSubscribeTokens] at hleft
    | cons p ps ih =>
      cases right with
      | nil => simp [validSubscribeTokens] at hright
      | cons r rs =>
        cases subject with
        | nil => exact absurd rfl hne
        | cons s ss =>
          by_cases hpgt : p = ">"
          · subst hpgt
            cases ps with
            | cons q qs =>
              have h0 := hleft
              simp only [validSubscribeTokens] at h0
              simp only [Bool.and_eq_true] at h0
              exact absurd h0.1 (by decide)
            | nil =>
              by_cases hrgt : r = ">"
              · subst hrgt
                have hrs : rs = [] := by
                  cases rs with
                  | nil => rfl
                  | cons r' rs' =>
                    have h0 := hright
                    simp only [validSubscribeTokens] at h0
                    simp only [Bool.and_eq_true] at h0
                    exact absurd h0.1 (by decide)
                subst hrs
                simp [subjectPatternsOverlap]
              · have hsat : patternSatisfiable rs = true := by
                  have h0 := patternSatisfiable_of_matchSubjectTokens hr
                  rw [patternSatisfiable_cons_of_ne_gt hrgt] at h0
                  exact h0
                by_cases hb : (r == ">") = true
                · exact absurd (beq_iff_eq.mp hb) hrgt
                · simp [subjectPatternsOverlap, hb, hsat]
          · cases ps with
            | nil =>
              by_cases hrgt : r = ">"
              · subst hrgt
                have hrs : rs = [] := by
                  cases rs with
                  | nil => rfl
                  | cons r' rs' =>
                    have h0 := hright
                    simp only [validSubscribeTokens] at h0
                    simp only [Bool.and_eq_true] at h0
                    exact absurd h0.1 (by decide)
                subst hrs
                simp [subjectPatternsOverlap, patternSatisfiable]
              · have hl_tail : matchSubjectTokens [] ss = true :=
                  matchSubjectTokens_tail_of_cons hpgt hl
                have hss : ss = [] := matchSubjectTokens_nil_eq_true.mp hl_tail
                have hr_tail : matchSubjectTokens rs ss = true :=
                  matchSubjectTokens_tail_of_cons hrgt hr
                subst hss
                have hrs : rs = [] := matchSubjectTokens_nil_right hr_tail
                subst hrs
                have hc := matchSubjectTokens_head_compatible hpgt hrgt hl hr
                simp [subjectPatternsOverlap, hc]
            | cons q qs =>
              have hparts := validSubscribeTokens_tail (p := p) (ps := q :: qs) (by simp) hleft
              have hpv := hparts.1
              have hvalid_tail := hparts.2
              have hpne : p ≠ ">" := by
                rcases isToken_or_star_of_isSubscribeToken hpv with h | h
                · exact isToken_ne_gt h
                · rw [h]; decide
              by_cases hrgt : r = ">"
              · subst hrgt
                have hrs : rs = [] := by
                  cases rs with
                  | nil => rfl
                  | cons r' rs' =>
                    have h0 := hright
                    simp only [validSubscribeTokens] at h0
                    simp only [Bool.and_eq_true] at h0
                    exact absurd h0.1 (by decide)
                subst hrs
                have hsat : patternSatisfiable (q :: qs) = true := by
                  have h0 := patternSatisfiable_of_matchSubjectTokens hl
                  rw [patternSatisfiable_cons_of_ne_gt hpne] at h0
                  exact h0
                simp [subjectPatternsOverlap, hsat]
              · have hl_tail : matchSubjectTokens (q :: qs) ss = true :=
                  matchSubjectTokens_tail_of_cons hpne hl
                have hr_tail : matchSubjectTokens rs ss = true :=
                  matchSubjectTokens_tail_of_cons hrgt hr
                have hss_ne : ss ≠ [] := matchSubjectTokens_subject_ne_nil (by simp) hl_tail
                have hall' : ss.all isToken = true := by
                  have h0 := hall
                  simp only [List.all_cons, Bool.and_eq_true] at h0
                  exact h0.2
                have hrs_ne : rs ≠ [] := by
                  intro hnil
                  subst hnil
                  exact absurd (matchSubjectTokens_nil_eq_true.mp hr_tail) hss_ne
                have hvalid_rs : validSubscribeTokens rs = true := by
                  cases rs with
                  | nil => exact absurd rfl hrs_ne
                  | cons r' rs' =>
                    exact (validSubscribeTokens_tail (p := r) (ps := r' :: rs') (by simp) hright).2
                have hrec : subjectPatternsOverlap (q :: qs) rs = true :=
                  ih rs hvalid_tail hvalid_rs ss hss_ne hall' hl_tail hr_tail
                have hc := matchSubjectTokens_head_compatible hpne hrgt hl hr
                simp [subjectPatternsOverlap, hc, hrec]

/-- The positive overlap instance, stated as the plan's relation: `orders.*` and
`orders.created` overlap, with the witness subject `["orders", "created"]`. -/
example :
    subjectPatternsOverlap ["orders", "*"] ["orders", "created"] = true ↔
      ∃ subject, subject ≠ [] ∧ subject.all isToken = true ∧
        matchSubjectTokens ["orders", "*"] subject = true ∧
        matchSubjectTokens ["orders", "created"] subject = true := by
  constructor
  · intro _
    exact ⟨["orders", "created"], by decide, by decide, by decide, by decide⟩
  · intro _
    rfl

/-- The disjoint instance, both sides of the relation: the two exact patterns
overlap nowhere, and no valid nonempty subject is accepted by both. -/
example :
    subjectPatternsOverlap ["orders", "created"] ["orders", "shipped"] = false ∧
      ¬ ∃ subject, subject ≠ [] ∧ subject.all isToken = true ∧
        matchSubjectTokens ["orders", "created"] subject = true ∧
        matchSubjectTokens ["orders", "shipped"] subject = true := by
  refine ⟨rfl, ?_⟩
  rintro ⟨subject, hne, hall, hl, hr⟩
  exact absurd
    ((subjectPatternsOverlap_iff ["orders", "created"] ["orders", "shipped"] rfl rfl).mpr
      ⟨subject, hne, hall, hl, hr⟩)
    (by decide)

/-- A nonempty list whose tokens are all valid is accepted by the subscription
grammar: every token satisfies `isSubscribeToken`, so the last-token `>` clause
is never the one refusing it. -/
private theorem validSubscribeTokens_of_all_isToken (ts : List String)
    (h : ∀ t ∈ ts, isToken t = true) (hne : ts ≠ []) :
    validSubscribeTokens ts = true := by
  induction ts with
  | nil => exact absurd rfl hne
  | cons t rest ih =>
    cases rest with
    | nil =>
      simp [validSubscribeTokens, isSubscribeToken, h t (by simp)]
    | cons u us =>
      have ht : isToken t = true := h t (by simp)
      have hrest : ∀ x ∈ u :: us, isToken x = true := fun x hx => h x (by simp [hx])
      simp [validSubscribeTokens, isSubscribeToken, ht, ih hrest (by simp)]

/-- Every token of an accepted publish subject is a valid token. -/
private theorem all_isToken_of_isPublishSubject {s : String}
    (h : isPublishSubject s = true) : ∀ t ∈ splitTokens s, isToken t = true := by
  unfold isPublishSubject at h
  cases hsp : splitTokens s with
  | nil => simp [hsp] at h
  | cons t ts =>
    have hall : (t :: ts).all isToken = true := by simpa only [hsp] using h
    intro u hu
    exact List.all_eq_true.mp hall u (by simpa [hsp] using hu)

/-- The token matcher accepts a token list against itself when every token is
valid: an ordinary token equals its counterpart, and a valid token is neither
wildcard, so no wildcard clause consumes the wrong number of tokens. -/
private theorem matchSubjectTokens_self (ts : List String)
    (h : ∀ t ∈ ts, isToken t = true) : matchSubjectTokens ts ts = true := by
  induction ts with
  | nil => rfl
  | cons p ps ih =>
    have hp : isToken p = true := h p (by simp)
    have hps : ∀ t ∈ ps, isToken t = true := fun t ht => h t (by simp [ht])
    have hgt : (p == ">") = false := by simp [isToken_ne_gt hp]
    have hstar : (p == "*") = false := by simp [isToken_ne_star hp]
    simp [matchSubjectTokens, hgt, hstar, ih hps]

/-- An exact publish subject is its own matching pattern: the publish grammar
rejects wildcards, so the subject is a valid subscription subject, and the token
matcher accepts a token list against itself. -/
theorem subjectMatches_exact_of_publish (subject : String)
    (hsubject : isPublishSubject subject = true) : subjectMatches subject subject := by
  have hall : ∀ t ∈ splitTokens subject, isToken t = true :=
    all_isToken_of_isPublishSubject hsubject
  have hnonempty : splitTokens subject ≠ [] := by
    intro hnil
    unfold isPublishSubject at hsubject
    rw [hnil] at hsubject
    simp at hsubject
  refine ⟨?_, hsubject, matchSubjectTokens_self _ hall⟩
  unfold isSubscribeSubject
  exact validSubscribeTokens_of_all_isToken _ hall hnonempty

example : subjectMatches "echo" "echo" := subjectMatches_exact_of_publish "echo" rfl

/-- A one-token `*` pattern matches exactly the single-token subjects: the
protocol's "one token" meaning, as an exact statement. -/
private theorem matchSubjectTokens_star_iff_single (subject : List String) :
    matchSubjectTokens ["*"] subject = true ↔ ∃ token, subject = [token] := by
  constructor
  · intro h
    cases subject with
    | nil => simp [matchSubjectTokens] at h
    | cons s ss =>
      cases ss with
      | nil => exact ⟨s, rfl⟩
      | cons u us => simp [matchSubjectTokens] at h
  · rintro ⟨token, rfl⟩
    rfl

example : matchSubjectTokens ["*"] ["created"] = true := rfl

example : matchSubjectTokens ["*"] ["created", "eu"] = false := rfl

/-- The grammar's acceptance of `t :: ts` followed by a final `>` decomposes
into acceptance of `t` and of the tail followed by `>`. -/
private theorem validSubscribeTokens_cons_of_append_gt {t : String} {ts : List String}
    (h : validSubscribeTokens ((t :: ts) ++ [">"]) = true) :
    isSubscribeToken t = true ∧ validSubscribeTokens (ts ++ [">"]) = true := by
  rw [List.cons_append] at h
  cases ts with
  | nil =>
    have h1 : isSubscribeToken t = true ∧ validSubscribeTokens [">"] = true := by
      simpa [validSubscribeTokens] using h
    exact ⟨h1.1, by simp [validSubscribeTokens]⟩
  | cons u us =>
    have h1 : isSubscribeToken t = true ∧
        validSubscribeTokens (u :: (us ++ [">"])) = true := by
      simpa [validSubscribeTokens, List.cons_append] using h
    exact ⟨h1.1, by simpa [List.cons_append] using h1.2⟩

/-- A final `>` matches exactly the subjects that begin with a prefix the
pattern prefix matches and then continue with a nonempty suffix: the matched
prefix is consumed, and `>` requires at least one token after it, under the
grammar's subscription-validity hypothesis on the pattern. -/
private theorem matchSubjectTokens_greater_iff_suffix (patternPrefix subject : List String)
    (hvalid : validSubscribeTokens (patternPrefix ++ [">"]) = true) :
    matchSubjectTokens (patternPrefix ++ [">"]) subject = true ↔
      ∃ matchedPrefix suffix,
        matchSubjectTokens patternPrefix matchedPrefix = true ∧
        suffix ≠ [] ∧ subject = matchedPrefix ++ suffix := by
  induction patternPrefix generalizing subject with
  | nil =>
    constructor
    · intro h
      have hne : subject ≠ [] := matchSubjectTokens_gt_eq_true.mp h
      exact ⟨[], subject, matchSubjectTokens_nil_eq_true.mpr rfl, hne,
        (List.nil_append subject).symm⟩
    · rintro ⟨M, T, hM, hT, heq⟩
      have hM' : M = [] := matchSubjectTokens_nil_eq_true.mp hM
      have hsub : subject = T := by rw [heq, hM', List.nil_append]
      exact matchSubjectTokens_gt_eq_true.mpr (by rw [hsub]; exact hT)
  | cons p ps ih =>
    obtain ⟨hsp, hvalid'⟩ := validSubscribeTokens_cons_of_append_gt hvalid
    rw [List.cons_append]
    cases subject with
    | nil =>
      constructor
      · intro h
        simp [matchSubjectTokens] at h
      · rintro ⟨M, T, hM, hT, heq⟩
        have hnil : M ++ T = [] := heq.symm
        obtain ⟨rfl, rfl⟩ := List.append_eq_nil_iff.mp hnil
        exact absurd rfl hT
    | cons s ss =>
      have hsplit : isToken p = true ∨ (p == "*") = true := by
        simpa only [isSubscribeToken, Bool.or_eq_true] using hsp
      rcases hsplit with htok | hstarEq
      · have hgt : (p == ">") = false := by simp [isToken_ne_gt htok]
        have hstar : (p == "*") = false := by simp [isToken_ne_star htok]
        constructor
        · intro h
          obtain ⟨hps, htl⟩ := (matchSubjectTokens_cons_cons hgt hstar).mp h
          obtain ⟨M', T, hM', hT, heq⟩ := (ih ss hvalid').mp htl
          refine ⟨s :: M', T, ?_, hT, ?_⟩
          · exact (matchSubjectTokens_cons_cons hgt hstar).mpr ⟨hps, hM'⟩
          · rw [heq, List.cons_append]
        · rintro ⟨M, T, hM, hT, heq⟩
          cases M with
          | nil => simp [matchSubjectTokens] at hM
          | cons m ms =>
            obtain ⟨hps, hms⟩ := (matchSubjectTokens_cons_cons hgt hstar).mp hM
            simp only [List.cons_append] at heq
            injection heq with hsm hss
            subst hsm
            exact (matchSubjectTokens_cons_cons hgt hstar).mpr
              ⟨hps, (ih ss hvalid').mpr ⟨ms, T, hms, hT, hss⟩⟩
      · have hpstar : p = "*" := beq_iff_eq.mp hstarEq
        subst hpstar
        constructor
        · intro h
          rw [matchSubjectTokens_cons_star] at h
          obtain ⟨M', T, hM', hT, heq⟩ := (ih ss hvalid').mp h
          exact ⟨s :: M', T, by simpa [matchSubjectTokens_cons_star] using hM', hT,
            by rw [heq, List.cons_append]⟩
        · rintro ⟨M, T, hM, hT, heq⟩
          cases M with
          | nil => simp [matchSubjectTokens] at hM
          | cons m ms =>
            rw [matchSubjectTokens_cons_star] at hM
            simp only [List.cons_append] at heq
            injection heq with hsm hss
            subst hsm
            rw [matchSubjectTokens_cons_star]
            exact (ih ss hvalid').mpr ⟨ms, T, hM, hT, hss⟩

example : matchSubjectTokens (["orders"] ++ [">"]) (["orders"] ++ ["created"]) = true := rfl

example : matchSubjectTokens (["orders"] ++ [">"]) ["orders"] = false := rfl

/-- The generalized statement at a wildcard prefix: the matched prefix is the
concrete subject prefix and the suffix is nonempty. -/
example : matchSubjectTokens (["orders", "*"] ++ [">"]) (["orders", "created", "eu"]) = true :=
  (matchSubjectTokens_greater_iff_suffix ["orders", "*"] ["orders", "created", "eu"] rfl).mpr
    ⟨["orders", "created"], ["eu"], rfl, by simp, rfl⟩

/-- A subscription-valid token list followed by `*` and a final `>` has no `>`
token inside it: a `>` before the end would not be a valid subscribe token. -/
private theorem all_ne_gt_of_valid_star_gt {c : List String}
    (h : validSubscribeTokens (c ++ ["*", ">"]) = true) :
    c.all (fun t => t != ">") = true := by
  induction c with
  | nil => rfl
  | cons p ps ih =>
    have htail : ps ++ ["*", ">"] ≠ [] := by simp
    have hcon : validSubscribeTokens (p :: (ps ++ ["*", ">"])) = true := by
      simpa [List.cons_append] using h
    obtain ⟨hsub, hvalidTail⟩ :=
      validSubscribeTokens_tail (p := p) (ps := ps ++ ["*", ">"]) htail hcon
    have hpgt : p ≠ ">" := by
      rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
      · exact isToken_ne_gt h'
      · rw [h']; decide
    have hps : ps.all (fun t => t != ">") = true := ih hvalidTail
    simp [hpgt, hps]

/-- The two layer interests of a `>` interest match exactly its subjects, at the
token level: `L(«c».*) ∪ L(«c».*.>) = L(«c».>)`.  A subject of the merged
interest matches the prefix and then has a nonempty tail, and a nonempty tail is
either one token — the closed layer — or one token and a nonempty remainder —
the open layer. -/
private theorem matchSubjectTokens_fuse (c : List String)
    (hc : c.all (fun t => t != ">") = true) :
    ∀ s : List String,
      (matchSubjectTokens (c ++ ["*"]) s ||
        matchSubjectTokens (c ++ ["*", ">"]) s) =
      matchSubjectTokens (c ++ [">"]) s := by
  induction c with
  | nil =>
    intro s
    cases s with
    | nil => rfl
    | cons t ts =>
      cases ts with
      | nil => rfl
      | cons u us => rfl
  | cons p ps ih =>
    intro s
    have hc' : ps.all (fun t => t != ">") = true := by
      simp only [List.all_cons, Bool.and_eq_true] at hc
      exact hc.2
    have hpgt : p ≠ ">" := by
      have hp : (p != ">") = true := (List.all_eq_true.mp hc) p (by simp)
      simpa using hp
    cases s with
    | nil => simp [matchSubjectTokens]
    | cons t ts =>
      have hIH := ih hc' ts
      by_cases hstar : p = "*"
      · rw [hstar]
        simp [matchSubjectTokens, hIH]
      · by_cases hpt : p = t
        · rw [← hpt]
          simp [matchSubjectTokens, hpgt, hstar, hIH]
        · have hstarb : (p == "*") = false := beq_eq_false_iff_ne.mpr hstar
          have hptb : (p == t) = false := beq_eq_false_iff_ne.mpr hpt
          have hpgtb : (p == ">") = false := beq_eq_false_iff_ne.mpr hpgt
          simp [matchSubjectTokens, hpgtb, hstarb, hptb]

/-- The fusion language identity in implication form, over token lists. -/
private theorem matchSubjectTokens_fuse_iff {c : List String}
    (hvalid : validSubscribeTokens (c ++ ["*", ">"]) = true) (s : List String) :
    (matchSubjectTokens (c ++ ["*"]) s = true ∨
      matchSubjectTokens (c ++ ["*", ">"]) s = true) ↔
      matchSubjectTokens (c ++ [">"]) s = true := by
  have hc := all_ne_gt_of_valid_star_gt hvalid
  have h := matchSubjectTokens_fuse c hc s
  rw [← h]
  simp

/-- The first unequal token decides: `>` ranks below `*`, which ranks below an
ordinary literal; equal tokens recurse, and equal-rank or identical patterns are
not more specific. -/
private def patternTokensMoreSpecific (left right : List String) : Bool :=
  match left with
  | [] => false
  | l :: ls =>
    match right with
    | [] => false
    | r :: rs =>
      if l == r then patternTokensMoreSpecific ls rs
      else if l == ">" then false
      else if r == ">" then true
      else if l == "*" then false
      else if r == "*" then true
      else false

/-- `left` is more specific than `right` for `subject` when both match it and the
token comparison prefers `left`. -/
private def moreSpecific (left right subject : String) : Prop :=
  subjectMatches left subject ∧
    subjectMatches right subject ∧
    patternTokensMoreSpecific (splitTokens left) (splitTokens right) = true

example : moreSpecific "orders.created" "orders.*" "orders.created" := by
  unfold moreSpecific
  exact ⟨subjectMatches_exact_of_publish "orders.created" rfl, ⟨rfl, rfl, rfl⟩, rfl⟩

/-- The specificity rank of a pattern token: an ordinary literal outranks `*`,
which outranks the final-token `>`. -/
private def tokenRank (t : String) : Nat :=
  if t == ">" then 0 else if t == "*" then 1 else 2

/-- The token comparison applied once at a first difference: an ordinary literal
beats `*`, which beats `>`. -/
private def tokenLtChain (a b : String) : Bool :=
  if a == ">" then false
  else if b == ">" then true
  else if a == "*" then false
  else if b == "*" then true
  else false

private theorem tokenRank_gt : tokenRank ">" = 0 := by simp [tokenRank]

private theorem tokenRank_star : tokenRank "*" = 1 := by simp [tokenRank]

private theorem tokenRank_of_ne {t : String} (hgt : t ≠ ">") (hstar : t ≠ "*") :
    tokenRank t = 2 := by
  simp [tokenRank, hgt, hstar]

/-- Distinct heads compare by their ranks, and equal heads recurse. -/
private theorem patternTokensMoreSpecific_cons_cons_of_ne {a b : String} {as bs : List String}
    (hne : a ≠ b) :
    patternTokensMoreSpecific (a :: as) (b :: bs) = tokenLtChain a b := by
  have hb : (a == b) = false := by simp [hne]
  simp [patternTokensMoreSpecific, tokenLtChain, hb]

/-- The single-step token comparison is exactly the rank comparison. -/
private theorem tokenLtChain_eq_true_iff (a b : String) :
    tokenLtChain a b = true ↔ tokenRank b < tokenRank a := by
  by_cases hagt : a = ">"
  · subst hagt
    simp [tokenLtChain, tokenRank_gt]
  by_cases hastar : a = "*"
  · subst hastar
    by_cases hbgt : b = ">"
    · subst hbgt
      simp [tokenLtChain, tokenRank_gt, tokenRank_star] <;> omega
    by_cases hbstar : b = "*"
    · subst hbstar
      simp [tokenLtChain, tokenRank_star]
    have hbord : tokenRank b = 2 := tokenRank_of_ne hbgt hbstar
    simp [tokenLtChain, hbgt, hbord, tokenRank_star] <;> omega
  by_cases hbgt2 : b = ">"
  · subst hbgt2
    simp [tokenLtChain, hagt, tokenRank_gt, tokenRank_of_ne hagt hastar] <;> omega
  by_cases hbstar2 : b = "*"
  · subst hbstar2
    simp [tokenLtChain, hagt, hastar, tokenRank_star, tokenRank_of_ne hagt hastar] <;> omega
  have hbord2 : tokenRank b = 2 := tokenRank_of_ne hbgt2 hbstar2
  simp [tokenLtChain, hagt, hastar, hbgt2, hbstar2, hbord2, tokenRank_of_ne hagt hastar] <;> omega

/-- The token first-difference order is transitive: two strict comparisons chain
into a strict comparison of the outer lists. -/
private theorem patternTokensMoreSpecific_trans :
    ∀ (l m r : List String),
      patternTokensMoreSpecific l m = true →
        patternTokensMoreSpecific m r = true →
          patternTokensMoreSpecific l r = true := by
  intro l
  induction l with
  | nil =>
    intro m r hlm _
    simp [patternTokensMoreSpecific] at hlm
  | cons a as ih =>
    intro m r hlm hmr
    cases m with
    | nil => simp [patternTokensMoreSpecific] at hlm
    | cons b bs =>
      cases r with
      | nil => simp [patternTokensMoreSpecific] at hmr
      | cons c cs =>
        by_cases hab : a = b
        · have hlm' : patternTokensMoreSpecific as bs = true := by
            simpa [patternTokensMoreSpecific, hab] using hlm
          by_cases hbc : b = c
          · have hmr' : patternTokensMoreSpecific bs cs = true := by
              simpa [patternTokensMoreSpecific, hbc] using hmr
            have hac : a = c := by rw [hab, hbc]
            simpa [patternTokensMoreSpecific, hac] using ih bs cs hlm' hmr'
          · have hhead : tokenLtChain b c = true := by
              rw [patternTokensMoreSpecific_cons_cons_of_ne hbc] at hmr
              exact hmr
            have hrank : tokenRank c < tokenRank b :=
              (tokenLtChain_eq_true_iff b c).mp hhead
            have hneac : a ≠ c := by
              intro h
              exact hbc (by rw [← hab, ← h])
            have hgoal : tokenLtChain a c = true := by
              apply (tokenLtChain_eq_true_iff a c).mpr
              rw [hab]
              exact hrank
            rw [patternTokensMoreSpecific_cons_cons_of_ne hneac]
            exact hgoal
        · have hhead : tokenLtChain a b = true := by
            rw [patternTokensMoreSpecific_cons_cons_of_ne hab] at hlm
            exact hlm
          have hrank : tokenRank b < tokenRank a :=
            (tokenLtChain_eq_true_iff a b).mp hhead
          by_cases hbc : b = c
          · have hnec : a ≠ c := by
              intro h
              exact hab (by rw [hbc]; exact h)
            have hgoal : tokenLtChain a c = true := by
              rw [← hbc]
              exact hhead
            rw [patternTokensMoreSpecific_cons_cons_of_ne hnec]
            exact hgoal
          · have hhead2 : tokenLtChain b c = true := by
              rw [patternTokensMoreSpecific_cons_cons_of_ne hbc] at hmr
              exact hmr
            have hrank2 : tokenRank c < tokenRank b :=
              (tokenLtChain_eq_true_iff b c).mp hhead2
            have hneac : a ≠ c := by
              intro h
              rw [h] at hrank
              exact absurd hrank (Nat.lt_asymm hrank2)
            have hgoal : tokenLtChain a c = true := by
              apply (tokenLtChain_eq_true_iff a c).mpr
              exact Nat.lt_trans hrank2 hrank
            rw [patternTokensMoreSpecific_cons_cons_of_ne hneac]
            exact hgoal

/-- Comparing a token list with itself steps through the equal tokens and reaches
the empty comparison, which is not more specific. -/
private theorem patternTokensMoreSpecific_irrefl (ts : List String) :
    patternTokensMoreSpecific ts ts = false := by
  induction ts with
  | nil => rfl
  | cons t ts ih =>
    simp [patternTokensMoreSpecific, ih]

/-- Specificity is irreflexive: a pattern is never more specific than itself for
the same subject, because equal tokens recurse to the empty comparison and the
empty comparison is not more specific. -/
theorem moreSpecific_irrefl (pattern subject : String) : ¬ moreSpecific pattern pattern subject := by
  intro h
  obtain ⟨-, -, htok⟩ := h
  rw [patternTokensMoreSpecific_irrefl (splitTokens pattern)] at htok
  exact absurd htok (by decide)

/-- The `*` pattern is not more specific than itself on a subject it matches. -/
example : ¬ moreSpecific "orders.*" "orders.*" "orders.created" := by
  intro h
  obtain ⟨-, -, htok⟩ := h
  rw [patternTokensMoreSpecific_irrefl (splitTokens "orders.*")] at htok
  exact absurd htok (by decide)

/-- Specificity is transitive: if `first` is more specific than `second` and
`second` than `third` for the same subject, then `first` is more specific than
`third` for that subject. -/
theorem moreSpecific_trans (first second third subject : String)
    (hfirst : moreSpecific first second subject)
    (hsecond : moreSpecific second third subject) :
    moreSpecific first third subject := by
  obtain ⟨h1, -, htok1⟩ := hfirst
  obtain ⟨-, h3, htok2⟩ := hsecond
  exact ⟨h1, h3,
    patternTokensMoreSpecific_trans (splitTokens first) (splitTokens second)
      (splitTokens third) htok1 htok2⟩

/-- The planned chain: `orders.created` outranks `orders.*`, which outranks
`orders.>`, for the subject `orders.created`. -/
example :
    moreSpecific "orders.created" "orders.*" "orders.created" ∧
      moreSpecific "orders.*" "orders.>" "orders.created" ∧
      moreSpecific "orders.created" "orders.>" "orders.created" := by
  unfold moreSpecific subjectMatches
  decide

/-- Rejoin split character pieces with periods, mirroring `splitChars`. -/
private def joinPieces : List (List Char) → List Char
  | [] => []
  | [t] => t
  | t :: u :: us => t ++ ['.'] ++ joinPieces (u :: us)

/-- Rejoining the pieces recovers the characters they were split from. -/
private theorem joinPieces_splitChars : ∀ (cs : List Char), joinPieces (splitChars cs) = cs := by
  intro cs
  induction cs with
  | nil => rfl
  | cons c cs ih =>
    by_cases hc : c = '.'
    · subst hc
      cases cs with
      | nil => rfl
      | cons d ds =>
        have hsp : splitChars ('.' :: d :: ds) = [] :: splitChars (d :: ds) := by
          simp [splitChars]
        rw [hsp]
        have hne : splitChars (d :: ds) ≠ [] := by
          intro h
          exact absurd (eq_nil_of_splitChars_eq_nil h) (by simp)
        cases hsp2 : splitChars (d :: ds) with
        | nil => exact absurd hsp2 hne
        | cons t ts =>
          have ih' : joinPieces (t :: ts) = d :: ds := by
            rw [← hsp2]
            exact ih
          simp only [joinPieces]
          rw [ih']
          simp
    · cases hsp : splitChars cs with
      | nil =>
        have hcs : cs = [] := eq_nil_of_splitChars_eq_nil hsp
        subst hcs
        have hsp0 : splitChars (c :: []) = [[c]] := by simp [splitChars, hc]
        rw [hsp0]
        rfl
      | cons t ts =>
        have hsp' : splitChars (c :: cs) = (c :: t) :: ts := by
          simp [splitChars, hc, hsp]
        rw [hsp']
        have ih' : joinPieces (t :: ts) = cs := by
          rw [← hsp]
          exact ih
        cases ts with
        | nil =>
          have ih'' : t = cs := by
            simpa [joinPieces] using ih'
          simp only [joinPieces]
          rw [ih'']
        | cons u us =>
          have ih'' : t ++ ['.'] ++ joinPieces (u :: us) = cs := by
            rw [← ih']
            simp only [joinPieces]
          simp only [joinPieces]
          rw [List.cons_append, List.cons_append]
          rw [ih'']

/-- Two strings with the same token list are the same string. -/
private theorem splitTokens_injective {s t : String} (h : splitTokens s = splitTokens t) : s = t := by
  have h2 : splitChars s.toList = splitChars t.toList := by
    have hmap := congrArg (List.map String.toList) h
    simpa [splitTokens, List.map_map, Function.comp_def, String.toList_ofList] using hmap
  have h3 : s.toList = t.toList := by
    have hjoin := congrArg joinPieces h2
    simpa [joinPieces_splitChars] using hjoin
  exact String.toList_inj.mp h3

/-- A matching cons pattern decomposes by its head token: a final `>`, a `*`, or
an ordinary token equal to the subject's head. -/
private theorem matchSubjectTokens_cons_decomp {p : String} {ps : List String} {t : String}
    {ts : List String} (h : matchSubjectTokens (p :: ps) (t :: ts) = true) :
    (p = ">" ∧ ps = []) ∨
      (p = "*" ∧ matchSubjectTokens ps ts = true) ∨
      (p ≠ ">" ∧ p ≠ "*" ∧ (p == t) = true ∧ matchSubjectTokens ps ts = true) := by
  by_cases hpgt : p = ">"
  · subst hpgt
    left
    refine ⟨rfl, ?_⟩
    have h0 := h
    simp only [matchSubjectTokens] at h0
    cases ps with
    | nil => rfl
    | cons q qs => simp at h0
  · by_cases hpstar : p = "*"
    · subst hpstar
      right; left
      refine ⟨rfl, ?_⟩
      have h0 := h
      simpa [matchSubjectTokens] using h0
    · right; right
      refine ⟨hpgt, hpstar, ?_, ?_⟩
      · have h0 := h
        simp only [matchSubjectTokens] at h0
        simp [hpgt, hpstar, Bool.and_eq_true] at h0
        exact beq_iff_eq.mpr h0.1
      · have h0 := h
        simp only [matchSubjectTokens] at h0
        simp [hpgt, hpstar, Bool.and_eq_true] at h0
        exact h0.2

/-- Two patterns matching one subject are comparable: equal token lists, or one
token comparison is strictly more specific (by the rank order). -/
private theorem patternTokensMoreSpecific_total_of_match :
    ∀ (l r T : List String),
      matchSubjectTokens l T = true →
        matchSubjectTokens r T = true →
          l = r ∨ patternTokensMoreSpecific l r = true ∨ patternTokensMoreSpecific r l = true := by
  intro l
  induction l with
  | nil =>
    intro r T hl hr
    have hT : T = [] := matchSubjectTokens_nil_eq_true.mp hl
    subst hT
    have hr' : r = [] := matchSubjectTokens_nil_right hr
    subst hr'
    exact Or.inl rfl
  | cons a as ih =>
    intro r T hl hr
    cases r with
    | nil =>
      have hT : T = [] := matchSubjectTokens_nil_eq_true.mp hr
      subst hT
      simp [matchSubjectTokens] at hl
    | cons b bs =>
      cases T with
      | nil => simp [matchSubjectTokens] at hl
      | cons t ts =>
        rcases matchSubjectTokens_cons_decomp hl with ⟨ha, has⟩ | ⟨ha, hla⟩ | ⟨hagt, hastar, hat, hla⟩
        · subst ha
          subst has
          rcases matchSubjectTokens_cons_decomp hr with ⟨hb, hbs⟩ | ⟨hb, hlb⟩ | ⟨hbgt, hbstar, hbt, hlb⟩
          · subst hb
            subst hbs
            exact Or.inl rfl
          · subst hb
            exact Or.inr (Or.inr (by simp [patternTokensMoreSpecific]))
          · exact Or.inr (Or.inr (by simp [patternTokensMoreSpecific, hbgt]))
        · subst ha
          rcases matchSubjectTokens_cons_decomp hr with ⟨hb, hbs⟩ | ⟨hb, hlb⟩ | ⟨hbgt, hbstar, hbt, hlb⟩
          · subst hb
            subst hbs
            exact Or.inr (Or.inl (by simp [patternTokensMoreSpecific]))
          · subst hb
            rcases ih bs ts hla hlb with heq | hf | hr'
            · exact Or.inl (by rw [heq])
            · exact Or.inr (Or.inl (by simpa [patternTokensMoreSpecific] using hf))
            · exact Or.inr (Or.inr (by simpa [patternTokensMoreSpecific] using hr'))
          · exact Or.inr (Or.inr (by simp [patternTokensMoreSpecific, hbgt, hbstar]))
        · rcases matchSubjectTokens_cons_decomp hr with ⟨hb, hbs⟩ | ⟨hb, hlb⟩ | ⟨hbgt, hbstar, hbt, hlb⟩
          · subst hb
            subst hbs
            exact Or.inr (Or.inl (by simp [patternTokensMoreSpecific, hagt]))
          · subst hb
            exact Or.inr (Or.inl (by simp [patternTokensMoreSpecific, hagt, hastar]))
          · have hab : a = b := by
              rw [beq_iff_eq.mp hat, beq_iff_eq.mp hbt]
            subst hab
            rcases ih bs ts hla hlb with heq | hf | hr'
            · exact Or.inl (by rw [heq])
            · exact Or.inr (Or.inl (by simpa [patternTokensMoreSpecific] using hf))
            · exact Or.inr (Or.inr (by simpa [patternTokensMoreSpecific] using hr'))

/-- Matching patterns are comparable for their shared subject: they are the same
pattern, or one is more specific than the other. -/
theorem moreSpecific_total (left right subject : String)
    (hleft : subjectMatches left subject)
    (hright : subjectMatches right subject) :
    left = right ∨ moreSpecific left right subject ∨ moreSpecific right left subject := by
  rcases patternTokensMoreSpecific_total_of_match (splitTokens left) (splitTokens right)
      (splitTokens subject) hleft.2.2 hright.2.2 with heq | hf | hr'
  · exact Or.inl (splitTokens_injective heq)
  · exact Or.inr (Or.inl ⟨hleft, hright, hf⟩)
  · exact Or.inr (Or.inr ⟨hright, hleft, hr'⟩)

/-- The tie case: a pattern is comparable with itself on a subject it matches,
through the left equality. -/
example :
    "orders.created" = "orders.created" ∨
      moreSpecific "orders.created" "orders.created" "orders.created" ∨
      moreSpecific "orders.created" "orders.created" "orders.created" := by
  exact moreSpecific_total "orders.created" "orders.created" "orders.created"
    (subjectMatches_exact_of_publish "orders.created" rfl)
    (subjectMatches_exact_of_publish "orders.created" rfl)

/-- The strict case, as `moreSpecific_total` returns it: the two patterns differ,
`orders.created` outranks `orders.*` for the subject, and the reverse branch
stays in the disjunction. -/
example :
    "orders.created" = "orders.*" ∨
      moreSpecific "orders.created" "orders.*" "orders.created" ∨
      moreSpecific "orders.*" "orders.created" "orders.created" := by
  exact moreSpecific_total "orders.created" "orders.*" "orders.created"
    (subjectMatches_exact_of_publish "orders.created" rfl)
    ⟨rfl, rfl, rfl⟩

/-- A pattern matching the exact subject's token list, unless it is that list
itself, compares strictly less specific than the list. -/
private theorem exactTokens_moreSpecific :
    ∀ (S P : List String),
      (∀ t ∈ S, isToken t = true) →
        matchSubjectTokens P S = true →
          P ≠ S → patternTokensMoreSpecific S P = true := by
  intro S
  induction S with
  | nil =>
    intro P hvalid hmatchP hne
    exact absurd (matchSubjectTokens_nil_right hmatchP) hne
  | cons s ss ih =>
    intro P hvalid hmatchP hne
    have hs : isToken s = true := hvalid s (by simp)
    have hss : ∀ t ∈ ss, isToken t = true := fun t ht => hvalid t (by simp [ht])
    cases P with
    | nil =>
      have hnil : s :: ss = [] := matchSubjectTokens_nil_eq_true.mp hmatchP
      exact absurd hnil (by simp)
    | cons p ps =>
      rcases matchSubjectTokens_cons_decomp hmatchP with ⟨hp, hps⟩ | ⟨hp, hps⟩ | ⟨hpgt, hpstar, hpt, hps⟩
      · subst hp
        subst hps
        simp [patternTokensMoreSpecific, isToken_ne_gt hs]
      · subst hp
        simp [patternTokensMoreSpecific, isToken_ne_gt hs, isToken_ne_star hs]
      · have hps' : p = s := beq_iff_eq.mp hpt
        subst hps'
        have hne' : ps ≠ ss := by
          intro h
          exact hne (by rw [h])
        have ih' : patternTokensMoreSpecific ss ps = true := ih ps hss hps hne'
        simpa [patternTokensMoreSpecific] using ih'

/-- A non-identical matching pattern is less specific than the exact subject:
the exact pattern outranks any other pattern that matches the subject. -/
theorem exactPattern_moreSpecific_than_other (subject pattern : String)
    (hsubject : isPublishSubject subject = true)
    (hmatch : subjectMatches pattern subject)
    (hne : pattern ≠ subject) :
    moreSpecific subject pattern subject := by
  refine ⟨subjectMatches_exact_of_publish subject hsubject, hmatch, ?_⟩
  exact exactTokens_moreSpecific (splitTokens subject) (splitTokens pattern)
    (all_isToken_of_isPublishSubject hsubject) hmatch.2.2
    (fun h => hne (splitTokens_injective h))

/-- The concrete instance: the exact pattern outranks the wildcard `orders.*`
on `orders.created`. -/
example : moreSpecific "orders.created" "orders.*" "orders.created" := by
  exact exactPattern_moreSpecific_than_other "orders.created" "orders.*" rfl ⟨rfl, rfl, rfl⟩
    (by decide)

/-- Two patterns have the same specificity for one subject when both match it and
neither is more specific than the other. -/
private def sameSpecificity (left right subject : String) : Prop :=
  subjectMatches left subject ∧ subjectMatches right subject ∧
    ¬ moreSpecific left right subject ∧ ¬ moreSpecific right left subject

/-- The `*` pattern has the same specificity as itself on a subject it matches. -/
example : sameSpecificity "orders.*" "orders.*" "orders.created" := by
  exact ⟨⟨rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl⟩, moreSpecific_irrefl "orders.*" "orders.created",
    moreSpecific_irrefl "orders.*" "orders.created"⟩

/-! ## Disjoint-interest cover

The opt-in Dispatcher subscribes to a disjoint interest list whose language
covers every subject the service's handlers match.  The objective is least
over-received subject language: the excess `(⋃ interests) \ (⋃ keys)` must be
least by inclusion, and among the covering interest lists attaining it the
lexicographically least *normal form* under the language/refinement
canonicalization below is chosen.  Interests may be any valid subscription
patterns, not a sublist of the keys.

Among covers with the same least excess, the raw spelling has no least member.
For the key `a.>` the exact cover `["a.>"]` and every refinement
`["a.*", "a.*.>"]`, `["a.*", "a.*.*", "a.*.*.>"]`, … cover the same language and
over-receive nothing, and each refinement sorts strictly lexicographically
smaller, so a spelling-only tie-break has no least cover and would refuse a
service whose excess is already empty.  The tie-break therefore normalizes the
covered language before it compares spellings.

### Normal form

The normal form `coverNormalForm` of an interest list is computed in two steps:

* fusion: while the list holds a closed interest `join(«c» ++ ["*"])` and the
  open interest `join(«c» ++ ["*", ">"])`, replace the pair by
  `join(«c» ++ [">"])`.  The two interests partition the merged one:
  `L(join(«c» ++ ["*"])) ∪ L(join(«c» ++ ["*", ">"])) = L(join(«c» ++ [">"]))`.
  The token-level form is proved as `matchSubjectTokens_fuse_iff`; string
  serialization uses `joinTokens`. For every `tokens` with
  `validSubscribeTokens tokens = true`, the round trip
  `splitTokens (joinTokens tokens) = tokens` is established by
  `splitTokens_joinTokens_of_valid`. Fusion strictly decreases the interest
  count, so it terminates, and it removes exactly the
  length layers that make the spelling chain infinite: `["a.*", "a.*.>"]` and
  `["a.*", "a.*.*", "a.*.*.>"]` both fuse to `["a.>"]`;
* sorting: the fused list is sorted and de-duplicated by `coverSort`.

Two pairwise-disjoint covers with the same covered language are intended to
share one normal form, so the lexicographic comparison is applied to normal
forms, not to the raw candidate spellings.  (The disjointness premise is
necessary: `["a.>", "a.*"]` has the same union language as `["a.>"]` but is not
disjoint and does not fuse to one interest.)  The normal form of `["a.>"]` is
itself, so the exact `>` cover survives.

### Proof obligations

Normalizer language preservation is established by
`coverNormalForm_preserves_language`.  The remaining obligations are stated and
not closed here.

  *NF-canonicity.*  For finite interest lists `I` and `J` over valid
  subscription patterns that are each pairwise disjoint — `interestsDisjoint I
  = true` and `interestsDisjoint J = true`, exactly `candidateCovers`' domain —
  if `I` and `J` have the same publish-subject language, then
  `coverNormalForm I = coverNormalForm J`.

No sortedness premise is needed: `coverNormalForm` sorts and de-duplicates
before fusing, so arbitrary input order normalizes identically — in particular
`["a.*.>", "a.*"]` and `["a.*", "a.*.>"]` both normalize to `["a.>"]`.  The
pairwise-disjoint premise is necessary and the unrestricted claim is false.
`I = ["a.>", "a.*"]` and `J = ["a.>"]` have the same union language because
`L(a.*) ⊆ L(a.>)`, but `I` is not pairwise disjoint (it matches `a.b` twice) and
`coverNormalForm I` keeps two interests, since `a.*` and `a.>` are not a
fusable closed/open layer pair; `coverNormalForm J = ["a.>"]`.  The obligation
is therefore stated only over disjoint covers, which is the only domain the
selector ranks.  A proof still needs fusion to be confluent and to commute with
the sort, and it needs the exact-cover decomposition: every finite disjoint
cover of `L(p)` for a `>`-interest `p` is a layer split of `p`, so fusion
recovers the single coarse interest.  Neither part is established here; the
search below is deterministic, but its output is claimed to be the
lexicographically least *normal form* among the finite candidates, not a proved
normal form of the covered language.

  *Intersection exactness.*  For valid subscription patterns `p` and `q`,
  `patternLanguagesIntersect p q = true ↔
     ∃ subject, isPublishSubject subject = true ∧
       subjectMatches p subject ∧ subjectMatches q subject`,
  and for a list `interests` of valid subscription patterns,
  `interestsDisjoint interests = true ↔
     ∀ p ∈ interests, ∀ q ∈ interests, p ≠ q →
       ¬ ∃ subject, isPublishSubject subject = true ∧
         subjectMatches p subject ∧ subjectMatches q subject`.
  This is the exactness statement for the procedure the disjointness filter and
  the candidate construction actually use.  It parallels the existing statement
  `subjectPatternsOverlap_iff`, which is about the separate
  `subjectPatternsOverlap`/`matchSubjectTokens` procedure, not about
  `patternLanguagesIntersect`.

  *Coverage exactness.*  For a valid subscription pattern `p` and a list
  `interests` of valid subscription patterns,
  `patternCovered p interests = true ↔
     ∀ subject, isPublishSubject subject = true → subjectMatches p subject →
       ∃ i ∈ interests, subjectMatches i subject`.
  The forward direction unwinds `cellCovered`; the reverse direction is the cell
  argument: a fixed-length cell matched by `p` is covered by the union exactly
  when one interest contains the whole cell, because every other interest fixes
  at least one free position to a literal and a **fresh valid token** avoiding
  the finitely many such literals completes the cell.  For a `>`-pattern the
  reverse direction additionally needs the bound/stability lemma: the check runs
  to one length past the longest interest, and longer cells grow only in free
  positions, so a witness at that length lifts to every greater length.  The
  cell argument and the stability bound are unproved.

  *Union and excess exactness.*  From coverage exactness,
  `unionLanguageSubset sub superset = true ↔
     ∀ subject, isPublishSubject subject = true →
       (∃ p ∈ sub, subjectMatches p subject) →
         ∃ q ∈ superset, subjectMatches q subject`,
  and with the over-received language of a cover on keys `keys` defined by
  `overReceivedSubjects keys interests :=
     { subject | isPublishSubject subject = true ∧
         (∃ i ∈ interests, subjectMatches i subject) ∧
         ¬ ∃ k ∈ keys, subjectMatches k subject }`,
  `excessLe keys cover₁ cover₂ = true ↔
     overReceivedSubjects keys cover₁ ⊆ overReceivedSubjects keys cover₂`
  (equivalently `(⋃ cover₁) \ (⋃ keys) ⊆ (⋃ cover₂) \ (⋃ keys)`), with
  `excessEq` the equality and `excessStrict` the strict inclusion of those
  languages.  These are obligations, not current evidence.

  *Candidate exactness.*  `candidateBasis keys` contains only valid subscription
  patterns, and `candidateCovers keys` is exactly the sorted, duplicate-free,
  pairwise-disjoint, covering interest lists over that basis; `leastExcessCandidates`
  and `lexLeastList` then select the least over-received language and its least
  normal form.  This is what carries the `subjectMatches`-level relations of
  the three exactness lemmas to the Bool filters in the search.

The selector's semantic leastness needs this exactness chain together with basis
completeness and canonicity: intersection exactness and coverage exactness give
the union and excess exactness lemmas, so the selector's `excessLe` equals real
`overReceivedSubjects` inclusion and its disjointness test equals real language
disjointness; basis completeness then supplies a least cover when one exists,
and canonicity turns the chosen normal form into the covered language's normal
form.

### Candidate basis, cost and `none`

The candidate space is finite: every sublist of `candidateBasis keys`.  The
basis holds the keys' literal tokens and `*` as token words of length one through
the longest key, plus, when some key ends in `>`, open interests whose prefix is
a token word of length zero through the longest key, filtered to patterns that
share a subject with some key.  Enumerating every sublist is exponential in the
basis size (`2 ^ |basis|`), and each sublist costs a coverage check
`unionLanguageSubset` plus a pairwise disjointness check; this is a search, not
a polynomial algorithm.  Two facts bound the interests a least cover can use: an
interest matching no key subject contributes only excess, so it is absent from a
least cover; and a `>`-free key language is bounded in length, so an interest
longer than the longest key is pure excess.  Together with restricting the
literal alphabet to the keys' literals these motivate the basis; their
sufficiency is the basis-completeness obligation:

  *Basis completeness.*  For every finite disjoint covering interest list `I`
  there is a finite disjoint covering interest list `J`, every token of which is
  `*` or a literal occurring in a key and whose closed-interest length and
  open-prefix length are at most the longest key length, with
  `(⋃ J) \ (⋃ keys) ⊆ (⋃ I) \ (⋃ keys)`.

`none` is the family-level statement: it is returned exactly when
`leastExcessCandidates` finds no least excess language in the finite family —
no covering candidate at all, or minimal candidates with incomparable excess
languages.  It is decided by the excess languages alone, never by spelling or by
the normal form, so a key ending in `>` whose excess is already empty returns
`some ["a.>"]` rather than `none`.  When the family has a least excess language,
the lexicographically least normal form among the candidates attaining it is
returned.  `none` never stands for a size or search limit.  Invalid keys match
nothing and are ignored.

The semantic reading of `none` — that it means no least excess-language cover
exists among *all* valid interest lists — is the following obligation, and it is
not proved here:

  *Semantic correspondence.*  For every finite key list `keys`, a least
  excess-language cover among all finite disjoint covering interest lists exists
  if and only if the finite candidate family has a least excess language; when
  it does, the returned normal form is that cover's normal form.

It needs both basis completeness and NF-canonicity above, and in the
missing-completeness direction the construction can return `none` on a family
that happens to be incomparable while a semantic least exists outside the basis.
That gap is the obligation, not a claim that the family is complete. -/

/-- Lexicographic comparison of character lists. -/
private def coverLexList : List Char → List Char → Bool
  | [], _ => true
  | _ :: _, [] => false
  | a :: as, b :: bs => if a = b then coverLexList as bs else a ≤ b

/-- Lexicographic comparison of strings. -/
def coverLexLe (a b : String) : Bool := coverLexList a.toList b.toList

/-- Insert keeping a sorted, duplicate-free list. -/
private def coverInsert (x : String) (xs : List String) : List String :=
  match xs with
  | [] => [x]
  | y :: ys =>
    if x == y then y :: ys
    else if coverLexLe x y then x :: y :: ys
    else y :: coverInsert x ys

/-- Sort a duplicate-free list lexicographically. -/
def coverSort (xs : List String) : List String :=
  xs.foldr (fun x acc => coverInsert x acc) []

/-- A sorted, duplicate-free interest list. -/
def coverSorted (xs : List String) : Prop :=
  xs.Nodup ∧ xs.Pairwise (fun a b => coverLexLe a b = true)

example : coverSorted ["a", "b"] := ⟨by decide, by decide⟩

/-- Lexicographic character comparison is total. -/
private theorem coverLexList_total (cs ds : List Char) :
    coverLexList cs ds = true ∨ coverLexList ds cs = true := by
  induction cs generalizing ds with
  | nil =>
    left
    simp [coverLexList]
  | cons a as ih =>
    cases ds with
    | nil =>
      right
      simp [coverLexList]
    | cons b bs =>
      simp only [coverLexList]
      by_cases hab : a = b
      · subst hab
        rw [ite_eq_left rfl, ite_eq_left rfl]
        exact ih bs
      · have hba : ¬ b = a := fun h' => hab h'.symm
        rcases Char.le_total a b with h | h
        · left
          rw [ite_eq_right hab, decide_eq_true h]
        · right
          rw [ite_eq_right hba, decide_eq_true h]

example : coverLexList ['b'] ['a'] = true ∨ coverLexList ['a'] ['b'] = true :=
  coverLexList_total ['b'] ['a']

/-- Lexicographic character comparison is antisymmetric. -/
private theorem coverLexList_antisymm {cs ds : List Char} :
    coverLexList cs ds = true → coverLexList ds cs = true → cs = ds := by
  induction cs generalizing ds with
  | nil =>
    intro h1 h2
    cases ds with
    | nil => rfl
    | cons b bs => simp [coverLexList] at h2
  | cons a as ih =>
    intro h1 h2
    cases ds with
    | nil => simp [coverLexList] at h1
    | cons b bs =>
      simp only [coverLexList] at h1 h2
      by_cases hab : a = b
      · subst hab
        rw [ite_eq_left rfl] at h1
        rw [ite_eq_left rfl] at h2
        have htail := ih h1 h2
        rw [htail]
      · have hba : ¬ b = a := fun h' => hab h'.symm
        rw [ite_eq_right hab] at h1
        rw [ite_eq_right hba] at h2
        have hab' : a = b :=
          Char.le_antisymm (of_decide_eq_true h1) (of_decide_eq_true h2)
        exact absurd hab' hab

example : (['a', 'b'] : List Char) = ['a', 'b'] :=
  coverLexList_antisymm (by decide) (by decide)

/-- Lexicographic character comparison is transitive. -/
private theorem coverLexList_trans {cs ds es : List Char} :
    coverLexList cs ds = true → coverLexList ds es = true → coverLexList cs es = true := by
  induction cs generalizing ds es with
  | nil =>
    intro h1 h2
    simp [coverLexList]
  | cons a as ih =>
    intro h1 h2
    cases ds with
    | nil => simp [coverLexList] at h1
    | cons b bs =>
      cases es with
      | nil => simp [coverLexList] at h2
      | cons c cs' =>
        simp only [coverLexList] at h1 h2 ⊢
        by_cases hab : a = b
        · rw [ite_eq_left hab] at h1
          by_cases hbc : b = c
          · rw [ite_eq_left hbc] at h2
            have hac : a = c := hab.trans hbc
            rw [ite_eq_left hac]
            exact ih h1 h2
          · rw [ite_eq_right hbc] at h2
            have hac : a ≠ c := fun h => hbc (hab.symm.trans h)
            rw [ite_eq_right hac]
            exact decide_eq_true (by rw [← hab] at h2; exact of_decide_eq_true h2)
        · rw [ite_eq_right hab] at h1
          have hable : a ≤ b := of_decide_eq_true h1
          by_cases hbc : b = c
          · rw [ite_eq_left hbc] at h2
            have hac : a ≠ c := fun h => hab (h.trans hbc.symm)
            rw [ite_eq_right hac]
            exact decide_eq_true (by rw [hbc] at hable; exact hable)
          · rw [ite_eq_right hbc] at h2
            have hbcle : b ≤ c := of_decide_eq_true h2
            have hac : a ≠ c := by
              intro h
              have hbcle' := hbcle
              rw [← h] at hbcle'
              exact hab (Char.le_antisymm hable hbcle')
            rw [ite_eq_right hac]
            exact decide_eq_true (Char.le_trans hable hbcle)

example : coverLexList ['a'] ['c'] = true :=
  coverLexList_trans (cs := ['a']) (ds := ['b']) (es := ['c']) (by decide) (by decide)

/-- Lexicographic string comparison is total. -/
private theorem coverLexLe_total (a b : String) :
    coverLexLe a b = true ∨ coverLexLe b a = true := by
  have h := coverLexList_total a.toList b.toList
  simpa [coverLexLe] using h

example : coverLexLe "b" "a" = true ∨ coverLexLe "a" "b" = true :=
  coverLexLe_total "b" "a"

/-- Lexicographic string comparison is antisymmetric. -/
theorem coverLexLe_antisymm {a b : String} :
    coverLexLe a b = true → coverLexLe b a = true → a = b := by
  intro h1 h2
  have hlist : a.toList = b.toList :=
    coverLexList_antisymm (cs := a.toList) (ds := b.toList)
      (by simpa [coverLexLe] using h1) (by simpa [coverLexLe] using h2)
  exact String.toList_inj.mp hlist

example : "a" = "a" :=
  coverLexLe_antisymm (by decide) (by decide)

/-- Lexicographic string comparison is transitive. -/
private theorem coverLexLe_trans {a b c : String} :
    coverLexLe a b = true → coverLexLe b c = true → coverLexLe a c = true := by
  intro h1 h2
  have h := coverLexList_trans (cs := a.toList) (ds := b.toList) (es := c.toList)
    (by simpa [coverLexLe] using h1) (by simpa [coverLexLe] using h2)
  simpa [coverLexLe] using h

example : coverLexLe "a" "c" = true :=
  coverLexLe_trans (a := "a") (b := "b") (c := "c") (by decide) (by decide)

/-- Inserting into a sorted, duplicate-free list keeps it sorted and
duplicate-free. -/
private theorem coverInsert_sorted {x : String} {xs : List String}
    (hxs : coverSorted xs) : coverSorted (coverInsert x xs) := by
  have mem_ins_gen : ∀ (l : List String) (z : String),
      z ∈ coverInsert x l ↔ z = x ∨ z ∈ l := by
    intro l
    induction l with
    | nil =>
      intro z
      simp [coverInsert]
    | cons y' ys' ih' =>
      intro z
      simp only [coverInsert]
      by_cases hxy : x == y'
      · rw [ite_eq_left hxy]
        have hx : x = y' := beq_iff_eq.mp hxy
        rw [hx]
        constructor
        · intro hz
          exact Or.inr hz
        · rintro (hz | hz)
          · exact List.mem_cons.mpr (Or.inl hz)
          · exact hz
      · rw [ite_eq_right hxy]
        by_cases hle : coverLexLe x y'
        · rw [ite_eq_left hle]
          constructor
          · intro hz
            rcases List.mem_cons.mp hz with hz | hz
            · exact Or.inl hz
            · exact Or.inr hz
          · rintro (hz | hz)
            · exact List.mem_cons.mpr (Or.inl hz)
            · exact List.mem_cons.mpr (Or.inr hz)
        · rw [ite_eq_right hle]
          rw [List.mem_cons, List.mem_cons, ih' z]
          constructor
          · rintro (hz | hz | hz)
            · exact Or.inr (Or.inl hz)
            · exact Or.inl hz
            · exact Or.inr (Or.inr hz)
          · rintro (hz | hz | hz)
            · exact Or.inr (Or.inl hz)
            · exact Or.inl hz
            · exact Or.inr (Or.inr hz)
  revert hxs
  induction xs with
  | nil =>
    intro hxs
    simp [coverInsert, coverSorted]
  | cons y ys ih =>
    intro hxs
    have hnd : (y :: ys).Nodup := hxs.1
    have hpw : (y :: ys).Pairwise (fun a b => coverLexLe a b = true) := hxs.2
    simp only [coverInsert]
    by_cases hxy : x == y
    · rw [ite_eq_left hxy]
      exact hxs
    · rw [ite_eq_right hxy]
      by_cases hle : coverLexLe x y
      · rw [ite_eq_left hle]
        have hxne : x ≠ y := fun h => hxy (beq_iff_eq.mpr h)
        refine ⟨?_, ?_⟩
        · rw [List.nodup_cons]
          refine ⟨?_, hnd⟩
          intro hxmem
          rcases List.mem_cons.mp hxmem with hxy' | hxys
          · exact hxne hxy'
          · exact hxne (coverLexLe_antisymm hle (List.rel_of_pairwise_cons hpw hxys))
        · rw [List.pairwise_cons]
          refine ⟨?_, hpw⟩
          intro z hz
          rcases List.mem_cons.mp hz with hzy | hzys
          · rw [hzy]
            exact hle
          · exact coverLexLe_trans hle (List.rel_of_pairwise_cons hpw hzys)
      · rw [ite_eq_right hle]
        have hxne : x ≠ y := fun h => hxy (beq_iff_eq.mpr h)
        have hy_not_ys : y ∉ ys := (List.nodup_cons.mp hnd).1
        have hys_nd : ys.Nodup := (List.nodup_cons.mp hnd).2
        have hys_pw : ys.Pairwise (fun a b => coverLexLe a b = true) :=
          (List.pairwise_cons.mp hpw).2
        have hins : coverSorted (coverInsert x ys) := ih ⟨hys_nd, hys_pw⟩
        have hyx : coverLexLe y x = true := by
          rcases coverLexLe_total x y with h | h
          · exact absurd h hle
          · exact h
        refine ⟨?_, ?_⟩
        · rw [List.nodup_cons]
          refine ⟨?_, hins.1⟩
          intro hymem
          rcases (mem_ins_gen ys y).mp hymem with hyx' | hys'
          · exact hxne hyx'.symm
          · exact hy_not_ys hys'
        · rw [List.pairwise_cons]
          refine ⟨?_, hins.2⟩
          intro z hz
          rcases (mem_ins_gen ys z).mp hz with hzx | hzys
          · rw [hzx]
            exact hyx
          · exact List.rel_of_pairwise_cons hpw hzys

example : coverSorted (coverInsert "b" ["a", "c"]) :=
  coverInsert_sorted (x := "b") ⟨by decide, by decide⟩

/-- Sorting produces a sorted, duplicate-free list. -/
theorem coverSort_sorted (xs : List String) : coverSorted (coverSort xs) := by
  induction xs with
  | nil =>
    simp [coverSorted, coverSort]
  | cons x xs ih =>
    change coverSorted (coverInsert x (coverSort xs))
    exact coverInsert_sorted ih

example : coverSorted (coverSort ["a.*", "a.*.>"]) := coverSort_sorted ["a.*", "a.*.>"]

/-- A sorted, duplicate-free list is a fixed point of sorting. -/
private theorem coverSort_of_sorted {xs : List String} (hxs : coverSorted xs) :
    coverSort xs = xs := by
  induction xs with
  | nil => rfl
  | cons y ys ih =>
    obtain ⟨hnd, hpair⟩ := hxs
    have hys : coverSorted ys :=
      ⟨(List.nodup_cons.mp hnd).2, (List.pairwise_cons.mp hpair).2⟩
    have hy_notin : y ∉ ys := (List.nodup_cons.mp hnd).1
    have hy_le : ∀ z ∈ ys, coverLexLe y z = true := (List.pairwise_cons.mp hpair).1
    change coverInsert y (coverSort ys) = y :: ys
    rw [ih hys]
    cases ys with
    | nil => rfl
    | cons y' ys' =>
      have hyy' : y ≠ y' := fun h => hy_notin (by rw [h]; simp)
      have hle : coverLexLe y y' = true := hy_le y' (by simp)
      simp only [coverInsert]
      have hc : (y == y') = false := beq_eq_false_iff_ne.mpr hyy'
      rw [ite_eq_right (by rw [hc]; decide)]
      rw [ite_eq_left hle]

example : coverSort ["a", "b"] = ["a", "b"] := coverSort_of_sorted ⟨by decide, by decide⟩

/-- Sorting a list is idempotent. -/
theorem coverSort_idempotent (xs : List String) :
    coverSort (coverSort xs) = coverSort xs :=
  coverSort_of_sorted (coverSort_sorted xs)

example : coverSort (coverSort ["a.*", "a.*.>"]) = coverSort ["a.*", "a.*.>"] :=
  coverSort_idempotent ["a.*", "a.*.>"]

/-- The tokens of a pattern before a final-token `>` wildcard. -/
def coverPrefix (p : String) : List String :=
  match (splitTokens p).reverse with
  | ">" :: rest => rest.reverse
  | _ => splitTokens p

/-- Whether the pattern ends in the final-token `>` wildcard. -/
def coverOpen (p : String) : Bool :=
  match (splitTokens p).reverse with
  | ">" :: _ => true
  | _ => false

/-- At one token position, `inner` implies `outer`: `*` imposes nothing, and a
literal is implied only by itself. -/
def tokenImplies (inner outer : String) : Bool :=
  if outer == "*" then true else inner != "*" && inner == outer

/-- Whether every subject of a fixed-length cell is matched by `q`.  A cell is a
token list whose `"*"` positions range over every valid token; a `q` ending in
`>` covers the cell when its prefix is shorter than the cell and implied. -/
def cellInLanguage (cell : List String) (q : String) : Bool :=
  let qp := coverPrefix q
  let lengthOk : Bool :=
    if coverOpen q then decide (qp.length < cell.length)
    else decide (cell.length = (splitTokens q).length)
  lengthOk && (qp.zip cell).all (fun pair => tokenImplies pair.2 pair.1)

/-- Whether two patterns match a common valid publish subject. -/
def patternLanguagesIntersect (p q : String) : Bool :=
  let tp := splitTokens p
  let tq := splitTokens q
  let pp := coverPrefix p
  let pq := coverPrefix q
  let lengthOk : Bool :=
    if coverOpen p then
      if coverOpen q then true else decide (pp.length < tq.length)
    else
      if coverOpen q then decide (pq.length < tp.length)
      else decide (tp.length = tq.length)
  let front : Bool :=
    (pp.zip pq).all (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2)
  lengthOk && front

/-- Whether one interest's language contains the whole fixed-length cell. -/
private def cellCovered (cell : List String) (interests : List String) : Bool :=
  interests.any (fun interest => cellInLanguage cell interest)

/-- Whether every subject matched by `p` is matched by some interest.

A fixed-length cell is covered by a finite union of patterns exactly when one of
them contains it: every other pattern fixes at least one free cell position to
a literal, and finitely many forbidden literals still leave a valid token at
each free position.  A `>`-pattern is checked length by length; beyond the
longest interest the cell grows only in free positions, so the check stabilizes
and is taken one length past the longest interest. -/
def patternCovered (p : String) (interests : List String) : Bool :=
  let pp := coverPrefix p
  if coverOpen p then
    let longest := interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0
    let bound := Nat.max (pp.length + 1) (longest + 1)
    (List.range (bound - pp.length)).all (fun k =>
      cellCovered (pp ++ List.replicate (k + 1) "*") interests)
  else
    cellCovered (splitTokens p) interests

/-- Whether every subject matched by a pattern of `sub` is matched by a pattern
of `superset`. -/
private def unionLanguageSubset (sub superset : List String) : Bool :=
  sub.all (fun p => patternCovered p superset)

/-- The over-received language of `cover₁` is contained in that of `cover₂`:
`(⋃ cover₁) \ (⋃ keys) ⊆ (⋃ cover₂) \ (⋃ keys)`, which holds exactly when `⋃
cover₁ ⊆ ⋃ cover₂ ∪ ⋃ keys`. -/
private def excessLe (keys cover₁ cover₂ : List String) : Bool :=
  unionLanguageSubset cover₁ (cover₂ ++ keys)

/-- `cover₁` over-receives a proper subset of what `cover₂` over-receives. -/
private def excessStrict (keys cover₁ cover₂ : List String) : Bool :=
  excessLe keys cover₁ cover₂ && !excessLe keys cover₂ cover₁

/-- The two covers over-receive the same subject language. -/
private def excessEq (keys cover₁ cover₂ : List String) : Bool :=
  excessLe keys cover₁ cover₂ && excessLe keys cover₂ cover₁

/-- Whether the interests match no common subject pairwise.  Duplicate entries
match each other and are refused. -/
def interestsDisjoint : List String → Bool
  | [] => true
  | p :: ps => ps.all (fun q => !patternLanguagesIntersect p q) && interestsDisjoint ps

/-- The literal tokens occurring in the keys. -/
private def keyLiterals (keys : List String) : List String :=
  (keys.foldr (fun p acc => splitTokens p ++ acc) []).filter
    (fun t => t != "*" && t != ">")

/-- Every token list of one length over an alphabet, in the alphabet's order. -/
private def wordsOfLength (alphabet : List String) : Nat → List (List String)
  | 0 => [[]]
  | n + 1 => (wordsOfLength alphabet n).flatMap (fun w => alphabet.map (fun t => w ++ [t]))

/-- Join tokens with periods, the inverse of `splitTokens` on valid patterns. -/
def joinTokens : List String → String
  | [] => ""
  | [t] => t
  | t :: rest => t ++ "." ++ joinTokens rest

/-- A subscribe token is not the empty string. -/
private theorem isSubscribeToken_ne_empty {t : String} (h : isSubscribeToken t = true) :
    t ≠ "" := by
  rcases isToken_or_star_of_isSubscribeToken h with h' | h'
  · intro hnil
    rw [hnil] at h'
    simp [isToken] at h'
  · rw [h']
    decide

/-- The character list of a subscribe token is nonempty. -/
private theorem isSubscribeToken_toList_ne_nil {t : String} (h : isSubscribeToken t = true) :
    t.toList ≠ [] := by
  intro hnil
  exact isSubscribeToken_ne_empty h (String.toList_eq_nil_iff.mp hnil)

/-- No character of a subscribe token is the period, the separator the join
inserts. -/
private theorem isSubscribeToken_ne_dot {t : String} (h : isSubscribeToken t = true) :
    ∀ c ∈ t.toList, c ≠ '.' := by
  intro c hc
  rcases isToken_or_star_of_isSubscribeToken h with h' | h'
  · have hall : t.toList.all isTokenChar = true := by
      have h'' := h'
      simp only [isToken, Bool.and_eq_true] at h''
      exact h''.2
    have hchar : isTokenChar c = true := (List.all_eq_true.mp hall) c hc
    exact (of_decide_eq_true hchar).2.2.1
  · rw [h'] at hc
    have hlist : (("*" : String).toList) = ['*'] := by decide
    rw [hlist] at hc
    have hc' : c = '*' := List.mem_singleton.mp hc
    rw [hc']
    decide

/-- The final `>` wildcard is pattern-only and never a publish token, but its
character list is nonempty, which is all the join/split round trip needs. -/
private theorem gt_toList_ne_nil : (">" : String).toList ≠ [] := by
  decide

/-- The final `>` wildcard contains no period, so joining it introduces the
separator only at the join, never inside the token. -/
private theorem gt_ne_dot : ∀ c ∈ (">" : String).toList, c ≠ '.' := by
  intro c hc
  have hlist : ((">" : String).toList) = ['>'] := by decide
  rw [hlist] at hc
  have hc' : c = '>' := List.mem_singleton.mp hc
  rw [hc']
  decide

/-- The one-step cons equation of `splitChars`, specialized to a head that is not
the period: the tail's own split is matched on directly. -/
private theorem splitChars_cons_of_ne_dot {c : Char} {cs : List Char} (hc : c ≠ '.') :
    splitChars (c :: cs) =
      (match splitChars cs with
       | [] => [[c]]
       | t :: ts => (c :: t) :: ts) := by
  conv =>
    lhs
    unfold splitChars
  simp [hc]

/-- A nonempty character list without a period splits into itself alone. -/
private theorem splitChars_of_no_dot {cs : List Char} (hne : cs ≠ [])
    (hdot : ∀ c ∈ cs, c ≠ '.') : splitChars cs = [cs] := by
  induction cs with
  | nil => exact absurd rfl hne
  | cons c cs ih =>
    have hc : c ≠ '.' := hdot c (by simp)
    have htail : ∀ c' ∈ cs, c' ≠ '.' := fun c' hc' => hdot c' (by simp [hc'])
    cases cs with
    | nil =>
      rw [splitChars_cons_of_ne_dot hc]
      rfl
    | cons d ds =>
      have hsplit : splitChars (d :: ds) = [d :: ds] := ih (by simp) htail
      show splitChars (c :: d :: ds) = [c :: d :: ds]
      rw [splitChars_cons_of_ne_dot hc, hsplit]

/-- A nonempty period-free character list followed by a period and a nonempty
tail splits into the list itself and the tail's own split. -/
private theorem splitChars_append_dot {cs ds : List Char} (hne : cs ≠ [])
    (hdot : ∀ c ∈ cs, c ≠ '.') (hds : ds ≠ []) :
    splitChars (cs ++ '.' :: ds) = cs :: splitChars ds := by
  induction cs with
  | nil => exact absurd rfl hne
  | cons c cs ih =>
    have hc : c ≠ '.' := hdot c (by simp)
    have htail : ∀ c' ∈ cs, c' ≠ '.' := fun c' hc' => hdot c' (by simp [hc'])
    cases cs with
    | nil =>
      show splitChars (c :: '.' :: ds) = [c] :: splitChars ds
      rw [splitChars_cons_of_ne_dot hc]
      simp [splitChars, hds]
    | cons d ds' =>
      have hsplit : splitChars ((d :: ds') ++ '.' :: ds) = (d :: ds') :: splitChars ds :=
        ih (by simp) htail
      show splitChars (c :: ((d :: ds') ++ '.' :: ds)) = (c :: d :: ds') :: splitChars ds
      rw [splitChars_cons_of_ne_dot hc, hsplit]

/-- Joining a nonempty valid subscription token list yields a nonempty
character list. -/
private theorem joinTokens_toList_ne_nil_of_valid (tokens : List String)
    (hvalid : validSubscribeTokens tokens = true) (hne : tokens ≠ []) :
    (joinTokens tokens).toList ≠ [] := by
  induction tokens with
  | nil => exact absurd rfl hne
  | cons t ts ih =>
    cases ts with
    | nil =>
      have hlast : isSubscribeToken t = true ∨ t = ">" := by
        have h' := hvalid
        simp only [validSubscribeTokens, Bool.or_eq_true, beq_iff_eq] at h'
        exact h'
      simp only [joinTokens]
      rcases hlast with hsub | hgt
      · exact isSubscribeToken_toList_ne_nil hsub
      · rw [hgt]
        exact gt_toList_ne_nil
    | cons r rs =>
      have htail_ne : (r :: rs) ≠ [] := by simp
      obtain ⟨hsub, _hvalid_tail⟩ :=
        validSubscribeTokens_tail (p := t) (ps := r :: rs) htail_ne hvalid
      have htn : t.toList ≠ [] := isSubscribeToken_toList_ne_nil hsub
      have hjoin : joinTokens (t :: r :: rs) = t ++ "." ++ joinTokens (r :: rs) := by
        simp only [joinTokens]
      rw [hjoin]
      intro hnil
      rw [String.toList_append, String.toList_append, List.append_assoc] at hnil
      exact htn (List.append_eq_nil_iff.mp hnil).1

/-- Joining valid subscription tokens with periods and splitting the result
recovers the exact token list.  Tokens may be `*` wildcards, and a final `>` is
pattern-only and never a publish token, but it contains no period and is
nonempty, so the join/split round trip still recovers it as a token. -/
theorem splitTokens_joinTokens_of_valid (tokens : List String) (hvalid : validSubscribeTokens tokens = true) : splitTokens (joinTokens tokens) = tokens := by
  induction tokens with
  | nil => rfl
  | cons t ts ih =>
    cases ts with
    | nil =>
      have hlast : isSubscribeToken t = true ∨ t = ">" := by
        have h' := hvalid
        simp only [validSubscribeTokens, Bool.or_eq_true, beq_iff_eq] at h'
        exact h'
      have htne : t.toList ≠ [] := by
        rcases hlast with hsub | hgt
        · exact isSubscribeToken_toList_ne_nil hsub
        · rw [hgt]; exact gt_toList_ne_nil
      have hdot : ∀ c ∈ t.toList, c ≠ '.' := by
        rcases hlast with hsub | hgt
        · exact isSubscribeToken_ne_dot hsub
        · rw [hgt]; exact gt_ne_dot
      have hsplit : splitChars t.toList = [t.toList] := splitChars_of_no_dot htne hdot
      simp [splitTokens, joinTokens, hsplit]
    | cons r rs =>
      have htail_ne : (r :: rs) ≠ [] := by simp
      obtain ⟨hsub, hvalid_tail⟩ :=
        validSubscribeTokens_tail (p := t) (ps := r :: rs) htail_ne hvalid
      have htne : t.toList ≠ [] := isSubscribeToken_toList_ne_nil hsub
      have hdot : ∀ c ∈ t.toList, c ≠ '.' := isSubscribeToken_ne_dot hsub
      have hds : (joinTokens (r :: rs)).toList ≠ [] :=
        joinTokens_toList_ne_nil_of_valid (r :: rs) hvalid_tail (by simp)
      have ih' : splitTokens (joinTokens (r :: rs)) = r :: rs := ih hvalid_tail
      have hjoin : joinTokens (t :: r :: rs) = t ++ "." ++ joinTokens (r :: rs) := by
        simp only [joinTokens]
      have hlist : (t ++ "." ++ joinTokens (r :: rs)).toList
          = t.toList ++ '.' :: (joinTokens (r :: rs)).toList := by
        rw [String.toList_append, String.toList_append, List.append_assoc]
        rfl
      rw [splitTokens, hjoin, hlist, splitChars_append_dot htne hdot hds]
      simp only [List.map_cons, String.ofList_toList]
      change t :: splitTokens (joinTokens (r :: rs)) = t :: r :: rs
      rw [ih']

/-- The round trip recovers the wildcard subscription `orders.*`. -/
example : splitTokens (joinTokens ["orders", "*"]) = ["orders", "*"] :=
  splitTokens_joinTokens_of_valid ["orders", "*"] (by decide)

/-- The round trip recovers the final-`>` pattern `orders.*.>`. -/
example : splitTokens (joinTokens ["orders", "*", ">"]) = ["orders", "*", ">"] :=
  splitTokens_joinTokens_of_valid ["orders", "*", ">"] (by decide)

/-- The round trip recovers the literal `orders.created`. -/
example : splitTokens (joinTokens ["orders", "created"]) = ["orders", "created"] :=
  splitTokens_joinTokens_of_valid ["orders", "created"] (by decide)

/-- A valid subscription pattern equals the result of joining its token split. -/
theorem joinTokens_splitTokens_of_valid {p : String}
    (hp : isSubscribeSubject p = true) : joinTokens (splitTokens p) = p := by
  apply splitTokens_injective
  exact splitTokens_joinTokens_of_valid (splitTokens p) hp

example : joinTokens (splitTokens "orders.*") = "orders.*" :=
  joinTokens_splitTokens_of_valid (by decide)

/-- Remove duplicate strings, keeping the last occurrence. -/
private def coverDedupStrings : List String → List String
  | [] => []
  | x :: xs => if xs.contains x then coverDedupStrings xs else x :: coverDedupStrings xs

/-- The finite candidate basis: the keys' literal tokens and `*` as token words
of length one through the longest key, plus — when some key ends in `>` — open
interests whose prefixes are words of length zero through the longest key,
keeping patterns that match some key subject, sorted and duplicate-free.

The exclusion of `>` interests for a `>`-free key set and the length bound are
argued in the section comment.  Basis completeness is stated there and is not
proved: for every finite disjoint covering interest list `I` there is a finite
disjoint covering interest list `J` over these tokens and bounds with
`(⋃ J) \ (⋃ keys) ⊆ (⋃ I) \ (⋃ keys)`.  Should that be false, the search below
could miss a cheaper cover; it is complete for this finite basis, not certified
complete for all valid patterns. -/
private def candidateBasis (keys : List String) : List String :=
  let letters := "*" :: coverDedupStrings (keyLiterals keys)
  let longest := keys.foldl (fun m k => Nat.max m (splitTokens k).length) 1
  let closed := (List.range longest).flatMap (fun i =>
    (wordsOfLength letters (i + 1)).map joinTokens)
  let opened :=
    if keys.any coverOpen then
      (List.range (longest + 1)).flatMap (fun i =>
        (wordsOfLength letters i).map (fun w => joinTokens (w ++ [">"])))
    else []
  coverSort ((closed ++ opened).filter (fun p => keys.any (fun k => patternLanguagesIntersect p k)))

/-- Every sublist of a list. -/
private def sublists : List α → List (List α)
  | [] => [[]]
  | x :: xs => (sublists xs).map (fun ys => x :: ys) ++ sublists xs

/-- Every normalized pairwise-disjoint covering sublist of the basis. -/
private def candidateCovers (keys : List String) : List (List String) :=
  ((sublists (candidateBasis keys)).map coverSort).filter (fun interests =>
    unionLanguageSubset keys interests && interestsDisjoint interests)

/-- The fusion of a closed interest `join(«c» ++ ["*"])` with the open interest
`join(«c» ++ ["*", ">"])`, giving `join(«c» ++ [">"])`.  Returns `none` for any
other pair, in particular when the closed interest's last token is not `*`. -/
def coverFuse (q r : String) : Option String :=
  match (splitTokens q).reverse, (splitTokens r).reverse with
  | "*" :: cq, ">" :: "*" :: cr =>
    if cq = cr then some (joinTokens (cq.reverse ++ [">"])) else none
  | _, _ => none

/-- Try to fuse `q` with one later entry, returning the list with the fused
interest in place of the pair. -/
def coverFuseWith (q : String) : List String → Option (List String)
  | [] => none
  | r :: rs =>
    match coverFuse q r with
    | some m => some (m :: rs)
    | none => (coverFuseWith q rs).map (fun t => r :: t)

/-- One fusion rewrite over a list, trying the leftmost pair first. -/
def coverFuseOne : List String → Option (List String)
  | [] => none
  | q :: qs =>
    match coverFuseWith q qs with
    | some rest => some rest
    | none => (coverFuseOne qs).map (fun t => q :: t)

/-- Iterate fusion.  Each rewrite replaces two interests by one, so the list
length decreases and is enough fuel; the result has no fusable pair. -/
def coverFuseAll : Nat → List String → List String
  | 0, xs => xs
  | n + 1, xs =>
    match coverFuseOne xs with
    | some ys => coverFuseAll n ys
    | none => xs

/-- The normal form of a cover: sort and de-duplicate, fuse the length layers
that distinguish equal-language spellings, then sort again.  Sorting before
fusion makes the result independent of the input order: `["a.*.>", "a.*"]` and
`["a.*", "a.*.>"]` both normalize to `["a.>"]`, while a left-to-right fusion of
the unsorted pair would miss the reversed one. The token-level equality for
fusion is given by `matchSubjectTokens_fuse_iff`; string-level preservation of
the full normalizer is the separate property stated below. The examples
`["a.*", "a.*.>"]` and `["a.*", "a.*.*", "a.*.*.>"]` both normalize to
`["a.>"]`. That the normal form depends only on the covered language — with no
sortedness premise on the input — is the NF-canonicity obligation stated in
the section comment. -/
def coverNormalForm (xs : List String) : List String :=
  let ys := coverSort xs
  coverSort (coverFuseAll ys.length ys)

theorem coverFuse_spec {q r m : String} (h : coverFuse q r = some m) :
    ∃ c : List String, splitTokens q = c ++ ["*"] ∧ splitTokens r = c ++ ["*", ">"] ∧ m = joinTokens (c ++ [">"]) := by
  cases hq : (splitTokens q).reverse with
  | nil => simp [coverFuse, hq] at h
  | cons a qtail =>
    cases hr : (splitTokens r).reverse with
    | nil => simp [coverFuse, hq, hr] at h
    | cons b rtail =>
      simp only [coverFuse, hq, hr] at h
      by_cases ha : a = "*"
      · rw [ha] at h
        by_cases hb : b = ">"
        · rw [hb] at h
          cases rtail with
          | nil => simp at h
          | cons c cr =>
            by_cases hc : c = "*"
            · rw [hc] at h
              split at h
              · rename_i hqeq hreq
                injection hqeq with _ hcq
                injection hreq with _ htail
                injection htail with _ hcr
                rw [← hcq] at h
                rw [← hcr] at h
                split at h
                · rename_i hif
                  injection h with hm
                  refine ⟨qtail.reverse, ?_, ?_, ?_⟩
                  · rw [ha] at hq
                    have hrev := congrArg List.reverse hq
                    rw [List.reverse_reverse, List.reverse_cons] at hrev
                    exact hrev
                  · rw [hb, hc] at hr
                    have hrev := congrArg List.reverse hr
                    rw [List.reverse_reverse, List.reverse_cons, List.reverse_cons] at hrev
                    rw [← hif] at hrev
                    rw [hrev, List.append_assoc]
                    rfl
                  · exact hm.symm
                · simp at h
              · simp at h
            · simp [hc] at h
        · simp [hb] at h
      · simp [ha] at h

/-- Character-list comparison ignores a shared prefix. -/
private theorem coverLexList_append_prefix (p xs ys : List Char) :
    coverLexList (p ++ xs) (p ++ ys) = coverLexList xs ys := by
  induction p with
  | nil => rfl
  | cons c p ih =>
    simp only [List.cons_append, coverLexList]
    simpa using ih

/-- `String.toList` of the period separator. -/
private theorem toList_period : ("." : String).toList = ['.'] := by decide

/-- Appending a token to a nonempty token list puts a period and that token's
characters after the joined prefix. -/
private theorem joinTokens_toList_append_singleton {c : List String}
    (hc : c ≠ []) (t : String) :
    (joinTokens (c ++ [t])).toList =
      (joinTokens c).toList ++ '.' :: t.toList := by
  cases c with
  | nil => exact absurd rfl hc
  | cons x xs =>
    cases xs with
    | nil =>
      simp [joinTokens]
    | cons y ys =>
      simp only [List.cons_append, joinTokens, String.toList_append]
      have ih := joinTokens_toList_append_singleton (c := y :: ys) (by simp) t
      simp only [List.cons_append] at ih
      rw [ih]
      simp only [List.append_assoc]

/-- The characters of a joined token list are its pieces rejoined with periods. -/
private theorem joinTokens_map_ofList_toList (xs : List (List Char)) :
    (joinTokens (xs.map String.ofList)).toList = joinPieces xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    cases xs with
    | nil =>
      exact String.toList_ofList
    | cons y ys =>
      have hJ : joinTokens ((x :: y :: ys).map String.ofList) =
          String.ofList x ++ "." ++ joinTokens ((y :: ys).map String.ofList) := by
        simp only [List.map_cons, joinTokens]
      rw [hJ, String.toList_append, String.toList_append, String.toList_ofList,
        toList_period, ih]
      simp only [joinPieces]

/-- Joining the tokens split from any string recovers that string: the split and
the join are inverses on all strings, not only on valid subscription patterns. -/
private theorem joinTokens_splitTokens_general (s : String) : joinTokens (splitTokens s) = s := by
  have hmap : joinTokens ((splitChars s.toList).map String.ofList) =
      String.ofList (joinPieces (splitChars s.toList)) := by
    apply String.toList_inj.mp
    rw [joinTokens_map_ofList_toList, String.toList_ofList]
  unfold splitTokens
  rw [hmap, joinPieces_splitChars, String.ofList_toList]

/-- The fused pattern `join(«c» ++ [">"])` is lexicographically at least the
closed layer `join(«c» ++ ["*"])` it replaces. -/
private theorem coverLexLe_joinTokens_star {c : List String} :
    coverLexLe (joinTokens (c ++ ["*"])) (joinTokens (c ++ [">"])) = true := by
  by_cases hc : c = []
  · subst hc
    decide
  · have hstar := joinTokens_toList_append_singleton (c := c) hc "*"
    have hgt := joinTokens_toList_append_singleton (c := c) hc ">"
    show coverLexList (joinTokens (c ++ ["*"])).toList
      (joinTokens (c ++ [">"])).toList = true
    rw [hstar, hgt, coverLexList_append_prefix]
    decide

/-- The fused pattern `join(«c» ++ [">"])` is lexicographically at least the
open layer `join(«c» ++ ["*", ">"])` it replaces. -/
private theorem coverLexLe_joinTokens_starGt {c : List String} :
    coverLexLe (joinTokens (c ++ ["*", ">"])) (joinTokens (c ++ [">"])) = true := by
  by_cases hc : c = []
  · subst hc
    decide
  · have hassoc : c ++ ["*", ">"] = (c ++ ["*"]) ++ [">"] := by simp
    have hstar := joinTokens_toList_append_singleton (c := c) hc "*"
    have hgt := joinTokens_toList_append_singleton (c := c) hc ">"
    have hstargt := joinTokens_toList_append_singleton (c := c ++ ["*"]) (by simp) ">"
    show coverLexList (joinTokens (c ++ ["*", ">"])).toList
      (joinTokens (c ++ [">"])).toList = true
    rw [hassoc, hstargt, hstar, hgt, List.append_assoc, coverLexList_append_prefix]
    decide

/-- Fusion bounds both of its inputs by the fused pattern lexicographically: if
`coverFuse q r = some m`, then `m` is at least `q` and at least `r` in
`coverLexList` order.  The fused pattern extends the shared prefix, so the
comparison is decided by the wildcard layer alone. -/
theorem coverFuse_le_fused {q r m : String} (h : coverFuse q r = some m) :
    coverLexLe q m = true ∧ coverLexLe r m = true := by
  obtain ⟨c, hq, hr, hm⟩ := coverFuse_spec h
  refine ⟨?_, ?_⟩
  · rw [← joinTokens_splitTokens_general q, hq, hm]
    exact coverLexLe_joinTokens_star
  · rw [← joinTokens_splitTokens_general r, hr, hm]
    exact coverLexLe_joinTokens_starGt

example : coverLexLe "a.*" "a.>" = true ∧ coverLexLe "a.*.>" "a.>" = true :=
  coverFuse_le_fused (by decide)

/-- The closed input of a fusable pair precedes the open input lexicographically. -/
theorem coverFuse_le_inputs {q r m : String} (h : coverFuse q r = some m) :
    coverLexLe q r = true := by
  have hgt : (">" : String).toList = ['>'] := by decide
  obtain ⟨c, hq, hr, _⟩ := coverFuse_spec h
  rw [← joinTokens_splitTokens_general q, hq,
      ← joinTokens_splitTokens_general r, hr]
  have hassoc : c ++ ["*", ">"] = (c ++ ["*"]) ++ [">"] := by simp
  have hstar := joinTokens_toList_append_singleton (c := c ++ ["*"]) (by simp) ">"
  show coverLexList (joinTokens (c ++ ["*"])).toList
      (joinTokens (c ++ ["*", ">"])).toList = true
  rw [hassoc, hstar, hgt]
  have hpref := coverLexList_append_prefix (p := (joinTokens (c ++ ["*"])).toList)
      (xs := []) (ys := ['.', '>'])
  rw [List.append_nil] at hpref
  exact hpref

example : coverLexLe "a.*" "a.*.>" = true :=
  coverFuse_le_inputs (m := "a.>") (by decide)

/-- Dropping the inserted `*` from a subscription-valid list that keeps the
final `>` leaves a subscription-valid list. -/
private theorem validSubscribeTokens_of_append_gt {c : List String}
    (h : validSubscribeTokens (c ++ ["*", ">"]) = true) :
    validSubscribeTokens (c ++ [">"]) = true := by
  induction c with
  | nil =>
    simp only [List.nil_append, validSubscribeTokens, Bool.and_eq_true] at h
    exact h.2
  | cons t ts ih =>
    have htail_ne : ts ++ ["*", ">"] ≠ [] := by simp
    have hcon : validSubscribeTokens (t :: (ts ++ ["*", ">"])) = true := by
      simpa [List.cons_append] using h
    obtain ⟨hsub, hvalid_tail⟩ :=
      validSubscribeTokens_tail (p := t) (ps := ts ++ ["*", ">"]) htail_ne hcon
    have ih' : validSubscribeTokens (ts ++ [">"]) = true := ih hvalid_tail
    simp [validSubscribeTokens, hsub, ih']

/-- A fused interest is a valid subscription pattern when its two parts are. -/
private theorem coverFuse_valid {q r m : String}
    (_hq : isSubscribeSubject q = true) (hr : isSubscribeSubject r = true)
    (h : coverFuse q r = some m) : isSubscribeSubject m = true := by
  obtain ⟨c, _hqt, hrt, hm⟩ := coverFuse_spec h
  have hstar_gt : validSubscribeTokens (c ++ ["*", ">"]) = true := by
    rw [← hrt]
    exact hr
  have hgt : validSubscribeTokens (c ++ [">"]) = true := validSubscribeTokens_of_append_gt hstar_gt
  rw [isSubscribeSubject, hm, splitTokens_joinTokens_of_valid (c ++ [">"]) hgt]
  exact hgt

/-- The two fused interests and their fused interest match exactly the same
valid publish subjects. -/
private theorem coverFuse_language {q r m : String}
    (hq : isSubscribeSubject q = true) (hr : isSubscribeSubject r = true)
    (hfuse : coverFuse q r = some m)
    (subject : String) (hsub : isPublishSubject subject = true) :
    (subjectMatches q subject ∨ subjectMatches r subject) ↔ subjectMatches m subject := by
  obtain ⟨c, hqt, hrt, hm⟩ := coverFuse_spec hfuse
  have hstar_gt : validSubscribeTokens (c ++ ["*", ">"]) = true := by
    rw [← hrt]
    exact hr
  have hgt : validSubscribeTokens (c ++ [">"]) = true := validSubscribeTokens_of_append_gt hstar_gt
  have hmSub : isSubscribeSubject m = true := coverFuse_valid hq hr hfuse
  have hmSplit : splitTokens m = c ++ [">"] := by
    rw [hm, splitTokens_joinTokens_of_valid (c ++ [">"]) hgt]
  have key := matchSubjectTokens_fuse_iff hstar_gt (splitTokens subject)
  simpa only [subjectMatches, hq, hr, hmSub, hsub, hqt, hrt, hmSplit, true_and] using key

/-- Inverting one `coverFuseWith` step: the tail is the original list with the
matched element replaced by the fused interest. -/
private theorem coverFuseWith_spec {q : String} {rs rest : List String}
    (h : coverFuseWith q rs = some rest) :
    ∃ r m pre post, coverFuse q r = some m ∧
      rs = pre ++ r :: post ∧ rest = pre ++ m :: post := by
  revert rest
  induction rs with
  | nil =>
    intro rest h
    simp [coverFuseWith] at h
  | cons r rs ih =>
    intro rest h
    cases hf : coverFuse q r with
    | some m =>
      simp only [coverFuseWith, hf] at h
      injection h with hrest
      exact ⟨r, m, [], rs, hf, rfl, by simpa using hrest.symm⟩
    | none =>
      simp only [coverFuseWith, hf] at h
      rw [Option.map_eq_some_iff] at h
      obtain ⟨t, ht, hrest⟩ := h
      obtain ⟨r', m, pre, post, hf', hrs, hrest'⟩ := ih (rest := t) ht
      exact ⟨r', m, r :: pre, post, hf', by simp [hrs], by simp [← hrest, hrest']⟩

/-- Inverting one `coverFuseOne` rewrite: an earlier interest and a later one
are replaced by their fusion. -/
theorem coverFuseOne_spec {xs ys : List String}
    (h : coverFuseOne xs = some ys) :
    ∃ q r m pre mid post, coverFuse q r = some m ∧
      xs = pre ++ q :: mid ++ r :: post ∧ ys = pre ++ mid ++ m :: post := by
  revert ys
  induction xs with
  | nil =>
    intro ys h
    simp [coverFuseOne] at h
  | cons q qs ih =>
    intro ys h
    cases hf : coverFuseWith q qs with
    | some rest =>
      simp only [coverFuseOne, hf] at h
      injection h with hys
      obtain ⟨r, m, pre, post, hfuse, hrs, hrest⟩ := coverFuseWith_spec hf
      refine ⟨q, r, m, [], pre, post, hfuse, ?_, ?_⟩
      · simp [hrs]
      · simp [← hys, hrest]
    | none =>
      simp only [coverFuseOne, hf] at h
      rw [Option.map_eq_some_iff] at h
      obtain ⟨t, ht, hys⟩ := h
      obtain ⟨q', r, m, pre, mid, post, hfuse, hxs, hys'⟩ := ih (ys := t) ht
      refine ⟨q', r, m, q :: pre, mid, post, hfuse, ?_, ?_⟩
      · simp [hxs]
      · simp [← hys, hys', List.cons_append]

/-- Replacing a fused pair by its fusion preserves the existence of a member
satisfying a predicate that is equivalent on the pair and the fusion. -/
private theorem exists_mem_replace {P : String → Prop} {pre mid post : List String}
    {q r m : String} (hm : P m ↔ P q ∨ P r) :
    (∃ y, y ∈ pre ++ mid ++ m :: post ∧ P y) ↔
      (∃ x, x ∈ pre ++ q :: mid ++ r :: post ∧ P x) := by
  grind

/-- One fusion step keeps every interest a valid subscription pattern. -/
private theorem coverFuseOne_valid {xs ys : List String}
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true) (h : coverFuseOne xs = some ys) :
    ∀ y ∈ ys, isSubscribeSubject y = true := by
  obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec h
  have hq : isSubscribeSubject q = true := by
    exact hvalid q (by rw [hxs]; simp)
  have hr : isSubscribeSubject r = true := by
    exact hvalid r (by rw [hxs]; simp)
  have hm : isSubscribeSubject m = true := coverFuse_valid hq hr hfuse
  intro y hy
  rw [hys] at hy
  by_cases hym : y = m
  · rw [hym]; exact hm
  · have hyx : y ∈ xs := by
      rw [hxs]
      grind
    exact hvalid y hyx

/-- One fusion step preserves the matched valid publish subjects. -/
theorem coverFuseOne_language {xs ys : List String}
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true) (h : coverFuseOne xs = some ys)
    (subject : String) (hsub : isPublishSubject subject = true) :
    (∃ y, y ∈ ys ∧ subjectMatches y subject) ↔
      (∃ x, x ∈ xs ∧ subjectMatches x subject) := by
  obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec h
  have hq : isSubscribeSubject q = true := hvalid q (by rw [hxs]; simp)
  have hr : isSubscribeSubject r = true := hvalid r (by rw [hxs]; simp)
  have hm : subjectMatches m subject ↔
      subjectMatches q subject ∨ subjectMatches r subject :=
    (coverFuse_language hq hr hfuse subject hsub).symm
  rw [hxs, hys]
  exact exists_mem_replace hm

/-- Iterated fusion keeps every interest a valid subscription pattern. -/
theorem coverFuseAll_valid (n : Nat) (xs : List String)
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true) :
    ∀ y ∈ coverFuseAll n xs, isSubscribeSubject y = true := by
  induction n generalizing xs with
  | zero => simpa [coverFuseAll] using hvalid
  | succ n ih =>
    simp only [coverFuseAll]
    split
    · rename_i ys hf
      exact ih ys (coverFuseOne_valid hvalid hf)
    · exact hvalid

/-- Iterated fusion preserves the matched valid publish subjects. -/
theorem coverFuseAll_language (n : Nat) (xs : List String)
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true) (subject : String)
    (hsub : isPublishSubject subject = true) :
    (∃ y, y ∈ coverFuseAll n xs ∧ subjectMatches y subject) ↔
      (∃ x, x ∈ xs ∧ subjectMatches x subject) := by
  induction n generalizing xs with
  | zero => simp [coverFuseAll]
  | succ n ih =>
    simp only [coverFuseAll]
    split
    · rename_i ys hf
      have hvy := coverFuseOne_valid hvalid hf
      exact (ih ys hvy).trans (coverFuseOne_language hvalid hf subject hsub)
    · rfl

/-- Membership is preserved by sorted insertion. -/
private theorem mem_coverInsert {x y : String} {ys : List String} :
    y ∈ coverInsert x ys ↔ y = x ∨ y ∈ ys := by
  induction ys with
  | nil => simp [coverInsert]
  | cons z zs ih =>
    unfold coverInsert
    split <;> grind

/-- Membership is preserved by sorting. -/
theorem mem_coverSort {y : String} {xs : List String} :
    y ∈ coverSort xs ↔ y ∈ xs := by
  induction xs with
  | nil => simp [coverSort]
  | cons x xs ih =>
    show y ∈ coverInsert x (coverSort xs) ↔ y ∈ x :: xs
    rw [mem_coverInsert, ih, List.mem_cons]

/-- Sorting preserves the existence of a member satisfying a predicate. -/
theorem exists_mem_coverSort {xs : List String} {P : String → Prop} :
    (∃ x, x ∈ coverSort xs ∧ P x) ↔ (∃ x, x ∈ xs ∧ P x) := by
  constructor
  · rintro ⟨x, hx, hPx⟩; exact ⟨x, mem_coverSort.mp hx, hPx⟩
  · rintro ⟨x, hx, hPx⟩; exact ⟨x, mem_coverSort.mpr hx, hPx⟩

/-- Sorting depends only on the membership of the list. -/
theorem coverSort_eq_of_mem_iff {xs ys : List String}
    (h : ∀ p, p ∈ xs ↔ p ∈ ys) : coverSort xs = coverSort ys := by
  have sorted_eq_of_mem : ∀ (l m : List String), coverSorted l → coverSorted m →
      (∀ p, p ∈ l ↔ p ∈ m) → l = m := by
    intro l
    induction l with
    | nil =>
      intro m hl hm hmem
      cases m with
      | nil => rfl
      | cons b ms =>
        have hbm : b ∈ b :: ms := by simp
        have hb0 : b ∈ ([] : List String) := (hmem b).mpr hbm
        simp at hb0
    | cons a as ih =>
      intro m hl hm hmem
      cases m with
      | nil =>
        have ha0 : a ∈ ([] : List String) := (hmem a).mp (by simp)
        simp at ha0
      | cons b ms =>
        obtain ⟨hnd_l, hpair_l⟩ := hl
        obtain ⟨hnd_m, hpair_m⟩ := hm
        have ha_in_m : a ∈ b :: ms := (hmem a).mp (by simp)
        have hb_in_l : b ∈ a :: as := (hmem b).mpr (by simp)
        have hb_le_a : coverLexLe b a = true := by
          rcases List.mem_cons.mp ha_in_m with hab | hams
          · rw [hab]
            rcases coverLexLe_total b b with h' | h'
            · exact h'
            · exact h'
          · exact (List.pairwise_cons.mp hpair_m).1 a hams
        have ha_le_b : coverLexLe a b = true := by
          rcases List.mem_cons.mp hb_in_l with hba | hbl
          · rw [hba]
            rcases coverLexLe_total a a with h' | h'
            · exact h'
            · exact h'
          · exact (List.pairwise_cons.mp hpair_l).1 b hbl
        have hab : a = b := coverLexLe_antisymm ha_le_b hb_le_a
        have ha_not_as : a ∉ as := (List.nodup_cons.mp hnd_l).1
        have hb_not_ms : b ∉ ms := (List.nodup_cons.mp hnd_m).1
        have hmem_tail : ∀ p, p ∈ as ↔ p ∈ ms := by
          intro p
          constructor
          · intro hpa
            have hpm : p ∈ b :: ms := (hmem p).mp (by rw [List.mem_cons]; exact Or.inr hpa)
            rcases List.mem_cons.mp hpm with hpb | hpms
            · exact absurd ((hpb.trans hab.symm) ▸ hpa) ha_not_as
            · exact hpms
          · intro hpm
            have hpl : p ∈ a :: as := (hmem p).mpr (by rw [List.mem_cons]; exact Or.inr hpm)
            rcases List.mem_cons.mp hpl with hpa' | hpas
            · exact absurd ((hpa'.trans hab) ▸ hpm) hb_not_ms
            · exact hpas
        have htails : as = ms :=
          ih ms ⟨(List.nodup_cons.mp hnd_l).2, (List.pairwise_cons.mp hpair_l).2⟩
            ⟨(List.nodup_cons.mp hnd_m).2, (List.pairwise_cons.mp hpair_m).2⟩ hmem_tail
        rw [hab, htails]
  have hmemS : ∀ p, p ∈ coverSort xs ↔ p ∈ coverSort ys := by
    intro p
    rw [mem_coverSort, mem_coverSort]
    exact h p
  exact sorted_eq_of_mem (coverSort xs) (coverSort ys)
    (coverSort_sorted xs) (coverSort_sorted ys) hmemS

example : coverSort ["a.*", "a.*.>"] = coverSort ["a.*.>", "a.*"] :=
  coverSort_eq_of_mem_iff (fun p => by
    simp only [List.mem_cons, List.not_mem_nil, or_false]
    constructor
    · rintro (rfl | rfl) <;> simp
    · rintro (rfl | rfl) <;> simp)

/-- The intersection Boolean is symmetric in its two patterns. -/
private theorem patternLanguagesIntersect_comm (p q : String) :
    patternLanguagesIntersect p q = patternLanguagesIntersect q p := by
  have hf : ∀ a b : String,
      (a == "*" || b == "*" || a == b) = (b == "*" || a == "*" || b == a) := by
    intro a b
    by_cases ha : a = "*"
    · subst ha
      by_cases hb : b = "*"
      · subst hb; simp
      · simp
    · by_cases hb : b = "*"
      · subst hb; simp
      · have hab : (a == b) = (b == a) := by
          by_cases heq : a = b
          · rw [beq_iff_eq.mpr heq, beq_iff_eq.mpr heq.symm]
          · have h1 : (a == b) = false := beq_eq_false_iff_ne.mpr heq
            have h2 : (b == a) = false := beq_eq_false_iff_ne.mpr (fun h => heq h.symm)
            rw [h1, h2]
        have hfa : (a == "*") = false := beq_eq_false_iff_ne.mpr ha
        have hfb : (b == "*") = false := beq_eq_false_iff_ne.mpr hb
        rw [hfa, hfb, hab]
  have hzip : ∀ (l m : List String),
      (l.zip m).all (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) =
      (m.zip l).all (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) := by
    intro l
    induction l with
    | nil =>
      intro m
      cases m <;> rfl
    | cons a as ih =>
      intro m
      cases m with
      | nil => rfl
      | cons b bs =>
        simp only [List.zip_cons_cons, List.all_cons]
        rw [hf a b, ih bs]
  simp only [patternLanguagesIntersect]
  by_cases hp : coverOpen p = true
  · by_cases hq : coverOpen q = true
    · simp [hp, hq, hzip]
    · simp [hp, hq, hzip]
  · by_cases hq : coverOpen q = true
    · simp [hp, hq, hzip]
    · simp [hp, hq, hzip, eq_comm]

example : patternLanguagesIntersect "a.*" "a.*.>" = patternLanguagesIntersect "a.*.>" "a.*" :=
  patternLanguagesIntersect_comm "a.*" "a.*.>"

/-- Sorting preserves pairwise disjointness. -/
theorem coverSort_disjoint {xs : List String}
    (h : interestsDisjoint xs = true) : interestsDisjoint (coverSort xs) = true := by
  have hpair : ∀ (l : List String), interestsDisjoint l = true →
      ∀ p ∈ l, ∀ q ∈ l, p ≠ q → patternLanguagesIntersect p q = false := by
    intro l
    induction l with
    | nil =>
      intro _ p hp
      simp at hp
    | cons x xs ih =>
      intro hd p hp q hq hpq
      simp only [interestsDisjoint] at hd
      rw [Bool.and_eq_true] at hd
      obtain ⟨hall, hrec⟩ := hd
      rcases List.mem_cons.mp hp with hpx0 | hpx
      · rw [hpx0]
        rcases List.mem_cons.mp hq with hxq | hqx
        · exact absurd (hpx0.trans hxq.symm) hpq
        · have hq' : (!patternLanguagesIntersect x q) = true :=
            List.all_eq_true.mp hall q hqx
          simpa using hq'
      · rcases List.mem_cons.mp hq with hxq | hqx
        · have hp' : (!patternLanguagesIntersect x p) = true :=
            List.all_eq_true.mp hall p hpx
          have hfx : patternLanguagesIntersect x p = false := by
            simpa using hp'
          rw [hxq]
          rw [patternLanguagesIntersect_comm p x]
          exact hfx
        · exact ih hrec p hpx q hqx hpq
  have hdisj : ∀ (l : List String), l.Nodup →
      (∀ p ∈ l, ∀ q ∈ l, p ≠ q → patternLanguagesIntersect p q = false) →
      interestsDisjoint l = true := by
    intro l
    induction l with
    | nil => intro _ _; rfl
    | cons x xs ih =>
      intro hnd hpairwise
      have hnd_xs : xs.Nodup := (List.nodup_cons.mp hnd).2
      have hx_notin : x ∉ xs := (List.nodup_cons.mp hnd).1
      change (xs.all (fun q => !patternLanguagesIntersect x q) && interestsDisjoint xs) = true
      rw [Bool.and_eq_true]
      constructor
      · rw [List.all_eq_true]
        intro q hq
        have hxq : x ≠ q := fun h' => hx_notin (h' ▸ hq)
        have hfalse := hpairwise x (by simp) q (by simp [hq]) hxq
        rw [hfalse]
        decide
      · exact ih hnd_xs (fun p hp q hq hpq =>
          hpairwise p (by simp [hp]) q (by simp [hq]) hpq)
  have hnd : (coverSort xs).Nodup := (coverSort_sorted xs).1
  refine hdisj (coverSort xs) hnd ?_
  intro p hp q hq hpq
  exact hpair xs h p (mem_coverSort.mp hp) q (mem_coverSort.mp hq) hpq

example : interestsDisjoint (coverSort ["a.*", "a.*.>"]) = true :=
  coverSort_disjoint (by decide)

/-- Normalizing a valid interest list preserves exactly the valid publish
subjects it matches. -/
theorem coverNormalForm_preserves_language (interests : List String) (hvalid : ∀ interest ∈ interests, isSubscribeSubject interest = true) : ∀ subject, isPublishSubject subject = true → ((∃ interest, interest ∈ interests ∧ subjectMatches interest subject) ↔ (∃ interest, interest ∈ coverNormalForm interests ∧ subjectMatches interest subject)) := by
  intro subject hsub
  have hvalidSort : ∀ x ∈ coverSort interests, isSubscribeSubject x = true := by
    intro x hx; exact hvalid x (mem_coverSort.mp hx)
  have h1 : (∃ x, x ∈ coverSort interests ∧ subjectMatches x subject) ↔
      (∃ x, x ∈ interests ∧ subjectMatches x subject) := exists_mem_coverSort
  have h2 : (∃ y, y ∈ coverFuseAll (coverSort interests).length (coverSort interests) ∧
        subjectMatches y subject) ↔
      (∃ x, x ∈ coverSort interests ∧ subjectMatches x subject) :=
    coverFuseAll_language (coverSort interests).length (coverSort interests) hvalidSort subject hsub
  have h3 : (∃ z, z ∈ coverSort (coverFuseAll (coverSort interests).length (coverSort interests)) ∧
        subjectMatches z subject) ↔
      (∃ y, y ∈ coverFuseAll (coverSort interests).length (coverSort interests) ∧
        subjectMatches y subject) := exists_mem_coverSort
  rw [show coverNormalForm interests =
      coverSort (coverFuseAll (coverSort interests).length (coverSort interests)) from rfl]
  exact h1.symm.trans (h2.symm.trans h3.symm)

/-- The witness interest list is valid: both `a.*` and `a.*.>` are subscription
patterns. -/
example : ∀ interest ∈ ["a.*", "a.*.>"], isSubscribeSubject interest = true := by
  decide

/-- Witness: `["a.*", "a.*.>"]` normalizes to `["a.>"]`, and for every valid
publish subject the two match relations agree. -/
example (subject : String) (hp : isPublishSubject subject = true) :
    coverNormalForm ["a.*", "a.*.>"] = ["a.>"] ∧
      ((∃ interest, interest ∈ ["a.*", "a.*.>"] ∧ subjectMatches interest subject) ↔
        (∃ interest, interest ∈ coverNormalForm ["a.*", "a.*.>"] ∧
          subjectMatches interest subject)) := by
  constructor
  · decide
  · exact coverNormalForm_preserves_language ["a.*", "a.*.>"] (by decide) subject hp

/-- Whether a pattern token accepts a concrete subject token: `*` accepts every
token and an ordinary token accepts only itself. -/
def tokenAccepts (patt sub : String) : Bool := patt == "*" || patt == sub

example : tokenAccepts "a" "a" = true := by decide

/-- A pattern whose token list has no final `>` has its whole token list as its
prefix. -/
theorem coverPrefix_eq_of_closed {p : String}
    (h : coverOpen p = false) : coverPrefix p = splitTokens p := by
  cases hr : (splitTokens p).reverse with
  | nil => simp [coverPrefix, hr]
  | cons a as =>
    by_cases ha : a = ">"
    · subst ha
      have htrue : coverOpen p = true := by simp [coverOpen, hr]
      rw [htrue] at h
      exact absurd h (by decide)
    · simp [coverPrefix, hr, ha]

example : coverPrefix "a.b" = splitTokens "a.b" :=
  coverPrefix_eq_of_closed (p := "a.b") (by decide)

/-- A pattern whose token list ends in the final `>` wildcard splits into its
prefix followed by `>` alone. -/
theorem splitTokens_eq_coverPrefix_append_gt_of_open {p : String}
    (h : coverOpen p = true) : splitTokens p = coverPrefix p ++ [">"] := by
  cases hr : (splitTokens p).reverse with
  | nil =>
    have hfalse : coverOpen p = false := by simp [coverOpen, hr]
    rw [hfalse] at h
    exact absurd h (by decide)
  | cons a as =>
    by_cases ha : a = ">"
    · subst ha
      have hsp : splitTokens p = as.reverse ++ [">"] := by
        have hrev := congrArg List.reverse hr
        rw [List.reverse_reverse, List.reverse_cons] at hrev
        exact hrev
      have hcp : coverPrefix p = as.reverse := by simp [coverPrefix, hr]
      rw [hsp, hcp]
    · have hfalse : coverOpen p = false := by simp [coverOpen, hr, ha]
      rw [hfalse] at h
      exact absurd h (by decide)

example : splitTokens "a.>" = coverPrefix "a.>" ++ [">"] :=
  splitTokens_eq_coverPrefix_append_gt_of_open (p := "a.>") (by decide)

/-- Two subscribe-pattern tokens with compatible constraints have a common valid
token accepted by both. -/
private theorem token_compatible_exists {a b : String}
    (ha : isSubscribeToken a = true) (hb : isSubscribeToken b = true)
    (hc : (a == b || a == "*" || b == "*") = true) :
    ∃ t, isToken t = true ∧ tokenAccepts a t = true ∧ tokenAccepts b t = true := by
  by_cases haStar : a = "*"
  · subst haStar
    by_cases hbStar : b = "*"
    · subst hbStar
      exact ⟨"x", by decide, by decide, by decide⟩
    · have hbTok : isToken b = true := by
        rcases isToken_or_star_of_isSubscribeToken hb with h | h
        · exact h
        · exact absurd h hbStar
      exact ⟨b, hbTok, by simp [tokenAccepts], by simp [tokenAccepts]⟩
  · have haTok : isToken a = true := by
      rcases isToken_or_star_of_isSubscribeToken ha with h | h
      · exact h
      · exact absurd h haStar
    refine ⟨a, haTok, by simp [tokenAccepts], ?_⟩
    by_cases hab : a = b
    · have hba : (b == a) = true := beq_iff_eq.mpr hab.symm
      simp [tokenAccepts, hba]
    · have hbStarEq : (b == "*") = true := by
        have h := hc
        have habE : (a == b) = false := beq_eq_false_iff_ne.mpr hab
        have haE : (a == "*") = false := beq_eq_false_iff_ne.mpr haStar
        simpa [habE, haE] using h
      simp [tokenAccepts, hbStarEq]

example : ∃ t, isToken t = true ∧ tokenAccepts "a" t = true ∧ tokenAccepts "*" t = true :=
  token_compatible_exists (by decide) (by decide) (by decide)

/-- A non-final pattern token consumes one subject token: the matcher on a cons
pair factors into the token acceptance and the tail match. -/
private theorem matchSubjectTokens_cons_tokenAccepts {t s : String} {ts ss : List String}
    (ht : t ≠ ">") :
    matchSubjectTokens (t :: ts) (s :: ss) =
      (tokenAccepts t s && matchSubjectTokens ts ss) := by
  have hgt : (t == ">") = false := beq_eq_false_iff_ne.mpr ht
  by_cases hstar : t = "*"
  · subst hstar
    simp [matchSubjectTokens, tokenAccepts]
  · have hstarb : (t == "*") = false := beq_eq_false_iff_ne.mpr hstar
    simp [matchSubjectTokens, tokenAccepts, hgt, hstarb]

example : matchSubjectTokens ("a" :: ["b"]) ("a" :: ["b"]) =
    (tokenAccepts "a" "a" && matchSubjectTokens ["b"] ["b"]) :=
  matchSubjectTokens_cons_tokenAccepts (t := "a") (s := "a") (ts := ["b"]) (ss := ["b"]) (by decide)

/-- A closed pattern token list matches a subject exactly when the lengths agree
and every zipped pair is accepted. -/
theorem matchSubjectTokens_closed_zip {tp ss : List String}
    (hclosed : tp.all (fun t => t != ">") = true) :
    matchSubjectTokens tp ss = true ↔
      ss.length = tp.length ∧ (tp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
  induction tp generalizing ss with
  | nil =>
    simp [matchSubjectTokens, List.isEmpty_iff, List.length_eq_zero_iff]
  | cons t ts ih =>
    have hcons := hclosed
    simp only [List.all_cons, Bool.and_eq_true] at hcons
    obtain ⟨ht_ne, hclosed_ts⟩ := hcons
    have ht : t ≠ ">" := by simpa using ht_ne
    cases ss with
    | nil => simp [matchSubjectTokens]
    | cons s ss =>
      rw [matchSubjectTokens_cons_tokenAccepts ht]
      rw [Bool.and_eq_true]
      rw [ih hclosed_ts]
      simp only [List.length_cons, List.zip_cons_cons, List.all_cons, Bool.and_eq_true,
        Nat.add_right_cancel_iff]
      constructor
      · rintro ⟨ha, hb, hc⟩
        exact ⟨hb, ha, hc⟩
      · rintro ⟨hb, ha, hc⟩
        exact ⟨ha, hb, hc⟩

example : matchSubjectTokens ["a", "*"] ["a", "b"] = true ↔
    (["a", "b"].length = ["a", "*"].length ∧
      (["a", "*"].zip ["a", "b"]).all (fun pair => tokenAccepts pair.1 pair.2) = true) :=
  matchSubjectTokens_closed_zip (by decide)

/-- An open pattern (a closed prefix followed by the final `>`) matches a
subject exactly when the subject is longer than the prefix and every zipped pair
is accepted. -/
theorem matchSubjectTokens_open_zip {pp ss : List String}
    (hclosed : pp.all (fun t => t != ">") = true)
    (hgt : validSubscribeTokens (pp ++ [">"]) = true) :
    matchSubjectTokens (pp ++ [">"]) ss = true ↔
      pp.length < ss.length ∧
        (pp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
  constructor
  · intro h
    obtain ⟨mp, suf, hmpMatch, hsufNe, hss⟩ :=
      (matchSubjectTokens_greater_iff_suffix pp ss hgt).mp h
    obtain ⟨hmplen, hmpzip⟩ :=
      (matchSubjectTokens_closed_zip (tp := pp) (ss := mp) hclosed).mp hmpMatch
    refine ⟨?_, ?_⟩
    · rw [hss, List.length_append, hmplen]
      exact Nat.lt_add_of_pos_right (List.length_pos_iff.mpr hsufNe)
    · rw [hss]
      have hzip : pp.zip (mp ++ suf) = pp.zip mp := by
        have h := List.zip_append (l₁ := pp) (r₁ := []) (l₂ := mp) (r₂ := suf)
          (by rw [hmplen])
        simpa using h
      rw [hzip]
      exact hmpzip
  · rintro ⟨hlt, hzip⟩
    let mp := ss.take pp.length
    let suf := ss.drop pp.length
    have hmplen : mp.length = pp.length := by
      simp only [mp, List.length_take]
      exact Nat.min_eq_left (Nat.le_of_lt hlt)
    have hsufLen : 0 < suf.length := by
      simp only [suf, List.length_drop]
      exact Nat.sub_pos_of_lt hlt
    have hsufNe : suf ≠ [] := by
      intro hnil
      rw [hnil] at hsufLen
      simp at hsufLen
    have hss : ss = mp ++ suf := by
      simp only [mp, suf]
      exact (List.take_append_drop pp.length ss).symm
    have hmpzip : (pp.zip mp).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
      have hzipapp : pp.zip (mp ++ suf) = pp.zip mp := by
        have h := List.zip_append (l₁ := pp) (r₁ := []) (l₂ := mp) (r₂ := suf)
          (by rw [hmplen])
        simpa using h
      have hsszip : pp.zip ss = pp.zip mp := by
        rw [hss, hzipapp]
      rw [← hsszip]
      exact hzip
    have hmpMatch : matchSubjectTokens pp mp = true :=
      (matchSubjectTokens_closed_zip (tp := pp) (ss := mp) hclosed).mpr ⟨hmplen, hmpzip⟩
    exact (matchSubjectTokens_greater_iff_suffix pp ss hgt).mpr ⟨mp, suf, hmpMatch, hsufNe, hss⟩

example : matchSubjectTokens (["a"] ++ [">"]) ["a", "b"] = true ↔
    (["a"].length < ["a", "b"].length ∧
      (["a"].zip ["a", "b"]).all (fun pair => tokenAccepts pair.1 pair.2) = true) :=
  matchSubjectTokens_open_zip (pp := ["a"]) (ss := ["a", "b"]) (by decide) (by decide)

example : matchSubjectTokens ([] ++ [">"]) ["x"] = true ↔
    (([] : List String).length < ["x"].length ∧
      (([] : List String).zip ["x"]).all (fun pair => tokenAccepts pair.1 pair.2) = true) :=
  matchSubjectTokens_open_zip (pp := []) (ss := ["x"]) (by decide) (by decide)

/-- The all-over-zip test gives the condition at every paired position. -/
theorem zip_all_getElem {l m : List String} {f : String → String → Bool}
    (h : (l.zip m).all (fun pair => f pair.1 pair.2) = true)
    {i : Nat} (hli : i < l.length) (hmi : i < m.length) :
    f (l.get ⟨i, hli⟩) (m.get ⟨i, hmi⟩) = true := by
  have hlen : i < (l.zip m).length := by
    rw [List.length_zip]
    exact Nat.lt_min.mpr ⟨hli, hmi⟩
  have hmem : (l.get ⟨i, hli⟩, m.get ⟨i, hmi⟩) ∈ l.zip m := by
    refine List.mem_iff_getElem.mpr ⟨i, hlen, ?_⟩
    simp only [List.getElem_zip]
    rfl
  exact (List.all_eq_true.mp h) _ hmem

example : tokenAccepts "a" "a" = true :=
  zip_all_getElem (l := ["a"]) (m := ["a"]) (f := tokenAccepts) (i := 0)
    (by decide) (by decide) (by decide)

/-- Two tokens each accepted by the same subject token are compatible. -/
private theorem tokenAccepts_compatible {a b t : String}
    (ha : tokenAccepts a t = true) (hb : tokenAccepts b t = true) :
    (a == "*" || b == "*" || a == b) = true := by
  simp only [tokenAccepts, Bool.or_eq_true] at ha hb
  by_cases h1 : a = "*"
  · subst h1
    simp
  · by_cases h2 : b = "*"
    · subst h2
      simp
    · rcases ha with ha | ha
      · exact absurd (beq_iff_eq.mp ha) h1
      · rcases hb with hb | hb
        · exact absurd (beq_iff_eq.mp hb) h2
        · have hab : a = b := (beq_iff_eq.mp ha).trans (beq_iff_eq.mp hb).symm
          simp [beq_iff_eq.mpr hab]

example : ("a" == "*" || "*" == "*" || "a" == "*") = true :=
  tokenAccepts_compatible (a := "a") (b := "*") (t := "a") (by decide) (by decide)

example : ("a" == "*" || "a" == "*" || "a" == "a") = true :=
  tokenAccepts_compatible (a := "a") (b := "a") (t := "a") (by decide) (by decide)

/-- Two token constraints that a common subject satisfies are compatible at each
shared position. -/
private theorem front_of_common {pp pq ss : List String}
    (hpp : pp.length ≤ ss.length) (hpq : pq.length ≤ ss.length)
    (hps : (pp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true)
    (hqs : (pq.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true) :
    (pp.zip pq).all
      (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) = true := by
  rw [List.all_eq_true]
  intro x hx
  obtain ⟨j, hj, heq⟩ := List.mem_iff_getElem.mp hx
  rw [← heq]
  rw [List.getElem_zip]
  have hjpp : j < pp.length :=
    Nat.lt_of_lt_of_le hj (by rw [List.length_zip]; exact Nat.min_le_left _ _)
  have hjpq : j < pq.length :=
    Nat.lt_of_lt_of_le hj (by rw [List.length_zip]; exact Nat.min_le_right _ _)
  have hjss : j < ss.length := Nat.lt_of_lt_of_le hjpp hpp
  have hjssq : j < ss.length := Nat.lt_of_lt_of_le hjpq hpq
  exact tokenAccepts_compatible
    (zip_all_getElem (l := pp) (m := ss) (f := tokenAccepts) hps hjpp hjss)
    (zip_all_getElem (l := pq) (m := ss) (f := tokenAccepts) hqs hjpq hjssq)

example :
    (["a"].zip ["a"]).all
      (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) = true :=
  front_of_common (pp := ["a"]) (pq := ["a"]) (ss := ["a"])
    (by decide) (by decide) (by decide) (by decide)

/-- A valid token list continued by the final `>` has only subscribe tokens in
its prefix. -/
private theorem validSubscribeTokens_append_gt_all {l : List String}
    (h : validSubscribeTokens (l ++ [">"]) = true) :
    ∀ t ∈ l, isSubscribeToken t = true := by
  induction l with
  | nil =>
    intro t ht
    simp at ht
  | cons t ts ih =>
    have hcon : validSubscribeTokens (t :: (ts ++ [">"])) = true := by
      simpa [List.cons_append] using h
    have htail_ne : ts ++ [">"] ≠ [] := by simp
    obtain ⟨hsub, hvalid_tail⟩ :=
      validSubscribeTokens_tail (p := t) (ps := ts ++ [">"]) htail_ne hcon
    intro u hu
    rcases List.mem_cons.mp hu with rfl | hu
    · exact hsub
    · exact ih hvalid_tail u hu

example : ∀ t ∈ ["orders"], isSubscribeToken t = true :=
  validSubscribeTokens_append_gt_all (l := ["orders"]) (by decide)

/-- A valid token list that does not end in the final `>` has only subscribe
tokens. -/
private theorem validSubscribeTokens_all_of_no_gt_end {l : List String}
    (h : validSubscribeTokens l = true)
    (hopen : ¬ ∃ rest, l.reverse = ">" :: rest) :
    ∀ t ∈ l, isSubscribeToken t = true := by
  induction l with
  | nil =>
    intro t ht
    simp at ht
  | cons u us ih =>
    cases us with
    | nil =>
      have hval := h
      simp only [validSubscribeTokens, Bool.or_eq_true] at hval
      intro t ht
      simp only [List.mem_singleton] at ht
      rw [ht]
      rcases hval with hsub | hgt
      · exact hsub
      · exfalso
        have hu : u = ">" := beq_iff_eq.mp hgt
        exact absurd ⟨[], by simp [hu]⟩ hopen
    | cons v vs =>
      have htail_ne : (v :: vs) ≠ [] := by simp
      obtain ⟨hsub, hvalid_tail⟩ :=
        validSubscribeTokens_tail (p := u) (ps := v :: vs) htail_ne h
      have hopen' : ¬ ∃ rest, (v :: vs).reverse = ">" :: rest := by
        rintro ⟨rest, hrest⟩
        apply hopen
        refine ⟨rest ++ [u], ?_⟩
        rw [List.reverse_cons, hrest, List.cons_append]
      intro t ht
      rcases List.mem_cons.mp ht with rfl | ht
      · exact hsub
      · exact ih hvalid_tail hopen' t ht

example : ∀ t ∈ ["orders"], isSubscribeToken t = true :=
  validSubscribeTokens_all_of_no_gt_end (l := ["orders"]) (by decide) (by simp)

/-- A closed pattern's reversed token list does not start with the final `>`. -/
private theorem coverOpen_false_no_gt {p : String} (h : coverOpen p = false) :
    ¬ ∃ rest, (splitTokens p).reverse = ">" :: rest := by
  rintro ⟨rest, hrev⟩
  have htrue : coverOpen p = true := by
    simp [coverOpen, hrev]
  rw [htrue] at h
  exact absurd h (by decide)

example : ¬ ∃ rest : List String, (splitTokens "orders.*").reverse = ">" :: rest :=
  coverOpen_false_no_gt (p := "orders.*") (by decide)

/-- The prefix of a valid subscription pattern contains only subscribe tokens. -/
theorem coverPrefix_tokens_subscribe {p : String}
    (h : isSubscribeSubject p = true) :
    ∀ t ∈ coverPrefix p, isSubscribeToken t = true := by
  unfold isSubscribeSubject at h
  cases ho : coverOpen p with
  | true =>
    have hsp := splitTokens_eq_coverPrefix_append_gt_of_open ho
    rw [hsp] at h
    exact validSubscribeTokens_append_gt_all h
  | false =>
    have hcp := coverPrefix_eq_of_closed ho
    rw [← hcp] at h
    exact validSubscribeTokens_all_of_no_gt_end h (by simpa [hcp] using coverOpen_false_no_gt ho)

example : ∀ t ∈ coverPrefix "orders.*", isSubscribeToken t = true :=
  coverPrefix_tokens_subscribe (by decide)

/-- A nonempty list of valid tokens is a valid subscription token list. -/
private theorem validSubscribeTokens_of_isToken {ts : List String}
    (hne : ts ≠ []) (hall : ts.all isToken = true) :
    validSubscribeTokens ts = true := by
  induction ts with
  | nil => exact absurd rfl hne
  | cons t us ih =>
    cases us with
    | nil =>
      have ht : isToken t = true := by simpa using hall
      simp [validSubscribeTokens, isSubscribeToken, ht]
    | cons u us' =>
      have hall_mem : ∀ x, x ∈ t :: u :: us' → isToken x = true :=
        List.all_eq_true.mp hall
      have ht : isToken t = true := hall_mem t (by simp)
      have htail : (u :: us').all isToken = true :=
        List.all_eq_true.mpr (fun x hx => hall_mem x (List.mem_cons_of_mem t hx))
      have hne' : (u :: us') ≠ [] := by simp
      have hval := ih hne' htail
      simp [validSubscribeTokens, isSubscribeToken, ht, hval]

example : validSubscribeTokens ["orders"] = true :=
  validSubscribeTokens_of_isToken (by decide) (by decide)

/-- A nonempty list of valid tokens joined with periods is a valid publish
subject. -/
private theorem isPublishSubject_joinTokens {ts : List String}
    (hne : ts ≠ []) (hall : ts.all isToken = true) :
    isPublishSubject (joinTokens ts) = true := by
  have hvalid : validSubscribeTokens ts = true :=
    validSubscribeTokens_of_isToken hne hall
  have hsplit := splitTokens_joinTokens_of_valid ts hvalid
  unfold isPublishSubject
  rw [hsplit]
  cases ts with
  | nil => exact absurd rfl hne
  | cons t ts' => exact hall

example : isPublishSubject (joinTokens ["orders"]) = true :=
  isPublishSubject_joinTokens (by decide) (by decide)

/-- A valid subscription pattern matches some valid publish subject. -/
theorem subscribe_subject_exists {p : String}
    (hp : isSubscribeSubject p = true) :
    ∃ subject, isPublishSubject subject = true ∧ subjectMatches p subject := by
  have satisfiable_of_valid : ∀ {l : List String}, validSubscribeTokens l = true →
      patternSatisfiable l = true := by
    intro l
    induction l with
    | nil => intro _; rfl
    | cons t ts ih =>
      intro hv
      cases ts with
      | nil =>
        by_cases ht : t = ">"
        · simp [patternSatisfiable, ht]
        · simp [patternSatisfiable, ht]
      | cons u us =>
        have h' := hv
        simp only [validSubscribeTokens, Bool.and_eq_true] at h'
        have htgt : t ≠ ">" := by
          rcases isToken_or_star_of_isSubscribeToken h'.1 with h | h
          · exact isToken_ne_gt h
          · rw [h]; decide
        simpa [patternSatisfiable, htgt] using ih h'.2
  have hsat : patternSatisfiable (splitTokens p) = true := satisfiable_of_valid hp
  obtain ⟨S, hS, hm⟩ := patternSatisfiable_witness hp hsat
  have hPne : splitTokens p ≠ [] := by
    intro hP0
    have h0 := hp
    unfold isSubscribeSubject at h0
    rw [hP0] at h0
    simp [validSubscribeTokens] at h0
  have hSne : S ≠ [] := matchSubjectTokens_subject_ne_nil hPne hm
  have hSvalid : validSubscribeTokens S = true :=
    validSubscribeTokens_of_isToken hSne hS
  have hpub : isPublishSubject (joinTokens S) = true :=
    isPublishSubject_joinTokens hSne hS
  have hsplit := splitTokens_joinTokens_of_valid S hSvalid
  refine ⟨joinTokens S, hpub, ?_⟩
  exact ⟨hp, hpub, by rw [hsplit]; exact hm⟩

example : ∃ subject, isPublishSubject subject = true ∧ subjectMatches "a.*" subject :=
  subscribe_subject_exists (by decide)

/-- Two valid token lists with compatible prefix tokens admit a common
`n`-token list accepted by both. -/
private theorem exists_tokenList_of_lengths {pp pq : List String} (n : Nat)
    (hne : 0 < n)
    (hppLen : pp.length ≤ n) (hpqLen : pq.length ≤ n)
    (hppSub : ∀ t ∈ pp, isSubscribeToken t = true)
    (hpqSub : ∀ t ∈ pq, isSubscribeToken t = true)
    (hfront : (pp.zip pq).all
      (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) = true) :
    ∃ ss, ss.length = n ∧ ss.all isToken = true ∧
      (pp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true ∧
      (pq.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
  have _ := hne
  have hgen : ∀ m (pp pq : List String),
      pp.length ≤ m → pq.length ≤ m →
      (∀ t ∈ pp, isSubscribeToken t = true) →
      (∀ t ∈ pq, isSubscribeToken t = true) →
      (pp.zip pq).all
        (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) = true →
      ∃ ss, ss.length = m ∧ ss.all isToken = true ∧
        (pp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true ∧
        (pq.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
    intro m
    induction m with
    | zero =>
      intro pp pq hppLen hpqLen hppSub hpqSub hfront
      have hpp : pp = [] := by
        cases pp with
        | nil => rfl
        | cons a as => simp at hppLen
      have hpq : pq = [] := by
        cases pq with
        | nil => rfl
        | cons b bs => simp at hpqLen
      subst hpp hpq
      exact ⟨[], rfl, rfl, rfl, rfl⟩
    | succ k ih =>
      intro pp pq hppLen hpqLen hppSub hpqSub hfront
      cases pp with
      | nil =>
        cases pq with
        | nil =>
          refine ⟨List.replicate (k+1) "x", ?_, ?_, ?_, ?_⟩
          · simp
          · rw [List.all_eq_true]
            intro x hx
            rw [List.mem_replicate] at hx
            rw [hx.2]
            decide
          · simp
          · simp
        | cons b pq' =>
          have hbSub : isSubscribeToken b = true := hpqSub b (by simp)
          by_cases hb : b = "*"
          · have htTok : isToken "x" = true := by decide
            have htAcc : tokenAccepts b "x" = true := by simp [tokenAccepts, hb]
            obtain ⟨ss', hlen, hall, hzq⟩ :=
              ih [] pq'
                (by simp)
                (by have h := hpqLen; simp only [List.length_cons] at h; omega)
                (by simp)
                (by intro u hu; exact hpqSub u (by simp [hu]))
                (by simp)
            refine ⟨"x" :: ss', ?_, ?_, ?_, ?_⟩
            · simp [hlen]
            · simp [htTok, hall]
            · simp
            · simp [htAcc, hzq]
          · have hbTok : isToken b = true := by
              rcases isToken_or_star_of_isSubscribeToken hbSub with h | h
              · exact h
              · exact absurd h hb
            have htAcc : tokenAccepts b b = true := by simp [tokenAccepts]
            obtain ⟨ss', hlen, hall, hzq⟩ :=
              ih [] pq'
                (by simp)
                (by have h := hpqLen; simp only [List.length_cons] at h; omega)
                (by simp)
                (by intro u hu; exact hpqSub u (by simp [hu]))
                (by simp)
            refine ⟨b :: ss', ?_, ?_, ?_, ?_⟩
            · simp [hlen]
            · simp [hbTok, hall]
            · simp
            · simp [htAcc, hzq]
      | cons a pp' =>
        cases pq with
        | nil =>
          have haSub : isSubscribeToken a = true := hppSub a (by simp)
          by_cases ha : a = "*"
          · have htTok : isToken "x" = true := by decide
            have htAcc : tokenAccepts a "x" = true := by simp [tokenAccepts, ha]
            obtain ⟨ss', hlen, hall, hzp⟩ :=
              ih pp' []
                (by have h := hppLen; simp only [List.length_cons] at h; omega)
                (by simp)
                (by intro u hu; exact hppSub u (by simp [hu]))
                (by simp)
                (by simp)
            refine ⟨"x" :: ss', ?_, ?_, ?_, ?_⟩
            · simp [hlen]
            · simp [htTok, hall]
            · simp [htAcc, hzp]
            · simp
          · have haTok : isToken a = true := by
              rcases isToken_or_star_of_isSubscribeToken haSub with h | h
              · exact h
              · exact absurd h ha
            have htAcc : tokenAccepts a a = true := by simp [tokenAccepts]
            obtain ⟨ss', hlen, hall, hzp⟩ :=
              ih pp' []
                (by have h := hppLen; simp only [List.length_cons] at h; omega)
                (by simp)
                (by intro u hu; exact hppSub u (by simp [hu]))
                (by simp)
                (by simp)
            refine ⟨a :: ss', ?_, ?_, ?_, ?_⟩
            · simp [hlen]
            · simp [haTok, hall]
            · simp [htAcc, hzp]
            · simp
        | cons b pq' =>
          have hpair : (a == "*" || b == "*" || a == b) = true := by
            have h' := hfront
            rw [List.zip_cons_cons, List.all_cons] at h'
            simp only [Bool.and_eq_true] at h'
            exact h'.1
          have htailFront : (pp'.zip pq').all
              (fun pair => pair.1 == "*" || pair.2 == "*" || pair.1 == pair.2) = true := by
            have h' := hfront
            rw [List.zip_cons_cons, List.all_cons] at h'
            simp only [Bool.and_eq_true] at h'
            exact h'.2
          have hc : (a == b || a == "*" || b == "*") = true := by
            simpa [Bool.or_comm, Bool.or_left_comm, Bool.or_assoc] using hpair
          obtain ⟨t, htTok, htA, htB⟩ :=
            token_compatible_exists (a := a) (b := b)
              (hppSub a (by simp)) (hpqSub b (by simp)) hc
          obtain ⟨ss', hlen, hall, hzp, hzq⟩ :=
            ih pp' pq'
              (by have h := hppLen; simp only [List.length_cons] at h; omega)
              (by have h := hpqLen; simp only [List.length_cons] at h; omega)
              (by intro u hu; exact hppSub u (by simp [hu]))
              (by intro u hu; exact hpqSub u (by simp [hu]))
              htailFront
          refine ⟨t :: ss', ?_, ?_, ?_, ?_⟩
          · simp [hlen]
          · simp [htTok, hall]
          · simp [htA, hzp]
          · simp [htB, hzq]
  exact hgen n pp pq hppLen hpqLen hppSub hpqSub hfront

example : ∃ ss : List String, ss.length = 2 ∧ ss.all isToken = true ∧
    (["a"].zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true ∧
    (["a", "*"].zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true :=
  exists_tokenList_of_lengths (pp := ["a"]) (pq := ["a", "*"]) 2
    (by decide) (by decide) (by decide) (by decide) (by decide) (by decide)

/-- The intersection test is true exactly when the two valid patterns share a
valid publish subject. -/
theorem patternLanguagesIntersect_iff (left right : String) (hleft : isSubscribeSubject left = true) (hright : isSubscribeSubject right = true) : patternLanguagesIntersect left right = true ↔ ∃ subject, isPublishSubject subject = true ∧ subjectMatches left subject ∧ subjectMatches right subject := by
  have all_ne_gt_of_closed : ∀ {l : List String}, validSubscribeTokens l = true →
      (¬ ∃ rest, l.reverse = ">" :: rest) → l.all (fun t => t != ">") = true := by
    intro l
    induction l with
    | nil => intro _ _; rfl
    | cons u us ih =>
      intro hv hopen
      cases us with
      | nil =>
        have hval := hv
        simp only [validSubscribeTokens, Bool.or_eq_true] at hval
        rcases hval with hsub | hgt
        · have hne : (u != ">") = true := by
            rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
            · simpa [isToken_ne_gt h']
            · rw [h']; decide
          simpa using hne
        · exfalso
          apply hopen
          have hu : u = ">" := beq_iff_eq.mp hgt
          exact ⟨[], by simp [hu]⟩
      | cons v vs =>
        have hval := hv
        simp only [validSubscribeTokens, Bool.and_eq_true] at hval
        obtain ⟨hsub, hvalidTail⟩ := hval
        have hne : (u != ">") = true := by
          rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
          · simpa [isToken_ne_gt h']
          · rw [h']; decide
        have hopen' : ¬ ∃ rest, (v :: vs).reverse = ">" :: rest := by
          rintro ⟨rest, hrest⟩
          apply hopen
          refine ⟨rest ++ [u], ?_⟩
          rw [List.reverse_cons, hrest, List.cons_append]
        have htail := ih hvalidTail hopen'
        simp [hne, htail]
  have all_ne_gt_of_open_prefix : ∀ {pp : List String},
      validSubscribeTokens (pp ++ [">"]) = true → pp.all (fun t => t != ">") = true := by
    intro pp h
    rw [List.all_eq_true]
    intro t ht
    have hsub := validSubscribeTokens_append_gt_all (l := pp) h t ht
    rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
    · simpa [isToken_ne_gt h']
    · rw [h']; decide
  constructor
  · intro h
    obtain ⟨hlenOk, hfront⟩ := Bool.and_eq_true_iff.mp h
    cases hpl : coverOpen left with
    | true =>
      cases hpr : coverOpen right with
      | true =>
        let n := max (coverPrefix left).length (coverPrefix right).length + 1
        have hne : 0 < n := by dsimp only [n]; omega
        have hplLe : (coverPrefix left).length ≤ n := by dsimp only [n]; omega
        have hprLe : (coverPrefix right).length ≤ n := by dsimp only [n]; omega
        have hplLt : (coverPrefix left).length < n := by dsimp only [n]; omega
        have hprLt : (coverPrefix right).length < n := by dsimp only [n]; omega
        obtain ⟨ss, hssLen, hssAll, hzipl, hzipr⟩ :=
          exists_tokenList_of_lengths (pp := coverPrefix left) (pq := coverPrefix right) n
            hne hplLe hprLe
            (coverPrefix_tokens_subscribe hleft)
            (coverPrefix_tokens_subscribe hright) hfront
        have hssNe : ss ≠ [] := by
          intro hnil; rw [hnil] at hssLen; simp only [List.length_nil] at hssLen; omega
        have hssValid : validSubscribeTokens ss = true :=
          validSubscribeTokens_of_isToken hssNe hssAll
        have hpub : isPublishSubject (joinTokens ss) = true :=
          isPublishSubject_joinTokens hssNe hssAll
        have hsplit := splitTokens_joinTokens_of_valid ss hssValid
        have hspL := splitTokens_eq_coverPrefix_append_gt_of_open hpl
        have hgtL : validSubscribeTokens (coverPrefix left ++ [">"]) = true := by
          have h := hleft; unfold isSubscribeSubject at h; rw [hspL] at h; exact h
        have hmatchL : matchSubjectTokens (splitTokens left) (splitTokens (joinTokens ss)) = true := by
          rw [hspL, hsplit]
          exact (matchSubjectTokens_open_zip (pp := coverPrefix left) (ss := ss)
            (all_ne_gt_of_open_prefix hgtL) hgtL).mpr
            ⟨by rw [hssLen]; dsimp only [n]; omega, hzipl⟩
        have hspR := splitTokens_eq_coverPrefix_append_gt_of_open hpr
        have hgtR : validSubscribeTokens (coverPrefix right ++ [">"]) = true := by
          have h := hright; unfold isSubscribeSubject at h; rw [hspR] at h; exact h
        have hmatchR : matchSubjectTokens (splitTokens right) (splitTokens (joinTokens ss)) = true := by
          rw [hspR, hsplit]
          exact (matchSubjectTokens_open_zip (pp := coverPrefix right) (ss := ss)
            (all_ne_gt_of_open_prefix hgtR) hgtR).mpr
            ⟨by rw [hssLen]; dsimp only [n]; omega, hzipr⟩
        exact ⟨joinTokens ss, hpub, ⟨hleft, hpub, hmatchL⟩, ⟨hright, hpub, hmatchR⟩⟩
      | false =>
        have hprf : coverOpen right = false := hpr
        have hspR : coverPrefix right = splitTokens right := coverPrefix_eq_of_closed hprf
        have hlenOk' : decide ((coverPrefix left).length < (splitTokens right).length) = true := by
          simpa [hpl, hpr] using hlenOk
        have hlt := of_decide_eq_true hlenOk'
        let n := (splitTokens right).length
        have hnPos : 0 < n := by
          dsimp only [n]
          exact List.length_pos_iff.mpr (by
            intro hnil
            have hr := hright; unfold isSubscribeSubject at hr; rw [hnil] at hr
            simp [validSubscribeTokens] at hr)
        have hplLe : (coverPrefix left).length ≤ n := by dsimp only [n]; exact Nat.le_of_lt hlt
        have hprLe : (coverPrefix right).length ≤ n := by
          dsimp only [n]; rw [hspR]; exact Nat.le_refl _
        have hprSub : ∀ t ∈ coverPrefix right, isSubscribeToken t = true := by
          rw [hspR]
          exact validSubscribeTokens_all_of_no_gt_end hright (coverOpen_false_no_gt hprf)
        obtain ⟨ss, hssLen, hssAll, hzipl, hzipr⟩ :=
          exists_tokenList_of_lengths (pp := coverPrefix left) (pq := coverPrefix right) n
            hnPos hplLe hprLe (coverPrefix_tokens_subscribe hleft) hprSub hfront
        have hssNe : ss ≠ [] := by
          intro hnil; rw [hnil] at hssLen; simp only [List.length_nil] at hssLen; omega
        have hssValid : validSubscribeTokens ss = true :=
          validSubscribeTokens_of_isToken hssNe hssAll
        have hpub : isPublishSubject (joinTokens ss) = true :=
          isPublishSubject_joinTokens hssNe hssAll
        have hsplit := splitTokens_joinTokens_of_valid ss hssValid
        have hspL := splitTokens_eq_coverPrefix_append_gt_of_open hpl
        have hgtL : validSubscribeTokens (coverPrefix left ++ [">"]) = true := by
          have h := hleft; unfold isSubscribeSubject at h; rw [hspL] at h; exact h
        have hmatchL : matchSubjectTokens (splitTokens left) (splitTokens (joinTokens ss)) = true := by
          rw [hspL, hsplit]
          exact (matchSubjectTokens_open_zip (pp := coverPrefix left) (ss := ss)
            (all_ne_gt_of_open_prefix hgtL) hgtL).mpr
            ⟨by rw [hssLen]; dsimp only [n]; exact hlt, hzipl⟩
        have hmatchR : matchSubjectTokens (splitTokens right) (splitTokens (joinTokens ss)) = true := by
          rw [← hspR, hsplit]
          exact (matchSubjectTokens_closed_zip (tp := coverPrefix right) (ss := ss)
            (by rw [hspR]; exact all_ne_gt_of_closed hright (coverOpen_false_no_gt hprf))).mpr
            ⟨by rw [hssLen]; dsimp only [n]; rw [hspR], hzipr⟩
        exact ⟨joinTokens ss, hpub, ⟨hleft, hpub, hmatchL⟩, ⟨hright, hpub, hmatchR⟩⟩
    | false =>
      have hplf : coverOpen left = false := hpl
      have hspL : coverPrefix left = splitTokens left := coverPrefix_eq_of_closed hplf
      cases hpr : coverOpen right with
      | true =>
        have hlenOk' : decide ((coverPrefix right).length < (splitTokens left).length) = true := by
          simpa [hpl, hpr] using hlenOk
        have hlt := of_decide_eq_true hlenOk'
        let n := (splitTokens left).length
        have hnPos : 0 < n := by
          dsimp only [n]
          exact List.length_pos_iff.mpr (by
            intro hnil
            have hl := hleft; unfold isSubscribeSubject at hl; rw [hnil] at hl
            simp [validSubscribeTokens] at hl)
        have hplLe : (coverPrefix left).length ≤ n := by
          dsimp only [n]; rw [hspL]; exact Nat.le_refl _
        have hprLe : (coverPrefix right).length ≤ n := by dsimp only [n]; exact Nat.le_of_lt hlt
        have hplSub : ∀ t ∈ coverPrefix left, isSubscribeToken t = true := by
          rw [hspL]
          exact validSubscribeTokens_all_of_no_gt_end hleft (coverOpen_false_no_gt hplf)
        obtain ⟨ss, hssLen, hssAll, hzipl, hzipr⟩ :=
          exists_tokenList_of_lengths (pp := coverPrefix left) (pq := coverPrefix right) n
            hnPos hplLe hprLe hplSub (coverPrefix_tokens_subscribe hright) hfront
        have hssNe : ss ≠ [] := by
          intro hnil; rw [hnil] at hssLen; simp only [List.length_nil] at hssLen; omega
        have hssValid := validSubscribeTokens_of_isToken hssNe hssAll
        have hpub := isPublishSubject_joinTokens hssNe hssAll
        have hsplit := splitTokens_joinTokens_of_valid ss hssValid
        have hspR := splitTokens_eq_coverPrefix_append_gt_of_open hpr
        have hgtR : validSubscribeTokens (coverPrefix right ++ [">"]) = true := by
          have h := hright; unfold isSubscribeSubject at h; rw [hspR] at h; exact h
        have hmatchL : matchSubjectTokens (splitTokens left) (splitTokens (joinTokens ss)) = true := by
          rw [← hspL, hsplit]
          exact (matchSubjectTokens_closed_zip (tp := coverPrefix left) (ss := ss)
            (by rw [hspL]; exact all_ne_gt_of_closed hleft (coverOpen_false_no_gt hplf))).mpr
            ⟨by rw [hssLen]; dsimp only [n]; rw [hspL], hzipl⟩
        have hmatchR : matchSubjectTokens (splitTokens right) (splitTokens (joinTokens ss)) = true := by
          rw [hspR, hsplit]
          exact (matchSubjectTokens_open_zip (pp := coverPrefix right) (ss := ss)
            (all_ne_gt_of_open_prefix hgtR) hgtR).mpr
            ⟨by rw [hssLen]; dsimp only [n]; exact hlt, hzipr⟩
        exact ⟨joinTokens ss, hpub, ⟨hleft, hpub, hmatchL⟩, ⟨hright, hpub, hmatchR⟩⟩
      | false =>
        have hprf : coverOpen right = false := hpr
        have hspR : coverPrefix right = splitTokens right := coverPrefix_eq_of_closed hprf
        have hlenOk' : decide ((splitTokens left).length = (splitTokens right).length) = true := by
          simpa [hpl, hpr] using hlenOk
        have heql := of_decide_eq_true hlenOk'
        let n := (splitTokens left).length
        have hnPos : 0 < n := by
          dsimp only [n]
          exact List.length_pos_iff.mpr (by
            intro hnil
            have hl := hleft; unfold isSubscribeSubject at hl; rw [hnil] at hl
            simp [validSubscribeTokens] at hl)
        have hplLe : (coverPrefix left).length ≤ n := by
          dsimp only [n]; rw [hspL]; exact Nat.le_refl _
        have hprLe : (coverPrefix right).length ≤ n := by
          dsimp only [n]; rw [hspR, heql]; exact Nat.le_refl _
        have hplSub : ∀ t ∈ coverPrefix left, isSubscribeToken t = true := by
          rw [hspL]
          exact validSubscribeTokens_all_of_no_gt_end hleft (coverOpen_false_no_gt hplf)
        have hprSub : ∀ t ∈ coverPrefix right, isSubscribeToken t = true := by
          rw [hspR]
          exact validSubscribeTokens_all_of_no_gt_end hright (coverOpen_false_no_gt hprf)
        obtain ⟨ss, hssLen, hssAll, hzipl, hzipr⟩ :=
          exists_tokenList_of_lengths (pp := coverPrefix left) (pq := coverPrefix right) n
            hnPos hplLe hprLe hplSub hprSub hfront
        have hssNe : ss ≠ [] := by
          intro hnil; rw [hnil] at hssLen; simp only [List.length_nil] at hssLen; omega
        have hssValid := validSubscribeTokens_of_isToken hssNe hssAll
        have hpub := isPublishSubject_joinTokens hssNe hssAll
        have hsplit := splitTokens_joinTokens_of_valid ss hssValid
        have hmatchL : matchSubjectTokens (splitTokens left) (splitTokens (joinTokens ss)) = true := by
          rw [← hspL, hsplit]
          exact (matchSubjectTokens_closed_zip (tp := coverPrefix left) (ss := ss)
            (by rw [hspL]; exact all_ne_gt_of_closed hleft (coverOpen_false_no_gt hplf))).mpr
            ⟨by rw [hssLen]; dsimp only [n]; rw [hspL], hzipl⟩
        have hmatchR : matchSubjectTokens (splitTokens right) (splitTokens (joinTokens ss)) = true := by
          rw [← hspR, hsplit]
          exact (matchSubjectTokens_closed_zip (tp := coverPrefix right) (ss := ss)
            (by rw [hspR]; exact all_ne_gt_of_closed hright (coverOpen_false_no_gt hprf))).mpr
            ⟨by rw [hssLen]; dsimp only [n]; rw [hspR]; exact heql, hzipr⟩
        exact ⟨joinTokens ss, hpub, ⟨hleft, hpub, hmatchL⟩, ⟨hright, hpub, hmatchR⟩⟩
  · rintro ⟨subject, hpub, hml, hmr⟩
    obtain ⟨hleftSub, _, hmatchL⟩ := hml
    obtain ⟨hrightSub, _, hmatchR⟩ := hmr
    have hdecomp : ∀ (p : String), isSubscribeSubject p = true →
        matchSubjectTokens (splitTokens p) (splitTokens subject) = true →
        ((coverPrefix p).zip (splitTokens subject)).all (fun pair => tokenAccepts pair.1 pair.2) = true ∧
        (coverOpen p = true → (coverPrefix p).length < (splitTokens subject).length) ∧
        (coverOpen p = false → (splitTokens subject).length = (coverPrefix p).length) := by
      intro p hp hmp
      by_cases hopen : coverOpen p = true
      · have hsp := splitTokens_eq_coverPrefix_append_gt_of_open hopen
        have hgt : validSubscribeTokens (coverPrefix p ++ [">"]) = true := by
          rw [← hsp]
          exact hp
        have hclosed : (coverPrefix p).all (fun t => t != ">") = true :=
          all_ne_gt_of_open_prefix hgt
        have hmp' : matchSubjectTokens (coverPrefix p ++ [">"]) (splitTokens subject) = true := by
          rw [← hsp]
          exact hmp
        obtain ⟨hlt, hzip⟩ :=
          (matchSubjectTokens_open_zip (pp := coverPrefix p) (ss := splitTokens subject) hclosed hgt).mp hmp'
        exact ⟨hzip, fun _ => hlt, fun hf => absurd hopen (by rw [hf]; decide)⟩
      · have hclosed : coverOpen p = false := by
          cases hb : coverOpen p with
          | false => rfl
          | true => exact absurd hb hopen
        have hsp := coverPrefix_eq_of_closed hclosed
        have hallne : (splitTokens p).all (fun t => t != ">") = true :=
          all_ne_gt_of_closed hp (coverOpen_false_no_gt hclosed)
        obtain ⟨hlen, hzip⟩ :=
          (matchSubjectTokens_closed_zip (tp := splitTokens p) (ss := splitTokens subject) hallne).mp hmp
        refine ⟨?_, fun ht => absurd ht (by rw [hclosed]; decide), fun _ => ?_⟩
        · rw [hsp]
          exact hzip
        · rw [hsp]
          exact hlen
    have hL := hdecomp left hleft hmatchL
    have hR := hdecomp right hright hmatchR
    unfold patternLanguagesIntersect
    dsimp only
    rw [Bool.and_eq_true]
    constructor
    · cases hpl : coverOpen left with
      | true =>
        cases hpr : coverOpen right with
        | true => simp
        | false =>
          have hspR : coverPrefix right = splitTokens right := coverPrefix_eq_of_closed hpr
          simp
          rw [← hspR, ← hR.2.2 hpr]
          exact hL.2.1 hpl
      | false =>
        cases hpr : coverOpen right with
        | true =>
          have hspL : coverPrefix left = splitTokens left := coverPrefix_eq_of_closed hpl
          simp
          rw [← hspL, ← hL.2.2 hpl]
          exact hR.2.1 hpr
        | false =>
          have hspL : coverPrefix left = splitTokens left := coverPrefix_eq_of_closed hpl
          have hspR : coverPrefix right = splitTokens right := coverPrefix_eq_of_closed hpr
          simp
          rw [← hspL, ← hspR, ← hL.2.2 hpl, ← hR.2.2 hpr]
    · apply front_of_common
      · cases hpl : coverOpen left with
        | true => exact Nat.le_of_lt (hL.2.1 hpl)
        | false =>
          rw [hL.2.2 hpl]
          exact Nat.le_refl _
      · cases hpr : coverOpen right with
        | true => exact Nat.le_of_lt (hR.2.1 hpr)
        | false =>
          rw [hR.2.2 hpr]
          exact Nat.le_refl _
      · exact hL.1
      · exact hR.1

/-- The intersection of `orders.*` and `orders.created` is exactly a common
valid publish subject, and `orders.created` is one. -/
example : patternLanguagesIntersect "orders.*" "orders.created" = true ↔
    ∃ subject, isPublishSubject subject = true ∧
      subjectMatches "orders.*" subject ∧ subjectMatches "orders.created" subject :=
  patternLanguagesIntersect_iff "orders.*" "orders.created" (by decide) (by decide)

example : ∃ subject, isPublishSubject subject = true ∧
    subjectMatches "orders.*" subject ∧ subjectMatches "orders.created" subject :=
  ⟨"orders.created", rfl, ⟨rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl⟩⟩

/-- Two valid interest lists are disjoint exactly when they are duplicate-free
and share no valid publish subject. -/
theorem interestsDisjoint_iff (interests : List String) (hvalid : ∀ pattern ∈ interests, isSubscribeSubject pattern = true) : interestsDisjoint interests = true ↔ interests.Nodup ∧ ∀ left, left ∈ interests → ∀ right, right ∈ interests → left ≠ right → ¬ (∃ subject, isPublishSubject subject = true ∧ subjectMatches left subject ∧ subjectMatches right subject) := by
  constructor
  · intro hd
    revert hvalid hd
    induction interests with
    | nil =>
      intro hvalid hd
      exact ⟨List.nodup_nil, by intro l hl; simp at hl⟩
    | cons p ps ih =>
      intro hvalid hd
      simp only [interestsDisjoint] at hd
      rw [Bool.and_eq_true] at hd
      obtain ⟨hall, hdps⟩ := hd
      have tailValid : ∀ pattern ∈ ps, isSubscribeSubject pattern = true := by
        intro pattern hp
        exact hvalid pattern (by simp [hp])
      obtain ⟨hndps, hpairps⟩ := ih tailValid hdps
      have hp : isSubscribeSubject p = true := hvalid p (by simp)
      constructor
      · rw [List.nodup_cons]
        constructor
        · intro hpmem
          have hq := List.all_eq_true.mp hall p hpmem
          obtain ⟨subject, hpub, hmatch⟩ := subscribe_subject_exists hp
          have hpp : patternLanguagesIntersect p p = true :=
            (patternLanguagesIntersect_iff p p hp hp).mpr ⟨subject, hpub, hmatch, hmatch⟩
          rw [hpp] at hq
          exact absurd hq (by decide)
        · exact hndps
      · intro l hl r hr hlr
        rcases List.mem_cons.mp hl with hlp | hl'
        · rcases List.mem_cons.mp hr with hrp | hr'
          · exact absurd (hlp.trans hrp.symm) hlr
          · intro hcommon
            have hq := List.all_eq_true.mp hall r hr'
            have hrsub : isSubscribeSubject r = true := hvalid r (by simp [hr'])
            obtain ⟨subject, hpub, hml, hmr⟩ := hcommon
            have hml' : subjectMatches p subject := by
              rw [hlp] at hml
              exact hml
            have hinter : patternLanguagesIntersect p r = true :=
              (patternLanguagesIntersect_iff p r hp hrsub).mpr ⟨subject, hpub, hml', hmr⟩
            rw [hinter] at hq
            exact absurd hq (by decide)
        · rcases List.mem_cons.mp hr with hrp | hr'
          · intro hcommon
            have hq := List.all_eq_true.mp hall l hl'
            have hlsub : isSubscribeSubject l = true := hvalid l (by simp [hl'])
            obtain ⟨subject, hpub, hml, hmr⟩ := hcommon
            have hmr' : subjectMatches p subject := by
              rw [hrp] at hmr
              exact hmr
            have hinter : patternLanguagesIntersect p l = true :=
              (patternLanguagesIntersect_iff p l hp hlsub).mpr ⟨subject, hpub, hmr', hml⟩
            rw [hinter] at hq
            exact absurd hq (by decide)
          · exact hpairps l hl' r hr' hlr
  · rintro ⟨hnd, hpair⟩
    revert hvalid hnd hpair
    induction interests with
    | nil =>
      intro hvalid hnd hpair
      rfl
    | cons p ps ih =>
      intro hvalid hnd hpair
      simp only [interestsDisjoint]
      rw [Bool.and_eq_true]
      constructor
      · rw [List.all_eq_true]
        intro q hq
        have hp : isSubscribeSubject p = true := hvalid p (by simp)
        have hqsub : isSubscribeSubject q = true := hvalid q (by simp [hq])
        have hpq : p ≠ q := by
          intro hpq
          exact (List.nodup_cons.mp hnd).1 (hpq ▸ hq)
        have hno := hpair p (by simp) q (by simp [hq]) hpq
        have hfalse : patternLanguagesIntersect p q = false := by
          cases hb : patternLanguagesIntersect p q with
          | false => rfl
          | true =>
            exfalso
            exact absurd hb (fun ht => hno ((patternLanguagesIntersect_iff p q hp hqsub).mp ht))
        rw [hfalse]
        rfl
      · apply ih
        · intro pattern hp'
          exact hvalid pattern (by simp [hp'])
        · exact (List.nodup_cons.mp hnd).2
        · intro l hl r hr hlr
          exact hpair l (by simp [hl]) r (by simp [hr]) hlr

example : interestsDisjoint ["orders.created", "orders.shipped"] = true := by
  decide

example : interestsDisjoint ["orders.*", "orders.created"] = false := by
  decide

example : ¬ (["orders.created", "orders.created"] : List String).Nodup := by
  decide

/-- One fusion step preserves pairwise disjointness for valid inputs. -/
theorem coverFuseOne_disjoint {xs ys : List String}
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true)
    (hdisj : interestsDisjoint xs = true) (h : coverFuseOne xs = some ys) :
    interestsDisjoint ys = true := by
  obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec h
  have hq : isSubscribeSubject q = true := hvalid q (by rw [hxs]; simp)
  have hr : isSubscribeSubject r = true := hvalid r (by rw [hxs]; simp)
  have hm : isSubscribeSubject m = true := coverFuse_valid hq hr hfuse
  have hysValid : ∀ y ∈ ys, isSubscribeSubject y = true := coverFuseOne_valid hvalid h
  obtain ⟨hnd_xs, hpair_xs⟩ := (interestsDisjoint_iff xs hvalid).mp hdisj
  have hnd_xs' : ((pre ++ q :: mid) ++ (r :: post)).Nodup := by
    rw [← hxs]; exact hnd_xs
  have hna1 := List.nodup_append.mp hnd_xs'
  have hnd_pq : (pre ++ q :: mid).Nodup := hna1.1
  have hnd_rpost : (r :: post).Nodup := hna1.2.1
  have hdisj_outer : ∀ a ∈ pre ++ q :: mid, ∀ b ∈ r :: post, a ≠ b := hna1.2.2
  have hna2 := List.nodup_append.mp hnd_pq
  have hnd_pre : pre.Nodup := hna2.1
  have hnd_qmid : (q :: mid).Nodup := hna2.2.1
  have hdisj_pre_qmid : ∀ a ∈ pre, ∀ b ∈ q :: mid, a ≠ b := hna2.2.2
  have hq_not_mid : q ∉ mid := (List.nodup_cons.mp hnd_qmid).1
  have hnd_mid : mid.Nodup := (List.nodup_cons.mp hnd_qmid).2
  have hr_not_post : r ∉ post := (List.nodup_cons.mp hnd_rpost).1
  have hnd_post : post.Nodup := (List.nodup_cons.mp hnd_rpost).2
  have hq_not_rpost : q ∉ r :: post := by
    intro hqin
    exact (hdisj_outer q (List.mem_append_right _ (List.mem_cons.mpr (Or.inl rfl))) q hqin) rfl
  have hq_not_post : q ∉ post := by
    intro hqp; exact hq_not_rpost (List.mem_cons.mpr (Or.inr hqp))
  have hpre_ne_q : ∀ a ∈ pre, a ≠ q := by
    intro a ha heq
    subst a
    exact hdisj_pre_qmid q ha q (List.mem_cons.mpr (Or.inl rfl)) rfl
  have hpre_not_mid : ∀ a ∈ pre, a ∉ mid := by
    intro a ha hmid
    exact hdisj_pre_qmid a ha a (List.mem_cons.mpr (Or.inr hmid)) rfl
  have hpre_not_rpost : ∀ a ∈ pre, a ∉ r :: post := by
    intro a ha h
    exact (hdisj_outer a (List.mem_append_left _ ha) a h) rfl
  have hmid_not_rpost : ∀ a ∈ mid, a ∉ r :: post := by
    intro a ha h
    exact (hdisj_outer a (List.mem_append_right _ (List.mem_cons.mpr (Or.inr ha))) a h) rfl
  have hq_xs : q ∈ xs := by
    rw [hxs]
    exact List.mem_append_left _ (List.mem_append_right _ (List.mem_cons.mpr (Or.inl rfl)))
  have hr_xs : r ∈ xs := by
    rw [hxs]
    exact List.mem_append_right _ (List.mem_cons.mpr (Or.inl rfl))
  have hne_qr : ∀ a, a ∈ pre ++ mid ++ post → a ≠ q ∧ a ≠ r := by
    intro a ha
    rcases List.mem_append.mp ha with hpm | hpost
    · rcases List.mem_append.mp hpm with hpre | hmid
      · exact ⟨hpre_ne_q a hpre,
               by intro heq; subst a; exact (hpre_not_rpost r hpre) (List.mem_cons.mpr (Or.inl rfl))⟩
      · exact ⟨by intro heq; subst a; exact hq_not_mid hmid,
                by intro heq; subst a; exact (hmid_not_rpost r hmid) (List.mem_cons.mpr (Or.inl rfl))⟩
    · exact ⟨by intro heq; subst a; exact hq_not_post hpost,
              by intro heq; subst a; exact hr_not_post hpost⟩
  have hm_new : ∀ a, a ∈ pre ++ mid ++ post → m ≠ a := by
    intro a ha hma
    have hne := hne_qr a ha
    obtain ⟨s, hpub, hms⟩ := subscribe_subject_exists hm
    have hroute := (coverFuse_language hq hr hfuse s hpub).mpr hms
    have ha_xs : a ∈ xs := by
      rw [hxs]
      rcases List.mem_append.mp ha with hpm | hpost
      · rcases List.mem_append.mp hpm with hpre | hmid
        · exact List.mem_append_left _ (List.mem_append_left _ hpre)
        · exact List.mem_append_left _ (List.mem_append_right _ (List.mem_cons.mpr (Or.inr hmid)))
      · exact List.mem_append_right _ (List.mem_cons.mpr (Or.inr hpost))
    rcases hroute with hqs | hrs
    · exact hpair_xs q hq_xs a ha_xs (fun heq => hne.1 heq.symm) ⟨s, hpub, hqs, hma ▸ hms⟩
    · exact hpair_xs r hr_xs a ha_xs (fun heq => hne.2 heq.symm) ⟨s, hpub, hrs, hma ▸ hms⟩
  have hmid_m_post_nodup : (mid ++ m :: post).Nodup := by
    rw [List.nodup_append]
    refine ⟨hnd_mid, ?_, ?_⟩
    · rw [List.nodup_cons]
      refine ⟨?_, hnd_post⟩
      intro hmp
      exact hm_new m (List.mem_append_right _ hmp) rfl
    · intro a ha b hb hba
      subst b
      rcases List.mem_cons.mp hb with ham | hpost
      · exact hm_new a (List.mem_append_left _ (List.mem_append_right _ ha)) ham.symm
      · exact (hmid_not_rpost a ha (List.mem_cons.mpr (Or.inr hpost)))
  have hm_post_nodup : (m :: post).Nodup := (List.nodup_append.mp hmid_m_post_nodup).2.1
  have hnd_ys : ys.Nodup := by
    rw [hys, List.nodup_append]
    refine ⟨?_, hm_post_nodup, ?_⟩
    · rw [List.nodup_append]
      refine ⟨hnd_pre, hnd_mid, ?_⟩
      intro a ha b hb hba
      subst b
      exact hpre_not_mid a ha hb
    · intro a ha b hb hba
      subst b
      rcases List.mem_append.mp ha with hpre | hmid
      · rcases List.mem_cons.mp hb with ham | hpost
        · exact hm_new a (List.mem_append_left _ (List.mem_append_left _ hpre)) ham.symm
        · exact (hpre_not_rpost a hpre (List.mem_cons.mpr (Or.inr hpost)))
      · rcases List.mem_cons.mp hb with ham | hpost
        · exact hm_new a (List.mem_append_left _ (List.mem_append_right _ hmid)) ham.symm
        · exact (hmid_not_rpost a hmid (List.mem_cons.mpr (Or.inr hpost)))
  have hdecomp : ∀ a, a ∈ ys → a ∈ pre ++ mid ++ post ∨ a = m := by
    intro a ha
    rw [hys] at ha
    rcases List.mem_append.mp ha with hpm | htail
    · exact Or.inl (List.mem_append_left _ hpm)
    · rcases List.mem_cons.mp htail with hm_eq | hpost
      · exact Or.inr hm_eq
      · exact Or.inl (List.mem_append_right _ hpost)
  have mem_xs : ∀ a, a ∈ pre ++ mid ++ post → a ∈ xs := by
    intro a ha
    rw [hxs]
    rcases List.mem_append.mp ha with hpm | hpost
    · rcases List.mem_append.mp hpm with hpre | hmid
      · exact List.mem_append_left _ (List.mem_append_left _ hpre)
      · exact List.mem_append_left _ (List.mem_append_right _ (List.mem_cons.mpr (Or.inr hmid)))
    · exact List.mem_append_right _ (List.mem_cons.mpr (Or.inr hpost))
  have hpair_ys : ∀ left, left ∈ ys → ∀ right, right ∈ ys → left ≠ right →
      ¬ (∃ subject, isPublishSubject subject = true ∧ subjectMatches left subject ∧ subjectMatches right subject) := by
    intro left hl right hr_mem hne
    intro hcommon
    obtain ⟨s, hpub, hsl, hsr⟩ := hcommon
    rcases hdecomp left hl with hlpre | hl_m
    · rcases hdecomp right hr_mem with hrpre | hr_m
      · exact hpair_xs left (mem_xs left hlpre) right (mem_xs right hrpre) hne ⟨s, hpub, hsl, hsr⟩
      · subst right
        have hne_l := hne_qr left hlpre
        rcases (coverFuse_language hq hr hfuse s hpub).mpr hsr with hqs | hrs
        · exact hpair_xs q hq_xs left (mem_xs left hlpre) (fun heq => hne_l.1 heq.symm) ⟨s, hpub, hqs, hsl⟩
        · exact hpair_xs r hr_xs left (mem_xs left hlpre) (fun heq => hne_l.2 heq.symm) ⟨s, hpub, hrs, hsl⟩
    · subst left
      rcases hdecomp right hr_mem with hrpre | hr_m
      · have hne_r := hne_qr right hrpre
        rcases (coverFuse_language hq hr hfuse s hpub).mpr hsl with hqs | hrs
        · exact hpair_xs q hq_xs right (mem_xs right hrpre) (fun heq => hne_r.1 heq.symm) ⟨s, hpub, hqs, hsr⟩
        · exact hpair_xs r hr_xs right (mem_xs right hrpre) (fun heq => hne_r.2 heq.symm) ⟨s, hpub, hrs, hsr⟩
      · subst right
        exact hne rfl
  exact (interestsDisjoint_iff ys hysValid).mpr ⟨hnd_ys, hpair_ys⟩

example : interestsDisjoint ["a.>"] = true :=
  coverFuseOne_disjoint (xs := ["a.*", "a.*.>"]) (ys := ["a.>"]) (by decide) (by decide) (by decide)

/-- Iterating fusion over a valid, pairwise-disjoint interest list leaves its
output pairwise disjoint. -/
theorem coverFuseAll_disjoint {xs : List String} (n : Nat)
    (hvalid : ∀ x ∈ xs, isSubscribeSubject x = true)
    (hdisj : interestsDisjoint xs = true) :
    interestsDisjoint (coverFuseAll n xs) = true := by
  induction n generalizing xs with
  | zero => simpa [coverFuseAll] using hdisj
  | succ n ih =>
    simp only [coverFuseAll]
    split
    · rename_i ys hf
      exact ih (coverFuseOne_valid hvalid hf) (coverFuseOne_disjoint hvalid hdisj hf)
    · exact hdisj

example : interestsDisjoint (coverFuseAll 2 ["a.*", "a.*.>"]) = true :=
  coverFuseAll_disjoint 2 (by decide) (by decide)

/-- After one fusion step per list length, another fusion step returns `none`. -/
theorem coverFuseAll_normal (xs : List String) :
    coverFuseOne (coverFuseAll xs.length xs) = none := by
  have step_short : ∀ {xs ys : List String}, coverFuseOne xs = some ys → ys.length < xs.length := by
    intro xs ys hf
    obtain ⟨q, r, m, pre, mid, post, hfuse, hxs, hys⟩ := coverFuseOne_spec hf
    rw [hys, hxs]
    simp only [List.length_append, List.length_cons]
    omega
  have general : ∀ n xs, xs.length ≤ n → coverFuseOne (coverFuseAll n xs) = none := by
    intro n
    induction n with
    | zero =>
      intro xs hlen
      have h0 : xs.length = 0 := Nat.le_zero.mp hlen
      have hnil : xs = [] := List.eq_nil_of_length_eq_zero h0
      rw [hnil]
      rfl
    | succ n ih =>
      intro xs hlen
      simp only [coverFuseAll]
      split
      · rename_i ys hf
        exact ih ys (by have hs := step_short hf; omega)
      · rename_i hf
        exact hf
  exact general xs.length xs (Nat.le_refl _)

example : coverFuseOne (coverFuseAll ["a.*", "a.*.>"].length ["a.*", "a.*.>"]) = none :=
  coverFuseAll_normal ["a.*", "a.*.>"]

/-- Sorting preserves subscription-pattern validity. -/
theorem coverSort_valid {xs : List String}
    (h : ∀ p ∈ xs, isSubscribeSubject p = true) :
    ∀ p ∈ coverSort xs, isSubscribeSubject p = true := by
  exact fun p hp => h p (mem_coverSort.mp hp)

example : ∀ p ∈ coverSort ["a.*", "a.*.>"], isSubscribeSubject p = true := coverSort_valid (by decide)

/-- A pattern's language is monotone in its token-wise implies relation. -/
private theorem pattern_language_monotone {p q : String}
    (hp : isSubscribeSubject p = true) (hq : isSubscribeSubject q = true)
    (hclosedP : coverOpen p = false) (hclosedQ : coverOpen q = false)
    (hlen : (splitTokens p).length = (splitTokens q).length)
    (h : ((splitTokens p).zip (splitTokens q)).all
          (fun pair => tokenImplies pair.1 pair.2) = true) :
    ∀ subject, isPublishSubject subject = true →
      (subjectMatches p subject → subjectMatches q subject) := by
  have all_ne_gt_of_closed : ∀ {l : List String}, validSubscribeTokens l = true →
      (¬ ∃ rest, l.reverse = ">" :: rest) → l.all (fun t => t != ">") = true := by
    intro l
    induction l with
    | nil => intro _ _; rfl
    | cons u us ih =>
      intro hv hopen
      cases us with
      | nil =>
        have hval := hv
        simp only [validSubscribeTokens, Bool.or_eq_true] at hval
        rcases hval with hsub | hgt
        · have hne : (u != ">") = true := by
            rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
            · simpa [isToken_ne_gt h']
            · rw [h']; decide
          simpa using hne
        · exfalso
          apply hopen
          have hu : u = ">" := beq_iff_eq.mp hgt
          exact ⟨[], by simp [hu]⟩
      | cons v vs =>
        have hval := hv
        simp only [validSubscribeTokens, Bool.and_eq_true] at hval
        obtain ⟨hsub, hvalidTail⟩ := hval
        have hne : (u != ">") = true := by
          rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
          · simpa [isToken_ne_gt h']
          · rw [h']; decide
        have hopen' : ¬ ∃ rest, (v :: vs).reverse = ">" :: rest := by
          rintro ⟨rest, hrest⟩
          apply hopen
          refine ⟨rest ++ [u], ?_⟩
          rw [List.reverse_cons, hrest, List.cons_append]
        have htail := ih hvalidTail hopen'
        simp [hne, htail]
  have hallP : (splitTokens p).all (fun t => t != ">") = true :=
    all_ne_gt_of_closed hp (coverOpen_false_no_gt hclosedP)
  have hallQ : (splitTokens q).all (fun t => t != ">") = true :=
    all_ne_gt_of_closed hq (coverOpen_false_no_gt hclosedQ)
  have step : ∀ c pp s : String, tokenImplies c pp = true → tokenAccepts c s = true → tokenAccepts pp s = true := by
    intro c pp s hti hcs
    unfold tokenImplies at hti
    by_cases hpstar : pp = "*"
    · simp [tokenAccepts, hpstar]
    · have hti' : (c != "*" && c == pp) = true := by simpa [hpstar] using hti
      obtain ⟨hcne, hcp⟩ := Bool.and_eq_true_iff.mp hti'
      have hcne' : c ≠ "*" := by
        intro hc; rw [hc] at hcne; simp at hcne
      unfold tokenAccepts at hcs
      rw [Bool.or_eq_true] at hcs
      have hps : pp = s := by
        rcases hcs with hc1 | hc2
        · exact absurd (beq_iff_eq.mp hc1) hcne'
        · exact (beq_iff_eq.mp hcp).symm.trans (beq_iff_eq.mp hc2)
      simp [tokenAccepts, hps]
  have aux : ∀ {tp tq ss : List String},
      tp.length = tq.length → ss.length = tp.length →
      (tp.zip tq).all (fun pair => tokenImplies pair.1 pair.2) = true →
      (tp.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true →
      (tq.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
    intro tp
    induction tp with
    | nil =>
      intro tq ss hlen1 hlen2 hpq hps
      have htq : tq = [] := List.eq_nil_of_length_eq_zero hlen1.symm
      subst htq
      simp
    | cons a tp' ih =>
      intro tq ss hlen1 hlen2 hpq hps
      cases tq with
      | nil => simp
      | cons b tq' =>
        cases ss with
        | nil => simp
        | cons s ss' =>
          simp only [List.length_cons] at hlen1 hlen2
          have hlen1' : tp'.length = tq'.length := by omega
          have hlen2' : ss'.length = tp'.length := by omega
          simp only [List.zip_cons_cons, List.all_cons, Bool.and_eq_true] at hpq hps ⊢
          obtain ⟨hhead, htail⟩ := hpq
          obtain ⟨hheadS, htailS⟩ := hps
          have hheadQ : tokenAccepts b s = true := step a b s hhead hheadS
          exact ⟨hheadQ, ih hlen1' hlen2' htail htailS⟩
  intro subject hpub hmatchP
  obtain ⟨-, -, hmatchTokP⟩ := hmatchP
  have hzipP := (matchSubjectTokens_closed_zip (tp := splitTokens p) (ss := splitTokens subject) hallP).mp hmatchTokP
  have hqZip : ((splitTokens q).zip (splitTokens subject)).all (fun pair => tokenAccepts pair.1 pair.2) = true :=
    aux hlen hzipP.1 h hzipP.2
  have hmatchTokQ : matchSubjectTokens (splitTokens q) (splitTokens subject) = true :=
    (matchSubjectTokens_closed_zip (tp := splitTokens q) (ss := splitTokens subject) hallQ).mpr ⟨by omega, hqZip⟩
  exact ⟨hq, hpub, hmatchTokQ⟩

example : ∀ subject, isPublishSubject subject = true →
    (subjectMatches "a.b" subject → subjectMatches "a.*" subject) :=
  pattern_language_monotone (p := "a.b") (q := "a.*")
    (by decide) (by decide) (by decide) (by decide) (by decide) (by decide)

/-- A natural number produces a period-free literal consisting of one or more
`x` characters. -/
private def freshToken (n : Nat) : String := String.ofList (List.replicate (n + 1) 'x')

example : freshToken 0 = "x" := by decide

/-- Every generated `freshToken n` satisfies the publish-token grammar. -/
private theorem freshToken_isToken (n : Nat) : isToken (freshToken n) = true := by
  unfold freshToken isToken
  have hnil : List.replicate (n + 1) 'x' ≠ [] := by
    intro h
    have hl := congrArg List.length h
    simp [List.length_replicate] at hl
  have hne : String.ofList (List.replicate (n + 1) 'x') ≠ "" := by
    intro h
    have hnil' : List.replicate (n + 1) 'x' = [] := by
      rw [← String.toList_ofList (l := List.replicate (n + 1) 'x'), h]
      rfl
    exact hnil hnil'
  have hisEmpty : (String.ofList (List.replicate (n + 1) 'x')).isEmpty = false := by
    cases hb : (String.ofList (List.replicate (n + 1) 'x')).isEmpty with
    | false => rfl
    | true => exact absurd (String.isEmpty_iff.mp hb) hne
  rw [hisEmpty]
  simp only [Bool.not_false, Bool.true_and]
  rw [String.toList_ofList]
  rw [List.all_eq_true]
  intro c hc
  rw [List.mem_replicate] at hc
  rw [hc.2]
  decide

example : isToken (freshToken 2) = true := freshToken_isToken 2

/-- Equal generated token strings imply equal natural-number indices. -/
private theorem freshToken_injective : Function.Injective freshToken := by
  intro a b h
  unfold freshToken at h
  have hlist : List.replicate (a + 1) 'x' = List.replicate (b + 1) 'x' := by
    have h' := congrArg String.toList h
    simpa [String.toList_ofList] using h'
  have hlen := congrArg List.length hlist
  simp [List.length_replicate] at hlen
  omega

example (a b : Nat) (h : freshToken a = freshToken b) : a = b := freshToken_injective h

/-- Every finite list of strings omits some valid literal token. -/
private theorem exists_valid_token_not_mem (l : List String) :
    ∃ t : String, isToken t = true ∧ t ∉ l := by
  by_cases h : ∃ t, isToken t = true ∧ t ∉ l
  · exact h
  · exfalso
    have hall : ∀ k, freshToken k ∈ l := by
      intro k
      by_cases hk : freshToken k ∈ l
      · exact hk
      · exact absurd ⟨freshToken k, freshToken_isToken k, hk⟩ h
    have hmap_nodup : ((List.range (l.length + 1)).map freshToken).Nodup :=
      List.Pairwise.map freshToken
        (fun a b hab hfeq => hab (freshToken_injective hfeq))
        (List.nodup_range (n := l.length + 1))
    have hsub : (List.range (l.length + 1)).map freshToken ⊆ l := by
      intro x hx
      rw [List.mem_map] at hx
      obtain ⟨k, _, rfl⟩ := hx
      exact hall k
    have hle := List.Nodup.length_le_of_subset hmap_nodup hsub
    have hlen : ((List.range (l.length + 1)).map freshToken).length = l.length + 1 := by
      simp
    omega

example : ∃ t : String, isToken t = true ∧ t ∉ (["a", "b"] : List String) := exists_valid_token_not_mem ["a", "b"]

/-- Valid token lists with the same subject-matching language are equal. -/
private theorem tokenList_eq_of_same_language {tp tq : List String}
    (htp : validSubscribeTokens tp = true) (htq : validSubscribeTokens tq = true)
    (h : ∀ s : List String, s ≠ [] → s.all isToken = true →
      (matchSubjectTokens tp s ↔ matchSubjectTokens tq s)) :
    tp = tq := by
  have htpne : tp ≠ [] := by
    intro h0
    rw [h0] at htp
    exact absurd htp (by decide)
  have htqne : tq ≠ [] := by
    intro h0
    rw [h0] at htq
    exact absurd htq (by decide)
  obtain ⟨z, hzTok, hzNot⟩ := exists_valid_token_not_mem (tp ++ tq)
  have hztp : z ∉ tp := fun hz => hzNot (List.mem_append_left tq hz)
  have hztq : z ∉ tq := fun hz => hzNot (List.mem_append_right tp hz)
  let g : String → String := fun t => if t = "*" then z else t
  have g_ne : ∀ {t : String}, t ≠ "*" → g t = t := by
    intro t ht
    simp only [g]
    exact ite_eq_right ht
  have g_star : ∀ {t : String}, t = "*" → g t = z := by
    intro t ht
    subst ht
    simp only [g]
    exact ite_eq_left trivial
  have closed_no_gt : ∀ l : List String, (∀ t ∈ l, isSubscribeToken t = true) →
      l.all (fun t => t != ">") = true := by
    intro l hsub
    rw [List.all_eq_true]
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken (hsub t ht) with h1 | h1
    · exact bne_iff_ne.mpr (isToken_ne_gt h1)
    · subst h1
      simp
  have subst_len : ∀ l : List String, (l.map g).length = l.length :=
    fun l => List.length_map g
  have subst_tok : ∀ l : List String, (∀ t ∈ l, isSubscribeToken t = true) →
      (l.map g).all isToken = true := by
    intro l
    induction l with
    | nil => intro _; rfl
    | cons t ts ih =>
      intro hsub
      have ht : isSubscribeToken t = true := hsub t (by simp)
      have hts : ∀ u ∈ ts, isSubscribeToken u = true :=
        fun u hu => hsub u (List.mem_cons_of_mem t hu)
      rw [List.map_cons, List.all_cons, Bool.and_eq_true]
      refine ⟨?_, ih hts⟩
      show isToken (g t) = true
      by_cases hstar : t = "*"
      · rw [g_star hstar]
        exact hzTok
      · rw [g_ne hstar]
        rcases isToken_or_star_of_isSubscribeToken ht with h1 | h1
        · exact h1
        · exact absurd h1 hstar
  have subst_zip : ∀ l : List String,
      (l.zip (l.map g)).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
    intro l
    induction l with
    | nil => rfl
    | cons t ts ih =>
      rw [List.map_cons, List.zip_cons_cons, List.all_cons, Bool.and_eq_true]
      refine ⟨?_, ih⟩
      show tokenAccepts t (g t) = true
      by_cases hstar : t = "*"
      · rw [g_star hstar, hstar, tokenAccepts]
        simp
      · rw [g_ne hstar, tokenAccepts]
        simp
  have accepts_left : ∀ {a b : String}, a ≠ "*" → tokenAccepts a b = true → a = b := by
    intro a b ha hc
    rw [tokenAccepts, Bool.or_eq_true] at hc
    rcases hc with hc | hc
    · exact absurd (beq_iff_eq.mp hc) ha
    · exact beq_iff_eq.mp hc
  have zip_app : ∀ (l m u : List String), l.length = m.length →
      (l.zip (m ++ u)).all (fun pair => tokenAccepts pair.1 pair.2)
        = (l.zip m).all (fun pair => tokenAccepts pair.1 pair.2) := by
    intro l m u hlen
    have hz : l.zip (m ++ u) = l.zip m := by
      have h' := List.zip_append (l₁ := l) (r₁ := ([] : List String)) (l₂ := m) (r₂ := u) hlen
      simpa using h'
    rw [hz]
  have closed_iff : ∀ (p s : List String), (∀ t ∈ p, isSubscribeToken t = true) →
      (matchSubjectTokens p s = true ↔ s.length = p.length ∧
        (p.zip s).all (fun pair => tokenAccepts pair.1 pair.2) = true) :=
    fun p s hsub => matchSubjectTokens_closed_zip (closed_no_gt p hsub)
  have open_iff : ∀ (pp s : List String), (∀ t ∈ pp, isSubscribeToken t = true) →
      validSubscribeTokens (pp ++ [">"]) = true →
      (matchSubjectTokens (pp ++ [">"]) s = true ↔ pp.length < s.length ∧
        (pp.zip s).all (fun pair => tokenAccepts pair.1 pair.2) = true) :=
    fun pp s hsub hv => matchSubjectTokens_open_zip (closed_no_gt pp hsub) hv
  have k_match : ∀ (pp : List String), (∀ t ∈ pp, isSubscribeToken t = true) →
      validSubscribeTokens (pp ++ [">"]) = true → ∀ u : List String, u ≠ [] →
      u.all isToken = true →
      matchSubjectTokens (pp ++ [">"]) (pp.map g ++ u) = true := by
    intro pp hsub hv u hune hual
    have hupos : 0 < u.length := List.length_pos_iff.mpr hune
    have hlen : (pp.map g ++ u).length = pp.length + u.length := by
      rw [List.length_append, subst_len]
    have hzip : (pp.zip (pp.map g ++ u)).all
        (fun pair => tokenAccepts pair.1 pair.2) = true := by
      rw [zip_app pp (pp.map g) u (subst_len pp).symm]
      exact subst_zip pp
    exact (open_iff pp _ hsub hv).mpr ⟨by rw [hlen]; omega, hzip⟩
  have closed_eq : ∀ (p q : List String),
      (∀ t ∈ p, isSubscribeToken t = true) →
      (∀ t ∈ q, isSubscribeToken t = true) →
      p ≠ [] → q ≠ [] → z ∉ p → z ∉ q →
      (∀ s : List String, s ≠ [] → s.all isToken = true →
        (matchSubjectTokens p s ↔ matchSubjectTokens q s)) →
      p = q := by
    intro p q hpSub hqSub hpne hqne hzp hzq hpq
    have hspAll : (p.map g).all isToken = true := subst_tok p hpSub
    have hsqAll : (q.map g).all isToken = true := subst_tok q hqSub
    have hspNe : p.map g ≠ [] :=
      List.length_pos_iff.mp (by rw [subst_len]; exact List.length_pos_iff.mpr hpne)
    have hsqNe : q.map g ≠ [] :=
      List.length_pos_iff.mp (by rw [subst_len]; exact List.length_pos_iff.mpr hqne)
    have hp_match : matchSubjectTokens p (p.map g) = true :=
      (closed_iff p _ hpSub).mpr ⟨subst_len p, subst_zip p⟩
    have hq_match : matchSubjectTokens q (q.map g) = true :=
      (closed_iff q _ hqSub).mpr ⟨subst_len q, subst_zip q⟩
    have hq_sp : matchSubjectTokens q (p.map g) = true :=
      (hpq (p.map g) hspNe hspAll).mp hp_match
    have hp_sq : matchSubjectTokens p (q.map g) = true :=
      (hpq (q.map g) hsqNe hsqAll).mpr hq_match
    obtain ⟨hq_len, hq_zip⟩ := (closed_iff q _ hqSub).mp hq_sp
    obtain ⟨hp_len, hp_zip⟩ := (closed_iff p _ hpSub).mp hp_sq
    have hlen : p.length = q.length := by
      rw [← subst_len p]
      exact hq_len
    have hpoint : ∀ i (hi : i < p.length) (hi' : i < q.length), p[i] = q[i] := by
      intro i hi hi'
      have hiqm : i < (q.map g).length := by rw [subst_len]; exact hi'
      have hipm : i < (p.map g).length := by rw [subst_len]; exact hi
      have ha : tokenAccepts (p[i]) ((q.map g)[i]) = true :=
        zip_all_getElem (l := p) (m := q.map g) (f := tokenAccepts) hp_zip hi hiqm
      have hb : tokenAccepts (q[i]) ((p.map g)[i]) = true :=
        zip_all_getElem (l := q) (m := p.map g) (f := tokenAccepts) hq_zip hi' hipm
      rw [List.getElem_map] at ha hb
      by_cases hpstar : p[i] = "*"
      · by_cases hqstar : q[i] = "*"
        · rw [hpstar, hqstar]
        · exfalso
          rw [g_star hpstar] at hb
          exact hzq (List.mem_iff_getElem.mpr ⟨i, hi', accepts_left hqstar hb⟩)
      · by_cases hqstar : q[i] = "*"
        · exfalso
          rw [g_star hqstar] at ha
          exact hzp (List.mem_iff_getElem.mpr ⟨i, hi, accepts_left hpstar ha⟩)
        · rw [g_ne hqstar] at ha
          exact accepts_left hpstar ha
    exact List.ext_getElem hlen hpoint
  have open_closed_false : ∀ (pp q : List String),
      (∀ t ∈ pp, isSubscribeToken t = true) →
      validSubscribeTokens (pp ++ [">"]) = true →
      (∀ t ∈ q, isSubscribeToken t = true) →
      (∀ s : List String, s ≠ [] → s.all isToken = true →
        (matchSubjectTokens (pp ++ [">"]) s ↔ matchSubjectTokens q s)) →
      False := by
    intro pp q hppSub hvpp hqSub hpq
    have s3all : (pp.map g ++ [z]).all isToken = true := by
      rw [List.all_append]
      simp [subst_tok pp hppSub, hzTok]
    have s5all : (pp.map g ++ [z, z]).all isToken = true := by
      rw [List.all_append]
      simp [subst_tok pp hppSub, hzTok]
    have s3len : (pp.map g ++ [z]).length = pp.length + 1 := by
      rw [List.length_append, subst_len]
      simp
    have s5len : (pp.map g ++ [z, z]).length = pp.length + 2 := by
      rw [List.length_append, subst_len]
      simp
    have h3 : matchSubjectTokens (pp ++ [">"]) (pp.map g ++ [z]) = true :=
      k_match pp hppSub hvpp [z] (by simp) (by simp [hzTok])
    have h5 : matchSubjectTokens (pp ++ [">"]) (pp.map g ++ [z, z]) = true :=
      k_match pp hppSub hvpp [z, z] (by simp) (by simp [hzTok])
    have q3 : matchSubjectTokens q (pp.map g ++ [z]) = true :=
      (hpq _ (by simp) s3all).mp h3
    have q5 : matchSubjectTokens q (pp.map g ++ [z, z]) = true :=
      (hpq _ (by simp) s5all).mp h5
    obtain ⟨e1, _⟩ := (closed_iff q _ hqSub).mp q3
    obtain ⟨e2, _⟩ := (closed_iff q _ hqSub).mp q5
    rw [s3len] at e1
    rw [s5len] at e2
    omega
  have open_prefix : ∀ (l : List String), (∃ rest, l.reverse = ">" :: rest) →
      ∃ pp, l = pp ++ [">"] := by
    intro l hopen
    obtain ⟨rest, hrest⟩ := hopen
    refine ⟨rest.reverse, ?_⟩
    have hh := congrArg List.reverse hrest
    simpa using hh
  by_cases htpOpen : ∃ rest, tp.reverse = ">" :: rest
  · by_cases htqOpen : ∃ rest, tq.reverse = ">" :: rest
    · obtain ⟨pp, htpE⟩ := open_prefix tp htpOpen
      obtain ⟨qq, htqE⟩ := open_prefix tq htqOpen
      have hppSub : ∀ t ∈ pp, isSubscribeToken t = true :=
        validSubscribeTokens_append_gt_all (l := pp) (by rw [← htpE]; exact htp)
      have hqqSub : ∀ t ∈ qq, isSubscribeToken t = true :=
        validSubscribeTokens_append_gt_all (l := qq) (by rw [← htqE]; exact htq)
      have hzpp : z ∉ pp :=
        fun hz => hztp (by rw [htpE]; exact List.mem_append_left _ hz)
      have hzqq : z ∉ qq :=
        fun hz => hztq (by rw [htqE]; exact List.mem_append_left _ hz)
      have s3ne : pp.map g ++ [z] ≠ [] := by simp
      have s4ne : qq.map g ++ [z] ≠ [] := by simp
      have s3all : (pp.map g ++ [z]).all isToken = true := by
        rw [List.all_append]
        simp [subst_tok pp hppSub, hzTok]
      have s4all : (qq.map g ++ [z]).all isToken = true := by
        rw [List.all_append]
        simp [subst_tok qq hqqSub, hzTok]
      have s3len : (pp.map g ++ [z]).length = pp.length + 1 := by
        rw [List.length_append, subst_len]
        simp
      have s4len : (qq.map g ++ [z]).length = qq.length + 1 := by
        rw [List.length_append, subst_len]
        simp
      have h3 : matchSubjectTokens (pp ++ [">"]) (pp.map g ++ [z]) = true :=
        k_match pp hppSub (by rw [← htpE]; exact htp) [z] (by simp) (by simp [hzTok])
      have h4 : matchSubjectTokens (qq ++ [">"]) (qq.map g ++ [z]) = true :=
        k_match qq hqqSub (by rw [← htqE]; exact htq) [z] (by simp) (by simp [hzTok])
      have qqH3 : matchSubjectTokens (qq ++ [">"]) (pp.map g ++ [z]) = true := by
        rw [← htqE]
        exact (h _ s3ne s3all).mp (by rw [htpE]; exact h3)
      have ppH4 : matchSubjectTokens (pp ++ [">"]) (qq.map g ++ [z]) = true := by
        rw [← htpE]
        exact (h _ s4ne s4all).mpr (by rw [htqE]; exact h4)
      have hqq_le : qq.length ≤ pp.length := by
        have h := ((open_iff qq _ hqqSub (by rw [← htqE]; exact htq)).mp qqH3).1
        rw [s3len] at h
        exact Nat.lt_succ_iff.mp h
      have hpp_le : pp.length ≤ qq.length := by
        have h := ((open_iff pp _ hppSub (by rw [← htpE]; exact htp)).mp ppH4).1
        rw [s4len] at h
        exact Nat.lt_succ_iff.mp h
      have hlen : pp.length = qq.length := Nat.le_antisymm hpp_le hqq_le
      have qqzip3 : (qq.zip (pp.map g)).all
          (fun pair => tokenAccepts pair.1 pair.2) = true := by
        have hzip : (qq.zip (pp.map g ++ [z])).all
            (fun pair => tokenAccepts pair.1 pair.2) = true :=
          ((open_iff qq _ hqqSub (by rw [← htqE]; exact htq)).mp qqH3).2
        rwa [zip_app qq (pp.map g) [z] (by rw [subst_len]; exact hlen.symm)] at hzip
      have ppzip4 : (pp.zip (qq.map g)).all
          (fun pair => tokenAccepts pair.1 pair.2) = true := by
        have hzip : (pp.zip (qq.map g ++ [z])).all
            (fun pair => tokenAccepts pair.1 pair.2) = true :=
          ((open_iff pp _ hppSub (by rw [← htpE]; exact htp)).mp ppH4).2
        rwa [zip_app pp (qq.map g) [z] (by rw [subst_len]; exact hlen)] at hzip
      have hpp_eq_qq : pp = qq := by
        refine List.ext_getElem hlen ?_
        intro i hiP hiQ
        have hiqm : i < (qq.map g).length := by rw [subst_len]; exact hiQ
        have hipm : i < (pp.map g).length := by rw [subst_len]; exact hiP
        have ha : tokenAccepts (pp[i]) ((qq.map g)[i]) = true :=
          zip_all_getElem (l := pp) (m := qq.map g) (f := tokenAccepts) ppzip4 hiP hiqm
        have hb : tokenAccepts (qq[i]) ((pp.map g)[i]) = true :=
          zip_all_getElem (l := qq) (m := pp.map g) (f := tokenAccepts) qqzip3 hiQ hipm
        rw [List.getElem_map] at ha hb
        by_cases hpstar : pp[i] = "*"
        · by_cases hqstar : qq[i] = "*"
          · rw [hpstar, hqstar]
          · exfalso
            rw [g_star hpstar] at hb
            exact hzqq (List.mem_iff_getElem.mpr ⟨i, hiQ, accepts_left hqstar hb⟩)
        · by_cases hqstar : qq[i] = "*"
          · exfalso
            rw [g_star hqstar] at ha
            exact hzpp (List.mem_iff_getElem.mpr ⟨i, hiP, accepts_left hpstar ha⟩)
          · rw [g_ne hqstar] at ha
            exact accepts_left hpstar ha
      rw [htpE, htqE, hpp_eq_qq]
    · obtain ⟨pp, htpE⟩ := open_prefix tp htpOpen
      have hppSub : ∀ t ∈ pp, isSubscribeToken t = true :=
        validSubscribeTokens_append_gt_all (l := pp) (by rw [← htpE]; exact htp)
      have htqSub : ∀ t ∈ tq, isSubscribeToken t = true :=
        validSubscribeTokens_all_of_no_gt_end htq htqOpen
      have hpq : ∀ s : List String, s ≠ [] → s.all isToken = true →
          (matchSubjectTokens (pp ++ [">"]) s ↔ matchSubjectTokens tq s) := by
        intro s hsne hsall
        rw [← htpE]
        exact h s hsne hsall
      exact (open_closed_false pp tq hppSub (by rw [← htpE]; exact htp) htqSub hpq).elim
  · by_cases htqOpen : ∃ rest, tq.reverse = ">" :: rest
    · obtain ⟨qq, htqE⟩ := open_prefix tq htqOpen
      have hqqSub : ∀ t ∈ qq, isSubscribeToken t = true :=
        validSubscribeTokens_append_gt_all (l := qq) (by rw [← htqE]; exact htq)
      have htpSub : ∀ t ∈ tp, isSubscribeToken t = true :=
        validSubscribeTokens_all_of_no_gt_end htp htpOpen
      have hqp : ∀ s : List String, s ≠ [] → s.all isToken = true →
          (matchSubjectTokens (qq ++ [">"]) s ↔ matchSubjectTokens tp s) := by
        intro s hsne hsall
        rw [← htqE]
        exact (h s hsne hsall).symm
      exact (open_closed_false qq tp hqqSub (by rw [← htqE]; exact htq) htpSub hqp).elim
    · have htpSub : ∀ t ∈ tp, isSubscribeToken t = true :=
        validSubscribeTokens_all_of_no_gt_end htp htpOpen
      have htqSub : ∀ t ∈ tq, isSubscribeToken t = true :=
        validSubscribeTokens_all_of_no_gt_end htq htqOpen
      exact closed_eq tp tq htpSub htqSub htpne htqne hztp hztq h

example : (["orders", "*"] : List String) = ["orders", "*"] :=
  tokenList_eq_of_same_language (by decide) (by decide) (fun s _ _ => Iff.rfl)

/-- Valid subscription patterns matching exactly the same valid publish
subjects are equal strings. -/
theorem language_injective {p q : String}
    (hp : isSubscribeSubject p = true) (hq : isSubscribeSubject q = true)
    (h : ∀ subject, isPublishSubject subject = true →
      (subjectMatches p subject ↔ subjectMatches q subject)) :
    p = q := by
  have hpoint : ∀ s : List String, s ≠ [] → s.all isToken = true →
      (matchSubjectTokens (splitTokens p) s ↔ matchSubjectTokens (splitTokens q) s) := by
    intro s hne hall
    have hpub : isPublishSubject (joinTokens s) = true := isPublishSubject_joinTokens hne hall
    have hsvalid : validSubscribeTokens s = true := validSubscribeTokens_of_isToken hne hall
    have hsplit := splitTokens_joinTokens_of_valid s hsvalid
    have hiff := h (joinTokens s) hpub
    constructor
    · intro hm
      have hpm : subjectMatches p (joinTokens s) := ⟨hp, hpub, by rw [hsplit]; exact hm⟩
      simpa [hsplit] using (hiff.mp hpm).2.2
    · intro hm
      have hqm : subjectMatches q (joinTokens s) := ⟨hq, hpub, by rw [hsplit]; exact hm⟩
      simpa [hsplit] using (hiff.mpr hqm).2.2
  have heq : splitTokens p = splitTokens q :=
    tokenList_eq_of_same_language (tp := splitTokens p) (tq := splitTokens q) hp hq hpoint
  calc p = joinTokens (splitTokens p) := (joinTokens_splitTokens_of_valid hp).symm
    _ = joinTokens (splitTokens q) := by rw [heq]
    _ = q := joinTokens_splitTokens_of_valid hq

example : "a.*" = "a.*" :=
  language_injective (p := "a.*") (q := "a.*") (by decide) (by decide)
    (fun subject _ => Iff.rfl)

/-- Every valid subject of a cell whose whole language an interest contains is
matched by that interest. -/
private theorem cellInLanguage_sound {cell : List String} {q : String}
    (hcell : cell.all isSubscribeToken = true)
    (hq : isSubscribeSubject q = true)
    (h : cellInLanguage cell q = true)
    (S : List String) (hS : S.all isToken = true) (hlen : S.length = cell.length)
    (hmatch : matchSubjectTokens cell S = true) :
    subjectMatches q (joinTokens S) := by
  have hcell_gt : cell.all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    have hsub := List.all_eq_true.mp hcell t ht
    rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
    · simpa [isToken_ne_gt h']
    · rw [h']; decide
  have hcellzip : (cell.zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true :=
    ((matchSubjectTokens_closed_zip (tp := cell) (ss := S) hcell_gt).mp hmatch).2
  have step : ∀ c p s : String, tokenImplies c p = true → tokenAccepts c s = true → tokenAccepts p s = true := by
    intro c p s hti hcs
    unfold tokenImplies at hti
    by_cases hp : p = "*"
    · simp [tokenAccepts, hp]
    · have hti' : (c != "*" && c == p) = true := by simpa [hp] using hti
      obtain ⟨hcne, hcp⟩ := Bool.and_eq_true_iff.mp hti'
      have hcne' : c ≠ "*" := by
        intro hc; rw [hc] at hcne; simp at hcne
      unfold tokenAccepts at hcs
      rw [Bool.or_eq_true] at hcs
      have hps : p = s := by
        rcases hcs with hc1 | hc2
        · exact absurd (beq_iff_eq.mp hc1) hcne'
        · exact (beq_iff_eq.mp hcp).symm.trans (beq_iff_eq.mp hc2)
      simp [tokenAccepts, hps]
  have hlang := h
  unfold cellInLanguage at hlang
  dsimp only at hlang
  rw [Bool.and_eq_true] at hlang
  obtain ⟨hlenOk, hzip⟩ := hlang
  cases hqo : coverOpen q with
  | true =>
    have hlenOk' : decide ((coverPrefix q).length < cell.length) = true := by
      simpa [hqo] using hlenOk
    have hlt : (coverPrefix q).length < cell.length := of_decide_eq_true hlenOk'
    have hsplit := splitTokens_eq_coverPrefix_append_gt_of_open hqo
    have hgt : validSubscribeTokens (coverPrefix q ++ [">"]) = true := by
      have h0 := hq
      unfold isSubscribeSubject at h0
      rw [hsplit] at h0
      exact h0
    have hqallne : (coverPrefix q).all (fun t => t != ">") = true := by
      rw [List.all_eq_true]
      intro t ht
      have hsub := validSubscribeTokens_append_gt_all (l := coverPrefix q) hgt t ht
      rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
      · simpa [isToken_ne_gt h']
      · rw [h']; decide
    have hzipS : ((coverPrefix q).zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
      rw [List.all_eq_true]
      intro pair hpair
      obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpair
      rw [← heq, List.getElem_zip]
      have hiq : i < (coverPrefix q).length := by
        have h0 := hi; rw [List.length_zip] at h0
        exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
      have hiS : i < S.length := by
        have h0 := hi; rw [List.length_zip] at h0
        exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
      have hicell : i < cell.length := Nat.lt_trans hiq hlt
      exact step _ _ _
        (zip_all_getElem (l := coverPrefix q) (m := cell) (f := fun a b => tokenImplies b a) hzip hiq hicell)
        (zip_all_getElem (l := cell) (m := S) (f := tokenAccepts) hcellzip hicell hiS)
    have hmq : matchSubjectTokens (splitTokens q) S = true := by
      rw [hsplit]
      exact (matchSubjectTokens_open_zip (pp := coverPrefix q) (ss := S) hqallne hgt).mpr
        ⟨by rw [hlen]; exact hlt, hzipS⟩
    have hSne : S ≠ [] := by
      intro hne
      have h0 : cell.length = 0 := by rw [← hlen, hne]; rfl
      have := Nat.lt_of_le_of_lt (Nat.zero_le _) hlt
      omega
    have hSvalid : validSubscribeTokens S = true := validSubscribeTokens_of_isToken hSne hS
    have hpub : isPublishSubject (joinTokens S) = true := isPublishSubject_joinTokens hSne hS
    have hsplitS := splitTokens_joinTokens_of_valid S hSvalid
    refine ⟨hq, hpub, ?_⟩
    rw [hsplitS]
    exact hmq
  | false =>
    have hlenOk' : decide (cell.length = (splitTokens q).length) = true := by
      simpa [hqo] using hlenOk
    have heq : cell.length = (splitTokens q).length := of_decide_eq_true hlenOk'
    have hsp := coverPrefix_eq_of_closed hqo
    have hqallne : (splitTokens q).all (fun t => t != ">") = true := by
      rw [List.all_eq_true]
      intro t ht
      have h0 := hq
      unfold isSubscribeSubject at h0
      have hsub := validSubscribeTokens_all_of_no_gt_end h0 (coverOpen_false_no_gt hqo) t ht
      rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
      · simpa [isToken_ne_gt h']
      · rw [h']; decide
    have hzipS : ((coverPrefix q).zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
      rw [List.all_eq_true]
      intro pair hpair
      obtain ⟨i, hi, heq'⟩ := List.mem_iff_getElem.mp hpair
      rw [← heq', List.getElem_zip]
      have hiq : i < (coverPrefix q).length := by
        have h0 := hi; rw [List.length_zip] at h0
        exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
      have hiS : i < S.length := by
        have h0 := hi; rw [List.length_zip] at h0
        exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
      have hicell : i < cell.length := by
        rw [heq, ← hsp]
        exact hiq
      exact step _ _ _
        (zip_all_getElem (l := coverPrefix q) (m := cell) (f := fun a b => tokenImplies b a) hzip hiq hicell)
        (zip_all_getElem (l := cell) (m := S) (f := tokenAccepts) hcellzip hicell hiS)
    have hmq : matchSubjectTokens (splitTokens q) S = true := by
      rw [← hsp]
      exact (matchSubjectTokens_closed_zip (tp := coverPrefix q) (ss := S)
        (by rw [hsp]; exact hqallne)).mpr
        ⟨by rw [hlen, hsp]; exact heq, hzipS⟩
    have hSne : S ≠ [] := by
      intro hne
      have hqne : splitTokens q ≠ [] := by
        intro hq0
        have h0 := hq
        unfold isSubscribeSubject at h0
        rw [hq0] at h0
        simp [validSubscribeTokens] at h0
      have hpos : 0 < (splitTokens q).length := List.length_pos_iff.mpr hqne
      have h0 : S.length = 0 := by rw [hne]; rfl
      omega
    have hSvalid : validSubscribeTokens S = true := validSubscribeTokens_of_isToken hSne hS
    have hpub : isPublishSubject (joinTokens S) = true := isPublishSubject_joinTokens hSne hS
    have hsplitS := splitTokens_joinTokens_of_valid S hSvalid
    refine ⟨hq, hpub, ?_⟩
    rw [hsplitS]
    exact hmq

example : subjectMatches "orders.*" (joinTokens ["orders", "created"]) :=
  cellInLanguage_sound (q := "orders.*") (cell := ["orders", "*"])
    (by decide) (by decide) (by decide) ["orders", "created"] (by decide) (by decide) (by decide)

/-- A covered cell has a valid interest whose language contains it. -/
private theorem cellCovered_exists {cell : List String} {interests : List String}
    (hJvalid : ∀ q ∈ interests, isSubscribeSubject q = true)
    (h : cellCovered cell interests = true) :
    ∃ q, q ∈ interests ∧ isSubscribeSubject q = true ∧ cellInLanguage cell q = true := by
  unfold cellCovered at h
  obtain ⟨q, hqmem, hq⟩ := List.any_eq_true.mp h
  exact ⟨q, hqmem, hJvalid q hqmem, hq⟩

example : ∃ q, q ∈ ["orders.*"] ∧ isSubscribeSubject q = true ∧
    cellInLanguage ["orders", "*"] q = true :=
  cellCovered_exists (by decide) (by decide)

/-- For an open pattern, a subject matched at length `L` lies in the enumerated
cell of length `L`. -/
private theorem open_cell_of_match {p : String} {S : List String}
    (hp : isSubscribeSubject p = true)
    (hopen : coverOpen p = true)
    (hmatch : matchSubjectTokens (splitTokens p) S = true) :
    (coverPrefix p).length < S.length ∧
      matchSubjectTokens (coverPrefix p ++ List.replicate (S.length - (coverPrefix p).length) "*") S = true := by
  have star_suffix_match : ∀ (qp S : List String),
      qp.all (fun t => t != ">") = true →
      qp.length < S.length →
      (qp.zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true →
      matchSubjectTokens (qp ++ List.replicate (S.length - qp.length) "*") S = true := by
    intro qp
    induction qp with
    | nil =>
      intro S hne hlt hzip
      clear hne hlt hzip
      have hrec : matchSubjectTokens (List.replicate S.length "*") S = true := by
        induction S with
        | nil => rfl
        | cons t ts ih =>
          rw [List.length_cons, List.replicate_succ, matchSubjectTokens_cons_star]
          exact ih
      simpa using hrec
    | cons a qp' ih =>
      intro S hne hlt hzip
      have hne' : qp'.all (fun t => t != ">") = true := by
        have h0 := hne
        rw [List.all_cons] at h0
        exact (Bool.and_eq_true_iff.mp h0).2
      have hagt : a ≠ ">" := by
        have h0 := List.all_eq_true.mp hne a (by simp)
        intro ha
        rw [ha] at h0
        simp at h0
      cases S with
      | nil => simp at hlt
      | cons s ss =>
        have hlt' : qp'.length < ss.length := by
          have h0 := hlt; simp only [List.length_cons] at h0; omega
        have hheadzip : tokenAccepts a s = true := by
          simpa using List.all_eq_true.mp hzip (a, s) (by simp)
        have htailzip : (qp'.zip ss).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
          have h0 := hzip
          rw [List.zip_cons_cons, List.all_cons] at h0
          exact (Bool.and_eq_true_iff.mp h0).2
        have hrec := ih ss hne' hlt' htailzip
        have hk : (s :: ss).length - (a :: qp').length = ss.length - qp'.length := by
          simp only [List.length_cons]; omega
        rw [List.cons_append]
        rw [show List.replicate ((s :: ss).length - (a :: qp').length) "*" =
            List.replicate (ss.length - qp'.length) "*" from by rw [hk]]
        rw [matchSubjectTokens_cons_tokenAccepts hagt]
        rw [hheadzip]
        simpa using hrec
  have hsp := splitTokens_eq_coverPrefix_append_gt_of_open hopen
  have hgt : validSubscribeTokens (coverPrefix p ++ [">"]) = true := by
    have h0 := hp
    unfold isSubscribeSubject at h0
    rw [hsp] at h0
    exact h0
  have hqallne : (coverPrefix p).all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    have hsub := validSubscribeTokens_append_gt_all (l := coverPrefix p) hgt t ht
    rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
    · simpa [isToken_ne_gt h']
    · rw [h']; decide
  have hmatch' : matchSubjectTokens (coverPrefix p ++ [">"]) S = true := by
    rw [← hsp]
    exact hmatch
  obtain ⟨hlt, hzip⟩ :=
    (matchSubjectTokens_open_zip (pp := coverPrefix p) (ss := S) hqallne hgt).mp hmatch'
  exact ⟨hlt, star_suffix_match (coverPrefix p) S hqallne hlt hzip⟩

example :
    (coverPrefix "orders.>").length < (["orders", "created"] : List String).length ∧
      matchSubjectTokens (coverPrefix "orders.>" ++
        List.replicate ((["orders", "created"] : List String).length - (coverPrefix "orders.>").length) "*")
        ["orders", "created"] = true :=
  open_cell_of_match (by decide) (by decide) (by decide)

/-- An open interest containing a cell with an all-`*` suffix contains every longer
such cell. -/
private theorem cellInLanguage_stable {pp : List String} {q : String} {k k' : Nat}
    (hopen : coverOpen q = true) (hkk : k ≤ k')
    (h : cellInLanguage (pp ++ List.replicate (k + 1) "*") q = true) :
    cellInLanguage (pp ++ List.replicate (k' + 1) "*") q = true := by
  have hdef : ∀ (cell : List String), cellInLanguage cell q =
      (decide ((coverPrefix q).length < cell.length) &&
        ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) := by
    intro cell
    unfold cellInLanguage
    rw [hopen]
    simp
  have h' := h
  rw [hdef] at h'
  rw [Bool.and_eq_true] at h'
  obtain ⟨hlenOk, hzip⟩ := h'
  have hlt : (coverPrefix q).length < (pp ++ List.replicate (k + 1) "*").length :=
    of_decide_eq_true hlenOk
  have hlt' : (coverPrefix q).length < (pp ++ List.replicate (k' + 1) "*").length := by
    simp only [List.length_append, List.length_replicate] at hlt ⊢
    omega
  have hzip' : ((coverPrefix q).zip (pp ++ List.replicate (k' + 1) "*")).all
      (fun pair => tokenImplies pair.2 pair.1) = true := by
    rw [List.all_eq_true]
    intro pair hpair
    obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpair
    rw [← heq, List.getElem_zip]
    have hiq : i < (coverPrefix q).length := by
      have h0 := hi; rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
    have hic' : i < (pp ++ List.replicate (k' + 1) "*").length := by
      have h0 := hi; rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
    have hic : i < (pp ++ List.replicate (k + 1) "*").length :=
      Nat.lt_of_lt_of_le hiq (Nat.le_of_lt hlt)
    have htoken : (pp ++ List.replicate (k + 1) "*")[i] =
        (pp ++ List.replicate (k' + 1) "*")[i] := by
      by_cases hip : i < pp.length
      · rw [List.getElem_append_left hip, List.getElem_append_left hip]
      · rw [List.getElem_append_right (Nat.le_of_not_lt hip),
          List.getElem_append_right (Nat.le_of_not_lt hip)]
        have hik : i - pp.length < (List.replicate (k + 1) "*").length := by
          simp only [List.length_replicate]
          have h0 := hic
          simp only [List.length_append, List.length_replicate] at h0
          omega
        have hik' : i - pp.length < (List.replicate (k' + 1) "*").length := by
          simp only [List.length_replicate]
          have h0 := hic'
          simp only [List.length_append, List.length_replicate] at h0
          omega
        rw [List.getElem_replicate hik, List.getElem_replicate hik']
    have hzi := List.all_eq_true.mp hzip
      ((coverPrefix q)[i], (pp ++ List.replicate (k + 1) "*")[i]) (by
        rw [List.mem_iff_getElem]
        refine ⟨i, ?_, ?_⟩
        · rw [List.length_zip]
          exact Nat.lt_min.mpr ⟨hiq, hic⟩
        · rw [List.getElem_zip])
    show tokenImplies ((pp ++ List.replicate (k' + 1) "*")[i]) ((coverPrefix q)[i]) = true
    rw [← htoken]
    exact hzi
  rw [hdef]
  rw [Bool.and_eq_true]
  exact ⟨decide_eq_true hlt', hzip'⟩

example : cellInLanguage (["orders"] ++ List.replicate (2 + 1) "*") "orders.>" = true :=
  cellInLanguage_stable (pp := ["orders"]) (q := "orders.>") (k := 0) (k' := 2)
    (by decide) (by decide) (by decide)

/-- If no interest contains a nonempty cell, a valid subject in the cell avoids
every interest. -/
private theorem cell_not_contained_witness {cell : List String} {interests : List String}
    (hcell : cell.all isSubscribeToken = true)
    (hcellNe : cell ≠ [])
    (hJvalid : ∀ q ∈ interests, isSubscribeSubject q = true)
    (hno : ∀ q ∈ interests, cellInLanguage cell q = false) :
    ∃ S, S.all isToken = true ∧ S.length = cell.length ∧
      matchSubjectTokens cell S = true ∧
      ∀ q ∈ interests, matchSubjectTokens (splitTokens q) S = false := by
  let A : List String := (interests.map coverPrefix).flatten
  obtain ⟨f, hfTok, hfNotMem⟩ := exists_valid_token_not_mem A
  let S : List String := cell.map (fun c => if c == "*" then f else c)
  have hSdef : S = cell.map (fun c => if c == "*" then f else c) := rfl
  have hlenS : S.length = cell.length := by
    rw [hSdef]; simp
  have hSne : S ≠ [] := by
    intro hS0
    apply hcellNe
    have h0 := hlenS
    rw [hS0] at h0
    simpa using h0.symm
  have hcellne : cell.all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    have hsub := List.all_eq_true.mp hcell t ht
    rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
    · simpa [isToken_ne_gt h']
    · rw [h']; decide
  have hSall : S.all isToken = true := by
    rw [List.all_eq_true]
    intro s hs
    rw [hSdef, List.mem_map] at hs
    obtain ⟨c, hc, rfl⟩ := hs
    by_cases hcstar : c = "*"
    · simp [hcstar, hfTok]
    · have hsub := List.all_eq_true.mp hcell c hc
      rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
      · simp [hcstar, h']
      · exact absurd h' hcstar
  have hzipcell : (cell.zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
    rw [List.all_eq_true]
    intro pair hpair
    obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpair
    rw [← heq, List.getElem_zip]
    have hic : i < cell.length := by
      have h0 := hi; rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
    have hiS : i < S.length := by
      have h0 := hi; rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
    by_cases hcstar : cell[i] = "*"
    · have hcond : (cell[i] == "*") = true := beq_iff_eq.mpr hcstar
      have hsi : S[i] = f := by
        dsimp only [S]
        rw [List.getElem_map]
        rw [ite_eq_left hcond]
      rw [hsi]
      rw [hcstar]
      simp [tokenAccepts]
    · have hcond : (cell[i] == "*") = false := beq_eq_false_iff_ne.mpr hcstar
      have hsi : S[i] = cell[i] := by
        dsimp only [S]
        rw [List.getElem_map]
        rw [ite_eq_right (by rw [hcond]; decide)]
      rw [hsi]
      simp [tokenAccepts, hcond]
  have hmatchCell : matchSubjectTokens cell S = true :=
    (matchSubjectTokens_closed_zip (tp := cell) (ss := S) hcellne).mpr ⟨hlenS, hzipcell⟩
  refine ⟨S, hSall, hlenS, hmatchCell, ?_⟩
  have hinv : ∀ p s : String, tokenAccepts p s = true → p = "*" ∨ p = s := by
    intro p s h
    unfold tokenAccepts at h
    rw [Bool.or_eq_true] at h
    rcases h with h | h
    · exact Or.inl (beq_iff_eq.mp h)
    · exact Or.inr (beq_iff_eq.mp h)
  have hself : ∀ p : String, tokenImplies p p = true := by
    intro p
    by_cases hp : (p == "*") = true
    · simp [tokenImplies, hp]
    · have hf : (p == "*") = false := Bool.eq_false_iff.mpr hp
      have hne : p ≠ "*" := beq_eq_false_iff_ne.mp hf
      simp [tokenImplies, hf, hne]
  have hstarImpl : ∀ c : String, tokenImplies c "*" = true := by
    intro c
    simp [tokenImplies]
  intro q hqmem
  have hqvalid : isSubscribeSubject q = true := hJvalid q hqmem
  have hlang :
      ((if coverOpen q then decide ((coverPrefix q).length < cell.length)
        else decide (cell.length = (splitTokens q).length)) &&
      ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1)) = false := by
    have h0 := hno q hqmem
    unfold cellInLanguage at h0
    dsimp only at h0
    exact h0
  have contrap :
      ((coverPrefix q).zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true →
      ((coverPrefix q).zip cell).all (fun pair => tokenImplies pair.2 pair.1) = false →
      False := by
    intro hzipS hzipC
    obtain ⟨pair, hpairmem, hpairTrue⟩ := List.all_eq_false.mp hzipC
    obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpairmem
    have hiqp : i < (coverPrefix q).length := by
      have h0 := hi
      rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_left _ _)
    have hicell : i < cell.length := by
      have h0 := hi
      rw [List.length_zip] at h0
      exact Nat.lt_of_lt_of_le h0 (Nat.min_le_right _ _)
    have hiS : i < S.length := by rw [hlenS]; exact hicell
    have hti : tokenImplies cell[i] (coverPrefix q)[i] = false := by
      have hne : ¬(tokenImplies cell[i] (coverPrefix q)[i] = true) := by
        intro htrue
        apply hpairTrue
        rw [← heq, List.getElem_zip]
        exact htrue
      cases h : tokenImplies cell[i] (coverPrefix q)[i] <;> simp_all
    have haccQ : tokenAccepts (coverPrefix q)[i] S[i] = true :=
      zip_all_getElem (l := coverPrefix q) (m := S) (f := tokenAccepts) hzipS hiqp hiS
    have haccC : tokenAccepts cell[i] S[i] = true :=
      zip_all_getElem (l := cell) (m := S) (f := tokenAccepts) hzipcell hicell hiS
    rcases hinv cell[i] S[i] haccC with hcstar | hceq
    · have hSf : S[i] = f := by
        dsimp only [S]
        rw [List.getElem_map]
        rw [ite_eq_left (beq_iff_eq.mpr hcstar)]
      rcases hinv (coverPrefix q)[i] S[i] haccQ with hqstar | hqeq
      · rw [hcstar, hqstar] at hti
        rw [hstarImpl "*"] at hti
        exact Bool.noConfusion hti
      · have hmemA : (coverPrefix q)[i] ∈ A := by
          show (coverPrefix q)[i] ∈ (interests.map coverPrefix).flatten
          rw [List.mem_flatten]
          exact ⟨coverPrefix q, List.mem_map.mpr ⟨q, hqmem, rfl⟩, List.getElem_mem hiqp⟩
        exact hfNotMem (hqeq.trans hSf ▸ hmemA)
    · rcases hinv (coverPrefix q)[i] S[i] haccQ with hqstar | hqeq
      · rw [hqstar] at hti
        rw [hstarImpl cell[i]] at hti
        exact Bool.noConfusion hti
      · rw [hqeq.trans hceq.symm] at hti
        rw [hself cell[i]] at hti
        exact Bool.noConfusion hti
  by_cases hm : matchSubjectTokens (splitTokens q) S = true
  · exfalso
    cases hqo : coverOpen q with
    | true =>
      have hsp : splitTokens q = coverPrefix q ++ [">"] :=
        splitTokens_eq_coverPrefix_append_gt_of_open hqo
      have hm' : matchSubjectTokens (coverPrefix q ++ [">"]) S = true := by
        rw [hsp] at hm
        exact hm
      have hgt : validSubscribeTokens (coverPrefix q ++ [">"]) = true := by
        have h0 := hqvalid
        unfold isSubscribeSubject at h0
        rw [hsp] at h0
        exact h0
      have hqallne : (coverPrefix q).all (fun t => t != ">") = true := by
        rw [List.all_eq_true]
        intro t ht
        have hsub := validSubscribeTokens_append_gt_all (l := coverPrefix q) hgt t ht
        rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
        · simp [isToken_ne_gt h']
        · rw [h']; decide
      have hz := (matchSubjectTokens_open_zip (pp := coverPrefix q) (ss := S) hqallne hgt).mp hm'
      rcases Bool.and_eq_false_iff.mp hlang with hlenFalse | hzipFalse
      · have hlenDec : decide ((coverPrefix q).length < cell.length) = false := by
          simpa [hqo] using hlenFalse
        have hlt : (coverPrefix q).length < cell.length := by
          rw [← hlenS]
          exact hz.1
        exact of_decide_eq_false hlenDec hlt
      · exact contrap hz.2 hzipFalse
    | false =>
      have hsp : coverPrefix q = splitTokens q := coverPrefix_eq_of_closed hqo
      have hqallne : (splitTokens q).all (fun t => t != ">") = true := by
        rw [List.all_eq_true]
        intro t ht
        have h0 := hqvalid
        unfold isSubscribeSubject at h0
        have hsub := validSubscribeTokens_all_of_no_gt_end h0 (coverOpen_false_no_gt hqo) t ht
        rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
        · simp [isToken_ne_gt h']
        · rw [h']; decide
      have hz := (matchSubjectTokens_closed_zip (tp := splitTokens q) (ss := S) hqallne).mp hm
      rcases Bool.and_eq_false_iff.mp hlang with hlenFalse | hzipFalse
      · have hlenDec : decide (cell.length = (splitTokens q).length) = false := by
          simpa [hqo] using hlenFalse
        exact of_decide_eq_false hlenDec (by rw [← hlenS]; exact hz.1)
      · have hzipQ :
            ((coverPrefix q).zip S).all (fun pair => tokenAccepts pair.1 pair.2) = true := by
          have h := hz.2
          rwa [← hsp] at h
        exact contrap hzipQ hzipFalse
  · exact Bool.eq_false_iff.mpr hm

example : ∃ S : List String, S.all isToken = true ∧
    S.length = (["orders", "*"] : List String).length ∧
    matchSubjectTokens ["orders", "*"] S = true ∧
    ∀ q ∈ ["orders.created"], matchSubjectTokens (splitTokens q) S = false :=
  cell_not_contained_witness (by decide) (by decide) (by decide) (by decide)

/-- The coverage Boolean holds exactly when every valid subject matched by a
key pattern is matched by some interest. -/
theorem patternCovered_iff (pattern : String) (interests : List String) (hpattern : isSubscribeSubject pattern = true) (hinterests : ∀ interest ∈ interests, isSubscribeSubject interest = true) : patternCovered pattern interests = true ↔ ∀ subject, isPublishSubject subject = true → subjectMatches pattern subject → ∃ interest, interest ∈ interests ∧ subjectMatches interest subject := by
  have hpatternValid : validSubscribeTokens (splitTokens pattern) = true := by
    have h := hpattern
    unfold isSubscribeSubject at h
    exact h
  have hpatNe : splitTokens pattern ≠ [] := by
    intro hnil
    have h0 := hpatternValid
    rw [hnil] at h0
    simp [validSubscribeTokens] at h0
  have hno_of_false : ∀ (cell : List String), cellCovered cell interests = false →
      ∀ q ∈ interests, cellInLanguage cell q = false := by
    intro cell hcov q hqmem
    unfold cellCovered at hcov
    have hany := List.any_eq_false.mp hcov q hqmem
    cases h : cellInLanguage cell q
    · rfl
    · exact absurd h hany
  have eqTrue_of_ne_false : ∀ {b : Bool}, ¬ b = false → b = true := by
    intro b hb
    cases h : b
    · exact absurd h hb
    · rfl
  constructor
  · intro hbool subject hsubPub hsm
    unfold subjectMatches at hsm
    obtain ⟨_, _, hmatchTok⟩ := hsm
    have hSall : (splitTokens subject).all isToken = true :=
      List.all_eq_true.mpr (all_isToken_of_isPublishSubject hsubPub)
    have hSne : splitTokens subject ≠ [] := by
      intro hnil
      simp [isPublishSubject, hnil] at hsubPub
    have hSvalid : validSubscribeTokens (splitTokens subject) = true :=
      validSubscribeTokens_of_isToken hSne hSall
    have hsplitS : splitTokens (joinTokens (splitTokens subject)) = splitTokens subject :=
      splitTokens_joinTokens_of_valid (splitTokens subject) hSvalid
    have transport : ∀ q, subjectMatches q (joinTokens (splitTokens subject)) →
        subjectMatches q subject := by
      intro q hq
      unfold subjectMatches at hq ⊢
      obtain ⟨h1, _, h3⟩ := hq
      refine ⟨h1, hsubPub, ?_⟩
      rw [hsplitS] at h3
      exact h3
    by_cases hopen : coverOpen pattern = true
    · have hppClosed : (coverPrefix pattern).all (fun t => t != ">") = true := by
        rw [List.all_eq_true]
        intro t ht
        have hsub := coverPrefix_tokens_subscribe hpattern t ht
        rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
        · simp [isToken_ne_gt h']
        · rw [h']; decide
      have hspO : splitTokens pattern = coverPrefix pattern ++ [">"] :=
        splitTokens_eq_coverPrefix_append_gt_of_open hopen
      have hgtValid : validSubscribeTokens (coverPrefix pattern ++ [">"]) = true := by
        rw [← hspO]
        exact hpatternValid
      have hmatchOpen : matchSubjectTokens (coverPrefix pattern ++ [">"]) (splitTokens subject) = true := by
        rw [← hspO]
        exact hmatchTok
      obtain ⟨hppLen, hppZip⟩ :=
        (matchSubjectTokens_open_zip (pp := coverPrefix pattern) (ss := splitTokens subject)
          hppClosed hgtValid).mp hmatchOpen
      have hlongest : ∀ q ∈ interests, (splitTokens q).length ≤
          interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 := by
        have hle_foldl : ∀ (l : List String) (acc : Nat),
            acc ≤ l.foldl (fun m i => Nat.max m (splitTokens i).length) acc := by
          intro l
          induction l with
          | nil => intro acc; exact Nat.le_refl acc
          | cons a as ih =>
            intro acc
            show acc ≤ as.foldl (fun m i => Nat.max m (splitTokens i).length)
              (Nat.max acc (splitTokens a).length)
            exact Nat.le_trans (Nat.le_max_left acc (splitTokens a).length)
              (ih (Nat.max acc (splitTokens a).length))
        have hmem_foldl : ∀ (l : List String) (acc : Nat) (q : String), q ∈ l →
            (splitTokens q).length ≤
              l.foldl (fun m i => Nat.max m (splitTokens i).length) acc := by
          intro l
          induction l with
          | nil =>
            intro acc q hq
            simp at hq
          | cons a as ih =>
            intro acc q hq
            show (splitTokens q).length ≤
              as.foldl (fun m i => Nat.max m (splitTokens i).length) (Nat.max acc (splitTokens a).length)
            rcases List.mem_cons.mp hq with heq | hq
            · rw [heq]
              exact Nat.le_trans (Nat.le_max_right acc (splitTokens a).length)
                (hle_foldl as (Nat.max acc (splitTokens a).length))
            · exact ih (Nat.max acc (splitTokens a).length) q hq
        exact fun q hq => hmem_foldl interests 0 q hq
      have hboolO : (List.range (Nat.max ((coverPrefix pattern).length + 1)
            (interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 + 1)
            - (coverPrefix pattern).length)).all
          (fun k => cellCovered (coverPrefix pattern ++ List.replicate (k + 1) "*") interests) = true := by
        have h0 := hbool
        unfold patternCovered at h0
        rw [ite_eq_left hopen] at h0
        dsimp only at h0
        exact h0
      obtain ⟨_, hmatchCell⟩ :=
        open_cell_of_match hpattern hopen (by rw [hspO]; exact hmatchOpen)
      have hcellSub : (coverPrefix pattern ++ List.replicate
          ((splitTokens subject).length - (coverPrefix pattern).length) "*").all isSubscribeToken = true := by
        rw [List.all_append, Bool.and_eq_true]
        refine ⟨?_, ?_⟩
        · rw [List.all_eq_true]
          intro t ht
          exact coverPrefix_tokens_subscribe hpattern t ht
        · rw [List.all_eq_true]
          intro t ht
          obtain ⟨-, rfl⟩ := List.mem_replicate.mp ht
          decide
      have hlenCell : (splitTokens subject).length =
          (coverPrefix pattern ++ List.replicate
            ((splitTokens subject).length - (coverPrefix pattern).length) "*").length := by
        rw [List.length_append, List.length_replicate]
        omega
      generalize hBdef : Nat.max ((coverPrefix pattern).length + 1)
          (interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 + 1) = B at *
      have hb1 : (coverPrefix pattern).length + 1 ≤ B := by
        rw [← hBdef]
        exact Nat.le_max_left _ _
      have hb2 : interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 + 1 ≤ B := by
        rw [← hBdef]
        exact Nat.le_max_right _ _
      by_cases hshort : (splitTokens subject).length ≤ B
      · have hk : (splitTokens subject).length - (coverPrefix pattern).length - 1 <
            B - (coverPrefix pattern).length := by omega
        have hc := List.all_eq_true.mp hboolO _ (List.mem_range.mpr hk)
        have hk1 : (splitTokens subject).length - (coverPrefix pattern).length - 1 + 1 =
            (splitTokens subject).length - (coverPrefix pattern).length := by omega
        rw [hk1] at hc
        obtain ⟨q, hqmem, hqVal, hqLang⟩ := cellCovered_exists hinterests hc
        exact ⟨q, hqmem, transport q (cellInLanguage_sound hcellSub hqVal hqLang
          (splitTokens subject) hSall hlenCell hmatchCell)⟩
      · have hbndLt : B < (splitTokens subject).length := by omega
        have hkLt : B - (coverPrefix pattern).length - 1 < B - (coverPrefix pattern).length := by
          omega
        have hc := List.all_eq_true.mp hboolO _ (List.mem_range.mpr hkLt)
        have hk1 : B - (coverPrefix pattern).length - 1 + 1 =
            B - (coverPrefix pattern).length := by omega
        rw [hk1] at hc
        obtain ⟨q, hqmem, hqVal, hqLang⟩ := cellCovered_exists hinterests hc
        have hqOpen : coverOpen q = true := by
          by_cases hqo : coverOpen q = true
          · exact hqo
          · exfalso
            have hqoF : coverOpen q = false := Bool.eq_false_iff.mpr hqo
            have hlen : (splitTokens q).length =
                (coverPrefix pattern).length + (B - (coverPrefix pattern).length) := by
              have h := hqLang
              simp [cellInLanguage, hqoF] at h
              exact h.1.symm
            have hqLenLe : (splitTokens q).length ≤
                interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 := hlongest q hqmem
            omega
        have hkk : B - (coverPrefix pattern).length - 1 ≤
            (splitTokens subject).length - (coverPrefix pattern).length - 1 := by omega
        have hqLangK : cellInLanguage (coverPrefix pattern ++ List.replicate
            (B - (coverPrefix pattern).length - 1 + 1) "*") q = true := by
          have h := hqLang
          rw [← hk1] at h
          exact h
        have hstable := cellInLanguage_stable (pp := coverPrefix pattern) (q := q)
          (k := B - (coverPrefix pattern).length - 1)
          (k' := (splitTokens subject).length - (coverPrefix pattern).length - 1)
          hqOpen hkk hqLangK
        have hk2 : (splitTokens subject).length - (coverPrefix pattern).length - 1 + 1 =
            (splitTokens subject).length - (coverPrefix pattern).length := by omega
        rw [hk2] at hstable
        exact ⟨q, hqmem, transport q (cellInLanguage_sound hcellSub hqVal hstable
          (splitTokens subject) hSall hlenCell hmatchCell)⟩
    · have hclosed : coverOpen pattern = false := Bool.eq_false_iff.mpr hopen
      have hboolC : cellCovered (splitTokens pattern) interests = true := by
        have h0 := hbool
        unfold patternCovered at h0
        rw [ite_eq_right hopen] at h0
        exact h0
      have hcellGt : (splitTokens pattern).all (fun t => t != ">") = true := by
        rw [List.all_eq_true]
        intro t ht
        have hsub := validSubscribeTokens_all_of_no_gt_end hpatternValid
          (coverOpen_false_no_gt hclosed) t ht
        rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
        · simp [isToken_ne_gt h']
        · rw [h']; decide
      obtain ⟨hlen, hzip⟩ :=
        (matchSubjectTokens_closed_zip (tp := splitTokens pattern) (ss := splitTokens subject)
          hcellGt).mp hmatchTok
      have hcellSub : (splitTokens pattern).all isSubscribeToken = true := by
        rw [List.all_eq_true]
        intro t ht
        exact validSubscribeTokens_all_of_no_gt_end hpatternValid
          (coverOpen_false_no_gt hclosed) t ht
      have hmatchCell : matchSubjectTokens (splitTokens pattern) (splitTokens subject) = true :=
        (matchSubjectTokens_closed_zip (tp := splitTokens pattern) (ss := splitTokens subject)
          hcellGt).mpr ⟨hlen, hzip⟩
      obtain ⟨q, hqmem, hqVal, hqLang⟩ := cellCovered_exists hinterests hboolC
      exact ⟨q, hqmem, transport q (cellInLanguage_sound hcellSub hqVal hqLang
        (splitTokens subject) hSall hlen hmatchCell)⟩
  · intro hcover
    by_cases hopen : coverOpen pattern = true
    · have hppClosed : (coverPrefix pattern).all (fun t => t != ">") = true := by
        rw [List.all_eq_true]
        intro t ht
        have hsub := coverPrefix_tokens_subscribe hpattern t ht
        rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
        · simp [isToken_ne_gt h']
        · rw [h']; decide
      unfold patternCovered
      rw [ite_eq_left hopen]
      dsimp only
      generalize hBdef : Nat.max ((coverPrefix pattern).length + 1)
          (interests.foldl (fun m i => Nat.max m (splitTokens i).length) 0 + 1) = B at *
      have hb1 : (coverPrefix pattern).length + 1 ≤ B := by
        rw [← hBdef]
        exact Nat.le_max_left _ _
      rw [List.all_eq_true]
      intro k hk
      have hklt : k < B - (coverPrefix pattern).length := List.mem_range.mp hk
      have hcellSub : (coverPrefix pattern ++ List.replicate (k + 1) "*").all isSubscribeToken = true := by
        rw [List.all_append, Bool.and_eq_true]
        refine ⟨?_, ?_⟩
        · rw [List.all_eq_true]
          intro t ht
          exact coverPrefix_tokens_subscribe hpattern t ht
        · rw [List.all_eq_true]
          intro t ht
          obtain ⟨-, rfl⟩ := List.mem_replicate.mp ht
          decide
      have hcellGt : (coverPrefix pattern ++ List.replicate (k + 1) "*").all
          (fun t => t != ">") = true := by
        rw [List.all_append, Bool.and_eq_true]
        refine ⟨hppClosed, ?_⟩
        rw [List.all_eq_true]
        intro t ht
        obtain ⟨-, rfl⟩ := List.mem_replicate.mp ht
        decide
      by_cases hcov : cellCovered (coverPrefix pattern ++ List.replicate (k + 1) "*") interests = false
      · exfalso
        have hno := hno_of_false _ hcov
        obtain ⟨S, hSall, hlenS, hmatchCell, havoid⟩ :=
          cell_not_contained_witness hcellSub (by simp) hinterests hno
        have hSne : S ≠ [] := by
          intro hnil
          have h0 := hlenS
          rw [hnil] at h0
          simp only [List.length_append, List.length_replicate, List.length_nil] at h0
          omega
        have hvalidS : validSubscribeTokens S = true := validSubscribeTokens_of_isToken hSne hSall
        have hsplitS : splitTokens (joinTokens S) = S :=
          splitTokens_joinTokens_of_valid S hvalidS
        have hpub : isPublishSubject (joinTokens S) = true :=
          isPublishSubject_joinTokens hSne hSall
        have hcellZip := ((matchSubjectTokens_closed_zip
          (tp := coverPrefix pattern ++ List.replicate (k + 1) "*") (ss := S) hcellGt).mp hmatchCell).2
        have hppLen : (coverPrefix pattern).length < S.length := by
          have h0 := hlenS
          simp only [List.length_append, List.length_replicate] at h0
          omega
        have hppZip : ((coverPrefix pattern).zip S).all
            (fun pair => tokenAccepts pair.1 pair.2) = true := by
          rw [List.all_eq_true]
          intro pair hpair
          obtain ⟨i, hi, heq⟩ := List.mem_iff_getElem.mp hpair
          rw [← heq, List.getElem_zip]
          have hipp : i < (coverPrefix pattern).length := by
            have h1 := hi
            rw [List.length_zip] at h1
            exact Nat.lt_of_lt_of_le h1 (Nat.min_le_left _ _)
          have hiS : i < S.length := by
            have h1 := hi
            rw [List.length_zip] at h1
            exact Nat.lt_of_lt_of_le h1 (Nat.min_le_right _ _)
          have hiCell : i < (coverPrefix pattern ++ List.replicate (k + 1) "*").length := by
            simp only [List.length_append, List.length_replicate]
            omega
          have hci : (coverPrefix pattern ++ List.replicate (k + 1) "*")[i] =
              (coverPrefix pattern)[i] :=
            List.getElem_append_left hipp
          rw [← hci]
          exact zip_all_getElem (l := coverPrefix pattern ++ List.replicate (k + 1) "*")
            (m := S) (f := tokenAccepts) hcellZip hiCell hiS
        have hgtValid : validSubscribeTokens (coverPrefix pattern ++ [">"]) = true := by
          rw [← splitTokens_eq_coverPrefix_append_gt_of_open hopen]
          exact hpatternValid
        have hmatchPattern : matchSubjectTokens (splitTokens pattern) S = true := by
          rw [splitTokens_eq_coverPrefix_append_gt_of_open hopen]
          exact (matchSubjectTokens_open_zip (pp := coverPrefix pattern) (ss := S)
            hppClosed hgtValid).mpr ⟨hppLen, hppZip⟩
        have hmat : subjectMatches pattern (joinTokens S) := by
          unfold subjectMatches
          exact ⟨hpattern, hpub, by rw [hsplitS]; exact hmatchPattern⟩
        obtain ⟨q, hqmem, hqmatch⟩ := hcover (joinTokens S) hpub hmat
        unfold subjectMatches at hqmatch
        obtain ⟨_, _, hmt⟩ := hqmatch
        rw [hsplitS] at hmt
        have hfalseEq := havoid q hqmem
        rw [hfalseEq] at hmt
        exact Bool.noConfusion hmt
      · exact eqTrue_of_ne_false hcov
    · have hclosed : coverOpen pattern = false := Bool.eq_false_iff.mpr hopen
      unfold patternCovered
      rw [ite_eq_right hopen]
      by_cases hcov : cellCovered (splitTokens pattern) interests = false
      · exfalso
        have hcellSub : (splitTokens pattern).all isSubscribeToken = true := by
          rw [List.all_eq_true]
          intro t ht
          exact validSubscribeTokens_all_of_no_gt_end hpatternValid
            (coverOpen_false_no_gt hclosed) t ht
        have hno := hno_of_false _ hcov
        obtain ⟨S, hSall, hlenS, hmatchCell, havoid⟩ :=
          cell_not_contained_witness hcellSub hpatNe hinterests hno
        have hSne : S ≠ [] := by
          intro hnil
          have h0 := hlenS
          rw [hnil] at h0
          simp only [List.length_nil] at h0
          exact hpatNe (List.length_eq_zero_iff.mp h0.symm)
        have hvalidS : validSubscribeTokens S = true := validSubscribeTokens_of_isToken hSne hSall
        have hsplitS : splitTokens (joinTokens S) = S :=
          splitTokens_joinTokens_of_valid S hvalidS
        have hpub : isPublishSubject (joinTokens S) = true :=
          isPublishSubject_joinTokens hSne hSall
        have hmat : subjectMatches pattern (joinTokens S) := by
          unfold subjectMatches
          exact ⟨hpattern, hpub, by rw [hsplitS]; exact hmatchCell⟩
        obtain ⟨q, hqmem, hqmatch⟩ := hcover (joinTokens S) hpub hmat
        unfold subjectMatches at hqmatch
        obtain ⟨_, _, hmt⟩ := hqmatch
        rw [hsplitS] at hmt
        have hfalseEq := havoid q hqmem
        rw [hfalseEq] at hmt
        exact Bool.noConfusion hmt
      · exact eqTrue_of_ne_false hcov

example (subject : String) (_hp : isPublishSubject subject = true)
    (hmatch : subjectMatches "orders.*" subject) :
    ∃ interest, interest ∈ ["orders.*"] ∧ subjectMatches interest subject :=
  ⟨"orders.*", by simp, hmatch⟩

example : patternCovered "orders.*" ["orders.*"] = true :=
  (patternCovered_iff "orders.*" ["orders.*"] (by decide) (by decide)).mpr
    (fun _ _ hs => ⟨"orders.*", by simp, hs⟩)

/-- Pointwise acceptance on all indices implies the zipped `all` predicate. -/
theorem zip_all_of_getElem {l m : List String} {f : String → String → Bool}
    (h : ∀ (i : Nat) (hi : i < l.length) (hmi : i < m.length),
      f (l.get ⟨i, hi⟩) (m.get ⟨i, hmi⟩) = true) :
    (l.zip m).all (fun pair => f pair.1 pair.2) = true := by
  rw [List.all_eq_true]
  intro pair hpair
  obtain ⟨i, hi, hget⟩ := List.mem_iff_getElem.mp hpair
  have hlenzip : i < (l.zip m).length := hi
  rw [List.length_zip] at hlenzip
  have hli : i < l.length := (Nat.lt_min.mp hlenzip).1
  have hmi : i < m.length := (Nat.lt_min.mp hlenzip).2
  have hzipi : (l.zip m)[i] = (l[i], m[i]) := List.getElem_zip
  rw [hzipi] at hget
  rw [← hget]
  exact h i hli hmi

example : ((["a"] : List String).zip (["a", "x"] : List String)).all
    (fun pair => tokenAccepts pair.1 pair.2) = true :=
  zip_all_of_getElem (l := ["a"]) (m := ["a", "x"]) (f := tokenAccepts)
    (by
      intro i hi hmi
      simp only [List.length_cons, List.length_nil] at hi
      have h0 : i = 0 := by omega
      subst h0
      simp [tokenAccepts])

/-- Matching is insensitive to a token value that differs only at one position. -/
private theorem matchSubjectTokens_vary_token {pat base : List String} {i : Nat} {a b c : String}
    (hpat : validSubscribeTokens pat = true)
    (hi : i < base.length) (hab : a ≠ b)
    (hmatchA : matchSubjectTokens pat (base.set i a) = true)
    (hmatchB : matchSubjectTokens pat (base.set i b) = true) :
    matchSubjectTokens pat (base.set i c) = true := by
  have token_ne_gt : ∀ {t : String}, isSubscribeToken t = true → (t != ">") = true := by
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken ht with h | h
    · exact bne_iff_ne.mpr (isToken_ne_gt h)
    · subst h
      decide
  have all_ne_gt : ∀ {l : List String}, (∀ t ∈ l, isSubscribeToken t = true) →
      l.all (fun t => t != ">") = true := by
    intro l hl
    rw [List.all_eq_true]
    intro t ht
    exact token_ne_gt (hl t ht)
  have zip_step : ∀ (pp : List String),
      pp.length ≤ base.length →
      (pp.zip (base.set i a)).all (fun p => tokenAccepts p.1 p.2) = true →
      (pp.zip (base.set i b)).all (fun p => tokenAccepts p.1 p.2) = true →
      (pp.zip (base.set i c)).all (fun p => tokenAccepts p.1 p.2) = true := by
    intro pp hlen hzA hzB
    refine zip_all_of_getElem (l := pp) (m := base.set i c) (f := tokenAccepts) ?_
    intro j hjpp hjc
    have hjlen : j < base.length := Nat.lt_of_lt_of_le hjpp hlen
    have hjA : j < (base.set i a).length := by rw [List.length_set]; exact hjlen
    have hjB : j < (base.set i b).length := by rw [List.length_set]; exact hjlen
    have haccA := zip_all_getElem (l := pp) (m := base.set i a) (f := tokenAccepts)
      hzA hjpp hjA
    have haccB := zip_all_getElem (l := pp) (m := base.set i b) (f := tokenAccepts)
      hzB hjpp hjB
    by_cases hji : i = j
    · subst j
      have hbndC : i < (base.set i c).length := by rw [List.length_set]; exact hi
      have hbndA : i < (base.set i a).length := by rw [List.length_set]; exact hi
      have hbndB : i < (base.set i b).length := by rw [List.length_set]; exact hi
      have hcGet : (base.set i c).get ⟨i, hjc⟩ = c := by
        rw [List.get_eq_getElem]
        exact List.getElem_set_self hbndC
      have haGet : (base.set i a).get ⟨i, hjA⟩ = a := by
        rw [List.get_eq_getElem]
        exact List.getElem_set_self hbndA
      have hbGet : (base.set i b).get ⟨i, hjB⟩ = b := by
        rw [List.get_eq_getElem]
        exact List.getElem_set_self hbndB
      rw [haGet] at haccA
      rw [hbGet] at haccB
      have hpStar : pp.get ⟨i, hjpp⟩ = "*" := by
        by_cases hstar : pp.get ⟨i, hjpp⟩ = "*"
        · exact hstar
        · have hpa : pp.get ⟨i, hjpp⟩ = a := by
            have h := haccA
            simp only [tokenAccepts, Bool.or_eq_true] at h
            rcases h with h | h
            · exact absurd (beq_iff_eq.mp h) hstar
            · exact beq_iff_eq.mp h
          have hpb : pp.get ⟨i, hjpp⟩ = b := by
            have h := haccB
            simp only [tokenAccepts, Bool.or_eq_true] at h
            rcases h with h | h
            · exact absurd (beq_iff_eq.mp h) hstar
            · exact beq_iff_eq.mp h
          exact absurd (hpa.symm.trans hpb) hab
      rw [hpStar, hcGet]
      simp [tokenAccepts]
    · have hcEq : (base.set i c).get ⟨j, hjc⟩ = base.get ⟨j, hjlen⟩ := by
        rw [List.get_eq_getElem, List.getElem_set, ite_eq_right hji]
        exact (List.get_eq_getElem (l := base) (i := ⟨j, hjlen⟩)).symm
      have haEq : (base.set i a).get ⟨j, hjA⟩ = base.get ⟨j, hjlen⟩ := by
        rw [List.get_eq_getElem, List.getElem_set, ite_eq_right hji]
        exact (List.get_eq_getElem (l := base) (i := ⟨j, hjlen⟩)).symm
      rw [hcEq, ← haEq]
      exact haccA
  by_cases hopen : ∃ rest, pat.reverse = ">" :: rest
  · obtain ⟨xs, hrev⟩ := hopen
    have hpatEq : pat = xs.reverse ++ [">"] := by
      have h := congrArg List.reverse hrev
      rw [List.reverse_reverse, List.reverse_cons] at h
      exact h
    have hvalid : validSubscribeTokens (xs.reverse ++ [">"]) = true := by
      rw [← hpatEq]
      exact hpat
    have hclosed : (xs.reverse).all (fun t => t != ">") = true :=
      all_ne_gt (validSubscribeTokens_append_gt_all (l := xs.reverse) hvalid)
    have hmatchA' : matchSubjectTokens (xs.reverse ++ [">"]) (base.set i a) = true := by
      rw [← hpatEq]
      exact hmatchA
    have hmatchB' : matchSubjectTokens (xs.reverse ++ [">"]) (base.set i b) = true := by
      rw [← hpatEq]
      exact hmatchB
    obtain ⟨hlenA, hzA⟩ :=
      (matchSubjectTokens_open_zip (pp := xs.reverse) (ss := base.set i a) hclosed hvalid).mp
        hmatchA'
    obtain ⟨-, hzB⟩ :=
      (matchSubjectTokens_open_zip (pp := xs.reverse) (ss := base.set i b) hclosed hvalid).mp
        hmatchB'
    rw [List.length_set] at hlenA
    have hlenC : xs.reverse.length < (base.set i c).length := by
      rw [List.length_set]
      exact hlenA
    have hzC := zip_step xs.reverse (Nat.le_of_lt hlenA) hzA hzB
    rw [hpatEq]
    exact (matchSubjectTokens_open_zip (pp := xs.reverse) (ss := base.set i c) hclosed
      hvalid).mpr ⟨hlenC, hzC⟩
  · have hallSub : ∀ t ∈ pat, isSubscribeToken t = true :=
      validSubscribeTokens_all_of_no_gt_end hpat hopen
    have hclosed : pat.all (fun t => t != ">") = true := all_ne_gt hallSub
    obtain ⟨hlenA, hzA⟩ :=
      (matchSubjectTokens_closed_zip (tp := pat) (ss := base.set i a) hclosed).mp hmatchA
    obtain ⟨-, hzB⟩ :=
      (matchSubjectTokens_closed_zip (tp := pat) (ss := base.set i b) hclosed).mp hmatchB
    rw [List.length_set] at hlenA
    have hlenC : (base.set i c).length = pat.length := by
      rw [List.length_set]
      exact hlenA
    have hzC := zip_step pat (Nat.le_of_eq hlenA.symm) hzA hzB
    exact (matchSubjectTokens_closed_zip (tp := pat) (ss := base.set i c) hclosed).mpr
      ⟨hlenC, hzC⟩

example : matchSubjectTokens ["a", "*"] ((["a", "x"] : List String).set 1 "z") = true :=
  matchSubjectTokens_vary_token (pat := ["a", "*"]) (base := ["a", "x"]) (i := 1)
    (a := "x") (b := "y") (c := "z") (by decide) (by decide) (by decide) (by decide) (by decide)

/-- A finite cover of every fresh-token variation has one interest matching two. -/
private theorem exists_two_fresh_matched_by_one {I : List String} {base : List String} {i : Nat}
    (hcover : ∀ n : Nat, ∃ r ∈ I,
      subjectMatches r (joinTokens (base.set i (freshToken n)))) :
    ∃ r, r ∈ I ∧ ∃ n m : Nat, n ≠ m ∧
      subjectMatches r (joinTokens (base.set i (freshToken n))) ∧
      subjectMatches r (joinTokens (base.set i (freshToken m))) := by
  classical
  let w : Nat → String := fun n => Classical.choose (hcover n)
  have hwmem : ∀ n, w n ∈ I := fun n => (Classical.choose_spec (hcover n)).1
  have hwmatch : ∀ n, subjectMatches (w n) (joinTokens (base.set i (freshToken n))) :=
    fun n => (Classical.choose_spec (hcover n)).2
  apply Classical.byContradiction
  intro hno
  have hno' : ∀ r ∈ I, ∀ n m : Nat,
      ¬ (n ≠ m ∧ subjectMatches r (joinTokens (base.set i (freshToken n))) ∧
        subjectMatches r (joinTokens (base.set i (freshToken m)))) := by
    intro r hr n m h
    exact hno ⟨r, hr, n, m, h⟩
  have hinj : Function.Injective w := by
    intro a b heq
    apply Classical.byContradiction
    intro hab
    have hma := hwmatch a
    have hmb : subjectMatches (w a) (joinTokens (base.set i (freshToken b))) := heq.symm ▸ hwmatch b
    exact hno' (w a) (hwmem a) a b ⟨hab, hma, hmb⟩
  have hmapNodup : ((List.range (I.length + 1)).map w).Nodup :=
    List.Pairwise.map w (fun a b hab hfeq => hab (hinj hfeq))
      (List.nodup_range (n := I.length + 1))
  have hsub : (List.range (I.length + 1)).map w ⊆ I := by
    intro x hx
    rw [List.mem_map] at hx
    obtain ⟨k, _, rfl⟩ := hx
    exact hwmem k
  have hle := List.Nodup.length_le_of_subset hmapNodup hsub
  have hlen : ((List.range (I.length + 1)).map w).length = I.length + 1 := by
    simp
  omega

example : ∃ r, r ∈ ["*"] ∧ ∃ n m : Nat, n ≠ m ∧
    subjectMatches r (joinTokens ((["x"] : List String).set 0 (freshToken n))) ∧
    subjectMatches r (joinTokens ((["x"] : List String).set 0 (freshToken m))) :=
  exists_two_fresh_matched_by_one (I := ["*"]) (base := ["x"]) (i := 0)
    (by
      intro n
      refine ⟨"*", by simp, ?_⟩
      refine ⟨by decide, ?_, ?_⟩
      · exact isPublishSubject_joinTokens (by simp) (by simp [freshToken_isToken])
      · have hsp : splitTokens "*" = ["*"] := by decide
        have hset : (["x"] : List String).set 0 (freshToken n) = [freshToken n] := by simp
        have hvalid : validSubscribeTokens [freshToken n] = true :=
          validSubscribeTokens_of_isToken (by simp) (by simp [freshToken_isToken])
        have hsplit := splitTokens_joinTokens_of_valid [freshToken n] hvalid
        rw [hsp, hset, hsplit]
        simp [matchSubjectTokens])

/-- Pinning: a closed interest covering the shortest cell is exactly its pattern. -/
private theorem cell0_closed_cover_pins {p q0 : String} {I : List String}
    (hp : p ∈ I)
    (hIvalid : ∀ r ∈ I, isSubscribeSubject r = true)
    (hIdisjoint : interestsDisjoint I = true)
    (hopenP : coverOpen p = true)
    (hq0valid : isSubscribeSubject q0 = true)
    (hq0closed : coverOpen q0 = false)
    (hcell0 : cellInLanguage (coverPrefix p ++ ["*"]) q0 = true)
    (hcov : ∀ subject, isPublishSubject subject = true →
      (subjectMatches q0 subject → ∃ r, r ∈ I ∧ subjectMatches r subject)) :
    splitTokens q0 = coverPrefix p ++ ["*"] := by
  classical
  let pp := coverPrefix p
  let c := coverPrefix q0
  let cell := pp ++ ["*"]
  let fill : String → String := fun t => if t = "*" then freshToken 0 else t
  let base : List String := cell.map fill
  have hcp : coverPrefix q0 = splitTokens q0 := coverPrefix_eq_of_closed hq0closed
  rw [← hcp]
  show c = cell
  -- A closed interest has exactly the shortest cell's length, and each cell
  -- token implies the closed interest's token at the same position.
  have hq0len : (splitTokens q0).length = pp.length + 1 := by
    have h0 := hcell0
    unfold cellInLanguage at h0
    dsimp only at h0
    rw [Bool.and_eq_true] at h0
    obtain ⟨hlenOk, -⟩ := h0
    have hlen : pp.length + 1 = (splitTokens q0).length := by
      simpa [hq0closed, cell, pp] using hlenOk
    omega
  have hzip0 : (c.zip cell).all (fun pair => tokenImplies pair.2 pair.1) = true := by
    have h0 := hcell0
    unfold cellInLanguage at h0
    dsimp only at h0
    rw [Bool.and_eq_true] at h0
    exact h0.2
  have hcLen : c.length = pp.length + 1 := by
    have h0 := hq0len
    rw [← hcp] at h0
    exact h0
  have hclen : c.length = (splitTokens q0).length := congrArg List.length hcp
  have hcellLen : cell.length = pp.length + 1 := by
    simp only [cell, List.length_append, List.length_singleton]
  have hbaseLen : base.length = cell.length := List.length_map fill
  have hbaseLen' : base.length = pp.length + 1 := by rw [hbaseLen, hcellLen]
  -- The prefix of `p` holds subscribe tokens and no `>`; so does `q0`.
  have hppValid : validSubscribeTokens (pp ++ [">"]) = true := by
    have h0 := hIvalid p hp
    unfold isSubscribeSubject at h0
    rw [splitTokens_eq_coverPrefix_append_gt_of_open hopenP] at h0
    exact h0
  have hppSub : ∀ t ∈ pp, isSubscribeToken t = true :=
    validSubscribeTokens_append_gt_all hppValid
  have hppGt : pp.all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken (hppSub t ht) with h | h
    · exact bne_iff_ne.mpr (isToken_ne_gt h)
    · rw [h]; decide
  have hcellSub : ∀ t ∈ cell, isSubscribeToken t = true := by
    intro t ht
    simp only [cell, List.mem_append, List.mem_singleton] at ht
    rcases ht with h | rfl
    · exact hppSub t h
    · decide
  have hq0Gt : (splitTokens q0).all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    have h0 := hq0valid
    unfold isSubscribeSubject at h0
    have hsub := validSubscribeTokens_all_of_no_gt_end h0 (coverOpen_false_no_gt hq0closed) t ht
    rcases isToken_or_star_of_isSubscribeToken hsub with h' | h'
    · exact bne_iff_ne.mpr (isToken_ne_gt h')
    · rw [h']; decide
  have hcGt : c.all (fun t => t != ">") = true := by
    show (coverPrefix q0).all (fun t => t != ">") = true
    rw [hcp]
    exact hq0Gt
  -- `tokenImplies` pins a literal and is trivial at `*`.
  have htiStar : ∀ {x : String}, tokenImplies "*" x = true → x = "*" := by
    intro x h
    unfold tokenImplies at h
    by_cases hx : x = "*"
    · exact hx
    · have hf : (x == "*") = false := beq_eq_false_iff_ne.mpr hx
      rw [hf] at h
      simp at h
  have htiLit : ∀ {a x : String}, x ≠ "*" → tokenImplies a x = true → a = x := by
    intro a x hx h
    unfold tokenImplies at h
    have hf : (x == "*") = false := beq_eq_false_iff_ne.mpr hx
    rw [hf] at h
    simp only [Bool.false_eq_true, ite_false, Bool.and_eq_true, bne_iff_ne] at h
    exact beq_iff_eq.mp h.2
  have step : ∀ (a b s : String), tokenImplies a b = true → tokenAccepts a s = true →
      tokenAccepts b s = true := by
    intro a b s hti hacc
    unfold tokenImplies at hti
    by_cases hb : b = "*"
    · simp [tokenAccepts, hb]
    · have hbf : (b == "*") = false := beq_eq_false_iff_ne.mpr hb
      rw [hbf] at hti
      simp only [Bool.false_eq_true, ite_false, Bool.and_eq_true, bne_iff_ne] at hti
      obtain ⟨-, hab⟩ := hti
      rw [beq_iff_eq.mp hab] at hacc
      exact hacc
  have haccSelf : ∀ t : String, tokenAccepts t t = true := by
    intro t
    unfold tokenAccepts
    simp
  -- Replacing one token of a valid token list keeps it a valid token list.
  have allSet : ∀ (l : List String) (i : Nat) (x : String), l.all isToken = true →
      isToken x = true → (l.set i x).all isToken = true := by
    intro l
    induction l with
    | nil => intro i x _ _; rfl
    | cons a as ih =>
      intro i x h1 h2
      have h1' := h1
      simp only [List.all_cons, Bool.and_eq_true] at h1'
      obtain ⟨ha, has⟩ := h1'
      cases i with
      | zero =>
        simp only [List.set_cons_zero, List.all_cons, Bool.and_eq_true]
        exact ⟨h2, has⟩
      | succ k =>
        simp only [List.set_cons_succ, List.all_cons, Bool.and_eq_true]
        exact ⟨ha, ih k x has h2⟩
  -- The cell with its `*` positions filled by one fixed valid token.
  have hbaseAll : base.all isToken = true := by
    rw [List.all_eq_true]
    intro t ht
    simp only [base, List.mem_map] at ht
    obtain ⟨u, hu, rfl⟩ := ht
    show isToken (fill u) = true
    by_cases hstar : u = "*"
    · have hf : fill u = freshToken 0 := by simp [fill, hstar]
      rw [hf]
      exact freshToken_isToken 0
    · have huTok : isToken u = true := by
        rcases isToken_or_star_of_isSubscribeToken (hcellSub u hu) with h | h
        · exact h
        · exact absurd h hstar
      have hf : fill u = u := by simp [fill, hstar]
      rw [hf]
      exact huTok
  have hbaseGet : ∀ (j : Nat) (hj : j < cell.length),
      base.get ⟨j, hbaseLen.symm ▸ hj⟩ = fill (cell.get ⟨j, hj⟩) := by
    intro j hj
    rw [List.get_eq_getElem, List.get_eq_getElem]
    exact List.getElem_map fill
  have hfillLit : ∀ t : String, t ≠ "*" → fill t = t := by
    intro t ht
    simp [fill, ht]
  have hfillStar : fill "*" = freshToken 0 := by simp [fill]
  have hcellAccBase : ∀ (j : Nat) (hj : j < cell.length) (hb : j < base.length),
      tokenAccepts (cell.get ⟨j, hj⟩) (base.get ⟨j, hb⟩) = true := by
    intro j hj hb
    have hbg : base.get ⟨j, hb⟩ = fill (cell.get ⟨j, hj⟩) := hbaseGet j hj
    rw [hbg]
    by_cases hstar : cell.get ⟨j, hj⟩ = "*"
    · rw [hstar, hfillStar]
      simp [tokenAccepts]
    · rw [hfillLit _ hstar]
      exact haccSelf _
  -- ## No literal prefix token can be `*` in the closed interest
  --
  -- If a position carried a literal prefix token while the closed interest held
  -- `*` there, every variation of the cell at that position would be a published
  -- subject matched by `q0` and hence by an interest of `I`. Two variations
  -- share one interest, which then also matches `p`'s own shortest cell, so that
  -- interest and `p` would match a common subject, contradicting disjointness.
  have hnoBad : ∀ (i : Nat) (hi : i < pp.length),
      pp.get ⟨i, hi⟩ ≠ "*" → ∀ (hiC : i < c.length), c.get ⟨i, hiC⟩ ≠ "*" := by
    intro i hi hppNe hiC hciStar
    have hiCell : i < cell.length := by rw [hcellLen]; omega
    have hiBase : i < base.length := by rw [hbaseLen]; exact hiCell
    have hppTok : isToken (pp.get ⟨i, hi⟩) = true := by
      rcases isToken_or_star_of_isSubscribeToken
        (hppSub _ (List.get_mem pp ⟨i, hi⟩)) with h | h
      · exact h
      · exact absurd h hppNe
    have hSall : ∀ n : Nat, (base.set i (freshToken n)).all isToken = true :=
      fun n => allSet base i (freshToken n) hbaseAll (freshToken_isToken n)
    have hSne : ∀ n : Nat, base.set i (freshToken n) ≠ [] := by
      intro n hnil
      have hlen0 : (base.set i (freshToken n)).length = 0 := by rw [hnil]; rfl
      rw [List.length_set, hbaseLen'] at hlen0
      omega
    have hq0Match : ∀ n : Nat,
        matchSubjectTokens c (base.set i (freshToken n)) = true := by
      intro n
      refine (matchSubjectTokens_closed_zip (tp := c)
        (ss := base.set i (freshToken n)) hcGt).mpr ⟨?_, ?_⟩
      · rw [List.length_set, hbaseLen', hclen]
        exact hq0len.symm
      · refine zip_all_of_getElem (l := c) (m := base.set i (freshToken n))
          (f := tokenAccepts) ?_
        intro j hj hjm
        have hjC : j < c.length := by omega
        have hjb : j < base.length := by rwa [List.length_set] at hjm
        have hjCell : j < cell.length := by rw [← hbaseLen]; exact hjb
        by_cases hji : i = j
        · subst hji
          have hself : (base.set i (freshToken n)).get ⟨i, hjm⟩ = freshToken n :=
            List.getElem_set_self hjm
          rw [hself]
          have hciJ : c.get ⟨i, hjC⟩ = "*" := hciStar
          rw [hciJ]
          simp [tokenAccepts]
        · have hsetJ : (base.set i (freshToken n)).get ⟨j, hjm⟩ = base.get ⟨j, hjb⟩ :=
            List.getElem_set_ne hji hjm
          rw [hsetJ]
          have htiJ : tokenImplies (cell.get ⟨j, hjCell⟩) (c.get ⟨j, hjC⟩) = true :=
            zip_all_getElem (l := c) (m := cell) (f := fun a b => tokenImplies b a)
              hzip0 hjC hjCell
          have haccJ : tokenAccepts (cell.get ⟨j, hjCell⟩) (base.get ⟨j, hjb⟩) = true :=
            hcellAccBase j hjCell hjb
          exact step _ _ _ htiJ haccJ
    have hcover : ∀ n : Nat, ∃ r ∈ I,
        subjectMatches r (joinTokens (base.set i (freshToken n))) := by
      intro n
      have hvalid := validSubscribeTokens_of_isToken (hSne n) (hSall n)
      have hsplit := splitTokens_joinTokens_of_valid _ hvalid
      have hpub := isPublishSubject_joinTokens (hSne n) (hSall n)
      refine hcov _ hpub ⟨hq0valid, hpub, ?_⟩
      rw [hsplit, ← hcp]
      exact hq0Match n
    obtain ⟨r, hr, n, m, hnm, hnmatch, hmmatch⟩ :=
      exists_two_fresh_matched_by_one (I := I) (base := base) (i := i) hcover
    have hrValid : validSubscribeTokens (splitTokens r) = true := by
      have h0 := hIvalid r hr
      unfold isSubscribeSubject at h0
      exact h0
    have hmatchN : matchSubjectTokens (splitTokens r) (base.set i (freshToken n)) = true := by
      have h0 := hnmatch
      unfold subjectMatches at h0
      obtain ⟨-, -, h0⟩ := h0
      have hsplit := splitTokens_joinTokens_of_valid _
        (validSubscribeTokens_of_isToken (hSne n) (hSall n))
      rwa [hsplit] at h0
    have hmatchM : matchSubjectTokens (splitTokens r) (base.set i (freshToken m)) = true := by
      have h0 := hmmatch
      unfold subjectMatches at h0
      obtain ⟨-, -, h0⟩ := h0
      have hsplit := splitTokens_joinTokens_of_valid _
        (validSubscribeTokens_of_isToken (hSne m) (hSall m))
      rwa [hsplit] at h0
    have hnmNe : freshToken n ≠ freshToken m := fun heq => hnm (freshToken_injective heq)
    have hmatchR : matchSubjectTokens (splitTokens r) (base.set i (pp.get ⟨i, hi⟩)) = true :=
      matchSubjectTokens_vary_token (pat := splitTokens r) (base := base) (i := i)
        (a := freshToken n) (b := freshToken m) (c := pp.get ⟨i, hi⟩)
        hrValid hiBase hnmNe hmatchN hmatchM
    -- `p` matches the cell with the literal token restored.
    have hSIall : (base.set i (pp.get ⟨i, hi⟩)).all isToken = true :=
      allSet base i (pp.get ⟨i, hi⟩) hbaseAll hppTok
    have hSIne : base.set i (pp.get ⟨i, hi⟩) ≠ [] := by
      intro hnil
      have hlen0 : (base.set i (pp.get ⟨i, hi⟩)).length = 0 := by rw [hnil]; rfl
      rw [List.length_set, hbaseLen'] at hlen0
      omega
    have hSIsplit := splitTokens_joinTokens_of_valid _
      (validSubscribeTokens_of_isToken hSIne hSIall)
    have hSIpub : isPublishSubject (joinTokens (base.set i (pp.get ⟨i, hi⟩))) = true :=
      isPublishSubject_joinTokens hSIne hSIall
    have hpMatch : subjectMatches p (joinTokens (base.set i (pp.get ⟨i, hi⟩))) := by
      have hpValid : isSubscribeSubject p = true := hIvalid p hp
      have hlenSI : (base.set i (pp.get ⟨i, hi⟩)).length = pp.length + 1 := by
        rw [List.length_set, hbaseLen']
      have hltSI : pp.length < (base.set i (pp.get ⟨i, hi⟩)).length := by
        rw [hlenSI]; omega
      have hzipSI : (pp.zip (base.set i (pp.get ⟨i, hi⟩))).all
          (fun pair => tokenAccepts pair.1 pair.2) = true := by
        refine zip_all_of_getElem (l := pp) (m := base.set i (pp.get ⟨i, hi⟩))
          (f := tokenAccepts) ?_
        intro j hj hjm
        have hjb : j < base.length := by rwa [List.length_set] at hjm
        have hjCell : j < cell.length := by rw [hcellLen]; omega
        by_cases hji : j = i
        · subst hji
          have hself : (base.set j (pp.get ⟨j, hi⟩)).get ⟨j, hjm⟩ = pp.get ⟨j, hi⟩ :=
            List.getElem_set_self hjm
          rw [hself]
          exact haccSelf _
        · have hij : i ≠ j := Ne.symm hji
          have hsetJ : (base.set i (pp.get ⟨i, hi⟩)).get ⟨j, hjm⟩ = base.get ⟨j, hjb⟩ :=
            List.getElem_set_ne hij hjm
          rw [hsetJ]
          have hcellJ : cell.get ⟨j, hjCell⟩ = pp.get ⟨j, hj⟩ := by
            rw [List.get_eq_getElem, List.get_eq_getElem, List.getElem_append_left hj]
          have haccJ := hcellAccBase j hjCell hjb
          rwa [hcellJ] at haccJ
      have hmatchTok : matchSubjectTokens (splitTokens p)
          (base.set i (pp.get ⟨i, hi⟩)) = true := by
        rw [splitTokens_eq_coverPrefix_append_gt_of_open hopenP]
        exact (matchSubjectTokens_open_zip (pp := pp) (ss := base.set i (pp.get ⟨i, hi⟩))
          hppGt hppValid).mpr ⟨hltSI, hzipSI⟩
      refine ⟨hpValid, hSIpub, ?_⟩
      rw [hSIsplit]
      exact hmatchTok
    have hrne : r ≠ p := by
      intro heq
      have badOf : ∀ k : Nat, subjectMatches p (joinTokens (base.set i (freshToken k))) →
          freshToken k ≠ pp.get ⟨i, hi⟩ → False := by
        intro k hmatchP hkNe
        have h0 := hmatchP
        unfold subjectMatches at h0
        obtain ⟨-, -, h0⟩ := h0
        have hsplit := splitTokens_joinTokens_of_valid _
          (validSubscribeTokens_of_isToken (hSne k) (hSall k))
        rw [hsplit, splitTokens_eq_coverPrefix_append_gt_of_open hopenP] at h0
        have hjm : i < (base.set i (freshToken k)).length := by
          rw [List.length_set]; exact hiBase
        obtain ⟨-, hzipK⟩ :=
          (matchSubjectTokens_open_zip (pp := pp) (ss := base.set i (freshToken k))
            hppGt hppValid).mp h0
        have hacc := zip_all_getElem (l := pp) (m := base.set i (freshToken k))
          (f := tokenAccepts) hzipK hi hjm
        have hself : (base.set i (freshToken k)).get ⟨i, hjm⟩ = freshToken k :=
          List.getElem_set_self hjm
        rw [hself] at hacc
        unfold tokenAccepts at hacc
        rw [Bool.or_eq_true] at hacc
        rcases hacc with h | h
        · exact hppNe (beq_iff_eq.mp h)
        · exact hkNe (beq_iff_eq.mp h).symm
      by_cases hn : freshToken n = pp.get ⟨i, hi⟩
      · have hm : freshToken m ≠ pp.get ⟨i, hi⟩ := by
          intro hm
          exact hnm (freshToken_injective (hn.trans hm.symm))
        exact badOf m (heq ▸ hmmatch) hm
      · exact badOf n (heq ▸ hnmatch) hn
    have hpair := ((interestsDisjoint_iff I hIvalid).mp hIdisjoint).2
    exact (hpair r hr p hp hrne)
      ⟨joinTokens (base.set i (pp.get ⟨i, hi⟩)), hSIpub,
        ⟨hIvalid r hr, hSIpub, by rw [hSIsplit]; exact hmatchR⟩, hpMatch⟩
  -- ## The closed interest is the prefix followed by one `*`
  refine List.ext_getElem ?_ ?_
  · rw [hcLen, hcellLen]
  · intro i hic hicell
    by_cases hlast : i = pp.length
    · subst hlast
      have hcellLast : cell.get ⟨pp.length, hicell⟩ = "*" := by
        rw [List.get_eq_getElem, List.getElem_append_right (Nat.le_refl _)]
        simp
      have htiLast : tokenImplies (cell.get ⟨pp.length, hicell⟩)
          (c.get ⟨pp.length, hic⟩) = true :=
        zip_all_getElem (l := c) (m := cell) (f := fun a b => tokenImplies b a)
          hzip0 hic hicell
      have hcLast : c.get ⟨pp.length, hic⟩ = "*" := by
        have h := htiLast
        rw [hcellLast] at h
        exact htiStar h
      rw [show c[pp.length] = "*" from hcLast,
        show cell[pp.length] = "*" from hcellLast]
    · have hlt : i < pp.length := by
        have h0 : i < pp.length + 1 := by
          rw [← hcellLen]
          exact hicell
        omega
      have hcellI : cell.get ⟨i, hicell⟩ = pp.get ⟨i, hlt⟩ := by
        rw [List.get_eq_getElem, List.get_eq_getElem, List.getElem_append_left hlt]
      have htiI : tokenImplies (cell.get ⟨i, hicell⟩) (c.get ⟨i, hic⟩) = true :=
        zip_all_getElem (l := c) (m := cell) (f := fun a b => tokenImplies b a)
          hzip0 hic hicell
      by_cases hstar : pp.get ⟨i, hlt⟩ = "*"
      · have hcStar : c.get ⟨i, hic⟩ = "*" := by
          have h := htiI
          rw [hcellI, hstar] at h
          exact htiStar h
        rw [show c[i] = "*" from hcStar, show cell[i] = pp.get ⟨i, hlt⟩ from hcellI,
          hstar]
      · have hcNe : c.get ⟨i, hic⟩ ≠ "*" := hnoBad i hlt hstar hic
        have hcEq : c.get ⟨i, hic⟩ = pp.get ⟨i, hlt⟩ := by
          have h := htiI
          rw [hcellI] at h
          exact (htiLit hcNe h).symm
        rw [show c[i] = pp.get ⟨i, hlt⟩ from hcEq,
          show cell[i] = pp.get ⟨i, hlt⟩ from hcellI]

example : splitTokens "a.*" = coverPrefix "a.>" ++ ["*"] :=
  cell0_closed_cover_pins (p := "a.>") (q0 := "a.*") (I := ["a.>", "b.*"])
    (by simp) (by decide) (by decide) (by decide) (by decide) (by decide)
    (by decide)
    (by
      intro subject hpub hmatch
      exact (patternCovered_iff "a.*" ["a.>", "b.*"] (by decide) (by decide)).mp
        (by decide) subject hpub hmatch)

/-- Appending a token puts a `.` and that token's characters after the joined
prefix (for a nonempty token list). -/
private theorem joinTokens_toList_append_dot {c : List String}
    (hc : c ≠ []) (t : String) :
    (joinTokens (c ++ [t])).toList =
      (joinTokens c).toList ++ '.' :: t.toList := by
  cases c with
  | nil => exact absurd rfl hc
  | cons x xs =>
    cases xs with
    | nil =>
      simp [joinTokens]
    | cons y ys =>
      simp only [List.cons_append, joinTokens, String.toList_append]
      have ih := joinTokens_toList_append_dot (c := y :: ys) (by simp) t
      simp only [List.cons_append, String.toList_append] at ih
      rw [ih]
      simp only [List.append_assoc]

example : (joinTokens (["a"] ++ ["b"])).toList =
    (joinTokens ["a"]).toList ++ '.' :: "b".toList :=
  joinTokens_toList_append_dot (c := ["a"]) (t := "b") (by decide)

/-- Between `P ++ ['*', '.', '>']` and `P ++ ['>']`, a character list agrees with
`P` and is the upper endpoint, a `*`-continuation whose tail is at least
`['.', '>']`, or starts with a character strictly between `'*'` and `'>'`. -/
private theorem coverLexList_between_fuse {P ss : List Char}
    (h1 : coverLexList (P ++ ['*', '.', '>']) ss = true)
    (h2 : coverLexList ss (P ++ ['>']) = true) :
    ss = P ++ ['>'] ∨
    (∃ tail, ss = P ++ '*' :: tail ∧ coverLexList ['.', '>'] tail = true) ∨
    (∃ (ch : Char) (rest : List Char),
      ss = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  induction P generalizing ss with
  | nil =>
    cases ss with
    | nil => simp [coverLexList] at h1
    | cons c rest =>
      simp only [List.nil_append, coverLexList] at h1 h2
      by_cases hc : c = '>'
      · subst hc
        simp only [if_pos rfl, List.nil_append] at h2
        cases rest with
        | nil => exact Or.inl (by simp)
        | cons d ds => simp [coverLexList] at h2
      · have h2' : c ≤ '>' := by
          rw [if_neg hc] at h2
          exact of_decide_eq_true h2
        by_cases hcs : c = '*'
        · subst hcs
          simp only [if_pos rfl] at h1
          exact Or.inr (Or.inl ⟨rest, by simp, h1⟩)
        · rw [if_neg (fun h => hcs h.symm)] at h1
          have h1' : '*' ≤ c := of_decide_eq_true h1
          exact Or.inr (Or.inr ⟨c, rest, by simp,
            (fun h => hcs (Char.le_antisymm h h1')),
            (fun h => hc (Char.le_antisymm h2' h))⟩)
  | cons ch P' ih =>
    cases ss with
    | nil => simp [coverLexList] at h1
    | cons c rest =>
      simp only [List.cons_append, coverLexList] at h1 h2
      by_cases hcc : ch = c
      · subst hcc
        simp only [if_pos rfl] at h1 h2
        obtain hA | hB | hC := ih h1 h2
        · refine Or.inl ?_
          rw [hA]
          exact List.cons_append.symm
        · obtain ⟨tail, htail, hcov⟩ := hB
          exact Or.inr (Or.inl ⟨tail, by rw [htail]; exact List.cons_append.symm, hcov⟩)
        · obtain ⟨ch', rest', heq, hlt1, hlt2⟩ := hC
          exact Or.inr (Or.inr ⟨ch', rest', by rw [heq]; exact List.cons_append.symm, hlt1, hlt2⟩)
      · rw [if_neg hcc] at h1
        rw [if_neg (Ne.symm hcc)] at h2
        have h1' : ch ≤ c := of_decide_eq_true h1
        have h2' : c ≤ ch := of_decide_eq_true h2
        exact absurd (Char.le_antisymm h1' h2') hcc

example :
    "a.*.x".toList = ['a', '.'] ++ ['>'] ∨
      (∃ tail, "a.*.x".toList = ['a', '.'] ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "a.*.x".toList = ['a', '.'] ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) :=
  coverLexList_between_fuse (P := ['a', '.']) (ss := "a.*.x".toList)
    (by decide) (by decide)

example :
    "a.+".toList = ['a', '.'] ++ ['>'] ∨
      (∃ tail, "a.+".toList = ['a', '.'] ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "a.+".toList = ['a', '.'] ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  exact Or.inr (Or.inr ⟨'+', [], by decide, by decide, by decide⟩)

example :
    "a.>".toList = ['a', '.'] ++ ['>'] ∨
      (∃ tail, "a.>".toList = ['a', '.'] ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "a.>".toList = ['a', '.'] ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  exact Or.inl (by decide)

example :
    "a.*.>".toList = ['a', '.'] ++ ['>'] ∨
      (∃ tail, "a.*.>".toList = ['a', '.'] ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "a.*.>".toList = ['a', '.'] ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  exact Or.inr (Or.inl ⟨['.', '>'], by decide, by decide⟩)

example :
    "*.x".toList = ([] : List Char) ++ ['>'] ∨
      (∃ tail, "*.x".toList = ([] : List Char) ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "*.x".toList = ([] : List Char) ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  exact Or.inr (Or.inl ⟨['.', 'x'], by decide, by decide⟩)

/-- A string lexicographically between the two fusion endpoints shares the
joined-prefix `P` and is the upper endpoint, a `*`-continuation above the lower
endpoint, or starts with a character strictly between `*` and `>`. -/
private theorem coverLexList_interval_between_fuse {c : List String} {ss : List Char}
    (h1 : coverLexList (joinTokens (c ++ ["*", ">"])).toList ss = true)
    (h2 : coverLexList ss (joinTokens (c ++ [">"])).toList = true) :
    let P := ((joinTokens (c ++ [">"])).toList).dropLast
    ss = P ++ ['>'] ∨
    (∃ tail, ss = P ++ '*' :: tail ∧ coverLexList ['.', '>'] tail = true) ∨
    (∃ (ch : Char) (rest : List Char),
      ss = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  dsimp only
  by_cases hc : c = []
  · subst hc
    have hm : (joinTokens ([] ++ [">"])).toList =
        ((joinTokens ([] ++ [">"])).toList).dropLast ++ ['>'] := by decide
    have hr : (joinTokens ([] ++ ["*", ">"])).toList =
        ((joinTokens ([] ++ [">"])).toList).dropLast ++ ['*', '.', '>'] := by decide
    rw [hr] at h1
    rw [hm] at h2
    exact coverLexList_between_fuse h1 h2
  · have hdot : (joinTokens (c ++ [">"])).toList =
        (joinTokens c).toList ++ '.' :: ">".toList :=
      joinTokens_toList_append_dot hc ">"
    have hP : ((joinTokens (c ++ [">"])).toList).dropLast =
        (joinTokens c).toList ++ ['.'] := by
      rw [hdot]
      simp
    have hm : (joinTokens (c ++ [">"])).toList =
        ((joinTokens (c ++ [">"])).toList).dropLast ++ ['>'] := by
      rw [hP, hdot]
      simp
    have hassoc : c ++ ["*", ">"] = (c ++ ["*"]) ++ [">"] := by simp
    have hdot2 : (joinTokens (c ++ ["*", ">"])).toList =
        ((joinTokens (c ++ ["*"])).toList ++ ['.']) ++ ['>'] := by
      rw [hassoc]
      rw [joinTokens_toList_append_dot (c := c ++ ["*"]) (by simp) ">"]
      simp
    have hdot1 : (joinTokens (c ++ ["*"])).toList =
        (joinTokens c).toList ++ '.' :: "*".toList :=
      joinTokens_toList_append_dot hc "*"
    have hr : (joinTokens (c ++ ["*", ">"])).toList =
        ((joinTokens (c ++ [">"])).toList).dropLast ++ ['*', '.', '>'] := by
      rw [hP, hdot2, hdot1]
      simp
    rw [hr] at h1
    rw [hm] at h2
    exact coverLexList_between_fuse h1 h2

example :
    let P := ((joinTokens (["a"] ++ [">"])).toList).dropLast
    "a.*.x".toList = P ++ ['>'] ∨
      (∃ tail, "a.*.x".toList = P ++ '*' :: tail ∧
        coverLexList ['.', '>'] tail = true) ∨
      (∃ (ch : Char) (rest : List Char),
        "a.*.x".toList = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) :=
  coverLexList_interval_between_fuse (c := ["a"]) (ss := "a.*.x".toList)
    (by decide) (by decide)

example :
    let P := ((joinTokens (["a"] ++ [">"])).toList).dropLast
    ("a.*.x".toList) = P ++ ['>'] ∨
    (∃ tail, "a.*.x".toList = P ++ '*' :: tail ∧ coverLexList ['.', '>'] tail = true) ∨
    (∃ (ch : Char) (rest : List Char), "a.*.x".toList = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  dsimp only
  exact Or.inr (Or.inl ⟨['.', 'x'], by decide, by decide⟩)

example :
    let P := ((joinTokens (["a"] ++ [">"])).toList).dropLast
    ("a.+".toList) = P ++ ['>'] ∨
    (∃ tail, "a.+".toList = P ++ '*' :: tail ∧ coverLexList ['.', '>'] tail = true) ∨
    (∃ (ch : Char) (rest : List Char), "a.+".toList = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  dsimp only
  exact Or.inr (Or.inr ⟨'+', [], by decide, by decide, by decide⟩)

example :
    let P := ((joinTokens ([] ++ [">"])).toList).dropLast
    ("*.x".toList) = P ++ ['>'] ∨
    (∃ tail, "*.x".toList = P ++ '*' :: tail ∧ coverLexList ['.', '>'] tail = true) ∨
    (∃ (ch : Char) (rest : List Char), "*.x".toList = P ++ ch :: rest ∧ ¬ (ch ≤ '*') ∧ ¬ ('>' ≤ ch)) := by
  dsimp only
  exact Or.inr (Or.inl ⟨['.', 'x'], by decide, by decide⟩)

/-- A subscription token list admits a valid token list of the same length whose
tokens are accepted by the pattern tokens (`*` accepts any). -/
private theorem exists_isToken_list_of_subscribeTokens {c : List String}
    (hc : ∀ t ∈ c, isSubscribeToken t = true) :
    ∃ d : List String, d.length = c.length ∧ d.all isToken = true ∧
      (c.zip d).all (fun p => tokenAccepts p.1 p.2) = true := by
  induction c with
  | nil => exact ⟨[], rfl, rfl, rfl⟩
  | cons t ts ih =>
    have hts : ∀ x ∈ ts, isSubscribeToken x = true := by
      intro x hx; exact hc x (by simp [hx])
    obtain ⟨d, hlen, hall, hzip⟩ := ih hts
    by_cases hstar : t = "*"
    · subst hstar
      refine ⟨freshToken 0 :: d, by simp [hlen], ?_, ?_⟩
      · simp [freshToken_isToken, hall]
      · simp only [List.zip_cons_cons, List.all_cons, Bool.and_eq_true]
        exact ⟨by decide, hzip⟩
    · have hsub := hc t (by simp)
      have htok : isToken t = true := by
        unfold isSubscribeToken at hsub
        rw [Bool.or_eq_true] at hsub
        rcases hsub with h | h
        · exact h
        · exact absurd (beq_iff_eq.mp h) hstar
      refine ⟨t :: d, by simp [hlen], ?_, ?_⟩
      · simp [htok, hall]
      · simp only [List.zip_cons_cons, List.all_cons, Bool.and_eq_true]
        refine ⟨?_, hzip⟩
        unfold tokenAccepts
        simp [beq_iff_eq]

example : ∃ d : List String, d.length = (["a", "*"] : List String).length ∧ d.all isToken = true ∧
    ((["a", "*"] : List String).zip d).all (fun p => tokenAccepts p.1 p.2) = true :=
  exists_isToken_list_of_subscribeTokens (by decide)

/-- A nonempty period-free character list followed by a final period splits into
the list itself and one empty piece. -/
private theorem splitChars_append_dot_nil {cs : List Char} (hne : cs ≠ [])
    (hdot : ∀ c ∈ cs, c ≠ '.') :
    splitChars (cs ++ ['.']) = cs :: [[]] := by
  induction cs with
  | nil => exact absurd rfl hne
  | cons c cs' ih =>
    have hc : c ≠ '.' := hdot c (by simp)
    cases cs' with
    | nil =>
      show splitChars (c :: ['.']) = (c :: []) :: [[]]
      rw [splitChars_cons_of_ne_dot hc]
      rfl
    | cons d ds =>
      have htail : ∀ c' ∈ d :: ds, c' ≠ '.' := fun c' hc' => hdot c' (by simp [hc'])
      have ih' : splitChars ((d :: ds) ++ ['.']) = (d :: ds) :: [[]] := ih (by simp) htail
      show splitChars (c :: ((d :: ds) ++ ['.'])) = (c :: d :: ds) :: [[]]
      rw [splitChars_cons_of_ne_dot hc, ih']

example : splitChars (['a'] ++ ['.']) = [['a'], []] :=
  splitChars_append_dot_nil (by decide) (by decide)

/-- A valid subscription string starting with `joinTokens c ++ "."` splits into
`c`'s tokens followed by the remaining tokens. -/
private theorem splitTokens_of_joinTokens_prefix {c : List String} {rest : List Char} {s : String}
    (hc : ∀ t ∈ c, isSubscribeToken t = true)
    (hs : isSubscribeSubject s = true)
    (h : s.toList = (joinTokens c ++ ".").toList ++ rest) :
    ∃ restTokens : List String, splitTokens s = c ++ restTokens := by
  let r := String.ofList rest
  have hr : r.toList = rest := String.toList_ofList
  have hstr : s = (joinTokens c ++ ".") ++ r := by
    apply String.toList_inj.mp
    rw [String.toList_append, hr]
    exact h
  subst hstr
  have hdot : ("." : String).toList = ['.'] := by decide
  have hjn : ∀ ts : List String, ts ≠ [] → (∀ t ∈ ts, isSubscribeToken t = true) →
      (joinTokens ts).toList ≠ [] := by
    intro ts
    induction ts with
    | nil => intro hne _; exact absurd rfl hne
    | cons t ts ih =>
      intro _ hct
      have ht : isSubscribeToken t = true := hct t (by simp)
      cases ts with
      | nil =>
        have hjt : joinTokens [t] = t := rfl
        rw [hjt]
        exact isSubscribeToken_toList_ne_nil ht
      | cons u us =>
        have hjt : joinTokens (t :: u :: us) = t ++ "." ++ joinTokens (u :: us) := rfl
        rw [hjt, String.toList_append, String.toList_append, List.append_assoc]
        intro hnil
        exact (isSubscribeToken_toList_ne_nil ht) (List.append_eq_nil_iff.mp hnil).1
  have hcons : ∀ (t Y : String), isSubscribeToken t = true → Y.toList ≠ [] →
      splitTokens ((t ++ ".") ++ Y) = t :: splitTokens Y := by
    intro t Y ht hY
    unfold splitTokens
    have hXlist : ((t ++ ".") ++ Y).toList = t.toList ++ '.' :: Y.toList := by
      rw [String.toList_append, String.toList_append, hdot, List.append_assoc]
      rfl
    rw [hXlist,
      splitChars_append_dot (isSubscribeToken_toList_ne_nil ht) (isSubscribeToken_ne_dot ht) hY]
    rw [List.map_cons, String.ofList_toList]
  have hcons_nil : ∀ t : String, isSubscribeToken t = true →
      splitTokens (t ++ ".") = [t] ++ [""] := by
    intro t ht
    unfold splitTokens
    have hXlist : (t ++ ".").toList = t.toList ++ ['.'] := by
      rw [String.toList_append, hdot]
    rw [hXlist, splitChars_append_dot_nil (isSubscribeToken_toList_ne_nil ht)
      (isSubscribeToken_ne_dot ht)]
    simp only [List.map_cons, List.map_nil, String.ofList_toList]
    rfl
  have gen : ∀ (c : List String) (r : String), (∀ t ∈ c, isSubscribeToken t = true) →
      ∃ restTokens : List String, splitTokens ((joinTokens c ++ ".") ++ r) = c ++ restTokens := by
    intro c
    induction c with
    | nil =>
      intro r _
      exact ⟨splitTokens ((joinTokens [] ++ ".") ++ r), rfl⟩
    | cons t ts ih =>
      intro r hc
      have ht : isSubscribeToken t = true := hc t (by simp)
      cases ts with
      | nil =>
        by_cases hr0 : r = ""
        · subst hr0
          refine ⟨[""], ?_⟩
          have hjt : joinTokens [t] = t := rfl
          have hX : ((t ++ ".") ++ "") = t ++ "." := by
            rw [String.append_assoc, String.append_empty]
          rw [hjt, hX, hcons_nil t ht]
        · refine ⟨splitTokens r, ?_⟩
          have hjt : joinTokens [t] = t := rfl
          have hds : r.toList ≠ [] := by
            intro hnil
            exact hr0 (String.toList_eq_nil_iff.mp hnil)
          rw [hjt, hcons t r ht hds]
          rfl
      | cons u us =>
        obtain ⟨rest', hrest⟩ := ih r (fun x hx => hc x (by simp [hx]))
        refine ⟨rest', ?_⟩
        have hJ : joinTokens (t :: u :: us) = t ++ "." ++ joinTokens (u :: us) := rfl
        have hds : ((joinTokens (u :: us) ++ ".") ++ r).toList ≠ [] := by
          intro hnil
          have hJne : (joinTokens (u :: us)).toList ≠ [] :=
            hjn (u :: us) (by simp) (fun x hx => hc x (by simp [hx]))
          simp only [String.toList_append, List.append_assoc] at hnil
          exact hJne (List.append_eq_nil_iff.mp hnil).1
        have hX : ((joinTokens (t :: u :: us) ++ ".") ++ r)
            = (t ++ ".") ++ ((joinTokens (u :: us) ++ ".") ++ r) := by
          apply String.toList_inj.mp
          simp only [hJ, String.toList_append, hdot, List.append_assoc]
        rw [hX, hcons t _ ht hds, hrest]
        rfl
  exact gen c r hc

example : ∃ restTokens : List String, splitTokens "a.b.c" = ["a", "b"] ++ restTokens :=
  splitTokens_of_joinTokens_prefix (c := ["a", "b"]) (rest := "c".toList) (s := "a.b.c")
    (by decide) (by decide) (by decide)

/-- A valid interest in a fusion interval overlaps one of the fusion inputs. -/
theorem coverLex_fuse_interval_overlaps {c : List String} {s : String}
    (hc : c.all isSubscribeToken = true)
    (hs : isSubscribeSubject s = true)
    (h1 : coverLexLe (joinTokens (c ++ ["*", ">"])) s = true)
    (h2 : coverLexLe s (joinTokens (c ++ [">"])) = true) :
    ∃ subject, isPublishSubject subject = true ∧ subjectMatches s subject ∧
      (subjectMatches (joinTokens (c ++ ["*"])) subject ∨
        subjectMatches (joinTokens (c ++ ["*", ">"])) subject) := by
  have hcall : ∀ t ∈ c, isSubscribeToken t = true := List.all_eq_true.mp hc
  -- A `*` pattern position is filled with a concrete token; every other
  -- subscribe token is already a publish token.
  let fillT : String → String := fun t => if t = "*" then freshToken 0 else t
  have fillT_isToken : ∀ t : String, isSubscribeToken t = true →
      isToken (fillT t) = true := by
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken ht with h | h
    · simp [fillT, isToken_ne_star h, h]
    · subst h
      simp [fillT, freshToken_isToken]
  have fillT_accepts : ∀ t : String, isSubscribeToken t = true →
      tokenAccepts t (fillT t) = true := by
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken ht with h | h
    · have hne : (t == "*") = false := beq_eq_false_iff_ne.mpr (isToken_ne_star h)
      simp [tokenAccepts, fillT, hne, isToken_ne_star h]
    · subst h
      simp [tokenAccepts, fillT]
  -- A subscribe token extended by a nonempty valid tail is a valid list.
  have consValid : ∀ (t : String) (rest : List String), isSubscribeToken t = true →
      rest ≠ [] → validSubscribeTokens rest = true →
      validSubscribeTokens (t :: rest) = true := by
    intro t rest ht hne hv
    cases rest with
    | nil => exact absurd rfl hne
    | cons u us =>
      show (isSubscribeToken t && validSubscribeTokens (u :: us)) = true
      simp [ht, hv]
  have appendStar : ∀ (l : List String), (∀ t ∈ l, isSubscribeToken t = true) →
      validSubscribeTokens (l ++ ["*"]) = true := by
    intro l hl
    induction l with
    | nil => decide
    | cons u us ih =>
      have hu : isSubscribeToken u = true := hl u (by simp)
      have hus : ∀ x ∈ us, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      exact consValid u (us ++ ["*"]) hu (by simp) (ih hus)
  have appendStarGt : ∀ (l : List String), (∀ t ∈ l, isSubscribeToken t = true) →
      validSubscribeTokens (l ++ ["*", ">"]) = true := by
    intro l hl
    induction l with
    | nil => decide
    | cons u us ih =>
      have hu : isSubscribeToken u = true := hl u (by simp)
      have hus : ∀ x ∈ us, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      exact consValid u (us ++ ["*", ">"]) hu (by simp) (ih hus)
  have hvalidStar : validSubscribeTokens (c ++ ["*"]) = true := appendStar c hcall
  have hvalidStarGt : validSubscribeTokens (c ++ ["*", ">"]) = true :=
    appendStarGt c hcall
  have hvalidGt : validSubscribeTokens (c ++ [">"]) = true :=
    validSubscribeTokens_of_append_gt hvalidStarGt
  have hSubStar : isSubscribeSubject (joinTokens (c ++ ["*"])) = true := by
    unfold isSubscribeSubject
    rw [splitTokens_joinTokens_of_valid (c ++ ["*"]) hvalidStar]
    exact hvalidStar
  have hSubStarGt : isSubscribeSubject (joinTokens (c ++ ["*", ">"])) = true := by
    unfold isSubscribeSubject
    rw [splitTokens_joinTokens_of_valid (c ++ ["*", ">"]) hvalidStarGt]
    exact hvalidStarGt
  -- The prefix `c` filled token by token.
  let cf : List String := c.map fillT
  have hcfAll : cf.all isToken = true := by
    simp only [cf, List.all_map]
    exact List.all_eq_true.mpr (fun t ht => fillT_isToken t (hcall t ht))
  have hcNoGt : c.all (fun t => t != ">") = true := by
    rw [List.all_eq_true]
    intro t ht
    rcases isToken_or_star_of_isSubscribeToken (hcall t ht) with h | h
    · simpa using isToken_ne_gt h
    · subst h
      decide
  have zipFill : ∀ (l : List String), (∀ t ∈ l, isSubscribeToken t = true) →
      (l.zip (l.map fillT)).all (fun p => tokenAccepts p.1 p.2) = true := by
    intro l hl
    induction l with
    | nil => rfl
    | cons u us ih =>
      have hu : isSubscribeToken u = true := hl u (by simp)
      have hus : ∀ x ∈ us, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      simp only [List.map_cons, List.zip_cons_cons, List.all_cons, Bool.and_eq_true]
      exact ⟨fillT_accepts u hu, ih hus⟩
  have hmatchC : matchSubjectTokens c cf = true := by
    refine (matchSubjectTokens_closed_zip (tp := c) (ss := cf) hcNoGt).mpr ⟨?_, ?_⟩
    · show cf.length = c.length
      simp [cf]
    · show (c.zip (c.map fillT)).all (fun p => tokenAccepts p.1 p.2) = true
      exact zipFill c hcall
  -- Every nonempty valid token list has a concrete subject token list that the
  -- matcher accepts: `*` is filled, and a final `>` consumes one appended token.
  have fillExists : ∀ (L : List String), validSubscribeTokens L = true → L ≠ [] →
      ∃ e : List String, e ≠ [] ∧ e.all isToken = true ∧
        matchSubjectTokens L e = true := by
    intro L
    induction L with
    | nil => intro _ hne; exact absurd rfl hne
    | cons p ps ih =>
      intro hv _
      cases ps with
      | nil =>
        have hlast : isSubscribeToken p = true ∨ p = ">" := by
          have h' := hv
          simp only [validSubscribeTokens, Bool.or_eq_true, beq_iff_eq] at h'
          exact h'
        rcases hlast with hsub | hgt
        · rcases isToken_or_star_of_isSubscribeToken hsub with htok | hstar
          · have hpgt : p ≠ ">" := isToken_ne_gt htok
            refine ⟨[fillT p], by simp, by simp [fillT_isToken p hsub], ?_⟩
            rw [matchSubjectTokens_cons_tokenAccepts (t := p) (s := fillT p)
              (ts := []) (ss := []) hpgt]
            simp [fillT_accepts p hsub, matchSubjectTokens]
          · subst hstar
            exact ⟨[freshToken 0], by simp, by simp [freshToken_isToken 0], by decide⟩
        · subst hgt
          exact ⟨[freshToken 0], by simp, by simp [freshToken_isToken 0], by decide⟩
      | cons q qs =>
        obtain ⟨hsub, htail⟩ :=
          validSubscribeTokens_tail (p := p) (ps := q :: qs) (by simp) hv
        obtain ⟨e, hne, hall, hmatch⟩ := ih htail (by simp)
        have hpgt : p ≠ ">" := by
          rcases isToken_or_star_of_isSubscribeToken hsub with h | h
          · exact isToken_ne_gt h
          · rw [h]; decide
        refine ⟨fillT p :: e, by simp, by simp [fillT_isToken p hsub, hall], ?_⟩
        rw [matchSubjectTokens_cons_tokenAccepts (t := p) (s := fillT p)
          (ts := q :: qs) (ss := e) hpgt]
        simp [fillT_accepts p hsub, hmatch]
  -- `s` splits into `c`'s tokens followed by a nonempty remainder.
  have mainCase : ∃ (restTokens : List String), splitTokens s = c ++ restTokens ∧
      restTokens ≠ [] := by
    by_cases hc0 : c = []
    · subst hc0
      refine ⟨splitTokens s, by simp, ?_⟩
      intro hnil
      have hbad := hs
      unfold isSubscribeSubject at hbad
      rw [hnil] at hbad
      exact absurd hbad (by decide)
    · have hgtS : (">" : String).toList = ['>'] := by decide
      have hdotS : ("." : String).toList = ['.'] := by decide
      have hstarS : ("*" : String).toList = ['*'] := by decide
      have hPexp : ((joinTokens (c ++ [">"])).toList).dropLast =
          (joinTokens c).toList ++ ['.'] := by
        rw [joinTokens_toList_append_dot (c := c) hc0 ">", hgtS]
        simp
      have lexPrefixAppend : ∀ (l r : List Char),
          coverLexList (l ++ r) l = true → r = [] := by
        intro l r h
        revert r
        induction l with
        | nil =>
          intro r h
          cases r with
          | nil => rfl
          | cons a as => simp [coverLexList] at h
        | cons a as ih =>
          intro r h
          have h' : coverLexList (as ++ r) as = true := by
            have h0 := h
            rw [List.cons_append] at h0
            simp only [coverLexList] at h0
            simpa using h0
          exact ih r h'
      have hpre : ∀ (rest : List Char), rest ≠ [] →
          s.toList = (joinTokens c ++ ".").toList ++ rest →
          ∃ restTokens, splitTokens s = c ++ restTokens ∧ restTokens ≠ [] := by
        intro rest hne hrest
        obtain ⟨restTokens, hsplit⟩ := splitTokens_of_joinTokens_prefix hcall hs hrest
        refine ⟨restTokens, hsplit, ?_⟩
        intro hnil
        have hsEq : s = joinTokens c := by
          have hjoin := joinTokens_splitTokens_of_valid (p := s) hs
          rw [hsplit, hnil, List.append_nil] at hjoin
          exact hjoin.symm
        have hlex := h1
        unfold coverLexLe at hlex
        rw [hsEq] at hlex
        have hlist : (joinTokens (c ++ ["*", ">"])).toList =
            (joinTokens c).toList ++ ['.', '*', '.', '>'] := by
          have hassoc : c ++ ["*", ">"] = (c ++ ["*"]) ++ [">"] := by simp
          rw [hassoc, joinTokens_toList_append_dot (c := c ++ ["*"]) (by simp) ">",
            joinTokens_toList_append_dot (c := c) hc0 "*", hstarS, hgtS]
          simp
        rw [hlist] at hlex
        have hempty := lexPrefixAppend (joinTokens c).toList ['.', '*', '.', '>'] hlex
        exact absurd hempty (by decide)
      have h1' : coverLexList (joinTokens (c ++ ["*", ">"])).toList s.toList = true := by
        simpa [coverLexLe] using h1
      have h2' : coverLexList s.toList (joinTokens (c ++ [">"])).toList = true := by
        simpa [coverLexLe] using h2
      have hint := coverLexList_interval_between_fuse (c := c) (ss := s.toList) h1' h2'
      dsimp only at hint
      rcases hint with hA | ⟨tail, htail, _⟩ | ⟨ch, rest, hch, _⟩
      · refine hpre (">".toList) (by decide) ?_
        rw [hA, hPexp, hgtS]
        rw [String.toList_append, hdotS]
      · refine hpre ('*' :: tail) (by simp) ?_
        rw [htail, hPexp]
        rw [String.toList_append, hdotS]
      · refine hpre (ch :: rest) (by simp) ?_
        rw [hch, hPexp]
        rw [String.toList_append, hdotS]
  obtain ⟨restTokens, hsplit, hrestNe⟩ := mainCase
  -- Peeling the prefix `c` off a valid list leaves a valid remainder.
  have peel : ∀ (l : List String), (∀ t ∈ l, isSubscribeToken t = true) →
      ∀ (rest : List String), rest ≠ [] → validSubscribeTokens (l ++ rest) = true →
        validSubscribeTokens rest = true := by
    intro l hl
    induction l with
    | nil => intro rest _ h; exact h
    | cons u us ih =>
      intro rest hne h
      have hu : isSubscribeToken u = true := hl u (by simp)
      have hus : ∀ x ∈ us, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      cases us with
      | nil =>
        cases rest with
        | nil => exact absurd rfl hne
        | cons v vs =>
          exact (validSubscribeTokens_tail (p := u) (ps := v :: vs) (by simp) h).2
      | cons w ws =>
        have hne' : w :: ws ++ rest ≠ [] := by simp
        have h' : validSubscribeTokens (u :: (w :: ws ++ rest)) = true := h
        exact ih hus rest hne
          (validSubscribeTokens_tail (p := u) (ps := w :: ws ++ rest) hne' h').2
  have hrestValid : validSubscribeTokens restTokens = true :=
    peel c hcall restTokens hrestNe (by rw [← hsplit]; exact hs)
  obtain ⟨e, heNe, heAll, heMatch⟩ := fillExists restTokens hrestValid hrestNe
  -- Matching the prefix consumes one filled token per `c` token.
  have matchPrefix : ∀ (l : List String) (r e : List String),
      (∀ t ∈ l, isSubscribeToken t = true) → matchSubjectTokens r e = true →
      matchSubjectTokens (l ++ r) (l.map fillT ++ e) = true := by
    intro l
    induction l with
    | nil =>
      intro r e _ hm
      simpa using hm
    | cons t ts ih =>
      intro r e hl hm
      have ht : isSubscribeToken t = true := hl t (by simp)
      have hts : ∀ x ∈ ts, isSubscribeToken x = true := fun x hx => hl x (by simp [hx])
      have htgt : t ≠ ">" := by
        rcases isToken_or_star_of_isSubscribeToken ht with h | h
        · exact isToken_ne_gt h
        · rw [h]; decide
      simp only [List.map_cons]
      change matchSubjectTokens (t :: (ts ++ r))
        (fillT t :: (List.map fillT ts ++ e)) = true
      rw [matchSubjectTokens_cons_tokenAccepts (t := t) (s := fillT t)
        (ts := ts ++ r) (ss := ts.map fillT ++ e) htgt]
      simp [fillT_accepts t ht, ih r e hts hm]
  have hdNe : cf ++ e ≠ [] := by
    intro hnil
    exact heNe (List.append_eq_nil_iff.mp hnil).2
  have hdAll : (cf ++ e).all isToken = true := by
    rw [List.all_append]
    simp [hcfAll, heAll]
  have hPub : isPublishSubject (joinTokens (cf ++ e)) = true :=
    isPublishSubject_joinTokens hdNe hdAll
  have hdValid : validSubscribeTokens (cf ++ e) = true :=
    validSubscribeTokens_of_isToken hdNe hdAll
  have hdSplit : splitTokens (joinTokens (cf ++ e)) = cf ++ e :=
    splitTokens_joinTokens_of_valid (cf ++ e) hdValid
  -- The prefix is consumed by `c` and the remainder by the final `>`.
  have hmatchGt : matchSubjectTokens (c ++ [">"]) (cf ++ e) = true :=
    (matchSubjectTokens_greater_iff_suffix c (cf ++ e) hvalidGt).mpr
      ⟨cf, e, hmatchC, heNe, rfl⟩
  have hfuse := (matchSubjectTokens_fuse_iff hvalidStarGt (cf ++ e)).mpr hmatchGt
  refine ⟨joinTokens (cf ++ e), hPub, ?_, ?_⟩
  · refine ⟨hs, hPub, ?_⟩
    rw [hsplit, hdSplit]
    exact matchPrefix c restTokens e hcall heMatch
  · rcases hfuse with hf | hf
    · left
      refine ⟨hSubStar, hPub, ?_⟩
      rw [splitTokens_joinTokens_of_valid (c ++ ["*"]) hvalidStar, hdSplit]
      exact hf
    · right
      refine ⟨hSubStarGt, hPub, ?_⟩
      rw [splitTokens_joinTokens_of_valid (c ++ ["*", ">"]) hvalidStarGt, hdSplit]
      exact hf

example : ∃ subject, isPublishSubject subject = true ∧ subjectMatches "a.+" subject ∧
    (subjectMatches "a.*" subject ∨ subjectMatches "a.*.>" subject) :=
  coverLex_fuse_interval_overlaps (c := ["a"]) (s := "a.+")
    (by decide) (by decide) (by decide) (by decide)

/-- Remove duplicate interest lists, keeping the last occurrence. -/
private def coverDedupe : List (List String) → List (List String)
  | [] => []
  | x :: xs => if xs.contains x then coverDedupe xs else x :: coverDedupe xs

/-- The candidates whose over-received language is least by inclusion, when the
candidate family has such a language.  A least excess language among the
candidates must be the unique minimal one: `minimal` collects the candidates
with no strictly smaller candidate, and `some` is returned only when all of them
over-receive the same language.  Two incomparable minimal languages leave no
least excess language in the family, and `none` says so rather than picking one.
This is a condition on the argument list `candidates`; its coincidence with the
semantic absence of a least cover over all valid interest lists is the semantic
correspondence obligation at `candidateBasis`. -/
private def leastExcessCandidates (keys : List String) (candidates : List (List String)) :
    Option (List (List String)) :=
  let minimal := candidates.filter (fun c =>
    !candidates.any (fun d => excessStrict keys d c))
  match minimal with
  | [] => none
  | m :: _ =>
    if minimal.all (fun c => excessEq keys m c) then
      some (candidates.filter (fun c => excessEq keys m c))
    else none

/-- Lexicographic comparison of interest lists, the empty list first. -/
private def coverListLe : List String → List String → Bool
  | [], [] => true
  | [], _ => true
  | _ :: _, [] => false
  | a :: as, b :: bs => if a == b then coverListLe as bs else coverLexLe a b

/-- The lexicographically least interest list, when any is present. -/
private def lexLeastList : List (List String) → Option (List String)
  | [] => none
  | x :: xs => some (xs.foldl (fun acc y => if coverListLe y acc then y else acc) x)

/-- The least over-received cover of `patterns` over the finite candidate
family, or `none` when that family has no least excess language.

The cover is a sorted, duplicate-free, pairwise-disjoint interest list whose
language covers every key's language.  Among the covering candidates whose
over-received language is least by inclusion, the search compares the fused
normal form `coverNormalForm` and returns the lexicographically least normal
form.  Fusion removes the length layers that make a raw spelling chain descend
forever, so a `>` key with an exact cover still returns that cover: `["a.>"]`
yields `some ["a.>"]`, and the refinement `["a.*", "a.*.>"]` normalizes to the
same list.

`none` is returned exactly when the finite family has no least excess language:
no covering candidate at all, or minimal candidates with incomparable excess
languages, so the construction refuses rather than choosing among them.  That is
a statement about the candidate family, decided by the excess languages and
never by spelling.  The semantic reading — that `none` means no least
excess-language cover exists among all finite disjoint covering interest lists —
rests on the basis-completeness and NF-canonicity obligations in the section
comment, which are not proved here; that reading is the *semantic
correspondence* obligation stated there.  `none` never stands for a size or
search limit.  Invalid keys match nothing and are ignored. -/
private def coverSubjectPatterns (patterns : List String) : Option (List String) :=
  let keys := patterns.filter (fun p => isSubscribeSubject p)
  match leastExcessCandidates keys (candidateCovers keys) with
  | none => none
  | some candidates => lexLeastList (coverDedupe (candidates.map coverNormalForm))


/-- The exact language `orders.*` covers the narrower `orders.created`. -/
example : coverSubjectPatterns ["orders.*", "orders.created"] = some ["orders.*"] := by
  decide

/-- Disjoint exact patterns keep both interests. -/
example :
    coverSubjectPatterns ["orders.created", "orders.shipped"] =
      some ["orders.created", "orders.shipped"] := by
  decide

set_option maxRecDepth 2000 in
/-- An exact `>` cover survives: the language normal form is the cover itself,
so a service whose key already covers with nothing over-received is not refused.
The candidate search over the finite basis is enumerated in full, so this
witness reduces through more steps than the default reduction depth allows. -/
example : coverSubjectPatterns ["a.>"] = some ["a.>"] := by
  decide

/-- The layer refinement of an exact `>` cover fuses to the same normal form. -/
example : coverNormalForm ["a.*", "a.*.>"] = ["a.>"] := by
  decide

/-- The normal form does not depend on the input order: the reversed pair fuses
to the same interest because the normalizer sorts before fusing. -/
example : coverNormalForm ["a.*.>", "a.*"] = ["a.>"] := by
  decide

/-- Two layers of the same refinement also fuse to one interest. -/
example : coverNormalForm ["a.*", "a.*.*", "a.*.*.>"] = ["a.>"] := by
  decide

/-- The accepted disjoint cover `["*.*", "a", "a.*.>"]` over-receives strictly
less than the join closure `["a", "*.>"]` for the keys `["a", "a.>", "*.b"]`:
the closure also admits every length-at-least-three subject whose first token is
not `a`.  Both lists are genuine covers — each matches every key subject and its
interests share no subject pairwise — so the comparison is between covers, not
merely between raw excesses. -/
example : unionLanguageSubset ["a", "a.>", "*.b"] ["*.*", "a", "a.*.>"] := by
  decide

example : interestsDisjoint ["*.*", "a", "a.*.>"] := by
  decide

example : unionLanguageSubset ["a", "a.>", "*.b"] ["a", "*.>"] := by
  decide

example : interestsDisjoint ["a", "*.>"] := by
  decide

example :
    excessStrict ["a", "a.>", "*.b"] ["*.*", "a", "a.*.>"] ["a", "*.>"] := by
  decide

/-- The refinement `["a.*", "a.*.>"]` is a genuine cover of the `a.>` key: it
matches every subject `a.>` matches, the two interests share no subject, and it
over-receives exactly what `["a.>"]` over-receives.  Fusion inverts the layer
split and restores the single coarse interest. -/
example : unionLanguageSubset ["a.>"] ["a.*", "a.*.>"] := by
  decide

example : interestsDisjoint ["a.*", "a.*.>"] := by
  decide

example : excessEq ["a.>"] ["a.>"] ["a.*", "a.*.>"] := by
  decide

/-- A queue-group name: exactly one valid token. -/
def isQueueGroup (s : String) : Bool := isToken s

/-- The default inbox prefix. -/
def defaultInboxPrefix : String := "INBOX"

/-- A reply inbox: a fixed prefix, a caller-supplied id, and a counter, joined
by periods.  The caller owns the prefix and id and advances the counter, so two
inboxes for one session differ exactly in their counter. -/
def inbox (pre ident : String) (counter : Nat) : String :=
  (pre ++ "." ++ ident ++ ".") ++ toString counter



end Nats
