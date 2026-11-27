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
