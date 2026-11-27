/-
  Invariants of header parsing.

  A successful parse stays inside the header segment it was handed, and its
  field count is bounded by that segment's size.  Status 503 is exactly the
  no-responders status, which is what the request layer keys on.
-/
import Nats.Headers

namespace Nats
namespace Client
namespace Invariants
namespace Headers

open Nats.Wire
open Nats.Headers

/-- Everything a parsed field pair promises about itself: a nonempty valid key,
a valid value, and both halves no longer than the segment. -/
private def PairOk (raw : View) (pair : View × View) : Prop :=
  0 < pair.1.size ∧ keyValid pair.1 = true ∧ valueValid pair.2 = true ∧
    pair.1.size ≤ raw.size ∧ pair.2.size ≤ raw.size

/-- A three-digit code with a nonzero leading digit lies between 100 and 999. -/
private theorem code_bounds {d0 d1 d2 : UInt8}
    (h0 : isDigitByte d0 = true) (h1 : isDigitByte d1 = true)
    (h2 : isDigitByte d2 = true) (hnz : d0.toNat ≠ 0x30) :
    100 ≤ (d0.toNat - 0x30) * 100 + (d1.toNat - 0x30) * 10 + (d2.toNat - 0x30) ∧
      (d0.toNat - 0x30) * 100 + (d1.toNat - 0x30) * 10 + (d2.toNat - 0x30) ≤ 999 := by
  unfold isDigitByte at h0 h1 h2
  have h0' := of_decide_eq_true h0
  have h1' := of_decide_eq_true h1
  have h2' := of_decide_eq_true h2
  omega

/-- A successful `parseFieldLine` yields a valid pair whose halves are inside
the segment. -/
private theorem parseFieldLine_ok {raw : View} {start eol : Nat} {pair : View × View}
    (heol : eol + 1 < raw.size)
    (h : parseFieldLine raw start eol = .ok pair) : PairOk raw pair := by
  unfold parseFieldLine at h
  split at h
  · cases h
  · rename_i colon hfind
    split at h
    · cases h
    · rename_i hne
      split at h
      · rename_i hlt
        split at h
        · rename_i hspace
          split at h
          · rename_i hkey
            split at h
            · rename_i hval
              simp only [Except.ok.injEq] at h
              obtain ⟨rfl, rfl⟩ := h
              have hge : start ≤ colon :=
                findByteFrom_some_ge raw 0x3A start (eol - start) colon hfind
              have hlt' : colon < start + (eol - start) :=
                findByteFrom_some_lt raw 0x3A start (eol - start) colon hfind
              have hse : start ≤ eol := by
                by_cases hcase : start ≤ eol
                · exact hcase
                · have hzero : eol - start = 0 :=
                    Nat.sub_eq_zero_of_le (Nat.le_of_lt (Nat.lt_of_not_le hcase))
                  rw [hzero] at hlt'
                  omega
              have hstart_lt : start < colon :=
                Nat.lt_of_le_of_ne hge (fun hEq => hne hEq.symm)
              have hcolon_lt : colon < eol := by omega
              have hcolon_raw : colon < raw.size := by omega
              have hkeysize : (fieldKey raw start colon).size = colon - start := by
                unfold fieldKey
                rw [size_slice, Nat.min_eq_left (Nat.le_of_lt hcolon_raw),
                  Nat.min_eq_left (by omega : start ≤ raw.size)]
              have hvalsize : (fieldValue raw colon eol).size = eol - (colon + 2) := by
                unfold fieldValue
                rw [size_slice, Nat.min_eq_left (by omega : eol ≤ raw.size),
                  Nat.min_eq_left (by omega : colon + 2 ≤ raw.size)]
              have hkeypos : 0 < (fieldKey raw start colon).size := by omega
              have hkeybound : (fieldKey raw start colon).size ≤ raw.size := by omega
              have hvalbound : (fieldValue raw colon eol).size ≤ raw.size := by omega
              exact ⟨hkeypos, hkey, hval, hkeybound, hvalbound⟩
            · cases h
          · cases h
        · cases h
      · cases h

/-- Every pair a successful field scan records is valid and inside the segment,
provided the pairs already accumulated were. -/
private theorem parseFields_valid (raw : View) :
    ∀ (fuel start : Nat) (acc : List (View × View)),
      (∀ pair ∈ acc, PairOk raw pair) →
      ∀ fields, parseFields raw start acc fuel = .ok fields →
        ∀ pair ∈ fields, PairOk raw pair := by
  intro fuel
  induction fuel with
  | zero =>
    intro start acc hacc fields h
    unfold parseFields at h
    cases h
  | succ fuel ih =>
    intro start acc hacc fields h
    unfold parseFields at h
    split at h
    · rename_i hcrlf
      split at h
      · rename_i hsize
        simp only [Except.ok.injEq] at h
        cases h
        intro pair hp
        exact hacc pair (List.mem_reverse.mp hp)
      · cases h
    · rename_i hnocrlf
      split at h
      · cases h
      · rename_i eol heol
        split at h
        · cases h
        · rename_i pair hpair
          apply ih (eol + 2) (pair :: acc) _ fields h
          intro q hq
          rcases List.mem_cons.mp hq with rfl | hq
          · exact parseFieldLine_ok (crlfFrom_some_lt raw start fuel eol heol) hpair
          · exact hacc q hq

/-- A successful field scan records at most one pair per byte of fuel it was
given, on top of what it already accumulated. -/
private theorem parseFields_length_le (raw : View) :
    ∀ (fuel start : Nat) (acc : List (View × View)),
      raw.size - start ≤ fuel →
      ∀ fields, parseFields raw start acc fuel = .ok fields →
        fields.length ≤ acc.length + fuel := by
  intro fuel
  induction fuel with
  | zero =>
    intro start acc hle fields h
    unfold parseFields at h
    cases h
  | succ fuel ih =>
    intro start acc hle fields h
    unfold parseFields at h
    split at h
    · rename_i hcrlf
      split at h
      · rename_i hsize
        simp only [Except.ok.injEq] at h
        cases h
        simp [List.length_reverse]
      · cases h
    · rename_i hnocrlf
      split at h
      · cases h
      · rename_i eol heol
        split at h
        · cases h
        · rename_i pair hpair
          have hge : start ≤ eol := crlfFrom_some_ge raw start fuel eol heol
          have hlt : eol + 1 < raw.size := crlfFrom_some_lt raw start fuel eol heol
          have hle' : raw.size - (eol + 2) ≤ fuel := by omega
          have := ih (eol + 2) (pair :: acc) hle' fields h
          simp only [List.length_cons] at this ⊢
          omega

/-- A successful status parse yields a three-digit code. -/
private theorem parseStatus_ok {raw : View} {i : Nat} {status : Option HeaderStatus} {next : Nat}
    (h : parseStatus raw i = .ok (status, next)) :
    ∀ s, status = some s → 100 ≤ s.code ∧ s.code ≤ 999 := by
  unfold parseStatus at h
  split at h
  · cases h
  · rename_i d0 hd0byte
    split at h
    · cases h
    · rename_i d1 hd1byte
      split at h
      · cases h
      · rename_i d2 hd2byte
        split at h
        · rename_i hdigits
          obtain ⟨hd0, hd1, hd2, hnz⟩ := hdigits
          split at h
          · rename_i hcrlf
            simp only [Except.ok.injEq, Prod.mk.injEq] at h
            obtain ⟨hstatus, -⟩ := h
            subst status
            intro s hs
            simp only [Option.some.injEq] at hs
            subst s
            exact code_bounds hd0 hd1 hd2 hnz
          · split at h
            · rename_i hspace
              split at h
              · cases h
              · rename_i eol heol
                split at h
                · cases h
                · rename_i hne
                  split at h
                  · rename_i hdesc
                    simp only [Except.ok.injEq, Prod.mk.injEq] at h
                    obtain ⟨hstatus, -⟩ := h
                    subst status
                    intro s hs
                    simp only [Option.some.injEq] at hs
                    subst s
                    exact code_bounds hd0 hd1 hd2 hnz
                  · cases h
            · cases h
        · cases h

/-- A successful parse describes the same block it was given, and it can never
produce more fields than the segment has bytes. -/
theorem parseHeaders_sound_bounds (raw : View) (h : HeaderBlock)
    (hp : parseHeaders raw = .ok h) :
    WellFormed raw h ∧ h.fields.length ≤ raw.size := by
  unfold parseHeaders at hp
  split at hp
  · rename_i hver
    split at hp
    · rename_i hcrlf
      split at hp
      · rename_i fields hfields
        simp only [Except.ok.injEq] at hp
        cases hp
        have hvalid : ∀ pair ∈ fields, PairOk raw pair :=
          parseFields_valid raw (raw.size - (versionToken.size + 2)) (versionToken.size + 2) []
            (by intro pair hp; simp at hp) fields hfields
        have hcount :=
          parseFields_length_le raw (raw.size - (versionToken.size + 2))
            (versionToken.size + 2) [] (by omega) fields hfields
        constructor
        · exact
            { status_three_digits := by intro s hs; simp at hs
              key_nonempty := by intro pair hp; exact (hvalid pair hp).1
              key_printable := by intro pair hp; exact (hvalid pair hp).2.1
              value_valid := by intro pair hp; exact (hvalid pair hp).2.2.1
              key_bounded := by intro pair hp; exact (hvalid pair hp).2.2.2.1
              value_bounded := by intro pair hp; exact (hvalid pair hp).2.2.2.2 }
        · have hlen : fields.length ≤ raw.size := by
            have h1 : fields.length ≤ raw.size - (versionToken.size + 2) := by
              simpa using hcount
            exact Nat.le_trans h1 (Nat.sub_le raw.size (versionToken.size + 2))
          simpa using hlen
      · cases hp
    · rename_i hnosp
      split at hp
      · rename_i hspace
        split at hp
        · cases hp
        · rename_i status next hstatus
          split at hp
          · rename_i fields hfields
            simp only [Except.ok.injEq] at hp
            cases hp
            have hvalid : ∀ pair ∈ fields, PairOk raw pair :=
              parseFields_valid raw (raw.size - next) next []
                (by intro pair hp; simp at hp) fields hfields
            have hcount :=
              parseFields_length_le raw (raw.size - next) next [] (by omega) fields hfields
            have hstatusok := parseStatus_ok hstatus
            constructor
            · exact
                { status_three_digits := by
                    intro s hs
                    exact hstatusok s hs
                  key_nonempty := by intro pair hp; exact (hvalid pair hp).1
                  key_printable := by intro pair hp; exact (hvalid pair hp).2.1
                  value_valid := by intro pair hp; exact (hvalid pair hp).2.2.1
                  key_bounded := by intro pair hp; exact (hvalid pair hp).2.2.2.1
                  value_bounded := by intro pair hp; exact (hvalid pair hp).2.2.2.2 }
            · have hlen : fields.length ≤ raw.size := by
                have h1 : fields.length ≤ raw.size - next := by simpa using hcount
                exact Nat.le_trans h1 (Nat.sub_le raw.size next)
              simpa using hlen
          · cases hp
      · cases hp
  · cases hp

/-- `isNoResponders` holds exactly when the block's status code is 503. -/
theorem isNoResponders_iff_status503 (h : HeaderBlock) :
    isNoResponders h = true ↔ h.status.map HeaderStatus.code = some 503 := by
  simp [isNoResponders, beq_iff_eq]

/-! ## Literal witnesses -/

/-- The header segment of a no-responders response, as it goes on the wire. -/
def noRespondersHeader : Bytes :=
  "NATS/1.0 503 No Responders\r\nNats-Request-Status: 503\r\n\r\n".toUTF8

/-- What `noRespondersHeader` parses to: the 503 status and its exact field. -/
def noRespondersParsed : Except HeaderError HeaderBlock :=
  .ok { status := some { code := 503, description := viewOfString "No Responders" },
        fields := [(viewOfString "Nats-Request-Status", viewOfString "503")] }

/-- The 503 block parses to exactly that status and field. -/
example : (parseHeaders (viewOfBytes noRespondersHeader)).toOption ==
    noRespondersParsed.toOption := rfl

/-- A statusless block with a duplicate key, as it goes on the wire. -/
def statuslessHeader : Bytes :=
  "NATS/1.0\r\nAlpha: one\r\nBeta: two\r\nAlpha: one\r\n\r\n".toUTF8

/-- What `statuslessHeader` parses to: no status, pairs in wire order, the
duplicate kept. -/
def statuslessParsed : Except HeaderError HeaderBlock :=
  .ok { status := none,
        fields := [(viewOfString "Alpha", viewOfString "one"),
                   (viewOfString "Beta", viewOfString "two"),
                   (viewOfString "Alpha", viewOfString "one")] }

/-- The statusless block keeps every pair, in order and with its duplicate. -/
example : (parseHeaders (viewOfBytes statuslessHeader)).toOption ==
    statuslessParsed.toOption := rfl

/-- The literal 503 block, as a parsed value. -/
def noRespondersBlock : HeaderBlock :=
  { status := some { code := 503, description := viewOfString "No Responders" },
    fields := [(viewOfString "Nats-Request-Status", viewOfString "503")] }

/-- The literal 503 block is a no-responders block. -/
example : isNoResponders noRespondersBlock = true := rfl

end Headers
end Invariants
end Client
end Nats
