import Nats.Headers

/-!
  Parsed header views stay inside the raw header segment.

  `Headers.parseHeaders` interprets the numeric status code but keeps the
  status description, every key and every value as a range of the segment it
  was handed.  A status line with no description uses the empty default view,
  which is the one exception the statement allows.
-/

namespace Nats.Connection.Invariants.HeaderViewOwnership

open Nats.Wire

/-- A slice of a view lies inside it, starts no earlier, and keeps its array. -/
private theorem slice_bounds (s : View) (a b : Nat) :
    s.start ≤ (s.slice a b).start ∧
      (s.slice a b).start ≤ (s.slice a b).stop ∧
      (s.slice a b).stop ≤ s.stop ∧
      (s.slice a b).byteArray = s.byteArray := by
  have hs : s.internalRepresentation.start ≤ s.internalRepresentation.stop :=
    s.internalRepresentation.start_le_stop
  have hsz : s.internalRepresentation.start +
      (s.internalRepresentation.stop - s.internalRepresentation.start) =
      s.internalRepresentation.stop := by omega
  have h1 : min a (s.internalRepresentation.stop - s.internalRepresentation.start) ≤
      s.internalRepresentation.stop - s.internalRepresentation.start := Nat.min_le_right _ _
  have h2 : min b (s.internalRepresentation.stop - s.internalRepresentation.start) ≤
      s.internalRepresentation.stop - s.internalRepresentation.start := Nat.min_le_right _ _
  unfold ByteSlice.slice
  dsimp only
  split
  · rename_i h₂
    split
    · rename_i h₁
      simp only [ByteSlice.start, ByteSlice.stop, ByteSlice.byteArray, ByteSlice.size] at *
      exact ⟨by omega, h₁, by omega, trivial⟩
    · rename_i h₁
      simp only [ByteSlice.start, ByteSlice.stop, ByteSlice.byteArray, ByteSlice.size] at *
      exact ⟨by omega, by omega, by omega, trivial⟩
  · rename_i h₂
    simp only [ByteSlice.start, ByteSlice.stop, ByteSlice.byteArray, ByteSlice.size] at *
    exact ⟨by omega, by omega, by omega, trivial⟩

/-- A parsed field pair: both halves lie inside the raw view on its array. -/
private def PairInRaw (raw : View) (pair : View × View) : Prop :=
  raw.start ≤ pair.1.start ∧ pair.1.start ≤ pair.1.stop ∧
    pair.1.stop ≤ raw.stop ∧ pair.1.byteArray = raw.byteArray ∧
    raw.start ≤ pair.2.start ∧ pair.2.start ≤ pair.2.stop ∧
    pair.2.stop ≤ raw.stop ∧ pair.2.byteArray = raw.byteArray

/-- A successful field line keeps its key and value as ranges of the segment. -/
private theorem parseFieldLine_views {raw : View} {start eol : Nat} {pair : View × View}
    (h : Headers.parseFieldLine raw start eol = .ok pair) : PairInRaw raw pair := by
  unfold Headers.parseFieldLine at h
  split at h
  · cases h
  · rename_i colon _
    split at h
    · cases h
    · split at h
      · split at h
        · split at h
          · split at h
            · simp only [Except.ok.injEq] at h
              obtain ⟨rfl, rfl⟩ := h
              have hk := slice_bounds raw start colon
              have hv := slice_bounds raw (colon + 2) eol
              exact ⟨hk.1, hk.2.1, hk.2.2.1, hk.2.2.2,
                hv.1, hv.2.1, hv.2.2.1, hv.2.2.2⟩
            · cases h
          · cases h
        · cases h
      · cases h

/-- Every pair a successful field scan records is a range of the segment,
provided the pairs already accumulated were. -/
private theorem parseFields_views (raw : View) :
    ∀ (fuel start : Nat) (acc : List (View × View)),
      (∀ pair ∈ acc, PairInRaw raw pair) →
      ∀ fields, Headers.parseFields raw start acc fuel = .ok fields →
        ∀ pair ∈ fields, PairInRaw raw pair := by
  intro fuel
  induction fuel with
  | zero =>
    intro start acc hacc fields h
    unfold Headers.parseFields at h
    cases h
  | succ fuel ih =>
    intro start acc hacc fields h
    unfold Headers.parseFields at h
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
          · exact parseFieldLine_views hpair
          · exact hacc q hq

/-- A present status keeps its description a range of the segment, or the
empty default view when the status line carries no description. -/
private theorem parseStatus_views {raw : View} {i : Nat}
    {status : Option Headers.HeaderStatus} {next : Nat}
    (h : Headers.parseStatus raw i = .ok (status, next)) :
    ∀ s, status = some s →
      s.description.size = 0 ∨
        (raw.start ≤ s.description.start ∧
          s.description.start ≤ s.description.stop ∧
          s.description.stop ≤ raw.stop ∧
          s.description.byteArray = raw.byteArray) := by
  unfold Headers.parseStatus at h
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
          split at h
          · rename_i hcrlf
            simp only [Except.ok.injEq, Prod.mk.injEq] at h
            obtain ⟨hstatus, -⟩ := h
            subst status
            intro s hs
            simp only [Option.some.injEq] at hs
            subst s
            left
            rfl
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
                    right
                    exact slice_bounds raw (i + 4) eol
                  · cases h
            · cases h
        · cases h

theorem parseHeaders_views_within_raw (raw : View) (block : Headers.HeaderBlock)
    (hparse : Headers.parseHeaders raw = .ok block) :
    (∀ status, block.status = some status →
      status.description.size = 0 ∨
        (raw.start ≤ status.description.start ∧
          status.description.start ≤ status.description.stop ∧
          status.description.stop ≤ raw.stop ∧
          status.description.byteArray = raw.byteArray)) ∧
    (∀ pair, pair ∈ block.fields →
      raw.start ≤ pair.1.start ∧ pair.1.start ≤ pair.1.stop ∧
        pair.1.stop ≤ raw.stop ∧ pair.1.byteArray = raw.byteArray ∧
        raw.start ≤ pair.2.start ∧ pair.2.start ≤ pair.2.stop ∧
        pair.2.stop ≤ raw.stop ∧ pair.2.byteArray = raw.byteArray) := by
  unfold Headers.parseHeaders at hparse
  split at hparse
  · rename_i hver
    split at hparse
    · rename_i hcrlf
      split at hparse
      · rename_i fields hfields
        simp only [Except.ok.injEq] at hparse
        cases hparse
        constructor
        · intro status hs
          simp at hs
        · intro pair hp
          exact parseFields_views raw (raw.size - (Headers.versionToken.size + 2))
            (Headers.versionToken.size + 2) [] (by intro q hq; simp at hq) fields
            hfields pair hp
      · cases hparse
    · rename_i hnosp
      split at hparse
      · rename_i hspace
        split at hparse
        · cases hparse
        · rename_i status next hstatus
          split at hparse
          · rename_i fields hfields
            simp only [Except.ok.injEq] at hparse
            cases hparse
            constructor
            · intro s hs
              exact parseStatus_views hstatus s hs
            · intro pair hp
              exact parseFields_views raw (raw.size - next) next []
                (by intro q hq; simp at hq) fields hfields pair hp
          · cases hparse
      · cases hparse
  · cases hparse

/-! ## Witnesses

The first witness parses a `NATS/1.0` header carrying a nonempty status
description and one key/value pair out of a view whose start is not zero.  The
second parses a status code followed directly by CRLF, the explicitly allowed
status-without-description case. -/

/-- A header with a status description and one field, preceded by two bytes so
the view it is parsed from starts at 2. -/
private def witnessBytes : Bytes := "!!NATS/1.0 200 OK\r\nAlpha: one\r\n\r\n".toUTF8

/-- The nonzero-start view the header is parsed from. -/
private def witnessRaw : View :=
  (viewOfBytes witnessBytes).slice 2 witnessBytes.size

/-- The block the parse produces: the description and both halves of the field
are ranges of `witnessRaw`. -/
private def witnessBlock : Headers.HeaderBlock :=
  { status := some { code := 200, description := witnessRaw.slice 13 15 },
    fields := [(witnessRaw.slice 17 22, witnessRaw.slice 24 27)] }

/-- The parse of the literal header from the nonzero-start view. -/
private theorem witness_parse :
    Headers.parseHeaders witnessRaw = .ok witnessBlock := rfl

/-- Witness, part one: the description, key and value parsed from a
nonzero-start view are ranges of that same raw view. -/
example :
    witnessRaw.start = 2 ∧
      (∀ status, witnessBlock.status = some status →
        status.description.size = 2 ∧
          status.description.byteArray = witnessRaw.byteArray ∧
          witnessRaw.start ≤ status.description.start ∧
          status.description.stop ≤ witnessRaw.stop) ∧
      (∀ pair, pair ∈ witnessBlock.fields →
        pair.1.size = 5 ∧ pair.1.byteArray = witnessRaw.byteArray ∧
          witnessRaw.start ≤ pair.1.start ∧ pair.1.stop ≤ witnessRaw.stop ∧
          pair.2.size = 3 ∧ pair.2.byteArray = witnessRaw.byteArray ∧
          witnessRaw.start ≤ pair.2.start ∧ pair.2.stop ≤ witnessRaw.stop) := by
  obtain ⟨hstatus, hfields⟩ :=
    parseHeaders_views_within_raw witnessRaw witnessBlock witness_parse
  refine ⟨rfl, ?_, ?_⟩
  · intro status hs
    have hcon : status = { code := 200, description := witnessRaw.slice 13 15 } := by
      simpa only [witnessBlock, Option.some.injEq] using hs.symm
    subst hcon
    have hsize : (witnessRaw.slice 13 15).size = 2 := rfl
    rcases hstatus _ rfl with hzero | ⟨hlo, -, hhi, harr⟩
    · exfalso
      have hzero' : (witnessRaw.slice 13 15).size = 0 := hzero
      omega
    · exact ⟨hsize, harr, hlo, hhi⟩
  · intro pair hp
    have hpair : pair = (witnessRaw.slice 17 22, witnessRaw.slice 24 27) := by
      simpa only [witnessBlock, List.mem_singleton] using hp
    subst hpair
    obtain ⟨h1, -, h3, h4, h5, -, h7, h8⟩ :=
      hfields (witnessRaw.slice 17 22, witnessRaw.slice 24 27) (by simp [witnessBlock])
    exact ⟨rfl, h4, h1, h3, rfl, h8, h5, h7⟩

/-- A status line with a code and no description, as it goes on the wire. -/
private def emptyStatusBytes : Bytes := "NATS/1.0 200\r\n\r\n".toUTF8

/-- The statusless-description parse of that header. -/
private def emptyStatusBlock : Headers.HeaderBlock :=
  { status := some { code := 200 }, fields := [] }

/-- The parse of the literal status-only header. -/
private theorem emptyStatus_parse :
    Headers.parseHeaders (viewOfBytes emptyStatusBytes) = .ok emptyStatusBlock := rfl

/-- Witness, part two: the status without a description uses the default
empty view, whose size is zero. -/
example :
    (∀ status, emptyStatusBlock.status = some status →
      status.description = default ∧ status.description.size = 0) := by
  intro status hs
  have hcon : status = { code := 200, description := default } := by
    simpa only [emptyStatusBlock, Option.some.injEq] using hs.symm
  subst hcon
  exact ⟨rfl, rfl⟩

end Nats.Connection.Invariants.HeaderViewOwnership
