/-
  Invariants of the wire format.

  These theorems are statements about this repository's own code.  They say
  nothing about a server: the encodings are checked against specification-side
  renderers written here, and the decoder is checked against the grammar the
  protocol defines for the frames a server sends.

  Four kinds of claim live here:

  * A specification-side renderer gives the bytes a frame shape must produce.
    It exists so the encoding theorems compare against something other than the
    encoder itself; it is not part of `Nats.Wire`.
  * The decoder's reads and slices are bounded for every input, so a malformed
    frame cannot make the decoder read past its buffer.
  * A frame whose header line is grammatical and whose declared body length is
    present decodes to that frame and exactly the bytes after it.
  * Every successful decode strictly consumes bytes, which is the measure that
    makes splitting a read into frames terminate.

  The header line is where the decoder delegates to `String.splitOn`,
  `Nats.Wire.hasPrefix` and `String.drop`.  Lean 4.35's core library exposes no
  lemmas for those functions: `String.splitOn` is well-founded recursion that
  does not reduce in the kernel, and `String.fromUTF8?` has no round-trip lemma
  for `String.toUTF8`.  The frame-shape hypotheses below are therefore the
  grammar of the header line — how it splits, how it starts, and that it is
  UTF-8 — rather than facts derived from the field strings.  The byte-level
  check suite covers concrete frames of every shape.
-/
import Nats.Wire

namespace Nats
namespace Connection
namespace Invariants
namespace Wire

open Nats.Wire

/-! ## Byte helpers -/

/-- `String.toUTF8`'s byte length is the string's UTF-8 length. -/
theorem utf8ByteSize_eq_size (s : String) : s.utf8ByteSize = s.toUTF8.size := rfl

/-- The first `h.size` bytes of `h ++ rest` are `h`. -/
theorem extract_prefix {h rest : Bytes} : (h ++ rest).extract 0 h.size = h := by
  rw [ByteArray.extract_append]
  simp [ByteArray.extract_zero_size]

/-- Taking `n` bytes of `h ++ body` from `h.size` is taking them from the front
of `body`. -/
theorem extract_after_prefix_take {h body : Bytes} {n : Nat} :
    (h ++ body).extract h.size (h.size + n) = body.extract 0 n := by
  rw [ByteArray.extract_append]
  have hzero : h.extract h.size (h.size + n) = ByteArray.empty := by
    rw [ByteArray.extract_eq_empty_iff]
    omega
  rw [hzero, ByteArray.empty_append]
  rw [Nat.sub_self, show h.size + n - h.size = n by omega]

/-! ## The encoders and their specification-side renderers

`renderPub` and `renderHpub` state the bytes a `PUB` or `HPUB` frame must be:
the header line with the decimal byte counts in it, then the body.  The theorems
below show the encoders produce exactly those bytes, so the counts on the wire
are byte counts taken from `Bytes.size`. -/

/-- The header line of a `PUB` frame, with the payload's byte count as its last
field. -/
def pubHeader (subject : String) (replyTo : Option String) (payload : Bytes) : String :=
  "PUB " ++ subject ++ optionalField replyTo ++ " " ++ toString payload.size

/-- The specification's `PUB` frame: header line, payload, terminator. -/
def renderPub (subject : String) (replyTo : Option String) (payload : Bytes) : Bytes :=
  (pubHeader subject replyTo payload ++ "\r\n").toUTF8 ++ payload ++ crlf

/-- A `PUB` frame carries the payload's byte count in its header line and then
the payload's bytes, unchanged, before the terminator. -/
theorem pub_encoding_accounts_for_payload (subject : String) (replyTo : Option String)
    (payload : Bytes) :
    encode (.pub subject replyTo payload) = renderPub subject replyTo payload := rfl

/-- The bytes a `PUB` frame holds after its header line and before the final
terminator are exactly the payload, so a payload containing `\r\n` is still
taken by its declared byte count rather than by a delimiter scan. -/
theorem pub_payload_block (subject : String) (replyTo : Option String) (payload : Bytes) :
    (renderPub subject replyTo payload).extract
        ((pubHeader subject replyTo payload ++ "\r\n").utf8ByteSize)
        ((pubHeader subject replyTo payload ++ "\r\n").utf8ByteSize + payload.size) = payload := by
  unfold renderPub
  rw [utf8ByteSize_eq_size, ByteArray.append_assoc]
  rw [extract_after_prefix_take]
  exact extract_prefix

/-- C11 witness: a payload whose third byte is LF still encodes to the
specification's `PUB` frame, with the reply subject present. -/
example :
    encode (.pub "orders.created" (some "inbox") "A\r\n".toUTF8)
      = renderPub "orders.created" (some "inbox") "A\r\n".toUTF8 :=
  pub_encoding_accounts_for_payload _ _ _

/-- C11 witness: the body block of that frame is the whole payload, so the
embedded CRLF is payload rather than a terminator. -/
example :
    (renderPub "orders.created" (some "inbox") "A\r\n".toUTF8).extract
        ((pubHeader "orders.created" (some "inbox") "A\r\n".toUTF8
            ++ "\r\n").utf8ByteSize)
        ((pubHeader "orders.created" (some "inbox") "A\r\n".toUTF8
            ++ "\r\n").utf8ByteSize + "A\r\n".toUTF8.size)
      = "A\r\n".toUTF8 :=
  pub_payload_block _ _ _

/-- The header line of an `HPUB` frame: the header's byte count and the total
byte count, header plus payload. -/
def hpubHeader (subject : String) (replyTo : Option String) (header payload : Bytes) : String :=
  "HPUB " ++ subject ++ optionalField replyTo ++ " " ++ toString header.size ++ " "
    ++ toString (header.size + payload.size)

/-- The specification's `HPUB` frame: header line, header block, payload,
terminator. -/
def renderHpub (subject : String) (replyTo : Option String) (header payload : Bytes) : Bytes :=
  (hpubHeader subject replyTo header payload ++ "\r\n").toUTF8 ++ header ++ payload ++ crlf

/-- An `HPUB` frame declares the header's byte count and the header-plus-payload
total, and its total field is the sum of the two byte counts. -/
theorem hpub_encoding_accounts_for_header_and_payload (subject : String)
    (replyTo : Option String) (header payload : Bytes) :
    encode (.hpub subject replyTo header payload)
      = renderHpub subject replyTo header payload := rfl

/-- C12 witness: the header and payload fixtures encode to the specification's
`HPUB` frame. -/
example :
    encode (.hpub "events" none "H:1\r\n".toUTF8
        "A\r\n".toUTF8)
      = renderHpub "events" none "H:1\r\n".toUTF8 "A\r\n".toUTF8 :=
  hpub_encoding_accounts_for_header_and_payload _ _ _ _

/-- The header block an `HPUB` frame holds is exactly the header passed to the
encoder. -/
theorem hpub_header_block (subject : String) (replyTo : Option String)
    (header payload : Bytes) :
    (renderHpub subject replyTo header payload).extract
        ((hpubHeader subject replyTo header payload ++ "\r\n").utf8ByteSize)
        ((hpubHeader subject replyTo header payload ++ "\r\n").utf8ByteSize + header.size)
      = header := by
  unfold renderHpub
  rw [utf8ByteSize_eq_size, ByteArray.append_assoc, ByteArray.append_assoc]
  rw [extract_after_prefix_take]
  exact extract_prefix

/-- The payload an `HPUB` frame holds, after its header block, is exactly the
payload passed to the encoder. -/
theorem hpub_payload_block (subject : String) (replyTo : Option String)
    (header payload : Bytes) :
    (renderHpub subject replyTo header payload).extract
        ((hpubHeader subject replyTo header payload ++ "\r\n").utf8ByteSize + header.size)
        ((hpubHeader subject replyTo header payload ++ "\r\n").utf8ByteSize
          + header.size + payload.size) = payload := by
  unfold renderHpub
  rw [utf8ByteSize_eq_size]
  rw [ByteArray.append_assoc]
  rw [show (hpubHeader subject replyTo header payload ++ "\r\n").toUTF8.size + header.size
      = ((hpubHeader subject replyTo header payload ++ "\r\n").toUTF8 ++ header).size by
    simp [ByteArray.size_append]]
  rw [extract_after_prefix_take]
  exact extract_prefix

/-- C12 witness: the header fixture's bytes are the header block, cut at the
declared header size. -/
example :
    (renderHpub "events" none "H:1\r\n".toUTF8
        "A\r\n".toUTF8).extract
        ((hpubHeader "events" none "H:1\r\n".toUTF8
            "A\r\n".toUTF8 ++ "\r\n").utf8ByteSize)
        ((hpubHeader "events" none "H:1\r\n".toUTF8
            "A\r\n".toUTF8 ++ "\r\n").utf8ByteSize
          + "H:1\r\n".toUTF8.size)
      = "H:1\r\n".toUTF8 :=
  hpub_header_block _ _ _ _

/-- C12 witness: the payload fixture's bytes are the payload block, taken from
just after the header block. -/
example :
    (renderHpub "events" none "H:1\r\n".toUTF8
        "A\r\n".toUTF8).extract
        ((hpubHeader "events" none "H:1\r\n".toUTF8
            "A\r\n".toUTF8 ++ "\r\n").utf8ByteSize
          + "H:1\r\n".toUTF8.size)
        ((hpubHeader "events" none "H:1\r\n".toUTF8
            "A\r\n".toUTF8 ++ "\r\n").utf8ByteSize
          + "H:1\r\n".toUTF8.size + "A\r\n".toUTF8.size)
      = "A\r\n".toUTF8 :=
  hpub_payload_block _ _ _ _

/-! ## Bounds on the decoder's reads and slices -/

/-- The `go` loop of `lineEnd?` reports an index whose pair is in the buffer. -/
theorem lineEnd?_go_bound (buf : Bytes) : ∀ (i e : Nat),
    lineEnd?.go buf i = some e → e + 1 < buf.size := by
  intro i
  induction hk : buf.size - i using Nat.strongRecOn generalizing i with
  | _ k ih =>
    intro e h
    rw [lineEnd?.go.eq_1] at h
    split at h
    · split at h
      · simp only [Option.some.injEq] at h
        omega
      · exact ih (buf.size - (i + 1)) (by omega) (i + 1) rfl e h
    · simp at h

/-- A CRLF `lineEnd?` finds is inside the buffer: both bytes it tested are in
bounds.  This is the read bound for the header scan. -/
theorem lineEnd?_read_bound {buf : Bytes} {start e : Nat}
    (h : lineEnd? buf start = some e) : e + 1 < buf.size := by
  unfold lineEnd? at h
  exact lineEnd?_go_bound buf start e h

/-- A buffer whose `\r\n` at `i` is in bounds lets `crlfAt` read both bytes: the
accessor's second index is inside the buffer whenever it returns `true`. -/
theorem crlfAt_read_bound (buf : Bytes) (i : Nat) (h : crlfAt buf i = true) :
    i + 1 < buf.size :=
  crlfAt_lt buf i h

/-- When `takeBody` returns a body, both slices it made were in bounds: it
needed `n + 2` bytes, and it returns exactly `n` body bytes and the rest. -/
theorem takeBody_slice_bounds {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) :
    n + 2 ≤ rest.size ∧ body.size = n ∧ tail.size = rest.size - (n + 2) :=
  ⟨takeBody_bounds h, takeBody_body_size h, takeBody_tail_size h⟩

/-- A body taken by `takeBody` leaves a strictly shorter buffer behind: the tail
is what remains after the body and its terminator, and every terminator is at
least one byte. -/
theorem takeBody_tail_lt {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) : tail.size < rest.size := by
  have htail := takeBody_tail_size h
  have hbound := takeBody_bounds h
  omega

/-- The header slice `decode` makes is in bounds: `lineEnd?` reports an index
whose two-byte terminator lies inside the buffer. -/
theorem decode_header_slice_bound {buf : Bytes} {e : Nat}
    (h : lineEnd? buf = some e) : e + 2 ≤ buf.size := by
  have := lineEnd?_read_bound h
  omega

/-- The body slices `decode` makes are the ones `takeBody` makes, so their
bounds are `takeBody`'s: a body of the declared length and the bytes after its
terminator. -/
theorem decode_body_slice_bounds {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) :
    body.size ≤ rest.size ∧ tail.size ≤ rest.size := by
  have hb := takeBody_bounds h
  have hsz := takeBody_body_size h
  have htail := takeBody_tail_size h
  omega

/-- An `HMSG` decoder cuts its body at the header size and the total size.  Both
cuts are in bounds once the body is the declared total and the header is not
larger than it. -/
theorem hmsg_body_cuts_in_bounds {rest tail body : Bytes} {totalSize headerSize : Nat}
    (h : takeBody rest totalSize = .ok (some (body, tail))) (hle : headerSize ≤ totalSize) :
    headerSize ≤ body.size ∧ totalSize ≤ body.size := by
  have hb := takeBody_body_size h
  omega

/-! ## Reducing `Except` binds

`decode` is written as a `do` block, so inverting it means reducing a bind whose
argument is a known constructor.  Each of these equations holds by `rfl`; naming
them lets a proof step through the branch it is in without unfolding `decode`
again, and one about `pure` lets a branch that returns a value be read as the
`ok` it is. -/

/-- Reducing a bind of `pure` in `Except`. -/
theorem except_bind_pure {ε α β : Type} (x : α) (f : α → Except ε β) :
    (do let y ← (pure x : Except ε α); f y) = f x := rfl

/-- Reducing a bind of `ok` in `Except`. -/
theorem except_bind_ok {ε α β : Type} (x : α) (f : α → Except ε β) :
    (do let y ← (Except.ok x : Except ε α); f y) = f x := rfl

/-- Reducing a bind of `error` in `Except`. -/
theorem except_bind_error {ε α β : Type} (e : ε) (f : α → Except ε β) :
    (do let y ← (Except.error e : Except ε α); f y) = .error e := rfl

/-- Reducing a bind of `throw` in `Except`; `throw` is `error` for this monad. -/
theorem except_bind_throw {ε α β : Type} (e : ε) (f : α → Except ε β) :
    (do let y ← (throw e : Except ε α); f y) = .error e := rfl

/-- `pure` in `Except` is `ok`, so a branch that returns `pure x` returns
`.ok x`. -/
theorem except_pure_ok {ε α : Type} (x : α) : (pure x : Except ε α) = .ok x := rfl

/-! ## Strict consumption

A successful `decode` is the measure that lets a read be split into frames: the
bytes it leaves behind are strictly fewer than the bytes it read, so recursing
on the remainder terminates.  The bound is strict because a frame is at least a
header line and its `\r\n`, and any body is taken from the bytes after that. -/

/-- An `extract` suffix that starts at a positive index is strictly shorter than
the buffer it came from: at least that many bytes are dropped. -/
theorem extract_suffix_lt {buf : Bytes} {i : Nat} (hpos : 0 < i) (hle : i ≤ buf.size) :
    (buf.extract i buf.size).size < buf.size := by
  rw [ByteArray.size_extract, Nat.min_self]
  omega

/-- Every successful `decode` strictly consumes bytes: the bytes after the frame
are a proper suffix of the buffer it read.

The header scan has to find a terminator, so the header line it reports leaves
at least that terminator's two bytes behind.  A frame with no body is followed
immediately by the rest of the buffer; a frame with a body takes it with
`takeBody`, whose own tail is the bytes after the body and its terminator.
Either way the remainder is shorter than the whole, so no successful decode can
return a buffer of the same size it was given.

The proof inverts `decode` once per grammar branch.  Each branch that returns a
frame — the five headerless ones and the four with a body — yields a remainder
of the required shape; every other branch reports `none` or an error, which
contradicts the hypothesis. -/
theorem decode_success_strictly_consumes {buf rest : Bytes} {frame : ServerMessage}
    (h : decode buf = .ok (some (frame, rest))) : rest.size < buf.size := by
  unfold decode at h
  rw [except_bind_pure] at h
  simp only [] at h
  cases heol : lineEnd? buf with
  | none =>
    rw [heol] at h
    simp only [except_pure_ok] at h
    simp at h
  | some eol =>
    have hbound : eol + 2 ≤ buf.size := decode_header_slice_bound heol
    have hpos : 0 < eol + 2 := by omega
    rw [heol] at h
    simp only [] at h
    cases hline : toLine (buf.extract 0 eol) with
    | error message =>
      rw [hline] at h
      simp only [except_bind_error] at h
      simp at h
    | ok line =>
      rw [hline] at h
      simp only [except_bind_ok] at h
      -- The five frames that are their whole header line.
      split at h
      · simp only [except_pure_ok, Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
        obtain ⟨-, rfl⟩ := h
        exact extract_suffix_lt hpos hbound
      · split at h
        · simp only [except_pure_ok, Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
          obtain ⟨-, rfl⟩ := h
          exact extract_suffix_lt hpos hbound
        · split at h
          · simp only [except_pure_ok, Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
            obtain ⟨-, rfl⟩ := h
            exact extract_suffix_lt hpos hbound
          · split at h
            · simp only [except_pure_ok, Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
              obtain ⟨-, rfl⟩ := h
              exact extract_suffix_lt hpos hbound
            · split at h
              · simp only [except_pure_ok, Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
                obtain ⟨-, rfl⟩ := h
                exact extract_suffix_lt hpos hbound
              · -- The four frames with a body take it with `takeBody`, so the
                -- remainder is `takeBody`'s tail.
                split at h
                · -- `MSG` without a reply subject.
                  rename_i subject sid sizeField _hsplit
                  cases hparse : parseNat sizeField with
                  | error message =>
                    rw [hparse] at h
                    simp only [except_bind_error] at h
                    simp at h
                  | ok n =>
                    rw [hparse] at h
                    simp only [except_bind_ok] at h
                    cases htake : takeBody (buf.extract (eol + 2) buf.size) n with
                    | error message =>
                      rw [htake] at h
                      simp only [except_bind_error] at h
                      simp at h
                    | ok result =>
                      cases result with
                      | none =>
                        rw [htake] at h
                        simp only [except_bind_ok, except_pure_ok] at h
                        simp at h
                      | some pair =>
                        obtain ⟨payload, tail⟩ := pair
                        rw [htake] at h
                        simp only [except_bind_ok, except_pure_ok, Except.ok.injEq,
                          Option.some.injEq, Prod.mk.injEq] at h
                        obtain ⟨-, rfl⟩ := h
                        have htail := takeBody_tail_lt htake
                        have hinner : (buf.extract (eol + 2) buf.size).size
                            = buf.size - (eol + 2) := by
                          rw [ByteArray.size_extract, Nat.min_self]
                        omega
                · -- `MSG` with a reply subject.
                  rename_i subject sid replyTo sizeField _hsplit
                  cases hparse : parseNat sizeField with
                  | error message =>
                    rw [hparse] at h
                    simp only [except_bind_error] at h
                    simp at h
                  | ok n =>
                    rw [hparse] at h
                    simp only [except_bind_ok] at h
                    cases htake : takeBody (buf.extract (eol + 2) buf.size) n with
                    | error message =>
                      rw [htake] at h
                      simp only [except_bind_error] at h
                      simp at h
                    | ok result =>
                      cases result with
                      | none =>
                        rw [htake] at h
                        simp only [except_bind_ok, except_pure_ok] at h
                        simp at h
                      | some pair =>
                        obtain ⟨payload, tail⟩ := pair
                        rw [htake] at h
                        simp only [except_bind_ok, except_pure_ok, Except.ok.injEq,
                          Option.some.injEq, Prod.mk.injEq] at h
                        obtain ⟨-, rfl⟩ := h
                        have htail := takeBody_tail_lt htake
                        have hinner : (buf.extract (eol + 2) buf.size).size
                            = buf.size - (eol + 2) := by
                          rw [ByteArray.size_extract, Nat.min_self]
                        omega
                · -- `HMSG` without a reply subject.
                  rename_i subject sid headerField totalField _hsplit
                  cases hheaderParse : parseNat headerField with
                  | error message =>
                    rw [hheaderParse] at h
                    simp only [except_bind_error] at h
                    simp at h
                  | ok headerSize =>
                    rw [hheaderParse] at h
                    simp only [except_bind_ok] at h
                    cases htotalParse : parseNat totalField with
                    | error message =>
                      rw [htotalParse] at h
                      simp only [except_bind_error] at h
                      simp at h
                    | ok totalSize =>
                      rw [htotalParse] at h
                      simp only [except_bind_ok] at h
                      split at h
                      · -- A body smaller than its header cannot be cut, so the
                        -- decoder throws instead of returning a frame.
                        rw [except_bind_throw] at h
                        simp at h
                      · cases htake : takeBody (buf.extract (eol + 2) buf.size) totalSize with
                        | error message =>
                          rw [htake] at h
                          simp only [except_bind_error] at h
                          simp at h
                        | ok result =>
                          cases result with
                          | none =>
                            rw [htake] at h
                            simp only [except_bind_ok, except_pure_ok] at h
                            simp at h
                          | some pair =>
                            obtain ⟨body, tail⟩ := pair
                            rw [htake] at h
                            simp only [except_bind_ok, except_pure_ok, Except.ok.injEq,
                              Option.some.injEq, Prod.mk.injEq] at h
                            obtain ⟨-, rfl⟩ := h
                            have htail := takeBody_tail_lt htake
                            have hinner : (buf.extract (eol + 2) buf.size).size
                                = buf.size - (eol + 2) := by
                              rw [ByteArray.size_extract, Nat.min_self]
                            omega
                · -- `HMSG` with a reply subject.
                  rename_i subject sid replyTo headerField totalField _hsplit
                  cases hheaderParse : parseNat headerField with
                  | error message =>
                    rw [hheaderParse] at h
                    simp only [except_bind_error] at h
                    simp at h
                  | ok headerSize =>
                    rw [hheaderParse] at h
                    simp only [except_bind_ok] at h
                    cases htotalParse : parseNat totalField with
                    | error message =>
                      rw [htotalParse] at h
                      simp only [except_bind_error] at h
                      simp at h
                    | ok totalSize =>
                      rw [htotalParse] at h
                      simp only [except_bind_ok] at h
                      split at h
                      · rw [except_bind_throw] at h
                        simp at h
                      · cases htake : takeBody (buf.extract (eol + 2) buf.size) totalSize with
                        | error message =>
                          rw [htake] at h
                          simp only [except_bind_error] at h
                          simp at h
                        | ok result =>
                          cases result with
                          | none =>
                            rw [htake] at h
                            simp only [except_bind_ok, except_pure_ok] at h
                            simp at h
                          | some pair =>
                            obtain ⟨body, tail⟩ := pair
                            rw [htake] at h
                            simp only [except_bind_ok, except_pure_ok, Except.ok.injEq,
                              Option.some.injEq, Prod.mk.injEq] at h
                            obtain ⟨-, rfl⟩ := h
                            have htail := takeBody_tail_lt htake
                            have hinner : (buf.extract (eol + 2) buf.size).size
                                = buf.size - (eol + 2) := by
                              rw [ByteArray.size_extract, Nat.min_self]
                            omega
                · -- The line names no frame the decoder handles.
                  simp at h

/-! ## Concretely instantiated witnesses for the bounds (C13) -/

/-- The `go` scan of the four bytes `PING\r\n` stops at the CRLF, index 4. -/
theorem lineEnd?_go_pingFixture : lineEnd?.go "PING\r\n".toUTF8 0 = some 4 := by
  rw [lineEnd?.go.eq_1, ite_eq_left (by decide)]
  rw [ite_eq_right (by decide)]
  rw [lineEnd?.go.eq_1, ite_eq_left (by decide)]
  rw [ite_eq_right (by decide)]
  rw [lineEnd?.go.eq_1, ite_eq_left (by decide)]
  rw [ite_eq_right (by decide)]
  rw [lineEnd?.go.eq_1, ite_eq_left (by decide)]
  rw [ite_eq_right (by decide)]
  rw [lineEnd?.go.eq_1, ite_eq_left (by decide)]
  rw [ite_eq_left (by decide)]

/-- The line scan of `PING\r\n` reports its terminator at index 4. -/
theorem lineEnd?_pingFixture : lineEnd? "PING\r\n".toUTF8 0 = some 4 := by
  unfold lineEnd?
  exact lineEnd?_go_pingFixture

/-- C13 witness: the scan's reported index 4 is inside the six-byte buffer, so
the `go` loop's own bound holds here. -/
example : 4 + 1 < "PING\r\n".toUTF8.size :=
  lineEnd?_go_bound _ 0 4 lineEnd?_go_pingFixture

/-- C13 witness: the line scan's index 4 has both bytes inside the buffer. -/
example : 4 + 1 < "PING\r\n".toUTF8.size :=
  lineEnd?_read_bound lineEnd?_pingFixture

/-- C13 witness: the CRLF at index 4 keeps both bytes inside the buffer. -/
example : 4 + 1 < "PING\r\n".toUTF8.size :=
  crlfAt_read_bound _ 4 (by decide)

/-- C13 witness: a one-byte body is taken as exactly one byte, with the bytes
after its terminator left over. -/
example :
    1 + 2 ≤ "A\r\nZ".toUTF8.size ∧
      "A".toUTF8.size = 1 ∧
      "Z".toUTF8.size = "A\r\nZ".toUTF8.size - (1 + 2) :=
  takeBody_slice_bounds (rest := "A\r\nZ".toUTF8) (tail := "Z".toUTF8)
    (body := "A".toUTF8) (n := 1) (by rfl)

/-- C13 witness: the header slice of the `PING` fixture is inside the buffer. -/
example : 4 + 2 ≤ "PING\r\n".toUTF8.size :=
  decode_header_slice_bound lineEnd?_pingFixture

/-- C13 witness: the body and suffix slices of the taken body are inside it. -/
example :
    "A".toUTF8.size ≤ "A\r\nZ".toUTF8.size ∧
      "Z".toUTF8.size ≤ "A\r\nZ".toUTF8.size :=
  decode_body_slice_bounds (rest := "A\r\nZ".toUTF8) (tail := "Z".toUTF8)
    (body := "A".toUTF8) (n := 1) (by rfl)

/-- C13 witness: an `HMSG` body of two bytes has both declared cuts — the
one-byte header and the two-byte total — inside it. -/
example : 1 ≤ "HP".toUTF8.size ∧ 2 ≤ "HP".toUTF8.size :=
  hmsg_body_cuts_in_bounds
    (rest := "HP".toUTF8 ++ crlf ++ "Z".toUTF8)
    (tail := "Z".toUTF8) (body := "HP".toUTF8) (totalSize := 2) (headerSize := 1)
    (by rfl) (by decide)

/-! ## Frame shapes -/

/-- The two bytes of `crlf`. -/
theorem byte?_crlf_zero : byte? crlf 0 = some 0x0D := by decide

/-- The second byte of `crlf`. -/
theorem byte?_crlf_one : byte? crlf 1 = some 0x0A := by decide

/-- The terminator is two bytes long. -/
theorem crlf_size_eq : crlf.size = 2 := by decide

/-- `byte?` of a left factor agrees with `byte?` of the buffer. -/
theorem byte?_append_left {a b : Bytes} {i : Nat} (h : i < a.size) :
    byte? (a ++ b) i = byte? a i := by
  unfold byte?
  rw [dite_eq_left (by simp [ByteArray.size_append]; omega), dite_eq_left h]
  rw [ByteArray.getElem_append_left h]

/-- `byte?` of a right factor agrees with `byte?` of the buffer, shifted by the
left factor's length. -/
theorem byte?_append_right {a b : Bytes} {i : Nat} (h : a.size ≤ i) :
    byte? (a ++ b) i = byte? b (i - a.size) := by
  unfold byte?
  by_cases hi : i < (a ++ b).size
  · rw [dite_eq_left hi]
    rw [dite_eq_left (by simp [ByteArray.size_append] at hi; omega)]
    rw [ByteArray.getElem_append_right h]
  · rw [dite_eq_right hi]
    rw [dite_eq_right (by simp [ByteArray.size_append] at hi; omega)]

/-- The byte where a header line's terminator starts is the CR of a CRLF. -/
theorem byte?_crlf_head (h rest : Bytes) :
    byte? (h ++ crlf ++ rest) h.size = some 0x0D := by
  rw [ByteArray.append_assoc, byte?_append_right (Nat.le_refl h.size)]
  rw [Nat.sub_self, byte?_append_left (by rw [crlf_size_eq]; omega), byte?_crlf_zero]

/-- The byte after a header line's terminator CR is the LF of the CRLF. -/
theorem byte?_crlf_next (h rest : Bytes) :
    byte? (h ++ crlf ++ rest) (h.size + 1) = some 0x0A := by
  rw [ByteArray.append_assoc, byte?_append_right (by omega)]
  rw [show h.size + 1 - h.size = 1 by omega]
  rw [byte?_append_left (by rw [crlf_size_eq]; omega), byte?_crlf_one]

/-- A byte inside a header line reads as the header's own byte. -/
theorem byte?_prefix {h rest : Bytes} {i : Nat} (hi : i < h.size) :
    byte? (h ++ crlf ++ rest) i = byte? h i := by
  rw [ByteArray.append_assoc, byte?_append_left (by omega)]

/-- A header line the decoder can read: it is UTF-8 text, and it holds no CR of
its own, so the first CRLF after it is the line's terminator. -/
structure HeaderShape (headerBytes : Bytes) (line : String) : Prop where
  /-- The header bytes are the line's text. -/
  toLine_eq : toLine headerBytes = .ok line
  /-- No byte of the header line is CR. -/
  noCr : ∀ i, i < headerBytes.size → byte? headerBytes i ≠ some 0x0D

/-- Bytes that decode to `line` are the header text `decode` reads. -/
theorem toLine_of_fromUTF8 {buf : Bytes} {line : String}
    (h : String.fromUTF8? buf = some line) : toLine buf = .ok line := by
  unfold toLine
  rw [h]

/-- A byte scan that reports no `byte` in a window has no such byte there.  The
scan is structural on the window, so a literal header line reduces it in the
kernel. -/
theorem hasByteFrom_false {buf : Bytes} {byte : UInt8} {i n : Nat}
    (h : hasByteFrom buf byte i n = false) :
    ∀ j, i ≤ j → j < i + n → byte? buf j ≠ some byte := by
  induction n generalizing i with
  | zero =>
    intro j _ hj
    omega
  | succ n ih =>
    simp only [hasByteFrom] at h
    have h1 : (byte? buf i == some byte) = false := (Bool.or_eq_false_iff.mp h).1
    have h2 : hasByteFrom buf byte (i + 1) n = false := (Bool.or_eq_false_iff.mp h).2
    intro j hij hj
    by_cases hji : j = i
    · subst hji
      intro hb
      rw [hb] at h1
      simp at h1
    · exact ih h2 j (by omega) (by omega)

/-- A buffer with no CR byte decodes no CR at any index, which is the
`HeaderShape.noCr` condition for a literal line. -/
theorem noCr_of_hasByte_false {buf : Bytes} (h : hasByte buf 0x0D = false) :
    ∀ i, i < buf.size → byte? buf i ≠ some 0x0D := by
  intro i hi
  exact hasByteFrom_false (by simpa [hasByte] using h) i (Nat.zero_le i) (by simpa using hi)

/-- Inside a header line there is no CRLF. -/
theorem crlfAt_header_false {hb : Bytes} {line : String} (h : HeaderShape hb line)
    (tail : Bytes) {i : Nat} (hi : i < hb.size) : crlfAt (hb ++ crlf ++ tail) i = false := by
  have hb_i : byte? (hb ++ crlf ++ tail) i = byte? hb i := byte?_prefix hi
  by_cases hc : crlfAt (hb ++ crlf ++ tail) i = true
  · have hcr : byte? (hb ++ crlf ++ tail) i = some 0x0D := ((crlfAt_iff _ _).mp hc).1
    rw [hb_i] at hcr
    exact absurd hcr (h.noCr i hi)
  · simp [hc]

/-- The CRLF that ends a header line is a CRLF. -/
theorem crlfAt_crlf_head (hb tail : Bytes) : crlfAt (hb ++ crlf ++ tail) hb.size = true := by
  rw [crlfAt_iff]
  exact ⟨byte?_crlf_head hb tail, byte?_crlf_next hb tail⟩

/-- After a header line and its terminator, the scan's `go` finds the index the
line ends at. -/
theorem lineEnd?_eq_of_scan {buf : Bytes} {start k : Nat}
    (hk : crlfAt buf k = true)
    (hno : ∀ i, start ≤ i → i < k → crlfAt buf i = false)
    (hstart : start ≤ k) : lineEnd? buf start = some k := by
  unfold lineEnd?
  induction hlen : k - start using Nat.strongRecOn generalizing start with
  | _ m ih =>
    rw [lineEnd?.go.eq_1]
    have hklt : k + 1 < buf.size := crlfAt_lt buf k hk
    rw [ite_eq_left (by omega)]
    by_cases hik : start = k
    · subst hik
      rw [ite_eq_left hk]
    · have hfalse : crlfAt buf start = false := hno start (by omega) (by omega)
      rw [ite_eq_right (by rw [hfalse]; simp)]
      exact ih (k - (start + 1)) (by omega)
        (fun i hi hlt => hno i (by omega) hlt) (by omega) rfl

/-- A header line's own CRLF is the first one in the buffer: the scan stops at
the end of the line, not inside the body. -/
theorem lineEnd?_header {hb : Bytes} {line : String} (h : HeaderShape hb line) (tail : Bytes) :
    lineEnd? (hb ++ crlf ++ tail) 0 = some hb.size := by
  apply lineEnd?_eq_of_scan (crlfAt_crlf_head hb tail)
  · intro i _ hi
    exact crlfAt_header_false h tail hi
  · omega

/-- The bytes of a header line are what `decode` slices for `toLine`. -/
theorem extract_header_line (hb tail : Bytes) :
    (hb ++ crlf ++ tail).extract 0 hb.size = hb := by
  rw [ByteArray.append_assoc]
  exact extract_prefix

/-- The bytes after a header line's terminator are the body and whatever
follows, unchanged. -/
theorem extract_after_header (hb tail : Bytes) :
    (hb ++ crlf ++ tail).extract (hb.size + 2) ((hb ++ crlf ++ tail).size) = tail := by
  have hsz : (hb ++ crlf).size = hb.size + 2 := by simp [ByteArray.size_append, crlf_size_eq]
  rw [show (hb ++ crlf ++ tail) = (hb ++ crlf) ++ tail by rw [ByteArray.append_assoc]]
  rw [ByteArray.size_append, ← hsz]
  rw [extract_after_prefix_take]
  rw [ByteArray.extract_zero_size]

/-- The payload's own bytes are the ones `decode` slices from a body. -/
theorem extract_payload_prefix (payload rest : Bytes) :
    (payload ++ crlf ++ rest).extract 0 payload.size = payload := by
  rw [ByteArray.append_assoc]
  exact extract_prefix

/-- A body followed by its terminator has a CRLF at the body's own length. -/
theorem crlfAt_tail (payload rest : Bytes) :
    crlfAt (payload ++ crlf ++ rest) payload.size = true := by
  rw [crlfAt_iff]
  exact ⟨byte?_crlf_head payload rest, byte?_crlf_next payload rest⟩

/-- `takeBody` on an exact body and terminator returns that body and the bytes
after the terminator, with no byte lost. -/
theorem takeBody_exact (payload rest : Bytes) :
    takeBody (payload ++ crlf ++ rest) payload.size = .ok (some (payload, rest)) := by
  unfold takeBody
  rw [ite_eq_right (by simp [ByteArray.size_append, crlf_size_eq])]
  rw [ite_eq_right (by simp [crlfAt_tail])]
  rw [extract_payload_prefix, extract_after_header]

/-- The specification's byte layout of a frame: a header line, its terminator,
then the body and the bytes after the frame.  `FrameBytes` lets a frame-shape
theorem name the body and the suffix separately. -/
def FrameBytes (headerBytes body rest : Bytes) : Bytes :=
  headerBytes ++ crlf ++ (body ++ rest)

/-- The shape of a header line that names one of the frames with a body.  The
grammar is a `splitOn` result, which is what `decode` matches on; the negative
conditions say the line does not also name a frame `decode` tests for first. -/
structure BodyLine (line : String) (parts : List String) : Prop where
  /-- The header line's fields, as the decoder splits them. -/
  split : line.splitOn " " = parts
  /-- The line is not `PING`. -/
  notPing : line ≠ "PING"
  /-- The line is not `PONG`. -/
  notPong : line ≠ "PONG"
  /-- The line is not `+OK`. -/
  notOk : line ≠ "+OK"
  /-- The line is not an `-ERR`. -/
  notErr : ¬ (Nats.Wire.hasPrefix line "-ERR" = true)
  /-- The line is not an `INFO`. -/
  notInfo : ¬ (Nats.Wire.hasPrefix line "INFO " = true)

/-! ## Complete frames decode to themselves and their exact suffix -/

/-- A `MSG` frame without a reply subject decodes to that message and exactly
the bytes after it. -/
theorem msg_frame_no_reply_decodes {headerBytes : Bytes} {line subject sid sizeField : String}
    {payload rest : Bytes} {n : Nat}
    (hheader : HeaderShape headerBytes line)
    (hline : BodyLine line ["MSG", subject, sid, sizeField])
    (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
    decode (FrameBytes headerBytes (payload ++ crlf) rest)
      = .ok (some (.msg { subject := viewOfString subject, sid := viewOfString sid, replyTo := none,
                           payload := viewOfBytes payload }, rest)) := by
  unfold FrameBytes
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader (payload ++ crlf ++ rest)]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notOk])]
  rw [ite_eq_right hline.notErr]
  rw [ite_eq_right hline.notInfo]
  rw [hline.split]
  split
  · rename_i heq
    cases heq
    rw [hparse, except_bind_ok]
    rw [← hn, takeBody_exact, except_bind_ok]
    dsimp only
    rfl
  all_goals simp_all

/-- A `MSG` frame with a reply subject decodes to that message and exactly the
bytes after it. -/
theorem msg_frame_with_reply_decodes {headerBytes : Bytes}
    {line subject sid replyTo sizeField : String} {payload rest : Bytes} {n : Nat}
    (hheader : HeaderShape headerBytes line)
    (hline : BodyLine line ["MSG", subject, sid, replyTo, sizeField])
    (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
    decode (FrameBytes headerBytes (payload ++ crlf) rest)
      = .ok (some (.msg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                           payload := viewOfBytes payload }, rest)) := by
  unfold FrameBytes
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader (payload ++ crlf ++ rest)]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notOk])]
  rw [ite_eq_right hline.notErr]
  rw [ite_eq_right hline.notInfo]
  rw [hline.split]
  change ((do
      let n ← parseNat sizeField
      let __x ← takeBody (payload ++ crlf ++ rest) n
      match __x with
      | some (payload, rest) =>
        pure (some (.msg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                            payload := viewOfBytes payload }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.msg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                       payload := viewOfBytes payload }, rest))
  rw [hparse, except_bind_ok]
  rw [← hn, takeBody_exact, except_bind_ok]
  dsimp only
  rfl

/-- An `HMSG` frame without a reply subject decodes to that message, with the
header and payload cut from its body at the declared sizes, and exactly the
bytes after it. -/
theorem hmsg_frame_no_reply_decodes {headerBytes : Bytes}
    {line subject sid headerField totalField : String} {body rest : Bytes}
    {headerSize totalSize : Nat}
    (hheader : HeaderShape headerBytes line)
    (hline : BodyLine line ["HMSG", subject, sid, headerField, totalField])
    (hparseHeader : parseNat headerField = .ok headerSize)
    (hparseTotal : parseNat totalField = .ok totalSize)
    (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
    decode (FrameBytes headerBytes (body ++ crlf) rest)
      = .ok (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := none,
                            header := viewOfBytes (body.extract 0 headerSize),
                            payload := viewOfBytes (body.extract headerSize totalSize) }, rest)) := by
  unfold FrameBytes
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader (body ++ crlf ++ rest)]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notOk])]
  rw [ite_eq_right hline.notErr]
  rw [ite_eq_right hline.notInfo]
  rw [hline.split]
  change ((do
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let __x ← takeBody (body ++ crlf ++ rest) totalSize
      match __x with
      | some (body, rest) =>
        pure (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := none,
                             header := viewOfBytes (body.extract 0 headerSize),
                             payload := viewOfBytes (body.extract headerSize totalSize) }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := none,
                        header := viewOfBytes (body.extract 0 headerSize),
                        payload := viewOfBytes (body.extract headerSize totalSize) }, rest))
  rw [hparseHeader, except_bind_ok]
  rw [hparseTotal, except_bind_ok]
  rw [ite_eq_right (by omega)]
  rw [← hbody, takeBody_exact, except_bind_ok]
  dsimp only
  rfl

/-- An `HMSG` frame with a reply subject decodes to that message, with the
header and payload cut from its body at the declared sizes, and exactly the
bytes after it. -/
theorem hmsg_frame_with_reply_decodes {headerBytes : Bytes}
    {line subject sid replyTo headerField totalField : String} {body rest : Bytes}
    {headerSize totalSize : Nat}
    (hheader : HeaderShape headerBytes line)
    (hline : BodyLine line ["HMSG", subject, sid, replyTo, headerField, totalField])
    (hparseHeader : parseNat headerField = .ok headerSize)
    (hparseTotal : parseNat totalField = .ok totalSize)
    (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
    decode (FrameBytes headerBytes (body ++ crlf) rest)
      = .ok (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                            header := viewOfBytes (body.extract 0 headerSize),
                            payload := viewOfBytes (body.extract headerSize totalSize) }, rest)) := by
  unfold FrameBytes
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader (body ++ crlf ++ rest)]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hline.notOk])]
  rw [ite_eq_right hline.notErr]
  rw [ite_eq_right hline.notInfo]
  rw [hline.split]
  change ((do
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let __x ← takeBody (body ++ crlf ++ rest) totalSize
      match __x with
      | some (body, rest) =>
        pure (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                             header := viewOfBytes (body.extract 0 headerSize),
                             payload := viewOfBytes (body.extract headerSize totalSize) }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.hmsg { subject := viewOfString subject, sid := viewOfString sid, replyTo := some (viewOfString replyTo),
                        header := viewOfBytes (body.extract 0 headerSize),
                        payload := viewOfBytes (body.extract headerSize totalSize) }, rest))
  rw [hparseHeader, except_bind_ok]
  rw [hparseTotal, except_bind_ok]
  rw [ite_eq_right (by omega)]
  rw [← hbody, takeBody_exact, except_bind_ok]
  dsimp only
  rfl

/-- A `PING` frame decodes to a ping and exactly the bytes after it. -/
theorem ping_frame_decodes {headerBytes : Bytes} {line : String} {rest : Bytes}
    (hheader : HeaderShape headerBytes line) (hline : line = "PING") :
    decode (headerBytes ++ crlf ++ rest) = .ok (some (.ping, rest)) := by
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader rest]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq, hline]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_left (by simp)]
  rfl

/-- A `PONG` frame decodes to a pong and exactly the bytes after it. -/
theorem pong_frame_decodes {headerBytes : Bytes} {line : String} {rest : Bytes}
    (hheader : HeaderShape headerBytes line) (hline : line = "PONG") :
    decode (headerBytes ++ crlf ++ rest) = .ok (some (.pong, rest)) := by
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader rest]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq, hline]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp)]
  rw [ite_eq_left (by simp)]
  rfl

/-- A `+OK` frame decodes to an ok and exactly the bytes after it. -/
theorem ok_frame_decodes {headerBytes : Bytes} {line : String} {rest : Bytes}
    (hheader : HeaderShape headerBytes line) (hline : line = "+OK") :
    decode (headerBytes ++ crlf ++ rest) = .ok (some (.ok, rest)) := by
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader rest]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq, hline]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp)]
  rw [ite_eq_right (by simp)]
  rw [ite_eq_left (by simp)]
  rfl

/-- An `INFO` frame decodes to an info frame carrying the line's text after the
`INFO ` prefix — the text `decode` extracts with `String.drop` — and exactly the
bytes after it. -/
theorem info_frame_decodes {headerBytes : Bytes} {line : String} {rest : Bytes}
    (hheader : HeaderShape headerBytes line)
    (hinfo : Nats.Wire.hasPrefix line "INFO " = true)
    (hnotPing : line ≠ "PING") (hnotPong : line ≠ "PONG") (hnotOk : line ≠ "+OK")
    (hnotErr : ¬ (Nats.Wire.hasPrefix line "-ERR" = true)) :
    decode (headerBytes ++ crlf ++ rest)
      = .ok (some (.info ((line.drop "INFO ".length).toString), rest)) := by
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader rest]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotOk])]
  rw [ite_eq_right hnotErr]
  rw [ite_eq_left hinfo]
  rfl

/-- An `-ERR` frame decodes to an error frame carrying the text `errorText` takes
from the line — the server's message without its quotes — and exactly the bytes
after it. -/
theorem err_frame_decodes {headerBytes : Bytes} {line : String} {rest : Bytes}
    (hheader : HeaderShape headerBytes line)
    (herr : Nats.Wire.hasPrefix line "-ERR" = true)
    (hnotPing : line ≠ "PING") (hnotPong : line ≠ "PONG") (hnotOk : line ≠ "+OK") :
    decode (headerBytes ++ crlf ++ rest) = .ok (some (.err (errorText line), rest)) := by
  unfold decode
  rw [except_bind_pure]
  rw [lineEnd?_header hheader rest]
  dsimp only
  rw [extract_header_line, hheader.toLine_eq]
  rw [except_bind_ok]
  rw [extract_after_header]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotPing])]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotPong])]
  rw [ite_eq_right (by simp [beq_iff_eq, hnotOk])]
  rw [ite_eq_left herr]
  rfl

/-! ### Concretely instantiated witnesses for C14

Each example instantiates every hypothesis of its theorem on a literal frame:
the header shape is built from the concrete UTF-8 bytes, and the body-line
grammar is the literal's own `splitOn` result. -/

/-- C14 witness: a `MSG` frame without a reply subject decodes to its message
and exactly the bytes after it. -/
example :
    decode (FrameBytes "MSG a 1 1".toUTF8 (ByteArray.mk #[0x41] ++ crlf)
        (ByteArray.mk #[0x5A]))
      = .ok (some (.msg { subject := viewOfString "a", sid := viewOfString "1", replyTo := none,
                           payload := viewOfBytes (ByteArray.mk #[0x41]) },
                   ByteArray.mk #[0x5A])) := by
  have hheader : HeaderShape "MSG a 1 1".toUTF8 "MSG a 1 1" :=
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
  refine msg_frame_no_reply_decodes (n := 1) (line := "MSG a 1 1") (subject := "a")
    (sid := "1") (sizeField := "1") hheader ?_ (by rfl) (by rfl)
  refine ⟨?_, by decide, by decide, by decide, by decide, by decide⟩
  -- `String.splitOnAux` is `@[irreducible]`: apply its equation once per
  -- character and evaluate each concrete `Bool` guard with `decide`.
  unfold String.splitOn
  rw [ite_eq_right (by decide : ¬ (((" " : String) == "") = true))]
  rw [String.splitOnAux.eq_1]
  repeat' first
    | rw [ite_eq_left (by decide)]
    | rw [ite_eq_right (by decide)]
    | rw [String.splitOnAux.eq_1]
  rfl

/-- C14 witness: a `MSG` frame with a reply subject decodes to its message and
exactly the bytes after it. -/
example :
    decode (FrameBytes "MSG a 1 inbox 1".toUTF8 (ByteArray.mk #[0x41] ++ crlf)
        (ByteArray.mk #[0x5A]))
      = .ok (some (.msg { subject := viewOfString "a", sid := viewOfString "1", replyTo := some (viewOfString "inbox"),
                           payload := viewOfBytes (ByteArray.mk #[0x41]) },
                   ByteArray.mk #[0x5A])) := by
  have hheader : HeaderShape "MSG a 1 inbox 1".toUTF8 "MSG a 1 inbox 1" :=
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
  refine msg_frame_with_reply_decodes (n := 1) (line := "MSG a 1 inbox 1")
    (subject := "a") (sid := "1") (replyTo := "inbox") (sizeField := "1")
    hheader ?_ (by rfl) (by rfl)
  refine ⟨?_, by decide, by decide, by decide, by decide, by decide⟩
  unfold String.splitOn
  rw [ite_eq_right (by decide : ¬ (((" " : String) == "") = true))]
  rw [String.splitOnAux.eq_1]
  repeat' first
    | rw [ite_eq_left (by decide)]
    | rw [ite_eq_right (by decide)]
    | rw [String.splitOnAux.eq_1]
  rfl

/-- C14 witness: an `HMSG` frame without a reply subject decodes to its message,
with the header and payload cut at the declared sizes. -/
example :
    decode (FrameBytes "HMSG a 1 1 2".toUTF8 (ByteArray.mk #[0x48, 0x50] ++ crlf)
        (ByteArray.mk #[0x5A]))
      = .ok (some (.hmsg { subject := viewOfString "a", sid := viewOfString "1", replyTo := none,
                            header := viewOfBytes (ByteArray.mk #[0x48]),
                            payload := viewOfBytes (ByteArray.mk #[0x50]) },
                   ByteArray.mk #[0x5A])) := by
  have hheader : HeaderShape "HMSG a 1 1 2".toUTF8 "HMSG a 1 1 2" :=
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
  refine hmsg_frame_no_reply_decodes (line := "HMSG a 1 1 2") (subject := "a")
    (sid := "1") (headerField := "1") (totalField := "2")
    (headerSize := 1) (totalSize := 2) hheader ?_ (by rfl) (by rfl) (by decide) (by rfl)
  refine ⟨?_, by decide, by decide, by decide, by decide, by decide⟩
  unfold String.splitOn
  rw [ite_eq_right (by decide : ¬ (((" " : String) == "") = true))]
  rw [String.splitOnAux.eq_1]
  repeat' first
    | rw [ite_eq_left (by decide)]
    | rw [ite_eq_right (by decide)]
    | rw [String.splitOnAux.eq_1]
  rfl

/-- C14 witness: an `HMSG` frame with a reply subject decodes to its message,
with the header and payload cut at the declared sizes. -/
example :
    decode (FrameBytes "HMSG a 1 inbox 1 2".toUTF8 (ByteArray.mk #[0x48, 0x50] ++ crlf)
        (ByteArray.mk #[0x5A]))
      = .ok (some (.hmsg { subject := viewOfString "a", sid := viewOfString "1", replyTo := some (viewOfString "inbox"),
                            header := viewOfBytes (ByteArray.mk #[0x48]),
                            payload := viewOfBytes (ByteArray.mk #[0x50]) },
                   ByteArray.mk #[0x5A])) := by
  have hheader : HeaderShape "HMSG a 1 inbox 1 2".toUTF8 "HMSG a 1 inbox 1 2" :=
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
  refine hmsg_frame_with_reply_decodes (line := "HMSG a 1 inbox 1 2") (subject := "a")
    (sid := "1") (replyTo := "inbox") (headerField := "1") (totalField := "2")
    (headerSize := 1) (totalSize := 2) hheader ?_ (by rfl) (by rfl) (by decide) (by rfl)
  refine ⟨?_, by decide, by decide, by decide, by decide, by decide⟩
  unfold String.splitOn
  rw [ite_eq_right (by decide : ¬ (((" " : String) == "") = true))]
  rw [String.splitOnAux.eq_1]
  repeat' first
    | rw [ite_eq_left (by decide)]
    | rw [ite_eq_right (by decide)]
    | rw [String.splitOnAux.eq_1]
  rfl

/-- C14 witness: a `PING` frame decodes to a ping and exactly the bytes after
it. -/
example :
    decode ("PING".toUTF8 ++ crlf ++ ByteArray.mk #[0x5A])
      = .ok (some (.ping, ByteArray.mk #[0x5A])) :=
  ping_frame_decodes (line := "PING")
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩ rfl

/-- C14 witness: a `PONG` frame decodes to a pong and exactly the bytes after
it. -/
example :
    decode ("PONG".toUTF8 ++ crlf ++ ByteArray.mk #[0x5A])
      = .ok (some (.pong, ByteArray.mk #[0x5A])) :=
  pong_frame_decodes (line := "PONG")
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩ rfl

/-- C14 witness: a `+OK` frame decodes to an ok and exactly the bytes after
it. -/
example :
    decode ("+OK".toUTF8 ++ crlf ++ ByteArray.mk #[0x5A])
      = .ok (some (.ok, ByteArray.mk #[0x5A])) :=
  ok_frame_decodes (line := "+OK")
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩ rfl

/-- C14 witness: an `INFO` frame decodes to an info frame carrying the line's
text after the `INFO ` prefix. -/
example :
    decode ("INFO {}".toUTF8 ++ crlf ++ ByteArray.mk #[0x5A])
      = .ok (some (.info "{}", ByteArray.mk #[0x5A])) :=
  info_frame_decodes (line := "INFO {}")
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
    (by decide) (by decide) (by decide) (by decide) (by decide)

/-- C14 witness: an `-ERR` frame decodes to an error frame carrying the text
`errorText` takes from the quoted message. -/
example :
    decode ("-ERR 'Authorization Violation'".toUTF8 ++ crlf ++ ByteArray.mk #[0x5A])
      = .ok (some (.err (errorText "-ERR 'Authorization Violation'"),
                   ByteArray.mk #[0x5A])) :=
  err_frame_decodes (line := "-ERR 'Authorization Violation'")
    ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩
    (by decide) (by decide) (by decide) (by decide)

/-! ## Slice decoder helpers

These are the view-level lemmas the slice decoder and the receive path use: the
byte projection, the prefix and equality scans, and the fact that a view's
copied bytes have the view's size.  They build on `Nats.Wire`'s definitions and
make no comparison with the legacy byte decoder. -/

/-- A view's bytes have the view's size. -/
theorem toByteArray_size (s : View) : s.toByteArray.size = s.size := by
  unfold ByteSlice.toByteArray
  rw [ByteArray.size_extract]
  have h1 : s.start + s.size = s.stop := by
    rw [show s.size = s.stop - s.start from rfl]
    have := ByteSlice.start_le_stop s
    omega
  have h2 : s.stop ≤ s.byteArray.size := ByteSlice.stop_le_size_byteArray s
  rw [h1, Nat.min_eq_left h2]
  omega

/-- Reading a view's byte is reading the byte at the same index of its bytes. -/
theorem viewGet?_toByteArray (s : View) (i : Nat) :
    viewGet? s i = byte? s.toByteArray i := by
  unfold viewGet? byte? ByteSlice.toByteArray
  have h1 : s.start + s.size = s.stop := by
    rw [show s.size = s.stop - s.start from rfl]
    have := ByteSlice.start_le_stop s
    omega
  have h2 : s.stop ≤ s.byteArray.size := ByteSlice.stop_le_size_byteArray s
  by_cases h : i < s.size
  · have hstart : s.start + i < s.byteArray.size := by omega
    rw [dif_pos h]
    rw [show s[i] = s.byteArray[s.start + i]'hstart from rfl]
    have hsz : i < (s.byteArray.extract s.start (s.start + s.size)).size := by
      rw [ByteArray.size_extract, h1, Nat.min_eq_left h2]
      omega
    rw [dif_pos hsz, ByteArray.getElem_extract]
  · rw [dif_neg h]
    have hsz : ¬ i < (s.byteArray.extract s.start (s.start + s.size)).size := by
      rw [ByteArray.size_extract, h1, Nat.min_eq_left h2]
      omega
    rw [dif_neg hsz]

/-- The view prefix scan is the byte prefix scan over the view's bytes. -/
theorem viewPrefixFrom_eq_hasPrefixFrom (s : View) (target : Bytes) :
    ∀ (i n : Nat), viewPrefixFrom s target i n = hasPrefixFrom s.toByteArray target i n := by
  intro i n
  induction n generalizing i with
  | zero => rfl
  | succ n ih =>
    unfold viewPrefixFrom hasPrefixFrom
    rw [viewGet?_toByteArray, ih]

/-- A buffer begins with itself. -/
theorem hasPrefixFrom_self (buf : Bytes) : ∀ (i n : Nat), hasPrefixFrom buf buf i n = true := by
  intro i n
  induction n generalizing i with
  | zero => rfl
  | succ n ih =>
    unfold hasPrefixFrom
    rw [ih]
    simp

/-- The view prefix scan covers exactly the bytes of the string it is handed. -/
theorem viewPrefixString_eq (s : View) (pre : String) :
    viewPrefixString s pre =
      (if pre.toUTF8.size ≤ s.toByteArray.size then
        hasPrefixFrom s.toByteArray pre.toUTF8 0 pre.toUTF8.size
       else false) := by
  unfold viewPrefixString
  by_cases h : pre.toUTF8.size ≤ s.size
  · rw [if_pos h, if_pos (by rw [toByteArray_size]; exact h)]
    exact viewPrefixFrom_eq_hasPrefixFrom s pre.toUTF8 0 pre.toUTF8.size
  · rw [if_neg h, if_neg (by rw [toByteArray_size]; exact h)]

/-- A view whose bytes are a string's encoding equals that string. -/
theorem viewEqString_of_bytes (s : View) (t : String)
    (h : s.toByteArray = t.toUTF8) (hsize : s.size = t.toUTF8.size) :
    viewEqString s t = true := by
  have hp : viewPrefixString s t = true := by
    rw [viewPrefixString_eq]
    rw [if_pos (by rw [toByteArray_size, ← hsize]; exact Nat.le_refl _)]
    rw [h]
    exact hasPrefixFrom_self t.toUTF8 0 t.toUTF8.size
  unfold viewEqString
  rw [hsize]
  simp [hp]


/-! ## Concretely instantiated witness for strict consumption (C32) -/

/-- C32 witness: a `PING` frame followed by one stray byte decodes successfully,
and the remainder is strictly shorter than the buffer it was read from.  The
frame consumes six of the seven bytes, so the single `Z` left is smaller than
the buffer. -/
example : (ByteArray.mk #[0x5A] : Bytes).size < ("PING\r\nZ".toUTF8 : Bytes).size :=
  decode_success_strictly_consumes
    (buf := "PING\r\nZ".toUTF8) (rest := ByteArray.mk #[0x5A]) (frame := .ping)
    (ping_frame_decodes (headerBytes := "PING".toUTF8) (line := "PING")
      (rest := ByteArray.mk #[0x5A])
      ⟨toLine_of_fromUTF8 (by decide), noCr_of_hasByte_false (by decide)⟩ rfl)
/-! ## View scan helpers

These lift the legacy decoder's scan and slice facts to a view, so the slice
decoder's own branches can be compared with the legacy decoder's. -/

/-- A view's CRLF test is the byte buffer's CRLF test on the view's bytes. -/
theorem crlfAtView_eq_crlfAt (s : View) (i : Nat) :
    crlfAtView s i = crlfAt s.toByteArray i := by
  unfold crlfAtView crlfAt
  rw [viewGet?_toByteArray, viewGet?_toByteArray]

/-- The view line scan, run with enough fuel, finds the first CRLF. -/
theorem lineEndView?_go_eq_of_scan (s : View) :
    ∀ (start k fuel : Nat), crlfAtView s k = true →
      (∀ i, start ≤ i → i < k → crlfAtView s i = false) →
      start ≤ k → k - start < fuel →
      lineEndView?.go s start fuel = some k := by
  intro start k fuel
  induction fuel generalizing start with
  | zero =>
    intro _ _ _ hlt
    omega
  | succ fuel ih =>
    intro hk hno hstart hlt
    rw [lineEndView?.go]
    have hsize : k + 1 < s.size := crlfAtView_lt s k hk
    rw [ite_eq_left (by omega)]
    by_cases hsk : start = k
    · subst hsk
      rw [ite_eq_left hk]
    · rw [ite_eq_right (by rw [hno start (by omega) (by omega)]; simp)]
      exact ih (start + 1) hk
        (fun i hi hik => hno i (by omega) hik) (by omega) (by omega)

/-- A view whose bytes hold a header line and its terminator ends its line at the
header line's length. -/
theorem lineEndView?_eq_of_scan {s : View} {start k : Nat}
    (hk : crlfAtView s k = true)
    (hno : ∀ i, start ≤ i → i < k → crlfAtView s i = false)
    (hstart : start ≤ k) : lineEndView? s start = some k := by
  unfold lineEndView?
  exact lineEndView?_go_eq_of_scan s start k s.size hk hno hstart (by
    have := crlfAtView_lt s k hk
    omega)

/-- A header line and its terminator are where the view scan ends. -/
theorem lineEndView?_header {hb : Bytes} {line : String} (h : HeaderShape hb line)
    (tail : Bytes) (s : View) (hs : s.toByteArray = hb ++ crlf ++ tail) :
    lineEndView? s = some hb.size := by
  apply lineEndView?_eq_of_scan
  · rw [crlfAtView_eq_crlfAt, hs, crlfAt_crlf_head]
  · intro i _ hi
    rw [crlfAtView_eq_crlfAt, hs]
    exact crlfAt_header_false h tail hi
  · omega

/-! ## Frame size facts -/

/-- A frame's header line and its terminator fit in the view holding it. -/
theorem frame_header_le {s : View} {headerBytes tail : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ tail) : headerBytes.size + 2 ≤ s.size := by
  have hsz : s.size = (headerBytes ++ crlf ++ tail).size := by
    rw [← toByteArray_size s, hs]
  rw [hsz]
  simp [ByteArray.size_append, crlf_size_eq]

/-- A view holding a frame has at least the frame's line terminator. -/
theorem frame_size_pos {s : View} {headerBytes tail : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ tail) : 0 < s.size := by
  have := frame_header_le hs
  omega

/-- The suffix view after a frame's header line is strictly smaller. -/
theorem frame_rest_lt {s : View} {headerBytes tail : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ tail) :
    (viewRange s (headerBytes.size + 2) s.size).size < s.size := by
  rw [viewRange_size, Nat.min_self]
  have hpos := frame_size_pos hs
  have hmin : min (headerBytes.size + 2) s.size ≤ s.size := Nat.min_le_right _ _
  omega

/-! ## View range flattening

Each remainder the slice decoder hands back is a nested range of the view it was
given.  These lemmas flatten that range to exactly the legacy decoder's
`ByteArray` suffix, which is the consumed-prefix result the refinement states. -/

/-- An in-bounds range view's bytes are the view's own bytes, cut. -/
theorem viewRange_toByteArray_extract (s : View) (a b : Nat)
    (hab : a ≤ b) (hb : b ≤ s.size) :
    (viewRange s a b).toByteArray = s.toByteArray.extract a b := by
  rw [viewRange_toByteArray s a b hab hb]
  unfold ByteSlice.toByteArray
  rw [ByteArray.extract_extract, Nat.min_eq_left (by omega)]

/-- The bytes after a header line's terminator are the frame's body and suffix,
unchanged. -/
theorem viewRange_after_header_toByteArray {s : View} {hb tail : Bytes}
    (hs : s.toByteArray = hb ++ crlf ++ tail) :
    (viewRange s (hb.size + 2) s.size).toByteArray = tail := by
  have hsize : s.size = (hb ++ crlf ++ tail).size := by rw [← toByteArray_size s, hs]
  have hb_le : hb.size + 2 ≤ s.size := frame_header_le hs
  rw [viewRange_toByteArray_extract s (hb.size + 2) s.size hb_le (by omega), hs,
    hsize]
  exact extract_after_header hb tail

/-- A range view of an exact body and terminator gives that body. -/
theorem viewRange_body_prefix {s : View} {body restBytes : Bytes}
    (hs : s.toByteArray = body ++ crlf ++ restBytes) :
    (viewRange s 0 body.size).toByteArray = body := by
  have hsize : s.size = (body ++ crlf ++ restBytes).size := by rw [← toByteArray_size s, hs]
  have hb_le : body.size ≤ s.size := by
    rw [hsize]
    simp only [ByteArray.size_append]
    omega
  rw [viewRange_toByteArray_extract s 0 body.size (by omega) hb_le, hs]
  exact extract_payload_prefix body restBytes

/-- A range view after an exact body and its terminator gives the suffix. -/
theorem viewRange_body_suffix {s : View} {body restBytes : Bytes}
    (hs : s.toByteArray = body ++ crlf ++ restBytes) :
    (viewRange s (body.size + 2) s.size).toByteArray = restBytes :=
  viewRange_after_header_toByteArray hs

/-! ## Message ownership

A completed message's fields are moved onto the copy of its whole frame, so the
message owns its bytes.  These lemmas say what that move preserves: the field
keeps the range it had inside the frame, and its bytes are unchanged.
-/

/-- A range view lies inside the view it came from, on the same array. -/
theorem viewRange_bounds (s : View) (a b : Nat) :
    s.start ≤ (viewRange s a b).start ∧ (viewRange s a b).stop ≤ s.stop ∧
      (viewRange s a b).byteArray = s.byteArray := by
  have hstart : (viewRange s a b).start = s.start + min (min a s.size) (min b s.size) :=
    viewRange_start s a b
  have hstop : (viewRange s a b).stop = s.start + min b s.size := viewRange_stop s a b
  have hsize : s.start + s.size = s.stop := by
    rw [show s.size = s.stop - s.start from rfl]
    have := ByteSlice.start_le_stop s
    omega
  exact ⟨by omega, by omega, viewRange_byteArray s a b⟩

/-- Every field view of a header line lies inside it, on its array. -/
theorem viewFields_bounds {s v : View} (hv : v ∈ viewFields s) :
    s.start ≤ v.start ∧ v.stop ≤ s.stop ∧ v.byteArray = s.byteArray := by
  unfold viewFields at hv
  obtain ⟨span, -, rfl⟩ := List.mem_map.mp hv
  exact viewRange_bounds s span.1 span.2

/-- Moving a field inside the frame onto the frame's own copy keeps its bytes.

The field must be a view of the read's array and its range must lie inside the
frame the copy holds; then the move changes only the backing array. -/
theorem rebase_toByteArray {s v : View} {frameSize : Nat}
    (hframe : frameSize ≤ s.size)
    (hstart : s.start ≤ v.start)
    (hstop : v.stop ≤ s.start + frameSize)
    (harr : v.byteArray = s.byteArray) :
    (rebase (ownFrame s frameSize) s v).toByteArray = v.toByteArray := by
  have howner : ownFrame s frameSize = s.toByteArray.extract 0 frameSize := by
    unfold ownFrame
    rw [viewRange_toByteArray_extract s 0 frameSize (by omega) hframe]
  have hownerSize : (ownFrame s frameSize).size = frameSize := by
    rw [howner, ByteArray.size_extract, toByteArray_size]
    omega
  have hstopLe : v.stop - s.start ≤ frameSize := by omega
  have hvle : v.start ≤ v.stop := ByteSlice.start_le_stop v
  have hle : v.stop - s.start ≤ (viewOfBytes (ownFrame s frameSize)).size := by
    simp only [viewOfBytes]
    rw [size_toByteSlice_whole, hownerSize]
    exact hstopLe
  unfold rebase
  simp only [viewOfBytes]
  rw [viewRange_toByteArray_extract (ownFrame s frameSize).toByteSlice
    (v.start - s.start) (v.stop - s.start) (by omega) hle]
  rw [toByteArray_toByteSlice, howner, ByteArray.extract_extract]
  simp only [Nat.zero_add]
  rw [Nat.min_eq_left hstopLe]
  rw [show s.toByteArray = s.byteArray.extract s.start (s.start + s.size) from rfl,
    ByteArray.extract_extract]
  rw [Nat.add_sub_of_le hstart]
  rw [Nat.add_sub_of_le (by omega : s.start ≤ v.stop)]
  rw [Nat.min_eq_left (by
    have hsize : s.start + s.size = s.stop := by
      rw [show s.size = s.stop - s.start from rfl]
      have := ByteSlice.start_le_stop s
      omega
    omega)]
  unfold ByteSlice.toByteArray
  rw [harr]
  rw [show v.start + v.size = v.stop from by
    rw [show v.size = v.stop - v.start from rfl]
    omega]

/-! ## Decimal field bridge -/

/-- Reading decimal digits from a view is reading them from its bytes. -/
theorem decimalViewFrom_eq_decimalFrom (s : View) :
    ∀ (acc i n : Nat), decimalViewFrom s acc i n = decimalFrom s.toByteArray acc i n := by
  intro acc i n
  induction n generalizing i acc with
  | zero => rfl
  | succ n ih =>
    unfold decimalViewFrom decimalFrom
    rw [viewGet?_toByteArray]
    split
    · rfl
    · split
      · rw [ih]
      · rfl

/-- `decimalView?` agrees with `decimalNat?` when the view holds the text. -/
theorem decimalView?_eq_decimalNat? (s : View) (text : String)
    (h : s.toByteArray = text.toUTF8) : decimalView? s = decimalNat? text := by
  have hs0 : s.size = text.toUTF8.size := by rw [← toByteArray_size s, h]
  unfold decimalView? decimalNat?
  dsimp only
  rw [hs0]
  by_cases hz : text.toUTF8.size = 0
  · rw [ite_eq_left hz, ite_eq_left hz]
  · rw [ite_eq_right hz, ite_eq_right hz]
    rw [← hs0, ← h]
    exact decimalViewFrom_eq_decimalFrom s 0 0 s.size

/-- A decimal length field read as a view is the same number the legacy field
string spells. -/
theorem parseNatView_of_bytes (v : View) (field : String)
    (h : v.toByteArray = field.toUTF8) {n : Nat} (hparse : parseNat field = .ok n) :
    parseNatView v = .ok n := by
  unfold parseNat at hparse
  cases hdec : decimalNat? field with
  | none => rw [hdec] at hparse; simp at hparse
  | some m =>
    rw [hdec] at hparse
    simp only [Except.ok.injEq] at hparse
    subst hparse
    unfold parseNatView
    rw [decimalView?_eq_decimalNat? v field h, hdec]

/-! ## String and view branch conditions -/

/-- The bytes a header view covers are the legacy header line's text. -/
theorem headerViewBytes {s : View} {headerBytes : Bytes} {line : String} {tail : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ tail) (hbytes : line.toUTF8 = headerBytes) :
    (viewRange s 0 headerBytes.size).toByteArray = line.toUTF8 := by
  rw [viewRange_toByteArray_extract s 0 headerBytes.size (by omega)
      (by have := frame_header_le hs; omega),
    hs, ByteArray.append_assoc, extract_prefix, ← hbytes]

/-- A view whose bytes are a string's encoding equals that string. -/
theorem viewEqString_eq (s : View) (t : String) (h : s.toByteArray = t.toUTF8) :
    viewEqString s t = true :=
  viewEqString_of_bytes s t h (by rw [← toByteArray_size s, h])

/-- A view whose bytes are a string's encoding is not equal to a string of a
different byte length. -/
theorem viewEqString_eq_false (s : View) (t u : String)
    (h : s.toByteArray = u.toUTF8) (hne : u.toUTF8.size ≠ t.toUTF8.size) :
    viewEqString s t = false := by
  have hs0 : s.size = u.toUTF8.size := by rw [← toByteArray_size s, h]
  unfold viewEqString
  dsimp only
  rw [hs0]
  have hdec : decide (u.toUTF8.size = t.toUTF8.size) = false := by
    rw [decide_eq_false_iff_not]
    exact hne
  rw [hdec]
  rfl

/-- The equality test a view runs is the byte test on its bytes. -/
theorem viewEqString_eq_bytes (s : View) (t : String) :
    viewEqString s t =
      (decide (s.toByteArray.size = t.toUTF8.size) &&
        hasPrefixFrom s.toByteArray t.toUTF8 0 t.toUTF8.size) := by
  unfold viewEqString
  dsimp only
  rw [← toByteArray_size s, viewPrefixString_eq]
  by_cases hsz : s.toByteArray.size = t.toUTF8.size
  · rw [ite_eq_left (by omega)]
  · have hdec : decide (s.toByteArray.size = t.toUTF8.size) = false := by
      rw [decide_eq_false_iff_not]
      exact hsz
    rw [hdec]
    by_cases hle : t.toUTF8.size ≤ s.toByteArray.size
    · rw [ite_eq_left hle]
    · rw [ite_eq_right hle]
      rfl

/-- A view whose bytes are a string's encoding is not equal to another string of
the same byte length whose bytes differ at the prefix test. -/
theorem viewEqString_false_of_bytes (s : View) (t u : String)
    (h : s.toByteArray = u.toUTF8) (hsz : u.toUTF8.size = t.toUTF8.size)
    (hpre : hasPrefixFrom u.toUTF8 t.toUTF8 0 t.toUTF8.size = false) :
    viewEqString s t = false := by
  have hpre' : hasPrefixFrom u.toByteArray t.toByteArray 0 t.utf8ByteSize = false := by
    simpa using hpre
  rw [viewEqString_eq_bytes, h, hsz]
  simp [hpre']

/-- A prefix scan whose first compared byte differs is false. -/
theorem hasPrefixFrom_false_of_byte? {a b : Bytes} {i n : Nat} (hn : 0 < n)
    (h : byte? a i ≠ byte? b i) : hasPrefixFrom a b i n = false := by
  cases n with
  | zero => omega
  | succ n =>
    unfold hasPrefixFrom
    have hb : (byte? a i == byte? b i) = false := by
      rw [beq_eq_false_iff_ne]
      exact h
    rw [hb]
    rfl

/-- A true prefix scan compares its first byte. -/
theorem hasPrefixFrom_head {a b : Bytes} {n : Nat} (hn : 0 < n)
    (h : hasPrefixFrom a b 0 n = true) : byte? a 0 = byte? b 0 := by
  cases n with
  | zero => omega
  | succ n =>
    unfold hasPrefixFrom at h
    have h1 : (byte? a 0 == byte? b 0) = true := ((Bool.and_eq_true _ _).mp h).1
    exact beq_iff_eq.mp h1

/-- A legacy prefix test compares the first byte of the text. -/
theorem hasPrefix_head {u pre : String} (h : hasPrefix u pre = true)
    (hpos : 0 < pre.toUTF8.size) : byte? u.toUTF8 0 = byte? pre.toUTF8 0 := by
  unfold hasPrefix at h
  by_cases hle : pre.toUTF8.size ≤ u.toUTF8.size
  · rw [ite_eq_left hle] at h
    exact hasPrefixFrom_head hpos h
  · rw [ite_eq_right hle] at h
    simp at h

/-- A view whose bytes are a string's encoding is not equal to a string whose
first byte differs from the encoding's. -/
theorem viewEqString_false_of_head {s : View} {t u : String}
    (h : s.toByteArray = u.toUTF8) (hpos : 0 < t.toUTF8.size)
    (hne : byte? u.toUTF8 0 ≠ byte? t.toUTF8 0) : viewEqString s t = false := by
  by_cases hsz : u.toUTF8.size = t.toUTF8.size
  · exact viewEqString_false_of_bytes s t u h hsz
      (hasPrefixFrom_false_of_byte? hpos hne)
  · exact viewEqString_eq_false s t u h hsz

/-- A view's prefix test agrees with the legacy string prefix test on the same
bytes. -/
theorem viewPrefixString_eq_of_hasPrefix {s : View} {u : String}
    (h : s.toByteArray = u.toUTF8) {pre : String} (hp : hasPrefix u pre = true) :
    viewPrefixString s pre = true := by
  unfold hasPrefix at hp
  rw [viewPrefixString_eq]
  by_cases hle : pre.toUTF8.size ≤ u.toUTF8.size
  · rw [ite_eq_left hle] at hp
    rw [ite_eq_left (by rw [h]; exact hle), h]
    exact hp
  · rw [ite_eq_right hle] at hp
    simp at hp

/-- A view's prefix test is false when its first byte differs from the
prefix's. -/
theorem viewPrefixString_false_of_head {s : View} {u pre : String}
    (h : s.toByteArray = u.toUTF8) (hpos : 0 < pre.toUTF8.size)
    (hne : byte? u.toUTF8 0 ≠ byte? pre.toUTF8 0) : viewPrefixString s pre = false := by
  rw [viewPrefixString_eq]
  by_cases hle : pre.toUTF8.size ≤ s.toByteArray.size
  · rw [ite_eq_left hle, h]
    exact hasPrefixFrom_false_of_byte? hpos hne
  · rw [ite_eq_right hle]

/-- The text of a view whose bytes are the legacy header line's bytes. -/
theorem viewText?_of_header {s : View} {hb : Bytes} {line : String}
    (hs : s.toByteArray = hb) (h : toLine hb = .ok line) : viewText? s = some line := by
  unfold viewText? toLine at *
  rw [hs]
  split at h
  · rename_i text heq
    simp only [Except.ok.injEq] at h
    rw [← h]
    exact heq
  · simp at h

/-! ## Span correspondence -/

/-- The view's fields, as byte arrays, are the legacy split's fields.

This is the explicit cross-decoder correspondence for a message header line: the
spans `viewFields` finds at its spaces cover exactly the bytes of the strings
`String.splitOn` returns.  It is a premise of the refinement theorems because
Lean's core library proves nothing about `String.splitOn` or the `toUTF8`
round trip, exactly as `HeaderShape` and `BodyLine` state the legacy grammar
instead of deriving it. -/
def SpansMatch (s : View) (parts : List String) : Prop :=
  (viewFields s).map (fun v => v.toByteArray) = parts.map String.toUTF8

/-- A four-field span match exposes its four views and their bytes. -/
theorem spansMatch_four {s : View} {a b c d : String}
    (h : SpansMatch s [a, b, c, d]) :
    ∃ v₁ v₂ v₃ v₄, viewFields s = [v₁, v₂, v₃, v₄] ∧
      v₁.toByteArray = a.toUTF8 ∧ v₂.toByteArray = b.toUTF8 ∧
      v₃.toByteArray = c.toUTF8 ∧ v₄.toByteArray = d.toUTF8 := by
  unfold SpansMatch at h
  have hlen : (viewFields s).length = 4 := by
    have := congrArg List.length h
    simpa using this
  match hfw : viewFields s with
  | [] => simp [hfw] at hlen
  | [v₁] => simp [hfw] at hlen
  | [v₁, v₂] => simp [hfw] at hlen
  | [v₁, v₂, v₃] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄] =>
    rw [hfw] at h
    simp only [List.map_cons, List.map_nil, List.cons.injEq, and_true] at h
    exact ⟨v₁, v₂, v₃, v₄, rfl, h.1, h.2.1, h.2.2.1, h.2.2.2⟩
  | v₁ :: v₂ :: v₃ :: v₄ :: v₅ :: rest => simp [hfw] at hlen

/-- A five-field span match exposes its five views and their bytes. -/
theorem spansMatch_five {s : View} {a b c d e : String}
    (h : SpansMatch s [a, b, c, d, e]) :
    ∃ v₁ v₂ v₃ v₄ v₅, viewFields s = [v₁, v₂, v₃, v₄, v₅] ∧
      v₁.toByteArray = a.toUTF8 ∧ v₂.toByteArray = b.toUTF8 ∧
      v₃.toByteArray = c.toUTF8 ∧ v₄.toByteArray = d.toUTF8 ∧
      v₅.toByteArray = e.toUTF8 := by
  unfold SpansMatch at h
  have hlen : (viewFields s).length = 5 := by
    have := congrArg List.length h
    simpa using this
  match hfw : viewFields s with
  | [] => simp [hfw] at hlen
  | [v₁] => simp [hfw] at hlen
  | [v₁, v₂] => simp [hfw] at hlen
  | [v₁, v₂, v₃] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄, v₅] =>
    rw [hfw] at h
    simp only [List.map_cons, List.map_nil, List.cons.injEq, and_true] at h
    exact ⟨v₁, v₂, v₃, v₄, v₅, rfl, h.1, h.2.1, h.2.2.1, h.2.2.2.1, h.2.2.2.2⟩
  | v₁ :: v₂ :: v₃ :: v₄ :: v₅ :: v₆ :: rest => simp [hfw] at hlen

/-- A six-field span match exposes its six views and their bytes. -/
theorem spansMatch_six {s : View} {a b c d e f : String}
    (h : SpansMatch s [a, b, c, d, e, f]) :
    ∃ v₁ v₂ v₃ v₄ v₅ v₆, viewFields s = [v₁, v₂, v₃, v₄, v₅, v₆] ∧
      v₁.toByteArray = a.toUTF8 ∧ v₂.toByteArray = b.toUTF8 ∧
      v₃.toByteArray = c.toUTF8 ∧ v₄.toByteArray = d.toUTF8 ∧
      v₅.toByteArray = e.toUTF8 ∧ v₆.toByteArray = f.toUTF8 := by
  unfold SpansMatch at h
  have hlen : (viewFields s).length = 6 := by
    have := congrArg List.length h
    simpa using this
  match hfw : viewFields s with
  | [] => simp [hfw] at hlen
  | [v₁] => simp [hfw] at hlen
  | [v₁, v₂] => simp [hfw] at hlen
  | [v₁, v₂, v₃] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄, v₅] => simp [hfw] at hlen
  | [v₁, v₂, v₃, v₄, v₅, v₆] =>
    rw [hfw] at h
    simp only [List.map_cons, List.map_nil, List.cons.injEq, and_true] at h
    exact ⟨v₁, v₂, v₃, v₄, v₅, v₆, rfl, h.1, h.2.1, h.2.2.1, h.2.2.2.1,
      h.2.2.2.2.1, h.2.2.2.2.2⟩
  | v₁ :: v₂ :: v₃ :: v₄ :: v₅ :: v₆ :: v₇ :: rest => simp [hfw] at hlen

/-! ## Cross-decoder refinements for the five control shapes -/

/-- A `PING` frame decodes from a view to a ping and exactly the legacy suffix. -/
theorem decodeSlice_ping_refines {s : View} {headerBytes : Bytes} {line : String}
    {restBytes : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
    (hheader : HeaderShape headerBytes line)
    (hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (hline : line = "PING") :
    ∃ (r : View) (hlt : r.size < s.size),
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.ping, ⟨r, hlt⟩)) := by
  rw [hline] at hbytes
  have hview : (viewRange s 0 headerBytes.size).toByteArray = "PING".toUTF8 :=
    headerViewBytes hs hbytes
  refine ⟨viewRange s (headerBytes.size + 2) s.size, frame_rest_lt hs,
    viewRange_body_suffix hs, ?_⟩
  unfold decodeSlice
  split
  · rename_i hnone
    rw [lineEndView?_header hheader restBytes s hs] at hnone
    cases hnone
  · rename_i e heol
    rw [lineEndView?_header hheader restBytes s hs] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    have hping : viewEqString (viewRange s 0 headerBytes.size) "PING" = true :=
      viewEqString_eq _ _ hview
    rw [ite_eq_left hping]
    simp
    rfl

/-- A `PONG` frame decodes from a view to a pong and exactly the legacy suffix. -/
theorem decodeSlice_pong_refines {s : View} {headerBytes : Bytes} {line : String}
    {restBytes : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
    (hheader : HeaderShape headerBytes line)
    (hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (hline : line = "PONG") :
    ∃ (r : View) (hlt : r.size < s.size),
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.pong, ⟨r, hlt⟩)) := by
  rw [hline] at hbytes
  have hview : (viewRange s 0 headerBytes.size).toByteArray = "PONG".toUTF8 :=
    headerViewBytes hs hbytes
  refine ⟨viewRange s (headerBytes.size + 2) s.size, frame_rest_lt hs,
    viewRange_body_suffix hs, ?_⟩
  unfold decodeSlice
  split
  · rename_i hnone
    rw [lineEndView?_header hheader restBytes s hs] at hnone
    cases hnone
  · rename_i e heol
    rw [lineEndView?_header hheader restBytes s hs] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    have hping : viewEqString (viewRange s 0 headerBytes.size) "PING" = false :=
      viewEqString_false_of_bytes _ _ _ hview (by decide) (by decide)
    have hpong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = true :=
      viewEqString_eq _ _ hview
    simp only [hping, hpong, Bool.false_eq_true, ite_false, ite_true]
    rfl

/-- A `+OK` frame decodes from a view to an ok and exactly the legacy suffix. -/
theorem decodeSlice_ok_refines {s : View} {headerBytes : Bytes} {line : String}
    {restBytes : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
    (hheader : HeaderShape headerBytes line)
    (hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (hline : line = "+OK") :
    ∃ (r : View) (hlt : r.size < s.size),
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.ok, ⟨r, hlt⟩)) := by
  rw [hline] at hbytes
  have hview : (viewRange s 0 headerBytes.size).toByteArray = "+OK".toUTF8 :=
    headerViewBytes hs hbytes
  refine ⟨viewRange s (headerBytes.size + 2) s.size, frame_rest_lt hs,
    viewRange_body_suffix hs, ?_⟩
  unfold decodeSlice
  split
  · rename_i hnone
    rw [lineEndView?_header hheader restBytes s hs] at hnone
    cases hnone
  · rename_i e heol
    rw [lineEndView?_header hheader restBytes s hs] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    have hping : viewEqString (viewRange s 0 headerBytes.size) "PING" = false :=
      viewEqString_eq_false _ _ _ hview (by decide)
    have hpong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false :=
      viewEqString_eq_false _ _ _ hview (by decide)
    have hok : viewEqString (viewRange s 0 headerBytes.size) "+OK" = true :=
      viewEqString_eq _ _ hview
    simp only [hping, hpong, hok, Bool.false_eq_true, ite_false, ite_true]
    rfl

/-- An `-ERR` frame decodes from a view to an error frame carrying the legacy
text and exactly the legacy suffix. -/
theorem decodeSlice_err_refines {s : View} {headerBytes : Bytes} {line : String}
    {restBytes : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
    (hheader : HeaderShape headerBytes line)
    (hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (herr : hasPrefix line "-ERR" = true)
    (_hnotPing : line ≠ "PING") (_hnotPong : line ≠ "PONG") (_hnotOk : line ≠ "+OK") :
    ∃ (r : View) (hlt : r.size < s.size),
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.err (errorText line), ⟨r, hlt⟩)) := by
  have hview : (viewRange s 0 headerBytes.size).toByteArray = line.toUTF8 :=
    headerViewBytes hs hbytes
  refine ⟨viewRange s (headerBytes.size + 2) s.size, frame_rest_lt hs,
    viewRange_body_suffix hs, ?_⟩
  unfold decodeSlice
  split
  · rename_i hnone
    rw [lineEndView?_header hheader restBytes s hs] at hnone
    cases hnone
  · rename_i e heol
    rw [lineEndView?_header hheader restBytes s hs] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    have hhead : byte? line.toUTF8 0 = byte? "-ERR".toUTF8 0 :=
      hasPrefix_head herr (by decide)
    have hping : viewEqString (viewRange s 0 headerBytes.size) "PING" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have hpong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have hok : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have herrView : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = true :=
      viewPrefixString_eq_of_hasPrefix hview herr
    have htext : viewText? (viewRange s 0 headerBytes.size) = some line :=
      viewText?_of_header (by rw [hview, hbytes]) hheader.toLine_eq
    simp only [hping, hpong, hok, Bool.false_eq_true, ite_false, herrView, ite_true,
      htext]
    rfl

/-- An `INFO` frame decodes from a view to an info frame carrying the legacy text
and exactly the legacy suffix. -/
theorem decodeSlice_info_refines {s : View} {headerBytes : Bytes} {line : String}
    {restBytes : Bytes}
    (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
    (hheader : HeaderShape headerBytes line)
    (hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (hinfo : hasPrefix line "INFO " = true)
    (_hnotPing : line ≠ "PING") (_hnotPong : line ≠ "PONG") (_hnotOk : line ≠ "+OK")
    (_hnotErr : ¬ (hasPrefix line "-ERR" = true)) :
    ∃ (r : View) (hlt : r.size < s.size),
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.info ((line.drop "INFO ".length).toString), ⟨r, hlt⟩)) := by
  have hview : (viewRange s 0 headerBytes.size).toByteArray = line.toUTF8 :=
    headerViewBytes hs hbytes
  refine ⟨viewRange s (headerBytes.size + 2) s.size, frame_rest_lt hs,
    viewRange_body_suffix hs, ?_⟩
  unfold decodeSlice
  split
  · rename_i hnone
    rw [lineEndView?_header hheader restBytes s hs] at hnone
    cases hnone
  · rename_i e heol
    rw [lineEndView?_header hheader restBytes s hs] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    have hhead : byte? line.toUTF8 0 = byte? "INFO ".toUTF8 0 :=
      hasPrefix_head hinfo (by decide)
    have hping : viewEqString (viewRange s 0 headerBytes.size) "PING" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have hpong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have hok : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false := by
      apply viewEqString_false_of_head hview (by decide)
      rw [hhead]; decide
    have herr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false := by
      apply viewPrefixString_false_of_head hview (by decide)
      rw [hhead]; decide
    have hinfoView : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = true :=
      viewPrefixString_eq_of_hasPrefix hview hinfo
    have htext : viewText? (viewRange s 0 headerBytes.size) = some line :=
      viewText?_of_header (by rw [hview, hbytes]) hheader.toLine_eq
    simp only [hping, hpong, hok, Bool.false_eq_true, ite_false, herr, hinfoView,
      ite_true, htext]
    rfl

/-! ## Cross-decoder refinements for the four message shapes -/

/-- A `MSG` frame without a reply subject decodes from a view to that message and
exactly the legacy suffix. -/
theorem decodeSlice_msg_no_reply_refines {s : View} {headerBytes : Bytes}
    {line subject sid sizeField : String} {payload restBytes : Bytes} {n : Nat}
    (hs : s.toByteArray = FrameBytes headerBytes (payload ++ crlf) restBytes)
    (hheader : HeaderShape headerBytes line)
    (_hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (_hline : BodyLine line ["MSG", subject, sid, sizeField])
    (hspans : SpansMatch (viewRange s 0 headerBytes.size)
      ["MSG", subject, sid, sizeField])
    (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
    (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
    (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
    (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
    (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
    (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
    ∃ (subjectV sidV payloadV r : View) (hlt : r.size < s.size),
      subjectV.toByteArray = subject.toUTF8 ∧
      sidV.toByteArray = sid.toUTF8 ∧
      payloadV.toByteArray = payload ∧
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.msg (Msg.mk subjectV sidV none payloadV),
        ⟨r, hlt⟩)) := by
  obtain ⟨v₁, v₂, v₃, v₄, hfields, hb₁, hb₂, hb₃, hb₄⟩ := spansMatch_four hspans
  have hop : viewEqString v₁ "MSG" = true := viewEqString_eq v₁ "MSG" hb₁
  have hsize : parseNatView v₄ = .ok n := parseNatView_of_bytes v₄ sizeField hb₄ hparse
  have hrestR : (viewRange s (headerBytes.size + 2) s.size).toByteArray
      = (payload ++ crlf) ++ restBytes := viewRange_after_header_toByteArray hs
  have hrestSize : (viewRange s (headerBytes.size + 2) s.size).size
      = (payload ++ crlf ++ restBytes).size := by
    rw [← toByteArray_size (viewRange s (headerBytes.size + 2) s.size), hrestR]
  have hbodyBound : n + 2 ≤ (viewRange s (headerBytes.size + 2) s.size).size := by
    rw [hrestSize, ← hn]
    simp [ByteArray.size_append, crlf_size_eq]
  have hcrlf : crlfAtView (viewRange s (headerBytes.size + 2) s.size) n = true := by
    rw [crlfAtView_eq_crlfAt, hrestR, ← hn]
    exact crlfAt_tail payload restBytes
  have hframeSize : headerBytes.size + 2 + n + 2 ≤ s.size := by
    have hsz : s.size = (FrameBytes headerBytes (payload ++ crlf) restBytes).size := by
      rw [← toByteArray_size s, hs]
    rw [hsz]
    unfold FrameBytes
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  obtain ⟨hlineStart, hlineStop⟩ :
      (viewRange s 0 headerBytes.size).start = s.start ∧
        (viewRange s 0 headerBytes.size).stop = s.start + headerBytes.size :=
    ⟨viewRange_start_of_le s 0 headerBytes.size (by omega) (by omega),
      viewRange_stop_of_le s 0 headerBytes.size (by omega) (by omega)⟩
  obtain ⟨hstartSubj, hstopSubj, harrSubj⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₂)
      (by rw [hfields]; simp)
  obtain ⟨hstartSid, hstopSid, harrSid⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₃)
      (by rw [hfields]; simp)
  rw [hlineStart] at hstartSubj
  rw [hlineStop] at hstopSubj
  rw [viewRange_byteArray] at harrSubj
  rw [hlineStart] at hstartSid
  rw [hlineStop] at hstopSid
  rw [viewRange_byteArray] at harrSid
  refine ⟨rebase (ownFrame s (headerBytes.size + 2 + n + 2)) s v₂,
    rebase (ownFrame s (headerBytes.size + 2 + n + 2)) s v₃,
    rebase (ownFrame s (headerBytes.size + 2 + n + 2))
      s (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n),
    viewRange (viewRange s (headerBytes.size + 2) s.size) (n + 2)
      (viewRange s (headerBytes.size + 2) s.size).size, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · have hle := viewRange_full_size_le (viewRange s (headerBytes.size + 2) s.size) (n + 2)
    have hlt := frame_rest_lt hs
    omega
  · rw [rebase_toByteArray hframeSize hstartSubj (by omega) harrSubj]
    exact hb₂
  · rw [rebase_toByteArray hframeSize hstartSid (by omega) harrSid]
    exact hb₃
  · have hpayStart :
        s.start ≤ (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).start := by
      rw [viewRange_start_of_le _ 0 n (by omega) (by omega),
        viewRange_start_of_le s (headerBytes.size + 2) s.size (by omega) (by omega)]
      omega
    have hpayStop :
        (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).stop
          ≤ s.start + (headerBytes.size + 2 + n + 2) := by
      rw [viewRange_stop_of_le _ 0 n (by omega) (by omega),
        viewRange_start_of_le s (headerBytes.size + 2) s.size (by omega) (by omega)]
      omega
    have hpayArr :
        (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).byteArray
          = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hpayStart hpayStop hpayArr]
    rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) 0 n
        (by omega) (by omega), hrestR, ← hn]
    exact extract_payload_prefix payload restBytes
  · rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) (n + 2)
        _ (by omega) (by omega), hrestR, hrestSize, ← hn]
    exact extract_after_header payload restBytes
  · unfold decodeSlice
    split
    · rename_i hnone
      rw [lineEndView?_header hheader ((payload ++ crlf) ++ restBytes) s hs] at hnone
      cases hnone
    · rename_i e heol
      rw [lineEndView?_header hheader ((payload ++ crlf) ++ restBytes) s hs] at heol
      injection heol with heq
      subst heq
      simp only [hvalid, Bool.not_true, Bool.false_eq_true, ite_false,
        hnotPing, hnotPong, hnotOk, hnotErr, hnotInfo]
      rw [hfields]
      simp only [hop, Bool.not_false, Bool.false_eq_true, ite_false, ite_true]
      rw [hsize]
      rw [except_bind_ok]
      rw [takeBodyView_eq_some hbodyBound hcrlf]
      simp
      rfl

/-- A `MSG` frame with a reply subject decodes from a view to that message and
exactly the legacy suffix. -/
theorem decodeSlice_msg_with_reply_refines {s : View} {headerBytes : Bytes}
    {line subject sid replyTo sizeField : String} {payload restBytes : Bytes} {n : Nat}
    (hs : s.toByteArray = FrameBytes headerBytes (payload ++ crlf) restBytes)
    (hheader : HeaderShape headerBytes line)
    (_hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (_hline : BodyLine line ["MSG", subject, sid, replyTo, sizeField])
    (hspans : SpansMatch (viewRange s 0 headerBytes.size)
      ["MSG", subject, sid, replyTo, sizeField])
    (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
    (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
    (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
    (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
    (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
    (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
    ∃ (subjectV sidV replyV payloadV r : View) (hlt : r.size < s.size),
      subjectV.toByteArray = subject.toUTF8 ∧
      sidV.toByteArray = sid.toUTF8 ∧
      replyV.toByteArray = replyTo.toUTF8 ∧
      payloadV.toByteArray = payload ∧
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.msg (Msg.mk subjectV sidV (some replyV) payloadV),
        ⟨r, hlt⟩)) := by
  obtain ⟨v₁, v₂, v₃, v₄, v₅, hfields, hb₁, hb₂, hb₃, hb₄, hb₅⟩ := spansMatch_five hspans
  have hop : viewEqString v₁ "MSG" = true := viewEqString_eq v₁ "MSG" hb₁
  have hsize : parseNatView v₅ = .ok n := parseNatView_of_bytes v₅ sizeField hb₅ hparse
  have hrestR : (viewRange s (headerBytes.size + 2) s.size).toByteArray
      = (payload ++ crlf) ++ restBytes := viewRange_after_header_toByteArray hs
  have hrestSize : (viewRange s (headerBytes.size + 2) s.size).size
      = (payload ++ crlf ++ restBytes).size := by
    rw [← toByteArray_size (viewRange s (headerBytes.size + 2) s.size), hrestR]
  have hbodyBound : n + 2 ≤ (viewRange s (headerBytes.size + 2) s.size).size := by
    rw [hrestSize, ← hn]
    simp [ByteArray.size_append, crlf_size_eq]
  have hcrlf : crlfAtView (viewRange s (headerBytes.size + 2) s.size) n = true := by
    rw [crlfAtView_eq_crlfAt, hrestR, ← hn]
    exact crlfAt_tail payload restBytes
  have hframeSize : headerBytes.size + 2 + n + 2 ≤ s.size := by
    have hsz : s.size = (FrameBytes headerBytes (payload ++ crlf) restBytes).size := by
      rw [← toByteArray_size s, hs]
    rw [hsz]
    unfold FrameBytes
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  obtain ⟨hlineStart, hlineStop⟩ :
      (viewRange s 0 headerBytes.size).start = s.start ∧
        (viewRange s 0 headerBytes.size).stop = s.start + headerBytes.size :=
    ⟨viewRange_start_of_le s 0 headerBytes.size (by omega) (by omega),
      viewRange_stop_of_le s 0 headerBytes.size (by omega) (by omega)⟩
  obtain ⟨hstartSubj, hstopSubj, harrSubj⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₂)
      (by rw [hfields]; simp)
  obtain ⟨hstartSid, hstopSid, harrSid⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₃)
      (by rw [hfields]; simp)
  obtain ⟨hstartReply, hstopReply, harrReply⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₄)
      (by rw [hfields]; simp)
  rw [hlineStart] at hstartSubj
  rw [hlineStop] at hstopSubj
  rw [viewRange_byteArray] at harrSubj
  rw [hlineStart] at hstartSid
  rw [hlineStop] at hstopSid
  rw [viewRange_byteArray] at harrSid
  rw [hlineStart] at hstartReply
  rw [hlineStop] at hstopReply
  rw [viewRange_byteArray] at harrReply
  refine ⟨rebase (ownFrame s (headerBytes.size + 2 + n + 2)) s v₂,
    rebase (ownFrame s (headerBytes.size + 2 + n + 2)) s v₃,
    rebase (ownFrame s (headerBytes.size + 2 + n + 2)) s v₄,
    rebase (ownFrame s (headerBytes.size + 2 + n + 2))
      s (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n),
    viewRange (viewRange s (headerBytes.size + 2) s.size) (n + 2)
      (viewRange s (headerBytes.size + 2) s.size).size, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · have hle := viewRange_full_size_le (viewRange s (headerBytes.size + 2) s.size) (n + 2)
    have hlt := frame_rest_lt hs
    omega
  · rw [rebase_toByteArray hframeSize hstartSubj (by omega) harrSubj]
    exact hb₂
  · rw [rebase_toByteArray hframeSize hstartSid (by omega) harrSid]
    exact hb₃
  · rw [rebase_toByteArray hframeSize hstartReply (by omega) harrReply]
    exact hb₄
  · have hpayStart :
        s.start ≤ (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).start := by
      rw [viewRange_start_of_le _ 0 n (by omega) (by omega),
        viewRange_start_of_le s (headerBytes.size + 2) s.size (by omega) (by omega)]
      omega
    have hpayStop :
        (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).stop
          ≤ s.start + (headerBytes.size + 2 + n + 2) := by
      rw [viewRange_stop_of_le _ 0 n (by omega) (by omega),
        viewRange_start_of_le s (headerBytes.size + 2) s.size (by omega) (by omega)]
      omega
    have hpayArr :
        (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 n).byteArray
          = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hpayStart hpayStop hpayArr]
    rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) 0 n
        (by omega) (by omega), hrestR, ← hn]
    exact extract_payload_prefix payload restBytes
  · rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) (n + 2)
        _ (by omega) (by omega), hrestR, hrestSize, ← hn]
    exact extract_after_header payload restBytes
  · unfold decodeSlice
    split
    · rename_i hnone
      rw [lineEndView?_header hheader ((payload ++ crlf) ++ restBytes) s hs] at hnone
      cases hnone
    · rename_i e heol
      rw [lineEndView?_header hheader ((payload ++ crlf) ++ restBytes) s hs] at heol
      injection heol with heq
      subst heq
      simp only [hvalid, Bool.not_true, Bool.false_eq_true, ite_false,
        hnotPing, hnotPong, hnotOk, hnotErr, hnotInfo]
      rw [hfields]
      simp only [hop, ite_true]
      rw [hsize]
      rw [except_bind_ok]
      rw [takeBodyView_eq_some hbodyBound hcrlf]
      simp
      rfl

/-- An `HMSG` frame without a reply subject decodes from a view to that message,
with the header and payload cut at the declared sizes, and exactly the legacy
suffix. -/
theorem decodeSlice_hmsg_no_reply_refines {s : View} {headerBytes : Bytes}
    {line subject sid headerField totalField : String} {body restBytes : Bytes}
    {headerSize totalSize : Nat}
    (hs : s.toByteArray = FrameBytes headerBytes (body ++ crlf) restBytes)
    (hheader : HeaderShape headerBytes line)
    (_hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (_hline : BodyLine line ["HMSG", subject, sid, headerField, totalField])
    (hspans : SpansMatch (viewRange s 0 headerBytes.size)
      ["HMSG", subject, sid, headerField, totalField])
    (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
    (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
    (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
    (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
    (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
    (hparseHeader : parseNat headerField = .ok headerSize)
    (hparseTotal : parseNat totalField = .ok totalSize)
    (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
    ∃ (subjectV sidV headerV payloadV r : View) (hlt : r.size < s.size),
      subjectV.toByteArray = subject.toUTF8 ∧
      sidV.toByteArray = sid.toUTF8 ∧
      headerV.toByteArray = body.extract 0 headerSize ∧
      payloadV.toByteArray = body.extract headerSize totalSize ∧
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.hmsg (HMsg.mk subjectV sidV none headerV payloadV),
        ⟨r, hlt⟩)) := by
  obtain ⟨v₁, v₂, v₃, v₄, v₅, hfields, hb₁, hb₂, hb₃, hb₄, hb₅⟩ := spansMatch_five hspans
  have hopMsg : viewEqString v₁ "MSG" = false :=
    viewEqString_eq_false v₁ "MSG" "HMSG" hb₁ (by decide)
  have hopHmsg : viewEqString v₁ "HMSG" = true := viewEqString_eq v₁ "HMSG" hb₁
  have hsizeHeader : parseNatView v₄ = .ok headerSize :=
    parseNatView_of_bytes v₄ headerField hb₄ hparseHeader
  have hsizeTotal : parseNatView v₅ = .ok totalSize :=
    parseNatView_of_bytes v₅ totalField hb₅ hparseTotal
  have hrestR : (viewRange s (headerBytes.size + 2) s.size).toByteArray
      = (body ++ crlf) ++ restBytes := viewRange_after_header_toByteArray hs
  have hrestSize : (viewRange s (headerBytes.size + 2) s.size).size
      = (body ++ crlf ++ restBytes).size := by
    rw [← toByteArray_size (viewRange s (headerBytes.size + 2) s.size), hrestR]
  have hbodyBound : totalSize + 2 ≤ (viewRange s (headerBytes.size + 2) s.size).size := by
    rw [hrestSize, ← hbody]
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  have hcrlf : crlfAtView (viewRange s (headerBytes.size + 2) s.size) totalSize = true := by
    rw [crlfAtView_eq_crlfAt, hrestR, ← hbody]
    exact crlfAt_tail body restBytes
  have hbodyViewBytes : (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
      totalSize).toByteArray = body := by
    rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) 0
        totalSize (by omega) (by omega), hrestR, ← hbody]
    exact extract_payload_prefix body restBytes
  have hbodyViewSize : (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
      totalSize).size = totalSize := by
    rw [viewRange_size, Nat.min_eq_left (Nat.zero_le _), Nat.sub_zero,
      Nat.min_eq_left (by omega)]
  have hheadBound : headerBytes.size + 2 ≤ s.size := frame_header_le hs
  have hbvStart :
      (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize).start
        = s.start + (headerBytes.size + 2) := by
    rw [viewRange_start_of_le _ 0 totalSize (by omega) (by omega),
      viewRange_start_of_le s (headerBytes.size + 2) s.size hheadBound (by omega)]
    omega
  have hbvStop :
      (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize).stop
        = s.start + (headerBytes.size + 2) + totalSize := by
    rw [viewRange_stop_of_le _ 0 totalSize (by omega) (by omega),
      viewRange_start_of_le s (headerBytes.size + 2) s.size hheadBound (by omega)]
  have hframeSize : headerBytes.size + 2 + totalSize + 2 ≤ s.size := by
    have hsz : s.size = (FrameBytes headerBytes (body ++ crlf) restBytes).size := by
      rw [← toByteArray_size s, hs]
    rw [hsz]
    unfold FrameBytes
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  obtain ⟨hlineStart, hlineStop⟩ :
      (viewRange s 0 headerBytes.size).start = s.start ∧
        (viewRange s 0 headerBytes.size).stop = s.start + headerBytes.size :=
    ⟨viewRange_start_of_le s 0 headerBytes.size (by omega) (by omega),
      viewRange_stop_of_le s 0 headerBytes.size (by omega) (by omega)⟩
  obtain ⟨hstartSubj, hstopSubj, harrSubj⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₂)
      (by rw [hfields]; simp)
  obtain ⟨hstartSid, hstopSid, harrSid⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₃)
      (by rw [hfields]; simp)
  rw [hlineStart] at hstartSubj
  rw [hlineStop] at hstopSubj
  rw [viewRange_byteArray] at harrSubj
  rw [hlineStart] at hstartSid
  rw [hlineStop] at hstopSid
  rw [viewRange_byteArray] at harrSid
  refine ⟨rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2)) s v₂,
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2)) s v₃,
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2))
      s (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
        totalSize) 0 headerSize),
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2))
      s (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
        headerSize totalSize),
    viewRange (viewRange s (headerBytes.size + 2) s.size) (totalSize + 2)
      (viewRange s (headerBytes.size + 2) s.size).size, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · have hle := viewRange_full_size_le (viewRange s (headerBytes.size + 2) s.size)
      (totalSize + 2)
    have hlt := frame_rest_lt hs
    omega
  · rw [rebase_toByteArray hframeSize hstartSubj (by omega) harrSubj]
    exact hb₂
  · rw [rebase_toByteArray hframeSize hstartSid (by omega) harrSid]
    exact hb₃
  · have hhStart :
        s.start ≤ (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
          totalSize) 0 headerSize).start := by
      rw [viewRange_start_of_le _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbvStart]
      omega
    have hhStop :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          0 headerSize).stop ≤ s.start + (headerBytes.size + 2 + totalSize + 2) := by
      rw [viewRange_stop_of_le _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbvStart]
      omega
    have hhArr :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          0 headerSize).byteArray = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hhStart hhStop hhArr]
    rw [viewRange_toByteArray_extract _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbodyViewBytes]
  · have hpStart :
        s.start ≤ (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
          totalSize) headerSize totalSize).start := by
      rw [viewRange_start_of_le _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbvStart]
      omega
    have hpStop :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          headerSize totalSize).stop ≤ s.start + (headerBytes.size + 2 + totalSize + 2) := by
      rw [viewRange_stop_of_le _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbvStart]
      omega
    have hpArr :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          headerSize totalSize).byteArray = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hpStart hpStop hpArr]
    rw [viewRange_toByteArray_extract _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbodyViewBytes]
  · rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size)
        (totalSize + 2) _ (by omega) (by omega), hrestR, hrestSize, ← hbody]
    exact extract_after_header body restBytes
  · unfold decodeSlice
    split
    · rename_i hnone
      rw [lineEndView?_header hheader ((body ++ crlf) ++ restBytes) s hs] at hnone
      cases hnone
    · rename_i e heol
      rw [lineEndView?_header hheader ((body ++ crlf) ++ restBytes) s hs] at heol
      injection heol with heq
      subst heq
      simp only [hvalid, Bool.not_true, Bool.false_eq_true, ite_false,
        hnotPing, hnotPong, hnotOk, hnotErr, hnotInfo]
      rw [hfields]
      simp only [hopMsg, hopHmsg, Bool.false_eq_true, ite_false, ite_true]
      rw [hsizeHeader]
      rw [except_bind_ok]
      rw [hsizeTotal]
      rw [except_bind_ok]
      rw [ite_eq_right (by omega : ¬ totalSize < headerSize)]
      rw [takeBodyView_eq_some hbodyBound hcrlf]
      rfl

/-- An `HMSG` frame with a reply subject decodes from a view to that message,
with the header and payload cut at the declared sizes, and exactly the legacy
suffix. -/
theorem decodeSlice_hmsg_with_reply_refines {s : View} {headerBytes : Bytes}
    {line subject sid replyTo headerField totalField : String} {body restBytes : Bytes}
    {headerSize totalSize : Nat}
    (hs : s.toByteArray = FrameBytes headerBytes (body ++ crlf) restBytes)
    (hheader : HeaderShape headerBytes line)
    (_hbytes : line.toUTF8 = headerBytes)
    (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
    (_hline : BodyLine line ["HMSG", subject, sid, replyTo, headerField, totalField])
    (hspans : SpansMatch (viewRange s 0 headerBytes.size)
      ["HMSG", subject, sid, replyTo, headerField, totalField])
    (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
    (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
    (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
    (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
    (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
    (hparseHeader : parseNat headerField = .ok headerSize)
    (hparseTotal : parseNat totalField = .ok totalSize)
    (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
    ∃ (subjectV sidV replyV headerV payloadV r : View) (hlt : r.size < s.size),
      subjectV.toByteArray = subject.toUTF8 ∧
      sidV.toByteArray = sid.toUTF8 ∧
      replyV.toByteArray = replyTo.toUTF8 ∧
      headerV.toByteArray = body.extract 0 headerSize ∧
      payloadV.toByteArray = body.extract headerSize totalSize ∧
      r.toByteArray = restBytes ∧
      decodeSlice s = .ok (some (.hmsg (HMsg.mk subjectV sidV (some replyV) headerV payloadV),
        ⟨r, hlt⟩)) := by
  obtain ⟨v₁, v₂, v₃, v₄, v₅, v₆, hfields, hb₁, hb₂, hb₃, hb₄, hb₅, hb₆⟩ :=
    spansMatch_six hspans
  have hopHmsg : viewEqString v₁ "HMSG" = true := viewEqString_eq v₁ "HMSG" hb₁
  have hsizeHeader : parseNatView v₅ = .ok headerSize :=
    parseNatView_of_bytes v₅ headerField hb₅ hparseHeader
  have hsizeTotal : parseNatView v₆ = .ok totalSize :=
    parseNatView_of_bytes v₆ totalField hb₆ hparseTotal
  have hrestR : (viewRange s (headerBytes.size + 2) s.size).toByteArray
      = (body ++ crlf) ++ restBytes := viewRange_after_header_toByteArray hs
  have hrestSize : (viewRange s (headerBytes.size + 2) s.size).size
      = (body ++ crlf ++ restBytes).size := by
    rw [← toByteArray_size (viewRange s (headerBytes.size + 2) s.size), hrestR]
  have hbodyBound : totalSize + 2 ≤ (viewRange s (headerBytes.size + 2) s.size).size := by
    rw [hrestSize, ← hbody]
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  have hcrlf : crlfAtView (viewRange s (headerBytes.size + 2) s.size) totalSize = true := by
    rw [crlfAtView_eq_crlfAt, hrestR, ← hbody]
    exact crlfAt_tail body restBytes
  have hbodyViewBytes : (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
      totalSize).toByteArray = body := by
    rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size) 0
        totalSize (by omega) (by omega), hrestR, ← hbody]
    exact extract_payload_prefix body restBytes
  have hbodyViewSize : (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
      totalSize).size = totalSize := by
    rw [viewRange_size, Nat.min_eq_left (Nat.zero_le _), Nat.sub_zero,
      Nat.min_eq_left (by omega)]
  have hheadBound : headerBytes.size + 2 ≤ s.size := frame_header_le hs
  have hbvStart :
      (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize).start
        = s.start + (headerBytes.size + 2) := by
    rw [viewRange_start_of_le _ 0 totalSize (by omega) (by omega),
      viewRange_start_of_le s (headerBytes.size + 2) s.size hheadBound (by omega)]
    omega
  have hbvStop :
      (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize).stop
        = s.start + (headerBytes.size + 2) + totalSize := by
    rw [viewRange_stop_of_le _ 0 totalSize (by omega) (by omega),
      viewRange_start_of_le s (headerBytes.size + 2) s.size hheadBound (by omega)]
  have hframeSize : headerBytes.size + 2 + totalSize + 2 ≤ s.size := by
    have hsz : s.size = (FrameBytes headerBytes (body ++ crlf) restBytes).size := by
      rw [← toByteArray_size s, hs]
    rw [hsz]
    unfold FrameBytes
    simp only [ByteArray.size_append, crlf_size_eq]
    omega
  obtain ⟨hlineStart, hlineStop⟩ :
      (viewRange s 0 headerBytes.size).start = s.start ∧
        (viewRange s 0 headerBytes.size).stop = s.start + headerBytes.size :=
    ⟨viewRange_start_of_le s 0 headerBytes.size (by omega) (by omega),
      viewRange_stop_of_le s 0 headerBytes.size (by omega) (by omega)⟩
  obtain ⟨hstartSubj, hstopSubj, harrSubj⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₂)
      (by rw [hfields]; simp)
  obtain ⟨hstartSid, hstopSid, harrSid⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₃)
      (by rw [hfields]; simp)
  obtain ⟨hstartReply, hstopReply, harrReply⟩ :=
    viewFields_bounds (s := viewRange s 0 headerBytes.size) (v := v₄)
      (by rw [hfields]; simp)
  rw [hlineStart] at hstartSubj
  rw [hlineStop] at hstopSubj
  rw [viewRange_byteArray] at harrSubj
  rw [hlineStart] at hstartSid
  rw [hlineStop] at hstopSid
  rw [viewRange_byteArray] at harrSid
  rw [hlineStart] at hstartReply
  rw [hlineStop] at hstopReply
  rw [viewRange_byteArray] at harrReply
  refine ⟨rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2)) s v₂,
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2)) s v₃,
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2)) s v₄,
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2))
      s (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
        totalSize) 0 headerSize),
    rebase (ownFrame s (headerBytes.size + 2 + totalSize + 2))
      s (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
        headerSize totalSize),
    viewRange (viewRange s (headerBytes.size + 2) s.size) (totalSize + 2)
      (viewRange s (headerBytes.size + 2) s.size).size, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · have hle := viewRange_full_size_le (viewRange s (headerBytes.size + 2) s.size)
      (totalSize + 2)
    have hlt := frame_rest_lt hs
    omega
  · rw [rebase_toByteArray hframeSize hstartSubj (by omega) harrSubj]
    exact hb₂
  · rw [rebase_toByteArray hframeSize hstartSid (by omega) harrSid]
    exact hb₃
  · rw [rebase_toByteArray hframeSize hstartReply (by omega) harrReply]
    exact hb₄
  · have hhStart :
        s.start ≤ (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
          totalSize) 0 headerSize).start := by
      rw [viewRange_start_of_le _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbvStart]
      omega
    have hhStop :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          0 headerSize).stop ≤ s.start + (headerBytes.size + 2 + totalSize + 2) := by
      rw [viewRange_stop_of_le _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbvStart]
      omega
    have hhArr :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          0 headerSize).byteArray = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hhStart hhStop hhArr]
    rw [viewRange_toByteArray_extract _ 0 headerSize (by omega)
          (by rw [hbodyViewSize]; exact hnotShort), hbodyViewBytes]
  · have hpStart :
        s.start ≤ (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0
          totalSize) headerSize totalSize).start := by
      rw [viewRange_start_of_le _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbvStart]
      omega
    have hpStop :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          headerSize totalSize).stop ≤ s.start + (headerBytes.size + 2 + totalSize + 2) := by
      rw [viewRange_stop_of_le _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbvStart]
      omega
    have hpArr :
        (viewRange (viewRange (viewRange s (headerBytes.size + 2) s.size) 0 totalSize)
          headerSize totalSize).byteArray = s.byteArray := by
      rw [viewRange_byteArray, viewRange_byteArray, viewRange_byteArray]
    rw [rebase_toByteArray hframeSize hpStart hpStop hpArr]
    rw [viewRange_toByteArray_extract _ headerSize totalSize hnotShort
          (by rw [hbodyViewSize]; exact Nat.le_refl _), hbodyViewBytes]
  · rw [viewRange_toByteArray_extract (viewRange s (headerBytes.size + 2) s.size)
        (totalSize + 2) _ (by omega) (by omega), hrestR, hrestSize, ← hbody]
    exact extract_after_header body restBytes
  · unfold decodeSlice
    split
    · rename_i hnone
      rw [lineEndView?_header hheader ((body ++ crlf) ++ restBytes) s hs] at hnone
      cases hnone
    · rename_i e heol
      rw [lineEndView?_header hheader ((body ++ crlf) ++ restBytes) s hs] at heol
      injection heol with heq
      subst heq
      simp only [hvalid, Bool.not_true, Bool.false_eq_true, ite_false,
        hnotPing, hnotPong, hnotOk, hnotErr, hnotInfo]
      rw [hfields]
      simp only [hopHmsg, Bool.not_true, Bool.false_eq_true, ite_false, ite_true]
      rw [hsizeHeader]
      rw [except_bind_ok]
      rw [hsizeTotal]
      rw [except_bind_ok]
      rw [ite_eq_right (by omega : ¬ totalSize < headerSize)]
      rw [takeBodyView_eq_some hbodyBound hcrlf]
      rfl

/-! ## The composed cross-decoder refinement -/

/-- The frame kind a server message names. -/
inductive FrameKind where
  /-- An `INFO` greeting. -/
  | info
  /-- A message. -/
  | msg
  /-- A message with a header block. -/
  | hmsg
  /-- An `+OK`. -/
  | ok
  /-- An `-ERR`. -/
  | err
  /-- A `PING`. -/
  | ping
  /-- A `PONG`. -/
  | pong

/-- The kind of frame a server message is. -/
def frameKind : ServerMessage → FrameKind
  | .info _ => .info
  | .msg _ => .msg
  | .hmsg _ => .hmsg
  | .ok => .ok
  | .err _ => .err
  | .ping => .ping
  | .pong => .pong

/-- A frame view that one of the legacy decoder's nine branches covers: the
legacy byte layout, the legacy header and body-line grammar, and the message
span correspondence.  These are exactly the premises of the per-shape
refinement lemmas, kept together so the composed theorem can be stated once. -/
inductive SliceShape (s : View) (restBytes : Bytes) : Prop where
  | ping (headerBytes : Bytes) (line : String)
      (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : line = "PING") : SliceShape s restBytes
  | pong (headerBytes : Bytes) (line : String)
      (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : line = "PONG") : SliceShape s restBytes
  | ok (headerBytes : Bytes) (line : String)
      (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : line = "+OK") : SliceShape s restBytes
  | err (headerBytes : Bytes) (line : String)
      (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (herr : hasPrefix line "-ERR" = true)
      (hnotPing : line ≠ "PING") (hnotPong : line ≠ "PONG") (hnotOk : line ≠ "+OK") :
      SliceShape s restBytes
  | info (headerBytes : Bytes) (line : String)
      (hs : s.toByteArray = headerBytes ++ crlf ++ restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hinfo : hasPrefix line "INFO " = true)
      (hnotPing : line ≠ "PING") (hnotPong : line ≠ "PONG") (hnotOk : line ≠ "+OK")
      (hnotErr : ¬ (hasPrefix line "-ERR" = true)) : SliceShape s restBytes
  | msgNoReply (headerBytes : Bytes) (line subject sid sizeField : String)
      (payload : Bytes) (n : Nat)
      (hs : s.toByteArray = FrameBytes headerBytes (payload ++ crlf) restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : BodyLine line ["MSG", subject, sid, sizeField])
      (hspans : SpansMatch (viewRange s 0 headerBytes.size)
        ["MSG", subject, sid, sizeField])
      (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
      (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
      (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
      (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
      (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
      (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
      SliceShape s restBytes
  | msgWithReply (headerBytes : Bytes) (line subject sid replyTo sizeField : String)
      (payload : Bytes) (n : Nat)
      (hs : s.toByteArray = FrameBytes headerBytes (payload ++ crlf) restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : BodyLine line ["MSG", subject, sid, replyTo, sizeField])
      (hspans : SpansMatch (viewRange s 0 headerBytes.size)
        ["MSG", subject, sid, replyTo, sizeField])
      (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
      (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
      (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
      (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
      (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
      (hparse : parseNat sizeField = .ok n) (hn : payload.size = n) :
      SliceShape s restBytes
  | hmsgNoReply (headerBytes : Bytes) (line subject sid headerField totalField : String)
      (body : Bytes) (headerSize totalSize : Nat)
      (hs : s.toByteArray = FrameBytes headerBytes (body ++ crlf) restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : BodyLine line ["HMSG", subject, sid, headerField, totalField])
      (hspans : SpansMatch (viewRange s 0 headerBytes.size)
        ["HMSG", subject, sid, headerField, totalField])
      (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
      (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
      (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
      (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
      (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
      (hparseHeader : parseNat headerField = .ok headerSize)
      (hparseTotal : parseNat totalField = .ok totalSize)
      (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
      SliceShape s restBytes
  | hmsgWithReply (headerBytes : Bytes)
      (line subject sid replyTo headerField totalField : String)
      (body : Bytes) (headerSize totalSize : Nat)
      (hs : s.toByteArray = FrameBytes headerBytes (body ++ crlf) restBytes)
      (hheader : HeaderShape headerBytes line)
      (hbytes : line.toUTF8 = headerBytes)
      (hvalid : validUTF8View (viewRange s 0 headerBytes.size) = true)
      (hline : BodyLine line ["HMSG", subject, sid, replyTo, headerField, totalField])
      (hspans : SpansMatch (viewRange s 0 headerBytes.size)
        ["HMSG", subject, sid, replyTo, headerField, totalField])
      (hnotPing : viewEqString (viewRange s 0 headerBytes.size) "PING" = false)
      (hnotPong : viewEqString (viewRange s 0 headerBytes.size) "PONG" = false)
      (hnotOk : viewEqString (viewRange s 0 headerBytes.size) "+OK" = false)
      (hnotErr : viewPrefixString (viewRange s 0 headerBytes.size) "-ERR" = false)
      (hnotInfo : viewPrefixString (viewRange s 0 headerBytes.size) "INFO " = false)
      (hparseHeader : parseNat headerField = .ok headerSize)
      (hparseTotal : parseNat totalField = .ok totalSize)
      (hnotShort : headerSize ≤ totalSize) (hbody : body.size = totalSize) :
      SliceShape s restBytes

/-- For every frame shape the legacy decoder reads, the view decoder reads the
same kind of frame — with the same field bytes — and leaves exactly the suffix
the legacy decoder leaves.  Both decoders are run on the same bytes, the legacy
one on the view's bytes and the slice one on the view itself.

This is the shape-conditional cross-decoder refinement: the header grammar
(`HeaderShape`, `BodyLine`), the body layout and the message span correspondence
(`SpansMatch`) are explicit premises, and nothing here claims a `splitOn` bridge
for an arbitrary line. -/
theorem decodeSlice_refines_decode {s : View} {restBytes : Bytes}
    (h : SliceShape s restBytes) :
    ∃ (legacy slice : ServerMessage) (r : View) (hlt : r.size < s.size),
      frameKind legacy = frameKind slice ∧
      r.toByteArray = restBytes ∧
      decode s.toByteArray = .ok (some (legacy, restBytes)) ∧
      decodeSlice s = .ok (some (slice, ⟨r, hlt⟩)) := by
  cases h with
  | ping headerBytes line hs hheader hbytes hvalid hline =>
    obtain ⟨r, hlt, hrest, hdec⟩ :=
      decodeSlice_ping_refines hs hheader hbytes hvalid hline
    exact ⟨.ping, .ping, r, hlt, rfl, hrest,
      by rw [hs]; exact ping_frame_decodes hheader hline, hdec⟩
  | pong headerBytes line hs hheader hbytes hvalid hline =>
    obtain ⟨r, hlt, hrest, hdec⟩ :=
      decodeSlice_pong_refines hs hheader hbytes hvalid hline
    exact ⟨.pong, .pong, r, hlt, rfl, hrest,
      by rw [hs]; exact pong_frame_decodes hheader hline, hdec⟩
  | ok headerBytes line hs hheader hbytes hvalid hline =>
    obtain ⟨r, hlt, hrest, hdec⟩ :=
      decodeSlice_ok_refines hs hheader hbytes hvalid hline
    exact ⟨.ok, .ok, r, hlt, rfl, hrest,
      by rw [hs]; exact ok_frame_decodes hheader hline, hdec⟩
  | err headerBytes line hs hheader hbytes hvalid herr hnotPing hnotPong hnotOk =>
    obtain ⟨r, hlt, hrest, hdec⟩ :=
      decodeSlice_err_refines hs hheader hbytes hvalid herr hnotPing hnotPong hnotOk
    exact ⟨.err (errorText line), .err (errorText line), r, hlt, rfl, hrest,
      by rw [hs]; exact err_frame_decodes hheader herr hnotPing hnotPong hnotOk, hdec⟩
  | info headerBytes line hs hheader hbytes hvalid hinfo hnotPing hnotPong hnotOk
      hnotErr =>
    obtain ⟨r, hlt, hrest, hdec⟩ :=
      decodeSlice_info_refines hs hheader hbytes hvalid hinfo hnotPing hnotPong hnotOk
        hnotErr
    exact ⟨.info ((line.drop "INFO ".length).toString),
      .info ((line.drop "INFO ".length).toString), r, hlt, rfl, hrest,
      by rw [hs]; exact info_frame_decodes hheader hinfo hnotPing hnotPong hnotOk hnotErr,
      hdec⟩
  | msgNoReply headerBytes line subject sid sizeField payload n hs hheader hbytes hvalid
      hline hspans hnotPing hnotPong hnotOk hnotErr hnotInfo hparse hn =>
    obtain ⟨subjectV, sidV, payloadV, r, hlt, hsubj, hsid, hpay, hrest, hdec⟩ :=
      decodeSlice_msg_no_reply_refines hs hheader hbytes hvalid hline hspans
        hnotPing hnotPong hnotOk hnotErr hnotInfo hparse hn
    exact ⟨.msg (Msg.mk (viewOfString subject) (viewOfString sid) none (viewOfBytes payload)),
      .msg (Msg.mk subjectV sidV none payloadV), r, hlt, rfl, hrest,
      by
        rw [hs]
        exact msg_frame_no_reply_decodes hheader hline hparse hn,
      hdec⟩
  | msgWithReply headerBytes line subject sid replyTo sizeField payload n hs hheader
      hbytes hvalid hline hspans hnotPing hnotPong hnotOk hnotErr hnotInfo hparse hn =>
    obtain ⟨subjectV, sidV, replyV, payloadV, r, hlt, hsubj, hsid, hreply, hpay, hrest,
      hdec⟩ :=
      decodeSlice_msg_with_reply_refines hs hheader hbytes hvalid hline hspans
        hnotPing hnotPong hnotOk hnotErr hnotInfo hparse hn
    exact ⟨.msg (Msg.mk (viewOfString subject) (viewOfString sid)
        (some (viewOfString replyTo)) (viewOfBytes payload)),
      .msg (Msg.mk subjectV sidV (some replyV) payloadV), r, hlt, rfl, hrest,
      by
        rw [hs]
        exact msg_frame_with_reply_decodes hheader hline hparse hn,
      hdec⟩
  | hmsgNoReply headerBytes line subject sid headerField totalField body headerSize
      totalSize hs hheader hbytes hvalid hline hspans hnotPing hnotPong hnotOk hnotErr
      hnotInfo hparseHeader hparseTotal hnotShort hbody =>
    obtain ⟨subjectV, sidV, headerV, payloadV, r, hlt, hsubj, hsid, hheaderBytes,
      hpayloadBytes, hrest, hdec⟩ :=
      decodeSlice_hmsg_no_reply_refines hs hheader hbytes hvalid hline hspans
        hnotPing hnotPong hnotOk hnotErr hnotInfo hparseHeader hparseTotal hnotShort hbody
    exact ⟨.hmsg (HMsg.mk (viewOfString subject) (viewOfString sid) none
        (viewOfBytes (body.extract 0 headerSize))
        (viewOfBytes (body.extract headerSize totalSize))),
      .hmsg (HMsg.mk subjectV sidV none headerV payloadV), r, hlt, rfl, hrest,
      by
        rw [hs]
        exact hmsg_frame_no_reply_decodes hheader hline hparseHeader hparseTotal
          hnotShort hbody,
      hdec⟩
  | hmsgWithReply headerBytes line subject sid replyTo headerField totalField body
      headerSize totalSize hs hheader hbytes hvalid hline hspans hnotPing hnotPong hnotOk
      hnotErr hnotInfo hparseHeader hparseTotal hnotShort hbody =>
    obtain ⟨subjectV, sidV, replyV, headerV, payloadV, r, hlt, hsubj, hsid, hreply,
      hheaderBytes, hpayloadBytes, hrest, hdec⟩ :=
      decodeSlice_hmsg_with_reply_refines hs hheader hbytes hvalid hline hspans
        hnotPing hnotPong hnotOk hnotErr hnotInfo hparseHeader hparseTotal hnotShort hbody
    exact ⟨.hmsg (HMsg.mk (viewOfString subject) (viewOfString sid)
        (some (viewOfString replyTo)) (viewOfBytes (body.extract 0 headerSize))
        (viewOfBytes (body.extract headerSize totalSize))),
      .hmsg (HMsg.mk subjectV sidV (some replyV) headerV payloadV), r, hlt, rfl, hrest,
      by
        rw [hs]
        exact hmsg_frame_with_reply_decodes hheader hline hparseHeader hparseTotal
          hnotShort hbody,
      hdec⟩

end Wire
end Invariants
end Connection
end Nats
