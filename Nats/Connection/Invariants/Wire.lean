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
      = .ok (some (.msg { subject := subject, sid := sid, replyTo := none,
                           payload := payload }, rest)) := by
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
      = .ok (some (.msg { subject := subject, sid := sid, replyTo := some replyTo,
                           payload := payload }, rest)) := by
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
        pure (some (.msg { subject := subject, sid := sid, replyTo := some replyTo,
                            payload := payload }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.msg { subject := subject, sid := sid, replyTo := some replyTo,
                       payload := payload }, rest))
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
      = .ok (some (.hmsg { subject := subject, sid := sid, replyTo := none,
                            header := body.extract 0 headerSize,
                            payload := body.extract headerSize totalSize }, rest)) := by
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
        pure (some (.hmsg { subject := subject, sid := sid, replyTo := none,
                             header := body.extract 0 headerSize,
                             payload := body.extract headerSize totalSize }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.hmsg { subject := subject, sid := sid, replyTo := none,
                        header := body.extract 0 headerSize,
                        payload := body.extract headerSize totalSize }, rest))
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
      = .ok (some (.hmsg { subject := subject, sid := sid, replyTo := some replyTo,
                            header := body.extract 0 headerSize,
                            payload := body.extract headerSize totalSize }, rest)) := by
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
        pure (some (.hmsg { subject := subject, sid := sid, replyTo := some replyTo,
                             header := body.extract 0 headerSize,
                             payload := body.extract headerSize totalSize }, rest))
      | x => pure none) : Except String (Option (ServerMessage × Bytes))) =
    .ok (some (.hmsg { subject := subject, sid := sid, replyTo := some replyTo,
                        header := body.extract 0 headerSize,
                        payload := body.extract headerSize totalSize }, rest))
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
      = .ok (some (.msg { subject := "a", sid := "1", replyTo := none,
                           payload := ByteArray.mk #[0x41] },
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
      = .ok (some (.msg { subject := "a", sid := "1", replyTo := some "inbox",
                           payload := ByteArray.mk #[0x41] },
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
      = .ok (some (.hmsg { subject := "a", sid := "1", replyTo := none,
                            header := ByteArray.mk #[0x48],
                            payload := ByteArray.mk #[0x50] },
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
      = .ok (some (.hmsg { subject := "a", sid := "1", replyTo := some "inbox",
                            header := ByteArray.mk #[0x48],
                            payload := ByteArray.mk #[0x50] },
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

end Wire
end Invariants
end Connection
end Nats
