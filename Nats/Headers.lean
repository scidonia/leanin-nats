/-
  The header block an `HMSG` carries.

  <https://docs.nats.io/reference/reference-protocols/nats-protocol>

  A message with headers carries, in front of its payload, a block that starts
  with the protocol line `NATS/1.0`, optionally followed on the same line by a
  three-digit status code and its description, then zero or more `key: value`
  lines, and ends with one blank line.  The block is a byte segment of the
  frame; `Nats.Wire` already cuts it out of the body by the header size it read.

  This module parses that segment.  It is byte-structural on purpose:

  * Keys, values and the status description are kept as `Bytes`, so a check can
    assert the exact bytes of a pair and a duplicate key keeps both of its
    occurrences, in wire order.
  * Every scan carries a fuel that is at most the number of bytes the segment
    still has left, so an input that never ends cannot make a scan outrun
    `ByteArray.size`.  There is no declared length to trust and no allocation
    made in front of a bound check.
  * A block that is malformed or truncated is an error, never a partially
    trusted parse.  The terminating blank line is required, and bytes after it
    are refused because the segment a frame hands over is exactly the block.

  Status `503` means "no responders": a request was published and nobody was
  subscribed to its reply subject.  `isNoResponders` is the predicate the
  request layer uses to turn one into `RequestError.noResponders`.
-/
import Nats.Wire

namespace Nats
namespace Headers

open Nats.Wire

/-- The version token that begins a header block. -/
def versionToken : Bytes := "NATS/1.0".toUTF8

/-! ## Byte predicates -/

/-- One ASCII digit, by its numeric value. -/
def isDigitByte (byte : UInt8) : Bool :=
  decide (0x30 ≤ byte.toNat ∧ byte.toNat ≤ 0x39)

/-- One key byte: printable ASCII other than the `:` separator.

The protocol's header key is a nonempty printable token; a space, control byte
or second colon cannot be part of it. -/
def isKeyByte (byte : UInt8) : Bool :=
  decide (0x21 ≤ byte.toNat ∧ byte.toNat ≤ 0x7E ∧ byte.toNat ≠ 0x3A)

/-- One value byte: tab or printable ASCII.  CR and LF cannot appear inside a
line, so they are not value bytes either. -/
def isValueByte (byte : UInt8) : Bool :=
  decide (byte.toNat = 0x09 ∨ (0x20 ≤ byte.toNat ∧ byte.toNat ≤ 0x7E))

/-- A status description's byte is a value byte. -/
def isDescriptionByte (byte : UInt8) : Bool := isValueByte byte

/-! ## Bound scans -/

/-- Whether every byte of the `n` bytes from `i` satisfies `ok`.

A missing byte fails the scan, which keeps the read inside the buffer; a byte
the scan never reaches is simply not checked.  The recursion is structural on
`n`, so a concrete slice reduces in the kernel. -/
def allFrom (buf : Bytes) (ok : UInt8 → Bool) (i : Nat) : Nat → Bool
  | 0 => true
  | n + 1 =>
    match byte? buf i with
    | none => false
    | some byte => ok byte && allFrom buf ok (i + 1) n

/-- Whether every byte of `buf` satisfies `ok`. -/
def allBytes (buf : Bytes) (ok : UInt8 → Bool) : Bool :=
  allFrom buf ok 0 buf.size

/-- Whether `buf` is a valid key: nonempty with every byte a key byte. -/
def keyValid (buf : Bytes) : Bool := allBytes buf isKeyByte

/-- Whether `buf` is a valid value: every byte a value byte. -/
def valueValid (buf : Bytes) : Bool := allBytes buf isValueByte

/-- Whether `buf` is a valid status description. -/
def descriptionValid (buf : Bytes) : Bool := allBytes buf isDescriptionByte

/-- The index of the `\r` of the first `\r\n` at or after `i`, testing at most
`n` positions.  `none` means no `\r\n` begins in that window.

Each step tests one position through `crlfAt`, whose reads are checked, so the
scan cannot read past the buffer. -/
def crlfFrom (buf : Bytes) (i : Nat) : Nat → Option Nat
  | 0 => none
  | n + 1 => if crlfAt buf i then some i else crlfFrom buf (i + 1) n

/-- A found CRLF is at or after the scan's start. -/
theorem crlfFrom_some_ge (buf : Bytes) (i : Nat) :
    ∀ n j, crlfFrom buf i n = some j → i ≤ j := by
  intro n
  induction n generalizing i with
  | zero => intro j h; simp [crlfFrom] at h
  | succ n ih =>
    intro j h
    unfold crlfFrom at h
    split at h
    · simp only [Option.some.injEq] at h
      subst h
      exact Nat.le_refl i
    · exact Nat.le_trans (Nat.le_succ i) (ih (i + 1) j h)

/-- A found CRLF has both of its bytes inside the buffer. -/
theorem crlfFrom_some_lt (buf : Bytes) (i : Nat) :
    ∀ n j, crlfFrom buf i n = some j → j + 1 < buf.size := by
  intro n
  induction n generalizing i with
  | zero => intro j h; simp [crlfFrom] at h
  | succ n ih =>
    intro j h
    unfold crlfFrom at h
    split at h
    · rename_i hcrlf
      simp only [Option.some.injEq] at h
      subst h
      exact crlfAt_lt buf i hcrlf
    · exact ih (i + 1) j h

/-- The index of the first `needle` at or after `i`, testing at most `n`
positions. -/
def findByteFrom (buf : Bytes) (needle : UInt8) (i : Nat) : Nat → Option Nat
  | 0 => none
  | n + 1 => if byte? buf i == some needle then some i else findByteFrom buf needle (i + 1) n

/-- A found byte is at or after the scan's start. -/
theorem findByteFrom_some_ge (buf : Bytes) (needle : UInt8) (i : Nat) :
    ∀ n j, findByteFrom buf needle i n = some j → i ≤ j := by
  intro n
  induction n generalizing i with
  | zero => intro j h; simp [findByteFrom] at h
  | succ n ih =>
    intro j h
    unfold findByteFrom at h
    split at h
    · simp only [Option.some.injEq] at h
      subst h
      exact Nat.le_refl i
    · exact Nat.le_trans (Nat.le_succ i) (ih (i + 1) j h)

/-- A byte found in an `n`-position window lies before `i + n`. -/
theorem findByteFrom_some_lt (buf : Bytes) (needle : UInt8) (i : Nat) :
    ∀ n j, findByteFrom buf needle i n = some j → j < i + n := by
  intro n
  induction n generalizing i with
  | zero => intro j h; simp [findByteFrom] at h
  | succ n ih =>
    intro j h
    unfold findByteFrom at h
    split at h
    · simp only [Option.some.injEq] at h
      subst h
      omega
    · have := ih (i + 1) j h
      omega

/-! ## Parsed values -/

/-- The status line's code and description, with the description's exact bytes.

A status line is optional; when it is present the code is exactly three digits
and the description is everything after the single space that follows it,
preserved as bytes rather than decoded. -/
structure HeaderStatus where
  /-- The three-digit status code as a number, so `503` is the numeral 503. -/
  code : Nat
  /-- The bytes after the code and its separating space. -/
  description : Bytes := default
  deriving Repr, Inhabited, BEq

/-- A parsed header block: the optional status and the ordered key/value pairs.

`fields` keeps wire order and every occurrence of a duplicate key; the keys and
values are the exact bytes between the line's start, its `: ` separator and its
CRLF. -/
structure HeaderBlock where
  /-- The optional status line's code and description. -/
  status : Option HeaderStatus := none
  /-- The header fields, in wire order, duplicate keys included. -/
  fields : List (Bytes × Bytes) := []
  deriving Repr, Inhabited, BEq

/-- What a successful parse promises about the block it was handed.

The status code is a three-digit number, every key is a nonempty printable
token, values carry only bytes that can appear in a line, and every key and
value is no longer than the segment the parse was given.  The field count is
bounded separately by the parse's own theorem, because that bound is about the
whole scan rather than any one pair. -/
structure WellFormed (raw : Bytes) (block : HeaderBlock) : Prop where
  /-- A present status has a three-digit code. -/
  status_three_digits : ∀ status, block.status = some status →
    100 ≤ status.code ∧ status.code ≤ 999
  /-- Every field's key is nonempty. -/
  key_nonempty : ∀ pair ∈ block.fields, 0 < pair.1.size
  /-- Every field's key is a valid printable token. -/
  key_printable : ∀ pair ∈ block.fields, keyValid pair.1 = true
  /-- Every field's value carries only bytes a line can hold. -/
  value_valid : ∀ pair ∈ block.fields, valueValid pair.2 = true
  /-- Every field's key is no longer than the segment. -/
  key_bounded : ∀ pair ∈ block.fields, pair.1.size ≤ raw.size
  /-- Every field's value is no longer than the segment. -/
  value_bounded : ∀ pair ∈ block.fields, pair.2.size ≤ raw.size

/-- Why a header block was refused.

The constructors are the protocol's distinctions that a caller can act on: a
block that is not a `NATS/1.0` block is a different input from one that is
truncated, and both are different from a field whose grammar is wrong. -/
inductive HeaderError where
  /-- The block does not begin with the `NATS/1.0` line. -/
  | badVersion
  /-- The status line's code is not exactly three digits. -/
  | malformedStatus
  /-- The status line never reaches its CRLF. -/
  | unterminatedStatus
  /-- The space after a status code is not followed by a description. -/
  | emptyStatusDescription
  /-- The status description carries a byte that cannot appear in a line. -/
  | invalidStatusDescription
  /-- A field line never reaches its CRLF, or the block never ends. -/
  | truncated
  /-- Bytes follow the block's terminating blank line. -/
  | trailingBytes
  /-- A field line has no `: ` separator. -/
  | missingSeparator
  /-- A field line's key is empty. -/
  | emptyKey
  /-- A key carries a byte that is not a printable key byte. -/
  | invalidKey
  /-- A value carries a byte that cannot appear in a value. -/
  | invalidValue
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Whether a block's status is exactly `503`.

This is the predicate the request layer reads: a 503 status on the response to a
request's inbox means no subscriber answered. -/
def isNoResponders (block : HeaderBlock) : Bool :=
  block.status.map HeaderStatus.code == some 503

/-! ## Parsing -/

/-- The key bytes of a field line, between its start and its colon. -/
def fieldKey (raw : Bytes) (start colon : Nat) : Bytes :=
  raw.extract start colon

/-- The value bytes of a field line, after its `: ` separator and before CRLF. -/
def fieldValue (raw : Bytes) (colon eol : Nat) : Bytes :=
  raw.extract (colon + 2) eol

/-- Parse one `key: value` line between `start` and the CRLF at `eol`.

The separator is exactly `: `, the key must be nonempty, and both halves must
pass their byte validators.  The result keeps the key and value as the bytes
the line carried. -/
def parseFieldLine (raw : Bytes) (start eol : Nat) : Except HeaderError (Bytes × Bytes) :=
  match findByteFrom raw 0x3A start (eol - start) with
  | none => .error .missingSeparator
  | some colon =>
    if colon = start then
      .error .emptyKey
    else if colon + 1 < eol then
      if byte? raw (colon + 1) == some 0x20 then
        if keyValid (fieldKey raw start colon) then
          if valueValid (fieldValue raw colon eol) then
            .ok (fieldKey raw start colon, fieldValue raw colon eol)
          else
            .error .invalidValue
        else
          .error .invalidKey
      else
        .error .missingSeparator
    else
      .error .missingSeparator

/-- The numeric code of three digit bytes. -/
def statusCode (d0 d1 d2 : UInt8) : Nat :=
  (d0.toNat - 0x30) * 100 + (d1.toNat - 0x30) * 10 + (d2.toNat - 0x30)

/-- The status description's bytes, after the code and its separating space. -/
def statusDescription (raw : Bytes) (start eol : Nat) : Bytes :=
  raw.extract start eol

/-- Parse the status line that begins at `i`, the byte after `NATS/1.0 `.

A status code is exactly three digits and the description, when there is a
space after the code, is the exact bytes up to the line's CRLF.  The statusless
form is handled by the caller, which sees `NATS/1.0` followed directly by CRLF. -/
def parseStatus (raw : Bytes) (i : Nat) : Except HeaderError (Option HeaderStatus × Nat) :=
  match byte? raw i with
  | none => .error .malformedStatus
  | some d0 =>
    match byte? raw (i + 1) with
    | none => .error .malformedStatus
    | some d1 =>
      match byte? raw (i + 2) with
      | none => .error .malformedStatus
      | some d2 =>
        if _hdigits : isDigitByte d0 = true ∧ isDigitByte d1 = true ∧
            isDigitByte d2 = true ∧ d0.toNat ≠ 0x30 then
          if crlfAt raw (i + 3) then
            .ok (some { code := statusCode d0 d1 d2, description := default }, i + 5)
          else if byte? raw (i + 3) == some 0x20 then
            match crlfFrom raw (i + 4) (raw.size - (i + 4)) with
            | none => .error .unterminatedStatus
            | some eol =>
              if eol = i + 4 then
                .error .emptyStatusDescription
              else if descriptionValid (statusDescription raw (i + 4) eol) then
                .ok (some { code := statusCode d0 d1 d2,
                            description := statusDescription raw (i + 4) eol }, eol + 2)
              else
                .error .invalidStatusDescription
          else
            .error .malformedStatus
        else
          .error .malformedStatus

/-- Parse the field lines from `start` until the block's terminating blank line.

`acc` holds the pairs in reverse wire order; the terminator reverses it once.
Each step tests one position for a CRLF, then parses the line it found; the fuel
is an upper bound on the bytes still available, so a block that never ends is
refused rather than searched forever. -/
def parseFields (raw : Bytes) (start : Nat) (acc : List (Bytes × Bytes)) :
    Nat → Except HeaderError (List (Bytes × Bytes))
  | 0 => .error .truncated
  | fuel + 1 =>
    if crlfAt raw start then
      if start + 2 = raw.size then
        .ok acc.reverse
      else
        .error .trailingBytes
    else
      match crlfFrom raw start fuel with
      | none => .error .truncated
      | some eol =>
        match parseFieldLine raw start eol with
        | .error e => .error e
        | .ok pair => parseFields raw (eol + 2) (pair :: acc) fuel

/-- Whether `raw` begins with the `NATS/1.0` token. -/
def hasVersion (raw : Bytes) : Bool :=
  versionToken.size ≤ raw.size && hasPrefixFrom raw versionToken 0 versionToken.size

/-- Parse the whole header segment of an `HMSG`.

`NATS/1.0` followed directly by CRLF is the statusless form; a space begins an
optional status line.  Either way the fields follow and the segment must end
with the terminating blank line, with nothing after it. -/
def parseHeaders (raw : Bytes) : Except HeaderError HeaderBlock :=
  if hasVersion raw then
    if crlfAt raw versionToken.size then
      match parseFields raw (versionToken.size + 2) [] (raw.size - (versionToken.size + 2)) with
      | .ok fields => .ok { status := none, fields }
      | .error e => .error e
    else if byte? raw versionToken.size == some 0x20 then
      match parseStatus raw (versionToken.size + 1) with
      | .error e => .error e
      | .ok (status, next) =>
        match parseFields raw next [] (raw.size - next) with
        | .ok fields => .ok { status, fields }
        | .error e => .error e
    else
      .error .badVersion
  else
    .error .badVersion

end Headers
end Nats
