/-
  The NATS client protocol's wire format.

  <https://docs.nats.io/reference/reference-protocols/nats-protocol>

  This module is pure: it turns client commands into bytes and server frames
  back into structured values, and it knows nothing about sockets, buffering or
  threading.  A transport reads bytes into a buffer, hands the buffer to
  `decode`, keeps whatever `decode` leaves behind, and reads more when `decode`
  says the frame is not complete yet.

  Two properties of the protocol are load-bearing here and are easy to get
  wrong:

  * Payload lengths are **byte** counts, not character counts, and a payload may
    contain `\r\n`.  Bodies are therefore taken by length and only then checked
    for their terminating `\r\n`; a decoder that scans for the delimiter inside
    the body corrupts any message whose payload contains one.
  * Every frame is one header line terminated by `\r\n`, and a field separator
    is exactly one space.  Splitting the line on single spaces is the protocol's
    own grammar, so `SUB foo  queue 1` is malformed rather than a `SUB`.
-/

import Std.Data.ByteSlice

namespace Nats
namespace Wire

/-- Bytes on the wire. -/
abbrev Bytes := ByteArray

/-- A byte view: a start and stop into a `Bytes` that is never copied.  The
decoder hands message fields out as views.  A completed `MSG` or `HMSG` first
copies its whole frame once and hands every field out as a range of that copy,
so the message owns its bytes; an incomplete frame's fields are not produced at
all, and the undecoded remainder is a range of the bytes the transport read. -/
abbrev View := ByteSlice

/-! ## Rendering bytes -/

/-- Whether a byte can be printed as itself: tab, CR, LF and printable ASCII. -/
def isTextByte (byte : UInt8) : Bool :=
  byte == 0x09 || byte == 0x0A || byte == 0x0D || decide (0x20 ≤ byte.toNat ∧ byte.toNat ≤ 0x7E)

/-- Two lowercase hex digits for `n`, which must be below 256. -/
def hexDigit (n : Nat) : Char :=
  Char.ofNat (if n < 10 then 0x30 + n else 0x61 + n - 10)

/-- Bytes as a plain hex string. -/
def hexOf (buf : Bytes) : String :=
  buf.toList.foldl
    (fun acc byte =>
      let n := byte.toNat
      (acc.push (hexDigit (n / 16))).push (hexDigit (n % 16)))
    ""

/-- Bytes as text when every byte is tab, CR, LF or printable ASCII, and as hex
otherwise.  A failing wire check prints its bytes this way, so the CRLF that
terminates a frame shows up as `\r\n` rather than disappearing. -/
def render (buf : Bytes) : String :=
  if buf.toList.all isTextByte then
    match String.fromUTF8? buf with
    | some text => text
    | none => "0x" ++ hexOf buf
  else
    "0x" ++ hexOf buf

/-- `ByteArray` carries no `Repr` instance, and a wire check's whole point is
comparing bytes, so they print through `render`. -/
instance : Repr Bytes where
  reprPrec buf _ := repr (render buf)

/-- A view prints the bytes it covers, like `Bytes` does.  It copies only for
the diagnostic, never on the decode path. -/
instance : Repr View where
  reprPrec view _ := repr (render view.toByteArray)

/-! ## Views

The decoder reads a frame out of a byte view and hands its fields out as
subviews, so no subject, id, reply, header block or payload is copied.  The
accessors below are the checked, view-relative counterparts of the `Bytes`
helpers in the rest of this module, and their recursion is structural so a
literal view reduces in the kernel. -/

/-- The byte at `i` of a view, or `none` when the view ends first. -/
def viewGet? (s : View) (i : Nat) : Option UInt8 :=
  if h : i < s.size then some s[i] else none

/-- The bytes a string's UTF-8 encoding occupies, as a view.  Building one is
what makes a `String` field of the reference decoder a view. -/
def viewOfString (text : String) : View := text.toUTF8.toByteSlice

/-- The bytes of a byte array, as a view. -/
def viewOfBytes (buf : Bytes) : View := buf.toByteSlice

/-- The subview of `s` between `a` and `b`, built from the backing array and
explicit absolute offsets.

This is the decoder's slicing primitive.  It is `ByteSlice.slice` written on the
backing array so that every bounds fact is plain arithmetic on `start`, `stop`
and `size`, and the resulting view's projections reduce without the dependent
proof fields `ByteSlice.slice` carries.  `a` and `b` are relative to `s` and are
clamped as `ByteSlice.slice` clamps them. -/
def viewRange (s : View) (a b : Nat) : View :=
  s.byteArray.toByteSlice (s.start + min a s.size) (s.start + min b s.size)

/-- A byte array's view starts at the clamped start: a start past the stop is
clamped to the stop. -/
theorem start_toByteSlice_range (buf : Bytes) (a b : Nat) :
    (buf.toByteSlice a b).start = min (min a buf.size) (min b buf.size) := by
  unfold ByteArray.toByteSlice
  split
  · rename_i hb
    split
    · rename_i hab
      simp only [ByteSlice.start]
      rw [Nat.min_eq_left (Nat.le_trans hab hb), Nat.min_eq_left hb]
      exact (Nat.min_eq_left hab).symm
    · rename_i hnab
      simp only [ByteSlice.start]
      rw [Nat.min_eq_left hb]
      exact (Nat.min_eq_right (Nat.le_min.mpr
        ⟨Nat.le_of_lt (Nat.lt_of_not_le hnab), hb⟩)).symm
  · rename_i hb
    split
    · rename_i ha
      simp only [ByteSlice.start]
      rw [Nat.min_eq_left ha, Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le hb))]
      exact (Nat.min_eq_left ha).symm
    · rename_i ha
      simp only [ByteSlice.start]
      rw [Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le ha)),
        Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le hb)), Nat.min_self]

/-- A byte array's view ends at the clamped stop. -/
theorem stop_toByteSlice_range (buf : Bytes) (a b : Nat) :
    (buf.toByteSlice a b).stop = min b buf.size := by
  unfold ByteArray.toByteSlice
  split
  · rename_i hb
    split
    · simp only [ByteSlice.stop]
      exact (Nat.min_eq_left hb).symm
    · simp only [ByteSlice.stop]
      exact (Nat.min_eq_left hb).symm
  · rename_i hb
    split
    · simp only [ByteSlice.stop]
      exact (Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le hb))).symm
    · simp only [ByteSlice.stop]
      exact (Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le hb))).symm
/-- A byte array's view covers the array. -/
theorem byteArray_toByteSlice (buf : Bytes) (a b : Nat) :
    (buf.toByteSlice a b).byteArray = buf := by
  unfold ByteArray.toByteSlice
  split <;> (try split) <;> rfl

/-- A range view covers the same array as the view it came from. -/
theorem viewRange_byteArray (s : View) (a b : Nat) :
    (viewRange s a b).byteArray = s.byteArray := by
  unfold viewRange
  rw [byteArray_toByteSlice]

/-- A range view starts where the range says. -/
theorem viewRange_start (s : View) (a b : Nat) :
    (viewRange s a b).start = s.start + min (min a s.size) (min b s.size) := by
  unfold viewRange
  rw [start_toByteSlice_range]
  have hX : s.start + min a s.size ≤ s.byteArray.size := by
    have := ByteSlice.stop_le_size_byteArray s
    have h3 : s.start + s.size = s.stop := by
      rw [show s.size = s.stop - s.start from rfl]
      have := ByteSlice.start_le_stop s
      omega
    have hmin : min a s.size ≤ s.size := Nat.min_le_right _ _
    omega
  have hY : s.start + min b s.size ≤ s.byteArray.size := by
    have := ByteSlice.stop_le_size_byteArray s
    have h3 : s.start + s.size = s.stop := by
      rw [show s.size = s.stop - s.start from rfl]
      have := ByteSlice.start_le_stop s
      omega
    have hmin : min b s.size ≤ s.size := Nat.min_le_right _ _
    omega
  rw [Nat.min_eq_left hX, Nat.min_eq_left hY, Nat.add_min_add_left]

/-- A range view ends where the range says. -/
theorem viewRange_stop (s : View) (a b : Nat) :
    (viewRange s a b).stop = s.start + min b s.size := by
  unfold viewRange
  rw [stop_toByteSlice_range]
  have hY : s.start + min b s.size ≤ s.byteArray.size := by
    have := ByteSlice.stop_le_size_byteArray s
    have h3 : s.start + s.size = s.stop := by
      rw [show s.size = s.stop - s.start from rfl]
      have := ByteSlice.start_le_stop s
      omega
    have hmin : min b s.size ≤ s.size := Nat.min_le_right _ _
    omega
  rw [Nat.min_eq_left hY]

/-- A range view's size is the range's, clamped. -/
theorem viewRange_size (s : View) (a b : Nat) :
    (viewRange s a b).size = min b s.size - min a s.size := by
  rw [show (viewRange s a b).size = (viewRange s a b).stop - (viewRange s a b).start from rfl,
    viewRange_start, viewRange_stop, Nat.add_sub_add_left]
  by_cases h : min a s.size ≤ min b s.size
  · rw [Nat.min_eq_left h]
  · rw [Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le h))]
    omega

/-- An in-bounds range view starts at the range's start. -/
theorem viewRange_start_of_le (s : View) (a b : Nat) (hab : a ≤ b) (hb : b ≤ s.size) :
    (viewRange s a b).start = s.start + a := by
  rw [viewRange_start]
  have ha : a ≤ s.size := Nat.le_trans hab hb
  rw [Nat.min_eq_left ha, Nat.min_eq_left hb, Nat.min_eq_left hab]

/-- An in-bounds range view ends at the range's stop. -/
theorem viewRange_stop_of_le (s : View) (a b : Nat) (hab : a ≤ b) (hb : b ≤ s.size) :
    (viewRange s a b).stop = s.start + b := by
  rw [viewRange_stop, Nat.min_eq_left hb]

/-- The bytes of an in-bounds range view are the array's own slice. -/
theorem viewRange_toByteArray (s : View) (a b : Nat) (hab : a ≤ b) (hb : b ≤ s.size) :
    (viewRange s a b).toByteArray
      = s.byteArray.extract (s.start + a) (s.start + b) := by
  have hminA : min a s.size = a := Nat.min_eq_left (Nat.le_trans hab hb)
  have hminB : min b s.size = b := Nat.min_eq_left hb
  have hstart := viewRange_start_of_le s a b hab hb
  have hstop := viewRange_stop_of_le s a b hab hb
  have hsize := viewRange_size s a b
  have hdata := viewRange_byteArray s a b
  unfold ByteSlice.toByteArray
  rw [hstart, hsize, hdata, hminA, hminB]
  rw [Nat.add_assoc, Nat.add_sub_of_le hab]

/-- Whether the two bytes at `i` of a view are `\r\n`. -/
def crlfAtView (s : View) (i : Nat) : Bool :=
  viewGet? s i == some 0x0D && viewGet? s (i + 1) == some 0x0A

/-- Index of the `\r` that ends the line beginning at `start` of a view, when
the view already holds all of it.  `none` means the line is not complete.

The scan carries a budget of the view's own length, which is at least the
number of positions it can still test, so the recursion is structural on that
budget and a concrete view reduces in the kernel. -/
def lineEndView? (s : View) (start : Nat := 0) : Option Nat :=
  let rec go (i fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
      if i + 1 < s.size then
        if crlfAtView s i then some i else go (i + 1) fuel
      else
        none
  go start s.size

/-- The decimal value of a view's bytes from `i` over `n` more bytes, when
every one of them is an ASCII digit; `none` otherwise. -/
def decimalViewFrom (s : View) (acc : Nat) : Nat → Nat → Option Nat
  | _, 0 => some acc
  | i, n + 1 =>
    match viewGet? s i with
    | none => none
    | some byte =>
      if 0x30 ≤ byte && byte ≤ 0x39 then
        decimalViewFrom s (acc * 10 + (byte.toNat - 0x30)) (i + 1) n
      else
        none

/-- The natural number a view spells in decimal digits, if it spells one.  The
empty view is not a number, and every other accepted input is a run of ASCII
digits, exactly as `Nats.Wire.parseNat` reads a split field. -/
def decimalView? (s : View) : Option Nat :=
  if s.size = 0 then none else decimalViewFrom s 0 0 s.size

/-- A decimal length field of a viewed frame header line. -/
def parseNatView (field : View) : Except String Nat :=
  match decimalView? field with
  | some n => .ok n
  | none => .error s!"expected a decimal length, got {repr field}"

/-- The byte at `i`, or `none` when the buffer ends first.

`ByteArray` has no optional accessor of its own, and `ByteArray.get!` panics on an
out-of-range index, so this is the checked way to ask for a byte.  Going through
`some` also makes a bound a hypothesis of the decoder's own lemmas rather than a
side condition on the caller. -/
def byte? (buf : Bytes) (i : Nat) : Option UInt8 :=
  if h : i < buf.size then some buf[i] else none

/-- A byte that `byte?` returns is in the buffer. -/
theorem byte?_isSome {buf : Bytes} {i : Nat} {byte : UInt8} (h : byte? buf i = some byte) :
    i < buf.size := by
  unfold byte? at h
  split at h
  · assumption
  · simp at h

/-- The scan behind `viewPrefixString`: byte `i` of the view against byte `i` of
the target, while the target still has bytes.

The recursion is structural on the number of bytes still to compare, so a
concrete target reduces in the kernel; both reads are the total accessors, so no
index proof has to be carried. -/
def viewPrefixFrom (s : View) (target : Bytes) : Nat → Nat → Bool
  | _, 0 => true
  | i, n + 1 => (viewGet? s i == byte? target i) && viewPrefixFrom s target (i + 1) n

/-- Whether the view's first `pre.size` bytes are the bytes of `pre`. -/
def viewPrefixString (s : View) (pre : String) : Bool :=
  let target := pre.toUTF8
  if target.size ≤ s.size then
    viewPrefixFrom s target 0 target.size
  else
    false

/-- Whether the view is exactly the bytes of `text`. -/
def viewEqString (s : View) (text : String) : Bool :=
  let target := text.toUTF8
  s.size = target.size && viewPrefixString s text

/-- The view's bytes as text, when they are valid UTF-8.  This copies, so only
the text-bearing control frames and diagnostics use it; the message path keeps
its fields as views. -/
def viewText? (s : View) : Option String :=
  String.fromUTF8? s.toByteArray

/-- Whether `byte` is a UTF-8 continuation byte. -/
def isContinuation (byte : UInt8) : Bool :=
  decide (0x80 ≤ byte.toNat ∧ byte.toNat ≤ 0xBF)

/-- Whether a view is valid UTF-8, without copying it.

This mirrors the decoder's older `String.fromUTF8?` check byte for byte: every
lead byte must be followed by exactly the continuation bytes its length names,
overlong forms, surrogate code points and values above `U+10FFFF` are refused,
and a truncated sequence is refused.  It is one pass over the line and allocates
nothing.

The scan carries a budget of the view's own length.  Every step advances the
read position by at least one byte, so the budget is never exhausted before the
scan reaches the end, and the recursion on it is structural, which makes a
concrete view reduce in the kernel. -/
def validUTF8View : View → Bool
  | s =>
    let rec go (i fuel : Nat) : Bool :=
      match fuel with
      | 0 => true
      | fuel + 1 =>
        if i < s.size then
          match viewGet? s i with
          | none => false
          | some b =>
            if b.toNat < 0x80 then go (i + 1) fuel
            else if 0xC2 ≤ b.toNat ∧ b.toNat ≤ 0xDF then
              match viewGet? s (i + 1) with
              | some c => isContinuation c && go (i + 2) fuel
              | none => false
            else if b.toNat = 0xE0 then
              match viewGet? s (i + 1), viewGet? s (i + 2) with
              | some c, some d =>
                decide (0xA0 ≤ c.toNat ∧ c.toNat ≤ 0xBF) && isContinuation d && go (i + 3) fuel
              | _, _ => false
            else if 0xE1 ≤ b.toNat ∧ b.toNat ≤ 0xEC then
              match viewGet? s (i + 1), viewGet? s (i + 2) with
              | some c, some d => isContinuation c && isContinuation d && go (i + 3) fuel
              | _, _ => false
            else if b.toNat = 0xED then
              match viewGet? s (i + 1), viewGet? s (i + 2) with
              | some c, some d =>
                decide (0x80 ≤ c.toNat ∧ c.toNat ≤ 0x9F) && isContinuation d && go (i + 3) fuel
              | _, _ => false
            else if 0xEE ≤ b.toNat ∧ b.toNat ≤ 0xEF then
              match viewGet? s (i + 1), viewGet? s (i + 2) with
              | some c, some d => isContinuation c && isContinuation d && go (i + 3) fuel
              | _, _ => false
            else if b.toNat = 0xF0 then
              match viewGet? s (i + 1), viewGet? s (i + 2), viewGet? s (i + 3) with
              | some c, some d, some e =>
                decide (0x90 ≤ c.toNat ∧ c.toNat ≤ 0xBF) && isContinuation d
                  && isContinuation e && go (i + 4) fuel
              | _, _, _ => false
            else if 0xF1 ≤ b.toNat ∧ b.toNat ≤ 0xF3 then
              match viewGet? s (i + 1), viewGet? s (i + 2), viewGet? s (i + 3) with
              | some c, some d, some e =>
                isContinuation c && isContinuation d && isContinuation e && go (i + 4) fuel
              | _, _, _ => false
            else if b.toNat = 0xF4 then
              match viewGet? s (i + 1), viewGet? s (i + 2), viewGet? s (i + 3) with
              | some c, some d, some e =>
                decide (0x80 ≤ c.toNat ∧ c.toNat ≤ 0x8F) && isContinuation d
                  && isContinuation e && go (i + 4) fuel
              | _, _, _ => false
            else false
        else true
    go 0 s.size

/-- The `(start, stop)` spans of a view's fields, split at every space byte.

`acc` holds the finished spans in reverse order; the final line reverses once,
as `String.splitOn` does.  A leading, trailing or doubled space therefore shows
up as an empty span rather than disappearing.

The scan carries a budget of the view's `size` and decreases it once per step
while the read position advances once per step, so the budget is never
exhausted before the end, the recursion is structural on it, and a concrete
view reduces in the kernel. -/
def fieldSpansFrom (s : View) (start i : Nat) (acc : List (Nat × Nat)) :
    Nat → List (Nat × Nat)
  | 0 => ((start, i) :: acc).reverse
  | fuel + 1 =>
    if h : i < s.size then
      if s[i] == 0x20 then
        fieldSpansFrom s (i + 1) (i + 1) ((start, i) :: acc) fuel
      else
        fieldSpansFrom s start (i + 1) acc fuel
    else
      ((start, i) :: acc).reverse

/-- The fields of a view, split at every space byte, as subviews. -/
def viewFields (s : View) : List View :=
  (fieldSpansFrom s 0 0 [] s.size).map (fun span => viewRange s span.1 span.2)

/-- A view's size is its clamped bounds' difference. -/
theorem size_slice (s : View) (a b : Nat) :
    (s.slice a b).size = min b s.size - min a s.size := by
  have hs : s.size = s.stop - s.start := rfl
  have h0 : s.start ≤ s.stop := ByteSlice.start_le_stop s
  have h1 : min a s.size ≤ s.size := Nat.min_le_right _ _
  have h2 : min b s.size ≤ s.size := Nat.min_le_right _ _
  have h3 : s.start + s.size = s.stop := by omega
  have h4 : s.stop ≤ s.byteArray.size := ByteSlice.stop_le_size_byteArray s
  unfold ByteSlice.slice
  dsimp only
  split
  · split
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega
  · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
    omega

/-- Slicing to the end keeps exactly the bytes after `a`. -/
theorem size_slice_full (s : View) (a : Nat) (ha : a ≤ s.size) :
    (s.slice a s.size).size = s.size - a := by
  rw [size_slice]
  rw [Nat.min_self, Nat.min_eq_left ha]

/-- A view's size is the clamped window's difference. -/
theorem size_toByteSlice (buf : Bytes) (start stop : Nat) :
    (buf.toByteSlice start stop).size = min stop buf.size - min start buf.size := by
  unfold ByteArray.toByteSlice
  split
  · split
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega
  · split
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega
    · dsimp only [ByteSlice.size, ByteSlice.start, ByteSlice.stop]
      omega

/-- An array's view is exactly the array. -/
theorem toByteArray_toByteSlice (buf : Bytes) :
    (buf.toByteSlice).toByteArray = buf := by
  unfold ByteArray.toByteSlice ByteSlice.toByteArray
  rw [dif_pos (by omega : buf.size ≤ buf.size), dif_pos (by omega : 0 ≤ buf.size)]
  simp only [ByteSlice.byteArray, ByteSlice.start, ByteSlice.stop, ByteSlice.size]
  rw [Nat.sub_zero, Nat.zero_add, ByteArray.extract_zero_size]

/-- The whole-array view starts at zero. -/
theorem start_toByteSlice (buf : Bytes) : (buf.toByteSlice).start = 0 := by
  unfold ByteArray.toByteSlice
  rw [dif_pos (by omega : buf.size ≤ buf.size), dif_pos (by omega : 0 ≤ buf.size)]
  simp only [ByteSlice.start]

/-- The whole-array view ends at the array's size. -/
theorem stop_toByteSlice (buf : Bytes) : (buf.toByteSlice).stop = buf.size := by
  unfold ByteArray.toByteSlice
  rw [dif_pos (by omega : buf.size ≤ buf.size), dif_pos (by omega : 0 ≤ buf.size)]
  simp only [ByteSlice.stop]

/-- The whole-array view has the array's length. -/
theorem size_toByteSlice_whole (buf : Bytes) : (buf.toByteSlice).size = buf.size := by
  rw [size_toByteSlice]
  simp

/-- Whether the view's first `target.size` bytes are `target`. -/
def viewPrefixBytes (s : View) (target : Bytes) : Bool :=
  if target.size ≤ s.size then
    viewPrefixFrom s target 0 target.size
  else
    false

/-- Take a body of `n` bytes from the front of a view, together with the view
after its terminating `\r\n`.

`none` means the view does not hold the whole body yet; an error means the bytes
where the terminator belongs are not `\r\n`.  The body and the remainder are
subviews: taking a body copies nothing.  The remainder comes with the proof
that it is strictly shorter than the view it was taken from, which is what lets
the receive splitter recurse on a strictly decreasing measure without a
dependent match at each call site. -/
def takeBodyView (s : View) (n : Nat) :
    Except String (Option (View × {rest : View // rest.size < s.size})) :=
  if hsmall : s.size < n + 2 then
    .ok none
  else if hcrlf : !(crlfAtView s n) then
    .error s!"body of {n} bytes is not terminated by CRLF"
  else
    .ok (some (viewRange s 0 n, ⟨viewRange s (n + 2) s.size, by
      have hb : n + 2 ≤ s.size := Nat.le_of_not_lt hsmall
      rw [viewRange_size]
      simp only [Nat.min_self, Nat.min_eq_left hb]
      omega⟩))

/-- A completed frame's bytes, copied once out of the read it was decoded from.

`frameSize` is the whole frame: the header line, its `\r\n`, the declared body
and the body's `\r\n`.  The copy is the array every field view of the message
covers, so the message keeps its own bytes and the transport can release the
read buffer once the frames before the remainder are delivered. -/
def ownFrame (s : View) (frameSize : Nat) : Bytes :=
  (viewRange s 0 frameSize).toByteArray

/-- A field view of `read`, moved onto the completed frame's own bytes.

The view keeps the byte range it covered in `read` and only its backing array
changes, so moving a field to the frame's copy copies no field bytes. -/
def rebase (owner : Bytes) (read v : View) : View :=
  viewRange (viewOfBytes owner) (v.start - read.start) (v.stop - read.start)

/-- `takeBodyView`'s remainder is the view after the body and its terminator. -/
theorem takeBodyView_rest {s : View} {n : Nat} {body : View}
    {rest : {r : View // r.size < s.size}}
    (h : takeBodyView s n = .ok (some (body, rest))) :
    rest.1 = viewRange s (n + 2) s.size := by
  unfold takeBodyView at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · simp only [Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨-, rfl⟩ := h
      rfl

/-- `takeBodyView` only takes a body whose terminator is present. -/
theorem takeBodyView_bound {s : View} {n : Nat} {body : View}
    {rest : {r : View // r.size < s.size}}
    (h : takeBodyView s n = .ok (some (body, rest))) : n + 2 ≤ s.size := by
  unfold takeBodyView at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · omega

/-- The exact result of taking a present, CRLF-terminated body. -/
theorem takeBodyView_eq_some {s : View} {n : Nat}
    (hb : n + 2 ≤ s.size) (ht : crlfAtView s n = true) :
    takeBodyView s n =
      .ok (some (viewRange s 0 n, ⟨viewRange s (n + 2) s.size, by
        rw [viewRange_size]
        simp only [Nat.min_self, Nat.min_eq_left hb]
        omega⟩)) := by
  unfold takeBodyView
  rw [dif_neg (by omega), dif_neg (by simp [ht])]

/-- A full range view is no longer than the view. -/
theorem viewRange_full_size_le (s : View) (a : Nat) :
    (viewRange s a s.size).size ≤ s.size := by
  rw [viewRange_size]
  simp only [Nat.min_self]
  omega

/-- The `go` loop of `lineEndView?` reports an index whose pair is in the view. -/
theorem lineEndView?_go_bound (buf : View) : ∀ (i fuel e : Nat),
    lineEndView?.go buf i fuel = some e → e + 1 < buf.size := by
  intro i fuel
  induction fuel generalizing i with
  | zero =>
    intro e h
    simp [lineEndView?.go] at h
  | succ fuel ih =>
    intro e h
    rw [lineEndView?.go] at h
    split at h
    · split at h
      · simp only [Option.some.injEq] at h
        omega
      · exact ih (i + 1) e h
    · simp at h

/-- A CRLF `lineEndView?` finds leaves both of its bytes in the view. -/
theorem lineEndView?_read_bound {buf : View} {start e : Nat}
    (h : lineEndView? buf start = some e) : e + 1 < buf.size := by
  unfold lineEndView? at h
  exact lineEndView?_go_bound buf start buf.size e h

/-- `crlfAtView` holds exactly when the view's bytes at `i` and `i + 1` are CR
and LF. -/
theorem crlfAtView_iff (s : View) (i : Nat) :
    crlfAtView s i = true ↔ viewGet? s i = some 0x0D ∧ viewGet? s (i + 1) = some 0x0A := by
  simp [crlfAtView, Bool.and_eq_true, beq_iff_eq]

/-- A CRLF at `i` of a view puts `i + 1` inside it. -/
theorem crlfAtView_lt (s : View) (i : Nat) (h : crlfAtView s i = true) :
    i + 1 < s.size := by
  have : viewGet? s (i + 1) = some 0x0A := ((crlfAtView_iff s i).mp h).2
  unfold viewGet? at this
  split at this
  · assumption
  · simp at this

/-! ## Frames -/

/-- A message body, as carried by `PUB` and `MSG`.

`replyTo` is the subject a responder is expected to answer on; it is present
only when the publisher asked for an answer. -/
structure Msg where
  /-- The subject the message was published on. -/
  subject : View
  /-- The subscription id the message is delivered against. -/
  sid : View
  /-- The subject to answer on, when the publisher asked for one. -/
  replyTo : Option View := none
  /-- The message body, as a view. -/
  payload : View := default
  deriving Repr, Inhabited, BEq

/-- A message carrying a header block, as carried by `HPUB` and `HMSG`.

`header` and `payload` are kept apart; the wire only ever gives their sizes,
which is why the decoder cuts the body at the header size it read. -/
structure HMsg where
  /-- The subject the message was published on. -/
  subject : View
  /-- The subscription id the message is delivered against. -/
  sid : View
  /-- The subject to answer on, when the publisher asked for one. -/
  replyTo : Option View := none
  /-- The header block, as a view, including the trailing blank line. -/
  header : View := default
  /-- The message body, as a view. -/
  payload : View := default
  deriving Repr, Inhabited, BEq

/-- A frame the server sends to a client.

The derived `BEq` compares a message's fields as views, and `ByteSlice`'s
comparison copies each view it compares.  It is a check-suite and kernel-witness
aid: no decode, receive or delivery path compares frames. -/
inductive ServerMessage where
  /-- The greeting a server sends as soon as a client connects; the JSON text is
  passed through unparsed. -/
  | info (json : String)
  /-- A message delivered against a subscription. -/
  | msg (m : Msg)
  /-- A message with a header block delivered against a subscription. -/
  | hmsg (m : HMsg)
  /-- The server accepted the preceding command. -/
  | ok
  /-- The server rejected something; the text is the server's own wording. -/
  | err (message : String)
  /-- The server wants a `PONG`. -/
  | ping
  /-- The server answered a `PING`. -/
  | pong
  deriving Repr, Inhabited, BEq

/-- A command a client sends to a server. -/
inductive ClientCommand where
  /-- `CONNECT`, whose options object is passed through as JSON text: the
  protocol does not constrain the client to the fields this library knows. -/
  | connect (options : String)
  /-- `PUB`, without a reply subject. -/
  | pub (subject : String) (replyTo : Option String) (payload : Bytes)
  /-- `HPUB`, with a header block. -/
  | hpub (subject : String) (replyTo : Option String) (header : Bytes) (payload : Bytes)
  /-- `SUB`, optionally joining a queue group. -/
  | sub (subject : String) (queueGroup : Option String) (sid : String)
  /-- `UNSUB`, optionally with the delivered-message count that closes the
  subscription by itself. -/
  | unsub (sid : String) (maxMsgs : Option Nat)
  /-- `PING`. -/
  | ping
  /-- `PONG`. -/
  | pong
  deriving Repr, BEq

/-! ## Encoding -/

/-- `\r\n`, the terminator of every header line and of every message body. -/
def crlf : Bytes := "\r\n".toUTF8

/-- The `PUB`/`HPUB`/`SUB` field list for an optional reply subject or queue
group: a space and the value, or nothing. -/
def optionalField : Option String → String
  | none => ""
  | some value => " " ++ value

/-- Encode one client command as it goes on the wire. -/
def encode (command : ClientCommand) : Bytes :=
  match command with
  | .connect options =>
    ("CONNECT " ++ options ++ "\r\n").toUTF8
  | .pub subject replyTo payload =>
    ("PUB " ++ subject ++ optionalField replyTo ++ " " ++ toString payload.size ++ "\r\n").toUTF8
      ++ payload ++ crlf
  | .hpub subject replyTo header payload =>
    let total := header.size + payload.size
    ("HPUB " ++ subject ++ optionalField replyTo ++ " " ++ toString header.size ++ " "
      ++ toString total ++ "\r\n").toUTF8
      ++ header ++ payload ++ crlf
  | .sub subject queueGroup sid =>
    ("SUB " ++ subject ++ optionalField queueGroup ++ " " ++ sid ++ "\r\n").toUTF8
  | .unsub sid maxMsgs =>
    let limit := match maxMsgs with
      | none => ""
      | some n => " " ++ toString n
    ("UNSUB " ++ sid ++ limit ++ "\r\n").toUTF8
  | .ping => "PING\r\n".toUTF8
  | .pong => "PONG\r\n".toUTF8

/-! ## Decoding -/

/-- Compare the bytes of `text` and `pre` from `i` for `n` more bytes.

The recursion is structural on `n`, so a comparison of concrete strings reduces
in the kernel rather than getting stuck in a well-founded loop. -/
def hasPrefixFrom (text pre : Bytes) : Nat → Nat → Bool
  | _, 0 => true
  | i, n + 1 => (byte? text i == byte? pre i) && hasPrefixFrom text pre (i + 1) n

/-- Whether `text` begins with `pre`.

UTF-8 is prefix-free, so comparing the encodings' leading bytes is the codepoint
prefix test `String.startsWith` means.  The comparison allocates only the two
`toUTF8` views and is otherwise a byte loop, so it reduces in the kernel for
concrete strings. -/
def hasPrefix (text pre : String) : Bool :=
  let textBytes := text.toUTF8
  let preBytes := pre.toUTF8
  if preBytes.size ≤ textBytes.size then
    hasPrefixFrom textBytes preBytes 0 preBytes.size
  else
    false

/-- Whether the first `n` bytes of `buf` include `byte`. -/
def hasByteFrom (buf : Bytes) (byte : UInt8) : Nat → Nat → Bool
  | _, 0 => false
  | i, n + 1 => (byte? buf i == some byte) || hasByteFrom buf byte (i + 1) n

/-- Whether `buf` holds `byte`.

This is the byte-level test behind the reader's "no escape" check: it reduces in
the kernel, where `String.contains` does not. -/
def hasByte (buf : Bytes) (byte : UInt8) : Bool :=
  hasByteFrom buf byte 0 buf.size

/-- Whether the two bytes at `i` are `\r\n`.

This is total: an index whose second byte is outside the buffer reads as `false`
rather than panicking, which is what the former `get!` version did.  No caller
depended on the panic — `takeBody` only reaches this after checking that `n + 2`
bytes are present — and `crlfAt_lt` recovers the bound from a `true` result, so
the decoder's slices still know their indices are in bounds. -/
def crlfAt (buf : Bytes) (i : Nat) : Bool :=
  byte? buf i == some 0x0D && byte? buf (i + 1) == some 0x0A

/-- `crlfAt` holds exactly when the buffer's bytes at `i` and `i + 1` are CR and
LF, which also says both indices are in bounds. -/
theorem crlfAt_iff (buf : Bytes) (i : Nat) :
    crlfAt buf i = true ↔ byte? buf i = some 0x0D ∧ byte? buf (i + 1) = some 0x0A := by
  simp [crlfAt, Bool.and_eq_true, beq_iff_eq]

/-- A CRLF at `i` puts `i + 1` inside the buffer. -/
theorem crlfAt_lt (buf : Bytes) (i : Nat) (h : crlfAt buf i = true) : i + 1 < buf.size :=
  byte?_isSome ((crlfAt_iff buf i).mp h).2

/-- Index of the `\r` that ends the line beginning at `start`, when the buffer
already holds all of it.  `none` means the line is not complete yet.

The scan only tests a pair of bytes when the guard has put both of them inside
the buffer, so every read it makes is in bounds. -/
def lineEnd? (buf : Bytes) (start : Nat := 0) : Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i + 1 < buf.size then
      if crlfAt buf i then some i else go (i + 1)
    else
      none
  go start

/-- A header line as text.  Subjects, subscription ids and lengths are ASCII; a
line that is not UTF-8 cannot be one of them. -/
def toLine (buf : Bytes) : Except String String :=
  match String.fromUTF8? buf with
  | some line => .ok line
  | none => .error "header line is not valid UTF-8"

/-- The decimal value of `buf`'s bytes from `i` over `n` more bytes, when every
one of them is an ASCII digit; `none` otherwise.

The recursion is structural on `n`, so a concrete field reduces in the kernel,
where `String.toNat?` does not: a frame's count and an `INFO` number are read by
the same byte loop rather than a well-founded scan. -/
def decimalFrom (buf : Bytes) (acc : Nat) : Nat → Nat → Option Nat
  | _, 0 => some acc
  | i, n + 1 =>
    match byte? buf i with
    | none => none
    | some byte =>
      if 0x30 ≤ byte && byte ≤ 0x39 then
        decimalFrom buf (acc * 10 + (byte.toNat - 0x30)) (i + 1) n
      else
        none

/-- The natural number `text` spells in decimal digits, if it spells one.  The
empty string is not a number, and every other accepted input is a run of ASCII
digits.

This is narrower than `String.toNat?` in one respect: Lean's parser also accepts
`_` as a digit separator (`"1_0".toNat? = some 10`), while this scan refuses it.
A JSON number carries no separators and the server sends plain digits, so a `_`
is refused rather than read as part of a number. -/
def decimalNat? (text : String) : Option Nat :=
  let buf := text.toUTF8
  if buf.size = 0 then none else decimalFrom buf 0 0 buf.size

/-- A decimal field, as `MSG`, `HMSG` and `UNSUB` carry their counts.

The scan is the one `Nats.Info` reads JSON numbers with, and it likewise refuses
`String.toNat?`'s `_` digit separator: a count on the wire is plain decimal
digits, so `"1_0"` is not a length. -/
def parseNat (field : String) : Except String Nat :=
  match decimalNat? field with
  | some n => .ok n
  | none => .error s!"expected a decimal length, got {repr field}"

/-- Take a body of `n` bytes from the front of `rest`, together with the
remainder after its terminating `\r\n`.

`none` means `rest` does not hold the whole body yet; an error means the bytes
where the terminator belongs are not `\r\n`, so no further byte can fix it.

This imposes no maximum body size: a declared length larger than the buffer
simply waits for more bytes.  A transport that reads from a peer must bound the
buffer itself, because the length comes from the peer. -/
def takeBody (rest : Bytes) (n : Nat) : Except String (Option (Bytes × Bytes)) :=
  if rest.size < n + 2 then
    .ok none
  else if !(crlfAt rest n) then
    .error s!"body of {n} bytes is not terminated by CRLF"
  else
    .ok (some (rest.extract 0 n, rest.extract (n + 2) rest.size))

/-- A prefix slice is as long as the prefix, when the buffer holds at least that
much. -/
theorem size_extract_zero {buf : Bytes} {n : Nat} (h : n ≤ buf.size) :
    (buf.extract 0 n).size = n := by
  simp [ByteArray.size_extract, h]

/-- `takeBody` hands back exactly `n` bytes: it refuses a buffer shorter than
`n + 2` before it slices. -/
theorem takeBody_body_size {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) : body.size = n := by
  unfold takeBody at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · simp only [Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, -⟩ := h
      exact size_extract_zero (by omega)

/-- The buffered bytes `takeBody` leaves after a body are the rest of the buffer
after the body and its terminator, so a caller can account for every byte it
handed over. -/
theorem takeBody_tail_size {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) : tail.size = rest.size - (n + 2) := by
  unfold takeBody at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · simp only [Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨-, rfl⟩ := h
      simp [ByteArray.size_extract]

/-- A body taken from a buffer needed its terminator to be present, so both of
the slices `takeBody` makes are inside the buffer. -/
theorem takeBody_bounds {rest tail body : Bytes} {n : Nat}
    (h : takeBody rest n = .ok (some (body, tail))) : n + 2 ≤ rest.size := by
  unfold takeBody at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · omega

/-- The text of an `-ERR` frame: the server quotes it in single quotes, and the
quotes are not part of the message. -/
def errorText (line : String) : String :=
  let rest := (line.drop "-ERR".length).toString
  let rest := if rest.startsWith " " then (rest.drop 1).toString else rest
  let rest := if rest.startsWith "'" then (rest.drop 1).toString else rest
  if rest.endsWith "'" then (rest.dropEnd 1).toString else rest

/-- Decode one frame from the front of `buf`.

`some (frame, rest)` is a whole frame and the bytes after it; `none` means `buf`
may still become a frame once more bytes arrive; an error means the front of
`buf` cannot be a frame at all, which is a protocol violation a caller must not
retry past. -/
def decode (buf : Bytes) : Except String (Option (ServerMessage × Bytes)) := do
  let some eol ← pure (lineEnd? buf) | return none
  let line ← toLine (buf.extract 0 eol)
  let rest := buf.extract (eol + 2) buf.size
  if line == "PING" then
    return some (.ping, rest)
  else if line == "PONG" then
    return some (.pong, rest)
  else if line == "+OK" then
    return some (.ok, rest)
  else if hasPrefix line "-ERR" then
    return some (.err (errorText line), rest)
  else if hasPrefix line "INFO " then
    return some (.info (line.drop "INFO ".length).toString, rest)
  else
    match line.splitOn " " with
    | ["MSG", subject, sid, sizeField] =>
      let n ← parseNat sizeField
      let some (payload, rest) ← takeBody rest n | return none
      return some (.msg { subject := viewOfString subject, sid := viewOfString sid,
                          payload := viewOfBytes payload }, rest)
    | ["MSG", subject, sid, replyTo, sizeField] =>
      let n ← parseNat sizeField
      let some (payload, rest) ← takeBody rest n | return none
      return some (.msg { subject := viewOfString subject, sid := viewOfString sid,
                          replyTo := some (viewOfString replyTo),
                          payload := viewOfBytes payload }, rest)
    | ["HMSG", subject, sid, headerField, totalField] =>
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let some (body, rest) ← takeBody rest totalSize | return none
      return some (.hmsg { subject := viewOfString subject, sid := viewOfString sid,
                           header := viewOfBytes (body.extract 0 headerSize),
                           payload := viewOfBytes (body.extract headerSize totalSize) }, rest)
    | ["HMSG", subject, sid, replyTo, headerField, totalField] =>
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let some (body, rest) ← takeBody rest totalSize | return none
      return some (.hmsg { subject := viewOfString subject, sid := viewOfString sid,
                           replyTo := some (viewOfString replyTo),
                           header := viewOfBytes (body.extract 0 headerSize),
                           payload := viewOfBytes (body.extract headerSize totalSize) }, rest)
    | _ =>
      throw s!"unknown or malformed frame: {repr line}"

/-- Decode one frame from the front of a view.

This is the decoder the receive path runs.  It scans the view by offsets: the
header line and the body are subviews and every field the frame names is a
subview of the line.  A completed `MSG` or `HMSG` copies its whole frame once,
before the message is constructed, and its subject, sid, reply subject, header
block and payload are views of that copy; moving them onto the copy makes no
further copy, and nothing is copied for an incomplete, malformed or control
frame.  The undecoded remainder is a view of the read, so it stays in the
receive buffer.

The grammar is the reference decoder's: `PING`, `PONG` and `+OK` exactly,
`-ERR` and `INFO ` by byte prefix, and one space-separated field list for `MSG`
and `HMSG`.  A header line that is not valid UTF-8 is refused with the same
error `Nats.Wire.decode` reports; the check scans the view and allocates
nothing.  Text-bearing frames (`-ERR`, `INFO`, and the diagnostic for an
unknown frame) are the only places a line becomes a `String`, because the model
carries those as text.

`some (frame, rest)` is a whole frame and the view after it; `none` means the
view may still become a frame; an error means the front of the view cannot be a
frame at all.  The remainder carries a proof that it is strictly shorter than
the view it was decoded from: every frame consumes at least the two bytes of its
header line's terminator.  That bound is what lets the receive splitter recurse
on the view's size, and it is discharged at each return here rather than by
inverting the decoder later. -/
def decodeSlice (s : View) :
    Except String (Option (ServerMessage × {rest : View // rest.size < s.size})) := do
  match heol : lineEndView? s with
  | none => return none
  | some eol =>
    have hbound : eol + 2 ≤ s.size := by
      have := lineEndView?_read_bound heol
      omega
    let line := viewRange s 0 eol
    let rest := viewRange s (eol + 2) s.size
    have hrest : rest.size < s.size := by
      rw [viewRange_size]
      simp only [Nat.min_self, Nat.min_eq_left hbound]
      omega
    if !validUTF8View line then
      throw "header line is not valid UTF-8"
    let malformed :
        Unit → Except String (Option (ServerMessage × {rest : View // rest.size < s.size})) :=
      fun _ =>
        match viewText? line with
        | some text => throw s!"unknown or malformed frame: {repr text}"
        | none => throw "header line is not valid UTF-8"
    if viewEqString line "PING" then
      return some (.ping, ⟨rest, hrest⟩)
    else if viewEqString line "PONG" then
      return some (.pong, ⟨rest, hrest⟩)
    else if viewEqString line "+OK" then
      return some (.ok, ⟨rest, hrest⟩)
    else if viewPrefixString line "-ERR" then
      match viewText? line with
      | some text => return some (.err (errorText text), ⟨rest, hrest⟩)
      | none => throw "header line is not valid UTF-8"
    else if viewPrefixString line "INFO " then
      match viewText? line with
      | some text => return some (.info (text.drop "INFO ".length).toString, ⟨rest, hrest⟩)
      | none => throw "header line is not valid UTF-8"
    else
      match viewFields line with
      | [op, subject, sid, sizeField] =>
        if !viewEqString op "MSG" then malformed ()
        else
          let n ← parseNatView sizeField
          match takeBodyView rest n with
          | .error message => throw message
          | .ok none => return none
          | .ok (some (payload, tail)) =>
            let owner := ownFrame s (eol + 2 + n + 2)
            return some (.msg { subject := rebase owner s subject,
                                sid := rebase owner s sid,
                                payload := rebase owner s payload },
              ⟨tail.1, by
                have h1 := tail.2
                have h2 := viewRange_full_size_le s (eol + 2)
                omega⟩)
      | [op, subject, sid, replyTo, sizeField] =>
        if viewEqString op "MSG" then
          let n ← parseNatView sizeField
          match takeBodyView rest n with
          | .error message => throw message
          | .ok none => return none
          | .ok (some (payload, tail)) =>
            let owner := ownFrame s (eol + 2 + n + 2)
            return some (.msg { subject := rebase owner s subject,
                                sid := rebase owner s sid,
                                replyTo := some (rebase owner s replyTo),
                                payload := rebase owner s payload },
              ⟨tail.1, by
                have h1 := tail.2
                have h2 := viewRange_full_size_le s (eol + 2)
                omega⟩)
        else if viewEqString op "HMSG" then
          let headerSize ← parseNatView replyTo
          let totalSize ← parseNatView sizeField
          if totalSize < headerSize then
            throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
          match takeBodyView rest totalSize with
          | .error message => throw message
          | .ok none => return none
          | .ok (some (body, tail)) =>
            let owner := ownFrame s (eol + 2 + totalSize + 2)
            return some (.hmsg { subject := rebase owner s subject,
                                 sid := rebase owner s sid,
                                 header := rebase owner s (viewRange body 0 headerSize),
                                 payload := rebase owner s (viewRange body headerSize totalSize) },
              ⟨tail.1, by
                have h1 := tail.2
                have h2 := viewRange_full_size_le s (eol + 2)
                omega⟩)
        else malformed ()
      | [op, subject, sid, replyTo, headerField, totalField] =>
        if !viewEqString op "HMSG" then malformed ()
        else
          let headerSize ← parseNatView headerField
          let totalSize ← parseNatView totalField
          if totalSize < headerSize then
            throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
          match takeBodyView rest totalSize with
          | .error message => throw message
          | .ok none => return none
          | .ok (some (body, tail)) =>
            let owner := ownFrame s (eol + 2 + totalSize + 2)
            return some (.hmsg { subject := rebase owner s subject,
                                 sid := rebase owner s sid,
                                 replyTo := some (rebase owner s replyTo),
                                 header := rebase owner s (viewRange body 0 headerSize),
                                 payload := rebase owner s (viewRange body headerSize totalSize) },
              ⟨tail.1, by
                have h1 := tail.2
                have h2 := viewRange_full_size_le s (eol + 2)
                omega⟩)
      | _ => malformed ()

/-! ## The grown receive buffer

A read is appended to the bytes of a frame that has not completed yet, and a
frame that spans several reads must not make every read copy the whole pending
prefix.  `Buffer` keeps one byte array, the live window `[start, stop)` in it,
and appends a read to the window's tail: when the window is the array's whole
tail the read is pushed onto the array, and otherwise only the live suffix is
carried forward, so the consumed prefix is never copied.  `view` is the window
as a `ByteSlice`, which is what the decoder scans. -/

/-- A grown receive buffer: a byte array and the live window in it. -/
structure Buffer where
  /-- The array the window lives in. -/
  data : Bytes := ByteArray.empty
  /-- The first live byte. -/
  start : Nat := 0
  /-- One past the last live byte. -/
  stop : Nat := 0
  deriving Repr, Inhabited, BEq

/-- The live window as a view. -/
def Buffer.view (buffer : Buffer) : View :=
  buffer.data.toByteSlice buffer.start buffer.stop

/-- An empty receive buffer. -/
def Buffer.empty : Buffer := {}

/-- A buffer holding exactly these bytes. -/
def Buffer.ofBytes (bytes : Bytes) : Buffer :=
  { data := bytes, start := 0, stop := bytes.size }

/-- A buffer whose live window is this view, sharing the view's array. -/
def Buffer.ofView (view : View) : Buffer :=
  { data := view.byteArray, start := view.start, stop := view.stop }

/-- The live bytes of a buffer, copied out.  Diagnostics and checks use this;
the decoder reads `Buffer.view` instead. -/
def Buffer.toBytes (buffer : Buffer) : Bytes :=
  buffer.view.toByteArray

/-- Append a read to the buffer's tail.

When the live window already ends the array, the read is pushed onto the array
itself, so an accumulating frame is not copied again per read.  When consumed
bytes precede the window, only the live suffix is carried forward into the new
array, so the dead prefix is dropped rather than copied. -/
def Buffer.append (buffer : Buffer) (bytes : Bytes) : Buffer :=
  let base :=
    if buffer.start = 0 && buffer.stop = buffer.data.size then
      buffer.data
    else
      buffer.data.extract buffer.start buffer.stop
  let data := bytes.foldl (fun acc byte => acc.push byte) base
  { data, start := 0, stop := data.size }

end Wire
end Nats
