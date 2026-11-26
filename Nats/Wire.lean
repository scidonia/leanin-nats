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

namespace Nats
namespace Wire

/-- Bytes on the wire. -/
abbrev Bytes := ByteArray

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

/-! ## Frames -/

/-- A message body, as carried by `PUB` and `MSG`.

`replyTo` is the subject a responder is expected to answer on; it is present
only when the publisher asked for an answer. -/
structure Msg where
  /-- The subject the message was published on. -/
  subject : String
  /-- The subscription id the message is delivered against. -/
  sid : String
  /-- The subject to answer on, when the publisher asked for one. -/
  replyTo : Option String := none
  /-- The message body, in bytes. -/
  payload : Bytes := default
  deriving Repr, Inhabited, BEq

/-- A message carrying a header block, as carried by `HPUB` and `HMSG`.

`header` and `payload` are kept apart; the wire only ever gives their sizes,
which is why the decoder cuts the body at the header size it read. -/
structure HMsg where
  /-- The subject the message was published on. -/
  subject : String
  /-- The subscription id the message is delivered against. -/
  sid : String
  /-- The subject to answer on, when the publisher asked for one. -/
  replyTo : Option String := none
  /-- The header block, in bytes, including the trailing blank line. -/
  header : Bytes := default
  /-- The message body, in bytes. -/
  payload : Bytes := default
  deriving Repr, Inhabited, BEq

/-- A frame the server sends to a client. -/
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
      return some (.msg { subject, sid, payload }, rest)
    | ["MSG", subject, sid, replyTo, sizeField] =>
      let n ← parseNat sizeField
      let some (payload, rest) ← takeBody rest n | return none
      return some (.msg { subject, sid, replyTo := some replyTo, payload }, rest)
    | ["HMSG", subject, sid, headerField, totalField] =>
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let some (body, rest) ← takeBody rest totalSize | return none
      return some (.hmsg { subject, sid, header := body.extract 0 headerSize,
                           payload := body.extract headerSize totalSize }, rest)
    | ["HMSG", subject, sid, replyTo, headerField, totalField] =>
      let headerSize ← parseNat headerField
      let totalSize ← parseNat totalField
      if totalSize < headerSize then
        throw s!"HMSG body of {totalSize} bytes is shorter than its {headerSize}-byte header"
      let some (body, rest) ← takeBody rest totalSize | return none
      return some (.hmsg { subject, sid, replyTo := some replyTo,
                           header := body.extract 0 headerSize,
                           payload := body.extract headerSize totalSize }, rest)
    | _ =>
      throw s!"unknown or malformed frame: {repr line}"

end Wire
end Nats
