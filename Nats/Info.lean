/-
  The `INFO` frame's fields.

  A server sends `INFO` as its first frame, and again when something about it
  changes.  The object holds the options a client has to respect: whether the
  server requires authentication, whether it requires TLS, whether it accepts
  headers, the largest payload it accepts, and — when it authenticates with
  JWTs — the nonce the client signs.

  This is a reader of that one object, not a JSON parser: the values the client
  reads are strings, numbers, booleans and the `connect_urls` array at the
  object's top level, and a member the client does not know is skipped whole.
  That skipping is load-bearing — an unknown array member and a nested object
  are legal JSON — so a lookup that searched the text for `"max_payload"` would
  read a value that belongs to some other member.  `connect_urls` itself is read
  as data: a top-level array of `"host:port"` strings carried in
  `Info.connectUrls`.  The core never dials or follows an advertised address;
  that is for a transport to decide.

  Strictness is deliberate and one-directional: a member the client does not
  know is ignored, because the server's options object grows between releases,
  while a known member with the wrong type or an object that is not well formed
  is an error, because dereferencing it would silently put a wrong number in
  `CONNECT`.
-/
import Nats.Wire

namespace Nats
namespace Info

open Nats.Wire

/-! ## Scanning -/

/-- JSON's insignificant whitespace. -/
def isSpace (byte : UInt8) : Bool :=
  byte == 0x20 || byte == 0x09 || byte == 0x0A || byte == 0x0D

/-- The first index at or after `i` that is not whitespace.  Every step consumes
a byte, so the scan terminates by `buf.size - i` rather than by being partial. -/
def skipSpace (buf : Bytes) (i : Nat) : Nat :=
  let rec go (j : Nat) : Nat :=
    if j < buf.size then
      if isSpace (buf.get! j) then go (j + 1) else j
    else
      j
  termination_by buf.size - j
  decreasing_by omega
  go i

/-- The whitespace scan never moves backwards, so a caller that needs to know
the scan advanced has a bound. -/
theorem skipSpace_ge (buf : Bytes) (i : Nat) : i ≤ skipSpace buf i := by
  unfold skipSpace
  induction hk : buf.size - i using Nat.strongRecOn generalizing i with
  | _ m ih =>
    rw [skipSpace.go.eq_1]
    split
    · split
      · exact Nat.le_trans (Nat.le_succ i)
          (ih (buf.size - (i + 1)) (by omega) (i + 1) rfl)
      · exact Nat.le_refl i
    · exact Nat.le_refl i

/-- The index after the string that starts at `i`, which must be `"`.

A backslash escapes the byte after it, which is all the scan needs: it is what
keeps `\"` from being read as the closing quote.  The scan does not interpret
`\u` escapes, and `decodeString` refuses them rather than guessing. -/
def skipString (buf : Bytes) (i : Nat) : Option Nat :=
  if i < buf.size && buf.get! i == 0x22 then
    let rec go (j : Nat) : Option Nat :=
      if j ≥ buf.size then
        none
      else
        let byte := buf.get! j
        if byte == 0x5C then
          go (j + 2)
        else if byte == 0x22 then
          some (j + 1)
        else
          go (j + 1)
    go (i + 1)
  else
    none

/-- A successful string scan ends after the opening quote. -/
theorem skipString_go_gt (buf : Bytes) : ∀ (j k : Nat), skipString.go buf j = some k → j < k := by
  intro j
  induction hk : buf.size - j using Nat.strongRecOn generalizing j with
  | _ m ih =>
    intro k h
    rw [skipString.go.eq_1] at h
    dsimp only at h
    split at h
    case isTrue hge => simp at h
    case isFalse hlt =>
      split at h
      case isTrue hbs =>
        have := ih (buf.size - (j + 2)) (by omega) (j + 2) rfl k h
        omega
      case isFalse hbs =>
        split at h
        case isTrue hq => simp only [Option.some.injEq] at h; omega
        case isFalse hq =>
          have := ih (buf.size - (j + 1)) (by omega) (j + 1) rfl k h
          omega

/-- A successful string scan never ends past the buffer. -/
theorem skipString_go_le (buf : Bytes) : ∀ (j k : Nat), skipString.go buf j = some k → k ≤ buf.size := by
  intro j
  induction hk : buf.size - j using Nat.strongRecOn generalizing j with
  | _ m ih =>
    intro k h
    rw [skipString.go.eq_1] at h
    dsimp only at h
    split at h
    case isTrue hge => simp at h
    case isFalse hlt =>
      split at h
      case isTrue hbs => exact ih (buf.size - (j + 2)) (by omega) (j + 2) rfl k h
      case isFalse hbs =>
        split at h
        case isTrue hq => simp only [Option.some.injEq] at h; omega
        case isFalse hq => exact ih (buf.size - (j + 1)) (by omega) (j + 1) rfl k h

/-- The index after a string is past its opening quote. -/
theorem skipString_gt {buf : Bytes} {i j : Nat} (h : skipString buf i = some j) : i < j := by
  unfold skipString at h
  split at h
  · have := skipString_go_gt buf (i + 1) j h
    omega
  · simp at h

/-- A string scan never reports an index past the buffer. -/
theorem skipString_le {buf : Bytes} {i j : Nat} (h : skipString buf i = some j) : j ≤ buf.size := by
  unfold skipString at h
  split at h
  · exact skipString_go_le buf (i + 1) j h
  · simp at h

/-- The index after the JSON value that starts at `i`.

Strings end at their closing quote; arrays and objects are balanced, with
strings inside them skipped; a number or literal ends at the first `,`, `]`, `}`
or whitespace.  The scans are over a byte buffer rather than over a structure
Lean can see shrink, so each nested scan is measured by `buf.size - j`: every
step moves the index past at least the byte it inspected. -/
def skipValue (buf : Bytes) (i : Nat) : Option Nat :=
  if i ≥ buf.size then
    none
  else
    let byte := buf.get! i
    if byte == 0x22 then
      skipString buf i
    else if byte == 0x5B || byte == 0x7B then
      let rec closed (j depth : Nat) : Option Nat :=
        if j ≥ buf.size then
          none
        else
          let byte := buf.get! j
          if byte == 0x22 then
            match _hstr : skipString buf j with
            | some k => closed k depth
            | none => none
          else if byte == 0x5B || byte == 0x7B then
            closed (j + 1) (depth + 1)
          else if byte == 0x5D || byte == 0x7D then
            if depth == 1 then some (j + 1) else closed (j + 1) (depth - 1)
          else
            closed (j + 1) depth
      termination_by buf.size - j
      decreasing_by
        all_goals first
          | omega
          | (have := skipString_gt _hstr; omega)
      closed (i + 1) 1
    else
      let rec scalar (j : Nat) : Nat :=
        if j ≥ buf.size then
          j
        else
          let byte := buf.get! j
          if byte == 0x2C || byte == 0x5D || byte == 0x7D || isSpace byte then j
          else scalar (j + 1)
      termination_by buf.size - j
      decreasing_by omega
      some (scalar i)

/-- The bracket scan only moves forward: a value it closes ends past the
position it started at. -/
theorem skipValue_closed_gt (buf : Bytes) : ∀ (j depth k : Nat),
    skipValue.closed buf j depth = some k → j < k := by
  intro j
  induction hk : buf.size - j using Nat.strongRecOn generalizing j with
  | _ m ih =>
    intro depth k h
    rw [skipValue.closed.eq_1] at h
    dsimp only at h
    split at h
    · simp at h
    · split at h
      · split at h
        · rename_i k' hstr
          have hgt : j < k' := skipString_gt hstr
          have := ih (buf.size - k') (by omega) k' rfl depth k h
          omega
        · simp at h
      · split at h
        · have := ih (buf.size - (j + 1)) (by omega) (j + 1) rfl _ k h
          omega
        · split at h
          · split at h
            · simp only [Option.some.injEq] at h
              omega
            · have := ih (buf.size - (j + 1)) (by omega) (j + 1) rfl _ k h
              omega
          · have := ih (buf.size - (j + 1)) (by omega) (j + 1) rfl _ k h
            omega

/-- The scalar scan never moves backwards. -/
theorem skipValue_scalar_ge (buf : Bytes) : ∀ j, j ≤ skipValue.scalar buf j := by
  intro j
  induction hk : buf.size - j using Nat.strongRecOn generalizing j with
  | _ m ih =>
    rw [skipValue.scalar.eq_1]
    dsimp only
    split
    · exact Nat.le_refl j
    · split
      · exact Nat.le_refl j
      · have := ih (buf.size - (j + 1)) (by omega) (j + 1) rfl
        omega

/-- The value scan never moves backwards: a value that ends somewhere ends at or
after where it started. -/
theorem skipValue_ge {buf : Bytes} {i j : Nat} (h : skipValue buf i = some j) : i ≤ j := by
  unfold skipValue at h
  dsimp only at h
  split at h
  · simp at h
  · split at h
    · have := skipString_gt h
      omega
    · split at h
      · have := skipValue_closed_gt buf (i + 1) 1 j h
        omega
      · simp only [Option.some.injEq] at h
        have := skipValue_scalar_ge buf i
        omega

/-! ## Decoding one value -/

/-- A JSON string's value, from its raw text with the quotes included.

`INFO`'s own strings are identifiers, versions, host names and base64 nonces,
none of which need an escape.  A backslash here is refused rather than passed
through or decoded by guesswork. -/
def decodeString (raw : Bytes) : Except String String := do
  if raw.size < 2 || raw.get! 0 != 0x22 || raw.get! (raw.size - 1) != 0x22 then
    throw s!"INFO: expected a string, got {render raw}"
  let text ←
    match String.fromUTF8? (raw.extract 1 (raw.size - 1)) with
    | some text => pure text
    | none => throw s!"INFO: {render raw} is not valid UTF-8"
  if hasByte raw 0x5C then
    throw s!"INFO: the string {repr text} carries an escape, which this reader does not decode"
  return text

/-- A JSON number that is a natural, as `max_payload` and `proto` are.

The digits are read by `Nats.Wire.decimalNat?`, the same scan a frame's count
uses. -/
def decodeNat (raw : Bytes) : Except String Nat := do
  let text ←
    match String.fromUTF8? raw with
    | some text => pure text
    | none => throw s!"INFO: {render raw} is not valid UTF-8"
  match decimalNat? text with
  | some n => return n
  | none => throw s!"INFO: expected a number, got {repr text}"

/-- A JSON boolean. -/
def decodeBool (raw : Bytes) : Except String Bool :=
  match String.fromUTF8? raw with
  | some "true" => .ok true
  | some "false" => .ok false
  | some text => .error s!"INFO: expected a boolean, got {repr text}"
  | none => .error s!"INFO: {render raw} is not valid UTF-8"

/-- One or more remaining `connect_urls` strings, starting at `j` immediately
after the opening `'['` or a separating `','`, accumulating already-decoded
entries in `acc`.

Every recursive step consumes at least one byte past `j`, so termination is
measured by `buf.size - j`: the whitespace scan and the string scan both move
forward.  A string element is required here, so a `']'` where an element is
expected — including after a comma — is refused rather than closing the array.
The last element is followed by `']'` with nothing after it. -/
private def scanStringArray (buf : Bytes) (j : Nat) (acc : List String) :
    Except String (List String) := do
  let k := skipSpace buf j
  if k ≥ buf.size then
    throw "INFO: the connect_urls array is not closed"
  else
    match _hstr : skipString buf k with
    | none => throw s!"INFO: expected a string in connect_urls at byte {k}"
    | some afterStr => do
      let element ← decodeString (buf.extract k afterStr)
      let next := skipSpace buf afterStr
      if next ≥ buf.size then
        throw "INFO: the connect_urls array is not closed"
      else if buf.get! next == 0x2C then
        scanStringArray buf (next + 1) (element :: acc)
      else if buf.get! next == 0x5D then
        let after := skipSpace buf (next + 1)
        if after != buf.size then
          throw s!"INFO: bytes after the connect_urls array at {after}"
        return (element :: acc).reverse
      else
        throw s!"INFO: expected ',' or ']' in connect_urls at byte {next}"
termination_by buf.size - j
decreasing_by
  have hj : j ≤ k := skipSpace_ge buf j
  have hstr : k < afterStr := skipString_gt _hstr
  have hstrle : afterStr ≤ buf.size := skipString_le _hstr
  have hn : afterStr ≤ next := skipSpace_ge buf afterStr
  have hjlt : j < buf.size := Nat.lt_of_lt_of_le (Nat.lt_of_le_of_lt hj hstr) hstrle
  exact Nat.sub_lt_sub_left hjlt (by omega)

/-- The `connect_urls` array's entries, from its raw JSON text.

`connect_urls` is a top-level JSON array of `"host:port"` strings.  Whitespace
around the brackets, the entries and the separators is insignificant, the array
may be empty, and each entry is decoded by `decodeString`, so an escape is
refused here the same way it is refused in a field value.  A member that is not
an array of strings — a string, an object, a number, or an array holding a
non-string element — is an error rather than an empty list; a trailing comma,
a leading comma, a repeated comma and bytes after the closing bracket are
refused too. -/
def decodeStringArray (raw : Bytes) : Except String (List String) := do
  let start := skipSpace raw 0
  if start ≥ raw.size || raw.get! start != 0x5B then
    throw s!"INFO: expected a JSON array of strings, got {render raw}"
  let afterOpen := skipSpace raw (start + 1)
  if afterOpen < raw.size && raw.get! afterOpen == 0x5D then
    let after := skipSpace raw (afterOpen + 1)
    if after != raw.size then
      throw s!"INFO: bytes after the connect_urls array at {after}"
    return []
  else
    scanStringArray raw (start + 1) []

/-! ## The object -/

/-- What the client reads out of `INFO`.

A field the server omitted keeps its default, which is the protocol's own
reading: an absent `auth_required` is `false`, and an absent `max_payload` leaves
that limit unset. -/
structure Info where
  /-- The server's identifier, for correlating logs with a server. -/
  serverId : Option String := none
  /-- The server's version, as it reports it. -/
  version : Option String := none
  /-- The protocol generation: `1` means the server understands `HPUB`/`HMSG`. -/
  proto : Option Nat := none
  /-- The largest payload the server accepts, in bytes; a larger publish is
  refused by the server, so the client checks first. -/
  maxPayload : Option Nat := none
  /-- This connection's id on the server, which is what the server's log lines
  name it by. -/
  clientId : Option Nat := none
  /-- The nonce to sign when authenticating with a JWT. -/
  nonce : Option String := none
  /-- The server requires authentication. -/
  authRequired : Bool := false
  /-- The server requires TLS.  The machine itself speaks no TLS, so this can be
  answered only by a carrier that established verified TLS. -/
  tlsRequired : Bool := false
  /-- The server offers TLS. -/
  tlsAvailable : Bool := false
  /-- The server accepts headers, so `HPUB` and `HMSG` are available. -/
  headers : Bool := false
  /-- The server has JetStream enabled. -/
  jetstream : Bool := false
  /-- The addresses the server advertises in `connect_urls`, a top-level JSON
  array of `"host:port"` strings.  An absent member is `none`, an empty array is
  `some []`.  The list is carried as data; the core never dials or follows an
  advertised address. -/
  connectUrls : Option (List String) := none
  deriving Repr, Inhabited, BEq, DecidableEq

/-- The object's top-level members, in wire order, each with its value's raw
JSON text.  Nested arrays and objects are skipped whole.

Every member consumes at least the byte after the previous one — the key, the
value and the separating comma each move the scan forward — so the recursion is
measured by `buf.size - i`. -/
private def scanMembers (buf : Bytes) (i : Nat) (acc : List (String × Bytes)) :
    Except String (Nat × List (String × Bytes)) := do
  match _hkey : skipString buf i with
  | none => throw s!"INFO: expected a member name at byte {i}"
  | some afterKey => do
    let keyRaw := buf.extract i afterKey
    let colon := skipSpace buf afterKey
    if colon ≥ buf.size || buf.get! colon != 0x3A then
      throw s!"INFO: expected ':' after a member name at byte {colon}"
    let valueStart := skipSpace buf (colon + 1)
    match _hval : skipValue buf valueStart with
    | none => throw s!"INFO: the value of a member at byte {valueStart} is not terminated"
    | some afterValue => do
      let key ← decodeString keyRaw
      let acc := acc ++ [(key, buf.extract valueStart afterValue)]
      let next := skipSpace buf afterValue
      if next ≥ buf.size then
        throw "INFO: the object is not closed"
      else if buf.get! next == 0x7D then
        return (next + 1, acc)
      else if buf.get! next == 0x2C then
        scanMembers buf (skipSpace buf (next + 1)) acc
      else
        throw s!"INFO: expected ',' or '}}' at byte {next}"
termination_by buf.size - i
decreasing_by
  have hk : i < afterKey := skipString_gt _hkey
  have hkle : afterKey ≤ buf.size := skipString_le _hkey
  have hc : afterKey ≤ colon := skipSpace_ge buf afterKey
  have hv : colon + 1 ≤ valueStart := skipSpace_ge buf (colon + 1)
  have hvalge : valueStart ≤ afterValue := skipValue_ge _hval
  have hn : afterValue ≤ next := skipSpace_ge buf afterValue
  have hn2 : next + 1 ≤ skipSpace buf (next + 1) := skipSpace_ge buf (next + 1)
  have hinew : i < skipSpace buf (next + 1) := by omega
  have hisize : i < buf.size := Nat.lt_of_lt_of_le hk hkle
  exact Nat.sub_lt_sub_left hisize hinew

/-- The members of the JSON object `buf` spans, with nothing after it. -/
def members (buf : Bytes) : Except String (List (String × Bytes)) := do
  let start := skipSpace buf 0
  if start ≥ buf.size || buf.get! start != 0x7B then
    throw s!"INFO: expected a JSON object, got {render (buf.extract start buf.size)}"
  let afterOpen := skipSpace buf (start + 1)
  if afterOpen < buf.size && buf.get! afterOpen == 0x7D then
    let afterClose := skipSpace buf (afterOpen + 1)
    if afterClose != buf.size then
      throw s!"INFO: bytes after the object at {afterClose}"
    return []
  else
    let scanned ← scanMembers buf afterOpen []
    let afterClose := skipSpace buf scanned.1
    let members := scanned.2
    if afterClose != buf.size then
      throw s!"INFO: bytes after the object at {afterClose}"
    return members

/-- Read the fields the client acts on out of the object's members.

A member this client does not know is dropped: the object grows between server
releases, and refusing an unknown key would break on the next one. -/
def ofMembers (members : List (String × Bytes)) : Except String Info :=
  members.foldlM
    (fun info member =>
      match member with
      | ("server_id", value) => return { info with serverId := some (← decodeString value) }
      | ("version", value) => return { info with version := some (← decodeString value) }
      | ("proto", value) => return { info with proto := some (← decodeNat value) }
      | ("max_payload", value) => return { info with maxPayload := some (← decodeNat value) }
      | ("client_id", value) => return { info with clientId := some (← decodeNat value) }
      | ("nonce", value) => return { info with nonce := some (← decodeString value) }
      | ("auth_required", value) => return { info with authRequired := ← decodeBool value }
      | ("tls_required", value) => return { info with tlsRequired := ← decodeBool value }
      | ("tls_available", value) => return { info with tlsAvailable := ← decodeBool value }
      | ("headers", value) => return { info with headers := ← decodeBool value }
      | ("jetstream", value) => return { info with jetstream := ← decodeBool value }
      | ("connect_urls", value) => return { info with connectUrls := some (← decodeStringArray value) }
      | _ => return info)
    {}

/-- Read an `INFO` frame's options object. -/
def parse (options : Bytes) : Except String Info := do
  ofMembers (← members options)

end Info
end Nats
