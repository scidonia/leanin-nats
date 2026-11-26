/-
  The `INFO` frame's fields.

  A server sends `INFO` as its first frame, and again when something about it
  changes.  The object holds the options a client has to respect: whether the
  server requires authentication, whether it requires TLS, whether it accepts
  headers, the largest payload it accepts, and — when it authenticates with
  JWTs — the nonce the client signs.

  This is a reader of that one object, not a JSON parser: the values the client
  reads are strings, numbers and booleans at the object's top level, and a
  member the client does not know is skipped whole.  That skipping is
  load-bearing — `connect_urls` is an array and a nested object is legal JSON —
  so a lookup that searched the text for `"max_payload"` would read a value that
  belongs to some other member.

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

/-- The first index at or after `i` that is not whitespace. -/
partial def skipSpace (buf : Bytes) (i : Nat) : Nat :=
  let rec go (j : Nat) : Nat :=
    if j < buf.size && isSpace (buf.get! j) then go (j + 1) else j
  go i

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

/-- The index after the JSON value that starts at `i`.

Strings end at their closing quote; arrays and objects are balanced, with
strings inside them skipped; a number or literal ends at the first `,`, `]`, `}`
or whitespace.  `partial` because the scan is over a byte buffer rather than
over a structure Lean can see shrink. -/
partial def skipValue (buf : Bytes) (i : Nat) : Option Nat :=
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
            match skipString buf j with
            | some k => closed k depth
            | none => none
          else if byte == 0x5B || byte == 0x7B then
            closed (j + 1) (depth + 1)
          else if byte == 0x5D || byte == 0x7D then
            if depth == 1 then some (j + 1) else closed (j + 1) (depth - 1)
          else
            closed (j + 1) depth
      closed (i + 1) 1
    else
      let rec scalar (j : Nat) : Nat :=
        if j ≥ buf.size then
          j
        else
          let byte := buf.get! j
          if byte == 0x2C || byte == 0x5D || byte == 0x7D || isSpace byte then j
          else scalar (j + 1)
      some (scalar i)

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
  if text.contains '\\' then
    throw s!"INFO: the string {repr text} carries an escape, which this reader does not decode"
  return text

/-- A JSON number that is a natural, as `max_payload` and `proto` are. -/
def decodeNat (raw : Bytes) : Except String Nat := do
  let text ←
    match String.fromUTF8? raw with
    | some text => pure text
    | none => throw s!"INFO: {render raw} is not valid UTF-8"
  match text.toNat? with
  | some n => return n
  | none => throw s!"INFO: expected a number, got {repr text}"

/-- A JSON boolean. -/
def decodeBool (raw : Bytes) : Except String Bool :=
  match String.fromUTF8? raw with
  | some "true" => .ok true
  | some "false" => .ok false
  | some text => .error s!"INFO: expected a boolean, got {repr text}"
  | none => .error s!"INFO: {render raw} is not valid UTF-8"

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
  /-- The server requires TLS, which this client does not speak. -/
  tlsRequired : Bool := false
  /-- The server offers TLS. -/
  tlsAvailable : Bool := false
  /-- The server accepts headers, so `HPUB` and `HMSG` are available. -/
  headers : Bool := false
  /-- The server has JetStream enabled. -/
  jetstream : Bool := false
  deriving Repr, Inhabited, BEq

/-- The object's top-level members, in wire order, each with its value's raw
JSON text.  Nested arrays and objects are skipped whole. -/
private partial def scanMembers (buf : Bytes) (i : Nat) (acc : List (String × Bytes)) :
    Except String (Nat × List (String × Bytes)) := do
  let some afterKey ← pure (skipString buf i)
    | throw s!"INFO: expected a member name at byte {i}"
  let keyRaw := buf.extract i afterKey
  let colon := skipSpace buf afterKey
  if colon ≥ buf.size || buf.get! colon != 0x3A then
    throw s!"INFO: expected ':' after a member name at byte {colon}"
  let valueStart := skipSpace buf (colon + 1)
  let some afterValue ← pure (skipValue buf valueStart)
    | throw s!"INFO: the value of a member at byte {valueStart} is not terminated"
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
      | _ => return info)
    {}

/-- Read an `INFO` frame's options object. -/
def parse (options : Bytes) : Except String Info := do
  ofMembers (← members options)

end Info
end Nats
