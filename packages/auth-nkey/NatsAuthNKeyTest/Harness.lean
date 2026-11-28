/-
  The package's check harness: every check prints its own line, and the process
  exits non-zero when any of them failed.

  It also reads the hexadecimal spellings used by the known-answer fixtures, so
  a vector copied from RFC 8032 stays readable in the test rather than becoming
  a wall of decimal byte literals.
-/
namespace NatsAuthNKeyTest

/-- One check's outcome, kept so the summary can report the failures. -/
structure Result where
  /-- What was checked, in the words the check prints. -/
  name : String
  /-- Whether the checked proposition held. -/
  ok : Bool
  /-- What was expected and what was seen, when `ok` is false. -/
  detail : String := ""
  deriving Repr

/-- Report one check. -/
def check (name : String) (ok : Bool) (detail : String := "") : IO Result := do
  if ok then
    IO.println s!"ok    {name}"
  else
    IO.println s!"FAIL  {name}{(if detail.isEmpty then "" else " — " ++ detail)}"
  return { name, ok, detail }

/-- Report whether two values are equal, showing both when they are not. -/
def checkEq [BEq α] [Repr α] (name : String) (expected actual : α) : IO Result :=
  check name (expected == actual) s!"expected {repr expected}, got {repr actual}"

/-- Compare two `Except` results structurally, showing the refusal when either
side is an error. -/
def checkExcept [BEq α] [Repr α] (name : String) (expected actual : Except String α) :
    IO Result :=
  match expected, actual with
  | .ok expected, .ok actual => checkEq name expected actual
  | .error expected, .error actual => checkEq name expected actual
  | .ok expected, .error actual =>
    check name false s!"expected {repr expected}, got error: {actual}"
  | .error expected, .ok actual =>
    check name false s!"expected the error {repr expected}, got {repr actual}"

/-- Whether `needle` occurs in `haystack`. -/
def mentions (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

/-- Print the tally and say whether every check passed. -/
def summarize (results : List Result) : IO Bool := do
  let failed := results.filter fun result => !result.ok
  if failed.isEmpty then
    IO.println s!"{results.length} checks passed"
    return true
  else
    IO.println s!"{failed.length} of {results.length} checks failed"
    return false

/-- The value of one hexadecimal digit, in either case. -/
private def hexDigit? (char : Char) : Option Nat :=
  let n := char.toNat
  if 0x30 ≤ n && n ≤ 0x39 then some (n - 0x30)
  else if 0x61 ≤ n && n ≤ 0x66 then some (n - 0x61 + 10)
  else if 0x41 ≤ n && n ≤ 0x46 then some (n - 0x41 + 10)
  else none

/-- Decode a hexadecimal string into bytes; `none` for an odd length or a
character outside the hexadecimal alphabet. -/
def hexBytes? (text : String) : Option ByteArray :=
  let rec go (chars : List Char) (out : ByteArray) : Option ByteArray :=
    match chars with
    | [] => some out
    | high :: low :: rest =>
      match hexDigit? high, hexDigit? low with
      | some high, some low => go rest (out.push (UInt8.ofNat (high * 16 + low)))
      | _, _ => none
    | _ => none
  go text.toList ByteArray.empty

end NatsAuthNKeyTest
