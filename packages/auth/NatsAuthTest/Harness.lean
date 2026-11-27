/-
  The package's check harness: every check prints its own line, and the process
  exits non-zero when any of them failed.
-/
namespace NatsAuthTest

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

end NatsAuthTest
