/-
  The authentication-flow scenarios' entry point: run all three against their
  local peers, print each outcome, and fail when any of them does.
-/
import AuthFlowContract
import TransportBridge

open NatsAuthNKeyTest

def runContract : IO UInt32 := do
  let outcomes ← run
  let mut allOk := true
  for outcome in outcomes do
    if outcome.ok then
      IO.println s!"ok    {outcome.name}"
    else
      allOk := false
      IO.println s!"FAIL  {outcome.name} — {outcome.detail}"
  let passed := (outcomes.filter fun outcome => outcome.ok).length
  IO.println s!"{passed} of {outcomes.length} scenarios passed"
  return if allOk then 0 else 1

def main : IO UInt32 := TransportBridge.runMain runContract
