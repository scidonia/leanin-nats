/-
  The test suite's entry point: every check prints its own line, and the
  process exits non-zero when any of them failed, so `lake build` and
  `nix flake check` fail loudly rather than report a green build.
-/
import NatsTest.Harness
import NatsTest.Wire

open NatsTest

def main : IO UInt32 := do
  let results ← NatsTest.Wire.run
  let ok ← summarize results
  if ok then
    return 0
  else
    return 1
