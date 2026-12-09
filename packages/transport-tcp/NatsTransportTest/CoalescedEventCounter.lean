/-
  Focused property driver for the latest-event slot's coalescing count.

  Four boundary states cover the transition: an ordinary first fold, the
  increment that reaches the largest `UInt64`, the increment at that maximum,
  and a further increment after saturation.  Each case prints its observed
  state, and the process exits non-zero if any differs from the expected one.
  The driver needs no peer, socket, or clock.
-/
import NatsTransport.CoalescedEventCounter

open Nats.Transport.TCP

/-- The count at which the counter saturates. -/
private def maxCount : UInt64 := 0xFFFFFFFFFFFFFFFF

/-- Compare one transition's observed state with the expected one, printing the
case and, on a mismatch, both readings. -/
private def report (name : String) (expected actual : CoalescedEventCounter) : IO Bool :=
  if actual == expected then do
    IO.println s!"PASS  {name}"
    pure true
  else do
    IO.println s!"FAIL  {name}"
    IO.println s!"      expected {repr expected}"
    IO.println s!"      observed {repr actual}"
    pure false

/-- Run the four boundary cases and report the run's verdict. -/
def main : IO UInt32 := do
  let mut ok := true
  ok := (← report "0 -> 1 is exact"
    { count := 1, overflow := false }
    ({ count := 0, overflow := false } : CoalescedEventCounter).increment) && ok
  ok := (← report "max - 1 -> max keeps overflow clear"
    { count := maxCount, overflow := false }
    ({ count := maxCount - 1, overflow := false } : CoalescedEventCounter).increment) && ok
  ok := (← report "max -> max marks overflow"
    { count := maxCount, overflow := true }
    ({ count := maxCount, overflow := false } : CoalescedEventCounter).increment) && ok
  ok := (← report "max after saturation stays saturated"
    { count := maxCount, overflow := true }
    ({ count := maxCount, overflow := true } : CoalescedEventCounter).increment) && ok
  (← IO.getStdout).flush
  IO.println (if ok then "coalesced-event counter: PASS" else "coalesced-event counter: FAIL")
  return if ok then 0 else 1
