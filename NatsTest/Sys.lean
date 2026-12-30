/-
  The system-plane model's checks.

  Each part of the system-plane layer contributes its own module; this one
  lists them so the test executable has a single system-plane entry point.
-/
import NatsTest.Sys.Common
import NatsTest.Sys.ServerMonitor

namespace NatsTest.Sys

/-- Every system-plane check. -/
def run : IO (List Result) := do
  let common ← Common.run
  let serverMonitor ← ServerMonitor.run
  return common ++ serverMonitor

end NatsTest.Sys
