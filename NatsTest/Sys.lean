/-
  The system-plane model's checks.

  Each part of the system-plane layer contributes its own module; this one
  lists them so the test executable has a single system-plane entry point.
-/
import NatsTest.Sys.Common
import NatsTest.Sys.ServerMonitor
import NatsTest.Sys.AccountMonitor
import NatsTest.Sys.ControlClaimsUser

namespace NatsTest.Sys

/-- Every system-plane check. -/
def run : IO (List Result) := do
  let common ← Common.run
  let serverMonitor ← ServerMonitor.run
  let accountMonitor ← AccountMonitor.run
  let controlClaimsUser ← ControlClaimsUser.run
  return common ++ serverMonitor ++ accountMonitor ++ controlClaimsUser

end NatsTest.Sys
