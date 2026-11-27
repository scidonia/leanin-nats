/-
  The client model's checks.

  Each part of the model contributes its own module; this one lists them so the
  test executable has a single client entry point.
-/
import NatsTest.Client.Headers
import NatsTest.Client.Inbound
import NatsTest.Client.Subject
import NatsTest.Client.Queue
import NatsTest.Client.Request
import NatsTest.Client.Session

namespace NatsTest.Client

/-- Every client check in this phase. -/
def run : IO (List Result) := do
  let headers ← Headers.run
  let inbound ← Inbound.run
  let subject ← Subject.run
  let queue ← Queue.run
  let request ← Request.run
  let session ← Session.run
  return headers ++ inbound ++ subject ++ queue ++ request ++ session

end NatsTest.Client
