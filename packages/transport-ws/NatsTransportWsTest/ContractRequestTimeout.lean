/-
  An unanswered request settles as the caller's timeout.

  Actor: a NATS application using the public `Client.request`.
  Boundary: the public request result.
  Given: the loopback peer receives the request and deliberately sends no
  response.
  When: the application requests on a subject with a finite fixed `timeoutMs`.
  Then: the result is exactly `RequestError.timeout`, not an answer and not a
  transport or closed error.

  The peer staying silent is what makes the deadline the only settlement the
  request can have.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractCommandPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "request timeout: an unanswered request settles as the caller's timeout"

/-- The subject the application requests on; the peer answers nothing. -/
private def subject : String := "transport.contracts.unanswered"

/-- The request's payload. -/
private def requestPayload : ByteArray := "unanswered".toUTF8

/-- The request's own deadline, fixed by the check. -/
private def requestTimeoutMs : Nat := 300

/-- How long the check waits for a settlement.  A multiple of the deadline, so
a request that never settles fails the check instead of hanging the run. -/
private def settleDeadlineMs : Nat := 3000

/-- Drive the application's side and state the property.

The peer's record of the request's own `PUB` line is read before the result is
judged.  A timeout observed without the request having reached the peer would
not establish that the peer's silence, rather than a request that never
arrived, left the deadline as the only settlement. -/
private def exercise (peer : CommandPeer) (client : Client) : IO Unit := do
  let call ← IO.asTask (client.request subject requestPayload requestTimeoutMs)
  let finished ← awaitTaskBounded call settleDeadlineMs
  match ← peer.requestSubject.get with
  | none =>
    throw (IO.userError
      s!"setup: the peer parsed no request PUB on {repr subject}; \
         the timeout was not observed against a request that reached the peer")
  | some observed =>
    if observed != subject then
      throw (IO.userError
        s!"setup: the peer parsed a request PUB on {repr observed}, \
           not the requested subject {repr subject}")
  if !finished then
    throw (IO.userError
      s!"the request produced no result within {settleDeadlineMs} ms")
  match ← IO.wait call with
  | .error failure => throw (IO.userError s!"the request task failed: {failure}")
  | .ok (.error refusal) => throw (IO.userError s!"the request was refused: {refusal}")
  | .ok (.ok (.ok message)) =>
    throw (IO.userError
      s!"the unanswered request was answered on {repr (Nats.Transport.WS.Test.subjectText message)}")
  | .ok (.ok (.error .timeout)) => pure ()
  | .ok (.ok (.error error)) =>
    throw (IO.userError
      s!"the request settled as {repr error}, not timeout")

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← CommandPeer.start .silent
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← match ← start
            { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
          | .ok client => pure client
          | .error error => throw (IO.userError s!"the client did not start: {error}")
        try
          exercise peer client
        finally
          let _ ← client.close
    finally
      peer.shutdown
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
