/-
  A request's answer arrives on the exact reply subject the request carried.

  Actor: a NATS application using the public `Client.request`.
  Boundary: the public request result.
  Given: the loopback peer is ready to answer, and answers on the reply subject
  it read from the request's own publication.
  When: the application requests on a subject with a finite deadline.
  Then: the result is a message, and the reply subject the peer read from the
  request frame is byte-for-byte the subject of that returned message.

  The first operand is captured from the actual request frame the peer parsed;
  the second is the structured message the client returned, so an answer the
  peer routed to any other inbox fails the relation.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractCommandPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "request/reply: the returned message's subject is the reply subject the request carried"

/-- The subject the application requests on. -/
private def subject : String := "transport.contracts.request"

/-- The request's payload. -/
private def requestPayload : ByteArray := "ping".toUTF8

/-- What the peer answers with. -/
private def answerPayload : ByteArray := "pong".toUTF8

/-- The request's own deadline.  Finite, so a request that never settles reports
the timeout rather than hanging the run. -/
private def requestTimeoutMs : Nat := 5000

/-- How long the check waits for the request to return.  Well below the
request's deadline, and the peer answers at once, so the wait is the check's
own bound rather than the request's timeout. -/
private def answerDeadlineMs : Nat := 2000

/-- Drive the application's side and state the relation. -/
private def exercise (peer : CommandPeer) (client : Client) : IO Unit := do
  let call ← IO.asTask (client.request subject requestPayload requestTimeoutMs)
  let finished ← awaitTaskBounded call answerDeadlineMs
  if !finished then do
    let captured := (← peer.requestReply.get).getD "(none)"
    throw (IO.userError
      s!"the request returned no result within {answerDeadlineMs} ms; the peer read reply subject {repr captured}")
  let reply ← match ← peer.requestReply.get with
    | some reply => pure reply
    | none => throw (IO.userError "the peer read no reply subject from the request")
  match ← IO.wait call with
  | .error failure => throw (IO.userError s!"the request task failed: {failure}")
  | .ok (.error refusal) => throw (IO.userError s!"the request was refused: {refusal}")
  | .ok (.ok (.error error)) =>
    throw (IO.userError s!"the request settled as {repr error}, not an answer")
  | .ok (.ok (.ok message)) =>
    if message.subject.toByteArray != reply.toUTF8 then
      throw (IO.userError
        s!"the answer arrived on {repr (Nats.Transport.WS.Test.subjectText message)}, not the request's reply subject {repr reply}")

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← CommandPeer.start (.respond answerPayload)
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
