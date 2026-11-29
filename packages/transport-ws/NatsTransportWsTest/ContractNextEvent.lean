/-
  A recoverable server report reaches `nextEvent` with its exact text.

  Actor: a NATS application using the WS client.
  Boundary: the public `Client.nextEvent`.
  Given: the deterministic event peer sends a valid `INFO` and one recoverable
  `-ERR` carrying a distinctive text.
  When: the application calls `nextEvent`.
  Then: it returns `.report` with exactly that text, unchanged.

  The peer's text is the one its `-ERR` frame carried, and the check compares it
  with the event's own field, so a transport that drops the report, ends the
  client, or rewrites the server's wording cannot pass.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "events: a recoverable -ERR's exact text is returned by nextEvent"

/-- The text the peer's `-ERR` carries.  It begins with the protocol's own
recoverable class, `Invalid Subject`, so the client reports it and continues
rather than ending, and the rest is distinctive so a rewritten or truncated
report is visible. -/
private def reportText : String :=
  "Invalid Subject: the peer's distinctive recoverable report text"

/-- How long the event's arrival is awaited. -/
private def eventDeadlineMs : Nat := 2000

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← Nats.Transport.WS.Test.EventPeer.start reportText
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← match ← start
            { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
          | .ok client => pure client
          | .error error => throw (IO.userError s!"the client did not start: {error}")
        try
          match ← Nats.Transport.WS.Test.nextEventWithin client eventDeadlineMs with
          | none =>
            throw (IO.userError
              s!"nextEvent did not return within {eventDeadlineMs} ms")
          | some none =>
            throw (IO.userError
              "the client ended before nextEvent produced the peer's report")
          | some (some event) =>
            if event == .report peer.text then
              pure ()
            else
              throw (IO.userError
                s!"nextEvent returned {repr event}, expected the peer's report {repr peer.text}")
        finally
          let _ ← client.close
    finally
      Nats.Transport.WS.Test.EventPeer.shutdown peer
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
