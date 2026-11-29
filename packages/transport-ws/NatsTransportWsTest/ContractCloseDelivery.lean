/-
  WS9 — A queued delivery remains readable after close, then the subscription
  reports its end.

  Actor: a NATS application using a WS client subscription.
  Boundary: the public `Client.subscribe`, `Client.publish`, `Client.flush`,
  `Client.close`, and `Subscription.next`.
  Given: a loopback echo peer has delivered a distinctive publication, the
  confirming flush has returned, and the application has already closed the
  client before reading the subscription.
  When: the application calls `Subscription.next`.
  Then: the returned message's subject equals the exact published subject and
  its payload equals the exact published bytes; the next call returns `none`.

  The first returned message is the positive control for the same bounded
  `Subscription.next` detector the later end is observed with: a detector that
  could not see anything would fail the first message rather than pass an
  absence.  The close happens only after the confirming flush has returned, so
  the delivery is already in the subscription's mailbox when the close ends the
  client.  Every wait is bounded.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractCommandPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "close: a message already handed to a subscription is still returned by Subscription.next, then none"

/-- The subject the application subscribes to and publishes on. -/
private def subject : String := "transport.contracts.close-queued"

/-- The published payload: distinctive text followed by bytes that are not
UTF-8 and a CRLF, so a transport that re-encodes or truncates the body cannot
pass. -/
private def payload : ByteArray :=
  ByteArray.mk #[0x71, 0x75, 0x65, 0x75, 0x65, 0x64, 0x2D, 0x62, 0x79, 0x74, 0x65, 0x73,
    0x0D, 0x0A, 0xFF]

/-- How long the confirming flush's PONG is awaited. -/
private def flushDeadlineMs : Nat := 2000

/-- How long the first `Subscription.next` is awaited after the close. -/
private def firstNextDeadlineMs : Nat := 2000

/-- How long the end's `none` is awaited. -/
private def endDeadlineMs : Nat := 1000

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD
    s!"<{bytes.size} non-text bytes>"

/-- Drive the application's side and state the relation. -/
private def exercise (client : Client) : IO Unit := do
  let subscription ← match ← client.subscribe subject with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"subscribing failed: {error}")
  match ← client.flush flushDeadlineMs with
    | .error error => throw (IO.userError s!"the subscription's flush failed: {error}")
    | .ok () => pure ()
  match ← client.publish subject payload with
    | .error error => throw (IO.userError s!"publishing failed: {error}")
    | .ok () => pure ()
  -- The echo peer sends the MSG before it answers the PING, so this flush
  -- returning proves the delivery reached the subscription's mailbox.
  match ← client.flush flushDeadlineMs with
    | .error error => throw (IO.userError s!"the confirming flush failed: {error}")
    | .ok () => pure ()
  match ← client.close with
    | .error error => throw (IO.userError s!"close failed: {error}")
    | .ok () => pure ()
  let first ← match ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription firstNextDeadlineMs with
    | none =>
      throw (IO.userError
        s!"Subscription.next did not return within {firstNextDeadlineMs} ms after close")
    | some none =>
      throw (IO.userError
        "Subscription.next reported the client ended before returning the queued message")
    | some (some message) => pure message
  if first.subject.toByteArray != subject.toUTF8 then
    throw (IO.userError
      s!"the queued message's subject is {repr (Nats.Transport.WS.Test.subjectText first)}, not {repr subject}")
  if first.payload.toByteArray != payload then
    throw (IO.userError
      s!"the queued message's payload is {repr (showBytes first.payload.toByteArray)}, expected {repr (showBytes payload)}")
  match ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription endDeadlineMs with
    | some none => pure ()
    | some (some extra) =>
      throw (IO.userError
        s!"a second message followed the queued one: {repr (Nats.Transport.WS.Test.payloadText extra)}")
    | none =>
      throw (IO.userError
        s!"Subscription.next did not report the end within {endDeadlineMs} ms")

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← CommandPeer.start .echo
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← match ← start
            { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
          | .ok client => pure client
          | .error error => throw (IO.userError s!"the client did not start: {error}")
        try
          exercise client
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
