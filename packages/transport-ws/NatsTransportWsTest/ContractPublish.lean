/-
  A subscriber receives the exact published bytes, in order.

  Actor: a NATS application using the public `Client.publish` and
  `Subscription.next`.
  Boundary: `Client.publish` and `Subscription.next`.
  Given: a started client whose subscription on a subject has been established
  and flushed to the peer.
  When: the application publishes two distinct byte arrays, one of them not
  UTF-8 and containing `\r\n`, in order, and flushes.
  Then: the two successive `Subscription.next` results carry the subscribed
  subject and payloads byte-for-byte equal to the two publish arguments, in the
  order they were published.

  The peer delivers a publication only to the live subscription on that
  subject, so the relation binds each publish argument to the corresponding
  parsed `Nats.Msg.payload` rather than to the presence of a message.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractCommandPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "publish: a subscriber receives the two published payloads byte-for-byte and in publish order"

/-- The subject the application subscribes to and publishes on. -/
private def subject : String := "transport.contracts.publish"

/-- The first published payload, as text. -/
private def firstPayload : ByteArray := "first".toUTF8

/-- The second published payload: not UTF-8, and carrying a CRLF, so a transport
that treats a body as text or scans it for a delimiter cannot carry it
unchanged. -/
private def secondPayload : ByteArray :=
  ByteArray.mk #[0x00, 0xFF, 0xFE, 0x80, 0x0D, 0x0A]

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"

/-- Drive the application's side and state the property. -/
private def exercise (client : Client) : IO Unit := do
  let subscription ← match ← client.subscribe subject with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"subscribing failed: {error}")
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the subscription's flush failed: {error}")
  | .ok () => pure ()
  match ← client.publish subject firstPayload with
  | .error error => throw (IO.userError s!"the first publish failed: {error}")
  | .ok () => pure ()
  match ← client.publish subject secondPayload with
  | .error error => throw (IO.userError s!"the second publish failed: {error}")
  | .ok () => pure ()
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the publish flush failed: {error}")
  | .ok () => pure ()
  let first ← match ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription 2000 with
    | none => throw (IO.userError "Subscription.next produced no first message within 2000 ms")
    | some none =>
      throw (IO.userError "Subscription.next reported the client ended before the first message")
    | some (some message) => pure message
  let second ← match ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription 2000 with
    | none => throw (IO.userError "Subscription.next produced no second message within 2000 ms")
    | some none =>
      throw (IO.userError "Subscription.next reported the client ended before the second message")
    | some (some message) => pure message
  if first.subject.toByteArray != subject.toUTF8 then
    throw (IO.userError
      s!"the first delivery arrived on {repr (Nats.Transport.WS.Test.subjectText first)}, not {repr subject}")
  if first.payload.toByteArray != firstPayload then
    throw (IO.userError
      s!"the first delivery carried {repr (showBytes first.payload.toByteArray)}, expected {repr (showBytes firstPayload)}")
  if second.subject.toByteArray != subject.toUTF8 then
    throw (IO.userError
      s!"the second delivery arrived on {repr (Nats.Transport.WS.Test.subjectText second)}, not {repr subject}")
  if second.payload.toByteArray != secondPayload then
    throw (IO.userError
      s!"the second delivery carried {repr (showBytes second.payload.toByteArray)}, expected {repr (showBytes secondPayload)}")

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
