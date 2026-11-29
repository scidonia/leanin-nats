/-
  Unsubscribe prevents later delivery.

  Actor: a NATS application using a WS client.
  Boundary: the public `Client.unsubscribe`, `Client.flush`, and the
  subscription's `Subscription.next`.
  Given: the client has subscribed on a subject, and a control message
  published on it was received through the same bounded `Subscription.next`
  detector the absence is checked with.
  When: the application unsubscribes, flushes, and publishes again on that
  subject.
  Then: `Subscription.next` finds no second message within a finite deadline,
  and a `Client.flush` after that window succeeds, so the client was still
  connected and the absence was not its end.

  The control is what makes the absence affirmative: the detector produced the
  first message in the same run, and the flush before the second publication
  proves the first publication was processed, so a detector that could not see
  anything would have failed the control instead of passing the absence.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractCommandPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "unsubscribe: the control message arrives, then no message follows unsubscribe+flush within the deadline"

/-- The subject the application subscribes to and publishes on. -/
private def subject : String := "transport.contracts.unsubscribe"

/-- The control payload, published while the subscription is live. -/
private def controlPayload : ByteArray := "control".toUTF8

/-- The payload published after the unsubscribe; it must not be delivered. -/
private def laterPayload : ByteArray := "after-unsubscribe".toUTF8

/-- How long the absence detector watches for a second message. -/
private def absenceDeadlineMs : Nat := 400

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"

/-- Drive the application's side and state the property. -/
private def exercise (peer : CommandPeer) (client : Client) : IO Unit := do
  let subscription ← match ← client.subscribe subject with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"subscribing failed: {error}")
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the subscription's flush failed: {error}")
  | .ok () => pure ()
  -- Positive control: the live subscription's next delivery arrives here.
  match ← client.publish subject controlPayload with
  | .error error => throw (IO.userError s!"publishing the control payload failed: {error}")
  | .ok () => pure ()
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the control flush failed: {error}")
  | .ok () => pure ()
  let control ← match ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription 2000 with
    | none =>
      throw (IO.userError
        "the control payload was not delivered within 2000 ms, so the absence detector was never shown to work")
    | some none =>
      throw (IO.userError "the client ended before the control payload was delivered")
    | some (some message) => pure message
  if control.payload.toByteArray != controlPayload then
    throw (IO.userError
      s!"the control delivery carried {repr (showBytes control.payload.toByteArray)}, expected {repr (showBytes controlPayload)}")
  match ← client.unsubscribe subscription with
  | .error error => throw (IO.userError s!"unsubscribe failed: {error}")
  | .ok () => pure ()
  -- The peer processes the `UNSUB` before it answers this flush.
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the flush after unsubscribe failed: {error}")
  | .ok () => pure ()
  match ← client.publish subject laterPayload with
  | .error error => throw (IO.userError s!"publishing the later payload failed: {error}")
  | .ok () => pure ()
  -- The peer has processed the second publication once this flush returns.
  match ← client.flush 2000 with
  | .error error =>
    throw (IO.userError s!"the flush after the second publication failed: {error}")
  | .ok () => pure ()
  let observed ← Nats.Transport.WS.Test.nextSubscriptionWithin subscription absenceDeadlineMs
  -- Liveness control: the client is still connected after the absence window,
  -- so an empty result is an absence rather than the client's end.
  match ← client.flush 2000 with
  | .error error =>
    throw (IO.userError
      s!"the client was not live after the absence window, so no absence was observed: {error}")
  | .ok () => pure ()
  match observed with
  | none => pure ()
  | some none =>
    throw (IO.userError
      "the client ended during the absence window, so no absence was observed")
  | some (some message) => do
    let unsubs ← peer.unsubs.get
    throw (IO.userError
      s!"the unsubscribed subscription received {repr (showBytes message.payload.toByteArray)} after the second publication; the peer read UNSUB sids {repr unsubs}")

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
