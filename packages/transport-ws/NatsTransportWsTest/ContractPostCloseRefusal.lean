/-
  WS10 — A command after close is refused with the closed phase and adds no
  wire output.

  Actor: a NATS application using a WS client.
  Boundary: the public `Client.publish`, and the loopback peer's recorded
  command stream and raw command byte count.
  Given: a pre-close control publication on one subject was observed by the
  peer and acknowledged by a flush, the application has closed the client, and
  the peer's command-line and byte snapshots were taken after that close.
  When: the application calls `Client.publish` on a different subject.
  Then: the result is exactly a command-phase error whose phase is `.closed _`,
  and the peer's command line list and command byte count are unchanged from
  the values taken before that call.

  The pre-close `PUB` and flush `PING` are the affirmative control for the same
  peer counter: they show the recording path works and that the client's
  commands reach it.  The post-close result is matched by its typed shape, not
  by message text, and the peer's own observation of the wire is what makes
  "no command" affirmative.  Every wait is bounded.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractLifecyclePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "close: a publish after close is refused with the closed phase and adds no wire command"

/-- The subject of the pre-close control publication. -/
private def controlSubject : String := "transport.contracts.control"

/-- The control payload. -/
private def controlPayload : ByteArray := "control".toUTF8

/-- The subject published after the close; it must not reach the peer. -/
private def afterSubject : String := "transport.contracts.after"

/-- The payload published after the close. -/
private def afterPayload : ByteArray := "after".toUTF8

/-- How long the control flush's PONG is awaited. -/
private def flushDeadlineMs : Nat := 2000

/-- How long the peer is given to finish recording bytes already in flight
before each snapshot. -/
private def settleMillis : Nat := 250

/-- Add a failure detail, keeping earlier ones. -/
private def appendDetail (detail : Option String) (text : String) : Option String :=
  match detail with
  | none => some text
  | some previous => some (previous ++ "\n" ++ text)

/-- Drive the application's side and state the relation. -/
private def exercise (peer : RecordingPeer) (client : Client) : IO Unit := do
  match ← client.publish controlSubject controlPayload with
    | .error error => throw (IO.userError s!"the control publish failed: {error}")
    | .ok () => pure ()
  match ← client.flush flushDeadlineMs with
    | .error error => do
      let recorded ← peer.lines.get
      throw (IO.userError
        s!"the control flush failed: {error}; the peer recorded {repr recorded}")
    | .ok () => pure ()
  match ← client.close with
    | .error error => throw (IO.userError s!"close failed: {error}")
    | .ok () => pure ()
  -- Let the peer finish recording what was already in flight, then take the
  -- pre-call snapshot the post-close call is compared with.
  sleepMillis settleMillis
  let before ← peer.lines.get
  let bytesBefore ← peer.bytesReceived.get
  let controlSeen := before.any
    (fun line => line.startsWith s!"PUB {controlSubject} ")
  let pingSeen := before.any (fun line => line == "PING")
  if !controlSeen then
    throw (IO.userError
      s!"setup: the peer never recorded the control publish; it recorded {repr before}")
  if !pingSeen then
    throw (IO.userError
      s!"setup: the peer never recorded the control flush's PING; it recorded {repr before}")
  if bytesBefore == 0 then
    throw (IO.userError "setup: the peer recorded no command bytes before the post-close call")
  let mut detail : Option String := none
  match ← client.publish afterSubject afterPayload with
    | .ok () =>
      detail := appendDetail detail "a publish after close was accepted"
    | .error (.command (.phase (.closed _))) => pure ()
    | .error (.command (.phase phase)) =>
      detail := appendDetail detail
        s!"the command after close was refused with {repr phase}, not the closed phase"
    | .error error =>
      detail := appendDetail detail
        s!"the command after close returned {error}, not a command-phase refusal"
  sleepMillis settleMillis
  let after ← peer.lines.get
  let bytesAfter ← peer.bytesReceived.get
  let afterSeen := after.any
    (fun line => line.startsWith s!"PUB {afterSubject} ")
  if afterSeen then
    detail := appendDetail detail
      s!"the peer recorded a publish after close; it recorded {repr after}"
  if after.length != before.length then
    detail := appendDetail detail
      s!"the peer received {after.length - before.length} more command line(s) after close: {repr after}"
  if bytesAfter != bytesBefore then
    detail := appendDetail detail
      s!"the peer received {bytesAfter - bytesBefore} more command byte(s) after close"
  match detail with
  | none => pure ()
  | some text => throw (IO.userError text)

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← RecordingPeer.start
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
      RecordingPeer.shutdown peer
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
