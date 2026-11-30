/-
  A caller's reply-capable publish reaches the wire carrying the caller's reply
  subject, and an ordinary publish still reaches it carrying none.

  Actor: a caller using the public `Client.publishWithReply` and
  `Client.publish` against the package's loopback peer.
  Boundary: the client's `PUB` frames, as the peer parses them.
  Given: a started client connected to the peer, which records the subject, the
  optional reply field and the body of every `PUB` it reads; no subscription
  exists on the published subjects.
  When: the caller publishes with an explicit reply subject, then publishes
  ordinarily on the same subject with another payload, then flushes.
  Then: the peer's record holds a `PUB` on the argument subject whose reply
  field is exactly the argument reply subject and whose payload is the
  reply-capable publish's argument, and, later in that record, a `PUB` on the
  same subject whose reply field is absent and whose payload is the ordinary
  publish's argument.

  Both operands of the reply relation come from the peer's own parse of the
  frame, and the flush's `PONG` is written after the peer has carried out the
  commands ahead of it, so the record is complete when it is read.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractServiceFailurePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "publishWithReply: the peer parses the caller's reply subject, and an ordinary publish carries no reply field"

/-- The subject both publications are made on. -/
private def subject : String := "transport.contracts.publish.reply"

/-- The reply subject the reply-capable publish names. -/
private def replySubject : String := "_INBOX.contracts.publish.reply.1"

/-- The reply-capable publish's payload: text carrying a CRLF, so a transport
that scans the body for a delimiter would not carry it unchanged. -/
private def replyPayload : ByteArray := "the reply-capable payload\r\n".toUTF8

/-- The ordinary publish's payload: not UTF-8 and carrying a CRLF. -/
private def plainPayload : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x0D, 0x0A]

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"

/-- Poll `ready` until it holds or `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 5
  pollUntil deadline ready

/-- Wait for a task for at most `milliseconds`; `true` when it finished. -/
private def awaitTask (task : Task α) (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds) (do return ← IO.hasFinished task)

/-- Start a client on the peer's loopback endpoint. -/
private def startClientAt (peer : ServiceFailurePeer) : IO Client := do
  match ← Nats.Transport.WS.start
      { host := peer.host, port := peer.port, inboxId := "contracts.publish.reply"
        connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"client did not start: {error}")

/-- The subject the peer parsed for a publication. -/
private def rowSubject (row : String × Option String × ByteArray) : String := row.1

/-- The reply field the peer parsed for a publication. -/
private def rowReply (row : String × Option String × ByteArray) : Option String := row.2.1

/-- The body the peer parsed for a publication. -/
private def rowPayload (row : String × Option String × ByteArray) : ByteArray := row.2.2

/-- The peer's parsed publication carrying `payload` on `subject`, with its
position in the peer's record.  A payload names one frame here, so the position
is what tells the two publications apart in order. -/
private def parsedRow (publications : List (String × Option String × ByteArray))
    (payload : ByteArray) : Option ((String × Option String × ByteArray) × Nat) :=
  publications.zipIdx.find? (fun entry =>
    rowSubject entry.1 == subject && rowPayload entry.1 == payload)

/-- Drive the application's side and state the property. -/
private def exercise (peer : ServiceFailurePeer) (client : Client) : IO Unit := do
  match ← client.publishWithReply subject replySubject replyPayload with
  | .error error => throw (IO.userError s!"the reply-capable publish was refused: {error}")
  | .ok () => pure ()
  match ← client.publish subject plainPayload with
  | .error error => throw (IO.userError s!"the ordinary publish was refused: {error}")
  | .ok () => pure ()
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"the publish flush failed: {error}")
  | .ok () => pure ()
  if !(← pollUntil ((← IO.monoMsNow) + 2000) (do
        return (← peer.publications.get).any (fun row =>
          rowSubject row == subject && rowPayload row == plainPayload))) then
    throw (IO.userError
      s!"the peer parsed no PUB on {repr subject} carrying the ordinary publish's payload {repr (showBytes plainPayload)}")
  let publications ← peer.publications.get
  match parsedRow publications replyPayload with
  | none =>
    throw (IO.userError
      s!"the peer parsed no PUB on {repr subject} carrying the reply-capable publish's payload {repr (showBytes replyPayload)}")
  | some (row, replyIndex) => do
    match rowReply row with
    | none =>
      throw (IO.userError
        s!"the reply-capable publish reached the peer as a PUB on {repr subject} with no reply field; expected reply field {repr replySubject}")
    | some parsed =>
      if parsed != replySubject then
        throw (IO.userError
          s!"the peer parsed reply field {repr parsed} on the reply-capable publish, expected {repr replySubject}")
    match parsedRow publications plainPayload with
    | none =>
      throw (IO.userError
        s!"the peer parsed no PUB on {repr subject} carrying the ordinary publish's payload {repr (showBytes plainPayload)}")
    | some (plainRow, plainIndex) => do
      if plainIndex ≤ replyIndex then
        throw (IO.userError
          "the ordinary publish's PUB preceded the reply-capable publish's PUB in the peer's record")
      match rowReply plainRow with
      | some parsed =>
        throw (IO.userError
          s!"the ordinary publish carried reply field {repr parsed}; expected no reply field")
      | none => pure ()

/-- Report one check's outcome: its own name, and the detail it observed when
the property did not hold.  The status is the process's status. -/
private def report (detail : Option String) : IO UInt32 := do
  match detail with
  | none => IO.println s!"PASS  {checkName}"; return 0
  | some text => IO.println s!"FAIL  {checkName}\n      {text}"; return 1

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← ServiceFailurePeer.start
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← startClientAt peer
        try
          exercise peer client
        finally
          let closing ← IO.asTask client.close
          let _ ← awaitTask closing 2000
    finally
      let peerStop ← IO.asTask peer.shutdown
      let _ ← awaitTask peerStop 2000
  report (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report (some s!"the check could not run: {error}")
