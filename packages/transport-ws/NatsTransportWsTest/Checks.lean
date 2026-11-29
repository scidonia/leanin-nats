/-
  The check harness the WebSocket transport's broker checks share.

  A check is a named property that either holds or states what it observed
  instead.  The harness prints one line per check and keeps a count, so a run's
  transcript says which property failed and why; the executable's exit status is
  the same answer for a script.  Nothing here reaches into the transport: a
  check drives the public API and the broker.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Broker
import LeanWs
import Std.Async.Timer

namespace Nats.Transport.WS.Test

open Std
open Std.Async

/-- The checks run so far: the names that failed, in order, and how many ran. -/
structure Checks where
  /-- The names of the failed checks, in the order they failed. -/
  failed : IO.Ref (Array String)
  /-- The number of checks that ran. -/
  ran : IO.Ref Nat
  /-- The clients the checks started and have not closed yet.  A check that
  fails part-way still leaves its client registered here, so the harness closes
  it and the run can end instead of leaving a read loop on the session. -/
  openClients : IO.Ref (Array Client)

/-- A fresh harness. -/
def Checks.new : IO Checks := do
  return { failed := ← IO.mkRef #[], ran := ← IO.mkRef 0, openClients := ← IO.mkRef #[] }

/-- Record a client so the harness closes it when the check is over. -/
def Checks.register (checks : Checks) (client : Client) : IO Unit :=
  checks.openClients.modify (·.push client)

/-- Close every client the checks left open.  A client that already ended is
refused by the session, which is the expected answer here. -/
def Checks.closeAll (checks : Checks) : IO Unit := do
  let clients ← checks.openClients.get
  checks.openClients.set #[]
  for client in clients do
    let _ ← client.close
    pure ()

/-- Run an action, keeping an exception as its message.

A check that cannot run at all — a client that cannot start — is a failure of
the property it was checking, with the reason, rather than an abort of the run. -/
def tryIO (action : IO α) : IO (Except String α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error.toString

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Record one check: a detail is the failure's explanation, so a passing check
carries none. -/
def Checks.record (checks : Checks) (name : String) (detail : Option String) : IO Unit := do
  checks.ran.modify (· + 1)
  match detail with
  | none => IO.println s!"PASS  {name}"
  | some text => do
    checks.failed.modify (·.push name)
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
  (← IO.getStdout).flush

/-- Run one check, reporting either that its property holds or the detail it
returned, and close whatever the check left open. -/
def Checks.check (checks : Checks) (name : String) (action : IO (Except String Unit)) :
    IO Unit := do
  match ← tryIO action with
  | .ok (.ok ()) => checks.record name none
  | .ok (.error detail) => checks.record name (some detail)
  | .error failure => checks.record name (some s!"the check could not run: {failure}")
  checks.closeAll

/-- Report the run's totals and return the process's exit status. -/
def Checks.finish (checks : Checks) : IO UInt32 := do
  let ran ← checks.ran.get
  let failed ← checks.failed.get
  IO.println ""
  if failed.isEmpty then
    IO.println s!"{ran} checks passed"
    return 0
  else
    IO.println s!"{failed.size} of {ran} checks failed: {String.intercalate ", " failed.toList}"
    return 1

/-- Start a client on the broker's WebSocket endpoint, retrying while the
listener is still coming up.

The broker's ports file names the endpoint as soon as it is bound, but the
listener may need a moment to accept; a refused upgrade is retried for about a
second and then reported, so a listener that never accepts fails the check with
its own message rather than hanging it. -/
partial def startClient (checks : Checks) (broker : Broker) (remaining : Nat := 100) :
    IO Client := do
  match ← start { host := broker.endpoint.host, port := broker.endpoint.port } with
  | .ok client => do
    checks.register client
    return client
  | .error (.connect message) =>
    if remaining > 0 then
      sleepMillis 20
      startClient checks broker (remaining - 1)
    else
      throw (IO.userError s!"the client could not start: {message}")
  | .error error =>
    throw (IO.userError s!"the client could not start: {error}")

/-- Start a client on a loopback peer's endpoint.

A peer is already listening when its `start` returns, so the first upgrade is
not retried the way the broker's listener is. -/
def startClientAt (checks : Checks) (host : String) (port : UInt16) : IO Client := do
  match ← start { host, port, connectTimeoutMs := 2000 } with
  | .ok client => do
    checks.register client
    return client
  | .error error =>
    throw (IO.userError s!"the client could not start: {error}")

/-- Whether the recorded commands show the `SUB` for a subject followed by an
`UNSUB` naming that same subscription id, in that order.

The peer records whole lines, so an `UNSUB` never counts as a `SUB`, and an
`UNSUB` before the `SUB` withdraws nothing. -/
def withdrew (lines : List String) (subject : String) : Bool :=
  match lines.zipIdx.findSome? (fun (line, index) =>
      match line.splitOn " " with
      | ["SUB", actual, sid] => if actual = subject then some (sid, index) else none
      | _ => none) with
  | none => false
  | some (subSid, subIndex) =>
    lines.zipIdx.any (fun (line, index) =>
      match line.splitOn " " with
      | ["UNSUB", sid] => sid == subSid && index > subIndex
      | _ => false)

/-! ## Waiting on a subscription's mailbox -/

/-- Wait at most `milliseconds` for a subscription's next message.

The wait races the mailbox against the deadline, so the branch that loses is
cancelled rather than left behind: a message cancels the timer, and a deadline
withdraws the mailbox wait.  `none` means the deadline elapsed or the client
ended before a message arrived. -/
def nextWithin (subscription : Subscription) (milliseconds : Nat) :
    IO (Option Nats.Msg) :=
  Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    let arriving : Selectable (Option Nats.Msg) :=
      { selector := Std.CloseableChannel.recvSelector subscription.mailbox
        cont := fun message => pure message }
    let expiring : Selectable (Option Nats.Msg) :=
      { selector := Sleep.selector timer
        cont := fun () => pure none }
    Selectable.one #[arriving, expiring]

/-- Poll a task until it finishes or `deadline` passes. -/
private partial def awaitTask (task : Task (Except IO.Error α)) (deadline : Nat) :
    IO (Option (Except IO.Error α)) := do
  if ← IO.hasFinished task then
    return some (← IO.wait task)
  else if (← IO.monoMsNow) ≥ deadline then
    return none
  else do
    sleepMillis 5
    awaitTask task deadline

/-- Wait at most `milliseconds` for a task; `none` when the wait ran out.

A task that outlives the wait is left for the caller's own cleanup: closing the
client ends whatever the task is waiting on. -/
def awaitWithin (task : Task (Except IO.Error α)) (milliseconds : Nat) :
    IO (Option (Except IO.Error α)) := do
  let deadline ← IO.monoMsNow
  awaitTask task (deadline + milliseconds)

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
partial def awaitPromise (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec poll : IO Bool := do
    if ← promise.isResolved then
      return true
    else if (← IO.monoMsNow) ≥ deadline then
      return false
    else do
      sleepMillis 5
      poll
  poll

/-- Wait at most `milliseconds` for `Subscription.next`.

The public accessor runs in a task so the wait can be bounded; `none` means the
wait ran out, which leaves the caller to close the client and end the pending
receive.  `some none` is the accessor's own answer that the client ended. -/
def nextSubscriptionWithin (subscription : Subscription) (milliseconds : Nat) :
    IO (Option (Option Nats.Msg)) := do
  let task ← IO.asTask subscription.next
  match ← awaitTask task ((← IO.monoMsNow) + milliseconds) with
  | some (.ok message) => return some message
  | some (.error error) => throw error
  | none => return none

/-- Wait at most `milliseconds` for the client's next event. -/
def nextEventWithin (client : Client) (milliseconds : Nat) :
    IO (Option (Option Nats.Event)) := do
  let task ← IO.asTask client.nextEvent
  match ← awaitTask task ((← IO.monoMsNow) + milliseconds) with
  | some (.ok event) => return some event
  | some (.error error) => throw error
  | none => return none

/-- A message's payload in words, or its byte count when it is not UTF-8. -/
def payloadText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.payload).getD s!"<{msg.payload.size} non-text bytes>"

/-- A message's subject in words, or its byte count when it is not UTF-8. -/
def subjectText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.subject).getD s!"<{msg.subject.size} non-text bytes>"

/-- A request outcome in words, for a failure's explanation. -/
def describeRequest (result : Except ClientError Nats.RequestResult) : String :=
  match result with
  | .error error => s!"the request was refused: {error}"
  | .ok (.ok msg) => s!"answered {repr (payloadText msg)} on {repr (subjectText msg)}"
  | .ok (.error error) => s!"settled with {repr error}"

/-! ## A deterministic peer for the event check -/

/-- A loopback WebSocket/NATS peer that completes the upgrade, sends one valid
binary `INFO` greeting, reads the client's `CONNECT`, then sends one binary
recoverable `-ERR` carrying `text`.  It holds the session open until the client
closes it.

The real broker's report text depends on server configuration this suite does
not install, so this peer is what makes the exact-text relation deterministic
and local. -/
structure EventPeer where
  private server : LeanWs.Server
  /-- The exact text the peer's `-ERR` carries. -/
  text : String

/-- The greeting every local peer speaks first: one binary `INFO` with the
fields a client acts on. -/
private def eventGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NATS-WS-EVENT\""
    , "\"server_name\":\"event-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

/-- Serve one WebSocket/NATS peer on loopback, on a port the OS chooses, with
the given dialogue. -/
private def serveLoopback (dialogue : LeanWs.Session → Async Unit) : IO LeanWs.Server := do
  let address : Std.Net.SocketAddress :=
    .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }
  let onUpgrade (request : Std.Http.Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  Async.block <|
    LeanWs.Server.serve address { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => dialogue session)

/-- The loopback port the peer listens on. -/
def EventPeer.port (peer : EventPeer) : UInt16 := peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
def EventPeer.host (_ : EventPeer) : String := "127.0.0.1"

/-- Speak the peer's side: the greeting, then the client's `CONNECT`, then the
one recoverable error line; hold the session open afterwards so the client does
not end before the check reads the event. -/
private def eventDialogue (text : String) (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary eventGreeting.toUTF8) with
  | .ok () => pure ()
  | .error _ => return
  match ← session.recv with
  | none => return
  | some _ =>
    match ← session.send (.binary s!"-ERR '{text}'\r\n".toUTF8) with
    | .ok () => pure ()
    | .error _ => return
  repeat
    match ← session.recv with
    | none => break
    | some _ => pure ()

/-- Start the event peer with the exact `-ERR` text the check names. -/
def EventPeer.start (text : String) : IO EventPeer := do
  let server ← serveLoopback (fun session => eventDialogue text session)
  return { server, text }

/-- Stop the peer and every session it holds. -/
def EventPeer.shutdown (peer : EventPeer) : IO Unit :=
  Async.block peer.server.shutdown

/-! ## Peers that parse the commands they receive -/

/-- The parser's state over the client's byte stream: unprocessed bytes, the
start of the next line, and the bytes of a `PUB` payload still to skip. -/
private structure LineState where
  buffer : ByteArray := .empty
  index : Nat := 0
  skip : Nat := 0

/-- The offset of the next CRLF at or after `index`, when the buffer holds one. -/
private partial def crlfFrom (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 1 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 then
    some index
  else
    crlfFrom bytes (index + 1)

/-- Consume every complete line in the state's buffer, calling `onLine` for each
NATS command in order.

A `PUB` line's payload is skipped by its declared byte count plus its trailing
CRLF, so payload bytes are never mistaken for commands.  A partial line is kept
for the next chunk. -/
private partial def pumpLines (onLine : String → Async Unit) (state : LineState) :
    Async LineState := do
  if state.skip > 0 then
    let available := state.buffer.size - state.index
    let taken := min state.skip available
    let state := { state with index := state.index + taken, skip := state.skip - taken }
    if state.skip > 0 then
      return state
    else
      pumpLines onLine state
  else
    match crlfFrom state.buffer state.index with
    | none =>
      let remaining := state.buffer.extract state.index state.buffer.size
      return { buffer := remaining, index := 0, skip := 0 }
    | some stop =>
      let line := (String.fromUTF8? (state.buffer.extract state.index stop)).getD ""
      onLine line
      let fields := line.splitOn " "
      let payloadSize : Option Nat :=
        match fields with
        | "PUB" :: _ => fields.getLast?.bind (fun field => field.toNat?)
        | _ => none
      pumpLines onLine
        { state with
            index := stop + 2
            skip := (payloadSize.map (· + 2)).getD 0 }

/-- Record a peer's dialogue: send the greeting, then parse and record every
NATS command line the client sends, counting the payload bytes it receives. -/
private def recordingDialogue (lines : IO.Ref (List String))
    (bytesReceived : IO.Ref Nat) (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary eventGreeting.toUTF8) with
  | .ok () => pure ()
  | .error _ => return
  let onLine (line : String) : Async Unit := do
    if !line.isEmpty then
      lines.modify (· ++ [line])
    if line == "PING" then
      match ← session.send (.binary "PONG\r\n".toUTF8) with
      | .ok () => pure ()
      | .error _ => pure ()
  let mut state : LineState := {}
  repeat
    match ← session.recv with
    | none => break
    | some (.text _) => break
    | some (.binary bytes) => do
      bytesReceived.modify (· + bytes.size)
      state := { state with buffer := state.buffer ++ bytes }
      state ← pumpLines onLine state

/-- A loopback WebSocket/NATS peer that records every NATS command line it
receives, in order, and counts the command bytes it has received.

The post-close check needs the peer's own observation: the client's refusal is
the local half, and the recorded command stream and byte count are the wire
half.  The byte count covers a partial write that never became a whole line. -/
structure RecordingPeer where
  private server : LeanWs.Server
  /-- Every complete NATS command line the peer received, in order. -/
  lines : IO.Ref (List String)
  /-- The number of command payload bytes the peer received. -/
  bytesReceived : IO.Ref Nat

/-- The loopback port the recording peer listens on. -/
def RecordingPeer.port (peer : RecordingPeer) : UInt16 := peer.server.localAddr.port

/-- The host the recording peer listens on: loopback only. -/
def RecordingPeer.host (_ : RecordingPeer) : String := "127.0.0.1"

/-- Start the recording peer. -/
def RecordingPeer.start : IO RecordingPeer := do
  let lines ← IO.mkRef ([] : List String)
  let bytesReceived ← IO.mkRef 0
  let server ← serveLoopback (fun session => recordingDialogue lines bytesReceived session)
  return { server, lines, bytesReceived }

/-- Stop the peer and every session it holds. -/
def RecordingPeer.shutdown (peer : RecordingPeer) : IO Unit :=
  Async.block peer.server.shutdown

/-- A loopback WebSocket/NATS peer that answers the client's first `PING`
immediately and holds the second one's `PONG` until the check releases it.

The drain check uses the hold to separate the two gates a drain waits on: the
request it is still waiting for settles on its own deadline while the `PONG` is
held, so a drain that ends before the release ended without the acknowledgement. -/
structure DrainPeer where
  private server : LeanWs.Server
  /-- How many `PING`s the peer has read. -/
  pings : IO.Ref Nat
  /-- Resolves when the peer has read the second `PING`. -/
  secondPingSeen : IO.Promise Unit
  /-- Resolving this lets the peer answer the second `PING` with `PONG`. -/
  releasePong : IO.Promise Unit
  /-- Resolves when the peer has written the second `PONG`. -/
  pongSent : IO.Promise Unit

/-- The drain peer's dialogue: greeting, then answer the first `PING` and gate
the second. -/
private def drainDialogue (pings : IO.Ref Nat)
    (secondPingSeen releasePong pongSent : IO.Promise Unit)
    (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary eventGreeting.toUTF8) with
  | .ok () => pure ()
  | .error _ => return
  let onLine (line : String) : Async Unit := do
    if line == "PING" then
      let count ← pings.modifyGet (fun count => (count + 1, count + 1))
      if count == 1 then
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () => pure ()
        | .error _ => pure ()
      else do
        IO.Promise.resolve () secondPingSeen
        await releasePong
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () => IO.Promise.resolve () pongSent
        | .error _ => pure ()
  let mut state : LineState := {}
  repeat
    match ← session.recv with
    | none => break
    | some (.text _) => break
    | some (.binary bytes) => do
      state := { state with buffer := state.buffer ++ bytes }
      state ← pumpLines onLine state

/-- The loopback port the drain peer listens on. -/
def DrainPeer.port (peer : DrainPeer) : UInt16 := peer.server.localAddr.port

/-- The host the drain peer listens on: loopback only. -/
def DrainPeer.host (_ : DrainPeer) : String := "127.0.0.1"

/-- Start the drain peer. -/
def DrainPeer.start : IO DrainPeer := do
  let pings ← IO.mkRef 0
  let secondPingSeen ← IO.Promise.new
  let releasePong ← IO.Promise.new
  let pongSent ← IO.Promise.new
  let server ← serveLoopback
    (fun session => drainDialogue pings secondPingSeen releasePong pongSent session)
  return { server, pings, secondPingSeen, releasePong, pongSent }

/-- Stop the peer, releasing anything it is holding, and every session. -/
def DrainPeer.shutdown (peer : DrainPeer) : IO Unit := do
  IO.Promise.resolve () peer.releasePong
  Async.block peer.server.shutdown

end Nats.Transport.WS.Test
