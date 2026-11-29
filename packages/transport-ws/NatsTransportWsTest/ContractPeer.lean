/-
  A deterministic WebSocket/NATS peer for the transport checks.

  The peer is a WebSocket listener on `127.0.0.1` and a port the OS chooses.  It
  completes the RFC 6455 upgrade through `leanws`'s server side, writes one
  binary `INFO` greeting, reads the client's binary NATS commands line by line,
  records the `CONNECT` it receives, and answers a flush `PING` with `PONG` only
  when the check releases it.  Nothing outside loopback is reached: no broker
  process, no other host, and no wait a check does not bound itself.
-/
import LeanWs
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async
open Std.Http

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends,
carried as one binary WebSocket message.  The fields are the ones a client acts
on, and `headers` is true so `HPUB`/`HMSG` are offered as a real server does. -/
def greeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-WS-PEER\""
    , "\"server_name\":\"contract-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- A running loopback peer and what a check observes of it. -/
structure Peer where
  /-- The listener, which also names the port the OS chose. -/
  private server : LeanWs.Server
  /-- The `CONNECT` line the client sent, once the peer read one. -/
  connectLine : IO.Ref (Option String)
  /-- Resolves when the peer has read the client's flush `PING`. -/
  pingSeen : IO.Promise Unit
  /-- Resolving this lets the peer answer that `PING` with `PONG`. -/
  releasePong : IO.Promise Unit
  /-- Resolves when the peer has written its `PONG`. -/
  pongSent : IO.Promise Unit

/-- The loopback port the peer listens on. -/
def Peer.port (peer : Peer) : UInt16 := peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
def Peer.host (_ : Peer) : String := "127.0.0.1"

/-- Answer one complete line the client sent.

A `CONNECT` is recorded.  A `PING` announces itself to the check and then
waits for the release, so the flush's wait can be observed while the
acknowledgement does not yet exist; only then is `PONG` written. -/
private def onLine (connectLine : IO.Ref (Option String))
    (pingSeen releasePong pongSent : IO.Promise Unit)
    (session : LeanWs.Session) (line : String) : Async Unit := do
  if line.startsWith "CONNECT " then
    connectLine.set (some line)
  else if line == "PING" then
    IO.Promise.resolve () pingSeen
    await releasePong
    match ← session.send (.binary "PONG\r\n".toUTF8) with
    | .ok () => IO.Promise.resolve () pongSent
    | .error _ => pure ()

/-- Speak the peer's side of the connection until the session ends.

A binary message is a piece of the NATS byte stream: its complete
`\r\n`-terminated lines are answered in order, and a partial line waits for the
rest.  A text message is not a NATS byte stream, so the peer stops. -/
private def converse (connectLine : IO.Ref (Option String))
    (pingSeen releasePong pongSent : IO.Promise Unit)
    (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary greeting.toUTF8) with
  | .ok () => pure ()
  | .error _ => return
  let mut pending : String := ""
  repeat
    match ← session.recv with
    | none => break
    | some (.text _) => break
    | some (.binary bytes) =>
      match String.fromUTF8? bytes with
      | none => break
      | some text =>
        pending := pending ++ text
        let parts := pending.splitOn "\r\n"
        pending := (parts.getLast?).getD ""
        for line in parts.dropLast do
          onLine connectLine pingSeen releasePong pongSent session line

/-- Start the peer: bind loopback, accept the upgrade, and hold the dialogue. -/
def Peer.start : IO Peer := do
  let connectLine ← IO.mkRef (none : Option String)
  let pingSeen ← IO.Promise.new
  let releasePong ← IO.Promise.new
  let pongSent ← IO.Promise.new
  let onUpgrade (request : Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  let server ← Async.block <|
    LeanWs.Server.serve loopback { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => converse connectLine pingSeen releasePong pongSent session)
  return { server, connectLine, pingSeen, releasePong, pongSent }

/-- Stop the listener and release anything it is still holding.

The release is resolved first: a dialogue still holding the `PONG` would
otherwise keep the listener's shutdown waiting on it.  `shutdown` then aborts
every session and waits for the tasks to end. -/
def Peer.shutdown (peer : Peer) : IO Unit := do
  IO.Promise.resolve () peer.releasePong
  Async.block peer.server.shutdown

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Poll `ready` until it holds or `deadlineMs` passes.

Polling keeps each wait bounded without leaving a losing task behind: the loop
stops as soon as `ready` holds, and otherwise re-checks the deadline between
short sleeps, so the wait cannot outlive the deadline it was given. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadlineMs then
    return false
  else do
    sleepMillis 5
    pollUntil deadlineMs ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
def awaitBounded (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  pollUntil deadline (do return (← promise.isResolved))

/-- Wait for a task for at most `milliseconds`; `true` when it finished. -/
def awaitTaskBounded (task : Task α) (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  pollUntil deadline (do return (← IO.hasFinished task))

/-- Wait for the peer's recorded `CONNECT` line for at most `milliseconds`.

Returns the line the peer read, or `none` when it read no `CONNECT` within the
deadline.  The wait polls the record the peer already keeps, so a line that
arrives at any point before the deadline is observed.
-/
def awaitConnectLine (peer : Peer) (milliseconds : Nat) : IO (Option String) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let _ ← pollUntil deadline (do return (← peer.connectLine.get).isSome)
  peer.connectLine.get

/-- Report one check's outcome: its own name, and the detail its assertion
observed when it did not hold.  The status is the process's status. -/
def report (name : String) (detail : Option String) : IO UInt32 := do
  match detail with
  | none =>
    IO.println s!"PASS  {name}"
    (← IO.getStdout).flush
    return 0
  | some text =>
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 1

end Nats.Transport.WS.Test.Contract
