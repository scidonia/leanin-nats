/-
  WS22a — A detailed close reports a peer's withheld close reply as a typed
  transport deadline failure.

  Actor: a caller holding a public `Nats.Transport.WS.Channel`.
  Boundary: the public `Channel.closeDetailed`.
  Given: a deterministic loopback peer completes the RFC 6455 upgrade and
  parses the client's frames; no receive has been started, and the channel is
  configured with a short close bound.  The peer records the client's CLOSE
  frame and withholds its own CLOSE reply while keeping the session open.
  When: the caller invokes `Channel.closeDetailed`.
  Then: the call returns `.error (.transport message)`, whose message contains
  the production rendering of the expired deadline, no sooner than the
  configured bound elapsed and within the check's observation bound; the
  peer's recorded CLOSE frame is the affirmative control.

  The check drives only `Channel.connect`, `Channel.closeDetailed` and the
  peer.  A detailed close that returns `.ok ()`, that reports a `.tls` variant,
  or that raises instead of returning is the failure this scenario observes:
  the withheld reply makes the expired deadline the only cause available.
-/
import NatsTransport.WS.Channel
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import Std.Async
import Std.Async.TCP
import Std.Sync.Channel
import TransportStd
import Http.WebSocket.Frame
import Http.WebSocket.Handshake

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract
open Std
open Std.Async

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "closeDetailed: a peer that withholds its answering CLOSE returns a typed transport deadline failure"

/-- The short close bound the channel is configured with. -/
private def closeBoundMs : Nat := 300

/-- How long the peer's observation of the client's CLOSE is awaited. -/
private def peerDeadlineMs : Nat := 3000

/-- The upper bound on the detailed close's completion as the check observes it. -/
private def observationBoundMs : Nat := 4000

/-- The channel options: loopback timeouts, and the short close bound this
check states. -/
private def options : Options :=
  { connectTimeoutMs := 2000
    handshakeTimeoutMs := 2000
    closeTimeoutMs := closeBoundMs }

/-- The production rendering of the expired deadline, so the check does not
retype the wording a failure has to carry. -/
private def deadlineText : String := TransportStd.Error.toString .deadlineExpired

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-! ## The loopback peer

The shared peer fixture answers a client CLOSE inside its receive call, so this
check needs its own small server side: it completes the upgrade, parses client
frames, records the close, and deliberately writes no answering close. -/

/-- One decoded client frame. -/
private structure RawFrame where
  fin : Bool
  opcode : UInt8
  payload : ByteArray

/-- Read a big-endian unsigned integer of `count` octets starting at `offset`. -/
private def readBig (bytes : ByteArray) (offset count : Nat) : Nat := Id.run do
  let mut value := 0
  for index in [0:count] do
    value := (value <<< 8) ||| (bytes.get! (offset + index)).toNat
  return value

/-- Decode one masked client frame, or report that more bytes are needed.
Fragmented client frames are refused: the carrier sends one whole message per
frame, and this peer only needs the client's control frame. -/
private def decodeClient (bytes : ByteArray) : Except String (Option (RawFrame × ByteArray)) := do
  if bytes.size < 2 then return none
  let first := bytes.get! 0
  let fin := (first &&& 0x80) != 0
  let opcode := first &&& 0x0F
  let second := bytes.get! 1
  if (second &&& 0x80) == 0 then
    throw "a client frame arrived unmasked"
  let length7 := (second &&& 0x7F).toNat
  let (length, headerLength) ←
    if length7 < 126 then
      pure (length7, 2)
    else if length7 == 126 then
      if bytes.size < 4 then return none
      pure (readBig bytes 2 2, 4)
    else
      if bytes.size < 10 then return none
      pure (readBig bytes 2 8, 10)
  if bytes.size < headerLength + 4 + length then return none
  let mask := bytes.extract headerLength (headerLength + 4)
  let masked := bytes.extract (headerLength + 4) (headerLength + 4 + length)
  let payload := ByteArray.mk <|
    masked.data.mapIdx fun index octet => octet ^^^ mask.get! (index % 4)
  let rest := bytes.extract (headerLength + 4 + length) bytes.size
  return some (⟨fin, opcode, payload⟩, rest)

/-- The offset just past the request head's final CRLF, when the buffer holds it. -/
private partial def headEnd (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 3 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 &&
      bytes.get! (index + 2) == 13 && bytes.get! (index + 3) == 10 then
    some (index + 4)
  else
    headEnd bytes (index + 1)

/-- Trim ASCII whitespace from both ends of a header field. -/
private def trimField (value : String) : String := value.trimAscii.toString

/-- One request header's value, matched case-insensitively. -/
private def headerValue (head : String) (name : String) : Option String :=
  (head.splitOn "\r\n").findSome? fun line =>
    match line.splitOn ":" with
    | key :: rest =>
        if (trimField key).toLower == name.toLower then
          some (trimField (String.intercalate ":" rest))
        else
          none
    | [] => none

/-- Read the upgrade request head, bounded by `remaining` reads. -/
private partial def readHead (socket : Std.Async.TCP.Socket.Client) (buffer : ByteArray)
    (remaining : Nat) : Async (Option (String × ByteArray)) := do
  match headEnd buffer 0 with
  | some stop =>
      let head := (String.fromUTF8? (buffer.extract 0 stop)).getD ""
      return some (head, buffer.extract stop buffer.size)
  | none =>
      if remaining == 0 then return none
      else
        match ← socket.recv? 4096 with
        | none => return none
        | some chunk =>
            if chunk.isEmpty then return none
            else readHead socket (buffer ++ chunk) (remaining - 1)

/-- Read client frames until the CLOSE.  The CLOSE is recorded and no answering
frame is written: the peer keeps the session open so the client's close
handshake cannot complete. -/
private partial def readFrames (socket : Std.Async.TCP.Socket.Client) (pending : ByteArray)
    (closeSeen : IO.Promise Unit) (endedWithoutClose : IO.Ref Bool) : Async Unit := do
  match decodeClient pending with
  | .error message => throw (IO.userError message)
  | .ok (some (frame, rest)) =>
      if frame.opcode == 0x8 then
        IO.Promise.resolve () closeSeen
        return
      else
        readFrames socket rest closeSeen endedWithoutClose
  | .ok none =>
      match ← socket.recv? 4096 with
      | none =>
          if !(← closeSeen.isResolved) then
            endedWithoutClose.set true
          return
      | some chunk =>
          if chunk.isEmpty then
            if !(← closeSeen.isResolved) then
              endedWithoutClose.set true
            return
          else
            readFrames socket (pending ++ chunk) closeSeen endedWithoutClose

/-- A running peer and what the check observes of it. -/
private structure ClosePeer where
  /-- The address the listener bound, including the port the OS chose. -/
  localAddr : Std.Net.SocketAddress
  /-- Resolves when the peer has parsed the client's CLOSE frame. -/
  closeSeen : IO.Promise Unit
  /-- Set when the carrier ended before a CLOSE frame arrived. -/
  endedWithoutClose : IO.Ref Bool
  /-- The accepted session, so teardown releases a peer still holding it. -/
  session : IO.Ref (Option Std.Async.TCP.Socket.Client)
  /-- The accept and dialogue task. -/
  task : Task (Except IO.Error Unit)

/-- The port the peer listens on. -/
private def ClosePeer.port (peer : ClosePeer) : UInt16 := peer.localAddr.port

/-- Complete the upgrade, then read client frames until the CLOSE. -/
private def serve (closeSeen : IO.Promise Unit) (endedWithoutClose : IO.Ref Bool)
    (session : IO.Ref (Option Std.Async.TCP.Socket.Client))
    (listener : Std.Async.TCP.Socket.Server) : Async Unit := do
  let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
    { selector := Std.Async.TCP.Socket.Server.acceptSelector listener
      cont := fun client => pure (some client) }
  match ← Selectable.one #[accepted] with
  | none => throw (IO.userError "the peer's accept resolved without a connection")
  | some socket =>
      session.set (some socket)
      match ← readHead socket ByteArray.empty 64 with
      | none => throw (IO.userError "the peer read no upgrade request")
      | some (head, rest) =>
          let some key := headerValue head "Sec-WebSocket-Key"
            | throw (IO.userError "the upgrade request carried no Sec-WebSocket-Key")
          let accept := Http.WebSocket.Handshake.acceptKey key
          let response :=
            "HTTP/1.1 101 Switching Protocols\r\n" ++
            "Upgrade: websocket\r\n" ++
            "Connection: Upgrade\r\n" ++
            s!"Sec-WebSocket-Accept: {accept}\r\n\r\n"
          socket.sendAll #[response.toUTF8]
          readFrames socket rest closeSeen endedWithoutClose

/-- Bind loopback, accept one connection, and run the peer's side. -/
private def ClosePeer.start : IO ClosePeer := do
  let closeSeen ← IO.Promise.new
  let endedWithoutClose ← IO.mkRef false
  let session ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind loopback
  listener.listen 16
  let localAddr ← listener.getSockName
  let task ← IO.asTask (Async.block (serve closeSeen endedWithoutClose session listener))
  return { localAddr, closeSeen, endedWithoutClose, session, task }

/-- Release a peer still holding its session and wait for its task. -/
private def ClosePeer.shutdown (peer : ClosePeer) : IO Unit := do
  match ← peer.session.get with
  | some socket =>
      try Async.block socket.shutdown catch _ => pure ()
  | none => pure ()
  match ← Nats.Transport.WS.Test.awaitWithin peer.task 3000 with
  | none => pure ()
  | some (.ok ()) => pure ()
  | some (.error error) => throw error

/-- Connect to the peer and drive the detailed close. -/
private def exercise (peer : ClosePeer) : IO (Option String) := do
  let some uri := Std.Http.URI.parse? s!"ws://127.0.0.1:{peer.port}"
    | return some "setup: the check's own ws:// URI did not parse"
  match ← Channel.connect uri options with
  | .error error =>
      return some s!"setup: the channel did not connect to the loopback peer: {error}"
  | .ok channel =>
      let started ← IO.monoMsNow
      let task ← IO.asTask do
        return (← Channel.closeDetailed channel)
      match ← Nats.Transport.WS.Test.awaitWithin task observationBoundMs with
      | none =>
          return some
            s!"the detailed close did not return within {observationBoundMs} ms"
      | some (.error error) =>
          return some s!"the detailed close task failed: {error}"
      | some (.ok result) =>
          let elapsed := (← IO.monoMsNow) - started
          let seen ← Nats.Transport.WS.Test.awaitPromise peer.closeSeen peerDeadlineMs
          if !seen then
            if ← peer.endedWithoutClose.get then
              return some
                "setup: the peer observed the carrier end without a client CLOSE frame"
            else
              return some
                s!"setup: the peer did not observe a client CLOSE frame within {peerDeadlineMs} ms"
          match result with
          | .ok () =>
              return some
                "the detailed close returned .ok () although the peer withheld its answering CLOSE"
          | .error (.tls error) =>
              return some
                s!"the detailed close reported a typed TLS failure rather than a typed transport failure: {ChannelFailure.message (.tls error)}"
          | .error (.protocol message) =>
              return some
                s!"the detailed close reported a protocol failure rather than a typed transport failure: {message}"
          | .error (.transport message) =>
              if !message.contains deadlineText then
                return some
                  s!"the detailed close reported a transport failure, but its message does not identify the expired close deadline: {message}"
              else if elapsed < closeBoundMs then
                return some
                  s!"the detailed close reported the deadline after {elapsed} ms, before its {closeBoundMs} ms bound expired"
              else
                return none

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← ClosePeer.start
  let outcome ← try
      exercise peer
    finally
      ClosePeer.shutdown peer
  report checkName outcome

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
