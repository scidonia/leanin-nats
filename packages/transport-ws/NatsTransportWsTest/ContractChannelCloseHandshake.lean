/-
  WS21 — Closing an idle channel sends a WebSocket CLOSE and completes within
  its bound.

  Actor: a caller holding a public `Nats.Transport.WS.Channel`.
  Boundary: the public `Channel.close`.
  Given: a deterministic loopback peer completes the RFC 6455 upgrade and
  parses the client's control frames; no receive has been started, so no read
  is in flight.  The peer withholds its answering CLOSE frame until the check
  releases it.
  When: the caller invokes `Channel.close` with a configured close bound.
  Then: at a midpoint of the peer's withheld reply the close is still pending;
  the peer is then told to answer, and `Channel.close` returns without a
  failure, no later than that bound.

  The check drives only `Channel.connect`, `Channel.close` and the peer.  The
  pending midpoint is the discriminating observation: a close that cancels its
  carrier returns before the peer's answering CLOSE frame, so its success does
  not establish the closing handshake even when the frame was emitted.
-/
import NatsTransport.WS.Channel
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import Std.Async
import Std.Async.TCP
import Std.Sync.Channel
import Http.WebSocket.Frame
import Http.WebSocket.Handshake

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract
open Std
open Std.Async

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "close: an idle channel sends a WebSocket CLOSE, the peer answers it, and the close completes within its bound"

/-- The close bound the channel is configured with. -/
private def closeBoundMs : Nat := 2000

/-- How long the peer's observation of the client's CLOSE is awaited. -/
private def peerDeadlineMs : Nat := 3000

/-- The bounded window in which the close must remain pending while the peer
holds its answering CLOSE frame behind the latch. -/
private def pendingWindowMs : Nat := 500

/-- The upper bound on the close's completion as the check observes it.  It is
wider than the configured bound so a close that honours its bound is observed
inside it, and the configured bound is asserted separately. -/
private def observationBoundMs : Nat := 4000

/-- The channel options: loopback timeouts, and the close bound this check
states. -/
private def options : Options :=
  { connectTimeoutMs := 2000
    handshakeTimeoutMs := 2000
    closeTimeoutMs := closeBoundMs }

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-! ## The loopback peer

The shared peer fixture answers a client CLOSE inside its receive call, so this
check needs its own small server side: it completes the upgrade, parses client
frames, records the close, and answers it. -/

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

/-- Encode one unmasked server frame. -/
private def encodeServer (opcode : UInt8) (payload : ByteArray) : ByteArray := Id.run do
  let length := payload.size
  let mut header : Array UInt8 := #[0x80 ||| opcode]
  if length < 126 then
    header := header.push length.toUInt8
  else if length < 65536 then
    header := header.push 126
    header := header.push (length >>> 8).toUInt8
    header := header.push (length &&& 0xFF).toUInt8
  else
    header := header.push 127
    for shift in [56, 48, 40, 32, 24, 16, 8, 0] do
      header := header.push ((length >>> shift) &&& 0xFF).toUInt8
  return ByteArray.mk header ++ payload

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

/-- Read client frames until the CLOSE, record it, hold the answering CLOSE
behind the latch, then answer and end. -/
private partial def readFrames (socket : Std.Async.TCP.Socket.Client) (pending : ByteArray)
    (closeSeen releaseCloseReply replySent : IO.Promise Unit)
    (endedWithoutClose : IO.Ref Bool) : Async Unit := do
  match decodeClient pending with
  | .error message => throw (IO.userError message)
  | .ok (some (frame, rest)) =>
      if frame.opcode == 0x8 then
        IO.Promise.resolve () closeSeen
        -- The client's CLOSE is parsed and recorded; the answering CLOSE stays
        -- behind the latch so the check can observe the close's pending state.
        await releaseCloseReply
        try
          socket.sendAll #[encodeServer 0x8 ByteArray.empty]
          IO.Promise.resolve () replySent
        catch _ => pure ()
        try socket.shutdown catch _ => pure ()
        return
      else
        readFrames socket rest closeSeen releaseCloseReply replySent endedWithoutClose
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
            readFrames socket (pending ++ chunk) closeSeen releaseCloseReply replySent
              endedWithoutClose

/-- A running peer and what the check observes of it. -/
private structure ClosePeer where
  /-- The address the listener bound, including the port the OS chose. -/
  localAddr : Std.Net.SocketAddress
  /-- Resolves when the peer has parsed the client's CLOSE frame. -/
  closeSeen : IO.Promise Unit
  /-- Resolving this releases the peer's answering CLOSE frame. -/
  releaseCloseReply : IO.Promise Unit
  /-- Resolves when the peer has written its answering CLOSE frame. -/
  replySent : IO.Promise Unit
  /-- Set when the carrier ended before a CLOSE frame arrived. -/
  endedWithoutClose : IO.Ref Bool
  /-- The accepted session, so teardown releases a peer still waiting. -/
  session : IO.Ref (Option Std.Async.TCP.Socket.Client)
  /-- The accept and dialogue task. -/
  task : Task (Except IO.Error Unit)

/-- The port the peer listens on. -/
private def ClosePeer.port (peer : ClosePeer) : UInt16 := peer.localAddr.port

/-- Complete the upgrade, then read client frames until the CLOSE. -/
private def serve (closeSeen releaseCloseReply replySent : IO.Promise Unit)
    (endedWithoutClose : IO.Ref Bool)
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
          readFrames socket rest closeSeen releaseCloseReply replySent endedWithoutClose

/-- Bind loopback, accept one connection, and run the peer's side. -/
private def ClosePeer.start : IO ClosePeer := do
  let closeSeen ← IO.Promise.new
  let releaseCloseReply ← IO.Promise.new
  let replySent ← IO.Promise.new
  let endedWithoutClose ← IO.mkRef false
  let session ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind loopback
  listener.listen 16
  let localAddr ← listener.getSockName
  let task ← IO.asTask (Async.block
    (serve closeSeen releaseCloseReply replySent endedWithoutClose session listener))
  return { localAddr, closeSeen, releaseCloseReply, replySent, endedWithoutClose, session, task }

/-- Release a peer still holding its session and wait for its task. -/
private def ClosePeer.shutdown (peer : ClosePeer) : IO Unit := do
  -- A peer still holding its answering CLOSE must be released before its task
  -- can end, so teardown never leaves it waiting on a latch nobody resolves.
  if !(← peer.releaseCloseReply.isResolved) then
    IO.Promise.resolve () peer.releaseCloseReply
  match ← peer.session.get with
  | some socket =>
      try Async.block socket.shutdown catch _ => pure ()
  | none => pure ()
  match ← Nats.Transport.WS.Test.awaitWithin peer.task 3000 with
  | none => pure ()
  | some (.ok ()) => pure ()
  | some (.error error) => throw error

/-- Connect to the peer and drive the close while the peer holds its answer. -/
private def exercise (peer : ClosePeer) : IO (Option String) := do
  let some uri := Std.Http.URI.parse? s!"ws://127.0.0.1:{peer.port}"
    | return some "setup: the check's own ws:// URI did not parse"
  match ← Channel.connect uri options with
  | .error error =>
      return some s!"setup: the channel did not connect to the loopback peer: {error}"
  | .ok channel =>
      let started ← IO.monoMsNow
      let task ← IO.asTask do
        try
          Channel.close channel
          return (none : Option String)
        catch error =>
          return some error.toString
      let seen ← Nats.Transport.WS.Test.awaitPromise peer.closeSeen peerDeadlineMs
      if !seen then
        if ← peer.endedWithoutClose.get then
          return some
            "the peer observed the carrier end without a client CLOSE frame"
        else
          return some
            s!"the peer did not observe a client CLOSE frame within {peerDeadlineMs} ms"
      -- The peer holds its answering CLOSE behind the latch, so a close that
      -- runs the handshake cannot complete inside this window.  A close that
      -- cancels its carrier returns here instead, before the peer answers.
      match ← Nats.Transport.WS.Test.awaitWithin task pendingWindowMs with
      | some (.error error) =>
          return some
            s!"the close task failed while the peer withheld its CLOSE: {error}"
      | some (.ok (some message)) =>
          return some
            s!"the close failed while the peer withheld its CLOSE frame: {message}"
      | some (.ok none) =>
          let elapsed := (← IO.monoMsNow) - started
          return some
            s!"the close returned {elapsed} ms after it began while the peer was \
               still holding its answering CLOSE frame; an idle close must stay \
               pending until that reply completes the handshake"
      | none =>
          IO.Promise.resolve () peer.releaseCloseReply
          match ← Nats.Transport.WS.Test.awaitWithin task observationBoundMs with
          | none =>
              return some
                s!"the close did not return within {observationBoundMs} ms of the peer's answering CLOSE"
          | some (.error error) =>
              return some s!"the close task failed: {error}"
          | some (.ok result) =>
              let elapsed := (← IO.monoMsNow) - started
              let replied ← Nats.Transport.WS.Test.awaitPromise peer.replySent peerDeadlineMs
              if !replied then
                return some "the peer did not send its answering CLOSE frame"
              match result with
              | some message => return some s!"the close failed: {message}"
              | none =>
                  if elapsed > closeBoundMs then
                    return some
                      s!"the close completed after {elapsed} ms, past its {closeBoundMs} ms bound"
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
