/-
  Deterministic loopback WebSocket/NATS peers for the lifecycle contracts.

  Both peers are WebSocket listeners on `127.0.0.1` and a port the OS chooses.
  They complete the RFC 6455 upgrade through `leanws`'s server side, write one
  binary `INFO` greeting, and then read the client's binary NATS commands.  A
  command line is taken from the byte stream by its `\r\n`, and a `PUB` body is
  skipped by the length its line declares, so a payload is never mistaken for a
  command.

  `DrainPeer` answers the first `PING` at once and holds every later `PONG`
  until the check releases it, recording both the PONG it wrote and whether the
  held write happened.  `RecordingPeer` answers every `PING` and records the
  complete command lines and the raw command byte count it received.  Neither
  reaches a broker process, another host, or a wait a check does not bound.
-/
import LeanWs
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async

/-- The greeting both lifecycle peers speak first: the `INFO` line a NATS
server sends, carried as one binary WebSocket message. -/
private def lifecycleGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NATS-WS-LIFECYCLE\""
    , "\"server_name\":\"lifecycle-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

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
CRLF.  A partial line is kept for the next chunk. -/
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

/-- Serve one WebSocket/NATS peer on loopback, on a port the OS chooses. -/
private def serveLoopback (dialogue : LeanWs.Session → Async Unit) : IO LeanWs.Server := do
  let address : Std.Net.SocketAddress :=
    .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }
  let onUpgrade (request : Std.Http.Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  Async.block <|
    LeanWs.Server.serve address { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => dialogue session)

/-! ## The drain peer -/

/-- A loopback WebSocket/NATS peer that answers the first `PING` immediately and
holds every later `PING`'s `PONG` until the check releases it.

`pongsWritten` counts the PONG frames the peer actually wrote, so a check can
distinguish the establishing flush's PONG from the held drain PONG on one
counter.  `firstPongSent` and `pongSent` resolve when those writes completed,
and `secondPingSeen` when the peer read the drain's own `PING`. -/
structure DrainPeer where
  private server : LeanWs.Server
  /-- How many `PING`s the peer has read. -/
  pings : IO.Ref Nat
  /-- How many `PONG` frames the peer has written. -/
  pongsWritten : IO.Ref Nat
  /-- Resolves when the establishing flush's `PONG` was written. -/
  firstPongSent : IO.Promise Unit
  /-- Resolves when the peer has read the drain's `PING`. -/
  secondPingSeen : IO.Promise Unit
  /-- Resolving this lets the peer answer the drain's `PING`. -/
  releasePong : IO.Promise Unit
  /-- Resolves when the peer has written the drain's `PONG`. -/
  pongSent : IO.Promise Unit

/-- The drain peer's dialogue: greeting, then answer the first `PING` and hold
every later one until the release. -/
private def drainDialogue (pings pongsWritten : IO.Ref Nat)
    (firstPongSent secondPingSeen releasePong pongSent : IO.Promise Unit)
    (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary lifecycleGreeting.toUTF8) with
  | .ok () => pure ()
  | .error _ => return
  let onLine (line : String) : Async Unit := do
    if line == "PING" then
      let count ← pings.modifyGet (fun count => (count + 1, count + 1))
      if count == 1 then
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () =>
          pongsWritten.modify (· + 1)
          IO.Promise.resolve () firstPongSent
        | .error _ => pure ()
      else do
        IO.Promise.resolve () secondPingSeen
        await releasePong
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () =>
          pongsWritten.modify (· + 1)
          IO.Promise.resolve () pongSent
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
  let pongsWritten ← IO.mkRef 0
  let firstPongSent ← IO.Promise.new
  let secondPingSeen ← IO.Promise.new
  let releasePong ← IO.Promise.new
  let pongSent ← IO.Promise.new
  let server ← serveLoopback
    (fun session => drainDialogue pings pongsWritten
      firstPongSent secondPingSeen releasePong pongSent session)
  return { server, pings, pongsWritten, firstPongSent, secondPingSeen, releasePong, pongSent }

/-- Stop the peer, releasing anything it is holding, and every session. -/
def DrainPeer.shutdown (peer : DrainPeer) : IO Unit := do
  IO.Promise.resolve () peer.releasePong
  Async.block peer.server.shutdown

/-! ## The recording peer -/

/-- A loopback WebSocket/NATS peer that records every complete NATS command
line it receives, in order, counts the raw command bytes it received, and
answers each `PING` with `PONG`.

The command-byte count covers a partial write that never became a whole line,
so a check can state that a command produced no wire output at all rather than
only that no complete line appeared. -/
structure RecordingPeer where
  private server : LeanWs.Server
  /-- Every complete NATS command line the peer received, in order. -/
  lines : IO.Ref (List String)
  /-- The number of binary command bytes the peer received. -/
  bytesReceived : IO.Ref Nat

/-- The recording peer's dialogue: greeting, then record and answer the client's
commands until the session ends. -/
private def recordingDialogue (lines : IO.Ref (List String))
    (bytesReceived : IO.Ref Nat) (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary lifecycleGreeting.toUTF8) with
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

end Nats.Transport.WS.Test.Contract
