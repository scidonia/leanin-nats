/-
  A loopback WebSocket server for the package's deterministic NATS peers.

  The carrier package no longer depends on a third-party WebSocket
  implementation, and the shared client is client-only, so the contract peers
  drive a small server side of their own.  It completes the RFC 6455 upgrade
  over a `Std.Async` TCP listener on loopback, accepts masked client frames,
  delivers each binary message's payload to the dialogue, writes the dialogue's
  replies as unmasked server frames, and answers a close frame with one of its
  own.

  This is a test fixture, not a second supported WebSocket implementation.  A
  dialogue exchanges whole binary messages, which is exactly what the NATS
  carrier sends; fragmentation from the client is not exercised and is refused
  rather than assembled.
-/
import Std.Async
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel
import Http.WebSocket.Frame
import Http.WebSocket.Handshake

namespace Nats
namespace Transport
namespace WS
namespace Test
namespace Peer

open Std
open Std.Async

/-- One whole message a peer dialogue sends or receives. -/
inductive Message where
  /-- A text message, already validated as UTF-8. -/
  | text (value : String)
  /-- A binary message. -/
  | binary (value : ByteArray)

/-- Why a peer dialogue's send did not reach the client. -/
inductive SendError where
  /-- The session has already ended. -/
  | closed
  /-- Writing to the carrier failed. -/
  | failed (message : String)

/-- One accepted connection's peer half. -/
structure Session where
  private mk ::
  /-- The accepted TCP client. -/
  private socket : Std.Async.TCP.Socket.Client
  /-- Bytes read from the carrier that do not yet form one whole frame. -/
  private pending : IO.Ref ByteArray
  /-- Whether this side has ended the session. -/
  private ended : IO.Ref Bool
  /-- One frame write at a time. -/
  private sendLock : Std.Mutex Unit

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

Every frame a client sends is masked; an unmasked one is refused because it
would not be a well-formed client frame.  Fragmented and continuation frames
are refused for the same reason: a dialogue here speaks whole binary messages.
-/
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

/-- Write one frame, serialized with every other write on the session. -/
private def sendRaw (session : Session) (opcode : UInt8) (payload : ByteArray) :
    Async (Except SendError Unit) := do
  if ← session.ended.get then
    return .error .closed
  session.sendLock.atomically fun _ => do
    try
      session.socket.sendAll #[encodeServer opcode payload]
      return .ok ()
    catch error => return .error (.failed (toString error))

/-- Send one whole message as one unmasked server frame. -/
def Session.send (session : Session) (message : Message) : Async (Except SendError Unit) := do
  match message with
  | .text value => sendRaw session 0x1 value.toUTF8
  | .binary value => sendRaw session 0x2 value

/-- End the session: mark it ended and shut the accepted socket down.

The socket's shutdown is best-effort here because the session has already
ended: a peer that closed first may refuse it, and that refusal says nothing
about whether the dialogue served its connection.  A dialogue's own failure
still reaches the server's teardown as that task's result. -/
def Session.close (session : Session) : Async Unit := do
  session.ended.set true
  try session.socket.shutdown catch _ => pure ()

/-- Receive one whole binary or text message, answering a ping and a close.

`none` means the carrier ended or the peer sent its close frame.  A dialogue
stops there; the client has nothing left to answer.  A malformed frame, an
unsupported opcode, and a text frame that is not valid UTF-8 are protocol
failures, not an end: they raise, so the server's teardown reports the failed
dialogue instead of a contract reading a swallowed error as a clean stop. -/
partial def Session.recv (session : Session) : Async (Option Message) := do
  if ← session.ended.get then return none
  let bytes ← session.pending.get
  match decodeClient bytes with
  | .error message =>
      throw (IO.userError s!"the peer received a malformed WebSocket frame: {message}")
  | .ok none =>
      match ← session.socket.recv? 4096 with
      | none => return none
      | some chunk =>
          if chunk.isEmpty then return none
          else
            session.pending.set (bytes ++ chunk)
            session.recv
  | .ok (some (frame, rest)) =>
      session.pending.set rest
      match frame.opcode with
      | 0x9 =>
          let _ ← sendRaw session 0xA frame.payload
          session.recv
      | 0xA => session.recv
      | 0x8 =>
          let _ ← sendRaw session 0x8 ByteArray.empty
          session.close
          return none
      | 0x2 => return some (.binary frame.payload)
      | 0x1 =>
          match String.fromUTF8? frame.payload with
          | some text => return some (.text text)
          | none =>
              throw (IO.userError
                "the peer received a text frame that is not valid UTF-8")
      | opcode =>
          throw (IO.userError
            s!"the peer received an unsupported WebSocket opcode {opcode}")

/-- A bound listener and the work it started. -/
structure Server where
  /-- The address the listener bound, including the port the OS chose. -/
  localAddr : Std.Net.SocketAddress
  /-- Closed to release the pending accept. -/
  private stopping : Std.CloseableChannel.Sync Unit
  /-- The accepted sessions, so shutdown can release them. -/
  private sessions : IO.Ref (Array Session)
  /-- The running dialogue tasks. -/
  private tasks : IO.Ref (Array (Task (Except IO.Error Unit)))
  /-- The accept loop. -/
  private acceptTask : Task (Except IO.Error Unit)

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

/-- Complete the upgrade on one accepted connection, or refuse it.

A request without a `Sec-WebSocket-Key` is not an upgrade; the peer answers
`400` and drops the connection instead of running a dialogue on it. -/
private def upgrade (socket : Std.Async.TCP.Socket.Client) :
    Async (Option Session) := do
  match ← readHead socket ByteArray.empty 64 with
  | none => return none
  | some (head, rest) =>
      let some key := headerValue head "Sec-WebSocket-Key"
        | do
            try socket.sendAll #[("HTTP/1.1 400 Bad Request\r\n\r\n").toUTF8]
            catch _ => pure ()
            try socket.shutdown catch _ => pure ()
            return none
      let accept := Http.WebSocket.Handshake.acceptKey key
      let response :=
        "HTTP/1.1 101 Switching Protocols\r\n" ++
        "Upgrade: websocket\r\n" ++
        "Connection: Upgrade\r\n" ++
        s!"Sec-WebSocket-Accept: {accept}\r\n\r\n"
      try
        socket.sendAll #[response.toUTF8]
      catch _ => return none
      let pending ← IO.mkRef rest
      let ended ← IO.mkRef false
      let sendLock ← Std.Mutex.new ()
      return some ⟨socket, pending, ended, sendLock⟩

/-- Accept connections until `stopping` is closed, serving the upgrade and a
dialogue on each. -/
private partial def acceptLoop (listener : Std.Async.TCP.Socket.Server)
    (stopping : Std.CloseableChannel.Sync Unit) (sessions : IO.Ref (Array Session))
    (tasks : IO.Ref (Array (Task (Except IO.Error Unit))))
    (dialogue : Session → Async Unit) : Async Unit := do
  let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
    { selector := Std.Async.TCP.Socket.Server.acceptSelector listener
      cont := fun client => pure (some client) }
  let released : Selectable (Option Std.Async.TCP.Socket.Client) :=
    { selector := Std.CloseableChannel.recvSelector stopping
      cont := fun _ => pure (none : Option Std.Async.TCP.Socket.Client) }
  match ← Selectable.one #[accepted, released] with
  | none => pure ()
  | some client =>
      match ← upgrade client with
      | none => acceptLoop listener stopping sessions tasks dialogue
      | some session =>
          sessions.modify (·.push session)
          let task ← IO.asTask (Async.block (dialogue session))
          tasks.modify (·.push task)
          acceptLoop listener stopping sessions tasks dialogue

/-- Bind `address` and serve the upgrade and the dialogue on every connection.

`dialogue` runs per accepted connection until the client ends it or the session
is shut down.  The returned server is already listening; its accept loop runs in
its own task and `shutdown` releases it. -/
def Server.serve (address : Std.Net.SocketAddress) (dialogue : Session → Async Unit) :
    Async Server := do
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind address
  listener.listen 64
  let localAddr ← listener.getSockName
  let stopping ←
    (Std.CloseableChannel.new (capacity := none) : IO (Std.CloseableChannel.Sync Unit))
  let sessions ← IO.mkRef (#[] : Array Session)
  let tasks ← IO.mkRef (#[] : Array (Task (Except IO.Error Unit)))
  -- The accept loop's own failure is kept as this task's result and reported
  -- by `shutdown`, after every other task has been joined.
  let acceptTask ← IO.asTask (Async.block (acceptLoop listener stopping sessions tasks dialogue))
  return { localAddr, stopping, sessions, tasks, acceptTask }

/-- Stop the listener, release every session, and wait for the work to end.

Every task is joined before a failure is raised: an accept-loop failure and
each dialogue's failure are kept and reported, so a peer that stops serving is
never mistaken for a clean teardown.  The listener's accept task is the first
result read, and the first failure seen is the one reported once all tasks have
finished. -/
def Server.shutdown (server : Server) : Async Unit := do
  Std.CloseableChannel.Sync.close server.stopping
  for session in (← server.sessions.get) do
    session.close
  let mut failure : Option IO.Error := none
  match server.acceptTask.get with
  | .ok () => pure ()
  | .error error => failure := some error
  for task in (← server.tasks.get) do
    match task.get with
    | .ok () => pure ()
    | .error error =>
        if failure.isNone then
          failure := some error
  match failure with
  | some error =>
      throw (IO.userError s!"the WebSocket peer's teardown observed a failed task: {error}")
  | none => pure ()

end Peer
end Test
end WS
end Transport
end Nats
