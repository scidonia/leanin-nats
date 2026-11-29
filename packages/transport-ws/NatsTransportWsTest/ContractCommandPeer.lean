/-
  A deterministic WebSocket/NATS peer for the command contracts.

  The peer is a WebSocket listener on `127.0.0.1` and a port the OS chooses.  It
  completes the RFC 6455 upgrade through `leanws`'s server side, writes one
  binary `INFO` greeting, reads the client's binary NATS commands, and answers
  them in the order it read them: `SUB`/`UNSUB` maintain the live subscription
  table, `PUB` is taken by the body length its command declares, and `PING` is
  answered with `PONG` only after the commands before it have been carried out.
  A payload is therefore carried as bytes: a body that is not UTF-8, or one that
  contains `\r\n`, is read unchanged rather than as text.

  What the peer does with a publication is its mode.  `echo` delivers it back to
  the active subscription on that subject, `respond` answers on the reply
  subject the publication itself carried, and `silent` accepts the publication
  and sends nothing.  It records the `CONNECT` it read, every `UNSUB` sid, the
  reply subject and subject of the last publication that carried a reply, and
  the live subscription table, so a check can bind what the client actually put
  on the wire to what it reported to its caller.  Nothing outside loopback is
  reached: no broker process and no other host.
-/
import LeanWs
import Nats.Wire
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async
open Std.Http

/-- What the peer does with a publication it reads. -/
inductive Mode where
  /-- Deliver the publication back to the active subscription on its subject. -/
  | echo
  /-- Answer on the reply subject the publication carried, with this payload. -/
  | respond (payload : ByteArray)
  /-- Accept the publication and send nothing. -/
  | silent

/-- The peer's mode and the record it keeps of the dialogue.

`connectLine` is the `CONNECT` the client sent, once the peer read one.
`unsubs` is every `UNSUB` sid in the order the peer read it.  `requestReply`
and `requestSubject` are the reply subject and subject of the last publication
that carried a reply, read from that publication's own command line.
`subscriptions` is the live (subject, sid) pairs, in the order they were made,
with an unsubscribed sid removed. -/
structure PeerState where
  /-- What the peer does with a publication. -/
  mode : Mode
  /-- The `CONNECT` line the client sent. -/
  connectLine : IO.Ref (Option String)
  /-- The `UNSUB` sids the peer read, in order. -/
  unsubs : IO.Ref (List String)
  /-- The reply subject of the last publication that carried one. -/
  requestReply : IO.Ref (Option String)
  /-- The subject of the last publication that carried a reply. -/
  requestSubject : IO.Ref (Option String)
  /-- The live subscription table, as (subject, sid) pairs. -/
  subscriptions : IO.Ref (List (String × String))

/-- A running loopback peer. -/
structure CommandPeer where
  private mk ::
  /-- The listener, which also names the port the OS chose. -/
  server : LeanWs.Server
  /-- The mode and the record of the dialogue. -/
  state : PeerState

/-- The `CONNECT` line the peer read, once it read one. -/
def CommandPeer.connectLine (peer : CommandPeer) : IO.Ref (Option String) :=
  peer.state.connectLine

/-- The `UNSUB` sids the peer read, in the order it read them. -/
def CommandPeer.unsubs (peer : CommandPeer) : IO.Ref (List String) :=
  peer.state.unsubs

/-- The reply subject of the last publication that carried one. -/
def CommandPeer.requestReply (peer : CommandPeer) : IO.Ref (Option String) :=
  peer.state.requestReply

/-- The subject of the last publication that carried a reply. -/
def CommandPeer.requestSubject (peer : CommandPeer) : IO.Ref (Option String) :=
  peer.state.requestSubject

/-- The live (subject, sid) pairs the peer tracks, in the order they were made. -/
def CommandPeer.subscriptions (peer : CommandPeer) : IO.Ref (List (String × String)) :=
  peer.state.subscriptions

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends,
carried as one binary WebSocket message.  The fields are the ones a client acts
on, and `headers` is true so `HPUB`/`HMSG` are offered as a real server does. -/
private def commandGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-WS-COMMAND\""
    , "\"server_name\":\"command-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def commandLoopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- One `MSG` frame carrying `payload` on `subject` against `sid`. -/
private def msgFrame (subject sid : String) (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString payload.size ++ "\r\n").toUTF8
    ++ payload ++ "\r\n".toUTF8

/-- The `(subject, reply, length field)` a `PUB` line names, when it is one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- What the peer does with one publication, in its mode.  `true` means the
session may continue; `false` means the peer could not write. -/
private def answer (state : PeerState) (session : LeanWs.Session) (subject : String)
    (reply : Option String) (payload : ByteArray) : Async Bool := do
  match state.mode with
  | .echo =>
    let subscriptions ← state.subscriptions.get
    let targets :=
      (subscriptions.filter (fun entry => entry.1 == subject)).map (fun entry => entry.2)
    let mut sent := true
    for sid in targets do
      match ← session.send (.binary (msgFrame subject sid payload)) with
      | .ok () => pure ()
      | .error _ => sent := false
    return sent
  | .respond answerPayload =>
    let subscriptions ← state.subscriptions.get
    match reply with
    | none => return true
    | some target =>
      match subscriptions.find? (fun entry => entry.1 == target) with
      | none => return true
      | some entry =>
        match ← session.send (.binary (msgFrame target entry.2 answerPayload)) with
        | .ok () => return true
        | .error _ => return false
  | .silent => return true

/-- Read as many complete client commands from `buf` as it holds, answering each
in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a body that is not
UTF-8 or that contains `\r\n` is read as the bytes it is.  Until the declared
body has arrived, the whole buffer is kept and re-read with the next message
rather than dropped.  A `PING` is answered after the commands before it have
been carried out, which is what makes a flush the client's proof that those
commands reached the peer. -/
private partial def drive (state : PeerState) (session : LeanWs.Session)
    (buf : ByteArray) : Async (ByteArray × Bool) := do
  match Nats.Wire.lineEnd? buf with
  | none => return (buf, false)
  | some eol =>
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => return (buf, true)
    | .ok line =>
      let rest := buf.extract (eol + 2) buf.size
      let fields := line.splitOn " "
      if line.startsWith "CONNECT " then
        state.connectLine.set (some line)
        drive state session rest
      else if line == "PING" then
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () => drive state session rest
        | .error _ => return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] => do
          state.subscriptions.modify (· ++ [(subject, sid)])
          drive state session rest
        | ["SUB", subject, _queueGroup, sid] => do
          state.subscriptions.modify (· ++ [(subject, sid)])
          drive state session rest
        | ["UNSUB", sid] => do
          state.unsubs.modify (fun sids => sids ++ [sid])
          state.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.2 != sid))
          drive state session rest
        | ["UNSUB", sid, _maxMessages] => do
          state.unsubs.modify (fun sids => sids ++ [sid])
          state.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.2 != sid))
          drive state session rest
        | _ =>
          match pubFields fields with
          | none => return (buf, true)
          | some (subject, reply, sizeField) =>
            match Nats.Wire.parseNat sizeField with
            | .error _ => return (buf, true)
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => return (buf, true)
              | .ok none => return (buf, false)
              | .ok (some (payload, after)) => do
                match reply with
                | some target => do
                  state.requestReply.set (some target)
                  state.requestSubject.set (some subject)
                | none => pure ()
                let ok ← answer state session subject reply payload
                if ok then drive state session after else return (after, true)

/-- Read the client's binary messages until the session ends, keeping what a
message boundary split off a command for the next one. -/
private partial def loop (state : PeerState) (session : LeanWs.Session)
    (buf : ByteArray) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) => do
    let (rest, stop) ← drive state session (buf ++ bytes)
    if stop then pure () else loop state session rest

/-- Speak the peer's side: the greeting, then the client's commands. -/
private def converse (state : PeerState) (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary commandGreeting.toUTF8) with
  | .ok () => loop state session ByteArray.empty
  | .error _ => pure ()

/-- The loopback port the peer listens on. -/
def CommandPeer.port (peer : CommandPeer) : UInt16 := peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
def CommandPeer.host (_ : CommandPeer) : String := "127.0.0.1"

/-- Start the peer in `mode`: bind loopback, accept the upgrade, and hold the
dialogue until the client ends. -/
def CommandPeer.start (mode : Mode) : IO CommandPeer := do
  let connectLine ← IO.mkRef (none : Option String)
  let unsubs ← IO.mkRef ([] : List String)
  let requestReply ← IO.mkRef (none : Option String)
  let requestSubject ← IO.mkRef (none : Option String)
  let subscriptions ← IO.mkRef ([] : List (String × String))
  let state : PeerState :=
    { mode, connectLine, unsubs, requestReply, requestSubject, subscriptions }
  let onUpgrade (request : Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  let server ← Async.block <|
    LeanWs.Server.serve commandLoopback { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => converse state session)
  return { server, state }

/-- Stop the listener and every session it holds. -/
def CommandPeer.shutdown (peer : CommandPeer) : IO Unit :=
  Async.block peer.server.shutdown

end Nats.Transport.WS.Test.Contract
