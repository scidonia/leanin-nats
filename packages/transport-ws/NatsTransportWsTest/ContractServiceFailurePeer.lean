/-
  A deterministic WebSocket/NATS peer that routes a caller's request to the
  service and its answer back to the caller.

  The peer is a WebSocket listener on `127.0.0.1` and a port the OS chooses.
  It completes the RFC 6455 upgrade through `leanws`'s server side, writes one
  binary `INFO` greeting to each connection, and reads that connection's binary
  NATS commands.  `SUB`/`UNSUB` maintain a subscription table that names the
  connection that made each subscription, `PING` is answered with `PONG` after
  the commands before it have been carried out, and a `PUB` is taken by the body
  length its command declares, so a payload that is not UTF-8 or that contains
  `\r\n` is read as the bytes it is.

  Unlike a recorder, it routes: a publication is delivered as a `MSG` to every
  live subscription on its subject, on the connection that made that
  subscription, carrying the publication's reply field when it had one.  A
  caller's request therefore reaches the responder's subscription with the
  caller's own reply subject, and the responder's answer is delivered back to
  the subscription the caller made on that reply subject.  The peer records
  every command line, the reply field and payload of each request it parsed, and
  the subject, reply field, and payload of every publication it parsed, so a
  check binds what actually crossed the wire rather than what a client reported.
  Nothing outside loopback is reached: no broker process and no other host.
-/
import LeanWs
import Nats.Wire
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async
open Std.Http

/-- One live subscription: the subject, the sid it was made with, the
connection that made it, and the session a publication on that subject is
delivered to. -/
structure Subscription where
  /-- The exact subject subscribed to. -/
  subject : String
  /-- The sid the connection used. -/
  sid : String
  /-- The peer's own counter for the connection that made the subscription, so
  a withdrawal removes only that connection's sid. -/
  sessionId : Nat
  /-- The session a publication is delivered to. -/
  session : LeanWs.Session

/-- What the peer observes and records. -/
structure PeerState where
  /-- Every complete NATS command line the peer read, in order. -/
  lines : IO.Ref (List String)
  /-- The live subscriptions, in the order they were made. -/
  subscriptions : IO.Ref (List Subscription)
  /-- The `(subject, reply field, payload)` of each request `PUB` the peer
  parsed, in the order it read them. -/
  requests : IO.Ref (List (String × String × ByteArray))
  /-- The `(subject, reply field, payload)` of every `PUB` the peer parsed, in
  the order it read them. -/
  publications : IO.Ref (List (String × Option String × ByteArray))

/-- A running routing service peer. -/
structure ServiceFailurePeer where
  private mk ::
  /-- The listener, which also names the port the OS chose. -/
  server : LeanWs.Server
  /-- What the peer observed and recorded. -/
  state : PeerState

/-- Every command line the peer read, in order. -/
def ServiceFailurePeer.lines (peer : ServiceFailurePeer) : IO.Ref (List String) :=
  peer.state.lines

/-- The live subscriptions the peer tracks, in the order they were made. -/
def ServiceFailurePeer.subscriptions (peer : ServiceFailurePeer) :
    IO.Ref (List Subscription) :=
  peer.state.subscriptions

/-- The requests the peer parsed: subject, reply field, and payload. -/
def ServiceFailurePeer.requests (peer : ServiceFailurePeer) :
    IO.Ref (List (String × String × ByteArray)) :=
  peer.state.requests

/-- Every publication the peer parsed: subject, reply field, and payload. -/
def ServiceFailurePeer.publications (peer : ServiceFailurePeer) :
    IO.Ref (List (String × Option String × ByteArray)) :=
  peer.state.publications

/-- The loopback port the peer listens on. -/
def ServiceFailurePeer.port (peer : ServiceFailurePeer) : UInt16 :=
  peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
def ServiceFailurePeer.host (_ : ServiceFailurePeer) : String := "127.0.0.1"

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends,
carried as one binary WebSocket message.  The fields are the ones a client acts
on, and `headers` is true so `HPUB`/`HMSG` are offered as a real server does. -/
private def serviceGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-WS-SERVICE-FAILURE\""
    , "\"server_name\":\"service-failure-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def serviceLoopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- One inbound frame: `MSG` on a subject, against a sid, carrying the reply
field when there is one and the declared body length. -/
private def msgFrame (subject sid : String) (reply : Option String)
    (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid
    ++ (match reply with
        | some reply => " " ++ reply
        | none => "")
    ++ " " ++ toString payload.size ++ "\r\n").toUTF8
    ++ payload ++ "\r\n".toUTF8

/-- The `(subject, reply, length field)` a `PUB` line names, when it is one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- Deliver a publication to every live subscription on its subject, on the
connection that made that subscription.

This is the routing a real server performs: the subscriber receives the
publication's subject, the sid it subscribed with, the publisher's reply field
when there was one, and the payload.  A caller's request reaches the responder
this way carrying the caller's own reply subject, and the responder's answer
reaches the caller's reply subscription the same way. -/
private def deliver (state : PeerState) (subject : String) (reply : Option String)
    (payload : ByteArray) : Async Bool := do
  let entries ← state.subscriptions.get
  let targets := entries.filter (fun entry => entry.subject == subject)
  let mut delivered := true
  for entry in targets do
    match ← entry.session.send (.binary (msgFrame entry.subject entry.sid reply payload)) with
    | .ok () => pure ()
    | .error _ => delivered := false
  return delivered

/-- Read as many complete client commands from `buf` as it holds, answering
each in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a payload that is
not UTF-8 or that contains `\r\n` is read as the bytes it is.  Until the
declared body has arrived, the whole buffer is kept and re-read with the next
message rather than dropped. -/
private partial def drive (state : PeerState) (sessionId : Nat)
    (session : LeanWs.Session) (buf : ByteArray) : Async (ByteArray × Bool) := do
  match Nats.Wire.lineEnd? buf with
  | none => return (buf, false)
  | some eol =>
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => return (buf, true)
    | .ok line =>
      let rest := buf.extract (eol + 2) buf.size
      let fields := line.splitOn " "
      if line.startsWith "CONNECT " then
        state.lines.modify (· ++ [line])
        drive state sessionId session rest
      else if line == "PING" then
        state.lines.modify (· ++ [line])
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () => drive state sessionId session rest
        | .error _ => return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] => do
          state.lines.modify (· ++ [line])
          let subscription : Subscription := { subject, sid, sessionId, session }
          state.subscriptions.modify (· ++ [subscription])
          drive state sessionId session rest
        | ["SUB", subject, _queueGroup, sid] => do
          state.lines.modify (· ++ [line])
          let subscription : Subscription := { subject, sid, sessionId, session }
          state.subscriptions.modify (· ++ [subscription])
          drive state sessionId session rest
        | ["UNSUB", sid] => do
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.sid == sid && entry.sessionId == sessionId)))
          drive state sessionId session rest
        | ["UNSUB", sid, _maxMessages] => do
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.sid == sid && entry.sessionId == sessionId)))
          drive state sessionId session rest
        | _ =>
          match pubFields fields with
          | none =>
            -- A command the responder's route does not use; record it and go on.
            if !line.isEmpty then
              state.lines.modify (· ++ [line])
            drive state sessionId session rest
          | some (subject, reply, sizeField) =>
            state.lines.modify (· ++ [line])
            match Nats.Wire.parseNat sizeField with
            | .error _ => return (rest, true)
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => return (rest, true)
              | .ok none => return (buf, false)
              | .ok (some (payload, after)) => do
                state.publications.modify (· ++ [(subject, reply, payload)])
                match reply with
                | some reply =>
                  state.requests.modify (· ++ [(subject, reply, payload)])
                | none => pure ()
                if ← deliver state subject reply payload then
                  drive state sessionId session after
                else
                  return (after, true)

/-- Read the connection's binary messages until the session ends, keeping what
a message boundary split off a command for the next one. -/
private partial def loop (state : PeerState) (sessionId : Nat)
    (session : LeanWs.Session) (buf : ByteArray) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) => do
    let (rest, stop) ← drive state sessionId session (buf ++ bytes)
    if stop then pure () else loop state sessionId session rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def converse (state : PeerState) (nextId : IO.Ref Nat)
    (session : LeanWs.Session) : Async Unit := do
  let sessionId ← nextId.modifyGet fun next => (next, next + 1)
  match ← session.send (.binary serviceGreeting.toUTF8) with
  | .ok () => loop state sessionId session ByteArray.empty
  | .error _ => pure ()

/-- Start the peer: bind loopback, accept the upgrade, and hold each connection
until it ends. -/
def ServiceFailurePeer.start : IO ServiceFailurePeer := do
  let lines ← IO.mkRef ([] : List String)
  let subscriptions ← IO.mkRef ([] : List Subscription)
  let requests ← IO.mkRef ([] : List (String × String × ByteArray))
  let publications ← IO.mkRef ([] : List (String × Option String × ByteArray))
  let nextId ← IO.mkRef 0
  let state : PeerState :=
    { lines, subscriptions, requests, publications }
  let onUpgrade (request : Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  let server ← Async.block <|
    LeanWs.Server.serve serviceLoopback { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => converse state nextId session)
  return { server, state }

/-- Stop the listener and every session it holds. -/
def ServiceFailurePeer.shutdown (peer : ServiceFailurePeer) : IO Unit :=
  Async.block peer.server.shutdown

end Nats.Transport.WS.Test.Contract
