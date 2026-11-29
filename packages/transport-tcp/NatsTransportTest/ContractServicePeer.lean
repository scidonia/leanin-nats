/-
  A deterministic TCP/NATS peer for the service contracts.

  The peer is a TCP listener on `127.0.0.1` and a port the OS chooses.  It
  speaks the server side of the NATS protocol: it writes one `INFO` greeting to
  every connection, reads that connection's commands, and answers them in the
  order it read them.  `SUB`/`UNSUB` maintain the live subscription table,
  `PING` is answered with `PONG` after the commands before it have been carried
  out, and a `PUB` is taken by the body length its command declares, so a
  payload that is not UTF-8 or that contains `\r\n` is read as the bytes it is.

  Unlike a recorder, it routes: a publication is delivered as a `MSG` to every
  live subscription on its subject, on the connection that made that
  subscription, carrying the publication's reply field when it had one.  A
  caller's request therefore reaches the responder's subscription with the
  caller's own reply subject, and the responder's answer is delivered back to
  the subscription the caller made on that reply subject.  The peer records
  every command line, the reply field and payload of each request it parsed,
  and the subject, reply field, and payload of every publication it parsed, so a
  check binds what actually crossed the wire rather than what a client reported.
  Nothing outside loopback is reached: no broker process and no other host.
-/
import Nats.Wire
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer

namespace Nats.Transport.TCP.Test.Contract

open Std
open Std.Async

/-- One accepted connection.  Its id names the subscriptions it made, so a
withdrawal removes only its own sid even when two connections use the same
textual sid. -/
structure Session where
  private mk ::
  /-- The peer's own counter for this connection. -/
  id : Nat
  /-- The connected socket, written to when a publication is routed here. -/
  socket : Async.TCP.Socket.Client

/-- What the peer observes and records. -/
structure PeerState where
  /-- Every complete NATS command line the peer read, in order. -/
  lines : IO.Ref (List String)
  /-- The live `(subject, sid, connection)` triples, in the order they were
  subscribed. -/
  subscriptions : IO.Ref (List (String × String × Nat))
  /-- The `(subject, reply field, payload)` of each request `PUB` the peer
  parsed, in the order it read them. -/
  requests : IO.Ref (List (String × String × ByteArray))
  /-- The `(subject, reply field, payload)` of every `PUB` the peer parsed, in
  the order it read them. -/
  publications : IO.Ref (List (String × Option String × ByteArray))
  /-- The connections the peer accepted, so routing and shutdown reach them. -/
  sessions : IO.Ref (List Session)

/-- A running service peer. -/
structure ServicePeer where
  private mk ::
  /-- The loopback port the OS chose for the listener. -/
  port : UInt16
  /-- Set when the peer stops accepting connections. -/
  stop : IO.Ref Bool
  /-- What the peer observed and recorded. -/
  state : PeerState

/-- Every command line the peer read, in order. -/
def ServicePeer.lines (peer : ServicePeer) : IO.Ref (List String) :=
  peer.state.lines

/-- The live subscriptions the peer tracks, in the order they were made. -/
def ServicePeer.subscriptions (peer : ServicePeer) : IO.Ref (List (String × String × Nat)) :=
  peer.state.subscriptions

/-- The requests the peer parsed: subject, reply field, and payload. -/
def ServicePeer.requests (peer : ServicePeer) : IO.Ref (List (String × String × ByteArray)) :=
  peer.state.requests

/-- Every publication the peer parsed: subject, reply field, and payload. -/
def ServicePeer.publications (peer : ServicePeer) :
    IO.Ref (List (String × Option String × ByteArray)) :=
  peer.state.publications

/-- The host the peer listens on: loopback only. -/
def ServicePeer.host (_ : ServicePeer) : String := "127.0.0.1"

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends.
The fields are the ones a client acts on, and `headers` is true so
`HPUB`/`HMSG` are offered as a real server does. -/
private def serviceGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-TCP-SERVICE\""
    , "\"server_name\":\"service-peer\""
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

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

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

/-- Write one whole frame to a connection.  A write that fails ends that
dialogue: the connection is gone and no later command can be answered. -/
private def sendFrame (session : Session) (bytes : ByteArray) : Async Bool := do
  try
    Async.TCP.Socket.Client.send session.socket bytes
    return true
  catch _ => return false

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
  let sessions ← state.sessions.get
  let targets := entries.filter (fun entry => entry.1 == subject)
  let mut delivered := true
  for entry in targets do
    match sessions.find? (fun session => session.id == entry.2.2) with
    | none => pure ()
    | some target =>
      if !(← sendFrame target (msgFrame entry.1 entry.2.1 reply payload)) then
        delivered := false
  return delivered

/-- Read as many complete client commands from `buf` as it holds, answering
each in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a payload that is
not UTF-8 or that contains `\r\n` is read as the bytes it is.  Until the
declared body has arrived, the whole buffer is kept and re-read with the next
message rather than dropped. -/
private partial def drive (state : PeerState) (session : Session) (buf : ByteArray) :
    Async (ByteArray × Bool) := do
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
        drive state session rest
      else if line == "PING" then
        state.lines.modify (· ++ [line])
        if ← sendFrame session "PONG\r\n".toUTF8 then
          drive state session rest
        else
          return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify (· ++ [(subject, sid, session.id)])
          drive state session rest
        | ["SUB", subject, _queueGroup, sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify (· ++ [(subject, sid, session.id)])
          drive state session rest
        | ["UNSUB", sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.2.1 == sid && entry.2.2 == session.id)))
          drive state session rest
        | ["UNSUB", sid, _maxMessages] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.2.1 == sid && entry.2.2 == session.id)))
          drive state session rest
        | _ =>
          match pubFields fields with
          | none =>
            -- A command the responder's route does not use; record it and go on.
            if !line.isEmpty then
              state.lines.modify (· ++ [line])
            drive state session rest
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
                  drive state session after
                else
                  return (after, true)

/-- Read the connection's bytes until it ends, keeping what a read boundary
split off a command for the next one. -/
private partial def loop (state : PeerState) (session : Session) (buf : ByteArray) :
    Async Unit := do
  match ← Async.TCP.Socket.Client.recv? session.socket 65536 with
  | none => pure ()
  | some bytes => do
    let (rest, stop) ← drive state session (buf ++ bytes)
    if stop then pure () else loop state session rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def converse (state : PeerState) (session : Session) : Async Unit := do
  if ← sendFrame session serviceGreeting.toUTF8 then
    loop state session ByteArray.empty

/-- Accept connections until `stop` is set.  Each accepted connection runs its
own dialogue in its own task, so routing a publication to another connection
never waits on that connection's read. -/
private partial def acceptLoop (server : Async.TCP.Socket.Server) (state : PeerState)
    (stop : IO.Ref Bool) (nextId : IO.Ref Nat) : IO Unit := do
  if ← stop.get then
    return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none =>
    sleepMillis 1
    acceptLoop server state stop nextId
  | some socket => do
    let id ← nextId.modifyGet fun next => (next, next + 1)
    let session : Session := { id, socket }
    state.sessions.modify (· ++ [session])
    let _ ← IO.asTask (Async.block (converse state session))
    acceptLoop server state stop nextId

/-- Start the peer: bind loopback, listen, and accept until shutdown. -/
def ServicePeer.start : IO ServicePeer := do
  let lines ← IO.mkRef ([] : List String)
  let subscriptions ← IO.mkRef ([] : List (String × String × Nat))
  let requests ← IO.mkRef ([] : List (String × String × ByteArray))
  let publications ← IO.mkRef ([] : List (String × Option String × ByteArray))
  let sessions ← IO.mkRef ([] : List Session)
  let stop ← IO.mkRef false
  let nextId ← IO.mkRef 0
  let server ← Async.TCP.Socket.Server.mk
  server.bind serviceLoopback
  server.listen 64
  let address ← server.getSockName
  let port := match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let state : PeerState :=
    { lines, subscriptions, requests, publications, sessions }
  let _ ← IO.asTask (acceptLoop server state stop nextId)
  return { port, stop, state }

/-- Poll `ready` until it holds or `deadlineMs` passes. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadlineMs then
    return false
  else do
    sleepMillis 1
    pollUntil deadlineMs ready

/-- Stop accepting and ask every accepted connection to shut down.

Each shutdown is attempted in its own task and awaited for a bounded moment: a
connection whose read loop is parked on a socket this thread cannot reach would
otherwise hold the run open, and the run's status must report the check, not a
teardown that never returned.  A task that outlives the wait is left to the
process's own end; the driver has already closed its clients by then. -/
def ServicePeer.shutdown (peer : ServicePeer) : IO Unit := do
  peer.stop.set true
  let sessions ← peer.state.sessions.get
  for session in sessions do
    let stopping ← IO.asTask (Async.block (Async.TCP.Socket.Client.shutdown session.socket))
    let deadline := (← IO.monoMsNow) + 200
    let _ ← pollUntil deadline (do return (← IO.hasFinished stopping))
    match ← IO.hasFinished stopping with
    | true =>
      match ← IO.wait stopping with
      | .ok () => pure ()
      | .error _ => pure ()
    | false => pure ()

end Nats.Transport.TCP.Test.Contract
