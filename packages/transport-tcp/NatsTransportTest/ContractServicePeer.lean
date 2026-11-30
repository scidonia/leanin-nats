/-
  A deterministic TCP/NATS peer for the service contracts.

  The peer is a TCP listener on `127.0.0.1` and a port the OS chooses.  It
  speaks the server side of the NATS protocol: it writes one `INFO` greeting to
  every connection, reads that connection's commands, and answers them in the
  order it read them.  `SUB`/`UNSUB` maintain the live subscription table,
  `PING` is answered with `PONG` after the commands before it have been carried
  out, and a `PUB` is taken by the body length its command declares, so a
  payload that is not UTF-8 or that contains `\r\n` is read as the bytes it is.
  An `HPUB` is taken by its declared total body length and split at its declared
  header length, so a response's raw header bytes and payload are recorded as
  separate parsed fields; when it is configured with a request, the peer sends
  one `HMSG` on the service's subscription carrying that request's reply and
  header block.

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

/-- The request the peer sends once it reads the service's subscription. -/
structure ServiceRequest where
  /-- The exact subject the service subscribes to. -/
  subject : String
  /-- The reply subject the request carries. -/
  reply : String
  /-- The raw header bytes the request carries. -/
  header : ByteArray
  /-- The request's payload. -/
  payload : ByteArray

/-- One request the peer sent, recorded as the fields it wrote. -/
structure SentRequest where
  /-- The subject the request was written on. -/
  subject : String
  /-- The reply subject the request carried. -/
  reply : String
  /-- The raw header bytes the request carried. -/
  header : ByteArray
  /-- The request's payload. -/
  payload : ByteArray

/-- One response `HPUB` the peer parsed: its subject, reply field, raw header
bytes, and payload. -/
structure HeaderPublication where
  /-- The subject the response was published on. -/
  subject : String
  /-- The reply field the response carried, when it had one. -/
  reply : Option String
  /-- The raw header bytes the response carried. -/
  header : ByteArray
  /-- The response's payload. -/
  payload : ByteArray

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
  /-- Every response `HPUB` the peer parsed, with its raw header bytes. -/
  headerPublications : IO.Ref (List HeaderPublication)
  /-- The request the peer sent once it read the service's subscription. -/
  requestSent : IO.Ref (Option SentRequest)
  /-- Resolves when the peer has parsed a response publication, `PUB` or
  `HPUB`, so a driver waits on a parse signal rather than on a clock. -/
  responded : IO.Promise Unit
  /-- One promise per accepted connection, resolved when its read loop ends. -/
  connectionEnds : IO.Ref (List (IO.Promise Unit))
  /-- The connections the peer accepted, so routing and shutdown reach them. -/
  sessions : IO.Ref (List Session)

/-- A running service peer. -/
structure ServicePeer where
  private mk ::
  /-- The loopback port the OS chose for the listener. -/
  port : UInt16
  /-- Set when the peer stops accepting connections. -/
  stop : IO.Ref Bool
  /-- The accept loop's task, awaited at teardown so the listener has stopped. -/
  accepting : Task (Except IO.Error Unit)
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

/-- Every response `HPUB` the peer parsed, with its raw header bytes. -/
def ServicePeer.headerPublications (peer : ServicePeer) :
    IO.Ref (List HeaderPublication) :=
  peer.state.headerPublications

/-- The request the peer sent once it read the service's subscription. -/
def ServicePeer.requestSent (peer : ServicePeer) : IO.Ref (Option SentRequest) :=
  peer.state.requestSent

/-- Resolves when the peer has parsed a response publication. -/
def ServicePeer.responded (peer : ServicePeer) : IO.Promise Unit :=
  peer.state.responded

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

/-- One inbound request frame: `HMSG` on a subject, against a sid, carrying the
reply subject, the declared header and total body lengths, and then the header
block followed by the payload. -/
private def hmsgFrame (subject sid reply : String) (header payload : ByteArray) :
    ByteArray :=
  ("HMSG " ++ subject ++ " " ++ sid ++ " " ++ reply ++ " "
    ++ toString header.size ++ " " ++ toString (header.size + payload.size)
    ++ "\r\n").toUTF8
    ++ header ++ payload ++ "\r\n".toUTF8

/-- The `(subject, reply, length field)` a `PUB` line names, when it is one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- The `(subject, reply, header length field, total length field)` an `HPUB`
line names, when it is one. -/
private def hpubFields (fields : List String) :
    Option (String × Option String × String × String) :=
  match fields with
  | ["HPUB", subject, headerField, totalField] =>
    some (subject, none, headerField, totalField)
  | ["HPUB", subject, reply, headerField, totalField] =>
    some (subject, some reply, headerField, totalField)
  | _ => none

/-- Write one whole frame to a connection.  A write that fails ends that
dialogue: the connection is gone and no later command can be answered. -/
private def sendFrame (session : Session) (bytes : ByteArray) : Async Bool := do
  try
    Async.TCP.Socket.Client.send session.socket bytes
    return true
  catch _ => return false

/-- Record a `SUB` and, when the peer is configured to request that subject,
send one `HMSG` request against its sid. -/
private def onSubscribe (state : PeerState) (config : Option ServiceRequest)
    (session : Session) (subject sid : String) : Async Bool := do
  state.subscriptions.modify (· ++ [(subject, sid, session.id)])
  match config with
  | some request =>
    if request.subject == subject then do
      state.requestSent.set (some
        { subject, reply := request.reply, header := request.header
          payload := request.payload })
      if ← sendFrame session
          (hmsgFrame subject sid request.reply request.header request.payload) then
        return true
      else
        return false
    else
      return true
  | none => return true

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

A `PUB` or `HPUB` body is taken by the length its command declares, so a
payload that is not UTF-8 or that contains `\r\n` is read as the bytes it is.
An `HPUB` body is split at its declared header length, so the response's raw
header bytes and payload are recorded as separate parsed fields.  Until the
declared body has arrived, the whole buffer is kept and re-read with the next
message rather than dropped. -/
private partial def drive (state : PeerState) (config : Option ServiceRequest)
    (session : Session) (buf : ByteArray) : Async (ByteArray × Bool) := do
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
        drive state config session rest
      else if line == "PING" then
        state.lines.modify (· ++ [line])
        if ← sendFrame session "PONG\r\n".toUTF8 then
          drive state config session rest
        else
          return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] =>
          state.lines.modify (· ++ [line])
          if ← onSubscribe state config session subject sid then
            drive state config session rest
          else
            return (rest, true)
        | ["SUB", subject, _queueGroup, sid] =>
          state.lines.modify (· ++ [line])
          if ← onSubscribe state config session subject sid then
            drive state config session rest
          else
            return (rest, true)
        | ["UNSUB", sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.2.1 == sid && entry.2.2 == session.id)))
          drive state config session rest
        | ["UNSUB", sid, _maxMessages] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.2.1 == sid && entry.2.2 == session.id)))
          drive state config session rest
        | _ =>
          match hpubFields fields with
          | some (subject, reply, headerField, totalField) =>
            state.lines.modify (· ++ [line])
            match Nats.Wire.parseNat headerField, Nats.Wire.parseNat totalField with
            | .ok headerSize, .ok totalSize =>
              if totalSize < headerSize then
                return (rest, true)
              else
                match Nats.Wire.takeBody rest totalSize with
                | .error _ => return (rest, true)
                | .ok none => return (buf, false)
                | .ok (some (body, after)) => do
                  let header := body.extract 0 headerSize
                  let payload := body.extract headerSize body.size
                  state.headerPublications.modify (fun entries =>
                    entries ++ [{ subject := subject, reply := reply
                                  header := header, payload := payload }])
                  IO.Promise.resolve () state.responded
                  drive state config session after
            | _, _ => return (rest, true)
          | none =>
            match pubFields fields with
            | none =>
              -- A command the responder's route does not use; record it and go on.
              if !line.isEmpty then
                state.lines.modify (· ++ [line])
              drive state config session rest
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
                  IO.Promise.resolve () state.responded
                  if ← deliver state subject reply payload then
                    drive state config session after
                  else
                    return (after, true)

/-- Read the connection's bytes until it ends, keeping what a read boundary
split off a command for the next one. -/
private partial def loop (state : PeerState) (config : Option ServiceRequest)
    (session : Session) (buf : ByteArray) : Async Unit := do
  match ← Async.TCP.Socket.Client.recv? session.socket 65536 with
  | none => pure ()
  | some bytes => do
    let (rest, stop) ← drive state config session (buf ++ bytes)
    if stop then pure () else loop state config session rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def converse (state : PeerState) (config : Option ServiceRequest)
    (session : Session) : Async Unit := do
  if ← sendFrame session serviceGreeting.toUTF8 then
    loop state config session ByteArray.empty

/-- Accept connections until `stop` is set.  Each accepted connection runs its
own dialogue in its own task, so routing a publication to another connection
never waits on that connection's read. -/
private partial def acceptLoop (server : Async.TCP.Socket.Server) (config : Option ServiceRequest)
    (state : PeerState) (stop : IO.Ref Bool) (nextId : IO.Ref Nat) : IO Unit := do
  if ← stop.get then
    return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none =>
    sleepMillis 1
    acceptLoop server config state stop nextId
  | some socket => do
    let id ← nextId.modifyGet fun next => (next, next + 1)
    let session : Session := { id, socket }
    state.sessions.modify (· ++ [session])
    let ended ← IO.Promise.new
    state.connectionEnds.modify (· ++ [ended])
    let _ ← IO.asTask do
      try
        Async.block (converse state config session)
      finally
        IO.Promise.resolve () ended
    acceptLoop server config state stop nextId

/-- Start the peer: bind loopback, listen, and accept until shutdown.

When `config` is present, the peer sends one `HMSG` request on the first `SUB`
for the configured subject and records it; otherwise it only records what the
client sends, which is what the caller-driven service checks use. -/
def ServicePeer.start (config : Option ServiceRequest := none) : IO ServicePeer := do
  let lines ← IO.mkRef ([] : List String)
  let subscriptions ← IO.mkRef ([] : List (String × String × Nat))
  let requests ← IO.mkRef ([] : List (String × String × ByteArray))
  let publications ← IO.mkRef ([] : List (String × Option String × ByteArray))
  let headerPublications ← IO.mkRef ([] : List HeaderPublication)
  let requestSent ← IO.mkRef (none : Option SentRequest)
  let responded ← IO.Promise.new
  let connectionEnds ← IO.mkRef ([] : List (IO.Promise Unit))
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
    { lines, subscriptions, requests, publications, headerPublications,
      requestSent, responded, connectionEnds, sessions }
  let accepting ← IO.asTask (acceptLoop server config state stop nextId)
  return { port, stop, accepting, state }

/-- Stop accepting and wait for the listener and every accepted connection to end.

The teardown is driven by events the peer already produces: the accept loop's
task ends once it observes the stop flag, and each accepted connection's task
resolves a promise when its read loop ends.  This waits on both, reading no
clock, polling no readiness, and setting no deadline of its own; the scenario
driver closes its clients before teardown, and the scenario command's shell
timeout is the only guard on a connection that never ends — the same guard the
check has for its wait on the peer's parse signal. -/
def ServicePeer.shutdown (peer : ServicePeer) : IO Unit := do
  peer.stop.set true
  let endings ← peer.state.connectionEnds.get
  for ended in endings do
    let _ ← IO.wait (IO.Promise.result? ended)
  match ← IO.wait peer.accepting with
  | .ok () => pure ()
  | .error _ => pure ()

end Nats.Transport.TCP.Test.Contract
