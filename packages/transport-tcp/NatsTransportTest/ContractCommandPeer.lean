/-
  A deterministic TCP/NATS peer for the command contracts.

  The peer is a TCP listener on `127.0.0.1` and a port the OS chooses.  It
  writes one `INFO` greeting to every connection, reads that connection's
  commands, and answers them in the order it read them: `SUB`/`UNSUB` maintain
  the live subscription table, `PING` is answered with `PONG` after the commands
  before it have been carried out, and a `PUB` or `HPUB` is taken by the body
  length its command declares, so a header block or payload that is not UTF-8,
  or that contains `\r\n`, is read as the bytes it is.

  What the peer does with a publication is its mode.  `record` accepts it and
  sends nothing.  `answerHeaders` answers a publication that carried a reply
  subject with one `HMSG` on the live subscription for that subject, carrying
  the configured header block and payload and the sid that subscription was
  made with.  Either way it records every command line, the live subscriptions
  with the position their `SUB` had, every publication with its command family,
  subject, reply field, declared sizes, raw header bytes and payload, and the
  answers it wrote, so a check binds what actually crossed the socket rather
  than what a client reported.  Nothing outside loopback is reached: no broker
  process and no other host.
-/
import Nats.Wire
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer

namespace Nats.Transport.TCP.Test.Contract

open Std
open Std.Async

/-- One accepted connection. -/
structure Session where
  private mk ::
  /-- The peer's own counter for this connection. -/
  id : Nat
  /-- The connected socket, written to when the peer answers here. -/
  socket : Async.TCP.Socket.Client

/-- The command family a publication used, as the peer read it.  `pub` carries
no header block; `hpub` carries one, whose declared byte count the peer read
from that same command line. -/
inductive PublishedKind where
  /-- `PUB`: subject, optional reply, payload. -/
  | pub
  /-- `HPUB`: subject, optional reply, header block and payload. -/
  | hpub
  deriving Repr, BEq, Inhabited

/-- One publication the peer parsed, as the command line and body gave it.

`commandIndex` is the position of that command in the connection's dialogue, so
a check can order a `SUB` before the publication that used it. -/
structure Published where
  /-- The command family the peer read. -/
  kind : PublishedKind
  /-- The subject field. -/
  subject : String
  /-- The reply field, when the command carried one. -/
  reply : Option String
  /-- The raw header bytes, for an `HPUB`. -/
  header : Option ByteArray
  /-- The header byte count the command line declared, for an `HPUB`. -/
  declaredHeaderSize : Option Nat
  /-- The body byte count the command line declared: header bytes plus payload
  for an `HPUB`, the payload alone for a `PUB`. -/
  declaredTotal : Nat
  /-- The payload bytes. -/
  payload : ByteArray
  /-- The command's position in the dialogue. -/
  commandIndex : Nat
  deriving Repr, Inhabited

/-- One `HMSG` the peer wrote in answer to a publication's reply field. -/
structure Answer where
  /-- The subject the peer delivered the answer on. -/
  subject : String
  /-- The sid that subscription was made with. -/
  sid : String
  /-- The raw header bytes the answer carried. -/
  header : ByteArray
  /-- The payload bytes the answer carried. -/
  payload : ByteArray
  deriving Repr, Inhabited

/-- What the peer does with a publication it reads. -/
inductive Mode where
  /-- Accept the publication and send nothing. -/
  | record
  /-- Answer a publication that carried a reply subject with one `HMSG` on the
  live subscription for that subject, carrying this header block and payload. -/
  | answerHeaders (header : ByteArray) (payload : ByteArray)

/-- What the peer observes and records. -/
structure PeerState where
  /-- The mode the peer answers publications in. -/
  mode : Mode
  /-- Every complete NATS command line the peer read, in order. -/
  lines : IO.Ref (List String)
  /-- The live `(subject, sid, connection)` triples, in subscription order. -/
  subscriptions : IO.Ref (List (String × String × Nat))
  /-- The live `(subject, sid, position)` triples, in subscription order. -/
  subSteps : IO.Ref (List (String × String × Nat))
  /-- Every publication the peer parsed, in order. -/
  publications : IO.Ref (List Published)
  /-- The promise the next parsed publication resolves, when a check is waiting. -/
  watched : IO.Ref (Option (IO.Promise Published))
  /-- Every answer the peer wrote, in order. -/
  answers : IO.Ref (List Answer)
  /-- The next command position. -/
  nextIndex : IO.Ref Nat
  /-- The connections the peer accepted. -/
  sessions : IO.Ref (List Session)

/-- A running command peer. -/
structure CommandPeer where
  private mk ::
  /-- The loopback port the OS chose for the listener. -/
  port : UInt16
  /-- Set when the peer stops accepting connections. -/
  stop : IO.Ref Bool
  /-- The accept loop, awaited when the peer stops. -/
  accepting : Task (Except IO.Error Unit)
  /-- What the peer observed and recorded. -/
  state : PeerState

/-- Ask the peer to resolve the next parsed publication into this promise.

A check registers the watch before its public call, then waits on the promise,
so its observation is the peer's parse itself: no second public call and no
clock. -/
def CommandPeer.expectPublication (peer : CommandPeer) : IO (IO.Promise Published) := do
  let promise ← IO.Promise.new
  peer.state.watched.set (some promise)
  pure promise

/-- Every command line the peer read, in order. -/
def CommandPeer.lines (peer : CommandPeer) : IO.Ref (List String) :=
  peer.state.lines

/-- The live subscriptions the peer tracks, with the connection that made each. -/
def CommandPeer.subscriptions (peer : CommandPeer) : IO.Ref (List (String × String × Nat)) :=
  peer.state.subscriptions

/-- The live subscriptions with the position of their `SUB`. -/
def CommandPeer.subSteps (peer : CommandPeer) : IO.Ref (List (String × String × Nat)) :=
  peer.state.subSteps

/-- Every publication the peer parsed, in order. -/
def CommandPeer.publications (peer : CommandPeer) : IO.Ref (List Published) :=
  peer.state.publications

/-- Every answer the peer wrote, in order. -/
def CommandPeer.answers (peer : CommandPeer) : IO.Ref (List Answer) :=
  peer.state.answers

/-- The host the peer listens on: loopback only. -/
def CommandPeer.host (_ : CommandPeer) : String := "127.0.0.1"

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends.
The fields are the ones a client acts on, and `headers` is true so
`HPUB`/`HMSG` are offered as a real server does. -/
private def commandGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-TCP-COMMAND\""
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

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- One `HMSG` frame: `subject`, `sid`, the header byte count, the total body
byte count, then the header bytes, the payload and the terminating CRLF. -/
private def hmsgFrame (subject sid : String) (header payload : ByteArray) : ByteArray :=
  let total := header.size + payload.size
  ("HMSG " ++ subject ++ " " ++ sid ++ " " ++ toString header.size ++ " "
    ++ toString total ++ "\r\n").toUTF8
    ++ header ++ payload ++ "\r\n".toUTF8

/-- The `(subject, reply, length field)` a `PUB` line names, when it is one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- The `(subject, reply, header field, total field)` an `HPUB` line names, when
it is one. -/
private def hpubFields (fields : List String) :
    Option (String × Option String × String × String) :=
  match fields with
  | ["HPUB", subject, headerField, totalField] =>
    some (subject, none, headerField, totalField)
  | ["HPUB", subject, reply, headerField, totalField] =>
    some (subject, some reply, headerField, totalField)
  | _ => none

/-- What reading one publication frame from the bytes after its command line
gives: the command line's fields, its declared body count, and the body bytes. -/
inductive FrameParse where
  /-- The command line is not a publication frame at all. -/
  | unknown
  /-- The command line is a publication whose declared body has not fully
  arrived. -/
  | incomplete
  /-- The command line is a publication whose fields or declared sizes are not a
  well-formed frame. -/
  | malformed
  /-- A complete publication and the bytes after its terminating CRLF. -/
  | complete (published : Published) (after : ByteArray)

/-- Parse one `PUB`/`HPUB` frame whose command line is `line` and whose bytes
after that line's CRLF are `rest`, exactly as the peer's dialogue does: the
command family its fields name, the declared header and total byte counts, and
the body split into the header and payload bytes.  `index` is the command's
position in the dialogue. -/
private def frameOf (index : Nat) (line : String) (rest : ByteArray) : FrameParse :=
  let fields := line.splitOn " "
  match pubFields fields with
  | some (subject, reply, sizeField) =>
    match Nats.Wire.parseNat sizeField with
    | .error _ => .malformed
    | .ok size =>
      match Nats.Wire.takeBody rest size with
      | .error _ => .malformed
      | .ok none => .incomplete
      | .ok (some (payload, after)) =>
        .complete
          { kind := .pub, subject := subject, reply := reply, header := none,
            declaredHeaderSize := none, declaredTotal := size, payload := payload,
            commandIndex := index }
          after
  | none =>
    match hpubFields fields with
    | none => .unknown
    | some (subject, reply, headerField, totalField) =>
      match Nats.Wire.parseNat headerField with
      | .error _ => .malformed
      | .ok headerSize =>
        match Nats.Wire.parseNat totalField with
        | .error _ => .malformed
        | .ok totalSize =>
          if totalSize < headerSize then
            .malformed
          else
            match Nats.Wire.takeBody rest totalSize with
            | .error _ => .malformed
            | .ok none => .incomplete
            | .ok (some (body, after)) =>
              let header := body.extract 0 headerSize
              let payload := body.extract headerSize totalSize
              .complete
                { kind := .hpub, subject := subject, reply := reply, header := some header,
                  declaredHeaderSize := some headerSize, declaredTotal := totalSize,
                  payload := payload, commandIndex := index }
                after

/-- The publication a complete frame at the front of `buf` names, read by the
same parse the dialogue applies, with the bytes that follow it.

A synthetic frame can be put through this to observe how the peer reads the
fields it records — including a reply field — without a connection.  `none`
means `buf` does not hold one complete, well-formed `PUB` or `HPUB` frame. -/
def parsePublicationFrame? (index : Nat) (buf : ByteArray) :
    Option (Published × ByteArray) := do
  let eol ← Nats.Wire.lineEnd? buf
  let line ← (Nats.Wire.toLine (buf.extract 0 eol)).toOption
  match frameOf index line (buf.extract (eol + 2) buf.size) with
  | .complete published after => some (published, after)
  | _ => none

/-- Write one whole frame to a connection.  A write that fails ends that
dialogue: the connection is gone and no later command can be answered. -/
private def sendFrame (session : Session) (bytes : ByteArray) : Async Bool := do
  try
    Async.TCP.Socket.Client.send session.socket bytes
    return true
  catch _ => return false

/-- Answer a publication that carried `reply` with one `HMSG` on the live
subscription for that subject, on the connection that made it.  The
subscription's own sid is what the answer names, and the configured header
block and payload are its body. -/
private def answerHeaders (state : PeerState) (sessions : List Session)
    (header payload : ByteArray) (reply : String) : Async Bool := do
  let entries ← state.subscriptions.get
  let mut sent := true
  for entry in entries.filter (fun entry => entry.1 == reply) do
    match sessions.find? (fun session => session.id == entry.2.2) with
    | none => pure ()
    | some target =>
      if ← sendFrame target (hmsgFrame entry.1 entry.2.1 header payload) then
        let written : Answer :=
          { subject := entry.1, sid := entry.2.1, header := header, payload := payload }
        state.answers.modify (fun answers => answers ++ [written])
      else
        sent := false
  return sent

/-- Record one publication and, in `answerHeaders` mode, answer its reply. -/
private def notePublication (state : PeerState) (sessions : List Session)
    (kind : PublishedKind) (subject : String) (reply : Option String)
    (header : Option ByteArray) (declaredHeaderSize : Option Nat)
    (declaredTotal : Nat) (payload : ByteArray) (index : Nat) : Async Bool := do
  let publication : Published :=
    { kind := kind, subject := subject, reply := reply, header := header,
      declaredHeaderSize := declaredHeaderSize, declaredTotal := declaredTotal,
      payload := payload, commandIndex := index }
  state.publications.modify (fun publications => publications ++ [publication])
  match ← state.watched.get with
  | some promise =>
    state.watched.set none
    promise.resolve publication
  | none => pure ()
  match state.mode, reply with
  | .answerHeaders header answerPayload, some target =>
    answerHeaders state sessions header answerPayload target
  | _, _ => return true

/-- Read as many complete client commands from `buf` as it holds, answering each
in order, and return the bytes left plus whether the peer must stop.

A `PUB`/`HPUB` body is taken by the length its command declares, so header and
payload bytes that are not UTF-8 or that contain `\r\n` are read as the bytes
they are.  Until the declared body has arrived, the whole buffer is kept and
re-read with the next read rather than dropped.  A `PING` is answered after the
commands before it have been carried out, which is what makes a flush the
client's proof that those commands reached the peer. -/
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
      let index ← state.nextIndex.modifyGet fun next => (next, next + 1)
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
          state.subSteps.modify (· ++ [(subject, sid, index)])
          drive state session rest
        | ["SUB", subject, _queueGroup, sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify (· ++ [(subject, sid, session.id)])
          state.subSteps.modify (· ++ [(subject, sid, index)])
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
          match frameOf index line rest with
          | .unknown =>
            if !line.isEmpty then
              state.lines.modify (· ++ [line])
            drive state session rest
          | .incomplete =>
            state.lines.modify (· ++ [line])
            return (buf, false)
          | .malformed =>
            state.lines.modify (· ++ [line])
            return (rest, true)
          | .complete published after => do
            state.lines.modify (· ++ [line])
            let sessions ← state.sessions.get
            if ← notePublication state sessions published.kind published.subject
                published.reply published.header published.declaredHeaderSize
                published.declaredTotal published.payload published.commandIndex then
              drive state session after
            else
              return (after, true)

/-- Read the connection's bytes until it ends, keeping what a read boundary
split off a command for the next read. -/
private partial def loop (state : PeerState) (session : Session) (buf : ByteArray) :
    Async Unit := do
  match ← Async.TCP.Socket.Client.recv? session.socket 65536 with
  | none => pure ()
  | some bytes => do
    let (rest, stop) ← drive state session (buf ++ bytes)
    if stop then pure () else loop state session rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def converse (state : PeerState) (session : Session) : Async Unit := do
  if ← sendFrame session commandGreeting.toUTF8 then
    loop state session ByteArray.empty

/-- Accept connections until `stop` is set.  Each accepted connection runs its
own dialogue in its own task. -/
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

/-- Start the peer in `mode`: bind loopback, listen, and accept until shutdown. -/
def CommandPeer.start (mode : Mode) : IO CommandPeer := do
  let lines ← IO.mkRef ([] : List String)
  let subscriptions ← IO.mkRef ([] : List (String × String × Nat))
  let subSteps ← IO.mkRef ([] : List (String × String × Nat))
  let publications ← IO.mkRef ([] : List Published)
  let watched ← IO.mkRef (none : Option (IO.Promise Published))
  let answers ← IO.mkRef ([] : List Answer)
  let nextIndex ← IO.mkRef 0
  let sessions ← IO.mkRef ([] : List Session)
  let stop ← IO.mkRef false
  let nextId ← IO.mkRef 0
  let server ← Async.TCP.Socket.Server.mk
  server.bind commandLoopback
  server.listen 64
  let address ← server.getSockName
  let port := match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let state : PeerState :=
    { mode, lines, subscriptions, subSteps, publications, watched, answers, nextIndex,
      sessions }
  let accepting ← IO.asTask (acceptLoop server state stop nextId)
  return { port, stop, accepting, state }

/-- Stop accepting new connections.

The driver has already closed its client, so each dialogue's read reaches end of
stream and its own task ends; teardown neither polls a clock nor awaits an
`Async.block` dialogue task, which would make the process wait on the runtime's
own scheduling rather than on an observation. -/
def CommandPeer.shutdown (peer : CommandPeer) : IO Unit := do
  peer.stop.set true
  match ← IO.wait peer.accepting with
  | .ok () => pure ()
  | .error _ => pure ()

end Nats.Transport.TCP.Test.Contract
