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
  subject the publication itself carried, `respondHeaders` answers on that reply
  subject with one `HMSG` carrying a configured header block and payload, and
  `silent` accepts the publication and sends nothing.  It records the `CONNECT`
  it read, every `UNSUB` sid, the reply subject and subject of the last
  publication that carried a reply, every publication with its command family,
  subject, reply field, declared sizes, raw header bytes and payload, the
  position of each `SUB`, the answers it wrote, and the live subscription table,
  so a check can bind what the client actually put on the wire to what it
  reported to its caller.  Nothing outside loopback is reached: no broker
  process and no other host.
-/
import LeanWs
import Nats.Wire
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async
open Std.Http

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
  /-- Deliver the publication back to the active subscription on its subject. -/
  | echo
  /-- Answer on the reply subject the publication carried, with this payload. -/
  | respond (payload : ByteArray)
  /-- Answer on the reply subject the publication carried with one `HMSG`
  carrying this header block and payload. -/
  | respondHeaders (header : ByteArray) (payload : ByteArray)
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

/-- The live subscriptions with the position of their `SUB`. -/
def CommandPeer.subSteps (peer : CommandPeer) : IO.Ref (List (String × String × Nat)) :=
  peer.state.subSteps

/-- Every publication the peer parsed, in order. -/
def CommandPeer.publications (peer : CommandPeer) : IO.Ref (List Published) :=
  peer.state.publications

/-- Ask the peer to resolve the next parsed publication into this promise.

A check registers the watch before its public call, then waits on the promise,
so its observation is the peer's parse itself: no second public call and no
clock. -/
def CommandPeer.expectPublication (peer : CommandPeer) : IO (IO.Promise Published) := do
  let promise ← IO.Promise.new
  peer.state.watched.set (some promise)
  pure promise

/-- Every answer the peer wrote, in order. -/
def CommandPeer.answers (peer : CommandPeer) : IO.Ref (List Answer) :=
  peer.state.answers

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
  | .respondHeaders header answerPayload =>
    let subscriptions ← state.subscriptions.get
    match reply with
    | none => return true
    | some target =>
      match subscriptions.find? (fun entry => entry.1 == target) with
      | none => return true
      | some entry =>
        match ← session.send (.binary (hmsgFrame target entry.2 header answerPayload)) with
        | .ok () => do
          let written : Answer :=
            { subject := target, sid := entry.2, header := header, payload := answerPayload }
          state.answers.modify (fun answers => answers ++ [written])
          return true
        | .error _ => return false
  | .silent => return true

/-- Record one publication the peer parsed, and keep the reply subject and
subject it names for the checks that read only the last reply-bearing
publication. -/
private def notePublication (state : PeerState) (kind : PublishedKind)
    (subject : String) (reply : Option String) (header : Option ByteArray)
    (declaredHeaderSize : Option Nat) (declaredTotal : Nat) (payload : ByteArray)
    (index : Nat) : Async Unit := do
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
  match reply with
  | some target => do
    state.requestReply.set (some target)
    state.requestSubject.set (some subject)
  | none => pure ()

/-- Read as many complete client commands from `buf` as it holds, answering each
in order, and return the bytes left plus whether the peer must stop.

A `PUB`/`HPUB` body is taken by the length its command declares, so header and
payload bytes that are not UTF-8 or that contain `\r\n` are read as the bytes
they are.  Until the declared body has arrived, the whole buffer is kept and
re-read with the next message rather than dropped.  A `PING` is answered after
the commands before it have been carried out, which is what makes a flush the
client's proof that those commands reached the peer. -/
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
      let index ← state.nextIndex.modifyGet fun next => (next, next + 1)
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
          state.subSteps.modify (· ++ [(subject, sid, index)])
          drive state session rest
        | ["SUB", subject, _queueGroup, sid] => do
          state.subscriptions.modify (· ++ [(subject, sid)])
          state.subSteps.modify (· ++ [(subject, sid, index)])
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
          match frameOf index line rest with
          | .unknown => return (buf, true)
          | .incomplete => return (buf, false)
          | .malformed => return (buf, true)
          | .complete published after => do
            let _ ← notePublication state published.kind published.subject
              published.reply published.header published.declaredHeaderSize
              published.declaredTotal published.payload published.commandIndex
            let ok ← answer state session published.subject published.reply
              published.payload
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
  let subSteps ← IO.mkRef ([] : List (String × String × Nat))
  let publications ← IO.mkRef ([] : List Published)
  let watched ← IO.mkRef (none : Option (IO.Promise Published))
  let answers ← IO.mkRef ([] : List Answer)
  let nextIndex ← IO.mkRef 0
  let state : PeerState :=
    { mode, connectLine, unsubs, requestReply, requestSubject, subscriptions,
      subSteps, publications, watched, answers, nextIndex }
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
