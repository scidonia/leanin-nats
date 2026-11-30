/-
  A deterministic WebSocket/NATS peer for the service checks.

  The peer is a WebSocket listener on `127.0.0.1` and a port the OS chooses.  It
  completes the RFC 6455 upgrade through `leanws`'s server side, writes one
  binary `INFO` greeting, and reads the responder's binary NATS commands.  Once
  it reads a `SUB` for the configured subject it sends one request as an inbound
  `MSG` carrying the configured reply subject and payload, against the sid the
  responder just subscribed with; when the configuration carries a header
  block, that request is an `HMSG` instead.  Every request is sent that way, so
  a responder that made two subscriptions receives the request twice.

  It records every command line in order, the live subscription table, the
  subject and payload of each response `PUB` the responder writes, and the
  subject, raw header bytes and payload of each response `HPUB`; a `PING` is
  answered with `PONG` unless the mode withholds it, which is what turns a
  withheld acknowledgement into a failed setup.  Nothing outside loopback is
  reached: no broker process and no other host.
-/
import LeanWs
import Nats.Wire
import Std.Async

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async
open Std.Http

/-- How the peer's dialogue behaves.

`sendRequest` sends the request once per subscription it reads, so a responder
that created two subscriptions for one repeated subject receives it twice.
`acknowledgeFlushes` decides whether a `PING` is answered, which is how the
flush-rollback case withholds the acknowledgement. -/
structure ServiceConfig where
  /-- The exact subject the responder subscribes to. -/
  subject : String
  /-- The reply subject the peer's request carries. -/
  requestReply : String
  /-- The payload the peer's request carries. -/
  requestPayload : ByteArray
  /-- The raw header block the peer's request carries, when it sends an
  `HMSG`; `none` sends a plain `MSG`. -/
  requestHeader : Option ByteArray := none
  /-- Whether to send the request once the subscription is read. -/
  sendRequest : Bool := true
  /-- Whether to answer a flush `PING` with `PONG`. -/
  acknowledgeFlushes : Bool := true

/-- One response `HPUB` the peer parsed: its subject, reply field, raw header
bytes, and payload. -/
structure HeaderResponse where
  /-- The subject the response was published on. -/
  subject : String
  /-- The reply field the response carried, when it had one. -/
  reply : Option String
  /-- The raw header bytes the response carried. -/
  header : ByteArray
  /-- The response's payload. -/
  payload : ByteArray

/-- What the peer observes and records.  It is separate from the listener so the
dialogue can keep it while the listener is still being created. -/
structure PeerState where
  /-- Every complete NATS command line the peer read, in order. -/
  lines : IO.Ref (List String)
  /-- The live (subject, sid) pairs, in the order they were subscribed. -/
  subscriptions : IO.Ref (List (String × String))
  /-- How many `SUB` commands the peer read, repeated keys included. -/
  subCount : IO.Ref Nat
  /-- The reply subject the peer's request carried, once it sent one. -/
  requestReply : IO.Ref (Option String)
  /-- The raw header bytes the peer's request carried, once it sent one. -/
  requestHeaderSent : IO.Ref (Option ByteArray)
  /-- The subject and payload of each response `PUB` the responder wrote. -/
  responses : IO.Ref (List (String × ByteArray))
  /-- Every response `HPUB` the peer parsed, with its raw header bytes. -/
  headerResponses : IO.Ref (List HeaderResponse)
  /-- Resolves when the peer has read a response, `PUB` or `HPUB`. -/
  responded : IO.Promise Unit

/-- A running service peer. -/
structure ServicePeer where
  private mk ::
  /-- The listener, which also names the port the OS chose. -/
  server : LeanWs.Server
  /-- What the peer observed and recorded. -/
  state : PeerState

/-- Every command line the peer read, in order. -/
def ServicePeer.lines (peer : ServicePeer) : IO.Ref (List String) :=
  peer.state.lines

/-- The live subscriptions the peer tracks, in the order they were made. -/
def ServicePeer.subscriptions (peer : ServicePeer) : IO.Ref (List (String × String)) :=
  peer.state.subscriptions

/-- How many `SUB` commands the peer read. -/
def ServicePeer.subCount (peer : ServicePeer) : IO.Ref Nat :=
  peer.state.subCount

/-- The reply subject the peer's request carried. -/
def ServicePeer.requestReply (peer : ServicePeer) : IO.Ref (Option String) :=
  peer.state.requestReply

/-- The raw header bytes the peer's request carried. -/
def ServicePeer.requestHeaderSent (peer : ServicePeer) : IO.Ref (Option ByteArray) :=
  peer.state.requestHeaderSent

/-- The subject and payload of each response `PUB` the responder wrote. -/
def ServicePeer.responses (peer : ServicePeer) : IO.Ref (List (String × ByteArray)) :=
  peer.state.responses

/-- Every response `HPUB` the peer parsed, with its raw header bytes. -/
def ServicePeer.headerResponses (peer : ServicePeer) : IO.Ref (List HeaderResponse) :=
  peer.state.headerResponses

/-- Resolves when the peer has read a response. -/
def ServicePeer.responded (peer : ServicePeer) : IO.Promise Unit :=
  peer.state.responded

/-- The loopback port the peer listens on. -/
def ServicePeer.port (peer : ServicePeer) : UInt16 := peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
def ServicePeer.host (_ : ServicePeer) : String := "127.0.0.1"

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends,
carried as one binary WebSocket message.  The fields are the ones a client acts
on, and `headers` is true so `HPUB`/`HMSG` are offered as a real server does. -/
private def serviceGreeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-WS-SERVICE\""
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

/-- One inbound request frame: a `MSG` on the subscribed subject, against the
responder's sid, carrying the reply subject and the declared body length. -/
private def requestFrame (config : ServiceConfig) (sid : String) : ByteArray :=
  ("MSG " ++ config.subject ++ " " ++ sid ++ " " ++ config.requestReply ++ " "
    ++ toString config.requestPayload.size ++ "\r\n").toUTF8
    ++ config.requestPayload ++ "\r\n".toUTF8

/-- The `(subject, reply, length field)` a `PUB` line names, when it is one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- One inbound request frame carrying a header block: an `HMSG` on the
subscribed subject, against the responder's sid, with the reply subject, the
declared header and total body lengths, and the block followed by the payload. -/
private def hmsgFrame (config : ServiceConfig) (sid : String) (header : ByteArray) :
    ByteArray :=
  ("HMSG " ++ config.subject ++ " " ++ sid ++ " " ++ config.requestReply ++ " "
    ++ toString header.size ++ " " ++ toString (header.size + config.requestPayload.size)
    ++ "\r\n").toUTF8
    ++ header ++ config.requestPayload ++ "\r\n".toUTF8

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

/-- Record a `SUB` and, when the peer sends requests, send one against its sid.

The request is sent once per subscription the peer reads, so a repeated subject
that produced two subscriptions produces two requests.  A configured header
block is sent as an `HMSG`; without one the request stays a plain `MSG`. -/
private def onSubscribe (state : PeerState) (config : ServiceConfig)
    (session : LeanWs.Session) (subject sid : String) : Async Bool := do
  state.lines.modify (· ++ [s!"SUB {subject} {sid}"])
  state.subscriptions.modify (· ++ [(subject, sid)])
  state.subCount.modify (· + 1)
  if config.sendRequest && subject == config.subject then do
    state.requestReply.set (some config.requestReply)
    state.requestHeaderSent.set config.requestHeader
    let frame :=
      match config.requestHeader with
      | some header => hmsgFrame config sid header
      | none => requestFrame config sid
    match ← session.send (.binary frame) with
    | .ok () => return true
    | .error _ => return false
  else
    return true

/-- Read as many complete client commands from `buf` as it holds, answering each
in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a payload that is
not UTF-8 or that contains `\r\n` is read as the bytes it is.  Until the
declared body has arrived, the whole buffer is kept and re-read with the next
message rather than dropped.  A `PING` is answered only when the mode
acknowledges flushes, and after the commands before it have been carried out,
which is what makes a flush the responder's proof that its subscriptions are in
effect. -/
private partial def drive (state : PeerState) (config : ServiceConfig)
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
        drive state config session rest
      else if line == "PING" then
        state.lines.modify (· ++ [line])
        if config.acknowledgeFlushes then
          match ← session.send (.binary "PONG\r\n".toUTF8) with
          | .ok () => drive state config session rest
          | .error _ => return (rest, true)
        else
          drive state config session rest
      else
        match fields with
        | ["SUB", subject, sid] =>
          if ← onSubscribe state config session subject sid then
            drive state config session rest
          else
            return (rest, true)
        | ["SUB", subject, _queueGroup, sid] =>
          if ← onSubscribe state config session subject sid then
            drive state config session rest
          else
            return (rest, true)
        | ["UNSUB", sid] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.2 != sid))
          drive state config session rest
        | ["UNSUB", sid, _maxMessages] =>
          state.lines.modify (· ++ [line])
          state.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.2 != sid))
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
                  state.headerResponses.modify (fun entries =>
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
            | some (subject, _reply, sizeField) =>
              state.lines.modify (· ++ [line])
              match Nats.Wire.parseNat sizeField with
              | .error _ => return (rest, true)
              | .ok size =>
                match Nats.Wire.takeBody rest size with
                | .error _ => return (rest, true)
                | .ok none => return (buf, false)
                | .ok (some (payload, after)) => do
                  state.responses.modify (· ++ [(subject, payload)])
                  IO.Promise.resolve () state.responded
                  drive state config session after

/-- Read the responder's binary messages until the session ends, keeping what a
message boundary split off a command for the next one. -/
private partial def loop (state : PeerState) (config : ServiceConfig)
    (session : LeanWs.Session) (buf : ByteArray) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) => do
    let (rest, stop) ← drive state config session (buf ++ bytes)
    if stop then pure () else loop state config session rest

/-- Speak the peer's side: the greeting, then the responder's commands. -/
private def converse (state : PeerState) (config : ServiceConfig)
    (session : LeanWs.Session) : Async Unit := do
  match ← session.send (.binary serviceGreeting.toUTF8) with
  | .ok () => loop state config session ByteArray.empty
  | .error _ => pure ()

/-- Start the peer: bind loopback, accept the upgrade, and hold the dialogue
until the responder ends. -/
def ServicePeer.start (config : ServiceConfig) : IO ServicePeer := do
  let lines ← IO.mkRef ([] : List String)
  let subscriptions ← IO.mkRef ([] : List (String × String))
  let subCount ← IO.mkRef 0
  let requestReply ← IO.mkRef (none : Option String)
  let requestHeaderSent ← IO.mkRef (none : Option ByteArray)
  let responses ← IO.mkRef ([] : List (String × ByteArray))
  let headerResponses ← IO.mkRef ([] : List HeaderResponse)
  let responded ← IO.Promise.new
  let state : PeerState :=
    { lines, subscriptions, subCount, requestReply, requestHeaderSent, responses,
      headerResponses, responded }
  let onUpgrade (request : Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  let server ← Async.block <|
    LeanWs.Server.serve serviceLoopback { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => converse state config session)
  return { server, state }

/-- Stop the listener and every session it holds. -/
def ServicePeer.shutdown (peer : ServicePeer) : IO Unit :=
  Async.block peer.server.shutdown

end Nats.Transport.WS.Test.Contract
