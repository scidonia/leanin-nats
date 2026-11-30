/-
  A pull fetch's typed status outcomes at the public WebSocket client boundary.

  The caller fetches one message through `Client.fetch`; the peer is a
  deterministic WebSocket/NATS listener on loopback that parses the client's
  `SUB` and request `PUB`, and answers the request on the inbox it names with
  the statuses and deliveries the run scripted.  A status reply is the header
  frame a server sends — an `HMSG` header block — and a delivery is a `MSG`
  frame carrying its subject, reply field and body.

  Each status is sent in an independent call: 404, 408 and 409 must end the
  batch with their typed statuses, a 100 idle heartbeat must leave the batch
  open and consume no slot (the delivery that follows it is the control), and a
  status outside the vocabulary must be preserved with its own code and exact
  description rather than turned into a delivery.

  Nothing outside loopback is reached: no broker process and no other host.
-/
import LeanWs
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import Nats.JetStream.Fetch
import Nats.JetStream.Fetch.Json
import Std.Async

namespace Nats.Transport.WS.Test.FetchStatusContract

open Std
open Std.Async
open Std.Http
open Nats.JetStream.Fetch

/-! ## The deterministic loopback peer -/

/-- A live subscription: the subject, the sid it was made with, the peer's
connection counter, and the session a publication on that subject is delivered
to. -/
private structure Subscription where
  /-- The exact subject subscribed to. -/
  subject : String
  /-- The sid the connection used. -/
  sid : String
  /-- The peer's own counter for the connection that made the subscription. -/
  sessionId : Nat
  /-- The session the request's inbox answers on. -/
  session : LeanWs.Session

/-- One frame the peer answers a fetch request with. -/
private inductive Reply where
  /-- A status header on the request's inbox, with its exact code and
  description. -/
  | status (code : Nat) (description : String)
  /-- A delivery on the request's inbox, carrying the delivery's own subject,
  its reply (acknowledgement) field and its body. -/
  | delivery (subject : String) (reply : Option String) (payload : ByteArray)

/-- What the peer observes and records. -/
private structure PeerState where
  /-- The live subscriptions, in the order they were made. -/
  subscriptions : IO.Ref (List Subscription)
  /-- How many `SUB` frames the peer parsed. -/
  subscriptionCount : IO.Ref Nat
  /-- How many `PUB` frames the peer parsed. -/
  publicationCount : IO.Ref Nat
  /-- The scripted replies to hand out per request `PUB`, in order.  An empty
  script supplies a terminal 404, so a request the run did not expect still
  completes instead of hanging. -/
  script : IO.Ref (List (List Reply))

/-- A running scripted peer. -/
private structure FetchPeer where
  /-- The listener, which also names the port the OS chose. -/
  server : LeanWs.Server
  /-- What the peer observed and recorded. -/
  state : PeerState

/-- The loopback port the peer listens on. -/
private def FetchPeer.port (peer : FetchPeer) : UInt16 := peer.server.localAddr.port

/-- The host the peer listens on: loopback only. -/
private def FetchPeer.host (_ : FetchPeer) : String := "127.0.0.1"

/-- The `SUB` frames the peer parsed. -/
private def FetchPeer.subscriptionsMade (peer : FetchPeer) : IO.Ref Nat :=
  peer.state.subscriptionCount

/-- The `PUB` frames the peer parsed. -/
private def FetchPeer.publications (peer : FetchPeer) : IO.Ref Nat :=
  peer.state.publicationCount

/-- Script the replies the next request `PUB` is answered with. -/
private def FetchPeer.expect (peer : FetchPeer) (replies : List Reply) : IO Unit :=
  peer.state.script.modify (· ++ [replies])

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends,
carried as one binary WebSocket message.  `headers` is true so `HMSG` is
offered as a real server does. -/
private def greeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-WS-FETCH\""
    , "\"server_name\":\"fetch-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , "\"headers\":true"
    , "\"max_payload\":1048576" ] ++ "}\r\n"

/-- The address the peer binds: loopback, and the port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- One status frame: a header block with `code description` and no payload. -/
private def statusFrame (inbox sid : String) (code : Nat) (description : String) :
    ByteArray :=
  let header := ("NATS/1.0 " ++ toString code ++ " " ++ description ++ "\r\n\r\n").toUTF8
  ("HMSG " ++ inbox ++ " " ++ sid ++ " " ++ toString header.size ++ " "
    ++ toString header.size ++ "\r\n").toUTF8 ++ header ++ "\r\n".toUTF8

/-- One delivery frame: `subject`, the receiver's sid, the delivery's reply
field when it has one, and the declared-length body. -/
private def deliveryFrame (subject sid : String) (reply : Option String)
    (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid
    ++ (match reply with
        | some reply => " " ++ reply
        | none => "")
    ++ " " ++ toString payload.size ++ "\r\n").toUTF8
    ++ payload ++ "\r\n".toUTF8

/-- The frame one scripted reply becomes, against the request's inbox and sid. -/
private def frameOf (reply : Reply) (inbox sid : String) : ByteArray :=
  match reply with
  | .status code description => statusFrame inbox sid code description
  | .delivery subject deliveryReply payload =>
    deliveryFrame subject sid deliveryReply payload

/-- Write one whole frame.  A write that fails ends that dialogue. -/
private def sendFrame (session : LeanWs.Session) (bytes : ByteArray) :
    Async Bool := do
  match ← session.send (.binary bytes) with
  | .ok () => return true
  | .error _ => return false

/-- The `(subject, reply field, length field)` a `PUB` line names, when it is
one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- The scripted replies for one request, popping the next entry. -/
private def nextReplies (state : PeerState) : IO (List Reply) :=
  state.script.modifyGet fun
    | [] => ([.status 404 "No Messages"], [])
    | replies :: rest => (replies, rest)

/-- Answer one request `PUB` on the inbox it named. -/
private def answer (state : PeerState) (session : LeanWs.Session)
    (inbox : String) : Async Unit := do
  let replies ← nextReplies state
  let subscriptions ← state.subscriptions.get
  match subscriptions.find? (fun entry => entry.subject == inbox) with
  | none => pure ()
  | some entry =>
    for reply in replies do
      let _ ← sendFrame session (frameOf reply inbox entry.sid)
      pure ()

/-- Read as many complete client commands from `buf` as it holds, answering
each in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a request body is
read as the bytes it is.  Until the declared body has arrived, the whole buffer
is kept and re-read with the next message rather than dropped. -/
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
        drive state sessionId session rest
      else if line == "PING" then
        if ← sendFrame session "PONG\r\n".toUTF8 then
          drive state sessionId session rest
        else
          return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] =>
          state.subscriptions.modify
            (· ++ ([{ subject := subject, sid := sid, sessionId := sessionId, session := session }] : List Subscription))
          state.subscriptionCount.modify (· + 1)
          drive state sessionId session rest
        | ["SUB", subject, _queueGroup, sid] =>
          state.subscriptions.modify
            (· ++ ([{ subject := subject, sid := sid, sessionId := sessionId, session := session }] : List Subscription))
          state.subscriptionCount.modify (· + 1)
          drive state sessionId session rest
        | ["UNSUB", sid] =>
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.sid == sid && entry.sessionId == sessionId)))
          drive state sessionId session rest
        | ["UNSUB", sid, _maxMessages] =>
          state.subscriptions.modify
            (fun entries => entries.filter
              (fun entry => !(entry.sid == sid && entry.sessionId == sessionId)))
          drive state sessionId session rest
        | _ =>
          match pubFields fields with
          | none => drive state sessionId session rest
          | some (_subject, reply, sizeField) =>
            match Nats.Wire.parseNat sizeField with
            | .error _ => return (rest, true)
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => return (rest, true)
              | .ok none => return (buf, false)
              | .ok (some (_payload, after)) => do
                state.publicationCount.modify (· + 1)
                match reply with
                | some inbox => answer state session inbox
                | none => pure ()
                drive state sessionId session after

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
  match ← session.send (.binary greeting.toUTF8) with
  | .ok () => loop state sessionId session ByteArray.empty
  | .error _ => pure ()

/-- Start the peer: bind loopback, accept the upgrade, and hold each connection
until it ends. -/
private def FetchPeer.start : IO FetchPeer := do
  let subscriptions ← IO.mkRef ([] : List Subscription)
  let subscriptionCount ← IO.mkRef 0
  let publicationCount ← IO.mkRef 0
  let script ← IO.mkRef ([] : List (List Reply))
  let nextId ← IO.mkRef 0
  let state : PeerState := { subscriptions, subscriptionCount, publicationCount, script }
  let onUpgrade (request : Request.Head) (_ : LeanWs.RemoteAddr) :
      Async (Except LeanWs.Handshake.Reject LeanWs.Handshake.Accept) :=
    pure (LeanWs.Handshake.server request {})
  let server ← Async.block <|
    LeanWs.Server.serve loopback { idleTimeoutMs := 0 } onUpgrade
      (fun session _ => converse state nextId session)
  pure { server, state }

/-- Stop the listener and every session it holds. -/
private def FetchPeer.shutdown (peer : FetchPeer) : IO Unit :=
  Async.block peer.server.shutdown

/-! ## The caller's side -/

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"

/-- A view in words. -/
private def showView (view : Nats.Wire.View) : String :=
  (Nats.Wire.viewText? view).getD s!"<{view.size} non-text bytes>"

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Poll `ready` until it holds or `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 5
  pollUntil deadline ready

/-- Wait for a task for at most `milliseconds`; `true` when it finished. -/
private def awaitTask (task : Task α) (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds) (do return ← IO.hasFinished task)

/-- Start a client on the peer's loopback endpoint. -/
private def startClientAt (peer : FetchPeer) : IO Client := do
  match ← Nats.Transport.WS.start
      { host := peer.host, port := peer.port, inboxId := "contracts.fetch.batch"
        connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"client did not start: {error}")

/-- A status's description in words. -/
private def statusDescription : Nats.JetStream.Fetch.Status → String
  | .noMessages description => showView description
  | .requestTimeout description => showView description
  | .consumerDeleted description => showView description
  | .idleHeartbeat description => showView description
  | .unknown _ description => showView description

/-- A batch outcome in words, for a failure's explanation. -/
private def describeBatchResult (result : Except ClientError Nats.JetStream.Fetch.Batch) : String :=
  match result with
  | .error error => s!"ClientError: {error.message}"
  | .ok batch =>
    let messages := batch.messages.map (fun message =>
      s!"(subject {repr (showView message.subject)}, reply {repr (message.reply.map showView)}, \
         payload {repr (showView message.payload)})")
    let status := match batch.status with
      | none => "none"
      | some status => s!"some (description {repr (statusDescription status)})"
    s!"a batch of {batch.messages.length} message(s) {messages} with status {status}"

/-- Run one check, turning an exception into its failure detail. -/
private def safe (name : String) (action : IO (Option String)) :
    IO (String × Option String) := do
  let detail ← try
      action
    catch error => pure (some s!"the check could not run: {error}")
  return (name, detail)

/-- The delivery that follows the idle heartbeat in its control. -/
private def heartbeatPayload : ByteArray := "delivered after heartbeat".toUTF8

/-- Drive the caller's side and state each typed outcome. -/
private def exercise (peer : FetchPeer) (client : Client) :
    IO (List (String × Option String)) := do
  let noMessages ← safe
      "pull fetch status: 404 ends the batch as noMessages with no deliveries" do
    peer.expect [.status 404 "No Messages"]
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    match result with
    | .error error => pure (some s!"the 404 fetch was refused: {error.message}")
    | .ok batch =>
      match batch.messages, batch.status with
      | [], some (.noMessages description) =>
        if showView description == "No Messages" then pure none
        else pure (some
          s!"the 404's description was {repr (showView description)}, expected {repr "No Messages"}")
      | _, _ => pure (some
        s!"the 404 fetch returned {describeBatchResult result}, \
           expected no messages and a noMessages status")
  let requestTimeout ← safe
      "pull fetch status: 408 ends the batch as requestTimeout with no deliveries" do
    peer.expect [.status 408 "Request Timeout"]
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    match result with
    | .error error => pure (some s!"the 408 fetch was refused: {error.message}")
    | .ok batch =>
      match batch.messages, batch.status with
      | [], some (.requestTimeout description) =>
        if showView description == "Request Timeout" then pure none
        else pure (some
          s!"the 408's description was {repr (showView description)}, \
             expected {repr "Request Timeout"}")
      | _, _ => pure (some
        s!"the 408 fetch returned {describeBatchResult result}, \
           expected no messages and a requestTimeout status")
  let consumerDeleted ← safe
      "pull fetch status: 409 ends the batch as consumerDeleted with no deliveries" do
    peer.expect [.status 409 "Consumer Deleted"]
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    match result with
    | .error error => pure (some s!"the 409 fetch was refused: {error.message}")
    | .ok batch =>
      match batch.messages, batch.status with
      | [], some (.consumerDeleted description) =>
        if showView description == "Consumer Deleted" then pure none
        else pure (some
          s!"the 409's description was {repr (showView description)}, \
             expected {repr "Consumer Deleted"}")
      | _, _ => pure (some
        s!"the 409 fetch returned {describeBatchResult result}, \
           expected no messages and a consumerDeleted status")
  let unknown ← safe
      "pull fetch status: an unrecognized status is preserved with its own code and description" do
    peer.expect [.status 499 "Unrecognized Status"]
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    match result with
    | .error error => pure (some s!"the unknown-status fetch was refused: {error.message}")
    | .ok batch =>
      match batch.messages, batch.status with
      | [], some (.unknown code description) =>
        if code == 499 && showView description == "Unrecognized Status" then pure none
        else pure (some
          s!"the unknown status was preserved as code {code} with description \
             {repr (showView description)}, expected 499 and {repr "Unrecognized Status"}")
      | _, _ => pure (some
        s!"the unknown-status fetch returned {describeBatchResult result}, \
           expected no messages and the preserved unknown status")
  let heartbeat ← safe
      "pull fetch status: a 100 idle heartbeat is nonterminal and consumes no batch slot" do
    peer.expect
      [ .status 100 "Idle Heartbeat"
      , .delivery "orders.delivery" (some "ack.delivery") heartbeatPayload ]
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    match result with
    | .error error => pure (some s!"the heartbeat fetch was refused: {error.message}")
    | .ok batch =>
      match batch.messages, batch.status with
      | [message], none =>
        let deliveredOk :=
          showView message.subject == "orders.delivery" &&
          message.reply == some (Nats.Wire.viewOfString "ack.delivery") &&
          message.payload == Nats.Wire.viewOfBytes heartbeatPayload
        if deliveredOk then pure none
        else pure (some s!"the delivery after the heartbeat was {describeBatchResult result}")
      | _, _ => pure (some
        s!"the heartbeat fetch returned {describeBatchResult result}, \
           expected the one delivery that followed the heartbeat and no status")
  pure [noMessages, requestTimeout, consumerDeleted, unknown, heartbeat]

/-- Print one check's outcome. -/
private def report (name : String) (detail : Option String) : IO Bool := do
  match detail with
  | none => IO.println s!"PASS  {name}"; return true
  | some text => IO.println s!"FAIL  {name}\n      {text}"; return false

private def run : IO UInt32 := do
  let peer ← FetchPeer.start
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← startClientAt peer
        try
          let results ← exercise peer client
          let mut allPassed := true
          for (name, detail) in results do
            if !(← report name detail) then
              allPassed := false
          if allPassed then pure ()
          else throw (IO.userError "one or more checks failed")
        finally
          let closing ← IO.asTask client.close
          let _ ← awaitTask closing 2000
    finally
      let peerStop ← IO.asTask (peer.shutdown)
      let _ ← awaitTask peerStop 2000
  match outcome with
  | .ok () => return 0
  | .error detail =>
    IO.println s!"FAIL  pull fetch status: the check run did not complete\n      {detail}"
    return 1

end Nats.Transport.WS.Test.FetchStatusContract

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    Nats.Transport.WS.Test.FetchStatusContract.run
  catch error => do
    IO.println s!"FAIL  pull fetch status: the check could not run\n      {error}"
    return 1
