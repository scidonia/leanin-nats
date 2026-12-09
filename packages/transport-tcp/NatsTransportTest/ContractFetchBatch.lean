/-
  A pull fetch's batch relation at the public TCP client boundary.

  The caller asks for a batch through `Client.fetch`; the peer is a deterministic
  TCP/NATS listener on loopback that parses every `SUB` and `PUB` the client
  writes, and answers each request `PUB` on the inbox the request names with the
  replies the run scripted for it.  A status reply is the header frame a server
  sends — `HMSG` with a `NATS/1.0 <code> <description>` block — and a delivery
  is a `MSG` frame carrying its subject, reply field and body.  The peer records
  how many subscriptions and publications it parsed, so a refusal can be read as
  the absence of a frame rather than only as the call's result.

  Four further scenarios drive it alongside those batch relations:

  - a valid one-message request returns the peer's terminal 404, which is the
    affirmative control for the publication counter and the parsed `UNSUB`
    detector;
  - a two-message request returns both distinct deliveries, in order, with their
    parsed fields retained;
  - a zero-batch request, and requests naming a stream or consumer that is not a
    single subject token, are refused with `ClientError.fetchRequest` and leave
    the peer's publication (and, for a name, subscription) count unchanged;
  - a fetch whose live inbox withdrawal is refused by the test-only seam returns
    that typed refusal instead of its 404 batch, after parsing its request
    frames and recording no `UNSUB`.

  Every scenario starts its own loopback peer and client (or clients), and a
  scenario whose Given needs a valid control runs that control inside its own
  run, so no scenario reads another's counters or side effects and the order in
  which the scenarios run cannot matter.

  Nothing outside loopback is reached: no broker process and no other host.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import Nats.JetStream.Fetch
import Nats.JetStream.Fetch.Json
import Std.Async
import Std.Async.TCP
import Std.Async.Select
import Std.Async.Timer
import Std.Sync.Channel

namespace Nats.Transport.TCP.Test.FetchBatchContract

open Std
open Std.Async
open Nats.JetStream.Fetch
open Nats.Transport.TCP.Client.Testing

/-- The single body the local-deadline peer delivers. -/
private def pacedPayload : ByteArray := "the paced delivery".toUTF8

/-- The first delivery's body: text carrying a CRLF. -/
private def firstPayload : ByteArray := "first delivery\r\n".toUTF8

/-- The second delivery's body: not UTF-8 and carrying a CRLF. -/
private def secondPayload : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x0D, 0x0A]

/-! ## The deterministic loopback peer -/

namespace Peer

/-- A live subscription: the subject, the sid it was made with, and the socket
a publication on that subject is delivered to. -/
private structure Subscription where
  /-- The exact subject subscribed to. -/
  subject : String
  /-- The sid the connection used. -/
  sid : String
  /-- The connected socket that made the subscription. -/
  socket : Async.TCP.Socket.Client

/-- One frame the peer answers a fetch request with. -/
private inductive Reply where
  /-- A status header on the request's inbox, with its exact code and
  description. -/
  | status (code : Nat) (description : String)
  /-- A delivery on the request's inbox, carrying the delivery's own subject,
  its reply (acknowledgement) field and its body. -/
  | delivery (subject : String) (reply : Option String) (payload : ByteArray)

/-- A running scripted peer. -/
structure FetchPeer where
  private mk ::
  /-- The loopback port the OS chose for the listener. -/
  port : UInt16
  /-- Set when the peer stops accepting connections. -/
  stop : IO.Ref Bool
  /-- The live subscriptions, in the order they were made. -/
  subscriptions : IO.Ref (List Subscription)
  /-- The accepted connections, so shutdown reaches them. -/
  sessions : IO.Ref (List Async.TCP.Socket.Client)
  /-- How many `SUB` frames the peer parsed. -/
  subscriptionCount : IO.Ref Nat
  /-- How many `PUB` frames the peer parsed. -/
  publicationCount : IO.Ref Nat
  /-- Every `SUB` subject the peer parsed, in order. -/
  subscribedSubjects : IO.Ref (List String)
  /-- Every `SUB` sid the peer parsed, in order. -/
  subscribedSids : IO.Ref (List String)
  /-- Every `UNSUB` sid the peer parsed, in order. -/
  unsubscribedSids : IO.Ref (List String)
  /-- Every `PUB` the peer parsed: subject, reply field and body, in order. -/
  published : IO.Ref (List (String × Option String × ByteArray))
  /-- Replies that override the body-derived answer for the next request, used
  by the local-deadline and server-408 cases. -/
  overrideReplies : IO.Ref (List Reply)
  /-- When true, the peer withholds every reply to a request publication. -/
  withholdReplies : IO.Ref Bool
  /-- How many client connections have ended (the peer's read reached EOF or the
  connection was stopped). -/
  closedConnectionCount : IO.Ref Nat

/-- The host the peer listens on: loopback only. -/
def FetchPeer.host (_ : FetchPeer) : String := "127.0.0.1"

/-- The `SUB` frames the peer parsed. -/
def FetchPeer.subscriptionsMade (peer : FetchPeer) : IO.Ref Nat :=
  peer.subscriptionCount

/-- The `PUB` frames the peer parsed. -/
def FetchPeer.publications (peer : FetchPeer) : IO.Ref Nat :=
  peer.publicationCount

/-- The `SUB` subjects the peer parsed, in order. -/
def FetchPeer.subscriptionSubjects (peer : FetchPeer) : IO.Ref (List String) :=
  peer.subscribedSubjects

/-- The `SUB` sids the peer parsed, in order. -/
def FetchPeer.subscriptionSids (peer : FetchPeer) : IO.Ref (List String) :=
  peer.subscribedSids

/-- The `UNSUB` sids the peer parsed, in order. -/
def FetchPeer.unsubscriptionSids (peer : FetchPeer) : IO.Ref (List String) :=
  peer.unsubscribedSids

/-- Every `PUB` the peer parsed: subject, reply field and body, in order. -/
def FetchPeer.publishedFrames (peer : FetchPeer) :
    IO.Ref (List (String × Option String × ByteArray)) :=
  peer.published

/-- Answer the next request `PUB` with these replies instead of the peer's
body-derived answer.  An empty list restores the body-derived answer. -/
def FetchPeer.override (peer : FetchPeer) (replies : List Reply) : IO Unit :=
  peer.overrideReplies.set replies

/-- Withhold every reply to a request publication while `flag` is true. -/
def FetchPeer.withhold (peer : FetchPeer) (flag : Bool) : IO Unit :=
  peer.withholdReplies.set flag

/-- The client connections the peer has observed ending. -/
def FetchPeer.closedSessions (peer : FetchPeer) : IO.Ref Nat :=
  peer.closedConnectionCount

/-- The greeting the peer speaks first: the `INFO` line a NATS server sends.
`headers` is true so `HMSG` is offered as a real server does. -/
private def greeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-TCP-FETCH\""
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

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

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
private def sendFrame (socket : Async.TCP.Socket.Client) (bytes : ByteArray) :
    Async Bool := do
  try
    Async.TCP.Socket.Client.send socket bytes
    return true
  catch _ => return false

/-- The `(subject, reply field, length field)` a `PUB` line names, when it is
one. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- The batch a request body asks for, when it is one the decoder accepts. -/
private def requestedBatch (body : ByteArray) : Option Nat :=
  match String.fromUTF8? body with
  | none => none
  | some text =>
    match Lean.Json.parse text with
    | .error _ => none
    | .ok json =>
      match FetchRequest.ofJson? json with
      | .error _ => none
      | .ok request => some request.batch

/-- The replies a fake JetStream consumer sends for one request.  A request for
two messages gets two distinct deliveries on the request's inbox; any other
request — including one the decoder refuses, such as a zero batch — gets the
terminal 404 a consumer with nothing available sends. -/
private def repliesFor (peer : FetchPeer) (body : ByteArray) : IO (List Reply) := do
  if ← peer.withholdReplies.get then
    return []
  let override ← peer.overrideReplies.get
  if !override.isEmpty then
    return override
  match requestedBatch body with
  | none => pure []
  | some 2 =>
    pure
      [ .delivery "orders.created" (some "ack.delivery.1") firstPayload
      , .delivery "orders.created" (some "ack.delivery.2") secondPayload ]
  | some _ => pure [.status 404 "No Messages"]

/-- Answer one request `PUB` on the inbox it named. -/
private def answer (peer : FetchPeer) (socket : Async.TCP.Socket.Client)
    (inbox : String) (body : ByteArray) : Async Unit := do
  let subscriptions ← peer.subscriptions.get
  match subscriptions.find? (fun entry => entry.subject == inbox) with
  | none => pure ()
  | some entry =>
    for reply in (← repliesFor peer body) do
      let _ ← sendFrame socket (frameOf reply inbox entry.sid)
      pure ()

/-- Read as many complete client commands from `buf` as it holds, answering
each in order, and return the bytes left plus whether the peer must stop.

A `PUB` body is taken by the length its command declares, so a request body is
read as the bytes it is.  Until the declared body has arrived, the whole buffer
is kept and re-read with the next message rather than dropped. -/
private partial def drive (peer : FetchPeer) (socket : Async.TCP.Socket.Client)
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
        drive peer socket rest
      else if line == "PING" then
        if ← sendFrame socket "PONG\r\n".toUTF8 then
          drive peer socket rest
        else
          return (rest, true)
      else
        match fields with
        | ["SUB", subject, sid] =>
          peer.subscriptions.modify (· ++ ([{ subject := subject, sid := sid, socket := socket }] : List Subscription))
          peer.subscriptionCount.modify (· + 1)
          peer.subscribedSubjects.modify (· ++ [subject])
          peer.subscribedSids.modify (· ++ [sid])
          drive peer socket rest
        | ["SUB", subject, _queueGroup, sid] =>
          peer.subscriptions.modify (· ++ ([{ subject := subject, sid := sid, socket := socket }] : List Subscription))
          peer.subscriptionCount.modify (· + 1)
          peer.subscribedSubjects.modify (· ++ [subject])
          peer.subscribedSids.modify (· ++ [sid])
          drive peer socket rest
        | ["UNSUB", sid] =>
          peer.unsubscribedSids.modify (· ++ [sid])
          peer.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.sid != sid))
          drive peer socket rest
        | ["UNSUB", sid, _maxMessages] =>
          peer.unsubscribedSids.modify (· ++ [sid])
          peer.subscriptions.modify
            (fun entries => entries.filter (fun entry => entry.sid != sid))
          drive peer socket rest
        | _ =>
          match pubFields fields with
          | none => drive peer socket rest
          | some (subject, reply, sizeField) =>
            match Nats.Wire.parseNat sizeField with
            | .error _ => return (rest, true)
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => return (rest, true)
              | .ok none => return (buf, false)
              | .ok (some (payload, after)) => do
                peer.publicationCount.modify (· + 1)
                peer.published.modify (· ++ [(subject, reply, payload)])
                match reply with
                | some inbox => answer peer socket inbox payload
                | none => pure ()
                drive peer socket after

/-- Read the connection's bytes until it ends, keeping what a read boundary
split off a command for the next one. -/
private partial def loop (peer : FetchPeer) (socket : Async.TCP.Socket.Client)
    (buf : ByteArray) : Async Unit := do
  match ← Async.TCP.Socket.Client.recv? socket 65536 with
  | none => pure ()
  | some bytes => do
    let (rest, stop) ← drive peer socket (buf ++ bytes)
    if stop then pure () else loop peer socket rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def converse (peer : FetchPeer) (socket : Async.TCP.Socket.Client) : Async Unit := do
  if ← sendFrame socket greeting.toUTF8 then
    loop peer socket ByteArray.empty
  peer.closedConnectionCount.modify (· + 1)

/-- Accept connections until `stop` is set. -/
private partial def acceptLoop (server : Async.TCP.Socket.Server) (peer : FetchPeer)
    : IO Unit := do
  if ← peer.stop.get then
    return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none =>
    sleepMillis 1
    acceptLoop server peer
  | some socket => do
    peer.sessions.modify (· ++ [socket])
    let _ ← IO.asTask (Async.block (converse peer socket))
    acceptLoop server peer

/-- Start the peer: bind loopback, listen, and accept until shutdown. -/
def start : IO FetchPeer := do
  let stop ← IO.mkRef false
  let subscriptions ← IO.mkRef ([] : List Subscription)
  let sessions ← IO.mkRef ([] : List Async.TCP.Socket.Client)
  let subscriptionCount ← IO.mkRef 0
  let publicationCount ← IO.mkRef 0
  let subscribedSubjects ← IO.mkRef ([] : List String)
  let subscribedSids ← IO.mkRef ([] : List String)
  let unsubscribedSids ← IO.mkRef ([] : List String)
  let published ← IO.mkRef ([] : List (String × Option String × ByteArray))
  let overrideReplies ← IO.mkRef ([] : List Reply)
  let withholdReplies ← IO.mkRef false
  let closedConnectionCount ← IO.mkRef 0
  let server ← Async.TCP.Socket.Server.mk
  server.bind loopback
  server.listen 64
  let address ← server.getSockName
  let port := match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let peer : FetchPeer :=
    { port, stop, subscriptions, sessions, subscriptionCount, publicationCount
      subscribedSubjects, subscribedSids, unsubscribedSids, published, overrideReplies
      withholdReplies, closedConnectionCount }
  let _ ← IO.asTask (acceptLoop server peer)
  return peer

/-- Poll `ready` until it holds or `deadlineMs` passes. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadlineMs then
    return false
  else do
    sleepMillis 1
    pollUntil deadlineMs ready

/-- Stop accepting and shut every accepted connection down, waiting a bounded
moment for each so a parked read cannot hold the run open. -/
def shutdown (peer : FetchPeer) : IO Unit := do
  peer.stop.set true
  let sessions ← peer.sessions.get
  for socket in sessions do
    let stopping ← IO.asTask (Async.block (Async.TCP.Socket.Client.shutdown socket))
    let deadline := (← IO.monoMsNow) + 200
    let _ ← pollUntil deadline (do return (← IO.hasFinished stopping))
    match ← IO.hasFinished stopping with
    | true =>
      match ← IO.wait stopping with
      | .ok () => pure ()
      | .error _ => pure ()
    | false => pure ()

end Peer

open Peer

/-! ## The manual clock -/

/-- A test-controlled fetch clock: virtual time that starts at zero, a wait that
queues its absolute deadline, and an explicit advance.  The injected clock reads
only its own virtual time; the driver's bounded polling helpers use the
monotonic clock only as a watchdog. -/
private structure ManualFetchClock where
  /-- The virtual monotonic time, in milliseconds. -/
  virtual : IO.Ref Nat
  /-- The waiters queued by `waitUntil`, with their absolute target and a per-wait id. -/
  pending : IO.Ref (List (Nat × Nat × Waiter Unit))
  /-- The next per-wait id. -/
  nextId : IO.Ref Nat
  /-- The absolute deadline of each wait as it arms. -/
  armed : CloseableChannel Nat

/-- A clock whose virtual time is zero and no waiter is queued. -/
private def ManualFetchClock.new : IO ManualFetchClock := do
  let virtual ← IO.mkRef 0
  let pending ← IO.mkRef ([] : List (Nat × Nat × Waiter Unit))
  let nextId ← IO.mkRef 0
  let armed ← CloseableChannel.new (capacity := none)
  return { virtual := virtual, pending := pending, nextId := nextId, armed := armed }

/-- The `FetchClock` this manual clock exposes to `Client.fetch`.

`waitUntil target` announces the absolute deadline on `armed` and returns a
selector whose non-blocking test is `virtual ≥ target`.  Its registration queues
the waiter when the target is still ahead, and resolves it immediately when the
clock has already reached the target, so an advance that races the registration
cannot hang the wait. -/
private def ManualFetchClock.asFetchClock (clock : ManualFetchClock) : FetchClock :=
  { nowMs := clock.virtual.get
    waitUntil := fun target => do
      let id ← clock.nextId.modifyGet fun next => (next, next + 1)
      let _ ← clock.armed.send target
      let selector : Selector Unit :=
        { tryFn := do
            if target ≤ (← clock.virtual.get) then
              return some ()
            else
              return none
          registerFn := fun waiter => do
            if target ≤ (← clock.virtual.get) then
              waiter.race (lose := pure ())
                (win := fun promise => promise.resolve (.ok ()))
            else
              clock.pending.modify (· ++ [(target, id, waiter)])
          unregisterFn := do
            clock.pending.modify
              (fun entries => entries.filter (fun entry => entry.2.1 != id)) }
      return selector }

/-- Wait for the next armed deadline and return it. -/
private def ManualFetchClock.awaitArmed (clock : ManualFetchClock) : IO Nat := do
  match ← IO.wait (← clock.armed.recv) with
  | some target => pure target
  | none =>
    throw (IO.userError
      "the manual clock's armed channel closed before a fetch armed its deadline")

/-- Store the new virtual time and resolve every wait whose target it reaches. -/
private def ManualFetchClock.advanceTo (clock : ManualFetchClock) (time : Nat) :
    IO Unit := do
  clock.virtual.set time
  let due ← clock.pending.modifyGet fun entries =>
    let (due, rest) := entries.partition (fun entry => entry.1 ≤ time)
    (due, rest)
  for (_, _, waiter) in due do
    waiter.race (lose := pure ())
      (win := fun promise => promise.resolve (.ok ()))
  pure ()

/-! ## The caller's side -/

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"

/-- A view in words. -/
private def showView (view : Nats.Wire.View) : String :=
  (Nats.Wire.viewText? view).getD s!"<{view.size} non-text bytes>"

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
  match ← Nats.Transport.TCP.start
      { host := peer.host, port := peer.port, inboxId := "contracts.fetch.batch"
        connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"client did not start: {error}")

/-- Start a client whose fetch deadline is read on `clock`. -/
private def startClockedClientAt (peer : FetchPeer) (clock : FetchClock) : IO Client := do
  match ← Nats.Transport.TCP.Client.Testing.startWithFetchClock
      { host := peer.host, port := peer.port, inboxId := "contracts.fetch.batch"
        connectTimeoutMs := 2000 } clock with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"clocked client did not start: {error}")

/-- Start a client whose first fetch-inbox withdrawal reports the test-only
refused `UNSUB` instead of withdrawing the inbox. -/
private def startRefusingCleanupClientAt (peer : FetchPeer) : IO Client := do
  match ← Nats.Transport.TCP.Client.Testing.startWithFetchClockAndUnsubscribeFailure
      { host := peer.host, port := peer.port, inboxId := "contracts.fetch.batch"
        connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"cleanup-refusing client did not start: {error}")

/-- A status's description in words. -/
private def statusDescription : Status → String
  | .noMessages description => showView description
  | .requestTimeout description => showView description
  | .consumerDeleted description => showView description
  | .idleHeartbeat description => showView description
  | .unknown _ description => showView description

/-- A batch outcome in words, for a failure's explanation. -/
private def describeBatchResult (result : Except ClientError Batch) : String :=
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

/-- The valid one-message control a scenario establishes inside its own Given:
a fresh client's first fetch returns the terminal 404, and the peer parses one
`SUB` on `FETCH.contracts.fetch.batch.0`, one request `PUB` on
`$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS` whose reply is that `SUB` subject,
and, after a flush, one `UNSUB` whose sid is that `SUB` sid. -/
private def establishControl (peer : FetchPeer) (client : Client) :
    IO (Option String) := do
    let subCountBefore ← peer.subscriptionsMade.get
    let pubCountBefore ← peer.publications.get
    let subsBefore ← peer.subscriptionSubjects.get
    let subSidsBefore ← peer.subscriptionSids.get
    let unsubsBefore ← peer.unsubscriptionSids.get
    let pubsBefore ← peer.publishedFrames.get
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
    let flushed ← client.flush 2000
    let subCountAfter ← peer.subscriptionsMade.get
    let pubCountAfter ← peer.publications.get
    let subsAfter ← peer.subscriptionSubjects.get
    let pubsAfter ← peer.publishedFrames.get
    let newSubs := subsAfter.drop subsBefore.length
    let newPubs := pubsAfter.drop pubsBefore.length
    match flushed with
    | .error error =>
      pure (some s!"the valid control's flush failed: {error.message}")
    | .ok () =>
      match result with
      | .error error =>
        pure (some s!"the valid control was refused: {error.message}")
      | .ok batch =>
        match batch.messages, batch.status with
        | [], some (.noMessages description) =>
          if showView description != "No Messages" then
            pure (some
              s!"the 404's description was {repr (showView description)}, expected {repr "No Messages"}")
          else if subCountAfter != subCountBefore + 1 then
            pure (some
              s!"the peer parsed {subCountAfter - subCountBefore} SUB(s) for the valid control; expected exactly one")
          else if pubCountAfter != pubCountBefore + 1 then
            pure (some
              s!"the peer parsed {pubCountAfter - pubCountBefore} PUB(s) for the valid control; expected exactly one")
          else
            match newSubs, newPubs with
            | [inbox], [(requestSubject, requestReply, _payload)] =>
              let expectedInbox := "FETCH.contracts.fetch.batch.0"
              let expectedRequest := "$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS"
              if inbox != expectedInbox then
                pure (some
                  s!"the peer parsed SUB subject {repr inbox}, expected {repr expectedInbox}")
              else if requestSubject != expectedRequest then
                pure (some
                  s!"the peer parsed PUB subject {repr requestSubject}, expected {repr expectedRequest}")
              else if requestReply != some inbox then
                pure (some
                  s!"the peer parsed PUB reply {repr requestReply},  expected the SUB subject {repr inbox}")
              else do
                let subSidsAfter ← peer.subscriptionSids.get
                let unsubsAfter ← peer.unsubscriptionSids.get
                let newSubSids := subSidsAfter.drop subSidsBefore.length
                let newUnsubs := unsubsAfter.drop unsubsBefore.length
                match newSubSids, newUnsubs with
                | [sid], [unsubSid] =>
                  if unsubSid != sid then
                    pure (some
                      s!"the peer parsed UNSUB {repr unsubSid} for the valid control, expected the SUB sid {repr sid}")
                  else pure none
                | _, _ => pure (some
                  s!"the peer parsed {newSubSids.length} SUB sid(s) and {newUnsubs.length} UNSUB(s) for the valid control; expected exactly one of each")
            | _, _ => pure (some
              s!"the valid control left the peer with SUB subjects {repr newSubs} and PUBs {repr newPubs}; expected exactly one of each")
        | messages, status =>
          pure (some s!"the valid control returned {describeBatchResult result}, \
            expected no messages and a noMessages status")

/-- Establish the same valid one-message control as a scenario's own Given,
failing the scenario when the control relation does not hold. -/
private def requireControl (peer : FetchPeer) (client : Client) : IO Unit := do
  match ← establishControl peer client with
  | some detail =>
    throw (IO.userError s!"the scenario's own one-message control did not hold: {detail}")
  | none => pure ()

/-- Drive the scenario whose live inbox withdrawal is refused: a fresh client
first runs the valid one-message control, and a second client whose next
fetch-inbox withdrawal reports the injected refusal returns that typed refusal
instead of its 404 batch.

    The scenario owns the peer it starts and shuts it down when the case ends,
    so it can be run on its own as well as alongside the other scenarios. -/
private def exerciseTcp8g : IO (List (String × Option String)) := do
  let peers ← IO.mkRef ([] : List FetchPeer)
  let cleanupName :=
    "pull fetch batch: a live inbox-withdrawal refusal is returned to the caller instead of the 404 batch"
  let cleanupCase ← safe cleanupName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let controlClient ← startClientAt peer
    try requireControl peer controlClient
    finally
      let closing ← IO.asTask controlClient.close
      let _ ← awaitTask closing 2000
    let subCountBefore ← peer.subscriptionsMade.get
    let pubCountBefore ← peer.publications.get
    let unsubsBefore ← peer.unsubscriptionSids.get
    let subsBefore ← peer.subscriptionSubjects.get
    let pubsBefore ← peer.publishedFrames.get
    let failing ← startRefusingCleanupClientAt peer
    try
      let result ← failing.fetch "ORDERS" "WORKERS" { batch := 1 } 2000
      let flushed ← failing.flush 2000
      let subCountAfter ← peer.subscriptionsMade.get
      let pubCountAfter ← peer.publications.get
      let unsubsAfter ← peer.unsubscriptionSids.get
      match flushed with
      | .error error =>
        pure (some s!"the cleanup-refusal fetch's flush failed: {error.message}")
      | .ok () =>
        let subsAfter ← peer.subscriptionSubjects.get
        let pubsAfter ← peer.publishedFrames.get
        let newSubs := subsAfter.drop subsBefore.length
        let newPubs := pubsAfter.drop pubsBefore.length
        let newUnsubs := unsubsAfter.length - unsubsBefore.length
        match result with
        | .error (.command (.subscription sid)) =>
          if sid != "injected-fetch-sid" then
            pure (some
              s!"the fetch returned the subscription refusal {repr sid}, \
                 expected {repr "injected-fetch-sid"}")
          else if subCountAfter != subCountBefore + 1 then
            pure (some
              s!"the peer parsed {subCountAfter - subCountBefore} SUB(s) for the cleanup-refusal fetch; expected exactly one")
          else if pubCountAfter != pubCountBefore + 1 then
            pure (some
              s!"the peer parsed {pubCountAfter - pubCountBefore} PUB(s) for the cleanup-refusal fetch; expected exactly one")
          else
            match newSubs, newPubs with
            | [inbox], [(requestSubject, requestReply, _payload)] =>
              let expectedRequest := "$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS"
              if requestSubject != expectedRequest then
                pure (some
                  s!"the peer parsed PUB subject {repr requestSubject}, expected {repr expectedRequest}")
              else if requestReply != some inbox then
                pure (some
                  s!"the peer parsed PUB reply {repr requestReply}, expected the SUB subject {repr inbox}")
              else if newUnsubs != 0 then
                pure (some
                  s!"the peer parsed {newUnsubs} UNSUB(s) after the refused withdrawal; expected none")
              else pure none
            | _, _ => pure (some
              s!"the cleanup-refusal fetch left the peer with SUB subjects {repr newSubs} \
                 and PUBs {repr newPubs}; expected exactly one of each")
        | .error error =>
          pure (some
            s!"the fetch returned {repr error}, expected \
               ClientError.command (.subscription \"injected-fetch-sid\")")
        | .ok batch =>
          pure (some
            s!"the fetch returned {describeBatchResult result} although its live inbox \
               withdrawal was refused; expected \
               ClientError.command (.subscription \"injected-fetch-sid\")")
    finally
      let closing ← IO.asTask failing.close
      let _ ← awaitTask closing 2000
  let startedPeers ← peers.get
  for peer in startedPeers do
    let stopping ← IO.asTask (Peer.shutdown peer)
    let _ ← awaitTask stopping 2000
  pure [cleanupCase]

/-- Drive every scenario.  Each scenario starts its own loopback peer (and its
own client or clients) inside its own run and registers every started peer and
client for shutdown, so no scenario depends on another's counters,
subscriptions or side effects and the order in which they run cannot matter. -/
private def exercise : IO (List (String × Option String)) := do
  let peers ← IO.mkRef ([] : List FetchPeer)
  let clients ← IO.mkRef ([] : List Client)
  let controlName :=
    "pull fetch batch: a valid one-message request binds the request subject, its reply and the peer's terminal 404 status"
  let control ← safe controlName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let client ← startClientAt peer
    clients.modify (· ++ [client])
    establishControl peer client
  let invalidBatchName :=
    "pull fetch batch: a zero batch is refused with fetchRequest and no PUB is sent"
  let twoName :=
    "pull fetch batch: a two-message request returns both distinct deliveries from one reply inbox in order"
  let two ← safe twoName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let client ← startClientAt peer
    clients.modify (· ++ [client])
    requireControl peer client
    let subCountBefore ← peer.subscriptionsMade.get
    let pubCountBefore ← peer.publications.get
    let subsBefore ← peer.subscriptionSubjects.get
    let subSidsBefore ← peer.subscriptionSids.get
    let unsubsBefore ← peer.unsubscriptionSids.get
    let pubsBefore ← peer.publishedFrames.get
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 2 } 2000
    let flushed ← client.flush 2000
    let subCountAfter ← peer.subscriptionsMade.get
    let pubCountAfter ← peer.publications.get
    let subsAfter ← peer.subscriptionSubjects.get
    let pubsAfter ← peer.publishedFrames.get
    let newSubs := subsAfter.drop subsBefore.length
    let newPubs := pubsAfter.drop pubsBefore.length
    match flushed with
    | .error error =>
      pure (some s!"the two-message control's flush failed: {error.message}")
    | .ok () =>
      if subCountAfter != subCountBefore + 1 then
        pure (some
          s!"the peer parsed {subCountAfter - subCountBefore} SUB(s) for the two-message control; expected exactly one")
      else
        match newSubs with
        | [inbox] =>
          let expectedInbox := "FETCH.contracts.fetch.batch.1"
          let expectedRequest := "$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS"
          if inbox != expectedInbox then
            pure (some
              s!"the peer parsed SUB subject {repr inbox}, expected {repr expectedInbox}")
          else if pubCountAfter != pubCountBefore + 1 then
            pure (some
              s!"the peer parsed {pubCountAfter - pubCountBefore} PUB(s) for the two-message control; expected exactly one")
          else
            match newPubs with
            | [(requestSubject, requestReply, _payload)] =>
              if requestSubject != expectedRequest then
                pure (some
                  s!"the peer parsed PUB subject {repr requestSubject}, expected {repr expectedRequest}")
              else if requestReply != some inbox then
                pure (some
                  s!"the peer parsed PUB reply {repr requestReply}, expected the SUB subject {repr inbox}")
              else
                match result with
                | .error error =>
                  pure (some s!"the two-message control was refused: {error.message}")
                | .ok batch =>
                  match batch.messages, batch.status with
                  | [first, second], none =>
                    let firstOk :=
                      showView first.subject == "orders.created" &&
                      first.reply == some (Nats.Wire.viewOfString "ack.delivery.1") &&
                      first.payload == Nats.Wire.viewOfBytes firstPayload
                    let secondOk :=
                      showView second.subject == "orders.created" &&
                      second.reply == some (Nats.Wire.viewOfString "ack.delivery.2") &&
                      second.payload == Nats.Wire.viewOfBytes secondPayload
                    if !(firstOk && secondOk) then
                      pure (some
                        s!"the two deliveries were not retained with their parsed fields: {describeBatchResult result}")
                    else do
                      let subSidsAfter ← peer.subscriptionSids.get
                      let unsubsAfter ← peer.unsubscriptionSids.get
                      let newSubSids := subSidsAfter.drop subSidsBefore.length
                      let newUnsubs := unsubsAfter.drop unsubsBefore.length
                      match newSubSids, newUnsubs with
                      | [sid], [unsubSid] =>
                        if unsubSid != sid then
                          pure (some
                            s!"the peer parsed UNSUB {repr unsubSid} for the two-message control, expected the SUB sid {repr sid}")
                        else pure none
                      | _, _ => pure (some
                        s!"the peer parsed {newSubSids.length} SUB sid(s) and {newUnsubs.length} UNSUB(s) for the two-message control; expected exactly one of each")
                  | _, _ =>
                    pure (some
                      s!"the two-message control returned {describeBatchResult result}, \
                         expected two messages in arrival order and no status")
            | _ => pure (some
              s!"the peer parsed {newPubs.length} PUB(s) for the two-message control; expected exactly one")
        | _ => pure (some
          s!"the peer parsed {newSubs.length} SUB(s) for the two-message control; expected exactly one")
  let invalidStreamName :=
    "pull fetch batch: a dotted stream name is refused with fetchRequest and sends no SUB or PUB"
  let invalidStream ← safe invalidStreamName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let client ← startClientAt peer
    clients.modify (· ++ [client])
    requireControl peer client
    let subsBefore ← peer.subscriptionsMade.get
    let pubsBefore ← peer.publications.get
    let result ← client.fetch "ORDERS.BAD" "WORKERS" { batch := 1 } 2000
    let flushed ← client.flush 2000
    match result with
    | .error (.fetchRequest _) =>
      match flushed with
      | .error error =>
        pure (some s!"the invalid stream call's flush failed: {error.message}")
      | .ok () =>
        let subsAfter ← peer.subscriptionsMade.get
        let pubsAfter ← peer.publications.get
        if subsAfter == subsBefore && pubsAfter == pubsBefore then pure none
        else pure (some
          s!"the peer parsed {subsAfter - subsBefore} SUB(s) and {pubsAfter - pubsBefore} PUB(s) \
             for the invalid stream call; expected none")
    | .error error =>
      pure (some
        s!"the invalid stream call was refused with {repr error}, expected ClientError.fetchRequest")
    | .ok batch =>
      pure (some
        s!"the invalid stream call returned {describeBatchResult result} instead of ClientError.fetchRequest")
  let invalidConsumerName :=
    "pull fetch batch: a dotted consumer name is refused with fetchRequest and sends no SUB or PUB"
  let invalidConsumer ← safe invalidConsumerName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let client ← startClientAt peer
    clients.modify (· ++ [client])
    requireControl peer client
    let subsBefore ← peer.subscriptionsMade.get
    let pubsBefore ← peer.publications.get
    let result ← client.fetch "ORDERS" "WORKERS.BAD" { batch := 1 } 2000
    let flushed ← client.flush 2000
    match result with
    | .error (.fetchRequest _) =>
      match flushed with
      | .error error =>
        pure (some s!"the invalid consumer call's flush failed: {error.message}")
      | .ok () =>
        let subsAfter ← peer.subscriptionsMade.get
        let pubsAfter ← peer.publications.get
        if subsAfter == subsBefore && pubsAfter == pubsBefore then pure none
        else pure (some
          s!"the peer parsed {subsAfter - subsBefore} SUB(s) and {pubsAfter - pubsBefore} PUB(s) \
             for the invalid consumer call; expected none")
    | .error error =>
      pure (some
        s!"the invalid consumer call was refused with {repr error}, expected ClientError.fetchRequest")
    | .ok batch =>
      pure (some
        s!"the invalid consumer call returned {describeBatchResult result} instead of ClientError.fetchRequest")
  let deadlineName :=
    "pull fetch batch: a local deadline returns the one received message and no status"
  let deadline ← safe deadlineName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let clock ← ManualFetchClock.new
    let clocked ← startClockedClientAt peer clock.asFetchClock
    try
      let subSidsBefore ← peer.subscriptionSids.get
      let unsubsBefore ← peer.unsubscriptionSids.get
      peer.override [.delivery "orders.paced" (some "ack.paced") pacedPayload]
      let call ← IO.asTask
        (clocked.fetch "ORDERS" "WORKERS" { batch := 2 } 1000)
      let firstArm ← clock.awaitArmed
      let secondArm ← clock.awaitArmed
      clock.advanceTo 1000
      let settled ← IO.wait call
      peer.override []
      let flushed ← clocked.flush 2000
      match flushed with
      | .error error =>
        pure (some s!"the deadline fetch's flush failed: {error.message}")
      | .ok () =>
        match settled with
        | .error failure =>
          pure (some s!"the deadline fetch task failed: {failure}")
        | .ok result =>
          match result with
          | .error error =>
            pure (some s!"the deadline fetch returned an error: {error.message}")
          | .ok batch =>
            if firstArm != 1000 || secondArm != 1000 then
              pure (some
                s!"the fetch armed the deadlines {firstArm} and {secondArm}; expected 1000 both")
            else
              match batch.messages, batch.status with
              | [message], none =>
                let retained :=
                  showView message.subject == "orders.paced" &&
                  message.reply == some (Nats.Wire.viewOfString "ack.paced") &&
                  message.payload == Nats.Wire.viewOfBytes pacedPayload
                if !retained then
                  pure (some
                    s!"the deadline batch did not retain the delivered message: {describeBatchResult result}")
                else do
                  let subSidsAfter ← peer.subscriptionSids.get
                  let unsubsAfter ← peer.unsubscriptionSids.get
                  let newSubSids := subSidsAfter.drop subSidsBefore.length
                  let newUnsubs := unsubsAfter.drop unsubsBefore.length
                  match newSubSids, newUnsubs with
                  | [sid], [unsubSid] =>
                    if unsubSid != sid then
                      pure (some
                        s!"the peer parsed UNSUB {repr unsubSid} for the deadline call, expected the SUB sid {repr sid}")
                    else pure none
                  | _, _ => pure (some
                    s!"the peer parsed {newSubSids.length} SUB sid(s) and {newUnsubs.length} UNSUB(s) for the deadline call; expected exactly one of each")
              | _, _ => pure (some
                s!"the deadline fetch returned {describeBatchResult result}, \
                   expected exactly the one received message and no status")
    finally
      let closing ← IO.asTask clocked.close
      let _ ← awaitTask closing 2000
  let timeoutName :=
    "pull fetch batch: a fresh manual clock returns a server 408 as requestTimeout without an advance"
  let timeoutControl ← safe timeoutName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let clock ← ManualFetchClock.new
    let clocked ← startClockedClientAt peer clock.asFetchClock
    try
      peer.override [.status 408 "Request Timeout"]
      let result ← clocked.fetch "ORDERS" "WORKERS" { batch := 1 } 1000
     
      peer.override []
      match result with
      | .error error =>
        pure (some s!"the 408 control returned an error: {error.message}")
      | .ok batch =>
        match batch.messages, batch.status with
        | [], some (.requestTimeout description) =>
          if showView description == "Request Timeout" then pure none
          else pure (some
            s!"the 408's description was {repr (showView description)}, \
               expected {repr "Request Timeout"}")
        | _, _ => pure (some
          s!"the 408 control returned {describeBatchResult result}, \
             expected no messages and a requestTimeout status")
    finally
      let closing ← IO.asTask clocked.close
      let _ ← awaitTask closing 2000
  let invalidBatch ← safe invalidBatchName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let client ← startClientAt peer
    clients.modify (· ++ [client])
    requireControl peer client
    let before ← peer.publications.get
    let result ← client.fetch "ORDERS" "WORKERS" { batch := 0 } 2000
    let flushed ← client.flush 2000
    match result with
    | .error (.fetchRequest _) =>
      match flushed with
      | .error error =>
        pure (some s!"the zero-batch call's flush failed: {error.message}")
      | .ok () =>
        let after ← peer.publications.get
        if after == before then pure none
        else pure (some
          s!"the peer's publication count rose from {before} to {after} after the zero-batch call")
    | .error error =>
      pure (some
        s!"the zero-batch call was refused with {repr error}, expected ClientError.fetchRequest")
    | .ok batch =>
      pure (some
        s!"the zero-batch call returned {describeBatchResult result} instead of ClientError.fetchRequest")
  let closeName :=
    "pull fetch batch: closing the client under a pending fetch ends it with a transport error"
  let closeCase ← safe closeName do
    let peer ← Peer.start
    peers.modify (· ++ [peer])
    let clock ← ManualFetchClock.new
    let clocked ← startClockedClientAt peer clock.asFetchClock
    try
      peer.withhold true
      let call ← IO.asTask
        (clocked.fetch "ORDERS" "WORKERS" { batch := 1 } 1000)
      let closedBefore ← peer.closedSessions.get
      let armed ← clock.awaitArmed
      let closeResult ← clocked.close
      let settled ← IO.wait call
      peer.withhold false
      let closedSeen ←
        pollUntil ((← IO.monoMsNow) + 3000)
          (do return (← peer.closedSessions.get) > closedBefore)
      match closeResult with
      | .error error =>
        pure (some s!"the client close failed: {error.message}")
      | .ok () =>
        match settled with
        | .error failure =>
          pure (some s!"the pending fetch task failed: {failure}")
        | .ok result =>
          match result with
          | .error (.transport _) =>
            if !closedSeen then
              pure (some s!"the peer did not observe the client session closing")
            else if armed != 1000 then
              pure (some s!"the pending fetch armed the deadline {armed}; expected 1000")
            else if (← clock.virtual.get) != 0 then
              pure (some s!"the clock advanced under the pending fetch; the local deadline must not have elapsed")
            else pure none
          | .error error =>
            pure (some s!"the pending fetch ended with {repr error}, expected ClientError.transport")
          | .ok batch =>
            pure (some
              s!"the pending fetch returned {describeBatchResult result} after the client closed, expected ClientError.transport")
    finally
      let _ ← clocked.close
  let tcp8g ← exerciseTcp8g
  let startedClients ← clients.get
  for client in startedClients do
    let closing ← IO.asTask client.close
    let _ ← awaitTask closing 2000
  let startedPeers ← peers.get
  for peer in startedPeers do
    let stopping ← IO.asTask (Peer.shutdown peer)
    let _ ← awaitTask stopping 2000
  pure ([control, two, invalidStream, invalidConsumer, deadline, timeoutControl, invalidBatch,
        closeCase] ++ tcp8g)

/-- Print one check's outcome. -/
private def report (name : String) (detail : Option String) : IO Bool := do
  match detail with
  | none => IO.println s!"PASS  {name}"; return true
  | some text => IO.println s!"FAIL  {name}\n      {text}"; return false

/-- Report `scenarios`' outcomes and turn them into the process exit status. -/
private def runScenarios (scenarios : IO (List (String × Option String))) : IO UInt32 := do
  let outcome ←
      Nats.Transport.TCP.Test.tryIO do
        let results ← scenarios
        let mut allPassed := true
        for (name, detail) in results do
          if !(← report name detail) then
            allPassed := false
        if allPassed then pure ()
        else throw (IO.userError "one or more checks failed")
  match outcome with
  | .ok () => return 0
  | .error detail =>
    IO.println s!"FAIL  pull fetch batch: the check run did not complete\n      {detail}"
    return 1

/-- Run every scenario. -/
private def run : IO UInt32 := runScenarios exercise

/-- The scenario name the process accepts as its only argument. -/
private def selector : String := "TCP8g"

/-- The command shape this driver accepts. -/
private def usage : String :=
  "usage: lake env lean --run NatsTransportTest/ContractFetchBatch.lean [TCP8g]"

/-- Refuse the arguments the driver does not accept. -/
private def refuseSelector (arguments : List String) : IO UInt32 := do
  IO.println s!"unrecognized selector {repr arguments}\n{usage}"
  return 2

/-- Run the scenarios the process asked for: every scenario when it was given no
argument, and only the cleanup-refusal scenario when it named `TCP8g`. -/
private def runSelector (arguments : List String) : IO UInt32 :=
  match arguments with
  | [] => run
  | [name] => if name == selector then runScenarios exerciseTcp8g else refuseSelector [name]
  | arguments => refuseSelector arguments

end Nats.Transport.TCP.Test.FetchBatchContract

/-- The check's entry point.  With no argument every scenario runs; `TCP8g`
runs only the cleanup-refusal scenario. -/
def main (args : List String) : IO UInt32 :=
  try
    Nats.Transport.TCP.Test.FetchBatchContract.runSelector args
  catch error => do
    IO.println s!"FAIL  pull fetch batch: the check could not run\n      {error}"
    return 1
