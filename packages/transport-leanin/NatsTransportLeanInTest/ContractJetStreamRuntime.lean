import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.JetStreamRuntime
import NatsTransportLeanInTest.ContractJetStream
import LeanIn.Async.Op
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Error
import Nats.Headers
import Nats.JetStream.Api
import Nats.Wire
import Lean.Data.Json

/-!
# The `transport-leanin` JetStream runtime contract driver

Each selector is one behavior contract at the public
`Nats.Transport.LeanIn.JetStreamRuntime` boundary, or, for `try-next`, at the
public `Nats.Transport.LeanIn.Subscription` read.  The `flow`, `try-next`,
`pull` and `push` selectors each drive one application caller's public
`Flow.run`, `Pull.run`, `Push.run` or `Subscription.tryNext` against one
loopback controlled peer; the `broker` selector instead starts a real loopback
`nats-server` 2.15.3 with JetStream and reads that server's own trace.
The stable-ended read observes an earlier `tryNext` in its Given and the
contract's second read in its `When`.  The `flow` selector also runs a
deterministic Flow heartbeat-timeout recovery on a synchronous test clock.  The
peer completes the `INFO`/`CONNECT`/`PING`/`PONG` handshake, parses complete
NATS commands and messages, and sends only the frames the contract scripts: a
work delivery on a matching `SUB`, a second push delivery only after the first
delivery's exact `-NAK`, and, for a pull fetch, the delivery on the reply inbox
the request named.

The peer keeps one ordered event record per connection.  Each record carries a
monotonically increasing ordinal, the connection it was learned on, its
direction, the parsed command, subject, reply subject, sid, status field,
complete payload, the parsed acknowledgement address when the subject is one,
and a fetch request's parsed `batch`.  Every relational assertion binds both
operands from those parsed records and compares ordinals on the same
connection; no assertion searches concatenated event text.

A selector prints one `JETSTREAM|<relation>|PASS|…` or
`JETSTREAM|<relation>|FAIL|…` line per relation and ends with
`JETSTREAM|result|PASS|<selector>` or `JETSTREAM|result|FAIL|<selector>`.  It
exits `0` when every relation holds, `1` when a relation fails, and `2` only
when the peer or client cannot establish setup.  After the handshake, a wait
for an expected adapter command is bounded: its absence is recorded and the
scenario continues to its `Then`, never to a setup error.  The peer shuts its
write side down after the settlement the contract names, so a run that reaches
its settlement ends instead of waiting out a heartbeat.

The other selectors (`c1` … `c9`) are the existing JetStream submit and
acknowledged-publish contracts and are delegated unchanged to
`NatsTransportLeanInTest.ContractJetStream.main`.

This driver reaches no network outside loopback.  The controlled-peer selectors
use no real broker; the `broker` selector's server is the pinned loopback
`nats-server` 2.15.3 with JetStream.
-/

namespace NatsTransportLeanInTest.ContractJetStreamRuntime

open Lean
open LeanIn
open NatsTransportLeanInTest.ContractJetStream

/-! ## Observation lines -/

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"JETSTREAM|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Lift one `IO` action onto the driver's error channel. -/
private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Reveal a driver computation's failure as its `Except` value. -/
private def captureIO {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Reveal a client computation's typed failure as its `Except` value. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Stop the runtime loop for cleanup. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Run one scenario on a carrier loop the caller owns for the run, starting its
controlled peer once that loop exists and driving the body against that same
loop. The peer binds its listener on the loop that exists when it starts, so it
must be created here rather than before the loop; the body then runs on the
owning thread, which is what a pinned connect requires. The runtime is stopped
afterwards on every path. -/
private def runPeerOnOwnerLoop {P α : Type} {cap : Nat} (tag : String)
    (executor : Sched.Executor LeanIn.Task.Item cap) (start : IO P)
    (body : P → Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let outcome ← try
    Runtime.withCarrierLoop fun loop => do
      let peer ← start
      Runtime.runOn loop executor (body peer)
  finally
    stopRuntime tag
  pure outcome

/-- Await a spawned task with a bound; `none` is the bound winning. -/
private def awaitTask {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (task : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await task)) with
  | none => pure none
  | some value => pure (some value)

/-- Sleep on the installed clock. -/
private def sleepMs (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat milliseconds))

/-- Run one client operation from a plain `IO` callback: start it on the handle
executor's worker lane and block the calling (core-runtime) thread until its
continuation delivers the typed result.

The handler callbacks the core runtimes invoke are synchronous `IO`; a public
`Client` operation is a task on the executor's worker lane.  The computation is
spawned on that executor's worker lane so its owner-lane check passes, and the
calling thread is the only reader of the promise. -/
private def runClientIO {α : Type} {cap : Nat} (handle : Runtime.Handle Task.Item cap)
    (op : Task.Async α) : IO α := do
  let promise ← (IO.Promise.new (α := Option α) : IO (IO.Promise (Option α)))
  let computation : Task.Async Unit := do
    let value ← op
    Task.Async.ofIO (IO.Promise.resolve (some value) promise)
  let _ ← Runtime.Spawn.spawn handle.e .normal computation
  match ← IO.wait (IO.Promise.result? promise) with
  | some (some value) => pure value
  | _ =>
    throw (IO.userError
      "the JetStream runtime contract bridge was resumed without a result")

/-- A worker-bound connection and its short-lived client handle. -/
private structure ClientSession where
  connection : Nats.Transport.LeanIn.Connection
  client : Nats.Transport.LeanIn.Client

private instance : Coe ClientSession Nats.Transport.LeanIn.Client :=
  ⟨fun session => session.client⟩

private instance : Coe ClientSession Nats.Transport.LeanIn.Connection :=
  ⟨fun session => session.connection⟩

/-- Publish on the caller's client handle from a handler and return the typed
result instead of throwing it. -/
private def publishText {cap : Nat} (handle : Runtime.Handle Task.Item cap)
    (client : ClientSession) (subject text : String) :
    IO (Except Nats.Transport.LeanIn.ConnectionError Unit) :=
  runClientIO handle
    (Nats.Transport.LeanIn.Client.publish client subject text.toUTF8)

/-- Start one public connection and client handle through the public boundary. -/
private def startClient {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error ClientSession := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error =>
    throw (IO.userError s!"the public Connection.startOn failed: {error.message}")
  | .ok connection =>
    match ← captureClient (Nats.Transport.LeanIn.Connection.client connection {}) with
    | .ok client => pure { connection, client }
    | .error error =>
      throw (IO.userError s!"the public Connection.client failed: {error.message}")

/-! ## The parsed payloads -/

/-- A work message's payload, parsed as its two text members. -/
private def parseWork (text : String) : Option (String × String) :=
  match Json.parse text with
  | .ok json =>
    match json.getObjVal? "reply", json.getObjVal? "body" with
    | .ok replyJson, .ok bodyJson =>
      match replyJson.getStr?, bodyJson.getStr? with
      | .ok reply, .ok body => some (reply, body)
      | _, _ => none
    | _, _ => none
  | .error _ => none

/-- The work payload the peer scripts, from the same reply and body values the
contract binds. -/
private def workPayload (reply body : String) : String :=
  (Json.mkObj [("reply", Json.str reply), ("body", Json.str body)]).compress

/-- A fetch request's `batch` member. -/
private def batchOf (text : String) : Option Nat :=
  match Json.parse text with
  | .ok json =>
    (json.getObjVal? "batch").toOption.bind fun value => value.getNat?.toOption
  | .error _ => none

/-! ## The control script's values

Every inbox the peer must parse is derived from the production rule that
allocates it, so a fixture inbox cannot silently disagree with the client. -/

/-- The delivery subject both push-family contracts subscribe to. -/
private def deliverySubject : String := "service.deliver.push"

/-- The Flow contract's work message. -/
private def flowWorkAck : String := "$JS.ACK.SERVICE.push-worker.1.41.1.0.0"
private def flowWorkReply : String := "_INBOX.l6.flow.result"
private def flowWorkBody : String := "flow-work-body"
private def flowWorkPayload : String := workPayload flowWorkReply flowWorkBody

/-- The Pull contract's stream and consumer names. -/
private def pullStream : String := "SERVICE"
private def pullConsumer : String := "pull-worker"

/-- The consumer-next subject the production fetch rule publishes. -/
private def pullRequestSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{pullStream}.{pullConsumer}"

/-- The reply inbox the production fetch rule allocates for the `counter`-th
fetch on a client configured with `inboxId`. -/
private def fetchInbox (inboxId : String) (counter : Nat) : String :=
  s!"FETCH.{inboxId}.{counter}"

/-- The inbox id the Pull contract starts its client with. -/
private def pullInboxId : String := "l6pull"

private def pullInbox0 : String := fetchInbox pullInboxId 0
private def pullInbox1 : String := fetchInbox pullInboxId 1

/-- The Pull contract's two distinct work messages and their acknowledgements. -/
private def pullAck0 : String := "$JS.ACK.SERVICE.pull-worker.1.11.1.0.0"
private def pullAck1 : String := "$JS.ACK.SERVICE.pull-worker.1.12.2.0.0"
private def pullReply0 : String := "_INBOX.l6.pull.one.result"
private def pullReply1 : String := "_INBOX.l6.pull.two.result"
private def pullBody0 : String := "pull-one-body"
private def pullBody1 : String := "pull-two-body"
private def pullPayload0 : String := workPayload pullReply0 pullBody0
private def pullPayload1 : String := workPayload pullReply1 pullBody1

/-- The Push contract's first delivery and its same-sequence retry. -/
private def pushAck1 : String := "$JS.ACK.SERVICE.push-worker.1.51.1.0.0"
private def pushAck2 : String := "$JS.ACK.SERVICE.push-worker.2.51.2.0.0"
private def pushWorkReply : String := "_INBOX.l6.push.result"
private def pushWorkBody : String := "push-work-body"
private def pushWorkPayload : String := workPayload pushWorkReply pushWorkBody

/-- The stream sequence both Push deliveries carry. -/
private def pushStreamSeq : Nat := 51

/-- The subject the try-next scenarios subscribe to. -/
private def tryNextSubject : String := "service.read.trynext"

/-- The payload the queued try-next peer delivers before the read. -/
private def tryNextPayload : String := "try-next-message"

/-- The payload the open try-next peer delivers only after the read. -/
private def tryNextLaterPayload : String := "try-next-later"

/-! ## The controlled peer's event record -/

/-- Whether an event was learned from the caller or emitted by the peer. -/
private inductive Direction where
  | inbound
  | outbound
  deriving Repr, DecidableEq, BEq

/-- Which script the peer runs. -/
private inductive Scenario where
  | flow
  | pull
  | push
  /-- An open, empty subscription; the later message is a driver control. -/
  | tryNextOpen
  /-- One delivery queued on the subscription before the caller reads it. -/
  | tryNextQueued
  /-- A subscription the caller withdraws before the read. -/
  | tryNextEnded
  deriving DecidableEq, BEq

/-- One parsed event, in the order the peer learned it.

`ordinal` is monotone across the peer's whole life; `conn` names the accepted
connection.  The command fields are parsed from the frame, and `ack` and
`batch` are parsed from the subject and body respectively. -/
private structure Event where
  ordinal : Nat := 0
  conn : Nat := 0
  direction : Direction
  command : String
  subject : Option String := none
  reply : Option String := none
  sid : Option String := none
  status : Option String := none
  payload : Option String := none
  ack : Option Nats.JetStream.Ack.AckAddress := none
  batch : Option Nat := none
  deriving Repr

/-- What the peer has parsed and which scripted frames it has already sent. -/
private structure PeerState where
  events : List Event := []
  nextOrdinal : Nat := 0
  nextConn : Nat := 0
  subs : List (String × String) := []
  flowWorkSent : Bool := false
  pushFirstSent : Bool := false
  pushSecondSent : Bool := false
  pullDeliveries : Nat := 0
  shutdownSent : Bool := false

/-- A loopback peer that handshakes, parses the caller's commands, and sends
only the frames its scenario scripts. -/
private structure Peer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  mode : Scenario
  state : Std.Mutex PeerState
  sendGate : LeanIn.Task.Sync.Mutex
  /-- The accepted connection, so a try-next control can be sent after a read. -/
  conn : Std.Mutex (Option Runtime.Conn)
  /-- The ordinal-bearing connection id assigned to the accepted connection. -/
  connId : Std.Mutex (Option Nat)
  /-- The last subscription the peer parsed. -/
  lastSub : Std.Mutex (Option (String × String))

/-- Bind a loopback listener; nothing is served until `serve` runs. -/
private def Peer.start (mode : Scenario) : IO Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "the JetStream runtime peer was bound to an IPv6 address")
  let sendGate ← LeanIn.Task.Sync.Mutex.new
  let state ← Std.Mutex.new ({} : PeerState)
  return { listener, port, mode, state, sendGate,
           conn := ← Std.Mutex.new (none : Option Runtime.Conn),
           connId := ← Std.Mutex.new (none : Option Nat),
           lastSub := ← Std.Mutex.new (none : Option (String × String)) }

/-- The peer's parsed state so far. -/
private def Peer.snapshot (p : Peer) : IO PeerState :=
  p.state.atomically do return (← get)

/-- The peer's ordered event record so far. -/
private def Peer.events (p : Peer) : IO (List Event) := do
  let state ← p.snapshot
  return state.events

/-- Append one event, assigning its ordinal and connection. -/
private def Peer.note (p : Peer) (connId : Nat) (event : Event) : IO Unit :=
  p.state.atomically do
    let state ← get
    let recorded := { event with ordinal := state.nextOrdinal, conn := connId }
    set { state with
            nextOrdinal := state.nextOrdinal + 1,
            events := state.events ++ [recorded] }

/-- Append one event on the peer's error channel. -/
private def Peer.record (p : Peer) (connId : Nat) (event : Event) :
    Task.EAsync IO.Error Unit :=
  liftIOAsync (p.note connId event)

/-- Run a peer computation under the one-writer gate. -/
private def gated {α : Type} (gate : LeanIn.Task.Sync.Mutex)
    (computation : Task.EAsync IO.Error α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Mutex.lock gate).step (fun () ctx' =>
      computation.step (fun result ctx'' => do
        LeanIn.Task.Sync.Mutex.unlock gate ctx''.resume
        k result ctx'') ctx') ctx⟩

/-- Send one whole frame under the peer's send gate, reporting a refused write
instead of raising it. -/
private def Peer.sendFrame (p : Peer) (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (bytes : ByteArray) : Task.EAsync IO.Error Bool :=
  gated p.sendGate do
    match ← captureIO (Runtime.Conn.send conn hooks bytes) with
    | .ok () => pure true
    | .error _ => pure false

/-- Shut the peer's write side down after the settlement the scenario names, so
the caller's read observes the end of the subscription. -/
private def Peer.closeAfterSettlement (p : Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (connId : Nat) : Task.EAsync IO.Error Unit := do
  let already ← liftIOAsync (p.state.atomically do
    let state ← get
    if state.shutdownSent then
      return true
    else do
      set { state with shutdownSent := true }
      return false)
  if !already then
    match ← captureIO (Runtime.Conn.shutdown conn hooks) with
    | .ok () => p.record connId { direction := .outbound, command := "SHUTDOWN" }
    | .error _ => p.record connId { direction := .outbound, command := "SHUTDOWN-FAILED" }

/-- A byte payload as text, for a parsed complete payload. -/
private def bytesText (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD ""

/-- The subject of a delivered message as text. -/
private def messageSubject (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.subject.toByteArray).getD ""

/-- The payload of a delivered message as text. -/
private def messagePayload (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.payload.toByteArray).getD ""

/-- Render a `Subscription.tryNext` result, or the failure it reported. -/
private def renderTryNext :
    Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription.TryNextResult → String
  | .error error => s!"the read failed: {error.message}"
  | .ok .empty => "empty"
  | .ok .ended => "ended"
  | .ok (.message message) =>
    s!"message(subject={repr (messageSubject message)}, payload={repr (messagePayload message)})"

/-- One `MSG` frame delivering `payload` on `subject` against `sid`, with the
acknowledgement reply when the script names one. -/
private def serverMsg (subject sid : String) (reply : Option String)
    (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid ++
    (match reply with
     | some reply => " " ++ reply
     | none => "") ++
    " " ++ toString payload.size ++ "\r\n").toUTF8 ++ payload ++ "\r\n".toUTF8

/-- The `PUB` line's subject, reply and declared size. -/
private def pubFields (fields : List String) :
    Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, size] => some (subject, none, size)
  | ["PUB", subject, reply, size] => some (subject, some reply, size)
  | _ => none

/-- The sid the peer parsed for a subject. -/
private def sidOf (subs : List (String × String)) (subject : String) : Option String :=
  (subs.find? (fun pair => pair.1 == subject)).map (fun pair => pair.2)

/-! ## The peer's scripted sends -/

/-- Send the Pull contract's `idx`-th delivery on the reply inbox the fetch
request named, and after the first one send a probe `PING` so the caller's
matching `PONG` shows the delivery was routed. -/
private def Peer.sendPullDelivery (p : Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (connId : Nat) (inbox : String) :
    Task.EAsync IO.Error Unit := do
  let idx ← liftIOAsync (p.state.atomically do
    let state ← get
    let idx := state.pullDeliveries
    set { state with pullDeliveries := idx + 1 }
    return idx)
  if idx > 1 then
    p.record connId { direction := .outbound, command := "SEND-FAILED" }
  else do
    let sid? ← liftIOAsync (p.state.atomically do
      let state ← get
      return sidOf state.subs inbox)
    match sid? with
    | none => p.record connId { direction := .outbound, command := "SEND-FAILED" }
    | some sid => do
      let (ack, payload) :=
        if idx == 0 then (pullAck0, pullPayload0) else (pullAck1, pullPayload1)
      p.record connId { direction := .outbound, command := "MSG",
                        subject := some inbox, sid := some sid,
                        reply := some ack, payload := some payload,
                        ack := Nats.JetStream.Ack.AckAddress.parse? ack }
      let sent ← p.sendFrame hooks conn
        (serverMsg inbox sid (some ack) payload.toUTF8)
      if !sent then
        p.record connId { direction := .outbound, command := "SEND-FAILED" }
      if idx == 0 then do
        p.record connId { direction := .outbound, command := "PING" }
        let sent ← p.sendFrame hooks conn "PING\r\n".toUTF8
        if !sent then
          p.record connId { direction := .outbound, command := "SEND-FAILED" }

/-- Send one whole work delivery on a matching subscription. -/
private def Peer.sendDelivery (p : Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (connId : Nat) (subject sid ack payload : String) :
    Task.EAsync IO.Error Unit := do
  p.record connId { direction := .outbound, command := "MSG",
                    subject := some subject, sid := some sid,
                    reply := some ack, payload := some payload,
                    ack := Nats.JetStream.Ack.AckAddress.parse? ack }
  let sent ← p.sendFrame hooks conn
    (serverMsg subject sid (some ack) payload.toUTF8)
  if !sent then
    p.record connId { direction := .outbound, command := "SEND-FAILED" }

/-- Send one control message on the peer's last parsed subscription.

The open try-next scenario sends this only after the caller's read, so the
peer's ordered record shows the message was emitted after that observation. -/
private def Peer.sendControlMessage (p : Peer) (hooks : Runtime.Hooks)
    (payload : String) : Task.EAsync IO.Error Bool := do
  let conn? ← liftIOAsync (p.conn.atomically do return (← get))
  let connId? ← liftIOAsync (p.connId.atomically do return (← get))
  let subscription? ← liftIOAsync (p.lastSub.atomically do return (← get))
  match conn?, connId?, subscription? with
  | some conn, some connId, some (subject, sid) => do
    p.record connId { direction := .outbound, command := "MSG",
                      subject := some subject, sid := some sid,
                      payload := some payload }
    let sent ← p.sendFrame hooks conn (serverMsg subject sid none payload.toUTF8)
    if !sent then
      p.record connId { direction := .outbound, command := "SEND-FAILED" }
    pure sent
  | _, _, _ => pure false

/-- Take the one-shot boolean that guards a scripted send, so a subscription or
settlement the caller repeats cannot duplicate the script. -/
private def Peer.claimOnce (p : Peer) (already : PeerState → Bool)
    (claim : PeerState → PeerState) : Task.EAsync IO.Error Bool :=
  liftIOAsync (p.state.atomically do
    let state ← get
    if already state then
      return false
    else do
      set (claim state)
      return true)

/-- Run the script a parsed `SUB` selects. -/
private def Peer.onSubscribe (p : Peer) (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (connId : Nat) (subject sid : String) : Task.EAsync IO.Error Unit := do
  match p.mode with
  | .flow =>
    if subject == deliverySubject then do
      let first ← p.claimOnce (fun state => state.flowWorkSent)
        (fun state => { state with flowWorkSent := true })
      if first then
        p.sendDelivery hooks conn connId deliverySubject sid flowWorkAck
          flowWorkPayload
  | .push =>
    if subject == deliverySubject then do
      let first ← p.claimOnce (fun state => state.pushFirstSent)
        (fun state => { state with pushFirstSent := true })
      if first then
        p.sendDelivery hooks conn connId deliverySubject sid pushAck1
          pushWorkPayload
  | .pull => pure ()
  | .tryNextOpen | .tryNextEnded => pure ()
  | .tryNextQueued =>
    if subject == tryNextSubject then do
      p.record connId { direction := .outbound, command := "MSG",
                        subject := some subject, sid := some sid,
                        payload := some tryNextPayload }
      let sent ← p.sendFrame hooks conn
        (serverMsg subject sid none tryNextPayload.toUTF8)
      if !sent then
        p.record connId { direction := .outbound, command := "SEND-FAILED" }
      else do
        p.record connId { direction := .outbound, command := "PING" }
        let sent ← p.sendFrame hooks conn "PING\r\n".toUTF8
        if !sent then
          p.record connId { direction := .outbound, command := "SEND-FAILED" }

/-- Run the script a parsed `PUB` selects. -/
private def Peer.onPublish (p : Peer) (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (connId : Nat) (subject : String) (reply : Option String) (body : ByteArray) :
    Task.EAsync IO.Error Unit := do
  let text := bytesText body
  p.record connId { direction := .inbound, command := "PUB",
                    subject := some subject, reply := reply,
                    payload := some text,
                    ack := Nats.JetStream.Ack.AckAddress.parse? subject,
                    batch := if subject == pullRequestSubject then batchOf text
                             else none }
  match p.mode with
  | .flow =>
    if subject == flowWorkAck && text == "+ACK" then
      p.closeAfterSettlement hooks conn connId
  | .push => do
    if subject == pushAck1 && text == "-NAK" then do
      let second ← p.claimOnce (fun state => state.pushSecondSent)
        (fun state => { state with pushSecondSent := true })
      if second then do
        let sid? ← liftIOAsync (p.state.atomically do
          let state ← get
          return sidOf state.subs deliverySubject)
        match sid? with
        | none => p.record connId { direction := .outbound, command := "SEND-FAILED" }
        | some sid =>
          p.sendDelivery hooks conn connId deliverySubject sid pushAck2 pushWorkPayload
    else if subject == pushAck2 && text == "+ACK" then
      p.closeAfterSettlement hooks conn connId
  | .pull => do
    if subject == pullRequestSubject then
      match reply with
      | none => p.record connId { direction := .outbound, command := "SEND-FAILED" }
      | some inbox => p.sendPullDelivery hooks conn connId inbox
    else if subject == pullAck0 && text == "+ACK" then
      pure ()
    else if subject == pullAck1 && text == "+ACK" then
      p.closeAfterSettlement hooks conn connId
  | .tryNextOpen | .tryNextQueued | .tryNextEnded => pure ()

/-- Consume every complete command and publication the buffer holds, keeping an
incomplete tail for the next read. -/
private partial def Peer.drive (p : Peer) (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (connId : Nat) (buf : ByteArray) : Task.EAsync IO.Error ByteArray := do
  match Nats.Wire.lineEnd? buf with
  | none => pure buf
  | some eol =>
    let rest := buf.extract (eol + 2) buf.size
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => pure ByteArray.empty
    | .ok line =>
      let fields := line.splitOn " "
      if line.startsWith "CONNECT " then
        p.drive hooks conn connId rest
      else if line == "PING" then do
        p.record connId { direction := .inbound, command := "PING" }
        let sent ← p.sendFrame hooks conn "PONG\r\n".toUTF8
        if sent then
          p.record connId { direction := .outbound, command := "PONG" }
        p.drive hooks conn connId rest
      else if line == "PONG" then do
        p.record connId { direction := .inbound, command := "PONG" }
        p.drive hooks conn connId rest
      else
        match fields with
        | ["SUB", subject, sid] => do
          p.record connId { direction := .inbound, command := "SUB",
                            subject := some subject, sid := some sid }
          liftIOAsync (p.state.atomically do
            let state ← get
            set { state with subs := state.subs ++ [(subject, sid)] })
          liftIOAsync (p.lastSub.atomically do set (some (subject, sid)))
          p.onSubscribe hooks conn connId subject sid
          p.drive hooks conn connId rest
        | "UNSUB" :: sid :: _ => do
          p.record connId { direction := .inbound, command := "UNSUB",
                            sid := some sid }
          p.drive hooks conn connId rest
        | _ =>
          match pubFields fields with
          | none => p.drive hooks conn connId rest
          | some (subject, reply, sizeText) =>
            match Nats.Wire.parseNat sizeText with
            | .error _ => pure ByteArray.empty
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => pure ByteArray.empty
              | .ok none => pure buf
              | .ok (some (body, after)) => do
                p.onPublish hooks conn connId subject reply body
                p.drive hooks conn connId after

/-- Read the caller's bytes until the connection ends, keeping an incomplete
command for the next read. -/
private partial def Peer.readLoop (p : Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (connId : Nat) (buf : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match ← captureIO (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => p.record connId { direction := .inbound, command := "EOF-ERROR" }
  | .ok none => p.record connId { direction := .inbound, command := "EOF" }
  | .ok (some bytes) => do
    let rest ← p.drive hooks conn connId (buf ++ bytes)
    p.readLoop hooks conn connId rest

/-- The greeting: a server id, protocol 1, headers, and JetStream, which is what
the client's session and handshake read from `INFO`. -/
private def peerInfoLine : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-jetstream-runtime-peer\",\"server_name\":\
\"transport-leanin-jetstream-runtime-peer\",\"version\":\"2.15.3\",\"proto\":1,\
\"headers\":true,\"max_payload\":1048576,\"jetstream\":true}\r\n").toUTF8

/-- Greet one accepted socket and then parse its commands. -/
private def Peer.serveConnection (p : Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (connId : Nat) : Task.EAsync IO.Error Unit := do
  liftIOAsync (p.conn.atomically do set (some conn))
  liftIOAsync (p.connId.atomically do set (some connId))
  match ← captureIO (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error _ => pure ()
  | .ok () => do
    p.record connId { direction := .outbound, command := "INFO" }
    p.readLoop hooks conn connId ByteArray.empty

/-- **Serve until the runtime stops.** One accept at a time, each connection's
body spawned so the next accept can run while it is open. -/
private partial def Peer.serve (p : Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let connId ← liftIOAsync (p.state.atomically do
    let state ← get
    let id := state.nextConn + 1
    set { state with nextConn := id }
    return id)
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks conn connId)
  p.serve hooks

/-! ## Bounded observation of the peer -/

/-- Wait until the peer's event record satisfies `accept`, at most until the
absolute instant.  A missing observation is `none`, never a setup error. -/
private partial def awaitPeerEventsUntil (clock : Runtime.Clock)
    (events : IO (List Event)) (accept : List Event → Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option (List Event)) := do
  let snapshot ← liftIOAsync events
  if accept snapshot then return some snapshot
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return none
  sleepMs clock 10
  awaitPeerEventsUntil clock events accept deadlineNs

/-- Wait for a peer observation under a millisecond bound. -/
private def awaitPeerEvents (clock : Runtime.Clock) (events : IO (List Event))
    (accept : List Event → Bool) (milliseconds : Nat) :
    Task.EAsync IO.Error (Option (List Event)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + milliseconds * 1000000)
  awaitPeerEventsUntil clock events accept deadline

/-! ## Relation helpers -/

private def beforeOpt (a b : Option Event) : Bool :=
  match a, b with
  | some x, some y => x.conn == y.conn && x.ordinal < y.ordinal
  | _, _ => false

private def sameConn (events : List Event) : Bool :=
  match events with
  | [] => false
  | first :: rest => rest.all (fun other => other.conn == first.conn)

private def inboundEvents (events : List Event) (command : String) : List Event :=
  events.filter (fun (event : Event) => event.direction == .inbound && event.command == command)

private def inboundOn (events : List Event) (command : String) (subject : String) :
    List Event :=
  (inboundEvents events command).filter (fun (event : Event) => event.subject == some subject)

private def inboundOnPayload (events : List Event) (subject payloadText : String) :
    List Event :=
  (inboundOn events "PUB" subject).filter (fun (event : Event) => event.payload == some payloadText)

private def inboundSubject? (events : List Event) (command : String)
    (subject : String) : Option Event :=
  (inboundEvents events command).find? (fun (event : Event) => event.subject == some subject)

private def outboundMsg? (events : List Event) (subject : String) : Option Event :=
  events.find? fun (event : Event) =>
    event.direction == .outbound && event.command == "MSG" &&
      event.subject == some subject

private def workOf (event : Option Event) : Option (String × String) :=
  event.bind fun message => message.payload.bind parseWork

/-- Render a typed client failure. -/
private def renderClientError (error : Nats.Transport.LeanIn.ConnectionError) : String :=
  error.message

/-- Render the Flow entrypoint's result. -/
private def renderFlowOutcome
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure Nats.Transport.LeanIn.ConnectionError)
        Nats.JetStream.Runtime.Flow.Report))) : String :=
  match outcome with
  | none => "still pending at the observation bound"
  | some (.error error) => s!"outer error {error}"
  | some (.ok (.ok report)) => s!"returned with {report.gaps.length} gap(s)"
  | some (.ok (.error failure)) =>
    match failure with
    | .transport error => s!"transport failure {renderClientError error}"
    | .handler message => s!"handler failure {message}"
    | .missingAcknowledgementAddress => "missing acknowledgement address"
    | .stalled timeoutMs => s!"stalled after {timeoutMs} ms"
    | .protocol message => s!"protocol failure {message}"
    | .raised operation message => s!"raised in {operation}: {message}"

/-- Render the Pull entrypoint's result. -/
private def renderPullOutcome
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Pull.Failure Nats.Transport.LeanIn.ConnectionError)
        Nats.JetStream.Runtime.Pull.End))) : String :=
  match outcome with
  | none => "still pending at the observation bound"
  | some (.error error) => s!"outer error {error}"
  | some (.ok (.ok .deadline)) => "returned on the caller's deadline"
  | some (.ok (.ok (.closed cause))) =>
    s!"returned on the transport's end {repr cause}"
  | some (.ok (.error failure)) =>
    match failure with
    | .transport error => s!"transport failure {renderClientError error}"
    | .handler message => s!"handler failure {message}"
    | .protocol message => s!"protocol failure {message}"
    | .raised operation message => s!"raised in {operation}: {message}"
    | .unexpectedStatus _ => "unexpected batch status"

/-- Render the Push entrypoint's result. -/
private def renderPushOutcome
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Push.Failure Nats.Transport.LeanIn.ConnectionError)
        Unit))) : String :=
  match outcome with
  | none => "still pending at the observation bound"
  | some (.error error) => s!"outer error {error}"
  | some (.ok (.ok ())) => "returned cleanly"
  | some (.ok (.error failure)) =>
    match failure with
    | .transport error => s!"transport failure {renderClientError error}"
    | .handler message => s!"handler failure {message}"
    | .missingAcknowledgementAddress => "missing acknowledgement address"

/-! ## C1 — Flow binds the result and the acknowledgement to the work delivery -/

private def flowRelations (events : List Event)
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure Nats.Transport.LeanIn.ConnectionError)
        Nats.JetStream.Runtime.Flow.Report))) : List Relation :=
  let sub := inboundSubject? events "SUB" deliverySubject
  let work := outboundMsg? events deliverySubject
  let parsed := workOf work
  let resultPubs :=
    match parsed with
    | some (reply, _) => inboundOn events "PUB" reply
    | none => []
  let ackPubs := inboundOn events "PUB" flowWorkAck
  let resultHolds :=
    match parsed, resultPubs with
    | some (reply, body), [published] =>
      reply == flowWorkReply &&
        published.payload == some ("push:" ++ body) &&
        published.reply == none
    | _, _ => false
  let orderHolds :=
    match sub, work, resultPubs, ackPubs with
    | some subscription, some message, [published], [acknowledged] =>
      sameConn [subscription, message, published, acknowledged] &&
        subscription.ordinal < message.ordinal &&
        message.ordinal < published.ordinal &&
        published.ordinal < acknowledged.ordinal
    | _, _, _, _ => false
  let ackHolds :=
    match work, ackPubs with
    | some message, [acknowledged] =>
      message.reply == some flowWorkAck &&
        (match message.ack with
         | some address =>
           address.stream == "SERVICE" && address.consumer == "push-worker" &&
             address.streamSeq == 41
         | none => false) &&
        acknowledged.payload == some "+ACK" &&
        acknowledged.subject == some flowWorkAck &&
        sameConn [message, acknowledged]
    | _, _ => false
  [ { name := "flow-result-before-ack"
      holds := resultHolds && orderHolds
      detail := s!"the Flow entrypoint {renderFlowOutcome outcome}; the peer parsed SUB \
{repr (sub.map fun (event : Event) => (event.subject, event.sid))}, the work MSG \
{repr (work.map fun (event : Event) => (event.subject, event.reply, event.payload))}, on its reply \
{repr flowWorkReply} the result PUBs {repr (resultPubs.map fun (event : Event) => (event.subject, event.payload))}, \
and the settlement PUBs {repr (ackPubs.map fun (event : Event) => (event.subject, event.payload))}" },
    { name := "flow-ack-binding"
      holds := ackHolds
      detail := s!"the work MSG's parsed reply {repr (work.bind fun (event : Event) => event.reply)} parsed to \
{repr (flowWorkAck |> Nats.JetStream.Ack.AckAddress.parse?)}; the peer published \
{repr (ackPubs.map fun (event : Event) => (event.subject, event.payload))}" } ]

/-! ## C1d — a Flow heartbeat timeout recovers a message already queued -/

/-- The relations a synchronous-timeout Flow run must satisfy.  The bounded read
loses its take to the test clock's first schedule, so a transport that maps the
timeout straight to `silent` stalls the loop; a transport that rechecks the
subscription before reporting silence hands the queued work to the handler. -/
private def flowTimeoutRelations (events : List Event)
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure Nats.Transport.LeanIn.ConnectionError)
        Nats.JetStream.Runtime.Flow.Report))) : List Relation :=
  let sub := inboundSubject? events "SUB" deliverySubject
  let work := outboundMsg? events deliverySubject
  let parsed := workOf work
  let resultPubs :=
    match parsed with
    | some (reply, _) => inboundOn events "PUB" reply
    | none => []
  let ackPubs := inboundOn events "PUB" flowWorkAck
  let resultHolds :=
    match parsed, resultPubs with
    | some (reply, body), [published] =>
      reply == flowWorkReply &&
        published.payload == some ("push:" ++ body) &&
        published.reply == none
    | _, _ => false
  let orderHolds :=
    match sub, work, resultPubs, ackPubs with
    | some subscription, some message, [published], [acknowledged] =>
      sameConn [subscription, message, published, acknowledged] &&
        subscription.ordinal < message.ordinal &&
        message.ordinal < published.ordinal &&
        published.ordinal < acknowledged.ordinal
    | _, _, _, _ => false
  let ackHolds :=
    match work, ackPubs with
    | some message, [acknowledged] =>
      message.reply == some flowWorkAck &&
        (match message.ack with
         | some address =>
           address.stream == "SERVICE" && address.consumer == "push-worker" &&
             address.streamSeq == 41
         | none => false) &&
        acknowledged.payload == some "+ACK" &&
        acknowledged.subject == some flowWorkAck &&
        sameConn [message, acknowledged]
    | _, _ => false
  let recovered :=
    match outcome with
    | some (.ok (.ok _)) => true
    | _ => false
  [ { name := "c1d-flow-timeout-recovered"
      holds := recovered
      detail := s!"the Flow entrypoint with the synchronous first-schedule clock {renderFlowOutcome outcome}; \
the queued work MSG was {repr (work.map fun (event : Event) => (event.subject, event.reply, event.payload))}" },
    { name := "c1d-flow-result-before-ack"
      holds := resultHolds && orderHolds
      detail := s!"on its reply {repr flowWorkReply} the result PUBs were \
{repr (resultPubs.map fun (event : Event) => (event.subject, event.payload))}; the settlement PUBs were \
{repr (ackPubs.map fun (event : Event) => (event.subject, event.payload))}" },
    { name := "c1d-flow-ack-binding"
      holds := ackHolds
      detail := s!"the work MSG's parsed reply {repr (work.bind fun (event : Event) => event.reply)} parsed to \
{repr (flowWorkAck |> Nats.JetStream.Ack.AckAddress.parse?)}" } ]

/-! ## C2 — Pull binds each fetch, delivery, result and settlement in order -/

private def pullRelations (events : List Event) (pongSeen : Bool)
    (entrySeen : Bool)
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Pull.Failure Nats.Transport.LeanIn.ConnectionError)
        Nats.JetStream.Runtime.Pull.End))) : List Relation :=
  let requests := inboundOn events "PUB" pullRequestSubject
  let requestOf (inbox : String) : Option Event :=
    requests.find? fun (event : Event) => event.reply == some inbox
  let subOf (inbox : String) : Option Event :=
    inboundSubject? events "SUB" inbox
  let deliveryOf (inbox : String) : Option Event :=
    outboundMsg? events inbox
  let bindingHolds :=
    match subOf pullInbox0, subOf pullInbox1, requestOf pullInbox0,
        requestOf pullInbox1, deliveryOf pullInbox0, deliveryOf pullInbox1 with
    | some sub0, some sub1, some request0, some request1, some delivery0, some delivery1 =>
      request0.batch == some 1 && request1.batch == some 1 &&
        delivery0.subject == some pullInbox0 && delivery1.subject == some pullInbox1 &&
        delivery0.sid == sub0.sid && delivery1.sid == sub1.sid &&
        delivery0.ack.isSome && delivery1.ack.isSome
    | _, _, _, _, _, _ => false
  let firstAck :=
    inboundOnPayload events pullAck0 "+ACK"
  let windowHolds :=
    match requestOf pullInbox0, requestOf pullInbox1, firstAck with
    | some request0, some request1, [ack0] =>
      ack0.subject == some pullAck0 &&
        request0.ordinal < ack0.ordinal && ack0.ordinal < request1.ordinal &&
        (requests.filter (fun request => request.ordinal < ack0.ordinal)).map
          (fun request => request.ordinal) == [request0.ordinal]
    | _, _, _ => false
  let settleOf (parsed : Option (String × String)) (ackSubject : String) :
      Option (Event × Event) :=
    match parsed with
    | none => none
    | some (reply, body) =>
      match inboundOnPayload events reply ("pull:" ++ body),
          inboundOnPayload events ackSubject "+ACK" with
      | [published], [acknowledged] => some (published, acknowledged)
      | _, _ => none
  let settlement0 := settleOf (workOf (deliveryOf pullInbox0)) pullAck0
  let settlement1 := settleOf (workOf (deliveryOf pullInbox1)) pullAck1
  let orderHolds :=
    match subOf pullInbox0, requestOf pullInbox0, deliveryOf pullInbox0, settlement0,
        requestOf pullInbox1, deliveryOf pullInbox1, settlement1 with
    | some sub0, some request0, some delivery0, some (published0, acknowledged0),
        some request1, some delivery1, some (published1, acknowledged1) =>
      delivery0.reply == some pullAck0 && delivery1.reply == some pullAck1 &&
        sameConn [sub0, request0, delivery0, published0, acknowledged0,
                  request1, delivery1, published1, acknowledged1] &&
        sub0.ordinal < request0.ordinal &&
        request0.ordinal < delivery0.ordinal &&
        delivery0.ordinal < published0.ordinal &&
        published0.ordinal < acknowledged0.ordinal &&
        acknowledged0.ordinal < request1.ordinal &&
        request1.ordinal < delivery1.ordinal &&
        delivery1.ordinal < published1.ordinal &&
        published1.ordinal < acknowledged1.ordinal
    | _, _, _, _, _, _, _ => false
  [ { name := "pull-fetch-binding"
      holds := bindingHolds
      detail := s!"the peer parsed fetches on {repr (requests.map fun (event : Event) => (event.subject, event.reply, event.batch))}, \
the SUBs {repr ((inboundEvents events "SUB").map fun (event : Event) => (event.subject, event.sid))}, and the \
deliveries {repr ([deliveryOf pullInbox0, deliveryOf pullInbox1].map (Option.map fun (event : Event) => (event.subject, event.sid, event.reply)))}; \
the expected reply inboxes are {repr [pullInbox0, pullInbox1]}" },
    { name := "pull-window-order"
      holds := windowHolds
      detail := s!"the first delivery's +ACK was {repr (firstAck.map fun (event : Event) => (event.subject, event.payload, event.ordinal))}; \
the two fetch requests were {repr (requests.map fun (event : Event) => event.ordinal)}; the second request is the \
same-run positive control for the second fetch" },
    { name := "pull-result-settlement-order"
      holds := orderHolds
      detail := s!"the Pull entrypoint {renderPullOutcome outcome}; the probe PONG was observed: {pongSeen}; \
the first handler reported entry: {entrySeen}; the settlement pairs were {repr [settlement0, settlement1]}" } ]

/-! ## C3 — Push refuses the first result, retries, and publishes once -/

private def pushRelations (events : List Event)
    (outcome : Option (Except IO.Error
      (Except (Nats.JetStream.Runtime.Push.Failure Nats.Transport.LeanIn.ConnectionError)
        Unit))) : List Relation :=
  let delivery1 :=
    events.find? fun (event : Event) =>
      event.direction == .outbound && event.command == "MSG" &&
        event.subject == some deliverySubject && event.reply == some pushAck1
  let delivery2 :=
    events.find? fun (event : Event) =>
      event.direction == .outbound && event.command == "MSG" &&
        event.subject == some deliverySubject && event.reply == some pushAck2
  let naks := inboundOnPayload events pushAck1 "-NAK"
  let firstNakHolds :=
    match delivery1, naks with
    | some first, [nak] =>
      nak.payload == some "-NAK" && nak.subject == some pushAck1 &&
        beforeOpt (some first) (some nak)
    | _, _ => false
  let redeliveryHolds :=
    match delivery1, delivery2, naks with
    | some first, some second, [nak] =>
      (match first.ack, second.ack with
       | some address1, some address2 =>
         address1.stream == "SERVICE" && address1.consumer == "push-worker" &&
           address1.streamSeq == pushStreamSeq &&
           address2.consumer == address1.consumer &&
           address2.streamSeq == address1.streamSeq
       | _, _ => false) &&
        beforeOpt (some first) (some nak) && beforeOpt (some nak) (some second)
    | _, _, _ => false
  let retryResults :=
    match workOf delivery2 with
    | some (reply, body) => inboundOnPayload events reply ("push:" ++ body)
    | none => []
  let retryAcks := inboundOnPayload events pushAck2 "+ACK"
  let retryHolds :=
    match workOf delivery2, retryResults, retryAcks, delivery2 with
    | some (reply, body), [published], [acknowledged], some second =>
      published.subject == some reply &&
        published.payload == some ("push:" ++ body) &&
        acknowledged.payload == some "+ACK" &&
        acknowledged.subject == some pushAck2 &&
        second.ordinal < published.ordinal &&
        published.ordinal < acknowledged.ordinal &&
        sameConn [second, published, acknowledged]
    | _, _, _, _ => false
  let beforeRetry :=
    match delivery2 with
    | some second => retryResults.filter
        fun (event : Event) => event.ordinal < second.ordinal
    | none => []
  let afterRetry :=
    match delivery2 with
    | some second => retryResults.filter
        fun (event : Event) => second.ordinal < event.ordinal
    | none => []
  let noResultHolds := retryResults.length == 1 && beforeRetry.isEmpty
  [ { name := "push-first-nak"
      holds := firstNakHolds
      detail := s!"the first delivery was {repr (delivery1.map fun (event : Event) => (event.subject, event.reply, event.payload))}; \
the peer parsed -NAK PUBs {repr (naks.map fun (event : Event) => (event.subject, event.payload, event.ordinal))}" },
    { name := "push-redelivery-binding"
      holds := redeliveryHolds
      detail := s!"the first delivery's acknowledgement address parsed to {repr (pushAck1 |> Nats.JetStream.Ack.AckAddress.parse?)} \
and the retry's to {repr (pushAck2 |> Nats.JetStream.Ack.AckAddress.parse?)}; \
the retry MSG was {repr (delivery2.map fun (event : Event) => (event.subject, event.reply, event.ordinal))}" },
    { name := "push-retry-result-before-ack"
      holds := retryHolds
      detail := s!"the Push entrypoint {renderPushOutcome outcome}; the retry's parsed payload was \
{repr (workOf delivery2)}; the exact result PUBs matching that reply and push: body after delivery 2 were \
{repr (afterRetry.map fun (event : Event) => (event.subject, event.payload, event.ordinal))} \
and retry +ACKs {repr (retryAcks.map fun (event : Event) => (event.subject, event.payload))}" },
    { name := "push-no-result-before-retry"
      holds := noResultHolds
      detail := s!"the retry's exact result PUB is the positive control: {retryResults.length == 1}; \
the exact result PUBs after delivery 2 were {repr (afterRetry.map fun (event : Event) => (event.subject, event.payload, event.ordinal))}; \
the matching result PUBs before the retry delivery were {repr (beforeRetry.map fun (event : Event) => (event.subject, event.payload, event.ordinal))}" } ]

/-! ## Scenario bodies -/

/-- C1: one public `Flow.run` over one client and one controlled peer. -/
private def flowBody {cap : Nat} (peer : Peer)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := "l6flow" }
  let handle : Runtime.Handle Task.Item cap := Runtime.handle executor
  let pool ← liftIOAsync (Runtime.BlockingPool.new 2)
  let handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome :=
    fun message _ => do
      match parseWork (bytesText message.payload.toByteArray) with
      | some (reply, body) =>
        match ← publishText handle client reply ("push:" ++ body) with
        | .ok () => pure .ack
        | .error _ => pure .nak
      | none => pure .nak
  let config : Nats.JetStream.Runtime.Flow.Config :=
    { push :=
        { delivery :=
            { ackPolicy := .explicit, ackWait := 30000,
              maxDeliver := none, maxAckPending := none },
          subject := deliverySubject },
      heartbeatTimeoutMs := some 5000,
      orderedFrom := none }
  let runHandle ← Task.MonadAsync.spawn
    (Nats.Transport.LeanIn.JetStreamRuntime.Flow.run handle pool client config handler)
  let outcome ← awaitTask clock 20000 runHandle
  let state ← liftIOAsync peer.snapshot
  if outcome.isSome then
    liftIOAsync (Runtime.BlockingPool.shutdownAndWait pool)
  else
    liftIOAsync (Runtime.BlockingPool.shutdown pool)
  return flowRelations state.events outcome

/-- The test clock the timeout-recovery contract installs: its first `schedule`
fires synchronously and later scheduled reads are left unfired.  `withTimeout`
enqueues the take before it arms this first schedule, so the take is cancelled
while the already queued message stays in the mailbox for the transport's
recheck; a later read is not given a second artificial timeout. -/
private def synchronousFirstScheduleClock : IO Runtime.Clock := do
  let fired ← IO.mkRef false
  pure
    { now := pure 0
      sleep := fun _ => Task.Async.ofIO (pure ())
      schedule := fun _ _ fire => do
        let first ← fired.modifyGet fun already => (!already, true)
        if first then fire else pure ()
      scheduleCancel := fun _ _ _ _ => pure (pure ())
      swept := false }

/-- C1d: one Flow run through the supplied clock seam, with the peer queueing a
work delivery after `SUB` and answering the core flush's `PING` with `PONG`. -/
private def flowTimeoutBody {cap : Nat} (peer : Peer)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := "l6flowtimeout",
      allowReconnect := false }
  let handle : Runtime.Handle Task.Item cap := Runtime.handle executor
  let pool ← liftIOAsync (Runtime.BlockingPool.new 2)
  let handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome :=
    fun message _ => do
      match parseWork (bytesText message.payload.toByteArray) with
      | some (reply, body) =>
        match ← publishText handle client reply ("push:" ++ body) with
        | .ok () => pure .ack
        | .error _ => pure .nak
      | none => pure .nak
  let config : Nats.JetStream.Runtime.Flow.Config :=
    { push :=
        { delivery :=
            { ackPolicy := .explicit, ackWait := 30000,
              maxDeliver := none, maxAckPending := none },
          subject := deliverySubject },
      heartbeatTimeoutMs := some 5000,
      orderedFrom := none }
  let timeoutClock ← liftIOAsync synchronousFirstScheduleClock
  let runHandle ← Task.MonadAsync.spawn
    (Nats.Transport.LeanIn.JetStreamRuntime.Testing.runFlowWithClock
      timeoutClock (pure 0) handle pool client config handler)
  let outcome ← awaitTask clock 20000 runHandle
  let state ← liftIOAsync peer.snapshot
  if outcome.isSome then
    liftIOAsync (Runtime.BlockingPool.shutdownAndWait pool)
  else
    liftIOAsync (Runtime.BlockingPool.shutdown pool)
  return flowTimeoutRelations state.events outcome

/-- C2: one public `Pull.run` over one client and one controlled peer, with the
first handler released only after the peer's probe `PING` is answered. -/
private def pullBody {cap : Nat} (peer : Peer)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := pullInboxId }
  let handle : Runtime.Handle Task.Item cap := Runtime.handle executor
  let pool ← liftIOAsync (Runtime.BlockingPool.new 2)
  let gate ← liftIOAsync (IO.Promise.new (α := Unit))
  let entry ← liftIOAsync (IO.mkRef false)
  let handlerCount ← liftIOAsync (IO.mkRef 0)
  let handler : Nats.JetStream.Ack.AckAddress → Nats.Msg →
      IO Nats.JetStream.Runtime.Pull.Outcome :=
    fun _ message => do
      let ordinal ← handlerCount.modifyGet fun count => (count, count + 1)
      if ordinal == 0 then do
        entry.set true
        let _ ← IO.wait (IO.Promise.result? gate)
        pure ()
      match parseWork (bytesText message.payload.toByteArray) with
      | some (reply, body) =>
        match ← publishText handle client reply ("pull:" ++ body) with
        | .ok () => pure .ack
        | .error _ => pure .nak
      | none => pure .nak
  let started ← liftIOAsync IO.monoMsNow
  let config : Nats.JetStream.Runtime.Pull.Config :=
    { delivery :=
        { ackPolicy := .explicit, ackWait := 30000,
          maxDeliver := none, maxAckPending := none },
      window := 1,
      deadlineMs := started + 5000 }
  let runHandle ← Task.MonadAsync.spawn
    (Nats.Transport.LeanIn.JetStreamRuntime.Pull.run handle pool client
      pullStream pullConsumer config handler)
  let probe ← awaitPeerEvents clock peer.events
    (fun events => events.any fun (event : Event) =>
      event.direction == .inbound && event.command == "PONG") 2000
  liftIOAsync (IO.Promise.resolve () gate)
  let entrySeen ← liftIOAsync entry.get
  let outcome ← awaitTask clock 20000 runHandle
  let state ← liftIOAsync peer.snapshot
  if outcome.isSome then
    liftIOAsync (Runtime.BlockingPool.shutdownAndWait pool)
  else
    liftIOAsync (Runtime.BlockingPool.shutdown pool)
  return pullRelations state.events probe.isSome entrySeen outcome

/-- C3: one public `Push.run` over one client and one controlled peer. -/
private def pushBody {cap : Nat} (peer : Peer)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := "l6push",
      allowReconnect := false }
  let handle : Runtime.Handle Task.Item cap := Runtime.handle executor
  let pool ← liftIOAsync (Runtime.BlockingPool.new 2)
  let failed ← liftIOAsync (IO.mkRef false)
  let publisher : String → ByteArray →
      IO (Except Nats.Transport.LeanIn.ConnectionError Unit) :=
    fun reply payload => do
      let refused ← failed.get
      if refused then
        runClientIO handle
          (Nats.Transport.LeanIn.Client.publish client reply payload)
      else do
        failed.set true
        pure (.error (.command (.connection
          "the test-only fault publisher refused the result before its PUB")))
  let handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome :=
    fun message _ => do
      match parseWork (bytesText message.payload.toByteArray) with
      | some (reply, body) =>
        match ← publisher reply ("push:" ++ body).toUTF8 with
        | .ok () => pure .ack
        | .error _ => pure .nak
      | none => pure .nak
  let config : Nats.JetStream.Runtime.Push.Config :=
    { delivery :=
        { ackPolicy := .explicit, ackWait := 30000,
          maxDeliver := none, maxAckPending := none },
      subject := deliverySubject }
  let runHandle ← Task.MonadAsync.spawn
    (Nats.Transport.LeanIn.JetStreamRuntime.Push.run handle pool client config handler)
  let outcome ← awaitTask clock 20000 runHandle
  let state ← liftIOAsync peer.snapshot
  if outcome.isSome then
    liftIOAsync (Runtime.BlockingPool.shutdownAndWait pool)
  else
    liftIOAsync (Runtime.BlockingPool.shutdown pool)
  return pushRelations state.events outcome

/-! ## C1a-C1c — the nonblocking public subscription read -/

/-- One application caller's public `Subscription.tryNext` over one client and
one loopback controlled peer.

`tryNextOpen` sends its later message only after the read, so the peer's
ordered record shows the message was emitted after the observation.  The
queued and ended scripts establish their Given before the single read. -/
private def tryNextBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (mode : Scenario) :
    Task.EAsync IO.Error (List Relation) := do
  let peer ← liftIOAsync (Peer.start mode)
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := "l6try" }
  let subscription ←
    match ← captureClient
        (Nats.Transport.LeanIn.Client.subscribe client tryNextSubject) with
    | .ok subscription => pure subscription
    | .error error =>
      throw (IO.userError s!"the public Client.subscribe failed: {error.message}")
  let subscribed ← awaitPeerEvents clock peer.events
    (fun events => (inboundSubject? events "SUB" tryNextSubject).isSome) 2000
  match mode with
  | .tryNextQueued =>
    let _ ← awaitPeerEvents clock peer.events
      (fun events => (inboundEvents events "PONG").length >= 1) 2000
  | .tryNextEnded =>
    match ← captureClient
        (Nats.Transport.LeanIn.Client.unsubscribe client subscription) with
    | .ok () => pure ()
    | .error error =>
      throw (IO.userError s!"the public Client.unsubscribe failed: {error.message}")
    let _ ← awaitPeerEvents clock peer.events
      (fun events =>
        (inboundEvents events "UNSUB").any
          (fun (event : Event) => event.sid == some subscription.sid)) 2000
  | _ => pure ()
  let reads ←
    if mode == .tryNextEnded then do
      let first ← captureClient (Nats.Transport.LeanIn.Subscription.tryNext subscription)
      let second ← captureClient (Nats.Transport.LeanIn.Subscription.tryNext subscription)
      pure [first, second]
    else do
      let only ← captureClient (Nats.Transport.LeanIn.Subscription.tryNext subscription)
      pure [only]
  let controlSent ←
    if mode == .tryNextOpen then do
      let sent ← peer.sendControlMessage hooks tryNextLaterPayload
      let observed ← awaitPeerEvents clock peer.events
        (fun events =>
          (outboundMsg? events tryNextSubject).any
            (fun (event : Event) => event.payload == some tryNextLaterPayload)) 2000
      pure (sent && observed.isSome)
    else pure false
  let state ← liftIOAsync peer.snapshot
  let subEvent := subscribed.bind
    (fun events => inboundSubject? events "SUB" tryNextSubject)
  match mode with
  | .tryNextOpen =>
    let control := outboundMsg? state.events tryNextSubject
    let observedEmpty :=
      match reads with
      | [read] => (match read with
        | .ok .empty => true
        | _ => false)
      | _ => false
    let sameSubject :=
      match subEvent, control with
      | some subscriptionEvent, some message => message.subject == subscriptionEvent.subject
      | _, _ => false
    let sameSid :=
      match subEvent, control with
      | some subscriptionEvent, some message => message.sid == subscriptionEvent.sid
      | _, _ => false
    let samePayload :=
      match control with
      | some message => message.payload == some tryNextLaterPayload
      | none => false
    let sameConnection :=
      match subEvent, control with
      | some subscriptionEvent, some message => sameConn [subscriptionEvent, message]
      | _, _ => false
    let orderedAfterRead :=
      match subEvent, control with
      | some subscriptionEvent, some message => subscriptionEvent.ordinal < message.ordinal
      | _, _ => false
    let holds :=
      controlSent && observedEmpty && sameSubject && sameSid && samePayload &&
        sameConnection && orderedAfterRead
    pure
      [ { name := "c1a-try-next-empty"
          holds := holds
          detail := s!"the reads were {repr (reads.map renderTryNext)}; the SUB sid \
{repr (subEvent.map fun (event : Event) => event.sid)} and the control MSG sid \
{repr (control.map fun (event : Event) => event.sid)}; .empty {observedEmpty}, same subject {sameSubject}, \
same sid {sameSid}, same payload {samePayload}, same connection {sameConnection}, ordered after the read \
{orderedAfterRead}; the control was {repr (control.map fun (event : Event) => (event.subject, event.sid, event.payload, event.ordinal))}" } ]
  | .tryNextQueued =>
    let delivery := outboundMsg? state.events tryNextSubject
    let holds :=
      match reads, delivery, subEvent with
      | [read], some event, some subscriptionEvent =>
        (match read with
         | .ok (.message message) =>
           messageSubject message == tryNextSubject &&
             messagePayload message == tryNextPayload
         | _ => false) &&
          event.subject == some tryNextSubject &&
          event.sid == some subscription.sid &&
          event.payload == some tryNextPayload &&
          sameConn [subscriptionEvent, event]
      | _, _, _ => false
    pure
      [ { name := "c1b-try-next-message"
          holds := holds
          detail := s!"the read returned {repr (reads.map renderTryNext)} for subscription sid {repr subscription.sid}; \
the peer's parsed delivery was \
{repr (delivery.map fun (event : Event) => (event.subject, event.sid, event.payload))}" } ]
  | .tryNextEnded =>
    let unsubscribed := (inboundEvents state.events "UNSUB").find?
      (fun (event : Event) => event.sid == some subscription.sid)
    let holds :=
      match reads, subEvent, unsubscribed with
      | [first, second], some subscriptionEvent, some withdrawn =>
        (match first, second with
         | .ok .ended, .ok .ended => true
         | _, _ => false) &&
          sameConn [subscriptionEvent, withdrawn] &&
          withdrawn.sid == some subscription.sid
      | _, _, _ => false
    pure
      [ { name := "c1c-try-next-ended"
          holds := holds
          detail := s!"the two reads returned {repr (reads.map renderTryNext)} for subscription sid {repr subscription.sid}; \
the peer parsed UNSUB {repr (unsubscribed.map fun (event : Event) => (event.sid, event.ordinal))}" } ]
  | _ => pure []

/-! ## The broker fixture

`nats-server` 2.15.3 with JetStream and a temporary store is the real server the
`broker` selector handshakes with.  Its debug/trace log names each accepted
connection and every command and payload it parsed, so a relation is bound to
the broker's own record rather than to a scripted peer. -/

/-- The broker version every broker observation is pinned to. -/
private def pinnedBrokerVersion : String := "nats-server: v2.15.3"

/-- A running broker, its log and the way to stop it. -/
private structure Broker where
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The server's debug/trace log. -/
  log : IO String
  /-- Stop the server and reap the child. Idempotent. -/
  stop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def isAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- The port in the first URL that begins with `marker`, from a ports file. -/
private def portAfter (ports marker : String) : Option UInt16 :=
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isAsciiDigit
    match (String.ofList digits).toNat? with
    | some port => if port < 65536 then some port.toUInt16 else none
    | none => none
  | _ => none

/-- The server configuration: one loopback listener, debug/trace, and a
JetStream store under the run's temporary directory. -/
private def brokerConfiguration (storeDir logFile : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
    "log_file: \"" ++ logFile.toString ++ "\"\n" ++
    "jetstream {\n  store_dir: \"" ++ storeDir.toString ++ "\"\n}\n"

/-- The broker log content for a timeout diagnostic; unreadable logs are named. -/
private def readLogForTimeout (logFile : System.FilePath) : IO String := do
  try
    IO.FS.readFile logFile
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => pure s!"<cannot read broker log {logFile}: {error}>"

/-- Wait for the server's ports file, then read the plaintext port from it. A
present-but-partial ports file is retried until the deadline; a timeout reports
the ports file content and the broker log. -/
private partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (logFile : System.FilePath) (child : IO.Process.Child cfg) (marker : String) :
    Nat → IO UInt16
  | 0 => do
    let logText ← readLogForTimeout logFile
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL within the \
deadline: {ports}\nbroker log:\n{logText}")
    | none =>
      throw (IO.userError s!"nats-server did not write a ports file within the deadline\n\
broker log:\n{logText}")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portAfter ports marker with
      | some port => return port
      | none =>
        match ← child.tryWait with
        | some code =>
          throw (IO.userError s!"nats-server exited with status {code} before writing a \
{marker} URL in its ports file: {ports}")
        | none =>
          IO.sleep 20
          waitForPort directory logFile child marker fuel
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        waitForPort directory logFile child marker fuel

/-- Whether the broker binary is the pinned 2.15.3 build.  A different or
missing binary is a setup failure, never a behavior red. -/
private def checkBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"JETSTREAM|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == pinnedBrokerVersion then return true
  IO.eprintln s!"JETSTREAM|setup|nats-server reports {version}; the scenario is pinned to \
{pinnedBrokerVersion}"
  return false

/-- Run `action` against a freshly started JetStream broker, and stop the broker
afterwards however the action ends. -/
private def withBroker {α : Type} (action : Broker → IO α) : IO α := do
  unless ← checkBrokerVersion do
    throw (IO.userError "the pinned nats-server is not available")
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let storeDir := directory / "store"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (brokerConfiguration storeDir logFile)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "-js", "-DV",
                  "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    -- Poll the broker's exit at 50 ms intervals for at most `budget` sleeps, so
    -- cleanup never waits on a child that has not exited.
    let awaitExit (budget : Nat) : IO Bool := do
      let rec poll (remaining : Nat) : IO Bool := do
        match remaining with
        | 0 => return (← child.tryWait).isSome
        | n + 1 => do
          if (← child.tryWait).isSome then return true
          IO.sleep 50
          poll n
      poll budget
    let stop : IO Unit := do
      if ← stopped.get then return ()
      let exited ←
        if ← awaitExit 0 then pure true
        else do
          child.kill
          if ← awaitExit 40 then pure true
          else do
            let forced ←
              try
                some <$> IO.Process.output
                  { cmd := "kill", args := #["-9", toString child.pid] }
              catch error => do
                unless ← awaitExit 0 do
                  throw <| IO.userError s!"cannot force-kill the broker (pid {child.pid}) \
during cleanup: {error}"
                pure none
            match forced with
            | none => pure true
            | some signal => do
              unless signal.exitCode == 0 do
                unless ← awaitExit 0 do
                  throw <| IO.userError s!"force-killing the broker (pid {child.pid}) \
during cleanup exited {signal.exitCode}: {signal.stderr.trimAscii}"
              awaitExit 100
      unless exited do
        throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
      stopped.set true
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child "nats://127.0.0.1:" 1500
      action { port, log, stop }
    finally
      stop

/-! ## The broker's protocol trace -/

/-- One trace line, with its position, connection id and protocol text. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String
  deriving Repr

/-- Drop the quoted client tag a server line carries after the connection id. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace's lines, each bound to its position and connection id. -/
private def traceRows (trace : String) : List TraceRow :=
  let rec go (ordinal : Nat) : List String → List TraceRow
    | [] => []
    | line :: rest =>
      match line.splitOn " - cid:" with
      | _ :: afterCid :: _ =>
        match afterCid.splitOn " - " with
        | cidText :: tail =>
          match cidText.toNat? with
          | some cid =>
            { ordinal, cid, text := dropClientTag (String.intercalate " - " tail) } ::
              go (ordinal + 1) rest
          | none => go (ordinal + 1) rest
        | [] => go (ordinal + 1) rest
      | _ => go (ordinal + 1) rest
  go 0 (trace.splitOn "\n")

/-- The trace lines of one connection, in emission order. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The subject and sid of a traced `SUB`. -/
private def subBinding? (text : String) : Option (String × String) :=
  match text.dropPrefix? "<<- [SUB " with
  | none => none
  | some inner =>
    match inner.dropSuffix? "]" with
    | none => none
    | some inner =>
      match inner.toString.splitOn " " with
      | [subject, sid] => some (subject, sid)
      | _ => none

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  subject : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  subject : String
  sid : String
  reply : Option String
  deriving Repr

/-- One inbound publication, with its position, connection and paired payload
row. -/
private structure InboundEntry where
  ordinal : Nat
  cid : Nat
  publication : InboundPublication
  body : Option String
  deriving Repr

/-- One outbound message, with its position, connection and paired payload
row. -/
private structure OutboundEntry where
  ordinal : Nat
  cid : Nat
  message : OutboundMessage
  body : Option String
  deriving Repr

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The inbound `PUB` or `HPUB` a trace row records, when it records one. -/
private def inboundPublication? (text : String) : Option InboundPublication :=
  match text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, size] =>
        match size.toNat? with
        | some size => some { subject, reply := none, headerSize := none, totalSize := size }
        | none => none
      | [subject, reply, size] =>
        match size.toNat? with
        | some size => some { subject, reply := some reply, headerSize := none, totalSize := size }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some header, some total =>
            some { subject, reply := none, headerSize := some header, totalSize := total }
          | _, _ => none
        | [subject, reply, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some header, some total =>
            some { subject, reply := some reply, headerSize := some header, totalSize := total }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := none }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := some reply }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "->> [HMSG " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, sid, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some _, some _ => some { subject, sid, reply := none }
          | _, _ => none
        | [subject, sid, reply, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some _, some _ => some { subject, sid, reply := some reply }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a `MSG_PAYLOAD` trace row records, as the JSON array's first
element. -/
private def payloadText? (text : String) : Option String :=
  let payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none

/-- Every inbound publication the trace records, paired with the payload row
that follows it on the same connection. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  let cids := rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []
  cids.flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          match rest with
          | payload :: _ =>
            { ordinal := header.ordinal, cid, publication, body := payloadText? payload.text } ::
              collect rest
          | [] => [{ ordinal := header.ordinal, cid, publication, body := none }]
        | none => collect rest
    collect (rowsFor rows cid)

/-- Every outbound message the trace records, paired with the payload row that
follows it on the same connection. -/
private def outboundEntries (rows : List TraceRow) : List OutboundEntry :=
  let cids := rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []
  cids.flatMap fun cid =>
    let rec collect : List TraceRow → List OutboundEntry
      | [] => []
      | header :: rest =>
        match outboundMessage? header.text with
        | some message =>
          match rest with
          | payload :: _ =>
            { ordinal := header.ordinal, cid, message, body := payloadText? payload.text } ::
              collect rest
          | [] => [{ ordinal := header.ordinal, cid, message, body := none }]
        | none => collect rest
    collect (rowsFor rows cid)

/-! ## Bounded trace and consumer observations -/

/-- Whether a spawned task has produced its value. -/
private def taskDone {α : Type} (task : Task.Task α) : IO Bool := do
  return (← Task.Join.value? task.cell).isSome

/-- Poll the broker's trace until `ready` holds, the run has completed, or the
absolute instant passes.  Nothing is raised; the last read is returned. -/
private partial def c4PollTraceUntil (clock : Runtime.Clock) (broker : Broker)
    (ready : List TraceRow → Bool) (done : IO Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (List TraceRow) := do
  let rows := traceRows (← liftIOAsync broker.log)
  if ready rows then return rows
  if ← liftIOAsync done then return rows
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return rows
  sleepMs clock 10
  c4PollTraceUntil clock broker ready done deadlineNs

/-- Poll the trace under a millisecond bound on the installed clock. -/
private def c4PollTrace (clock : Runtime.Clock) (broker : Broker)
    (ready : List TraceRow → Bool) (done : IO Bool) (milliseconds : Nat) :
    Task.EAsync IO.Error (List TraceRow) := do
  let deadline ← liftIOAsync (do return (← clock.now) + milliseconds * 1000000)
  c4PollTraceUntil clock broker ready done deadline

/-! ## JetStream administration through the public client -/

/-- Send one administration request and return the answer's text. -/
private def c4Exchange (client : Nats.Transport.LeanIn.Client) (subject : String)
    (body : String) : Task.EAsync IO.Error (Except String String) := do
  match ← captureClient
      (Nats.Transport.LeanIn.Client.request client subject body.toUTF8 (some 5000) none) with
  | .error error => pure (.error s!"the request on {subject} was refused: {error.message}")
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | some text => pure (.ok text)
    | none => pure (.error s!"the answer on {subject} is not UTF-8 text")
  | .ok (.error reason) => pure (.error s!"no answer on {subject}: {repr reason}")

/-- The stream the broker-backed contracts store work on. -/
private def c4StreamName : String := "SERVICE"

/-- Create the `SERVICE` stream for `service.work.>`, through the public
client's request operation and the server's stream-create API. -/
private def c4CreateStream (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error Unit := do
  let config : Nats.JetStream.StreamConfig :=
    { name := c4StreamName
      subjects := #["service.work.>"]
      retention := .limits
      storage := .memory
      max_consumers := -1
      max_msgs := -1
      max_msgs_per_subject := -1
      max_bytes := -1
      max_age := 0
      max_msg_size := -1
      discard := .old
      num_replicas := 1
      no_ack := false
      duplicate_window := 0 }
  let request ←
    match Nats.JetStream.Api.Stream.CreateRequest.make? c4StreamName config with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"the stream request is invalid: {message}")
  match ← c4Exchange client request.subject
      (Nats.JetStream.Api.Stream.CreateRequest.body request).compress with
  | .error message => throw (IO.userError s!"the stream-create request failed: {message}")
  | .ok text =>
    match Nats.JetStream.Api.Stream.CreateResult.ofJsonString? text with
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      throw (IO.userError s!"the server refused to create stream {c4StreamName}: {repr apiError}")
    | .error message =>
      throw (IO.userError s!"the stream-create response is not a create result: {message}")

/-- One durable consumer's configuration: explicit acknowledgement, delivery
from the beginning, a 30-second acknowledgement wait, and the mode's filter,
delivery subject and pull bound. -/
private def c4ConsumerConfig (name filterSubject : String)
    (deliverSubject : Option String) (maxWaiting : Option Int) :
    Nats.JetStream.ConsumerConfig :=
  { name := some name
    durable_name := some name
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := some 30000000000
    max_deliver := none
    replay_policy := .instant
    filter_subject := some filterSubject
    deliver_subject := deliverSubject
    deliver_group := none
    max_ack_pending := none
    max_waiting := maxWaiting }

/-- Create one durable consumer on `SERVICE` through the public client's
request operation and the server's consumer-create API. -/
private def c4CreateConsumer (client : Nats.Transport.LeanIn.Client)
    (name : String) (config : Nats.JetStream.ConsumerConfig) :
    Task.EAsync IO.Error Unit := do
  let request ←
    match Nats.JetStream.Api.Consumer.CreateRequest.make?
        c4StreamName name c4StreamName config with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"the {name} consumer request is invalid: {message}")
  match ← c4Exchange client request.subject
      (Nats.JetStream.Api.Consumer.CreateRequest.body request).compress with
  | .error message => throw (IO.userError s!"the {name} consumer-create request failed: {message}")
  | .ok text =>
    match Nats.JetStream.Api.Consumer.CreateResult.ofJsonString? text with
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      throw (IO.userError s!"the server refused to create consumer {name}: {repr apiError}")
    | .error message =>
      throw (IO.userError s!"the {name} consumer-create response is not a create result: {message}")

/-- Query one consumer's description, naming what failed. -/
private def c4ConsumerInfoAttempt (client : Nats.Transport.LeanIn.Client)
    (name : String) :
    Task.EAsync IO.Error (Except String Nats.JetStream.Api.Consumer.ConsumerInfo) := do
  let request ←
    match Nats.JetStream.Api.Consumer.InfoRequest.make? c4StreamName name with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"the {name} info request is invalid: {message}")
  match ← c4Exchange client request.subject
      (Nats.JetStream.Api.Consumer.InfoRequest.body request).compress with
  | .error message => pure (.error message)
  | .ok text =>
    match Nats.JetStream.Api.Consumer.InfoResult.ofJsonString? text with
    | .ok (.ok info) => pure (.ok info)
    | .ok (.error apiError) => pure (.error s!"the {name} consumer info failed: {repr apiError}")
    | .error message => pure (.error s!"could not decode the {name} consumer info: {message}")

/-- Query one consumer's description, requiring success. -/
private def c4ConsumerInfoRequired (client : Nats.Transport.LeanIn.Client)
    (name : String) : Task.EAsync IO.Error Nats.JetStream.Api.Consumer.ConsumerInfo := do
  match ← c4ConsumerInfoAttempt client name with
  | .ok info => pure info
  | .error message => throw (IO.userError message)

/-- Query one consumer's description, reporting absence instead of raising. -/
private def c4ConsumerInfoQuery (client : Nats.Transport.LeanIn.Client)
    (name : String) : Task.EAsync IO.Error
      (Option Nats.JetStream.Api.Consumer.ConsumerInfo) := do
  match ← c4ConsumerInfoAttempt client name with
  | .ok info => pure (some info)
  | .error _ => pure none

/-- Poll a consumer's description until `accept` holds or the bound passes. -/
private partial def c4AwaitInfoUntil (clock : Runtime.Clock)
    (client : Nats.Transport.LeanIn.Client) (name : String)
    (accept : Nats.JetStream.Api.Consumer.ConsumerInfo → Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option Nats.JetStream.Api.Consumer.ConsumerInfo) := do
  match ← c4ConsumerInfoQuery client name with
  | some info =>
    if accept info then
      return some info
    else pure ()
  | none => pure ()
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return none
  sleepMs clock 20
  c4AwaitInfoUntil clock client name accept deadlineNs

/-- Poll a consumer's description under a millisecond bound. -/
private def c4AwaitInfo (clock : Runtime.Clock) (client : Nats.Transport.LeanIn.Client)
    (name : String) (accept : Nats.JetStream.Api.Consumer.ConsumerInfo → Bool)
    (milliseconds : Nat) : Task.EAsync IO.Error
      (Option Nats.JetStream.Api.Consumer.ConsumerInfo) := do
  let deadline ← liftIOAsync (do return (← clock.now) + milliseconds * 1000000)
  c4AwaitInfoUntil clock client name accept deadline

/-! ## The broker-backed script -/

/-- Publish one body through the driver client's public publish. -/
private def publishAsync (client : ClientSession) (subject text : String) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient
      (Nats.Transport.LeanIn.Client.publish client subject text.toUTF8) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the driver publish on {subject} failed: {error.message}")

/-- Flush the driver client, so the broker has processed what it was sent. -/
private def flushAsync (client : ClientSession) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.flush client 5000) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the driver flush failed: {error.message}")

/-- Close a client as cleanup; a refusal is ignored because the client may
already have ended. -/
private def closeQuiet (client : ClientSession) :
    Task.EAsync IO.Error Unit := do
  let _ ← captureClient (Nats.Transport.LeanIn.Connection.close client)
  pure ()

/-- The client configuration for one broker. -/
private def brokerConfig (broker : Broker) (inboxId : String) :
    Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := .tcp "127.0.0.1" broker.port
    inboxId := inboxId
    connectTimeoutMs := 5000 }

/-- The pinned-version and setup line: emitted only after the exact version was
checked and the stream, consumers and its info exchange succeeded. -/
private def c4BrokerPinnedLine : String :=
  "JETSTREAM|c4-broker-pinned|PASS|nats-server: v2.15.3; STREAM.CREATE and CONSUMER.INFO succeeded"

/-- The Flow delivery subject the broker-backed contract uses. -/
private def c4FlowDeliverSubject : String := "service.deliver.flow"

/-- The Push delivery subject the broker-backed contract uses. -/
private def c4PushDeliverSubject : String := "service.deliver.push"

/-- The three work subjects the consumers filter on. -/
private def c4FlowWorkSubject : String := "service.work.flow"
private def c4PullWorkSubject : String := "service.work.pull"
private def c4PushWorkSubject : String := "service.work.push"

/-- The Flow work message and its distinct reply and body. -/
private def c4FlowReply : String := "_INBOX.l6c4.flow.result"
private def c4FlowBody : String := "c4-flow-body"
private def c4FlowPayload : String := workPayload c4FlowReply c4FlowBody

/-- The Pull work messages and their distinct replies and bodies. -/
private def c4PullReply0 : String := "_INBOX.l6c4.pull.one"
private def c4PullReply1 : String := "_INBOX.l6c4.pull.two"
private def c4PullBody0 : String := "c4-pull-one"
private def c4PullBody1 : String := "c4-pull-two"
private def c4PullPayload0 : String := workPayload c4PullReply0 c4PullBody0
private def c4PullPayload1 : String := workPayload c4PullReply1 c4PullBody1

/-- The Push work message and its distinct reply and body. -/
private def c4PushReply : String := "_INBOX.l6c4.push.result"
private def c4PushBody : String := "c4-push-body"
private def c4PushPayload : String := workPayload c4PushReply c4PushBody

/-! ## Relation helpers over the trace -/

private def c4InboundOn (rows : List TraceRow) (cid : Nat) (subject : String) :
    List InboundEntry :=
  (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject

private def c4InboundBodyOn (rows : List TraceRow) (cid : Nat) (subject body : String) :
    List InboundEntry :=
  (c4InboundOn rows cid subject).filter fun entry => entry.body == some body

private def c4OutboundOn (rows : List TraceRow) (subject : String) :
    List OutboundEntry :=
  (outboundEntries rows).filter fun entry => entry.message.subject == subject

/-- The `SUB` row for a subject on one connection: its ordinal and sid. -/
private def c4SubRow? (rows : List TraceRow) (cid : Nat) (subject : String) :
    Option (Nat × String) :=
  (rowsFor rows cid).findSome? fun row =>
    match subBinding? row.text with
    | some (parsed, sid) => if parsed == subject then some (row.ordinal, sid) else none
    | none => none

/-- The first subscription on a subject: the connection it was made on and its
sid.  A JetStream push consumer and a pull fetch both deliver a stored message
with its stream subject and route it to the subscription's sid, so the sid is
what binds a delivery to the subscription that asked for it. -/
private def c4SubOn (rows : List TraceRow) (subject : String) : Option (Nat × String) :=
  rows.findSome? fun row =>
    match subBinding? row.text with
    | some (parsed, sid) => if parsed == subject then some (row.cid, sid) else none
    | none => none

/-- The outbound messages one connection sent on one subscription. -/
private def c4OutboundWithSid (rows : List TraceRow) (cid : Nat) (sid : String) :
    List OutboundEntry :=
  (outboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.message.sid == sid

/-- The parsed delivery sequence of an outbound delivery's acknowledgement
address. -/
private def c4DeliverySeq? (entry : OutboundEntry) : Option Nat :=
  entry.message.reply.bind (fun ack =>
    (Nats.JetStream.Ack.AckAddress.parse? ack).map fun address => address.streamSeq)

/-- Whether a Flow run's delivery and its settlement have been traced. -/
private def c4FlowSettled (rows : List TraceRow) : Bool :=
  match c4SubOn rows c4FlowDeliverSubject with
  | none => false
  | some (cid, sid) =>
    match c4OutboundWithSid rows cid sid with
    | [delivery] =>
      match delivery.message.reply with
      | some ack => !(c4InboundBodyOn rows delivery.cid ack "+ACK").isEmpty
      | none => false
    | _ => false

/-- The delivery routed to one pull fetch's reply-inbox subscription. -/
private def c4PullDeliveryOf (rows : List TraceRow) (inbox : String) :
    Option OutboundEntry :=
  match c4SubOn rows inbox with
  | some (cid, sid) => (c4OutboundWithSid rows cid sid).head?
  | none => none

/-- The two pull deliveries and their settlements, when both have been traced. -/
private def c4PullSettled (rows : List TraceRow) : Bool :=
  let settled (inbox : String) : Bool :=
    match c4PullDeliveryOf rows inbox with
    | some delivery =>
      match delivery.message.reply with
      | some ack => !(c4InboundBodyOn rows delivery.cid ack "+ACK").isEmpty
      | none => false
    | none => false
  settled (fetchInbox "c4pull" 0) && settled (fetchInbox "c4pull" 1)

/-- The two push deliveries of one stream sequence, when both have been
traced. -/
private def c4PushDeliveries (rows : List TraceRow) :
    Option (OutboundEntry × Nats.JetStream.Ack.AckAddress × OutboundEntry ×
      Nats.JetStream.Ack.AckAddress) :=
  match c4SubOn rows c4PushDeliverSubject with
  | none => none
  | some (cid, sid) =>
    let acknowledged := (c4OutboundWithSid rows cid sid).filterMap fun entry =>
      match entry.message.reply.bind Nats.JetStream.Ack.AckAddress.parse? with
      | some address => some (entry, address)
      | none => none
    match acknowledged with
    | (first, address1) :: rest =>
      match rest.find? (fun pair => pair.2.streamSeq == address1.streamSeq) with
      | some (second, address2) => some (first, address1, second, address2)
      | none => none
    | [] => none

/-- Whether the push retry and its settlement have been traced. -/
private def c4PushSettled (rows : List TraceRow) : Bool :=
  match c4PushDeliveries rows with
  | some (_, _, second, _) =>
    match second.message.reply with
    | some ack => !(c4InboundBodyOn rows second.cid ack "+ACK").isEmpty
    | none => false
  | none => false

/-- The consumer-configuration relation: each durable consumer binds its name,
explicit acknowledgement, filter and applicable delivery subject, and the pull
consumer's `max_waiting`. -/
private def c4ConsumerConfigRelation
    (flow pull push : Nats.JetStream.Api.Consumer.ConsumerInfo) : Relation :=
  let check (info : Nats.JetStream.Api.Consumer.ConsumerInfo) (name filter : String)
      (deliver : Option String) (maxWaiting : Option Int) : Bool :=
    info.stream_name == c4StreamName && info.name == name &&
      info.config.durable_name == some name &&
      info.config.ack_policy == .explicit &&
      info.config.filter_subject == some filter &&
      info.config.deliver_subject == deliver &&
      info.config.max_waiting == maxWaiting
  let holds :=
    check flow "flow-worker" c4FlowWorkSubject (some c4FlowDeliverSubject) none &&
      check pull "pull-worker" c4PullWorkSubject none (some 1) &&
      check push "push-worker" c4PushWorkSubject (some c4PushDeliverSubject) none
  { name := "c4-consumer-config"
    holds
    detail := s!"CONSUMER.INFO bound flow-worker {repr (flow.config.durable_name, flow.config.ack_policy, flow.config.filter_subject, flow.config.deliver_subject, flow.config.max_waiting)}, \
pull-worker {repr (pull.config.durable_name, pull.config.ack_policy, pull.config.filter_subject, pull.config.deliver_subject, pull.config.max_waiting)}, \
and push-worker {repr (push.config.durable_name, push.config.ack_policy, push.config.filter_subject, push.config.deliver_subject, push.config.max_waiting)}" }

/-- The Flow relations: the result-before-settlement binding and the broker
acknowledgement floor. -/
private def c4FlowRelations (rows : List TraceRow)
    (info? : Option Nats.JetStream.Api.Consumer.ConsumerInfo) (run : String) :
    List Relation :=
  let failed (detail : String) : List Relation :=
    [ { name := "c4-flow-result-before-ack", holds := false, detail },
      { name := "c4-flow-ack-floor", holds := false, detail } ]
  match c4SubOn rows c4FlowDeliverSubject with
  | none =>
    failed s!"no subscription on {repr c4FlowDeliverSubject} was traced; the run was {run}"
  | some (cid, sid) =>
    match c4OutboundWithSid rows cid sid with
    | [delivery] =>
      match delivery.message.reply, delivery.body.bind parseWork with
      | some ack, some (reply, body) =>
        let results := c4InboundBodyOn rows delivery.cid reply ("flow:" ++ body)
        let acks := c4InboundBodyOn rows delivery.cid ack "+ACK"
        let address := Nats.JetStream.Ack.AckAddress.parse? ack
        let seq? := address.map fun parsed => parsed.streamSeq
        let orderHolds :=
          match results, acks with
          | [result], [ackEntry] =>
            delivery.ordinal < result.ordinal && result.ordinal < ackEntry.ordinal
          | _, _ => false
        let bindingHolds :=
          match address with
          | some parsed => parsed.stream == c4StreamName && parsed.consumer == "flow-worker"
          | none => false
        let floorHolds :=
          match seq?, info? with
          | some seq, some info => info.ack_floor.stream_seq >= seq
          | _, _ => false
        [ { name := "c4-flow-result-before-ack"
            holds := orderHolds && bindingHolds
            detail := s!"the Flow entrypoint {run}; the delivery MSG reply {repr ack} parsed to \
{repr address}; the result PUBs on {repr reply} were {repr (results.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.publication.subject, entry.body))}; \
the +ACK PUBs on the exact reply were {repr (acks.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.body))}" },
          { name := "c4-flow-ack-floor"
            holds := floorHolds
            detail := s!"the delivery's stream sequence is {repr seq?}; the CONSUMER.INFO ack_floor was \
{repr (info?.map fun (info : Nats.JetStream.Api.Consumer.ConsumerInfo) => (info.ack_floor.consumer_seq, info.ack_floor.stream_seq))}; the run was {run}" } ]
      | _, _ =>
        failed s!"the Flow delivery's reply/body did not parse: {repr (delivery.body)}; the run was {run}"
    | deliveries =>
      failed s!"the Flow deliveries on {repr c4FlowDeliverSubject} for subscription {repr (cid, sid)} were \
{repr (deliveries.map fun (entry : OutboundEntry) => (entry.cid, entry.ordinal, entry.message.sid, entry.message.reply, entry.body))}; exactly one is required; the run was {run}"

/-- The Pull relations: each fetch's binding and the ordered window, results
and settlements. -/
private def c4PullRelations (rows : List TraceRow) (run : String) : List Relation :=
  let inbox0 := fetchInbox "c4pull" 0
  let inbox1 := fetchInbox "c4pull" 1
  let fetchSubject := s!"$JS.API.CONSUMER.MSG.NEXT.{c4StreamName}.pull-worker"
  let fetchOf (inbox : String) : Option InboundEntry :=
    (inboundEntries rows).find? fun entry =>
      entry.publication.subject == fetchSubject && entry.publication.reply == some inbox
  let deliveryOf (inbox : String) : Option OutboundEntry :=
    c4PullDeliveryOf rows inbox
  let subOf (entry : InboundEntry) (inbox : String) : Option (Nat × String) :=
    c4SubRow? rows entry.cid inbox
  let settle (delivery : OutboundEntry) :
      Option (InboundEntry × InboundEntry) :=
    match delivery.message.reply, delivery.body.bind parseWork with
    | some ack, some (reply, body) =>
      match c4InboundBodyOn rows delivery.cid reply ("pull:" ++ body),
          c4InboundBodyOn rows delivery.cid ack "+ACK" with
      | [result], [ackEntry] => some (result, ackEntry)
      | _, _ => none
    | _, _ => none
  let fetches := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == fetchSubject
  let fetch0 := fetchOf inbox0
  let fetch1 := fetchOf inbox1
  let delivery0 := deliveryOf inbox0
  let delivery1 := deliveryOf inbox1
  let settlement0 := delivery0.bind settle
  let settlement1 := delivery1.bind settle
  let bindingHolds :=
    match fetch0, fetch1, delivery0, delivery1 with
    | some request0, some request1, some msg0, some msg1 =>
      (request0.body.bind batchOf == some 1) && (request1.body.bind batchOf == some 1) &&
        msg0.message.subject == c4PullWorkSubject &&
        msg1.message.subject == c4PullWorkSubject &&
        msg0.cid == request0.cid && msg1.cid == request1.cid &&
        (match subOf request0 inbox0, subOf request1 inbox1 with
         | some (_, sid0), some (_, sid1) =>
           msg0.message.sid == sid0 && msg1.message.sid == sid1
         | _, _ => false) &&
        msg0.message.reply.isSome && msg1.message.reply.isSome
    | _, _, _, _ => false
  let firstAck :=
    match delivery0 with
    | some delivery =>
      match delivery.message.reply with
      | some ack => (c4InboundBodyOn rows delivery.cid ack "+ACK").head?
      | none => none
    | none => none
  let windowHolds :=
    match fetch0, fetch1, firstAck with
    | some request0, some request1, some ack0 =>
      request0.ordinal < ack0.ordinal && ack0.ordinal < request1.ordinal &&
        (fetches.filter (fun entry => entry.ordinal < ack0.ordinal)).map
          (fun entry => entry.ordinal) == [request0.ordinal]
    | _, _, _ => false
  let orderHolds :=
    match fetch0, fetch1, delivery0, delivery1, settlement0, settlement1 with
    | some request0, some request1, some msg0, some msg1,
        some (result0, ack0), some (result1, ack1) =>
      (match subOf request0 inbox0, subOf request1 inbox1 with
       | some (sub0, _), some (sub1, _) =>
         sub0 < request0.ordinal && sub1 < request1.ordinal
       | _, _ => false) &&
        request0.cid == request1.cid && request0.cid == msg0.cid &&
        request0.cid == msg1.cid && request0.cid == result0.cid &&
        request0.cid == result1.cid &&
        request0.ordinal < msg0.ordinal && msg0.ordinal < result0.ordinal &&
        result0.ordinal < ack0.ordinal && ack0.ordinal < request1.ordinal &&
        request1.ordinal < msg1.ordinal && msg1.ordinal < result1.ordinal &&
        result1.ordinal < ack1.ordinal
    | _, _, _, _, _, _ => false
  [ { name := "c4-pull-fetch-binding"
      holds := bindingHolds
      detail := s!"the fetches on {repr fetchSubject} were \
{repr (fetches.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.publication.reply, entry.body.bind batchOf))}; \
the SUBs were {repr (rows.filterMap fun row =>
  match subBinding? row.text with
  | some (subject, sid) => if subject == inbox0 || subject == inbox1 then some (row.cid, row.ordinal, subject, sid) else none
  | none => none)}; the deliveries were {repr ([delivery0, delivery1].map (Option.map (fun (entry : OutboundEntry) => (entry.cid, entry.ordinal, entry.message.subject, entry.message.sid, entry.message.reply))))}" },
    { name := "c4-pull-window-order"
      holds := windowHolds
      detail := s!"the first delivery's +ACK was {repr (firstAck.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.publication.subject, entry.body))}; the fetch ordinals were {repr (fetches.map fun (entry : InboundEntry) => entry.ordinal)}; the second request is the same-run positive control; the run was {run}" },
    { name := "c4-pull-result-settlement-order"
      holds := orderHolds
      detail := s!"the settlement pairs were {repr ([settlement0, settlement1].map (Option.map fun (pair : InboundEntry × InboundEntry) => ((pair.1.cid, pair.1.ordinal, pair.1.publication.subject, pair.1.body), (pair.2.cid, pair.2.ordinal, pair.2.publication.subject, pair.2.body))))}; the run was {run}" } ]

/-- The Push relations: the first refusal, the same-sequence retry and the
retry result before its settlement. -/
private def c4PushRelations (rows : List TraceRow) (run : String) : List Relation :=
  match c4PushDeliveries rows with
  | some (first, address1, second, address2) =>
    let firstReply := first.message.reply.getD ""
    let secondReply := second.message.reply.getD ""
    let naks := c4InboundBodyOn rows first.cid firstReply "-NAK"
    let parsedRetry := second.body.bind parseWork
    let results :=
      match parsedRetry with
      | some (reply, body) => c4InboundBodyOn rows second.cid reply ("push:" ++ body)
      | none => []
    let acks := c4InboundBodyOn rows second.cid secondReply "+ACK"
    let firstHolds :=
      match naks with
      | [nak] => first.ordinal < nak.ordinal
      | _ => false
    let redeliveryHolds :=
      address1.stream == c4StreamName && address1.consumer == "push-worker" &&
        address2.streamSeq == address1.streamSeq &&
        address2.delivery > address1.delivery &&
        first.ordinal < second.ordinal &&
        (match naks with
         | [nak] => nak.ordinal < second.ordinal
         | _ => false)
    let retryHolds :=
      match parsedRetry, results, acks with
      | some (reply, body), [result], [ackEntry] =>
        result.publication.subject == reply && result.body == some ("push:" ++ body) &&
          second.ordinal < result.ordinal && result.ordinal < ackEntry.ordinal
      | _, _, _ => false
    let beforeRetry : List InboundEntry :=
      match parsedRetry with
      | some (reply, body) =>
        (c4InboundBodyOn rows second.cid reply ("push:" ++ body)).filter
          (fun (entry : InboundEntry) => entry.ordinal < second.ordinal)
      | none => []
    let noResultHolds :=
      (match parsedRetry, results with
       | some _, [_] => true
       | _, _ => false) && beforeRetry.isEmpty
    [ { name := "c4-push-first-nak"
        holds := firstHolds
        detail := s!"the first delivery was {repr (first.cid, first.ordinal, first.message.reply, first.body)}; \
the -NAK PUBs on its exact reply were {repr (naks.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.publication.subject, entry.body))}" },
      { name := "c4-push-redelivery-binding"
        holds := redeliveryHolds
        detail := s!"the first acknowledgement parsed to {repr address1} and the retry's to {repr address2}; \
the retry MSG was {repr (second.cid, second.ordinal, second.message.reply, second.body)}" },
      { name := "c4-push-retry-result-before-ack"
        holds := retryHolds
        detail := s!"the retry's parsed payload was {repr parsedRetry}; the result PUBs were \
{repr (results.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.publication.subject, entry.body))}; the +ACK PUBs were {repr (acks.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.body))}; the run was {run}" },
      { name := "c4-push-no-result-before-retry"
        holds := noResultHolds
        detail := s!"the retry's result is the positive control: {!(beforeRetry.length > 0)}; \
the matching result PUBs before the retry delivery were {repr (beforeRetry.map fun (entry : InboundEntry) => (entry.cid, entry.ordinal, entry.body))}" } ]
  | none =>
    let failed (name : String) (detail : String) : Relation := { name, holds := false, detail }
    [ failed "c4-push-first-nak" s!"no two same-sequence deliveries with parsed acknowledgements were traced; the run was {run}",
      failed "c4-push-redelivery-binding" s!"no same-sequence retry was traced; the run was {run}",
      failed "c4-push-retry-result-before-ack" s!"no retry delivery was traced; the run was {run}",
      failed "c4-push-no-result-before-retry" s!"the retry result positive control is absent; the run was {run}" ]

/-! ## The three broker-backed scenarios -/

/-- C4 Flow: one public `Flow.run` over a fresh adapter client, one work
message from the driver client, and the broker's own trace and consumer info. -/
private def c4FlowScenario (broker : Broker)
    (driverLane : JetWorkerLane) (driver : ClientSession)
    (pool : Runtime.BlockingPool) : IO (List Relation × Bool) :=
  withJetWorker "C4/flow adapter" fun adapterLane => do
    JetWorkerLane.run driverLane "C4/flow driver publish" fun _ => do
      publishAsync driver c4FlowWorkSubject c4FlowPayload
      flushAsync driver
    let adapter ← JetWorkerLane.launch adapterLane "C4/flow adapter" fun executor => do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let client ← startClient executor (brokerConfig broker "c4flow")
      let handle : Runtime.Handle Task.Item 1024 := Runtime.handle executor
      let outcome ← captureIO do
        let handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
            IO Nats.JetStream.Runtime.Push.Outcome :=
          fun message _ => do
            match parseWork (bytesText message.payload.toByteArray) with
            | some (reply, body) =>
              match ← publishText handle client reply ("flow:" ++ body) with
              | .ok () => pure .ack
              | .error _ => pure .nak
            | none => pure .nak
        let config : Nats.JetStream.Runtime.Flow.Config :=
          { push :=
              { delivery :=
                  { ackPolicy := .explicit, ackWait := 30000,
                    maxDeliver := none, maxAckPending := none },
                subject := c4FlowDeliverSubject },
            heartbeatTimeoutMs := some 5000,
            orderedFrom := none }
        let runHandle ← Task.MonadAsync.spawn
          (Nats.Transport.LeanIn.JetStreamRuntime.Flow.run handle pool client config handler)
        let rows ← c4PollTrace clock broker c4FlowSettled (taskDone runHandle) 15000
        closeQuiet client
        let runOutcome ← awaitTask clock 10000 runHandle
        pure (rows, runOutcome)
      match outcome with
      | .error error => do
        closeQuiet client
        throw error
      | .ok result => pure result
    match ← awaitPromiseWithin "C4/flow adapter" 30000 adapter with
    | none =>
      throw (IO.userError "C4/flow: the adapter scenario did not finish within 30000 ms")
    | some (.error error) => throw error
    | some (.ok (rows, runOutcome)) => do
      let seq? :=
        match c4SubOn rows c4FlowDeliverSubject with
        | some (cid, sid) =>
          match c4OutboundWithSid rows cid sid with
          | delivery :: _ => c4DeliverySeq? delivery
          | [] => none
        | none => none
      let infoPromise ← JetWorkerLane.launch driverLane "C4/flow info" fun _ => do
        let hooks ← liftIOAsync Runtime.Hooks.new
        let clock := Runtime.Clock.live hooks
        c4AwaitInfo clock driver "flow-worker"
          (fun info => match seq? with
           | some seq => info.ack_floor.stream_seq >= seq
           | none => false) 3000
      let info? ←
        match ← awaitPromiseWithin "C4/flow info" 15000 infoPromise with
        | none =>
          throw (IO.userError "C4/flow: the consumer info query did not finish within 15000 ms")
        | some (.error error) => throw error
        | some (.ok info?) => pure info?
      pure (c4FlowRelations rows info? (renderFlowOutcome runOutcome), runOutcome.isSome)

/-- C4 Pull: two work messages published before one public `Pull.run` over a
fresh adapter client. -/
private def c4PullScenario (broker : Broker)
    (driverLane : JetWorkerLane) (driver : ClientSession)
    (pool : Runtime.BlockingPool) : IO (List Relation × Bool) :=
  withJetWorker "C4/pull adapter" fun adapterLane => do
    JetWorkerLane.run driverLane "C4/pull driver publish" fun _ => do
      publishAsync driver c4PullWorkSubject c4PullPayload0
      publishAsync driver c4PullWorkSubject c4PullPayload1
      flushAsync driver
    let adapter ← JetWorkerLane.launch adapterLane "C4/pull adapter" fun executor => do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let client ← startClient executor (brokerConfig broker "c4pull")
      let handle : Runtime.Handle Task.Item 1024 := Runtime.handle executor
      let outcome ← captureIO do
        let handler : Nats.JetStream.Ack.AckAddress → Nats.Msg →
            IO Nats.JetStream.Runtime.Pull.Outcome :=
          fun _ message => do
            match parseWork (bytesText message.payload.toByteArray) with
            | some (reply, body) =>
              match ← publishText handle client reply ("pull:" ++ body) with
              | .ok () => pure .ack
              | .error _ => pure .nak
            | none => pure .nak
        let started ← liftIOAsync IO.monoMsNow
        let config : Nats.JetStream.Runtime.Pull.Config :=
          { delivery :=
              { ackPolicy := .explicit, ackWait := 30000,
                maxDeliver := none, maxAckPending := none },
            window := 1,
            deadlineMs := started + 5000 }
        let runHandle ← Task.MonadAsync.spawn
          (Nats.Transport.LeanIn.JetStreamRuntime.Pull.run handle pool client
            c4StreamName "pull-worker" config handler)
        let rows ← c4PollTrace clock broker c4PullSettled (taskDone runHandle) 15000
        closeQuiet client
        let runOutcome ← awaitTask clock 10000 runHandle
        pure (rows, runOutcome)
      match outcome with
      | .error error => do
        closeQuiet client
        throw error
      | .ok result => pure result
    match ← awaitPromiseWithin "C4/pull adapter" 30000 adapter with
    | none =>
      throw (IO.userError "C4/pull: the adapter scenario did not finish within 30000 ms")
    | some (.error error) => throw error
    | some (.ok (rows, runOutcome)) =>
      pure (c4PullRelations rows (renderPullOutcome runOutcome), runOutcome.isSome)

/-- C4 Push: one work message and one public `Push.run` over a fresh adapter
client, with a one-shot result publisher that refuses the first attempt. -/
private def c4PushScenario (broker : Broker)
    (driverLane : JetWorkerLane) (driver : ClientSession)
    (pool : Runtime.BlockingPool) : IO (List Relation × Bool) :=
  withJetWorker "C4/push adapter" fun adapterLane => do
    JetWorkerLane.run driverLane "C4/push driver publish" fun _ => do
      publishAsync driver c4PushWorkSubject c4PushPayload
      flushAsync driver
    let adapter ← JetWorkerLane.launch adapterLane "C4/push adapter" fun executor => do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let client ← startClient executor (brokerConfig broker "c4push")
      let handle : Runtime.Handle Task.Item 1024 := Runtime.handle executor
      let outcome ← captureIO do
        let failed ← liftIOAsync (IO.mkRef false)
        let publisher : String → ByteArray →
            IO (Except Nats.Transport.LeanIn.ConnectionError Unit) :=
          fun reply payload => do
            let refused ← failed.get
            if refused then
              runClientIO handle
                (Nats.Transport.LeanIn.Client.publish client reply payload)
            else do
              failed.set true
              pure (.error (.command (.connection
                "the test-only fault publisher refused the result before its PUB")))
        let handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
            IO Nats.JetStream.Runtime.Push.Outcome :=
          fun message _ => do
            match parseWork (bytesText message.payload.toByteArray) with
            | some (reply, body) =>
              match ← publisher reply ("push:" ++ body).toUTF8 with
              | .ok () => pure .ack
              | .error _ => pure .nak
            | none => pure .nak
        let config : Nats.JetStream.Runtime.Push.Config :=
          { delivery :=
              { ackPolicy := .explicit, ackWait := 30000,
                maxDeliver := none, maxAckPending := none },
            subject := c4PushDeliverSubject }
        let runHandle ← Task.MonadAsync.spawn
          (Nats.Transport.LeanIn.JetStreamRuntime.Push.run handle pool client config handler)
        let rows ← c4PollTrace clock broker c4PushSettled (taskDone runHandle) 15000
        closeQuiet client
        let runOutcome ← awaitTask clock 10000 runHandle
        pure (rows, runOutcome)
      match outcome with
      | .error error => do
        closeQuiet client
        throw error
      | .ok result => pure result
    match ← awaitPromiseWithin "C4/push adapter" 30000 adapter with
    | none =>
      throw (IO.userError "C4/push: the adapter scenario did not finish within 30000 ms")
    | some (.error error) => throw error
    | some (.ok (rows, runOutcome)) =>
      pure (c4PushRelations rows (renderPushOutcome runOutcome), runOutcome.isSome)

/-- The broker selector's body: one broker, one driver client on its own worker
lane, and the setup exchanges, then Flow, Pull and Push in sequence with each
adapter client on a worker lane of its own. -/
private def c4Body (broker : Broker) : IO (List Relation) := do
  let pool ← Runtime.BlockingPool.new 4
  let driverLane ← JetWorkerLane.start "C4/broker driver"
  let driverOutcome : Except IO.Error ClientSession ← try
      pure (Except.ok (← JetWorkerLane.run driverLane "C4/broker driver start" fun executor =>
        startClient executor (brokerConfig broker "c4driver")))
    catch error => pure (Except.error error)
  match driverOutcome with
  | .error error => do
    let _ := try driverLane.stop catch _ => pure ()
    let _ := try Runtime.BlockingPool.shutdown pool catch _ => pure ()
    throw error
  | .ok driver => do
    let outcome : Except IO.Error (List Relation × Bool) ← try
        let (flowInfo, pullInfo, pushInfo) ← JetWorkerLane.run driverLane "C4/broker setup" fun _ => do
          c4CreateStream driver
          c4CreateConsumer driver "flow-worker"
            (c4ConsumerConfig "flow-worker" c4FlowWorkSubject (some c4FlowDeliverSubject) none)
          c4CreateConsumer driver "pull-worker"
            (c4ConsumerConfig "pull-worker" c4PullWorkSubject none (some 1))
          c4CreateConsumer driver "push-worker"
            (c4ConsumerConfig "push-worker" c4PushWorkSubject (some c4PushDeliverSubject) none)
          let flowInfo ← c4ConsumerInfoRequired driver "flow-worker"
          let pullInfo ← c4ConsumerInfoRequired driver "pull-worker"
          let pushInfo ← c4ConsumerInfoRequired driver "push-worker"
          liftIOAsync (IO.println c4BrokerPinnedLine)
          pure (flowInfo, pullInfo, pushInfo)
        let flow ← c4FlowScenario broker driverLane driver pool
        let pull ← c4PullScenario broker driverLane driver pool
        let push ← c4PushScenario broker driverLane driver pool
        JetWorkerLane.run driverLane "C4/broker driver close" fun _ => closeQuiet driver
        let completed := flow.2 && pull.2 && push.2
        pure (Except.ok ((c4ConsumerConfigRelation flowInfo pullInfo pushInfo) ::
                flow.1 ++ pull.1 ++ push.1, completed))
      catch error => pure (Except.error error)
    match outcome with
    | .ok (relations, completed) => do
      driverLane.stop
      if completed then
        Runtime.BlockingPool.shutdownAndWait pool
      else
        Runtime.BlockingPool.shutdown pool
      pure relations
    | .error error => do
      let _ := try (JetWorkerLane.run driverLane "C4/broker driver close" fun _ =>
        closeQuiet driver) catch _ => pure ()
      let _ := try driverLane.stop catch _ => pure ()
      let _ := try Runtime.BlockingPool.shutdown pool catch _ => pure ()
      throw error

/-- The `broker` selector: one loopback `nats-server` 2.15.3 with JetStream,
the public stream and consumer requests, and the three public adapter runs. -/
private def scenarioBroker : IO (List Relation) := do
  withBroker fun broker => c4Body broker

/-! ## Selector entry points -/

private def scenarioFlow : IO (List Relation) := do
  let firstExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let firstOutcome ← runPeerOnOwnerLoop "C1/flow" firstExecutor
    (Peer.start .flow) (fun firstPeer => flowBody firstPeer firstExecutor)
  let first ←
    match firstOutcome with
    | .error error => throw (IO.userError s!"C1/flow: {error}")
    | .ok relations => pure relations
  let secondExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let secondOutcome ← runPeerOnOwnerLoop "C1d/flow-timeout" secondExecutor
    (Peer.start .flow) (fun secondPeer => flowTimeoutBody secondPeer secondExecutor)
  match secondOutcome with
  | .error error => throw (IO.userError s!"C1d/flow-timeout: {error}")
  | .ok relations => pure (first ++ relations)

/-- Run one try-next scenario over a fresh runtime. -/
private def runTryNextScenario (tag : String) (mode : Scenario) :
    IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ←
    try Runtime.run executor (tryNextBody executor mode)
    finally stopRuntime tag
  match outcome with
  | .error error => throw (IO.userError s!"{tag}: {error}")
  | .ok relations => pure relations

/-- The `try-next` selector: the three public nonblocking subscription reads. -/
private def scenarioTryNext : IO (List Relation) := do
  let openEmpty ← runTryNextScenario "C1a/try-next" .tryNextOpen
  let queued ← runTryNextScenario "C1b/try-next" .tryNextQueued
  let ended ← runTryNextScenario "C1c/try-next" .tryNextEnded
  pure (openEmpty ++ queued ++ ended)

private def scenarioPull : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "C2/pull" executor
    (Peer.start .pull) (fun peer => pullBody peer executor)
  match outcome with
  | .error error => throw (IO.userError s!"C2/pull: {error}")
  | .ok relations => pure relations

private def scenarioPush : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "C3/push" executor
    (Peer.start .push) (fun peer => pushBody peer executor)
  match outcome with
  | .error error => throw (IO.userError s!"C3/push: {error}")
  | .ok relations => pure relations

/-- Print one scenario's relations and its own result line. -/
private def emitScenario (name : String) (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println relation.render
  let holds := relations.all fun relation => relation.holds
  IO.println s!"JETSTREAM|result|{if holds then "PASS" else "FAIL"}|{name}"
  (← IO.getStdout).flush
  return if holds then 0 else 1

/-- Run one selector, reporting a run that could not reach its observations as
exit 2. -/
private def runSelector (name : String) (action : IO (List Relation)) : IO UInt32 := do
  try
    emitScenario name (← action)
  catch error =>
    IO.eprintln s!"JETSTREAM|setup|{name}: {error}"
    (← IO.getStdout).flush
    return 2

/-- Run the `broker` selector, reporting a missing or unpinned broker as exit 2
without reaching a behavior observation. -/
private def runBroker : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  runSelector "broker" scenarioBroker

/-- The driver's entry point: the new runtime selectors run here; every existing
JetStream selector is delegated unchanged. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | ["flow"] => runSelector "flow" scenarioFlow
  | ["try-next"] => runSelector "try-next" scenarioTryNext
  | ["pull"] => runSelector "pull" scenarioPull
  | ["push"] => runSelector "push" scenarioPush
  | ["broker"] => runBroker
  | other => NatsTransportLeanInTest.ContractJetStream.main other

end NatsTransportLeanInTest.ContractJetStreamRuntime

open NatsTransportLeanInTest.ContractJetStreamRuntime

/-- The executable's entry point: the runtime selectors and the existing
JetStream selectors are dispatched by the module's `main`. -/
def main (args : List String) : IO UInt32 :=
  NatsTransportLeanInTest.ContractJetStreamRuntime.main args
