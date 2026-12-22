import LeanIn.Net.Tcp
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import Nats.Headers
import Nats.Wire

/-!
# The controlled loopback peers of the JetStream contracts

A JetStream acknowledgement and a submit's application result arrive on two
inboxes, and several contracts need the peer to decide when — or whether — each
answer arrives. This module binds one loopback listener, completes the NATS
handshake, parses the caller's `SUB`, `UNSUB`, `PUB` and `HPUB` frames, and
records an ordered event log at the site each event was learned. It never
reaches a network outside loopback.

The peer sends nothing on its own: every answer is a control the run enqueues,
so a withheld acknowledgement, a late acknowledgement and a message on a SID
whose subject differs are all decided by the run. A `late-ack` control computes
its target from the instant the peer parsed the request: the caller's own
`timeoutMs` plus a fixed 300 ms, so the acknowledgement provably crosses the
caller's cutoff.

The parsed payload is not a second protocol implementation: an `HPUB` body is
split at the header byte count the frame declares, and the header block goes
through `Nats.Headers.parseHeaders`. The event log records the parsed fields,
so a contract compares fields rather than searching concatenated trace text.
-/

namespace NatsTransportLeanInTest.JetStreamPeers

open LeanIn

/-- One peer's ordered event log. -/
structure EventLog where
  entries : Std.Mutex (List String)

private def EventLog.new : IO EventLog := do
  let entries ← Std.Mutex.new ([] : List String)
  return ⟨entries⟩

private def EventLog.note (log : EventLog) (name : String) : IO Unit :=
  log.entries.atomically do
    set ((← get) ++ [name])

private def EventLog.read (log : EventLog) : IO (List String) :=
  log.entries.atomically do return (← get)

/-- What the peer has learned and what it still withholds. -/
structure PeerState where
  /-- The caller's subscriptions by subject and sid. -/
  subs : List (String × String) := []
  /-- The last request parsed: its reply inbox and the instant it was parsed. -/
  lastRequest : Option (String × Nat) := none
  /-- Every request's reply inbox, in parse order. -/
  requests : List String := []
  /-- Whether the startup `PING` has been answered. -/
  handshake : Bool := false

/-- One send the run asks the peer to perform. -/
inductive Control where
  /-- Send a publish acknowledgement to the last parsed request's reply inbox. -/
  | ackNow (stream : String) (seq : Nat)
  /-- Hold the acknowledgement until the request's own timeout plus 300 ms,
  then send it. -/
  | lateAck (timeoutMs : Nat) (stream : String) (seq : Nat)
  /-- Send one message to the SID the caller subscribed on `inbox`. -/
  | send (inbox : String) (subject : String) (payload : ByteArray)

/-- A loopback peer that parses the caller's commands and sends only the
controls the run enqueues. -/
structure JetStreamPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  state : Std.Mutex PeerState
  control : Std.Mutex (List Control)
  wake : LeanIn.Task.Sync.Semaphore
  sendGate : LeanIn.Task.Sync.Mutex

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def JetStreamPeer.start : IO JetStreamPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "JetStreamPeers: the peer was bound to an IPv6 address")
  let wake ← LeanIn.Task.Sync.Semaphore.new 0
  let sendGate ← LeanIn.Task.Sync.Mutex.new
  return { listener, port, log := ← EventLog.new,
           state := ← Std.Mutex.new ({} : PeerState),
           control := ← Std.Mutex.new ([] : List Control), wake, sendGate }

/-- The peer's ordered event log so far. -/
def JetStreamPeer.events (p : JetStreamPeer) : IO (List String) := p.log.read

/-- The reply inbox of the last request the peer parsed. -/
def JetStreamPeer.replyInbox (p : JetStreamPeer) : IO (Option String) :=
  p.state.atomically do
    return ((← get).lastRequest.map (fun pair => pair.1))

/-- How many requests the peer has parsed. -/
def JetStreamPeer.requestCount (p : JetStreamPeer) : IO Nat :=
  p.state.atomically do
    return (← get).requests.length

/-- Wake the peer's control loop once. -/
private def peerWake (p : JetStreamPeer) : Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Sync.Semaphore.release p.wake ctx.resume
    k () ctx⟩

/-- Enqueue one send and wake the control loop. -/
private def JetStreamPeer.enqueue (p : JetStreamPeer) (control : Control) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.control.atomically do
    set ((← get) ++ [control])))
  Task.EAsync.ofAsync (peerWake p)

/-- Send a publish acknowledgement to the last parsed request's reply inbox. -/
def JetStreamPeer.sendAck (p : JetStreamPeer) (stream : String) (seq : Nat) :
    Task.EAsync IO.Error Unit :=
  p.enqueue (.ackNow stream seq)

/-- Hold a publish acknowledgement until the request's timeout plus 300 ms. -/
def JetStreamPeer.sendLateAck (p : JetStreamPeer) (timeoutMs : Nat)
    (stream : String) (seq : Nat) : Task.EAsync IO.Error Unit :=
  p.enqueue (.lateAck timeoutMs stream seq)

/-- Send one message to the SID subscribed on `inbox`. -/
def JetStreamPeer.sendOn (p : JetStreamPeer) (inbox : String) (subject : String)
    (payload : ByteArray) : Task.EAsync IO.Error Unit :=
  p.enqueue (.send inbox subject payload)

/-- Reveal a computation's failure as its `Except` value. -/
private def captureAs {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Lift one `IO` action onto the peer's error channel. -/
private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Run a send under the peer's one-writer gate. -/
private def gated {α : Type} (gate : LeanIn.Task.Sync.Mutex)
    (computation : Task.EAsync IO.Error α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Mutex.lock gate).step (fun () ctx' =>
      computation.step (fun result ctx'' => do
        LeanIn.Task.Sync.Mutex.unlock gate ctx''.resume
        k result ctx'') ctx') ctx⟩

/-- Send one whole frame under the peer's send gate. -/
private def sendFrame (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (bytes : ByteArray) : Task.EAsync IO.Error Unit :=
  gated p.sendGate do
    match ← captureAs (Runtime.Conn.send conn hooks bytes) with
    | .ok () => pure ()
    | .error error => throw error

/-- The SID the caller subscribed on `subject`. -/
private def sidOf (p : JetStreamPeer) (subject : String) : IO (Option String) :=
  p.state.atomically do
    let state ← get
    pure ((state.subs.find? (fun pair => pair.1 == subject)).map (fun pair => pair.2))

/-- Take one queued control, if any. -/
private def takeControl (p : JetStreamPeer) : IO (Option Control) :=
  p.control.atomically do
    match ← get with
    | [] => pure none
    | control :: rest =>
      set rest
      pure (some control)

/-- One `MSG` frame delivering `payload` on `subject` against `sid`. -/
private def serverMsg (subject sid : String) (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString payload.size ++ "\r\n").toUTF8
    ++ payload ++ "\r\n".toUTF8

/-- The acknowledgement JSON a stream returns for one stored message. -/
private def pubAckBody (stream : String) (seq : Nat) : ByteArray :=
  ("{\"stream\":\"" ++ stream ++ "\",\"seq\":" ++ toString seq ++ "}").toUTF8

/-- Text of a byte payload the fixture sent or parsed. -/
private def bytesText (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD ""

/-- One publish acknowledgement the peer completed writing. -/
private structure AckSend where
  /-- The reply inbox the frame was addressed to. -/
  inbox : String
  /-- The subscription id the frame was addressed to. -/
  sid : String
  /-- The monotonic-millisecond instant `sendFrame` returned. -/
  completedAt : Nat

/-- Write one publish acknowledgement on exactly `inbox` and `sid`, noting the
`ack sent` row only once the write has completed and reporting that instant. A
failed write is noted and reports `none`, so it never produces a success row. -/
private def sendPubAckOn (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (inbox sid : String) (stream : String) (seq : Nat) :
    Task.EAsync IO.Error (Option AckSend) := do
  match ← captureAs (sendFrame p hooks conn (serverMsg inbox sid (pubAckBody stream seq))) with
  | .ok () =>
    let completedAt ← liftIOAsync IO.monoMsNow
    liftIOAsync (p.log.note s!"ack sent {stream} {seq} {inbox} {sid}")
    pure (some { inbox, sid, completedAt })
  | .error _ =>
    liftIOAsync (p.log.note s!"ack failed send {inbox}")
    pure none

/-- Send a publish acknowledgement on the last parsed request's exact reply
inbox and SID, recording the send at the site it completed and, only when the
write succeeded, its completion instant. -/
private def sendPubAck (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (stream : String) (seq : Nat) : Task.EAsync IO.Error Unit := do
  let request ← liftIOAsync (p.state.atomically do return (← get).lastRequest)
  match request with
  | none => liftIOAsync (p.log.note s!"ack failed no-request {stream} {seq}")
  | some (inbox, _) =>
    match ← liftIOAsync (sidOf p inbox) with
    | none => liftIOAsync (p.log.note s!"ack failed no-sid {inbox}")
    | some sid =>
      match ← sendPubAckOn p hooks conn inbox sid stream seq with
      | some sent =>
        liftIOAsync (p.log.note
          s!"ack completed {stream} {seq} {sent.inbox} {sent.sid} {sent.completedAt}")
      | none => pure ()

/-- Hold the acknowledgement until the last request's parse instant plus its
own timeout plus 300 ms, then send it on that request's exact reply inbox and
SID. The success row carries the target reply inbox, SID, parse instant and
post-write completion instant; a failed write is noted and emits no success
row. -/
private def sendLateAck (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (timeoutMs : Nat) (stream : String) (seq : Nat) :
    Task.EAsync IO.Error Unit := do
  let request ← liftIOAsync (p.state.atomically do return (← get).lastRequest)
  match request with
  | none => liftIOAsync (p.log.note s!"late-ack failed no-request {stream} {seq}")
  | some (inbox, parsedAt) =>
    let target := parsedAt + timeoutMs + 300
    let now ← liftIOAsync IO.monoMsNow
    if now < target then
      let clock := Runtime.Clock.live hooks
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat (target - now)))
    let sentAt ← liftIOAsync IO.monoMsNow
    liftIOAsync (p.log.note s!"late-ack target {target} at {sentAt} {inbox}")
    match ← liftIOAsync (sidOf p inbox) with
    | none => do
      liftIOAsync (p.log.note s!"ack failed no-sid {inbox}")
      liftIOAsync (p.log.note s!"late-ack failed no-sid {inbox}")
    | some sid =>
      match ← sendPubAckOn p hooks conn inbox sid stream seq with
      | some sent =>
        liftIOAsync (p.log.note
          s!"late-ack sent {stream} {seq} {sent.inbox} {sent.sid} {parsedAt} {sent.completedAt}")
      | none =>
        liftIOAsync (p.log.note s!"late-ack failed send {inbox}")

/-- Send one message on the SID subscribed on the exact `inbox`, recording the
completed send. -/
private def sendOnInbox (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (inbox : String) (subject : String)
    (payload : ByteArray) : Task.EAsync IO.Error Unit := do
  match ← liftIOAsync (sidOf p inbox) with
  | none => liftIOAsync (p.log.note s!"MSG failed {inbox}")
  | some sid =>
    match ← captureAs (sendFrame p hooks conn (serverMsg subject sid payload)) with
    | .ok () => liftIOAsync (p.log.note
        s!"MSG sent {inbox} {sid} {subject} {bytesText payload}")
    | .error _ => liftIOAsync (p.log.note s!"MSG failed {inbox}")

/-- Perform one control and continue. Failures are recorded in the log rather
than raised, so a peer whose socket the caller already closed does not turn a
scenario observation into a setup failure. -/
private partial def controlLoop (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (LeanIn.Task.Sync.Semaphore.acquire p.wake)
  match ← liftIOAsync (takeControl p) with
  | none => pure ()
  | some (.ackNow stream seq) =>
    sendPubAck p hooks conn stream seq
    controlLoop p hooks conn
  | some (.lateAck timeoutMs stream seq) =>
    sendLateAck p hooks conn timeoutMs stream seq
    controlLoop p hooks conn
  | some (.send inbox subject payload) =>
    sendOnInbox p hooks conn inbox subject payload
    controlLoop p hooks conn

/-- The frame header of a `PUB` or `HPUB`: its subject, reply subject, declared
header bytes (for `HPUB`) and declared total body bytes. -/
private def frameHeader? (line : String) : Option (String × Option String × Option Nat × Nat) :=
  let number? (text : String) : Option Nat := text.toNat?
  match line.splitOn " " with
  | ["PUB", subject, sizeText] =>
    match number? sizeText with
    | some size => some (subject, none, none, size)
    | none => none
  | ["PUB", subject, reply, sizeText] =>
    match number? sizeText with
    | some size => some (subject, some reply, none, size)
    | none => none
  | ["HPUB", subject, headerText, totalText] =>
    match number? headerText, number? totalText with
    | some header, some total => some (subject, none, some header, total)
    | _, _ => none
  | ["HPUB", subject, reply, headerText, totalText] =>
    match number? headerText, number? totalText with
    | some header, some total => some (subject, some reply, some header, total)
    | _, _ => none
  | _ => none

/-- The message id a header block carries, when it carries the field the core
model writes. -/
private def messageIdOfBlock? (block : Nats.Headers.HeaderBlock) : Option String :=
  block.fields.findSome? fun pair =>
    if Nats.Wire.viewEqString pair.1 "Nats-Msg-Id" then Nats.Wire.viewText? pair.2
    else none

/-- Record one complete publish. A header publication's block is parsed from the
declared header bytes of the body the frame carried, so the logged message id
is a parsed field rather than text found in the trace. -/
private def handlePublish (p : JetStreamPeer) (subject : String)
    (reply? : Option String) (headerSize : Option Nat) (payloadText : String)
    (totalText : String) : Task.EAsync IO.Error Unit := do
  let block? :=
    match headerSize with
    | none => none
    | some size =>
      let headerText := String.ofList (payloadText.toList.take size)
      match Nats.Headers.parseHeaders (Nats.Wire.viewOfString headerText) with
      | .ok block => some block
      | .error _ => none
  let messageId := block?.bind messageIdOfBlock?
  match reply? with
  | none => liftIOAsync (p.log.note
      s!"PUB {subject} - {messageId.getD "-"} {totalText}")
  | some inbox =>
    let parsedAt ← liftIOAsync IO.monoMsNow
    liftIOAsync (p.state.atomically do
      let state ← get
      set { state with
              lastRequest := some (inbox, parsedAt),
              requests := state.requests ++ [inbox] })
    let sid? ← liftIOAsync (sidOf p inbox)
    liftIOAsync (p.log.note
      s!"HPUB {subject} {inbox} {messageId.getD "-"} {totalText} {payloadText}")
    match sid? with
    | some sid => liftIOAsync (p.log.note s!"REQ {subject} {inbox} {sid}")
    | none => liftIOAsync (p.log.note s!"REQ missing-sub {subject} {inbox}")
    liftIOAsync (p.log.note "request parsed")

/-- A greeting that announces header support and JetStream, the two
capabilities the caller's request and submit paths read from `INFO`. -/
private def peerInfoLine : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-jetstream-peer\",\"server_name\":\
\"transport-leanin-jetstream-peer\",\"version\":\"2.15.3\",\"proto\":1,\"headers\":true,\
\"max_payload\":1048576,\"jetstream\":true}\r\n").toUTF8

private def peerPongLine : ByteArray := "PONG\r\n".toUTF8

/-- Note one parsed line and answer every `PING`. -/
private def handleLine (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (line : String) : Task.EAsync IO.Error Unit := do
  if line.startsWith "CONNECT " then
    liftIOAsync (p.log.note "CONNECT parsed")
  else if line == "PING" then do
    let handshake ← liftIOAsync (p.state.atomically do return (← get).handshake)
    if !handshake then
      liftIOAsync (p.state.atomically do
        let state ← get
        set { state with handshake := true })
      liftIOAsync (p.log.note "startup PING parsed")
    else
      liftIOAsync (p.log.note "PING parsed")
    match ← captureAs (sendFrame p hooks conn peerPongLine) with
    | .ok () => liftIOAsync (p.log.note "PONG sent")
    | .error _ => pure ()
  else if line == "PONG" then
    liftIOAsync (p.log.note "PONG parsed")
  else if line.startsWith "SUB " then
    match line.splitOn " " with
    | ["SUB", subject, sid] => do
      liftIOAsync (p.state.atomically do
        let state ← get
        set { state with subs := state.subs ++ [(subject, sid)] })
      liftIOAsync (p.log.note s!"SUB {subject} {sid}")
    | _ => pure ()
  else if line.startsWith "UNSUB " then
    liftIOAsync (p.log.note line)
  else
    pure ()

/-- Consume every complete command and publish body the buffer holds, keeping
the incomplete tail for the next read. -/
private partial def consume (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error String := do
  match buffer.splitOn "\r\n" with
  | [] => pure buffer
  | [tail] => pure tail
  | line :: rest =>
    let after := String.intercalate "\r\n" rest
    match frameHeader? line with
    | some (subject, reply?, headerSize, total) =>
      if after.length < total + 2 then pure buffer
      else do
        let body := String.ofList (after.toList.take total)
        let afterBody := String.ofList (after.toList.drop (total + 2))
        handlePublish p subject reply? headerSize body (toString total)
        consume p hooks conn afterBody
    | none => do
        handleLine p hooks conn line
        consume p hooks conn after

/-- Read the caller's bytes until the connection ends, noting the end. -/
private partial def readCommands (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error error =>
    liftIOAsync (p.log.note s!"read error {error}")
  | .ok none => liftIOAsync (p.log.note "EOF observed")
  | .ok (some bytes) => do
    let rest ← consume p hooks conn (buffer ++ bytesText bytes)
    readCommands p hooks conn rest

/-- Greet one accepted socket, start its control loop, and parse its commands. -/
private def serveConnection (p : JetStreamPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (sendFrame p hooks conn peerInfoLine) with
  | .error _ => pure ()
  | .ok () => do
    let _ ← Task.MonadAsync.spawn (controlLoop p hooks conn)
    readCommands p hooks conn ""

/-- **Serve until the runtime stops.** One accept at a time, each body spawned so
the next accept can happen while the previous connection is still open. -/
partial def JetStreamPeer.serve (p : JetStreamPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (serveConnection p hooks conn)
  p.serve hooks

end NatsTransportLeanInTest.JetStreamPeers
