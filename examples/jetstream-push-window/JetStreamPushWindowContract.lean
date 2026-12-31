/-
  PW1: the push runtime's finite window and settlement contract.

  Two selectors drive this file.

  `PW1` runs against one isolated real `nats-server` JetStream process and
  keeps the boundary-visible outcomes: (order) with `maxInFlight = some 2`, a
  held first handler, a later handler that accepts and a successor that
  raises, the broker trace records exactly one `+ACK` on the first delivery's
  exact raw reply, exactly one `+ACK` on the second's and exactly one `-NAK` on
  the third's, in that consumer-delivery order, with the run result still the
  successor's handler failure; (default) the `Push.Config` an omitted-field
  run actually used has `maxInFlight = none`, and its live burst's peak
  handler invocations exceeds the cap-sized threshold; (zero) a
  positive-config control's `SUB` is found by the same trace detector, the
  `some 0` call returns the exact typed refusal, and no `SUB` appears on its
  distinct delivery subject.  The live selector makes no finite-cap peak
  assertion.

  `PW1-CAP` runs without a broker and drives the public `Push.run` over a
  caller-supplied fake `Push.Ops`, in two sequential phases of one invocation.
  The unbounded `none` control runs first over its own fake input and
  handlers: it applies the same delivery-3 gate and positively produces the
  third START and the zero-END fourth-read entrance through the same
  detectors; its release then opens its gates, closes its fake input and
  joins its run before the capped candidate starts.  The capped candidate
  runs second: six scripted deliveries, `some 2`, and the first two handlers
  gated.  The caller-owned fake `Ops.next` withholds delivery 3 until both
  first-two handler STARTs are recorded, under a bounded setup watchdog that
  never opens a gate.  The actual `Ops.next` read log then shows delivery 3
  was returned and the first two handlers are active; a 1000 ms monotonic
  absence observation then shows neither a handler START beyond the first two
  nor a fourth-read entrance while the gates remain closed.  The observer
  never releases.  The capped run's unconditional cleanup marks the release,
  opens the handler gate, closes the fake input and joins the run on every
  outcome; after that release the finite run's post-release fourth-read
  entrance must observe an END already recorded.  Each phase's cleanup is
  unconditional, and the control's positive observation happens before any
  release.  The fourth read publishes a synchronous entrance
  snapshot (the handler END count and the gate state) before its wait, and
  separately records whether the candidate third START became active before
  the recorder's release marker.  A fourth-read entrance before any END is the
  detector of a run without the window; it is the cap red only with that
  pre-release over-limit START, and without it the case is reported as no
  valid red, not as a cap assertion.  A pre-release START beyond the first two
  is likewise the cap red only when the same recorder snapshot has more than
  the cap's worth of invocations active at that START; at most two active is
  no valid red.  The post-release assertion requires a new entrance made
  after the gate opened whose END count is already positive.  The capped
  run's full-sequence peak is the fixed-path green check, applied only after
  that bounded absence and post-release entrance; a cap red, a no-valid-red
  result or a setup failure is classified by its own observations, never by
  that peak.

  The live driver reads the broker's `-DV` trace at the path the harness
  passes as its second argument and in
  `NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG`; the broker's port is the first
  argument and `NATS_JETSTREAM_PUSH_WINDOW_PORT`.  `PW1-CAP` takes no broker
  argument and reads no broker trace.  Every handler gate is a caller latch,
  and `Ops.nowMs` is fixed to zero so no acknowledgement wait expires.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push
import Lean.Data.Json

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime
open Std
open Std.Async

namespace JetStreamPushWindowContract

open Lean

/-- The live scenario's property, as the line a run reports. -/
private def liveCheckName : String :=
  "PW1 jetstream push window (live): a capped run settles accepted deliveries, including a handler failure's NAK, in consumer-delivery order; the omitted default is unbounded; a zero window is refused before subscribing"

/-- The focused fake-transport scenario's property, as the line a run reports. -/
private def capCheckName : String :=
  "PW1-CAP jetstream push window (fake transport): with maxInFlight = some 2 the runtime reads delivery 3 and starts no further handler invocation and reads no delivery 4 while the first two handlers are active, and the maxInFlight = none control produces the third START and the zero-END delivery-4 read through the same detectors"

/-- The finite window the order case configures. -/
private def capLimit : Nat := 2

/-- The text the successor handler raises in the order case. -/
private def successorFault : String :=
  "pw1 successor handler raised after a later delivery accepted"

/-- The text the runtime reports for `successorFault`: the caught exception is
rendered with `toString`, so the expected handler message is derived the same
way rather than retyped. -/
private def successorFaultText : String := toString (IO.userError successorFault)

/-- The diagnostic a zero window is refused with. -/
private def zeroDiagnostic : String :=
  "invalid Push config: maxInFlight must be positive"

/-- The order case's stream, work subject, delivery subject and consumer. -/
private def orderStream : String := "PW1ORDER"
private def orderWork : String := "pw1.order.work"
private def orderDelivery : String := "pw1.order.deliver"
private def orderConsumer : String := "pw1-order-worker"
private def orderFirst : String := "pw1-order-first"
private def orderSecond : String := "pw1-order-second"
private def orderThird : String := "pw1-order-third"

/-- The default case's omitted-field stream, subject and consumer.  The config
passed to `Push.run` omits `maxInFlight`, so it carries the public default;
the assertion binds that same value. -/
private def defaultAnyStream : String := "PW1DEFANY"
private def defaultAnyWork : String := "pw1.defany.work"
private def defaultAnyDelivery : String := "pw1.defany.deliver"
private def defaultAnyConsumer : String := "pw1-defany-worker"
private def defaultAnyBatch : List String :=
  ["pw1-defany-01", "pw1-defany-02", "pw1-defany-03",
   "pw1-defany-04", "pw1-defany-05", "pw1-defany-06"]

/-- The zero case's distinct delivery subject, and the positive-config
control's distinct delivery subject.  Neither has a consumer: the control's
real `SUB` proves the trace detector can find a subscription. -/
private def zeroControlSubject : String := "pw1.zero.control.deliver"
private def zeroSubject : String := "pw1.zero.deliver"

/-! ## Small waiting helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- Poll `ready` until it holds or `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  pollUntil deadline ready

/-- A bounded wait for a run task's completion. -/
private abbrev RunTask := Task (Except IO.Error (Except (Push.Failure ClientError) Unit))

private partial def awaitRun (task : RunTask) (deadline : Nat) :
    IO (Option (Except IO.Error (Except (Push.Failure ClientError) Unit))) := do
  if ← IO.hasFinished task then
    return some (← IO.wait task)
  if (← IO.monoMsNow) ≥ deadline then return none
  sleepMillis 10
  awaitRun task deadline

/-! ## The caller's gates -/

/-- A one-shot release the caller opens when the state it waits on is observed.
A handler waits on it instead of on elapsed time, so a case's completion order
is the order the caller releases. -/
private structure Gate where
  opened : Std.Mutex Bool
  changed : Std.Condvar

private def Gate.new : IO Gate := do
  return { opened := ← Std.Mutex.new false, changed := ← Std.Condvar.new }

/-- Open the gate and wake every waiter. -/
private def Gate.release (gate : Gate) : IO Unit := do
  gate.opened.atomically do
    set true
  gate.changed.notifyAll

private def Gate.isOpen (gate : Gate) : IO Bool :=
  gate.opened.atomically do return (← get)

/-- Block until the gate has been opened. -/
private def Gate.wait (gate : Gate) : IO Unit :=
  gate.opened.atomicallyOnce gate.changed
    (fun opened => do return (← opened.get))
    (fun _ => pure ())

private partial def awaitGate (gate : Gate) (deadline : Nat) : IO Bool := do
  if ← gate.isOpen then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitGate gate deadline

/-! ## The delivery-keyed handler events -/

/-- Whether a handler invocation is starting or has ended. -/
private inductive EventKind where
  /-- The handler invocation entered. -/
  | start
  /-- The handler invocation ended, including on the path where it raised. -/
  | stop
  deriving Repr, DecidableEq, BEq

/-- One handler invocation's boundary, keyed by the delivery it handled: the
payload, the parsed delivery identity and the exact raw acknowledgement reply
the delivery carried. -/
private structure HandlerEvent where
  /-- Whether the invocation started or ended. -/
  kind : EventKind
  /-- The delivered payload. -/
  payload : String
  /-- The delivery's stream sequence, when its reply parsed. -/
  streamSeq : Option Nat
  /-- The delivery's consumer sequence, when its reply parsed. -/
  consumerSeq : Option Nat
  /-- The delivery's exact raw acknowledgement reply, as received. -/
  reply : Option String
  deriving Repr, DecidableEq, BEq

/-- The handler invocations' recorded START/END events in recording order, and
the event count at which the cleanup marked the release.  The events and the
marker share one mutex, so a START's position relative to the release is
decided on one snapshot. -/
private structure RecorderState where
  events : List HandlerEvent
  releasedAt : Option Nat

private structure Recorder where
  state : Std.Mutex RecorderState

private def Recorder.new : IO Recorder := do
  let state ← Std.Mutex.new ({ events := [], releasedAt := none } : RecorderState)
  return { state := state }

private def Recorder.record (recorder : Recorder) (event : HandlerEvent) : IO Unit :=
  recorder.state.atomically do
    let current ← get
    set { current with events := current.events ++ [event] }

private def Recorder.snapshot (recorder : Recorder) : IO (List HandlerEvent) :=
  recorder.state.atomically do return (← get).events

/-- Mark the cleanup's release point under the same mutex the handler STARTs
use; events recorded before this marker are pre-release. -/
private def Recorder.markReleased (recorder : Recorder) : IO Unit :=
  recorder.state.atomically do
    let current ← get
    set { current with releasedAt := some current.events.length }

private def Recorder.eventsAndRelease (recorder : Recorder) :
    IO (List HandlerEvent × Option Nat) :=
  recorder.state.atomically do
    let current ← get
    return (current.events, current.releasedAt)

/-- The peak number of simultaneously active handler invocations, computed
from the recorded START/END events in order.  A raising handler's END is
recorded on its `finally` path, so it releases its active count like any
other. -/
private def peakActive (events : List HandlerEvent) : Nat :=
  let rec go (active peak : Nat) : List HandlerEvent → Nat
    | [] => peak
    | event :: rest =>
      match event.kind with
      | .start =>
        let active := active + 1
        let peak := if peak < active then active else peak
        go active peak rest
      | .stop => go (active - 1) peak rest
  go 0 0 events

/-- The number of handler invocations whose START has no recorded END. -/
private def activeAfter (events : List HandlerEvent) : Nat :=
  events.foldl
    (fun active event =>
      match event.kind with
      | .start => active + 1
      | .stop => active - 1)
    0

private def startsFor (events : List HandlerEvent) (payload : String) :
    List HandlerEvent :=
  events.filter fun event => event.kind == .start && event.payload == payload

private def endsFor (events : List HandlerEvent) (payload : String) :
    List HandlerEvent :=
  events.filter fun event => event.kind == .stop && event.payload == payload

/-- The payload of a delivered message, as the caller's handler reads it. -/
private def payloadOf (message : Nats.Msg) : String :=
  match Nats.Wire.viewText? message.payload with
  | some text => text
  | none => s!"<{message.payload.toByteArray.size} non-text bytes>"

/-- The delivery's exact raw acknowledgement reply, as received. -/
private def replyOf (message : Nats.Msg) : Option String :=
  message.reply.bind fun view => Nats.Wire.viewText? view

/-- Wrap a handler so each invocation records its delivery-keyed START before
the work and its END in a `finally`, including the path where it raises. -/
private def recordingHandler (recorder : Recorder)
    (behaviour : String → IO Push.Outcome) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    let payload := payloadOf message
    let event : HandlerEvent :=
      { kind := .start
        payload
        streamSeq := address.map (fun parsed => parsed.streamSeq)
        consumerSeq := address.map (fun parsed => parsed.consumerSeq)
        reply := replyOf message }
    recorder.record event
    try
      behaviour payload
    finally
      recorder.record ({ event with kind := .stop })

private def payloadHandled (events : List HandlerEvent) (payload : String) : Bool :=
  !(startsFor events payload).isEmpty && !(endsFor events payload).isEmpty

private def payloadStarted (events : List HandlerEvent) (payload : String) : Bool :=
  !(startsFor events payload).isEmpty

private partial def awaitStarted (recorder : Recorder) (batch : List String)
    (deadline : Nat) : IO Bool := do
  let events ← recorder.snapshot
  if batch.all (fun payload => payloadStarted events payload) then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitStarted recorder batch deadline

private partial def awaitHandled (recorder : Recorder) (batch : List String)
    (deadline : Nat) : IO Bool := do
  let events ← recorder.snapshot
  if batch.all (fun payload => payloadHandled events payload) then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitHandled recorder batch deadline
/-- Poll the recorded handler events until more than `threshold` handler
invocations are concurrently active, or `deadline` passes. -/
private partial def awaitPeakAbove (recorder : Recorder) (threshold : Nat)
    (deadline : Nat) : IO Bool := do
  let events ← recorder.snapshot
  if peakActive events > threshold then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitPeakAbove recorder threshold deadline


/-! ## The broker's protocol trace -/

/-- One trace line, with its position in the trace, the connection id the
server named it by, and the protocol text after that id. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String
  deriving Repr

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself, leaving the protocol text. -/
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

private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced `SUB`, with the connection that issued it. -/
private structure SubRow where
  ordinal : Nat
  cid : Nat
  subject : String
  queue : Option String
  sid : String
  deriving Repr

/-- The `SUB` a trace row records, when it records one. -/
private def subRow? (row : TraceRow) : Option SubRow :=
  match row.text.dropPrefix? "<<- [SUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := none, sid }
      | [subject, queue, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := some queue, sid }
      | _ => none
    | none => none
  | none => none

private def allSubRows (rows : List TraceRow) : List SubRow :=
  rows.filterMap subRow?

private def subsOn (rows : List TraceRow) (subject : String) : List SubRow :=
  (allSubRows rows).filter fun sub => sub.subject == subject

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  subject : String
  sid : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := none, headerSize := none, totalSize }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := some reply, headerSize := none, totalSize }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "->> [HMSG " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, sid, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, sid, reply, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  subject : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The inbound `PUB` or `HPUB` a trace row records, when it records one. -/
private def inboundPublication? (text : String) : Option InboundPublication :=
  match text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, reply := none, headerSize := none, totalSize }
        | none => none
      | [subject, reply, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, reply := some reply, headerSize := none, totalSize }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, reply, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a payload trace row records, when it records a complete printable
body.  The row after the marker is a JSON array whose first element is the
body string. -/
private def payloadText? (text : String) : Option String :=
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOfTrace inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOfTrace inner.toString
    | none => none
where
  payloadOfTrace (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a header row: the next row on the same connection
in the same direction. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  match rest.find? (fun row => outboundRow row == outboundRow header) with
  | some row => payloadText? row.text
  | none => none

/-- One inbound publication, with its trace position, connection and the body
the next same-direction payload line recorded. -/
private structure InboundEntry where
  ordinal : Nat
  cid : Nat
  publication : InboundPublication
  body : Option String

/-- Every inbound publication the trace records, paired with the payload row
that follows it in the same direction on the same connection. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          { ordinal := header.ordinal, cid, publication, body := pairedPayload? header rest } ::
            collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- One broker delivery: the outbound message an acknowledgement reply and the
payload row that followed it on that connection. -/
private structure DeliveryRow where
  ordinal : Nat
  cid : Nat
  subject : String
  sid : String
  reply : String
  headerSize : Option Nat
  totalSize : Nat
  body : Option String
  deriving Repr

/-- Every outbound message carrying a reply subject, paired with the payload
row that followed it in the same direction on the same connection. -/
private def deliveryRows (rows : List TraceRow) : List DeliveryRow :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List DeliveryRow
      | [] => []
      | header :: rest =>
        match outboundMessage? header.text with
        | some message =>
          match message.reply with
          | some reply =>
            { ordinal := header.ordinal, cid, subject := message.subject, sid := message.sid,
              reply, headerSize := message.headerSize, totalSize := message.totalSize,
              body := pairedPayload? header rest } :: collect rest
          | none => collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- The inbound publications on one exact raw acknowledgement reply. -/
private def settlementsOn (rows : List TraceRow) (reply : String) : List InboundEntry :=
  (inboundEntries rows).filter fun entry => entry.publication.subject == reply

/-- Read the broker's verbose protocol trace from the harness-provided path. -/
private def readTrace (path : String) : IO (List TraceRow) := do
  traceRows <$> IO.FS.readFile path

private def hasSubOn (tracePath : String) (subject : String) : IO Bool := do
  let rows ← readTrace tracePath
  return !(subsOn rows subject).isEmpty

private partial def awaitSubscribed (tracePath : String) (subject : String)
    (deadline : Nat) : IO Bool := do
  if ← hasSubOn tracePath subject then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 20
  awaitSubscribed tracePath subject deadline

/-- Wait, within a bounded deadline, for every expected settlement to appear
in the trace.  The wait only lets the broker record what already happened;
the assertions read the trace's own order. -/
private partial def awaitSettlements (tracePath : String)
    (expected : List (String × String)) (deadline : Nat) : IO Bool := do
  let rows ← readTrace tracePath
  let recorded : String × String → Bool := fun entry =>
    let reply := entry.1
    let body := entry.2
    (settlementsOn rows reply).any fun settlement => settlement.body == some body
  if expected.all recorded then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitSettlements tracePath expected deadline

private def settlementOrdinals (rows : List TraceRow) (reply : String) : List Nat :=
  (settlementsOn rows reply).map fun entry => entry.ordinal

/-! ## The consumer, its settings and the caller's operations -/

/-- Sleep-independent connection to the harness's broker. -/
private def startClient (port : UInt16) : IO Client := do
  match ← TransportBridge.start { host := "127.0.0.1", port } with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"could not connect to nats://127.0.0.1:{port}: {error.message}")

/-- A JetStream API error in words. -/
private def describe (error : ApiError) : String :=
  match error.description with
  | some description => s!"{error.code} ({description})"
  | none => toString error.code

/-- Send one administration request and return the reply's text. -/
private def exchange (client : Client) (subject : String) (body : Json)
    (timeoutMs : Nat) : IO (Except String String) := do
  match ← client.request subject body.compress.toUTF8 timeoutMs with
  | .error error => return .error s!"the request on {subject} was refused: {error.message}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | some text => return .ok text
    | none => return .error s!"the answer on {subject} is not UTF-8 text"
  | .ok (.error reason) => return .error s!"no answer on {subject}: {repr reason}"

/-- The stream's configuration: unlimited limits retention with file storage. -/
private def streamConfig (name subject : String) : StreamConfig where
  name := name
  subjects := #[subject]
  retention := .limits
  storage := .file
  max_consumers := -1
  max_msgs := -1
  max_msgs_per_subject := -1
  max_bytes := -1
  max_age := 0
  max_msg_size := -1
  discard := .old
  num_replicas := 1
  no_ack := false
  duplicate_window := 0

/-- The durable explicit-ack push consumer on its own delivery subject. -/
private def consumerConfig (consumer filterSubject deliverSubject : String) :
    ConsumerConfig where
  name := some consumer
  durable_name := some consumer
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some filterSubject
  deliver_subject := some deliverSubject
  deliver_group := none
  max_ack_pending := none
  max_waiting := none

/-- Ensure a stream exists: `STREAM.INFO` decides, and only the server's 404
creates. -/
private def ensureStream (client : Client) (name subject : String) : IO Unit := do
  let request ←
    match Api.Stream.InfoRequest.make? name none with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => throw (IO.userError message)
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message =>
      throw (IO.userError s!"could not decode the {name} stream info: {message}")
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        throw (IO.userError s!"the {name} stream info failed: {describe apiError}")
      let create ←
        match Api.Stream.CreateRequest.make? name (streamConfig name subject) with
        | .ok create => pure create
        | .error message => throw (IO.userError message)
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => throw (IO.userError message)
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message =>
          throw (IO.userError s!"could not decode the {name} stream creation: {message}")
        | .ok (.ok _) => pure ()
        | .ok (.error createError) =>
          throw (IO.userError s!"could not create the {name} stream: {describe createError}")

/-- Ensure a durable push consumer exists: `CONSUMER.INFO` decides and only a
404 creates. -/
private def ensureConsumer (client : Client) (stream consumer : String)
    (config : ConsumerConfig) : IO Unit := do
  let request ←
    match Api.Consumer.InfoRequest.make? stream consumer with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => throw (IO.userError message)
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      throw (IO.userError s!"could not decode the {consumer} consumer info: {message}")
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        throw (IO.userError s!"the {consumer} consumer info failed: {describe apiError}")
      let create ←
        match Api.Consumer.CreateRequest.make? stream consumer stream config with
        | .ok create => pure create
        | .error message => throw (IO.userError message)
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => throw (IO.userError message)
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          throw (IO.userError s!"could not decode the {consumer} consumer creation: {message}")
        | .ok (.ok _) => pure ()
        | .ok (.error createError) =>
          throw (IO.userError s!"could not create the {consumer} consumer: {describe createError}")

/-- The server's default acknowledgement wait, in nanoseconds. -/
private def defaultAckWaitNs : Nat := 30_000_000_000

/-- A wire `ack_wait` in the runtime's millisecond unit, rounded up so the
runtime never observes a shorter wait than the server names. -/
private def ackWaitMs (config : ConsumerConfig) : Nat :=
  let nanoseconds := config.ack_wait.getD defaultAckWaitNs
  (nanoseconds + 999_999) / 1_000_000

/-- A wire delivery bound as the runtime's normalized value. -/
private def boundOf (value : Option Int) : Option Nat :=
  match value with
  | some bound => if bound > 0 then some bound.toNat else none
  | none => none

/-- The delivery configuration a consumer's settings describe. -/
private def deliveryConfigOf (consumer : ConsumerConfig) : Delivery.Config where
  ackPolicy := consumer.ack_policy
  ackWait := ackWaitMs consumer
  maxDeliver := boundOf consumer.max_deliver
  maxAckPending := boundOf consumer.max_ack_pending

/-- The public configuration for a consumer, with `maxInFlight` omitted so the
value carries the public default. -/
private def pushConfigOf (consumer : ConsumerConfig) (fallback : String) :
    Push.Config where
  delivery := deliveryConfigOf consumer
  subject := consumer.deliver_subject.getD fallback
  deliverGroup := consumer.deliver_group

/-- The public configuration for a consumer with an explicit positive finite
window. -/
private def cappedConfig (consumer : ConsumerConfig) (fallback : String)
    (limit : Nat) : Push.Config :=
  let base := pushConfigOf consumer fallback
  { base with maxInFlight := some limit }

/-- The delivery configuration the explicit-configuration cases use. -/
private def plainDelivery : Delivery.Config where
  ackPolicy := .explicit
  ackWait := 30_000
  maxDeliver := none
  maxAckPending := none

/-- A configuration with an explicit `maxInFlight`, for the two cases that do
not need a consumer's administration record. -/
private def explicitConfig (subject : String) (limit : Nat) : Push.Config where
  delivery := plainDelivery
  subject := subject
  maxInFlight := some limit

/-- The acknowledgement body a settlement command publishes. -/
private def acknowledgementBody : Delivery.Settlement → Nats.Wire.Bytes
  | .ack => Ack.AckKind.body .ack
  | .nak _ => Ack.AckKind.body .nak
  | .working _ => Ack.AckKind.body .inProgress
  | .term => Ack.AckKind.body .term

/-- The transport operations one case drives: real LeanIn subscription, reading,
flushing and settlement, with the caller's own gates observing the runtime's
post-subscribe flush and its failure withdrawal, and the fixed clock. -/
private def caseOps (flushed withdrew : Gate)
    (subscription : Std.Mutex (Option Subscription)) :
    Push.Ops Client Subscription ClientError :=
  let subscribeAndRecord (client : Client) (subject : String) (group : Option String) :
      IO (Except ClientError Subscription) := do
    let result ←
      match group with
      | none => client.subscribe subject
      | some queueGroup => client.subscribeWithQueue subject queueGroup
    match result with
    | .ok captured =>
      subscription.atomically do
        set (some captured)
      pure (.ok captured)
    | .error error => pure (.error error)
  { subscribe := fun client subject => subscribeAndRecord client subject none
    subscribeWithQueue := fun client subject group =>
      subscribeAndRecord client subject group
    unsubscribe := fun client captured => do
      Gate.release withdrew
      client.unsubscribe captured
    next := fun captured => Subscription.next captured
    settle := fun client subject settlement =>
      client.publish subject (acknowledgementBody settlement)
    nowMs := pure 0
    flush := fun client timeoutMs => do
      let result ← client.flush timeoutMs
      match result with
      | .ok () => do
        Gate.release flushed
        pure (.ok ())
      | .error error => pure (.error error)
    errorMessage := fun error => error.message }

private partial def awaitSubscriptionCaptured
    (subscription : Std.Mutex (Option Subscription)) (deadline : Nat) : IO Bool := do
  let captured ← subscription.atomically do return (← get).isSome
  if captured then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitSubscriptionCaptured subscription deadline

/-- Publish a batch on the work subject and flush the administration client. -/
private def publishBatch (client : Client) (subject : String) (batch : List String) :
    IO Unit := do
  for payload in batch do
    match ← client.publish subject payload.toUTF8 with
    | .error error =>
      throw (IO.userError
        s!"the publication of {repr payload} on {subject} was refused: {error.message}")
    | .ok () => pure ()
  match ← client.flush 5000 with
  | .error error =>
    throw (IO.userError s!"the flush after publishing on {subject} was refused: {error.message}")
  | .ok () => pure ()

/-- A push failure in words. -/
private def describeFailure : Push.Failure ClientError → String
  | .transport error => s!"a transport failure: {error.message}"
  | .handler message => s!"a handler failure: {repr message}"
  | .missingAcknowledgementAddress =>
    "a settlement-requiring delivery carried no acknowledgement address"

/-! ## The observations -/

/-- What one live case observed. -/
private structure Observation where
  /-- The published payloads, in publication order. -/
  batch : List String
  /-- The delivery-keyed handler START/END events in recording order. -/
  events : List HandlerEvent
  /-- The broker trace's rows. -/
  rows : List TraceRow
  /-- The run result, or the reason a clean completion could not be read. -/
  result : Except String (Except (Push.Failure ClientError) Unit)

/-- One case's report: its summary lines and the problems its assertions
found. -/
private structure CaseReport where
  label : String
  summary : List String
  problems : List String

private structure BurstSpec where
  label : String
  stream : String
  work : String
  delivery : String
  consumer : String
  batch : List String
  config : Push.Config

private structure OrderSpec where
  label : String
  stream : String
  work : String
  delivery : String
  consumer : String
  config : Push.Config
  first : String
  second : String
  third : String

/-- The settlement body the order case expects for a payload: the first and
the later accepting delivery acknowledge, and the raising successor is
negative-acknowledged. -/
private def orderBodyFor (spec : OrderSpec) (payload : String) : String :=
  if payload == spec.third then "-NAK" else "+ACK"

/-! ## Running the burst cases -/

/-- Run one unbounded burst against a fresh stream and consumer: start the
run, wait for its real subscription and post-subscribe flush, publish the
burst, release the handlers once more than `capLimit` handler invocations are
concurrently active, then await every delivery's handler to start and end, let
the settlements reach the broker, then end the caller-owned client so the run
returns. -/
private def runBurst (port : UInt16) (tracePath : String) (spec : BurstSpec) :
    IO (Except String Observation) := do
  let admin ← startClient port
  let runClient ← startClient port
  let recorder ← Recorder.new
  let gate ← Gate.new
  let flushed ← Gate.new
  let withdrew ← Gate.new
  let subscription ← Std.Mutex.new (none : Option Subscription)
  let ops := caseOps flushed withdrew subscription
  let handler := recordingHandler recorder fun _ => do
    Gate.wait gate
    pure .ack
  let body : IO (Except String Observation) := do
    ensureStream admin spec.stream spec.work
    ensureConsumer admin spec.stream spec.consumer
      (consumerConfig spec.consumer spec.work spec.delivery)
    let task ← IO.asTask (Push.run ops runClient spec.config handler)
    let captured ← awaitSubscriptionCaptured subscription ((← IO.monoMsNow) + 10000)
    if !captured then
      throw (IO.userError "the push run did not subscribe within 10000 ms")
    let flushedOk ← awaitGate flushed ((← IO.monoMsNow) + 10000)
    if !flushedOk then
      throw (IO.userError
        "the push run's post-subscribe flush did not complete within 10000 ms")
    let subscribed ← awaitSubscribed tracePath spec.delivery ((← IO.monoMsNow) + 10000)
    if !subscribed then
      throw (IO.userError
        s!"the broker trace shows no SUB on {repr spec.delivery} within 10000 ms")
    publishBatch admin spec.work spec.batch
    let active ← awaitPeakAbove recorder capLimit ((← IO.monoMsNow) + 15000)
    if !active then
      throw (IO.userError
        s!"the unbounded burst did not reach more than {capLimit} concurrent handler invocations within 15000 ms")
    Gate.release gate
    let handled ← awaitHandled recorder spec.batch ((← IO.monoMsNow) + 15000)
    if !handled then
      throw (IO.userError
        "not every published delivery's handler started and ended within 15000 ms")
    let events ← recorder.snapshot
    let expected := spec.batch.filterMap fun payload =>
      (startsFor events payload).head?.bind fun event =>
        event.reply.map fun reply => (reply, "+ACK")
    let settled ← awaitSettlements tracePath expected ((← IO.monoMsNow) + 5000)
    if !settled then
      throw (IO.userError
        "not every delivery's settlement reached the broker within 5000 ms")
    let _ ← runClient.close
    match ← awaitRun task ((← IO.monoMsNow) + 10000) with
    | none =>
      throw (IO.userError "the push run did not finish within 10000 ms after the client closed")
    | some (.ok outcome) =>
      let events ← recorder.snapshot
      let rows ← readTrace tracePath
      pure (.ok { batch := spec.batch, events, rows, result := .ok outcome })
    | some (.error error) =>
      let events ← recorder.snapshot
      let rows ← readTrace tracePath
      pure (.ok { batch := spec.batch, events, rows, result := .error (toString error) })
  let result ←
    try body
    catch error => pure (.error (toString error))
  Gate.release gate
  let _ ← runClient.close
  let _ ← admin.close
  pure result

/-- Run the exception-order case: hold the first delivery's handler, let the
second accept, let the third raise, wait for the runtime's own failure
withdrawal, and only then release the first.  The settlements the runtime
publishes are read from the trace by their exact raw replies. -/
private def runOrder (port : UInt16) (tracePath : String) (spec : OrderSpec) :
    IO (Except String Observation) := do
  let admin ← startClient port
  let runClient ← startClient port
  let recorder ← Recorder.new
  let releaseFirst ← Gate.new
  let flushed ← Gate.new
  let withdrew ← Gate.new
  let subscription ← Std.Mutex.new (none : Option Subscription)
  let ops := caseOps flushed withdrew subscription
  let handler := recordingHandler recorder fun payload => do
    if payload == spec.first then do
      Gate.wait releaseFirst
      pure .ack
    else if payload == spec.second then
      pure .ack
    else
      throw (IO.userError successorFault)
  let body : IO (Except String Observation) := do
    ensureStream admin spec.stream spec.work
    ensureConsumer admin spec.stream spec.consumer
      (consumerConfig spec.consumer spec.work spec.delivery)
    let task ← IO.asTask (Push.run ops runClient spec.config handler)
    let captured ← awaitSubscriptionCaptured subscription ((← IO.monoMsNow) + 10000)
    if !captured then
      throw (IO.userError "the push run did not subscribe within 10000 ms")
    let flushedOk ← awaitGate flushed ((← IO.monoMsNow) + 10000)
    if !flushedOk then
      throw (IO.userError
        "the push run's post-subscribe flush did not complete within 10000 ms")
    let subscribed ← awaitSubscribed tracePath spec.delivery ((← IO.monoMsNow) + 10000)
    if !subscribed then
      throw (IO.userError
        s!"the broker trace shows no SUB on {repr spec.delivery} within 10000 ms")
    publishBatch admin spec.work [spec.first, spec.second, spec.third]
    -- The runtime records the handler failure and withdraws the subscription
    -- before the held predecessor may be released: releasing earlier would let
    -- the predecessor settle before the failure has stopped new reads.
    let withdrawn ← awaitGate withdrew ((← IO.monoMsNow) + 10000)
    if !withdrawn then
      throw (IO.userError
        "the runtime did not withdraw the subscription after the successor raised within 10000 ms")
    let started ← awaitStarted recorder [spec.first, spec.second, spec.third]
      ((← IO.monoMsNow) + 10000)
    if !started then
      throw (IO.userError
        "not every order delivery's handler started within 10000 ms")
    Gate.release releaseFirst
    let events ← recorder.snapshot
    let expected := [spec.first, spec.second, spec.third].filterMap fun payload =>
      (startsFor events payload).head?.bind fun event =>
        event.reply.map fun reply => (reply, orderBodyFor spec payload)
    -- The wait is evidence, not a setup gate: a settlement the runtime does
    -- not publish is what the order assertion reports below.
    let _ ← awaitSettlements tracePath expected ((← IO.monoMsNow) + 5000)
    let _ ← runClient.close
    match ← awaitRun task ((← IO.monoMsNow) + 10000) with
    | none =>
      throw (IO.userError "the push run did not finish within 10000 ms after the client closed")
    | some (.ok outcome) =>
      let events ← recorder.snapshot
      let rows ← readTrace tracePath
      pure (.ok
        { batch := [spec.first, spec.second, spec.third]
          events, rows, result := .ok outcome })
    | some (.error error) =>
      let events ← recorder.snapshot
      let rows ← readTrace tracePath
      pure (.ok
        { batch := [spec.first, spec.second, spec.third]
          events, rows, result := .error (toString error) })
  let result ←
    try body
    catch error => pure (.error (toString error))
  Gate.release releaseFirst
  let _ ← runClient.close
  let _ ← admin.close
  pure result

/-! ## Running the zero-window case -/

/-- How a zero-window call started: it subscribed (the pre-fix behavior), it
returned before subscribing (the refused behavior), or neither was observed
within the deadline. -/
private inductive ZeroStart where
  | subscribed (subscription : Subscription)
  | refused
  | timingOut

private partial def awaitZeroStart (task : RunTask)
    (subscription : Std.Mutex (Option Subscription)) (deadline : Nat) :
    IO ZeroStart := do
  let captured ← subscription.atomically do return (← get)
  match captured with
  | some captured => return .subscribed captured
  | none =>
    if ← IO.hasFinished task then return .refused
    else if (← IO.monoMsNow) ≥ deadline then return .timingOut
    else do
      sleepMillis 10
      awaitZeroStart task subscription deadline

/-- What the zero-window case observed. -/
private structure ZeroObservation where
  controlFound : Bool
  controlResult : Except String (Except (Push.Failure ClientError) Unit)
  zeroResult : Except String (Except (Push.Failure ClientError) Unit)
  zeroSubs : List SubRow

/-- Run the zero-window case: a real positive-config control subscribes on its
own distinct subject so the same trace detector affirms it can find a `SUB`;
then `some 0` is invoked on a second distinct subject.  A run that subscribes
instead of refusing is ended through the subscription it actually made. -/
private def runZero (port : UInt16) (tracePath : String) :
    IO (Except String ZeroObservation) := do
  let controlClient ← startClient port
  let controlFlushed ← Gate.new
  let controlWithdrew ← Gate.new
  let controlSubscription ← Std.Mutex.new (none : Option Subscription)
  let controlOps :=
    caseOps controlFlushed controlWithdrew controlSubscription
  let controlTask ← IO.asTask
    (Push.run controlOps controlClient (explicitConfig zeroControlSubject 1)
      (fun _ _ => pure .ack))
  let controlCaptured ← awaitSubscriptionCaptured controlSubscription
    ((← IO.monoMsNow) + 10000)
  if !controlCaptured then
    let _ ← controlClient.close
    throw (IO.userError "the positive-config control did not subscribe within 10000 ms")
  let controlFlushedOk ← awaitGate controlFlushed ((← IO.monoMsNow) + 10000)
  let controlFound ←
    if controlFlushedOk then
      awaitSubscribed tracePath zeroControlSubject ((← IO.monoMsNow) + 10000)
    else
      pure false
  let _ ← controlClient.close
  let controlResult ←
    match ← awaitRun controlTask ((← IO.monoMsNow) + 10000) with
    | some (.ok outcome) => pure (.ok outcome)
    | some (.error error) => pure (.error s!"the positive-config control raised: {error}")
    | none => pure (.error "the positive-config control did not finish within 10000 ms")
  if !controlFound then
    throw (IO.userError
      s!"the broker trace shows no SUB on {repr zeroControlSubject} for the positive-config control, so the detector is not proven")
  let zeroClient ← startClient port
  let zeroFlushed ← Gate.new
  let zeroWithdrew ← Gate.new
  let zeroSubscription ← Std.Mutex.new (none : Option Subscription)
  let zeroOps := caseOps zeroFlushed zeroWithdrew zeroSubscription
  let zeroTask ← IO.asTask
    (Push.run zeroOps zeroClient (explicitConfig zeroSubject 0)
      (fun _ _ => pure .ack))
  let zeroStart ← awaitZeroStart zeroTask zeroSubscription ((← IO.monoMsNow) + 10000)
  match zeroStart with
  | .timingOut =>
    let _ ← zeroClient.close
    throw (IO.userError
      "the some 0 run neither refused nor subscribed within 10000 ms")
  | .subscribed captured =>
    -- The run subscribed.  Let its own post-subscribe flush complete, confirm
    -- the trace recorded the real SUB, then withdraw the captured
    -- subscription and end the caller-owned client so the reading loop
    -- returns rather than waiting on the mailbox.
    let zeroFlushedOk ← awaitGate zeroFlushed ((← IO.monoMsNow) + 10000)
    if !zeroFlushedOk && !(← IO.hasFinished zeroTask) then
      let _ ← zeroClient.close
      throw (IO.userError
        "the some 0 run's post-subscribe flush did not complete within 10000 ms")
    let observed ← awaitSubscribed tracePath zeroSubject ((← IO.monoMsNow) + 10000)
    if !observed then
      let _ ← zeroClient.close
      throw (IO.userError
        s!"the some 0 run subscribed but the trace shows no SUB on {repr zeroSubject} within 10000 ms")
    let _ ← zeroClient.unsubscribe captured
    let _ ← zeroClient.close
    let zeroResult ←
      match ← awaitRun zeroTask ((← IO.monoMsNow) + 10000) with
      | some (.ok outcome) => pure (.ok outcome)
      | some (.error error) => pure (.error s!"the some 0 run raised: {error}")
      | none => pure (.error "the some 0 run did not finish within 10000 ms")
    let rows ← readTrace tracePath
    pure (.ok
      { controlFound, controlResult, zeroResult
        zeroSubs := subsOn rows zeroSubject })
  | .refused =>
    let zeroResult ←
      match ← awaitRun zeroTask ((← IO.monoMsNow) + 10000) with
      | some (.ok outcome) => pure (.ok outcome)
      | some (.error error) => pure (.error s!"the some 0 run raised: {error}")
      | none => pure (.error "the some 0 run did not finish within 10000 ms")
    let _ ← zeroClient.close
    let rows ← readTrace tracePath
    pure (.ok
      { controlFound, controlResult, zeroResult
        zeroSubs := subsOn rows zeroSubject })

/-! ## The assertions -/

/-- Every payload started exactly once and ended exactly once. -/
private def handledProblems (label : String) (batch : List String)
    (events : List HandlerEvent) : List String :=
  batch.flatMap fun payload =>
    let starts := startsFor events payload
    let ends := endsFor events payload
    let startProblems : List String :=
      if starts.length == 1 then []
      else
        [s!"{label}: {repr payload} has {starts.length} handler START events, expected exactly one"]
    let endProblems : List String :=
      if ends.length == 1 then []
      else
        [s!"{label}: {repr payload} has {ends.length} handler END events, expected exactly one"]
    startProblems ++ endProblems

/-- The run this case expects to complete cleanly ended cleanly. -/
private def cleanResultProblems (label : String)
    (result : Except String (Except (Push.Failure ClientError) Unit)) : List String :=
  match result with
  | .ok (.ok ()) => []
  | .ok (.error failure) =>
    [s!"{label}: the run returned {describeFailure failure}, expected a clean completion"]
  | .error message => [s!"{label}: the run could not be observed: {message}"]

/-- The default assertion: the value passed to the omitted-field run carries
`maxInFlight = none`, and its live burst exceeds the cap-sized threshold while
every payload is handled. -/
private def defaultProblems (omitted : Push.Config) (uncapped : Observation) :
    List String :=
  let bindingProblems : List String :=
    match omitted.maxInFlight with
    | none => []
    | some recorded =>
      [s!"PW1 default: the Push.Config the omitted-field run used has maxInFlight = some {recorded}, expected the public default none"]
  let peak := peakActive uncapped.events
  let peakProblems : List String :=
    if peak > capLimit then []
    else
      [s!"PW1 default: the omitted-field burst's peak concurrent handler invocations was {peak}, not above the cap-sized threshold {capLimit}"]
  bindingProblems ++ peakProblems
    ++ handledProblems "PW1 default (omitted field)" uncapped.batch uncapped.events

private def orderAddress? (events : List HandlerEvent) (payload : String) :
    Option AckAddress :=
  match startsFor events payload with
  | [event] =>
    match event.reply with
    | none => none
    | some reply =>
      match Ack.AckAddress.parse reply with
      | .ok address => some address
      | .error _ => none
  | _ => none

/-- The delivery and settlement relation for one order-case payload. -/
private def orderDeliveryProblems (spec : OrderSpec) (rows : List TraceRow)
    (payload : String) (event : HandlerEvent) : List String :=
  match event.reply with
  | none =>
    [s!"{spec.label}: the {repr payload} handler observed no raw acknowledgement reply"]
  | some reply =>
    let parsed := Ack.AckAddress.parse reply
    let addressProblems : List String :=
      match parsed with
      | .error message =>
        [s!"{spec.label}: the {repr payload} delivery's reply {repr reply} is not an acknowledgement subject: {message}"]
      | .ok address =>
        if address.stream == spec.stream && address.consumer == spec.consumer then []
        else
          [s!"{spec.label}: the {repr payload} delivery's reply {repr reply} decodes to {repr address.stream}/{repr address.consumer}, not {repr spec.stream}/{repr spec.consumer}"]
    let deliveryProblems : List String :=
      let deliveries :=
        (deliveryRows rows).filter fun delivery => delivery.reply == reply
      match deliveries with
      | [delivery] =>
        let bodyProblems : List String :=
          if delivery.body == some payload then []
          else
            [s!"{spec.label}: the delivery carrying reply {repr reply} delivered {repr delivery.body}, not the published payload {repr payload}"]
        let headerProblems : List String :=
          if delivery.headerSize.isNone then []
          else
            [s!"{spec.label}: the delivery carrying reply {repr reply} carries a header block, not the published payload"]
        bodyProblems ++ headerProblems
      | [] =>
        [s!"{spec.label}: the broker trace shows no delivery carrying the {repr payload} handler's raw reply {repr reply}"]
      | entries =>
        [s!"{spec.label}: the broker trace shows {entries.length} deliveries carrying reply {repr reply}, expected exactly one"]
    let expectedBody := orderBodyFor spec payload
    let settlementProblems : List String :=
      let entries := settlementsOn rows reply
      match entries with
      | [entry] =>
        let bodyProblems : List String :=
          if entry.body == some expectedBody then []
          else
            [s!"{spec.label}: the settlement on {repr reply} carried {repr entry.body}, expected the complete body {repr expectedBody}"]
        let sizeProblems : List String :=
          if entry.publication.headerSize.isNone
              && entry.publication.totalSize == expectedBody.toUTF8.size then []
          else
            [s!"{spec.label}: the settlement on {repr reply} declares {entry.publication.totalSize} bytes with header {repr entry.publication.headerSize}, not the complete {expectedBody.toUTF8.size}-byte {expectedBody} body"]
        bodyProblems ++ sizeProblems
      | [] =>
        [s!"{spec.label}: the broker trace shows no inbound PUB on the {repr payload} delivery's exact raw reply {repr reply}"]
      | entries =>
        [s!"{spec.label}: the broker trace shows {entries.length} inbound PUBs on {repr reply}, expected exactly one"]
    addressProblems ++ deliveryProblems ++ settlementProblems

/-- The order assertion: one settlement per delivery, in consumer-delivery
order, with the run result still the successor's handler failure. -/
private def orderProblems (spec : OrderSpec) (observation : Observation) :
    List String :=
  let batch := [spec.first, spec.second, spec.third]
  let payloadProblems : List String :=
    batch.flatMap fun payload =>
      let starts := startsFor events payload
      let ends := endsFor events payload
      let startProblems : List String :=
        match starts with
        | [event] => orderDeliveryProblems spec observation.rows payload event
        | [] =>
          [s!"{spec.label}: no handler invocation recorded {repr payload}"]
        | invocations =>
          [s!"{spec.label}: {invocations.length} handler invocations recorded {repr payload}, expected exactly one"]
      let endProblems : List String :=
        if ends.length == 1 then []
        else
          [s!"{spec.label}: {repr payload} has {ends.length} handler END events, expected exactly one"]
      startProblems ++ endProblems
  let ordinals := batch.filterMap fun payload =>
    (startsFor events payload).head?.bind fun event =>
      event.reply.bind fun reply =>
        match settlementOrdinals observation.rows reply with
        | [ordinal] => some ordinal
        | _ => none
  let orderingProblems : List String :=
    match ordinals with
    | [first, second, third] =>
      if first < second ∧ second < third then []
      else
        [s!"{spec.label}: the settlements appeared at trace positions {repr ordinals}, not in first/second/third delivery order"]
    | _ =>
      [s!"{spec.label}: the three settlement trace positions could not be read: {repr ordinals}"]
  let consumerSeqs := batch.filterMap fun payload =>
    (orderAddress? events payload).map fun address => address.consumerSeq
  let consumerProblems : List String :=
    match consumerSeqs with
    | [first, second, third] =>
      if first < second ∧ second < third then []
      else
        [s!"{spec.label}: the deliveries' consumer sequences are {repr consumerSeqs}, not increasing in first/second/third delivery order"]
    | _ =>
      [s!"{spec.label}: the three deliveries' consumer sequences could not be read: {repr consumerSeqs}"]
  let resultProblems : List String :=
    match observation.result with
    | .ok (.error (.handler message)) =>
      if message == successorFaultText then []
      else
        [s!"{spec.label}: the run reported the handler message {repr message}, expected the successor's own text {repr successorFaultText}"]
    | .ok (.error failure) =>
      [s!"{spec.label}: the run returned {describeFailure failure}, not the successor's handler failure"]
    | .ok (.ok ()) =>
      [s!"{spec.label}: the run returned a clean completion, expected the successor's handler failure"]
    | .error message =>
      [s!"{spec.label}: the run could not be observed: {message}"]
  payloadProblems ++ orderingProblems ++ consumerProblems ++ resultProblems
where
  events := observation.events

/-- The zero assertion: the positive control's SUB was found, `some 0` returned
the exact typed refusal, and no SUB appeared on its distinct subject. -/
private def zeroProblems (observation : ZeroObservation) : List String :=
  let controlProblems : List String :=
    if observation.controlFound then []
    else
      [s!"PW1 zero: the positive-config control's SUB on {repr zeroControlSubject} was not found in the broker trace, so the detector is not proven"]
  let resultProblems : List String :=
    match observation.zeroResult with
    | .ok (.error (.handler message)) =>
      if message == zeroDiagnostic then []
      else
        [s!"PW1 zero: the some 0 run reported the handler message {repr message}, expected {repr zeroDiagnostic}"]
    | .ok (.error failure) =>
      [s!"PW1 zero: the some 0 run returned {describeFailure failure}, not the typed configuration refusal"]
    | .ok (.ok ()) =>
      [s!"PW1 zero: the some 0 run returned a clean completion, not the typed refusal {repr zeroDiagnostic}"]
    | .error message =>
      [s!"PW1 zero: the some 0 run could not be observed: {message}"]
  let subProblems : List String :=
    match observation.zeroSubs with
    | [] => []
    | subs =>
      [s!"PW1 zero: the broker trace shows {subs.length} SUB(s) on {repr zeroSubject} emitted by the some 0 run, expected none"]
  controlProblems ++ resultProblems ++ subProblems

/-! ## The cases -/

/-- The run result in words. -/
private def describeResult
    (result : Except String (Except (Push.Failure ClientError) Unit)) : String :=
  match result with
  | .ok (.ok ()) => "ok ()"
  | .ok (.error failure) => describeFailure failure
  | .error message => s!"unobserved ({message})"

private def runOrderCase (port : UInt16) (tracePath : String) : IO CaseReport := do
  let consumer := consumerConfig orderConsumer orderWork orderDelivery
  let spec : OrderSpec :=
    { label := "PW1 order"
      stream := orderStream
      work := orderWork
      delivery := orderDelivery
      consumer := orderConsumer
      config := cappedConfig consumer orderDelivery capLimit
      first := orderFirst
      second := orderSecond
      third := orderThird }
  match ← runOrder port tracePath spec with
  | .error message =>
    pure { label := "order", summary := [], problems := [s!"the order case could not be run: {message}"] }
  | .ok observation =>
    let problems := orderProblems spec observation
    let bodies :=
      [orderFirst, orderSecond, orderThird].filterMap fun payload =>
        (startsFor observation.events payload).head?.bind fun event =>
          event.reply.map fun reply => (payload, reply)
    pure
      { label := "order"
        summary :=
          [s!"held first, accepted later, raising successor with cap {capLimit}; delivery replies {repr bodies}; run result {describeResult observation.result}"]
        problems }

private def runDefaultCase (port : UInt16) (tracePath : String) : IO CaseReport := do
  let uncappedConsumer :=
    consumerConfig defaultAnyConsumer defaultAnyWork defaultAnyDelivery
  let uncappedConfig := pushConfigOf uncappedConsumer defaultAnyDelivery
  let uncappedSpec : BurstSpec :=
    { label := "default uncapped"
      stream := defaultAnyStream
      work := defaultAnyWork
      delivery := defaultAnyDelivery
      consumer := defaultAnyConsumer
      batch := defaultAnyBatch
      config := uncappedConfig }
  match ← runBurst port tracePath uncappedSpec with
  | .error message =>
    pure
      { label := "default"
        summary := []
        problems := [s!"the default case's omitted-field run could not be run: {message}"] }
  | .ok uncapped =>
    let uncappedPeak := peakActive uncapped.events
    let problems :=
      defaultProblems uncappedConfig uncapped
        ++ cleanResultProblems "PW1 default (omitted field)" uncapped.result
    pure
      { label := "default"
        summary :=
          [s!"the omitted-field config's maxInFlight is {repr uncappedConfig.maxInFlight}; peak concurrent handler invocations {uncappedPeak}; the gate released once more than {capLimit} handler invocations were concurrently active, then every delivery's handler started and ended"]
        problems }

private def runZeroCase (port : UInt16) (tracePath : String) : IO CaseReport := do
  match ← runZero port tracePath with
  | .error message =>
    pure
      { label := "zero"
        summary := []
        problems := [s!"the zero case could not be run: {message}"] }
  | .ok observation =>
    let problems := zeroProblems observation
    pure
      { label := "zero"
        summary :=
          [s!"positive-config control SUB found: {observation.controlFound}; the some 0 call returned {describeResult observation.zeroResult}; SUBs on {repr zeroSubject}: {observation.zeroSubs.length}"]
        problems }

/-! ## The fake-transport cap harness -/

/-- The subject the fake consumer's deliveries arrive on. -/
private def fakeDeliverySubject : String := "pw1.fake.cap.deliver"

/-- The stream and consumer names the fake acknowledgement replies decode to. -/
private def fakeStreamName : String := "PW1CAP"
private def fakeConsumerName : String := "cap-worker"

/-- The six scripted deliveries' payloads, in delivery order. -/
private def fakePayloads : List String :=
  ["pw1-cap-01", "pw1-cap-02", "pw1-cap-03",
   "pw1-cap-04", "pw1-cap-05", "pw1-cap-06"]

private def fakeFirst : String := "pw1-cap-01"
private def fakeSecond : String := "pw1-cap-02"
private def fakeThird : String := "pw1-cap-03"

/-- Every payload beyond the window's first two. -/
private def fakeBeyond : List String :=
  ["pw1-cap-03", "pw1-cap-04", "pw1-cap-05", "pw1-cap-06"]

/-- One scripted delivery: a plain payload on the delivery subject and a valid
version-1 acknowledgement reply whose fields identify it. -/
private def fakeDelivery (index : Nat) (payload : String) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString fakeDeliverySubject
    reply := some (Nats.Wire.viewOfString
      s!"$JS.ACK.{fakeStreamName}.{fakeConsumerName}.{index + 1}.{index + 1}.{index + 1}.1700000000000000000.0")
    payload := Nats.Wire.viewOfString payload }

/-- The six scripted deliveries. -/
private def fakeBurst : List Nats.Msg :=
  let rec go (index : Nat) : List String → List Nats.Msg
    | [] => []
    | payload :: rest => fakeDelivery index payload :: go (index + 1) rest
  go 0 fakePayloads

/-- One delivery the fake input returned, with its read position. -/
private structure FakeRead where
  index : Nat
  payload : String
  deriving Repr

/-- The synchronous fourth-read entrance: the handler END count and whether
the recorder's release marker was already set, both from one recorder
snapshot taken when the fake input returned delivery 4.  The observer can read
this before the read's wait for the candidate third START completes. -/
private structure Next4Entry where
  /-- Handler invocations that had ended when the read was entered. -/
  endsAtEntry : Nat
  /-- Whether the release marker was already set at the entry. -/
  releasedAtEntry : Bool
  deriving Repr

/-- What the fourth read's wait recorded: whether the candidate third START
became active before the recorder's release marker, the active count at that
START's position in the same event snapshot, and whether the input was closed
while waiting. -/
private structure Next4Outcome where
  /-- Whether the candidate third START was observed before the release
  marker. -/
  start3BeforeRelease : Bool
  /-- Active handler invocations when that START was observed. -/
  activeAtStart3 : Nat
  /-- Whether the fake input was closed while the read waited. -/
  closedWhileWaiting : Bool
  deriving Repr

/-- The delivery-3 input gate's outcome: the fake input returns delivery 3
only after both first-two handler STARTs are recorded; a bounded setup
watchdog bounds that wait and never opens the handler gates. -/
private inductive ThirdReadGate where
  /-- Both first-two handler STARTs were recorded before delivery 3. -/
  | startsObserved
  /-- The bounded setup watchdog expired before both STARTs were recorded. -/
  | watchdogExpired
  deriving Repr, DecidableEq, BEq

/-- The fake transport's state: the six fixture deliveries, the read position,
the independent read log, the synchronous fourth-read entries and their
outcome, the delivery-3 input gate's outcome, the handler gate, the input's
close latch and the handler-event recorder. -/
private structure FakeInput where
  /-- The six fixture deliveries the input returns. -/
  scripted : List Nats.Msg
  /-- The index of the next delivery to return. -/
  nextIndex : IO.Ref Nat
  /-- Every delivery the fake input returned, in read order. -/
  reads : Std.Mutex (List FakeRead)
  /-- Every fourth-read entrance, recorded before the read waits. -/
  entries : Std.Mutex (List Next4Entry)
  /-- What the fourth read's wait recorded. -/
  outcome : Std.Mutex (Option Next4Outcome)
  /-- The delivery-3 input gate's outcome, once the read reaches it. -/
  thirdGate : Std.Mutex (Option ThirdReadGate)
  /-- The handler gate; the observer never opens it. -/
  handlerGate : Gate
  /-- Opened only by that run's unconditional cleanup. -/
  closed : Gate
  /-- The handler invocations' START/END events. -/
  recorder : Recorder

private def FakeInput.new (handlerGate : Gate) : IO FakeInput := do
  let nextIndex ← IO.mkRef 0
  let reads ← Std.Mutex.new ([] : List FakeRead)
  let entries ← Std.Mutex.new ([] : List Next4Entry)
  let outcome ← Std.Mutex.new (none : Option Next4Outcome)
  let thirdGate ← Std.Mutex.new (none : Option ThirdReadGate)
  let closed ← Gate.new
  let recorder ← Recorder.new
  return { scripted := fakeBurst,
           nextIndex := nextIndex,
           reads := reads,
           entries := entries,
           outcome := outcome,
           thirdGate := thirdGate,
           handlerGate := handlerGate,
           closed := closed,
           recorder := recorder }

private def FakeInput.recordRead (fake : FakeInput) (index : Nat) (payload : String) :
    IO Unit :=
  fake.reads.atomically do
    let current ← get
    set (current ++ [{ index := index, payload := payload }])

private def FakeInput.readSnapshot (fake : FakeInput) : IO (List FakeRead) :=
  fake.reads.atomically do return (← get)

private def FakeInput.recordEntry (fake : FakeInput) (entry : Next4Entry) : IO Unit :=
  fake.entries.atomically do
    let current ← get
    set (current ++ [entry])

private def FakeInput.entriesSnapshot (fake : FakeInput) : IO (List Next4Entry) :=
  fake.entries.atomically do return (← get)

private def FakeInput.recordOutcome (fake : FakeInput) (outcome : Next4Outcome) :
    IO Unit :=
  fake.outcome.atomically do
    set (some outcome)

private def FakeInput.outcomeSnapshot (fake : FakeInput) : IO (Option Next4Outcome) :=
  fake.outcome.atomically do return (← get)

private def FakeInput.recordThirdGate (fake : FakeInput) (gate : ThirdReadGate) :
    IO Unit :=
  fake.thirdGate.atomically do
    set (some gate)

private def FakeInput.thirdGateSnapshot (fake : FakeInput) :
    IO (Option ThirdReadGate) :=
  fake.thirdGate.atomically do return (← get)

/-- The position of the first START for a payload in an event list. -/
private def startIndexOf? (events : List HandlerEvent) (payload : String) :
    Option Nat :=
  let rec go (index : Nat) : List HandlerEvent → Option Nat
    | [] => none
    | event :: rest =>
      if event.kind == .start && event.payload == payload then some index
      else go (index + 1) rest
  go 0 events

/-- Wait for the third delivery's handler START or for the fake input's close
latch.  The START's position, the release marker and the events are read in
one snapshot, so `beforeRelease` and the active count are decided on the same
event list that contains the START; no gate state orders the two.  Returns
`(some (beforeRelease, activeAtStart), false)` or `(none, true)` when closed. -/
private partial def awaitThirdStartOrClose (recorder : Recorder) (third : String)
    (closed : Gate) : IO (Option (Bool × Nat) × Bool) := do
  let (events, releasedAt) ← recorder.eventsAndRelease
  match startIndexOf? events third with
  | some index =>
    let beforeRelease :=
      match releasedAt with
      | none => true
      | some marker => index < marker
    return (some (beforeRelease, activeAfter (events.take (index + 1))), false)
  | none =>
    if ← Gate.isOpen closed then return (none, true)
    sleepMillis 5
    awaitThirdStartOrClose recorder third closed

/-- The fourth read's observation.  The entry snapshot is published before any
wait, so the observer sees the read happen even while the read is still
waiting.  When the recorder's release marker is already set this is the
post-release read and the END count must already be positive.  Before the
marker the read waits for the candidate third START, and the outcome records
whether that START became active before the marker, so a START produced only
by the cleanup cannot be mistaken for the pre-release over-cap red.  Returns
whether the fake input was closed while waiting. -/
private def fourthReadObservation (fake : FakeInput) : IO Bool := do
  let (events, releasedAt) ← fake.recorder.eventsAndRelease
  let ends := (events.filter fun event => event.kind == .stop).length
  fake.recordEntry
    { endsAtEntry := ends, releasedAtEntry := releasedAt.isSome }
  match releasedAt with
  | some _ => do
    fake.recordOutcome
      { start3BeforeRelease := false, activeAtStart3 := 0
        closedWhileWaiting := false }
    pure false
  | none => do
    let (third, closedWhileWaiting) ←
      awaitThirdStartOrClose fake.recorder fakeThird fake.closed
    let outcome : Next4Outcome :=
      match third with
      | some (beforeRelease, activeAtStart) =>
        { start3BeforeRelease := beforeRelease
          activeAtStart3 := activeAtStart
          closedWhileWaiting := closedWhileWaiting }
      | none =>
        { start3BeforeRelease := false
          activeAtStart3 := 0
          closedWhileWaiting := closedWhileWaiting }
    fake.recordOutcome outcome
    pure closedWhileWaiting

/-- Wait until every named payload has a recorded handler START, bounded by
the caller's setup deadline.  The wait never opens a handler gate. -/
private partial def awaitFakeStarts (fake : FakeInput) (payloads : List String)
    (deadline : Nat) : IO Bool := do
  let events ← fake.recorder.snapshot
  if payloads.all fun payload => !(startsFor events payload).isEmpty then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 5
  awaitFakeStarts fake payloads deadline

/-- The fake transport operations: the scripted reads, the delivery-3 input
gate, the fourth read's observation, and the fixed clock. -/
private def listAt {α : Type} : List α → Nat → Option α
  | [], _ => none
  | x :: _, 0 => some x
  | _ :: xs, n + 1 => listAt xs n

/-- The fake input's reads: six scripted deliveries, with delivery 3 withheld
until both first-two handler STARTs have been recorded.  The delivery-3 wait is
a caller-owned setup watchdog: it never opens a handler gate, and when it
expires the read ends once that run's unconditional cleanup closes the input. -/
private def fakeNext (fake : FakeInput) : Unit → IO (Option Nats.Msg) :=
  fun _ => do
    let index ← fake.nextIndex.get
    match listAt fake.scripted index with
    | none => do
      Gate.wait fake.closed
      pure none
    | some message => do
      let deliver ←
        if index == 2 then do
          let observed ←
            awaitFakeStarts fake [fakeFirst, fakeSecond]
              ((← IO.monoMsNow) + 10000)
          fake.recordThirdGate
            (if observed then .startsObserved else .watchdogExpired)
          if observed then pure true
          else do
            Gate.wait fake.closed
            pure false
        else pure true
      if !deliver then
        pure none
      else do
        let abort ←
          if index == 3 then fourthReadObservation fake else pure false
        if abort then
          pure none
        else do
          fake.nextIndex.set (index + 1)
          fake.recordRead index (payloadOf message)
          pure (some message)

private def fakeOps (fake : FakeInput) : Push.Ops Unit Unit String :=
  { subscribe := fun _ _ => pure (.ok ())
    unsubscribe := fun _ _ => pure (.ok ())
    next := fakeNext fake
    settle := fun _ _ _ => pure (.ok ())
    nowMs := pure 0
    flush := fun _ _ => pure (.ok ())
    errorMessage := id }

/-- The fake configuration: six deliveries under a finite window, or the
unbounded `none` control. -/
private def fakeConfig (limit : Option Nat) : Push.Config where
  delivery :=
    { ackPolicy := .explicit
      ackWait := 30000
      maxDeliver := none
      maxAckPending := none }
  subject := fakeDeliverySubject
  maxInFlight := limit

private def fakeHandler (gate : Gate) (recorder : Recorder) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  recordingHandler recorder fun _ => do
    Gate.wait gate
    pure .ack

/-- The bounded absence observation's result. -/
private inductive AbsenceOutcome where
  /-- Neither a handler START beyond the first two nor a fourth-read entrance
  happened in the window while the gates stayed closed. -/
  | absent (active : Nat)
  /-- A handler START beyond the first two was observed before the gate was
  released with more than the cap's worth of handler invocations active. -/
  | overCapBeforeRelease (payload : String) (active : Nat)
  /-- A handler START beyond the first two was observed before the gate was
  released, but not while more than the cap's worth of invocations were
  active.  This is not a cap assertion; it is the no-valid-red case. -/
  | startBeforeReleaseWithinCap (payload : String) (active : Nat)
  /-- The fourth read entered before any handler END while the gates were
  closed, but no over-limit START was observed before the release.  This is
  not a cap assertion; it is the no-valid-red case. -/
  | fourthEntryBeforeEnd (ends : Nat)

/-- Observe for the remaining window whether a handler START beyond the first
two or a fourth-read entrance appears while the handler gate stays closed.
The observer never releases the gate.  A pre-release START beyond the first
two is the cap red only when more than the cap's worth of invocations are
active at that START's position in the same event snapshot; otherwise it is
reported as the no-valid-red case.  A pre-release fourth-read entrance with no
pre-release over-limit START is likewise no valid red, not the cap. -/
private partial def observeAbsence (fake : FakeInput) (deadline : Nat) :
    IO AbsenceOutcome := do
  let (events, releasedAt) ← fake.recorder.eventsAndRelease
  let beyond :=
    let rec go (index : Nat) : List HandlerEvent → Option (String × Nat)
      | [] => none
      | event :: rest =>
        if event.kind == .start && fakeBeyond.contains event.payload then
          some (event.payload, index)
        else go (index + 1) rest
    go 0 events
  match beyond with
  | some (payload, index) =>
    let beforeRelease :=
      match releasedAt with
      | none => true
      | some marker => index < marker
    let active := activeAfter (events.take (index + 1))
    if beforeRelease then
      if active > capLimit then
        return .overCapBeforeRelease payload active
      else
        return .startBeforeReleaseWithinCap payload active
    else if (← IO.monoMsNow) ≥ deadline then
      return .absent (activeAfter events)
    else do
      sleepMillis 5
      observeAbsence fake deadline
  | none =>
    let entries ← fake.entriesSnapshot
    match entries.find? (fun entry => !entry.releasedAtEntry) with
    | some entry =>
      match ← fake.outcomeSnapshot with
      | some outcome =>
        if outcome.start3BeforeRelease && outcome.activeAtStart3 > capLimit then
          return .overCapBeforeRelease fakeThird outcome.activeAtStart3
        else
          return .fourthEntryBeforeEnd entry.endsAtEntry
      | none =>
        if (← IO.monoMsNow) ≥ deadline then
          return .fourthEntryBeforeEnd entry.endsAtEntry
        else do
          sleepMillis 5
          observeAbsence fake deadline
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        return .absent (activeAfter events)
      else do
        sleepMillis 5
        observeAbsence fake deadline

private partial def awaitFakeRead (fake : FakeInput) (index : Nat) (deadline : Nat) :
    IO Bool := do
  let reads ← fake.readSnapshot
  if reads.any fun read => read.index == index then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 5
  awaitFakeRead fake index deadline

/-- The pre-release observations of one fake run. -/
private structure CapPhase where
  /-- Whether delivery 3 was returned. -/
  readThird : Bool
  /-- Whether the first two handlers were active when the observation began. -/
  firstTwoActive : Bool
  /-- Whether the handler gate stayed closed. -/
  gateClosed : Bool
  /-- What the 1000 ms absence observation saw. -/
  absence : Option AbsenceOutcome

/-- The actual `Ops.next` read log: the given six payloads, in read order,
with their read positions. -/
private def readLogProblems (label : String) (reads : List FakeRead) :
    List String :=
  let payloads := reads.map fun read => read.payload
  let positions := reads.map fun read => read.index
  let payloadProblems : List String :=
    if payloads == fakePayloads then []
    else
      [s!"{label}: the Ops.next read log is {repr payloads}, expected the given six payloads {repr fakePayloads}"]
  let positionProblems : List String :=
    if positions == [0, 1, 2, 3, 4, 5] then []
    else
      [s!"{label}: the Ops.next read positions are {repr positions}, expected 0 through 5"]
  payloadProblems ++ positionProblems

/-- The candidate's full-sequence peak: after the cleanup every handler has
run, so the recorded START/END events cover the whole run.  This is the
fixed-path green check only: the harness consults it after a bounded absence
observation and a post-release fourth-read entrance that already saw an END,
never on a cap-red, no-valid-red or setup outcome. -/
private def capSequenceProblems (events : List HandlerEvent) : List String :=
  let peak := peakActive events
  if peak ≤ capLimit then []
  else
    [s!"PW1-CAP: the capped run's full-sequence peak concurrent handler invocations was {peak}, above the configured cap {capLimit}"]

/-- A fake run's failure in words. -/
private def describeFakeFailure : Push.Failure String → String
  | .transport error => s!"a transport failure: {error}"
  | .handler message => s!"a handler failure: {repr message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address"

/-- A joined fake run's result in words. -/
private def fakeResultText
    (result : Option (Except String (Except (Push.Failure String) Unit))) : String :=
  match result with
  | some (.ok (.ok ())) => "ok ()"
  | some (.ok (.error failure)) => describeFakeFailure failure
  | some (.error message) => s!"unobserved ({message})"
  | none => "not joined"

/-- The run result the contract names: both fake runs must return `ok ()`. -/
private def fakeResultProblems (label : String)
    (result : Option (Except String (Except (Push.Failure String) Unit))) :
    List String :=
  match result with
  | some (.ok (.ok ())) => []
  | some (.ok (.error failure)) =>
    [s!"{label}: the run returned {describeFakeFailure failure}, expected a clean completion"]
  | some (.error message) =>
    [s!"{label}: the run could not be observed: {message}"]
  | none => [s!"{label}: the run was not joined"]

/-- The capped run's pre-release assertion.  A fourth-read entrance before any
END is the detector for a run without the window; it is the cap red only when
the candidate third START became active before the release marker, and
without that START the case is reported as no-valid-red rather than as a cap
assertion.  A pre-release START beyond the first two is likewise a cap red
only when the same recorder snapshot has more than the cap's worth of
invocations active at that START.  After a clean absence window the
post-release delivery-4 entrance must be a new entry made after the gate
opened and must observe an END already recorded.  A bounded delivery-3 setup
watchdog expiry means the observation never ran, so it is reported as
setup/no-valid-red rather than as a cap failure. -/
private def capHarnessProblems (phase : CapPhase) (entries : List Next4Entry)
    (outcome : Option Next4Outcome) (thirdGate : Option ThirdReadGate) :
    List String :=
  match thirdGate with
  | some .watchdogExpired =>
    ["PW1-CAP: no valid red: the delivery-3 fake-input gate's bounded setup watchdog expired before both first-two handler STARTs were recorded, so delivery 3 was not returned"]
  | _ =>
    let readProblems : List String :=
      if phase.readThird then []
      else
        ["PW1-CAP: the fake input did not return delivery 3 within the deadline"]
    let activeProblems : List String :=
      if phase.firstTwoActive then []
      else
        ["PW1-CAP: the first two handler invocations were not active when the absence observation began"]
    let gateProblems : List String :=
      if phase.gateClosed then []
      else
        ["PW1-CAP: the handler gate was opened before or during the absence observation"]
    let absenceProblems : List String :=
      match phase.absence with
      | none =>
        ["PW1-CAP: the absence observation did not run"]
      | some (.absent active) =>
        let peakProblems : List String :=
          if active > capLimit then
            [s!"PW1-CAP: {active} handler invocations were active at the end of the absence window, above the configured cap {capLimit}"]
          else []
        let postEntries := entries.filter fun entry => entry.releasedAtEntry
        let postProblems : List String :=
          match postEntries with
          | [] =>
            ["PW1-CAP: no post-release delivery-4 entrance appeared after the release marker was set"]
          | _ =>
            if postEntries.any (fun entry => entry.endsAtEntry > 0) then []
            else
              [s!"PW1-CAP: the post-release delivery-4 entrance observed no handler END, expected at least one after the gate opened"]
        peakProblems ++ postProblems
      | some (.overCapBeforeRelease payload active) =>
        [s!"PW1-CAP: a handler START for {repr payload} was observed while the first two handlers were active ({active} active, above the configured cap {capLimit})"]
      | some (.startBeforeReleaseWithinCap payload active) =>
        [s!"PW1-CAP: no valid red: a handler START for {repr payload} was observed before the gate release with only {active} handler invocations active, not above the configured cap {capLimit}"]
      | some (.fourthEntryBeforeEnd ends) =>
        match outcome with
        | some out =>
          if out.start3BeforeRelease && out.activeAtStart3 > capLimit then
            [s!"PW1-CAP: a handler START for {repr fakeThird} was observed before the gate release while the first two handlers were active ({out.activeAtStart3} active, above the configured cap {capLimit})"]
          else
            [s!"PW1-CAP: no valid red: delivery 4 entered the read before any handler END while the gates were closed ({ends} ENDs), but no over-limit handler START was observed before the gate release"]
        | none =>
          [s!"PW1-CAP: no valid red: delivery 4 entered the read before any handler END while the gates were closed ({ends} ENDs), but no over-limit handler START was observed before the gate release"]
    readProblems ++ activeProblems ++ gateProblems ++ absenceProblems

/-- The `none` control's assertion: the same detectors show a positive
candidate third START before the release with more than the cap's worth of
invocations active, and the fourth-read entrance with zero ENDs while the
gates were closed.  A bounded delivery-3 setup watchdog expiry means the
control's detector never ran, so it is setup/no-valid-red rather than a
control failure. -/
private def capControlProblems (fake : FakeInput) (entry : Option Next4Entry)
    (outcome : Option Next4Outcome) (thirdGate : Option ThirdReadGate) :
    IO (List String) := do
  match thirdGate with
  | some .watchdogExpired =>
    pure
      ["PW1-CAP control (maxInFlight = none): no valid red: the delivery-3 fake-input gate's bounded setup watchdog expired before both first-two handler STARTs were recorded"]
  | _ => do
    let events ← fake.recorder.snapshot
    let startProblems : List String :=
      match startsFor events fakeThird with
      | [] =>
        ["PW1-CAP control (maxInFlight = none): no third handler START was recorded, so the detector did not affirm the over-cap candidate"]
      | _ => []
    let entryProblems : List String :=
      match entry with
      | none =>
        ["PW1-CAP control (maxInFlight = none): the fourth-read entrance was not observed"]
      | some entry =>
        let gateProblems : List String :=
          if entry.releasedAtEntry then
            ["PW1-CAP control (maxInFlight = none): the fourth-read entrance happened after the release marker was set, not while the first two handlers were gated"]
          else []
        let endsProblems : List String :=
          if entry.endsAtEntry == 0 then []
          else
            [s!"PW1-CAP control (maxInFlight = none): the fourth-read entrance observed {entry.endsAtEntry} handler ENDs, expected zero while the first two handlers were gated"]
        gateProblems ++ endsProblems
    let outcomeProblems : List String :=
      match outcome with
      | none =>
        ["PW1-CAP control (maxInFlight = none): the fourth-read outcome was not recorded"]
      | some outcome =>
        let releaseProblems : List String :=
          if outcome.start3BeforeRelease then []
          else
            ["PW1-CAP control (maxInFlight = none): the candidate third START was not observed before the gate release"]
        let activeProblems : List String :=
          if outcome.activeAtStart3 > capLimit then []
          else
            [s!"PW1-CAP control (maxInFlight = none): only {outcome.activeAtStart3} handler invocations were active at the candidate third START, not above the cap {capLimit}"]
        let closedProblems : List String :=
          if outcome.closedWhileWaiting then
            ["PW1-CAP control (maxInFlight = none): the fake input was closed while the fourth read waited for the candidate third START"]
          else []
        releaseProblems ++ activeProblems ++ closedProblems
    pure (startProblems ++ entryProblems ++ outcomeProblems)

/-- Wait for the fake input's delivery-3 gate outcome, bounded by the caller's
setup deadline.  The gate itself is decided by the fake input's own bounded
wait for both first-two handler STARTs. -/
private partial def awaitThirdGate (fake : FakeInput) (deadline : Nat) :
    IO (Option ThirdReadGate) := do
  match ← fake.thirdGateSnapshot with
  | some gate => pure (some gate)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then pure none
    else do
      sleepMillis 10
      awaitThirdGate fake deadline

/-- The control's pre-release observation.  Once its delivery-3 gate records
that both first-two handler STARTs were seen, wait for the candidate third
handler START, the fourth-read entrance and its outcome, all while the
control's handlers are still gated and before any release marker is set.
Every wait is bounded, so an unproductive control is reported by its own
observations rather than awaited forever. -/
private def observeControl (fake : FakeInput) (budget : Nat) : IO Unit := do
  -- The fake input's own bounded delivery-3 wait makes the decision; the extra
  -- second lets that decision land before this wait calls the control
  -- unobserved.
  match ← awaitThirdGate fake ((← IO.monoMsNow) + budget + 1000) with
  | some .startsObserved =>
    let _ ← awaitFakeStarts fake [fakeThird] ((← IO.monoMsNow) + budget)
    let _ ← pollUntil ((← IO.monoMsNow) + budget) (do
      return !(← fake.entriesSnapshot).isEmpty)
    let _ ← pollUntil ((← IO.monoMsNow) + budget) (do
      match ← fake.outcomeSnapshot with
      | some _ => pure true
      | none => pure false)
    pure ()
  | _ => pure ()

/-- Run the fake-transport cap harness in two sequential phases of one
invocation.  First the `none` control runs and is observed: its delivery-3
gate, its positive third START and its zero-END fourth-read entrance are
captured while its handlers are still gated; its release then opens its
gates, closes its fake input and joins its run.  Second the capped candidate
runs and is observed: delivery 3 was returned, the first two handlers are
active, the 1000 ms absence observation runs, and an unconditional cleanup
marks the release, opens the handler gate, closes the fake input and joins
the run.  The observer never releases.  The full-sequence peak is asserted
only on the fixed-path green outcome — bounded absence observed and a
post-release fourth-read entrance that already saw an END — so a cap-red,
no-valid-red or setup outcome is classified by its own observations, never by
that peak. -/
private def runCapHarness : IO UInt32 := do
  -- Phase one: the unbounded control, observed before the capped candidate.
  let controlGate ← Gate.new
  let controlFake ← FakeInput.new controlGate
  let controlResultRef ← IO.mkRef
    (none : Option (Except String (Except (Push.Failure String) Unit)))
  let controlTask ← IO.asTask
    (Push.run (fakeOps controlFake) () (fakeConfig none)
      (fakeHandler controlGate controlFake.recorder))
  let controlPhase : Except String Unit ←
    try
      let inner : Except String Unit ←
        try
          observeControl controlFake 10000
          pure (.ok ())
        catch error =>
          pure (.error (toString error))
      pure inner
    finally
      controlFake.recorder.markReleased
      Gate.release controlGate
      Gate.release controlFake.closed
      let controlJoined ← IO.wait controlTask
      let controlStored ←
        match controlJoined with
        | .ok outcome => pure (.ok outcome)
        | .error error => pure (.error (toString error))
      controlResultRef.set (some controlStored)
  -- Phase two: the capped candidate.
  let capGate ← Gate.new
  let fake ← FakeInput.new capGate
  let capResultRef ← IO.mkRef
    (none : Option (Except String (Except (Push.Failure String) Unit)))
  let capTask ← IO.asTask
    (Push.run (fakeOps fake) () (fakeConfig (some capLimit))
      (fakeHandler capGate fake.recorder))
  let phase : Except String CapPhase ←
    try
      let inner : Except String CapPhase ←
        try
          let readThird ← awaitFakeRead fake 2 ((← IO.monoMsNow) + 10000)
          let firstTwoActive ←
            awaitFakeStarts fake [fakeFirst, fakeSecond]
              ((← IO.monoMsNow) + 10000)
          let gateClosed := !(← Gate.isOpen capGate)
          let absence ←
            if readThird && firstTwoActive && gateClosed then do
              let observed ← observeAbsence fake ((← IO.monoMsNow) + 1000)
              pure (some observed)
            else
              pure none
          pure (.ok
            { readThird := readThird
              firstTwoActive := firstTwoActive
              gateClosed := gateClosed
              absence := absence })
        catch error =>
          pure (.error (toString error))
      pure inner
    finally
      fake.recorder.markReleased
      Gate.release capGate
      Gate.release fake.closed
      let capJoined ← IO.wait capTask
      let capStored ←
        match capJoined with
        | .ok outcome => pure (.ok outcome)
        | .error error => pure (.error (toString error))
      capResultRef.set (some capStored)
  let capResult ← capResultRef.get
  let controlResult ← controlResultRef.get
  let capEvents ← fake.recorder.snapshot
  let controlEvents ← controlFake.recorder.snapshot
  let capReads ← fake.readSnapshot
  let controlReads ← controlFake.readSnapshot
  let capEntries ← fake.entriesSnapshot
  let capOutcome ← fake.outcomeSnapshot
  let controlEntries ← controlFake.entriesSnapshot
  let controlOutcome ← controlFake.outcomeSnapshot
  let capThirdGate ← fake.thirdGateSnapshot
  let controlThirdGate ← controlFake.thirdGateSnapshot
  let controlProblems ←
    match phase with
    | .ok _ =>
      match controlPhase with
      | .error message =>
        pure
          [s!"PW1-CAP control (maxInFlight = none): the control observation could not run: {message}"]
      | .ok _ =>
        capControlProblems controlFake controlEntries.head? controlOutcome
          controlThirdGate
    | .error _ => pure []
  let problems ←
    match phase with
    | .error message =>
      pure [s!"PW1-CAP: the harness could not run: {message}"]
    | .ok phase =>
      match capThirdGate with
      | some .watchdogExpired =>
        pure
          (capHarnessProblems phase capEntries capOutcome capThirdGate
            ++ controlProblems)
      | _ =>
        let postReleaseEndObserved : Bool :=
          capEntries.any fun entry => entry.releasedAtEntry && entry.endsAtEntry > 0
        let peakProblems : List String :=
          match phase.absence with
          | some (.absent _) =>
            if postReleaseEndObserved then capSequenceProblems capEvents else []
          | _ => []
        pure
          (capHarnessProblems phase capEntries capOutcome capThirdGate
            ++ readLogProblems "PW1-CAP (some 2)" capReads
            ++ readLogProblems "PW1-CAP control (maxInFlight = none)" controlReads
            ++ handledProblems "PW1-CAP (some 2)" fakePayloads capEvents
            ++ handledProblems "PW1-CAP control (maxInFlight = none)" fakePayloads controlEvents
            ++ peakProblems
            ++ fakeResultProblems "PW1-CAP (some 2)" capResult
            ++ fakeResultProblems "PW1-CAP control (maxInFlight = none)" controlResult
            ++ controlProblems)
  let summary : List String :=
    match phase with
    | .error message => [s!"harness error: {message}"]
    | .ok phase =>
      let absenceText : String :=
        match phase.absence with
        | some (.absent active) =>
          s!"1000 ms absence observed no START beyond the first two and no fourth-read entrance while the gate stayed closed ({active} active)"
        | some (.overCapBeforeRelease payload active) =>
          s!"a START for {repr payload} was observed before the release ({active} active)"
        | some (.startBeforeReleaseWithinCap payload active) =>
          s!"no valid red: a START for {repr payload} was observed before the release with only {active} active"
        | some (.fourthEntryBeforeEnd ends) =>
          match capOutcome with
          | some out =>
            if out.start3BeforeRelease && out.activeAtStart3 > capLimit then
              s!"the fourth-read entrance preceded any END and the candidate third START was active before the release ({out.activeAtStart3} active)"
            else
              s!"no valid red: a fourth-read entrance occurred before any END ({ends} ENDs) without a pre-release over-limit START"
          | none =>
            s!"no valid red: a fourth-read entrance occurred before any END ({ends} ENDs) without a pre-release over-limit START"
        | none => "the absence observation did not run"
      let entryText : String :=
        match capEntries, capOutcome with
        | [], none => "no fourth-read entrance"
        | entries, outcome =>
          s!"fourth-read entrances {repr entries}, outcome {repr outcome}"
      let controlText : String :=
        match controlEntries.head?, controlOutcome with
        | some entry, some outcome =>
          s!"control fourth-read entrance {repr entry}, outcome {repr outcome}"
        | _, _ => "the control did not record its fourth read"
      let gateText : String :=
        s!"delivery-3 input gate: capped {repr capThirdGate}, control {repr controlThirdGate}"
      [s!"capped some {capLimit}: {absenceText}", entryText,
       s!"control maxInFlight = none: {controlText}", gateText,
       s!"run results: capped {fakeResultText capResult}, control {fakeResultText controlResult}"]
  let verdict := if problems.isEmpty then "PASS" else "FAIL"
  IO.println s!"PW1-CAP: {verdict}"
  for line in summary do
    IO.println s!"      {line}"
  for problem in problems do
    IO.println s!"      {problem}"
  if problems.isEmpty then
    IO.println s!"PASS  {capCheckName}"
    return 0
  else
    IO.println s!"FAIL  {capCheckName}"
    return 1

/-! ## The entry point -/

private def reportCase (report : CaseReport) : IO Unit := do
  let verdict := if report.problems.isEmpty then "PASS" else "FAIL"
  IO.println s!"PW1 {report.label}: {verdict}"
  for line in report.summary do
    IO.println s!"      {line}"
  for problem in report.problems do
    IO.println s!"      {problem}"

/-- The broker port and trace path the harness passes as the two arguments, or
in `NATS_JETSTREAM_PUSH_WINDOW_PORT` and
`NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG`. -/
private def endpoints (args : List String) : IO (UInt16 × String) := do
  let portOf (text : String) : IO UInt16 :=
    match text.toNat? with
    | some port => pure port.toUInt16
    | none => throw (IO.userError s!"not a broker port: {repr text}")
  match args with
  | portText :: tracePath :: _ =>
    pure (← portOf portText, tracePath)
  | _ =>
    let portEnv ← IO.getEnv "NATS_JETSTREAM_PUSH_WINDOW_PORT"
    let traceEnv ← IO.getEnv "NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG"
    match portEnv, traceEnv with
    | some portText, some tracePath =>
      pure (← portOf portText, tracePath)
    | _, _ =>
      throw (IO.userError
        "expected the broker port and trace path as the two arguments, or NATS_JETSTREAM_PUSH_WINDOW_PORT and NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG")

/-- Run every case against the harness's broker and return the process status.
Each case reports separately, so one case's failure cannot stand in for
another's. -/
private def runScenario (args : List String) : IO UInt32 := do
  let (port, tracePath) ← endpoints args
  let order ← runOrderCase port tracePath
  let default ← runDefaultCase port tracePath
  let zero ← runZeroCase port tracePath
  reportCase order
  reportCase default
  reportCase zero
  let problems := order.problems ++ default.problems ++ zero.problems
  if problems.isEmpty then
    IO.println s!"PASS  {liveCheckName}"
    return 0
  else
    IO.println s!"FAIL  {liveCheckName}"
    return 1

end JetStreamPushWindowContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain do
    match args with
    | "--cap-only" :: _ => JetStreamPushWindowContract.runCapHarness
    | _ => JetStreamPushWindowContract.runScenario args
