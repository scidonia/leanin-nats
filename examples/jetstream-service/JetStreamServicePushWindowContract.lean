/-
  JSB2: a library caller runs two push phases over the example's own push
  operations against one fresh broker — a grouped consumer for the queue-group
  relation and an ungrouped consumer for the window relation.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` in push mode over
  `JetStreamService.pushOps` against the harness's real `nats-server` v2.15.3,
  once per phase.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result for each phase; the driver's own
  handler concurrency counter (the window phase only); the broker's `-DV`
  protocol trace.  No private binding or runtime state and no fake ops are
  inspected.

  Given: a fresh broker with a temporary store; the `SERVICE` stream; two
  durable push consumers the driver creates through the public
  `Api.Consumer.CreateRequest` exchange route, both with explicit
  acknowledgement, `.all` delivery, a 30-second acknowledgement wait and a
  `max_ack_pending` of 32 — well above the window, so the server's own bound
  cannot explain a handler cap.  `window-worker` delivers to
  `service.deliver.window` as the queue group `service-window` and filters
  `service.work.window`; `cap-worker` delivers to `service.deliver.cap` with no
  queue group and filters `service.work.cap`.  Six distinct works are published
  on each filter.  Phase 1 binds an unbounded window; phase 2 binds a window of
  2.

  When: each phase starts `Service.run` on its own fresh service client, waits,
  within a bounded setup control, for the trace's subscription on its delivery
  subject and records the connection that made it, publishes its six works on
  that connection, waits within a bound until its six settlements are traced
  (and, in the window phase, until the counter is idle), closes the client, and
  awaits the run.  Phase 1's handler returns `.settle .ack`; phase 2's handler
  increments an in-flight counter, records the maximum, waits about 250 ms
  through the drivers' asynchronous sleep, decrements, and returns
  `.settle .ack`.  The phases share no consumer, delivery subject or filter.

  Then: phase 1's traced `SUB` on `service.deliver.window` carries exactly the
  consumer's group token `service-window` on the service connection; phase 2's
  traced `SUB` on `service.deliver.cap` carries no queue group, the inverse
  control; phase 2's peak concurrent handler invocations is exactly 2 — never
  3, and it reaches 2 as the counter's affirmative control; each phase's six
  works are delivered once and each receives exactly one complete `+ACK` on its
  own raw `$JS.ACK` reply (stream `SERVICE`, the phase's consumer, a stream
  sequence) on the service connection; each phase returns `.ok .closed` after
  its client closes.

  Why two consumers.  A grouped push consumer's server delivers only to
  interest in its queue group, and the route before the queue-aware
  subscription lands is subject-only, so a grouped consumer receives nothing
  there.  The window relation is therefore observed on an ungrouped consumer,
  whose deliveries flow on either route, and the two relations are evidenced
  independently instead of one masking the other.  On the authorized Snapshot
  B, phase 1 reports the missing group token and the deliveries and
  acknowledgements its absence suppresses; phase 2 reports the window overrun.

  The group token, delivery subject and filter are read back from the consumer
  configuration the driver creates, not retyped.  The subscription waits are
  bounded setup controls that name the subject, never the group, so a run whose
  `SUB` carries no group token still reaches the assertion.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  A trace header is paired only with the
  payload line that follows it in the same direction on the same connection.
  The broker traces one connection's two directions from different goroutines,
  so a line of the other direction may sit between an inbound `PUB` header and
  its payload, and the same holds for an outbound message.  Pairing within a
  direction therefore reads that direction's own payload rather than an
  interleaved line's, and a traced body is accepted only when its declared byte
  size agrees with the parsed payload, so a truncated line cannot satisfy a
  relation.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Api
import Nats.JetStream.Service
import Lean.Data.Json
import Std.Sync.Mutex

open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Ack
open Std
open Std.Async

namespace JetStreamServicePushWindowContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service push window: a grouped push phase subscribes as its consumer's queue group while an ungrouped capped phase holds its configured in-flight window, each phase settling six works once and ending cleanly when the caller closes"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- The grouped phase's consumer, distinct from the example's own
`push-worker`. -/
private def windowConsumerName : String := "window-worker"

/-- The window phase's consumer. -/
private def capConsumerName : String := "cap-worker"

/-- The subject the grouped consumer delivers to.  It is outside the stream's
subjects, so a delivery is not stored as new work. -/
private def windowDeliverySubject : String := "service.deliver.window"

/-- The subject the ungrouped consumer delivers to. -/
private def capDeliverySubject : String := "service.deliver.cap"

/-- The queue group the grouped consumer names. -/
private def windowGroupName : String := "service-window"

/-- The work subject the grouped consumer filters. -/
private def windowWorkSubject : String := "service.work.window"

/-- The work subject the ungrouped consumer filters. -/
private def capWorkSubject : String := "service.work.cap"

/-- The application inbox the grouped phase's payloads name.  Its handler
answers nothing, so the inbox is carried but never published to. -/
private def windowInbox : String := "_INBOX.jsb2.window"

/-- The application inbox the window phase's payloads name. -/
private def capInbox : String := "_INBOX.jsb2.cap"

/-- The driver-created durable push consumer that names a queue group.

The delivery policy, explicit acknowledgement, 30-second acknowledgement wait
and unlimited delivery count are the example's own push consumer's, so the
scenario reuses the configuration the example ships rather than restating it.
Only the name, filter, delivery subject, queue group and pending bound change;
`max_ack_pending` is 32, well above the window, so the server's own bound
cannot explain the observed handler cap. -/
private def windowConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some windowConsumerName
    durable_name := some windowConsumerName
    filter_subject := some windowWorkSubject
    deliver_subject := some windowDeliverySubject
    deliver_group := some windowGroupName
    max_ack_pending := some 32 }

/-- The driver-created durable push consumer that names no queue group, so its
deliveries flow on the subject-only route the window phase needs. -/
private def capConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some capConsumerName
    durable_name := some capConsumerName
    filter_subject := some capWorkSubject
    deliver_subject := some capDeliverySubject
    deliver_group := none
    max_ack_pending := some 32 }

/-- One push phase's fixture: the consumer it reads, the subscription it
expects on the broker, and the work it publishes. -/
private structure Phase where
  /-- The phase's name in a reported problem. -/
  label : String
  /-- The consumer the binding reads. -/
  consumer : String
  /-- The subject the consumer delivers to. -/
  deliverySubject : String
  /-- The queue group the consumer names, when it names one. -/
  group : Option String
  /-- The subject the phase publishes its work on. -/
  workSubject : String
  /-- The distinct payload bodies the phase publishes. -/
  bodies : List String

/-- The grouped phase, read back from the consumer the driver creates. -/
private def windowPhase : Phase where
  label := "phase 1 (group)"
  consumer := (windowConsumer.name).getD ""
  deliverySubject := (windowConsumer.deliver_subject).getD ""
  group := windowConsumer.deliver_group
  workSubject := (windowConsumer.filter_subject).getD ""
  bodies := ["JSB2 window body 2d71", "JSB2 window body 6f03", "JSB2 window body 8c25",
             "JSB2 window body b147", "JSB2 window body d93e", "JSB2 window body f5a8"]

/-- The window phase, read back from the ungrouped consumer the driver
creates. -/
private def capPhase : Phase where
  label := "phase 2 (window)"
  consumer := (capConsumer.name).getD ""
  deliverySubject := (capConsumer.deliver_subject).getD ""
  group := capConsumer.deliver_group
  workSubject := (capConsumer.filter_subject).getD ""
  bodies := ["JSB2 cap body 1a4c", "JSB2 cap body 3e07", "JSB2 cap body 5b92",
             "JSB2 cap body 7d18", "JSB2 cap body 9f63", "JSB2 cap body c2d5"]

/-- The most handler invocations the window phase's binding admits at once. -/
private def windowLimit : Nat := 2

/-- How long each window-phase handler holds its slot, in milliseconds, through
the drivers' asynchronous sleep. -/
private def handlerHoldMillis : Nat := 250

/-- The explicit-acknowledgement delivery configuration both bindings name, in
the same monotonic millisecond unit as the transport's clock.  The
acknowledgement wait is derived from the consumer's nanosecond value, so the
engine's pending bound cannot refuse a delivery the window would admit. -/
private def explicitDelivery : Delivery.Config where
  ackPolicy := .explicit
  ackWait := ((windowConsumer.ack_wait).getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- The acknowledgement command the transport publishes for `.ack`, derived
from the same protocol value the transport publishes. -/
private def acknowledgement : String := Nats.Wire.render (Ack.AckKind.body .ack)

/-! ## Small waiting and connection helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_SERVICE_PORT`. -/
private def brokerPort (args : List String) : IO UInt16 := do
  let portOf : Option String → Option UInt16
    | some text => text.toNat?.map (·.toUInt16)
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_SERVICE_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_SERVICE_PORT")

/-- Start one client against the broker, under its own inbox namespace. -/
private def startClient (port : UInt16) (inboxId : String) : IO Client := do
  match ← Nats.Transport.TCP.start
      { host := "127.0.0.1", port, inboxId } with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"the client could not start: {error.message}")

/-! ## The caller's concurrency counter -/

/-- The counter's state: how many handler invocations are active now, and the
greatest number that were ever active together. -/
private structure WindowState where
  /-- The handler invocations currently running. -/
  active : Nat
  /-- The greatest number of handler invocations that ran together. -/
  peak : Nat

/-- The caller's concurrency counter, shared by every handler invocation the
runtime starts for the window phase's binding. -/
private structure Window where
  /-- The counter's state, mutated under one mutex. -/
  state : Std.Mutex WindowState

private def Window.new : IO Window := do
  return { state := ← Std.Mutex.new ({ active := 0, peak := 0 } : WindowState) }

/-- Record one handler invocation's start and update the peak. -/
private def Window.enter (window : Window) : IO Unit :=
  window.state.atomically do
    let current ← get
    let active := current.active + 1
    set ({ active, peak := if current.peak < active then active else current.peak } :
      WindowState)

/-- Record one handler invocation's end. -/
private def Window.leave (window : Window) : IO Unit :=
  window.state.atomically do
    let current ← get
    set { current with active := current.active - 1 }

/-- The greatest number of handler invocations that ran together. -/
private def Window.peak (window : Window) : IO Nat :=
  window.state.atomically do return (← get).peak

/-- Whether no handler invocation is running now. -/
private def Window.idle (window : Window) : IO Bool :=
  window.state.atomically do return (← get).active == 0

/-- The window phase's handler: hold a slot for about 250 ms, then accept the
delivery. -/
private def windowHandler (window : Window) : Service.Handler := fun _ _ => do
  window.enter
  sleepMillis handlerHoldMillis
  window.leave
  pure (.settle .ack)

/-! ## The broker's protocol trace -/

/-- One trace line, with its position in the trace, the connection id the
server named it by, and the line's text after that id. -/
private structure TraceRow where
  /-- The line's position in the trace, for ordering lines of one connection. -/
  ordinal : Nat
  /-- The connection id the line names. -/
  cid : Nat
  /-- The line's protocol text after the connection id and, once present, the
  client's tag. -/
  text : String

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself (`"v0.1.0:Lean" - `), leaving the
protocol text the parsers read. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace's lines, each bound to its position and the connection id it
names. -/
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

/-- The trace lines of one connection, in the order that connection emitted
them. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- Whether a trace row records a line the server sent to the client, as
opposed to one the server read from it.  The broker traces a connection's two
directions from different goroutines. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The tokens of a traced operation's parenthesized argument.  The server
separates them with single spaces; a stray empty token is dropped rather than
shifting a field. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced subscription, with the connection that issued it. -/
private structure SubRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection that issued the subscription. -/
  cid : Nat
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The queue group the subscription names, when it names one. -/
  queue : Option String
  /-- The subscription id. -/
  sid : String

/-- The inbound `SUB` a trace row records, when it records one. -/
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

/-- Every inbound subscription the trace records. -/
private def subRows (rows : List TraceRow) : List SubRow :=
  rows.filterMap subRow?

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  /-- The subject the message was sent on. -/
  subject : String
  /-- The receiving subscription's sid. -/
  sid : String
  /-- The message's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat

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
  /-- The publication's subject. -/
  subject : String
  /-- The publication's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header publication. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat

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

/-- The body a `MSG_PAYLOAD` trace row records, when it records a complete,
printable body.  The row after the marker is a JSON array whose first element
is the body string, so an escaped payload is decoded. -/
private def payloadText? (text : String) : Option String :=
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none
where
  payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none

/-- The payload traced for a header row: the next row after it on the same
connection in the same direction, when that row is a payload line.

The broker traces one connection from two goroutines: its reader traces an
inbound `PUB` header as it parses the command line and that publication's
payload only once the body has arrived, while the server traces an outbound
message's header and payload together.  A line of the other direction can
therefore sit between a header and its payload.  This harness's broker
configures no subject mappings and the reader writes each message's header and
payload in read order, so the next same-direction row is the header's own
payload, and pairing within a direction keeps a work publication's payload
from standing in for a delivery's, or a delivery's for a settlement's. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  match rest.find? (fun row => outboundRow row == outboundRow header) with
  | some row => payloadText? row.text
  | none => none

/-- One inbound publication, with its trace position, connection and the body
the line after it in the same direction recorded. -/
private structure InboundEntry where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication was received on. -/
  cid : Nat
  /-- The publication's fields. -/
  publication : InboundPublication
  /-- The body the following same-direction payload line recorded, when it
  recorded one. -/
  body : Option String

/-- Every inbound publication the trace records, paired with the payload row
that follows it in the same direction on that connection. -/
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

/-- Strip a traced header block from a payload, leaving the body.

The broker's quoted payload row carries the header block ahead of the body for
a header publication; the blank line that ends the block is the split point.
The declared size must agree with the traced payload before the body is read. -/
private def bodyOf (headerSize : Option Nat) (totalSize : Nat) (traced : String) :
    Except String String := do
  let tracedSize := traced.toUTF8.size
  match headerSize with
  | some headerSize =>
    if tracedSize != totalSize && tracedSize + headerSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {headerSize} header \
        bytes of {totalSize} total; the trace line is not the complete body"
  | none =>
    if tracedSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {totalSize}; \
        the trace line is not the complete body"
  if traced.startsWith "NATS/1.0" then
    match traced.splitOn "\r\n\r\n" with
    | _ :: body :: rest => pure (String.intercalate "\r\n\r\n" (body :: rest))
    | _ => pure traced
  else
    pure traced

/-- One broker delivery: the outbound message that carried an acknowledgement
reply and the payload row that followed it in the same direction on that
connection. -/
private structure DeliveryRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the delivery was sent on. -/
  cid : Nat
  /-- The subject the delivered message was sent on. -/
  subject : String
  /-- The delivery's exact raw acknowledgement reply. -/
  reply : String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat
  /-- The body the following same-direction payload line recorded, when it
  recorded one. -/
  body : Option String

/-- Every outbound message on one connection that carries a reply subject,
paired with the payload row that followed it in the same direction on that
connection. -/
private def deliveryRows (rows : List TraceRow) (cid : Nat) : List DeliveryRow :=
  let rec collect : List TraceRow → List DeliveryRow
    | [] => []
    | header :: rest =>
      match outboundMessage? header.text with
      | some message =>
        match message.reply with
        | some reply =>
          { ordinal := header.ordinal, cid, subject := message.subject, reply,
            headerSize := message.headerSize, totalSize := message.totalSize,
            body := pairedPayload? header rest } ::
            collect rest
        | none => collect rest
      | none => collect rest
  collect (rowsFor rows cid)

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB2 does)")
  traceRows <$> IO.FS.readFile path

/-! ## Setup -/

/-- Ensure the `SERVICE` stream through the example's public helper. -/
private def ensureStream (client : Client) : IO Unit := do
  match ← JetStreamService.ensureStream client with
  | .error message =>
    throw (IO.userError s!"could not ensure the {streamName} stream: {message}")
  | .ok () => pure ()

/-- Create one durable consumer through the public `Api.Consumer.CreateRequest`
exchange route.  The broker is fresh for every run, so a create is
sufficient. -/
private def createConsumer (client : Client) (config : ConsumerConfig) : IO Unit := do
  let name := (config.name).getD ""
  let request ←
    match Api.Consumer.CreateRequest.make? streamName name streamName config with
    | .ok request => pure request
    | .error message =>
      throw (IO.userError s!"the {name} create request was refused: {message}")
  match ← JetStreamService.exchange client request.subject
      (Api.Consumer.CreateRequest.body request) 5000 with
  | .error message =>
    throw (IO.userError s!"could not create the {name} consumer: {message}")
  | .ok text =>
    match Api.Consumer.CreateResult.ofJsonString? text with
    | .error message =>
      throw (IO.userError s!"could not decode the {name} consumer creation: {message}")
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      throw (IO.userError
        s!"could not create the {name} consumer: {JetStreamService.describe apiError}")

/-- Publish one work item on a work subject, naming the inbox its payload
carries. -/
private def publishWork (client : Client) (subject inbox body : String) : IO Unit := do
  let work : JetStreamService.Work := { reply := inbox, body }
  match ← client.publish subject (JetStreamService.Work.toJson work).compress.toUTF8 with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the publication on {repr subject} was refused: {error.message}")

/-- Wait, within a bounded deadline, for one phase's subscription on its
consumer's delivery subject, and return the service connection that made it.

This is a setup control.  It names the subject only, never the group, so a run
whose subscription carries no group token reaches the scenario's own
assertion instead of failing here. -/
private partial def awaitSubscription (phase : Phase) (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (subRows rows).find? (fun row => row.subject == phase.deliverySubject) with
  | some row => pure row.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the broker trace shows no subscription on {repr phase.deliverySubject} within the \
            deadline")
    sleepMillis 20
    awaitSubscription phase deadline

/-! ## The traced deliveries -/

/-- Parse a traced work payload through the example's own decoder. -/
private def parseWork (text : String) : Except String JetStreamService.Work := do
  let json ←
    match Json.parse text with
    | .ok json => pure json
    | .error message => throw s!"the traced work payload is not JSON: {message}"
  JetStreamService.Work.ofJson? json

/-- One traced delivery with its decoded acknowledgement address and payload. -/
private structure TracedDelivery where
  /-- The outbound message and its traced payload. -/
  row : DeliveryRow
  /-- The delivery's decoded acknowledgement address. -/
  address : AckAddress
  /-- The delivery's parsed work payload. -/
  work : JetStreamService.Work

/-- Every delivery on one connection whose acknowledgement reply decodes to the
stream and consumer, with its parsed payload. -/
private def identifyDeliveries (rows : List TraceRow) (cid : Nat) (consumer : String) :
    Except String (List TracedDelivery) := do
  (deliveryRows rows cid).mapM fun row => do
    let address ←
      match Ack.AckAddress.parse row.reply with
      | .ok address => pure address
      | .error message =>
        throw s!"the delivery's reply subject {repr row.reply} is not an acknowledgement \
            address: {message}"
    if address.stream != streamName || address.consumer != consumer then
      throw s!"the delivery's reply {repr row.reply} decodes to \
          {address.stream}/{address.consumer}, not {streamName}/{consumer}"
    if address.streamSeq == 0 then
      throw s!"the delivery's reply {repr row.reply} decodes to the stream sequence 0, not a \
          delivered message's stream sequence"
    let traced ←
      match row.body with
      | some text => pure text
      | none =>
        throw s!"the delivery on {repr row.subject} has no traced payload line"
    let text ← bodyOf row.headerSize row.totalSize traced
    let work ← parseWork text
    pure { row, address, work }

/-! ## The scenario's own relations -/

/-- The traced subscription on one phase's delivery subject must carry the
consumer's group token exactly when the consumer names one, on the service
connection. -/
private def subscriptionProblems (rows : List TraceRow) (cid : Nat) (phase : Phase) :
    List String :=
  match (subRows rows).filter (fun row => row.subject == phase.deliverySubject) with
  | [] =>
    [s!"the broker trace shows no inbound SUB on {repr phase.deliverySubject}"]
  | [row] =>
    let connectionProblems :=
      if row.cid == cid then []
      else
        [s!"the inbound SUB on {repr phase.deliverySubject} was made on connection {row.cid}, \
            not the service connection {cid}"]
    connectionProblems ++
      match phase.group, row.queue with
      | some expected, some actual =>
        if actual == expected then []
        else
          [s!"the inbound SUB on {repr phase.deliverySubject} names the queue group \
              {repr actual}, not the consumer's {repr expected}"]
      | some expected, none =>
        [s!"the inbound SUB on {repr phase.deliverySubject} carries no queue group, but the \
            consumer the driver created names {repr expected}"]
      | none, some actual =>
        [s!"the inbound SUB on {repr phase.deliverySubject} names the queue group \
            {repr actual}, but the consumer the driver created names none"]
      | none, none => []
  | rows' =>
    [s!"the broker trace shows {rows'.length} inbound SUBs on {repr phase.deliverySubject}, \
        expected exactly one"]

/-- The one `+ACK` a delivery's own raw reply must carry, with its complete
body and on the service connection. -/
private def settlementProblems (rows : List TraceRow) (cid : Nat)
    (delivery : TracedDelivery) : List String :=
  match (inboundEntries rows).filter (fun entry =>
      entry.publication.subject == delivery.row.reply &&
      entry.body == some acknowledgement) with
  | [] =>
    [s!"the broker trace shows no inbound PUB on the delivery's raw reply \
        {repr delivery.row.reply} with the complete body {acknowledgement}"]
  | [entry] =>
    let connectionProblems :=
      if entry.cid == cid then []
      else
        [s!"the inbound {acknowledgement} on {repr delivery.row.reply} arrived on connection \
            {entry.cid}, not the service connection {cid}"]
    connectionProblems ++
      if entry.publication.headerSize.isSome then
        [s!"the inbound publication on {repr delivery.row.reply} carries a header block, not \
            the complete {acknowledgement} body"]
      else if entry.publication.totalSize != acknowledgement.toUTF8.size then
        [s!"the inbound publication on {repr delivery.row.reply} declares \
            {entry.publication.totalSize} bytes, not the complete \
            {acknowledgement.toUTF8.size}-byte {acknowledgement} body"]
      else []
  | entries =>
    [s!"the broker trace shows {entries.length} inbound PUBs on {repr delivery.row.reply} with \
        body {acknowledgement}, expected exactly one"]

/-- Each of one phase's work items is delivered once, with its reply decoding
to the stream and consumer, and each receives exactly one `+ACK` on its own raw
reply. -/
private def deliveryProblems (rows : List TraceRow) (cid : Nat) (phase : Phase) :
    List String :=
  match identifyDeliveries rows cid phase.consumer with
  | .error message => [message]
  | .ok deliveries =>
    let countProblems :=
      if deliveries.length == phase.bodies.length then []
      else
        [s!"the broker trace shows {deliveries.length} outbound deliveries for \
            {streamName}/{phase.consumer} on the service connection, expected \
            {phase.bodies.length}"]
    let onceProblems :=
      phase.bodies.filterMap fun body =>
        match deliveries.filter (fun delivery => delivery.work.body == body) with
        | [_] => none
        | [] =>
          some s!"the broker trace shows no delivery whose payload body is {repr body}"
        | found =>
          some s!"the broker trace shows {found.length} deliveries whose payload body is \
              {repr body}, expected exactly one"
    countProblems ++ onceProblems ++
      deliveries.flatMap (settlementProblems rows cid)

/-- The peak concurrent handler invocations must be exactly the configured
window: above it is the cap violated, below it is the affirmative control not
reached. -/
private def peakProblems (peak : Nat) : List String :=
  if peak == windowLimit then []
  else if peak < windowLimit then
    [s!"the handler's peak concurrent invocations was {peak}, below the configured window of \
        {windowLimit}: the affirmative control did not reach the window"]
  else
    [s!"the handler ran {peak} invocations concurrently, above the configured window of \
        {windowLimit}"]

/-! ## The run task and its end -/

/-- One service run's task result. -/
private abbrev RunTask := Task (Except IO.Error (Except (Service.Failure ClientError) Service.End))

/-- Wait, within a bounded deadline, for the run task to finish. -/
private partial def awaitRun (task : RunTask) (deadline : Nat) :
    IO (Option (Except IO.Error (Except (Service.Failure ClientError) Service.End))) := do
  if ← IO.hasFinished task then
    return some (← IO.wait task)
  if (← IO.monoMsNow) ≥ deadline then return none
  sleepMillis 10
  awaitRun task deadline

/-- The problems a phase's typed end states: the caller-owned close must reach
`.closed`. -/
private def endProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error => [s!"the {label} run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"the {label} run ended at its deadline instead of the caller's clean close"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"the {label} run ended with the cause {repr cause} instead of a clean close"]
  | .ok (.error failure) => [s!"the {label} run failed: {repr failure}"]

/-! ## Waiting for a phase's burst to settle -/

/-- Whether the trace shows one phase's six deliveries and exactly one `+ACK`
on each delivery's own raw reply.  It reads the trace as a growing log, so a
partially written line leaves the condition false and the wait retries. -/
private def settledInTrace (phase : Phase) (rows : List TraceRow) (cid : Nat) : Bool :=
  match identifyDeliveries rows cid phase.consumer with
  | .error _ => false
  | .ok deliveries =>
    deliveries.length == phase.bodies.length &&
    deliveries.all (fun delivery =>
      ((inboundEntries rows).filter (fun entry =>
        entry.publication.subject == delivery.row.reply &&
        entry.body == some acknowledgement)).length == 1)

/-- Wait, within a bounded deadline, until a phase's six settlements are traced
and its extra idle condition holds.  The last reading is used either way, so a
relation that never holds is reported by the scenario's own assertion. -/
private partial def awaitSettled (phase : Phase) (cid : Nat) (deadline : Nat)
    (idle : IO Bool) : IO Unit := do
  let rows ← readTrace
  if settledInTrace phase rows cid && (← idle) then return ()
  if (← IO.monoMsNow) ≥ deadline then return ()
  sleepMillis 25
  awaitSettled phase cid deadline idle

/-! ## The phases -/

/-- Run the grouped phase once: start the unbounded binding on a fresh client,
derive the service connection from its subscription, publish the six works,
wait for the settlements, close, and await the run.  The problems are returned
rather than thrown, so the window phase still runs and one FAIL line names both
phases' observations. -/
private def runGroupPhase (port : UInt16) : IO (List String) := do
  let client ← startClient port "jsb2-group"
  try
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := explicitDelivery
            deliverSubject := some windowPhase.deliverySubject
            deliverGroup := windowPhase.group }
        mode := .push JetStreamService.pushOps none
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscription windowPhase ((← IO.monoMsNow) + 10000)
    for body in windowPhase.bodies do
      publishWork client windowPhase.workSubject windowInbox body
    awaitSettled windowPhase cid ((← IO.monoMsNow) + 20000) (pure true)
    let rows ← readTrace
    match ← client.close with
    | .error error =>
      throw (IO.userError s!"closing the group phase's service client was refused: {error.message}")
    | .ok () => pure ()
    let outcome ←
      match ← awaitRun task ((← IO.monoMsNow) + 10000) with
      | some outcome => pure outcome
      | none =>
        throw (IO.userError
          "the group run did not finish within 10000 ms after the service client closed")
    return subscriptionProblems rows cid windowPhase ++
      deliveryProblems rows cid windowPhase ++ endProblems "group" outcome
  finally
    let _ ← client.close

/-- Run the window phase once on a fresh client and counter: the same steps as
the grouped phase, plus the count of concurrent handler invocations and the
window's own bound. -/
private def runWindowPhase (port : UInt16) : IO (List String) := do
  let client ← startClient port "jsb2-window"
  try
    let window ← Window.new
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := explicitDelivery
            deliverSubject := some capPhase.deliverySubject
            deliverGroup := capPhase.group }
        mode := .push JetStreamService.pushOps (some windowLimit)
        handler := windowHandler window
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscription capPhase ((← IO.monoMsNow) + 10000)
    for body in capPhase.bodies do
      publishWork client capPhase.workSubject capInbox body
    awaitSettled capPhase cid ((← IO.monoMsNow) + 20000) window.idle
    let peak ← window.peak
    let rows ← readTrace
    match ← client.close with
    | .error error =>
      throw (IO.userError s!"closing the window phase's service client was refused: {error.message}")
    | .ok () => pure ()
    let outcome ←
      match ← awaitRun task ((← IO.monoMsNow) + 10000) with
      | some outcome => pure outcome
      | none =>
        throw (IO.userError
          "the window run did not finish within 10000 ms after the service client closed")
    return subscriptionProblems rows cid capPhase ++
      deliveryProblems rows cid capPhase ++ peakProblems peak ++ endProblems "window" outcome
  finally
    let _ ← client.close

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jsb2-admin"
    try
      ensureStream admin
      createConsumer admin windowConsumer
      createConsumer admin capConsumer
    finally
      let _ ← admin.close
    let groupProblems ← runGroupPhase port
    let windowProblems ← runWindowPhase port
    let problems :=
      groupProblems.map (fun problem => s!"{windowPhase.label}: {problem}") ++
      windowProblems.map (fun problem => s!"{capPhase.label}: {problem}")
    if !problems.isEmpty then
      throw (IO.userError (String.intercalate "; " problems))
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServicePushWindowContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  JetStreamServicePushWindowContract.runScenario args
