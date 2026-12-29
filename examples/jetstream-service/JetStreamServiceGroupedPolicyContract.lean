/-
  JSB3: a library caller runs a grouped explicit positive control and then
  grouped non-explicit push bindings and direct push runs against one fresh
  broker, observing the typed pre-transport refusals and the broker's protocol
  trace.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` and `Nats.JetStream.Runtime.Push.run`
  against the harness's real `nats-server` v2.15.3.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result, `Push.run`'s public entry point and
  its `Except (Push.Failure ClientError) Unit` result, and the real service
  client connections as the broker's `-DV` protocol trace records them.  No
  private field, runtime coordinator state, fake ops, or scripted clock is
  inspected.

  Given: a fresh broker with a temporary store; the `SERVICE` stream; a durable
  grouped push consumer the driver creates through the public
  `Api.Consumer.CreateRequest` exchange route with explicit acknowledgement,
  `.all` delivery, a 30-second acknowledgement wait, unlimited delivery count
  and pending bound, delivery subject `service.deliver.jsb3.control`, queue
  group `jsb3-control` and filter `service.work.jsb3.control`.  Each refusal
  case uses its own fresh service client and a unique delivery subject and
  group derived from its route and acknowledgement policy.

  When: the driver first runs the positive control on a fresh service client:
  it starts `Service.run` with the ensured consumer's delivery subject and
  group, explicit delivery configuration and `.push JetStreamService.pushOps
  none`, waits within a bounded setup control for the trace's subscription on
  the control subject carrying the ensured group token, publishes one control
  work item through the setup client, waits for the traced delivery and its
  settlement, closes the control client and awaits the run.  It then runs each
  refusal case in turn on its own fresh client: `Service.run` for the grouped
  push binding, or `Push.run` directly for the grouped push config and a
  recording handler.  Each refusal invocation runs as a task while the driver
  waits bounded for either its result or a traced subscription on the case's
  exact refused delivery subject; if the subscription appears first, the driver
  closes that case's client so the run returns and records the observed result.
  A bounded expiry with neither a result nor a subscription is a setup failure.

  Then: each grouped non-explicit `Service.run` case returns exactly
  `.error (.invalidConfiguration "a grouped service requires explicit
  acknowledgement")`; each grouped non-explicit `Push.run` case returns exactly
  `.error (.handler "invalid Push config: a grouped push consumer requires
  explicit acknowledgement")`; each refused delivery subject from that case's
  `Spec` or `Config` has zero inbound `SUB`s in the parsed trace on that case's
  connection, and each refusal case's handler invocation count is zero.  The
  positive control's parsed trace shows exactly one inbound grouped `SUB` on
  the control subject with the group token taken from the ensured consumer
  config; one broker delivery of the published control item whose raw reply
  decodes through the acknowledgement grammar to `SERVICE`, the control
  consumer and a stream sequence; and exactly one inbound complete `+ACK` on
  that delivery's exact raw reply subject on the control connection, with the
  positive-control run returning `.ok .closed` after the caller's close.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Api
import Nats.JetStream.Service
import Nats.JetStream.Runtime.Push
import Lean.Data.Json
import Std.Sync.Mutex

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime
open Std
open Std.Async

namespace JetStreamServiceGroupedPolicyContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service grouped policy: grouped non-explicit push policies are refused typed before transport while a same-run grouped explicit control subscribes, receives and settles its delivery"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- The control consumer's name, distinct from the example's own `push-worker`. -/
private def controlConsumerName : String := "jsb3-control-worker"

/-- The control consumer's delivery subject. -/
private def controlDeliverySubject : String := "service.deliver.jsb3.control"

/-- The queue group the control consumer names. -/
private def controlGroupName : String := "jsb3-control"

/-- The work subject the control consumer filters. -/
private def controlWorkSubject : String := "service.work.jsb3.control"

/-- The application inbox the control payload names.  Its handler settles only,
so the inbox is carried but never published to. -/
private def controlInbox : String := "_INBOX.jsb3.control"

/-- The body of the one control work item the driver publishes. -/
private def controlBody : String := "JSB3 control body 4f2a"

/-- The published control work item, bound to the payload the positive control
handler receives. -/
private def publishedControlWork : JetStreamService.Work :=
  { reply := controlInbox, body := controlBody }

/-- The driver-created durable push consumer for the positive control.

Its explicit acknowledgement, 30-second acknowledgement wait, unlimited delivery
count and pending bound are the configuration the grouped explicit route
requires.  Only the name, filter, delivery subject and queue group differ from
the example's own push consumer. -/
private def controlConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some controlConsumerName
    durable_name := some controlConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some controlWorkSubject
    deliver_subject := some controlDeliverySubject
    deliver_group := some controlGroupName
    max_ack_pending := none }

/-- The positive control's explicit delivery configuration, in the same
monotonic millisecond unit as the transport's clock.  The acknowledgement wait
is derived from the ensured consumer's nanosecond value. -/
private def controlDelivery : Delivery.Config where
  ackPolicy := controlConsumer.ack_policy
  ackWait := ((controlConsumer.ack_wait).getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- A refusal case's delivery configuration for one acknowledgement policy,
keeping the ensured consumer's acknowledgement wait. -/
private def deliveryConfigFor (policy : AckPolicy) : Delivery.Config :=
  { controlDelivery with ackPolicy := policy }

/-- The three acknowledgement policies refused on a grouped push route. -/
private def groupedPolicies : List AckPolicy := [.all, .none, .flowControl]

/-- A short, path-safe token for an acknowledgement policy. -/
private def policyToken : AckPolicy → String
  | .all => "all"
  | .none => "none"
  | .flowControl => "flowControl"
  | .explicit => "explicit"

/-- A policy as it appears in a reported problem. -/
private def policyLabel (policy : AckPolicy) : String :=
  s!".{policyToken policy}"

/-- One refusal case's fixture values, all derived from its route and policy. -/
private structure RefusalCase where
  /-- The route token: `service` or `push`. -/
  route : String
  /-- The acknowledgement policy under which the grouped route is refused. -/
  policy : AckPolicy
  /-- The case's unique delivery subject. -/
  deliverySubject : String
  /-- The case's unique queue group. -/
  group : String

/-- Build one refusal case's unique delivery subject and queue group. -/
private def refusalCase (route : String) (policy : AckPolicy) : RefusalCase :=
  let token := policyToken policy
  { route
    policy
    deliverySubject := s!"service.deliver.jsb3.refuse.{route}.{token}"
    group := s!"jsb3-{route}-{token}" }

/-- The exact message a grouped non-explicit service binding returns. -/
private def expectedServiceMessage : String :=
  "a grouped service requires explicit acknowledgement"

/-- The exact message a grouped non-explicit push config returns. -/
private def expectedPushMessage : String :=
  "invalid Push config: a grouped push consumer requires explicit acknowledgement"

/-- The acknowledgement command the transport publishes for `.ack`, derived
from the same protocol value the transport publishes. -/
private def acknowledgement : String := Nats.Wire.render (Ack.AckKind.body .ack)

/-- How long the driver waits for the positive control's setup events. -/
private def setupDeadlineMs : Nat := 10000

/-- How long the driver waits for a control delivery and its settlement. -/
private def traceWaitDeadlineMs : Nat := 20000

/-- How long the driver waits for a refusal run to return or subscribe. -/
private def refusalDeadlineMs : Nat := 10000

/-- How long the driver waits for a run task to finish after closing its client. -/
private def drainDeadlineMs : Nat := 10000

/-! ## Small waiting and setup helpers -/

/-- Report a setup failure that prevented a scenario assertion from running. -/
private def setupFailure {α : Type} (message : String) : IO α :=
  throw (IO.userError s!"setup: {message}")

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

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
      setupFailure
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_SERVICE_PORT"

/-- Start one client against the broker, under its own inbox namespace. -/
private def startClient (port : UInt16) (inboxId : String) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId } with
  | .ok client => pure client
  | .error error =>
    setupFailure s!"the client could not start: {error.message}"

/-- Render a queue group token for a diagnostic. -/
private def queueText : Option String → String
  | some group => toString (repr group)
  | none => "no queue group"

/-! ## The caller's invocation counter -/

/-- A counter of handler invocations for one refusal case. -/
private structure InvocationCounter where
  /-- The counter's value, mutated under one mutex. -/
  state : Std.Mutex Nat

private def InvocationCounter.new : IO InvocationCounter := do
  return { state := ← Std.Mutex.new (0 : Nat) }

/-- Record one handler invocation. -/
private def InvocationCounter.record (counter : InvocationCounter) : IO Unit :=
  counter.state.atomically do
    let current ← get
    set (current + 1)

/-- The number of handler invocations recorded so far. -/
private def InvocationCounter.value (counter : InvocationCounter) : IO Nat :=
  counter.state.atomically do return (← get)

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
      setupFailure
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB3 does)"
  traceRows <$> IO.FS.readFile path

/-! ## Reference helpers -/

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

/-- Every control delivery on the control connection whose acknowledgement reply
decodes to `SERVICE` and the control consumer, with its parsed payload. -/
private def identifyControlDeliveries (rows : List TraceRow) (cid : Nat) :
    Except String (List TracedDelivery) := do
  let consumer := (controlConsumer.name).getD ""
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

/-! ## Setup -/

/-- Ensure the `SERVICE` stream through the example's public helper. -/
private def ensureStream (client : Client) : IO Unit := do
  match ← JetStreamService.ensureStream client with
  | .error message =>
    setupFailure s!"could not ensure the {streamName} stream: {message}"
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
      setupFailure s!"the {name} create request was refused: {message}"
  match ← JetStreamService.exchange client request.subject
      (Api.Consumer.CreateRequest.body request) 5000 with
  | .error message =>
    setupFailure s!"could not create the {name} consumer: {message}"
  | .ok text =>
    match Api.Consumer.CreateResult.ofJsonString? text with
    | .error message =>
      setupFailure s!"could not decode the {name} consumer creation: {message}"
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      setupFailure
        s!"could not create the {name} consumer: {JetStreamService.describe apiError}"

/-- Publish one work item on a work subject, naming the inbox its payload
carries. -/
private def publishWork (client : Client) (subject inbox body : String) : IO Unit := do
  let work : JetStreamService.Work := { reply := inbox, body }
  match ← client.publish subject (JetStreamService.Work.toJson work).compress.toUTF8 with
  | .ok () => pure ()
  | .error error =>
    setupFailure s!"the publication on {repr subject} was refused: {error.message}"

/-! ## The positive control -/

/-- The count of inbound complete-acknowledgement publications on one raw reply
subject on one connection. -/
private def settlementEntries (rows : List TraceRow) (cid : Nat) (reply : String) :
    List InboundEntry :=
  (inboundEntries rows).filter fun entry =>
    entry.cid == cid &&
    entry.publication.subject == reply &&
    entry.body == some acknowledgement

/-- Whether the trace shows one control delivery of the published work item
with exactly one inbound complete `+ACK` on its raw reply subject. -/
private def controlSettledInTrace (rows : List TraceRow) (cid : Nat) : Bool :=
  match identifyControlDeliveries rows cid with
  | .error _ => false
  | .ok deliveries =>
    match deliveries.filter (fun delivery => delivery.work == publishedControlWork) with
    | [delivery] => (settlementEntries rows cid delivery.row.reply).length == 1
    | _ => false

/-- Wait, within a bounded deadline, for the trace's subscription on the
control delivery subject carrying the ensured consumer's group token, and
return the control connection that made it. -/
private partial def awaitControlSubscription (subject : String) (group : String)
    (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (subRows rows).find? (fun row =>
      row.subject == subject && row.queue == some group) with
  | some row => pure row.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"the broker trace shows no subscription on {repr subject} carrying the queue group \
            {repr group} within {setupDeadlineMs} ms"
    sleepMillis 20
    awaitControlSubscription subject group deadline

/-- Wait, within a bounded deadline, for the traced control delivery and its
settlement. -/
private partial def awaitControlSettled (cid : Nat) (deadline : Nat) : IO Unit := do
  let rows ← readTrace
  if controlSettledInTrace rows cid then return ()
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure
      s!"the broker trace shows no control delivery of {repr publishedControlWork} with its \
          settlement on connection {cid} within {traceWaitDeadlineMs} ms"
  sleepMillis 25
  awaitControlSettled cid deadline

/-- The positive control's grouped subscription must be the one inbound `SUB`
on the control subject, carrying the ensured consumer's group token on the
control service connection. -/
private def controlSubscriptionProblems (rows : List TraceRow) (cid : Nat)
    (subject : String) : List String :=
  match (subRows rows).filter (fun row => row.subject == subject) with
  | [] => [s!"the broker trace shows no inbound SUB on {repr subject}"]
  | [row] =>
    let connectionProblems :=
      if row.cid == cid then []
      else
        [s!"the inbound SUB on {repr subject} was made on connection {row.cid}, not the \
            control service connection {cid}"]
    connectionProblems ++
      if row.queue == controlConsumer.deliver_group then []
      else
        [s!"the inbound SUB on {repr subject} carries {queueText row.queue}, not the ensured \
            consumer's {queueText controlConsumer.deliver_group}"]
  | rows' =>
    [s!"the broker trace shows {rows'.length} inbound SUBs on {repr subject}, expected exactly \
        one"]

/-- The one inbound complete `+ACK` on a control delivery's exact raw reply
subject, on the control connection. -/
private def controlSettlementProblems (rows : List TraceRow) (cid : Nat)
    (delivery : TracedDelivery) : List String :=
  match settlementEntries rows cid delivery.row.reply with
  | [] =>
    [s!"the broker trace shows no inbound PUB on the control delivery's raw reply \
        {repr delivery.row.reply} with the complete body {acknowledgement}"]
  | [entry] =>
    if entry.publication.headerSize.isSome then
      [s!"the inbound publication on {repr delivery.row.reply} carries a header block, not \
          the complete {acknowledgement} body"]
    else if entry.publication.totalSize != acknowledgement.toUTF8.size then
      [s!"the inbound publication on {repr delivery.row.reply} declares \
          {entry.publication.totalSize} bytes, not the complete \
          {acknowledgement.toUTF8.size}-byte {acknowledgement} body"]
    else []
  | entries =>
    [s!"the broker trace shows {entries.length} inbound PUBs on the control delivery's raw \
        reply {repr delivery.row.reply} with body {acknowledgement}, expected exactly one"]

/-- The traced broker delivery of the published control work item must decode
through the acknowledgement grammar to the control consumer, and its exact raw
reply must carry exactly one complete `+ACK` on the control connection. -/
private def controlDeliveryProblems (rows : List TraceRow) (cid : Nat) : List String :=
  match identifyControlDeliveries rows cid with
  | .error message => [message]
  | .ok deliveries =>
    match deliveries.filter (fun delivery => delivery.work == publishedControlWork) with
    | [] =>
      [s!"the broker trace shows no outbound broker delivery of the published control work \
          {repr publishedControlWork} on the control service connection {cid}"]
    | [delivery] => controlSettlementProblems rows cid delivery
    | many =>
      [s!"the broker trace shows {many.length} outbound broker deliveries of the published \
          control work on the control service connection {cid}, expected exactly one"]

/-- The positive control's run must end `.ok .closed` after the caller closes. -/
private def controlEndProblems
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error => [s!"the positive control run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"the positive control run ended at its deadline instead of the caller's clean close"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"the positive control run ended with the cause {repr cause} instead of a clean close"]
  | .ok (.error failure) => [s!"the positive control run failed: {repr failure}"]

/-- Wait, within a bounded deadline, for a run task to finish. -/
private partial def awaitRunOutcome {α : Type} (label : String)
    (task : Task (Except IO.Error α)) (deadline : Nat) :
    IO (Except IO.Error α) := do
  if ← IO.hasFinished task then
    return (← IO.wait task)
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure s!"{label}: the run did not finish within {drainDeadlineMs} ms after its \
      client closed"
  sleepMillis 10
  awaitRunOutcome label task deadline

/-- Run the same-run positive control once: the grouped explicit consumer
subscribes with its group token, receives the published control work item,
settles it `+ACK` on its exact raw reply, and ends `.ok .closed` after the
caller's close. -/
private def runPositiveControl (port : UInt16) (admin : Client) : IO (List String) := do
  let client ← startClient port "jsb3-control"
  try
    let spec : Service.Spec :=
      { delivery := controlDelivery
        deliverSubject := controlConsumer.deliver_subject
        deliverGroup := controlConsumer.deliver_group }
    let subject ←
      match spec.deliverSubject with
      | some subject => pure subject
      | none => setupFailure "the control binding's spec names no deliver subject"
    let group ←
      match controlConsumer.deliver_group with
      | some group => pure group
      | none => setupFailure "the ensured control consumer names no queue group"
    let workSubject ←
      match controlConsumer.filter_subject with
      | some subject => pure subject
      | none => setupFailure "the ensured control consumer names no filter subject"
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitControlSubscription subject group ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject publishedControlWork.reply publishedControlWork.body
    awaitControlSettled cid ((← IO.monoMsNow) + traceWaitDeadlineMs)
    match ← client.close with
    | .error error =>
      setupFailure s!"closing the positive control's service client was refused: {error.message}"
    | .ok () => pure ()
    let outcome ← awaitRunOutcome "positive control" task
      ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    return controlSubscriptionProblems rows cid subject ++
      controlDeliveryProblems rows cid ++ controlEndProblems outcome
  finally
    let _ ← client.close

/-! ## The refusal cases -/

/-- Wait, within a bounded deadline, for either the run returning (represented
by the task finishing) or a traced subscription on the exact refused subject.
Returns `true` when the subscription appeared first.  A bounded expiry with
neither is a setup failure, never an assertion. -/
private partial def awaitOutcomeOrSub {α : Type} (label : String)
    (task : Task (Except IO.Error α)) (subject : String) (deadline : Nat) :
    IO Bool := do
  if ← IO.hasFinished task then return false
  let rows ← readTrace
  if (subRows rows).any (fun row => row.subject == subject) then return true
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure
      s!"{label}: neither a run result nor a traced SUB on {repr subject} appeared within \
          {refusalDeadlineMs} ms"
  sleepMillis 20
  awaitOutcomeOrSub label task subject deadline

/-- A refused subject must have zero inbound `SUB` frames in the parsed trace.
The subject is the exact string placed in the case's `Spec` or `Config`. -/
private def subjectAbsenceProblems (label : String) (subject : String)
    (rows : List TraceRow) : List String :=
  let matching := (subRows rows).filter fun row => row.subject == subject
  match matching with
  | [] => []
  | found =>
    found.map fun row =>
      s!"{label}: the broker trace shows an inbound SUB on the refused subject \
          {repr subject} (connection {row.cid}, {queueText row.queue}, sid {repr row.sid})"

/-- A refusal case's handler invocation count must be zero. -/
private def handlerProblems (label : String) (invocations : Nat) : List String :=
  if invocations == 0 then []
  else
    [s!"{label}: the handler ran {invocations} times, expected zero invocations for a refused \
        binding"]

/-- A grouped non-explicit service refusal must be exactly the typed
`invalidConfiguration` failure with the expected message. -/
private def serviceRefusalOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  let expected := s!".error (.invalidConfiguration {repr expectedServiceMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.invalidConfiguration message) =>
      if message == expectedServiceMessage then []
      else
        [s!"{label}: observed .error (.invalidConfiguration {repr message}), expected \
            {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok endValue => [s!"{label}: observed .ok {repr endValue}, expected {expected}"]

/-- A grouped non-explicit direct push refusal must be exactly the typed
handler failure with the expected message. -/
private def pushRefusalOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Push.Failure ClientError) Unit)) :
    List String :=
  let expected := s!".error (.handler {repr expectedPushMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.handler message) =>
      if message == expectedPushMessage then []
      else [s!"{label}: observed .error (.handler {repr message}), expected {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok () => [s!"{label}: observed .ok (), expected {expected}"]

/-- Run one `Service.run` grouped non-explicit refusal case on its own fresh
client and return its observation problems. -/
private def runServiceRefusal (port : UInt16) (policy : AckPolicy) :
    IO (List String) := do
  let label := s!"Service.run push grouped {policyLabel policy}"
  let case := refusalCase "service" policy
  let client ← startClient port s!"jsb3-refuse-service-{policyToken policy}"
  try
    let invocations ← InvocationCounter.new
    let spec : Service.Spec :=
      { delivery := deliveryConfigFor policy
        deliverSubject := some case.deliverySubject
        deliverGroup := some case.group }
    let refusedSubject ←
      match spec.deliverSubject with
      | some subject => pure subject
      | none => setupFailure s!"{label}: the refusal binding's spec names no deliver subject"
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let sawSub ← awaitOutcomeOrSub label task refusedSubject
      ((← IO.monoMsNow) + refusalDeadlineMs)
    let outcome ←
      if sawSub then
        sleepMillis 200
        match ← client.close with
        | .error error =>
          setupFailure
            s!"{label}: closing the case's client after its traced SUB was refused: {error.message}"
        | .ok () => pure ()
        awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
      else
        let outcome ← IO.wait task
        match ← client.close with
        | .error error =>
          setupFailure s!"{label}: closing the case's client was refused: {error.message}"
        | .ok () => pure ()
        pure outcome
    let rows ← readTrace
    let invocationsSeen ← invocations.value
    return serviceRefusalOutcomeProblems label outcome ++
      subjectAbsenceProblems label refusedSubject rows ++
      handlerProblems label invocationsSeen
  finally
    let _ ← client.close

/-- Run one direct `Push.run` grouped non-explicit refusal case on its own
fresh client and return its observation problems. -/
private def runPushRefusal (port : UInt16) (policy : AckPolicy) :
    IO (List String) := do
  let label := s!"Push.run grouped {policyLabel policy}"
  let case := refusalCase "push" policy
  let client ← startClient port s!"jsb3-refuse-push-{policyToken policy}"
  try
    let invocations ← InvocationCounter.new
    let config : Push.Config :=
      { delivery := deliveryConfigFor policy
        subject := case.deliverySubject
        deliverGroup := some case.group
        maxInFlight := none }
    let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
      fun (_ : Nats.Msg) (_ : Option AckAddress) => do
        invocations.record
        pure .ack
    let task ← IO.asTask (Push.run JetStreamService.pushOps client config handler)
    let sawSub ← awaitOutcomeOrSub label task config.subject
      ((← IO.monoMsNow) + refusalDeadlineMs)
    let outcome ←
      if sawSub then
        sleepMillis 200
        match ← client.close with
        | .error error =>
          setupFailure
            s!"{label}: closing the case's client after its traced SUB was refused: {error.message}"
        | .ok () => pure ()
        awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
      else
        let outcome ← IO.wait task
        match ← client.close with
        | .error error =>
          setupFailure s!"{label}: closing the case's client was refused: {error.message}"
        | .ok () => pure ()
        pure outcome
    let rows ← readTrace
    let invocationsSeen ← invocations.value
    return pushRefusalOutcomeProblems label outcome ++
      subjectAbsenceProblems label config.subject rows ++
      handlerProblems label invocationsSeen
  finally
    let _ ← client.close

/-- Run the scenario once against the harness's broker and return the process
status: `0` when every assertion holds, `1` when an assertion fails, and `2`
when setup prevented the assertions from running. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jsb3-admin"
    try
      ensureStream admin
      createConsumer admin controlConsumer
      let controlProblems ← runPositiveControl port admin
      let mut problems : List String := controlProblems
      for policy in groupedPolicies do
        problems := problems ++ (← runServiceRefusal port policy)
      for policy in groupedPolicies do
        problems := problems ++ (← runPushRefusal port policy)
      if !problems.isEmpty then
        throw (IO.userError (String.intercalate "; " problems))
      IO.println s!"PASS  {checkName}"
      return 0
    finally
      let _ ← admin.close
  catch error =>
    match error with
    | .userError message =>
      if message.startsWith "setup: " then
        IO.println s!"SETUP  {checkName}\n      {message}"
        return 2
      else
        IO.println s!"FAIL  {checkName}\n      {message}"
        return 1
    | other =>
      IO.println s!"SETUP  {checkName}\n      {other}"
      return 2

end JetStreamServiceGroupedPolicyContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceGroupedPolicyContract.runScenario args)
