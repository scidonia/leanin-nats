/-
  JSB4: a library caller runs ungrouped push `.none` services and direct push
  runs, explicit push and pull settlement controls, and the finite
  `maxAckPending` and pull `.none` refusals against one fresh broker, observing
  the typed results and the broker's protocol trace.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` and `Nats.JetStream.Runtime.Push.run`
  against the harness's real `nats-server` v2.15.3.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result, `Push.run`'s public entry point and
  its `Except (Push.Failure ClientError) Unit` result, the real service client
  connections as the broker's `-DV` protocol trace records them, and the
  broker's `$JS.API.CONSUMER.MSG.NEXT` fetch requests for the pull cases.  No
  private field, runtime coordinator state, fake ops, fake broker, or scripted
  clock is inspected.

  Given: a fresh broker with a temporary store; the `SERVICE` stream; and four
  durable consumers the driver creates through the public
  `Api.Consumer.CreateRequest` exchange route: an explicit push control
  consumer, an ungrouped push `.none` consumer, an explicit pull control
  consumer, and a pull `.none` consumer.  Each refusal case uses its own fresh
  service client and unique delivery or consumer values.

  When: the driver runs four phases sequentially on fresh clients: valid
  ungrouped push `.none` dispatch through `Service.run` and directly through
  `Push.run`; an explicit push settlement control; an explicit pull settlement
  control; and the three refusal cases (direct push `.none` with finite
  `maxAckPending`, service push `.none` with finite `maxAckPending`, and service
  pull `.none`).  Each refusal invocation runs as a task while the driver waits
  bounded for either its result or the external transport event — a traced
  `SUB` on that case's exact refused delivery subject for the push cases, or an
  inbound `PUB` fetch request on the exact pull consumer-next subject for the
  pull case; if the event appears first, the driver closes that case's client
  so the run returns and records the observed result.  A bounded expiry with
  neither is a setup failure.

  Then: each refusal returns its exact typed failure with zero `SUB` or zero
  fetch on that case's exact subject and zero handler invocations; each valid
  push `.none` phase dispatches its published work to the handler exactly once,
  ends cleanly after the caller's close without a missing-address failure, and
  publishes no settlement body on its connection; and the same-run explicit
  push and pull controls subscribe, deliver, decode their acknowledgement
  replies and settle exactly one complete `+ACK` on the delivery's exact raw
  reply, with the pull control's fetch request carrying the configured batch.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Api
import Nats.JetStream.Fetch.Json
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

namespace JetStreamServiceAckPolicyNoneContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service acknowledgement policy none: ungrouped push none dispatches once without settlement and refuses finite maxAckPending, pull none refuses before fetch, and same-run explicit push and pull controls settle"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- A consumer's configured name, for diagnostics and routes. -/
private def consumerNameOf (config : ConsumerConfig) : String :=
  (config.name).getD ""

/-- The explicit push control consumer's name. -/
private def explicitConsumerName : String := "jsb4-explicit-worker"

/-- The explicit push control consumer's delivery subject. -/
private def explicitDeliverySubject : String := "service.deliver.jsb4.explicit"

/-- The work subject the explicit push control consumer filters. -/
private def explicitWorkSubject : String := "service.work.jsb4.explicit"

/-- The ungrouped `none` push consumer's name. -/
private def noneConsumerName : String := "jsb4-none-worker"

/-- The ungrouped `none` push consumer's delivery subject. -/
private def noneDeliverySubject : String := "service.deliver.jsb4.none"

/-- The work subject the ungrouped `none` push consumer filters. -/
private def noneWorkSubject : String := "service.work.jsb4.none"

/-- The explicit pull control consumer's name. -/
private def pullControlConsumerName : String := "jsb4-pull-control"

/-- The work subject the explicit pull control consumer filters. -/
private def pullControlWorkSubject : String := "service.work.jsb4.pull.control"

/-- The pull `none` consumer's name. -/
private def pullNoneConsumerName : String := "jsb4-pull-none"

/-- The work subject the pull `none` consumer filters. -/
private def pullNoneWorkSubject : String := "service.work.jsb4.pull.none"

/-- The driver-created durable push consumer for the explicit positive control.

Explicit acknowledgement, all delivery, a 30-second acknowledgement wait, and
no finite delivery or pending bound are the configuration the explicit push
settlement route requires.  Only the name, filter and delivery subject differ
from the example's own push consumer; the queue group is none. -/
private def explicitConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some explicitConsumerName
    durable_name := some explicitConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some explicitWorkSubject
    deliver_subject := some explicitDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped push `.none` consumer.

`ack_policy := .none` makes its deliveries dispatch-only, and its
`max_ack_pending` is omitted because the server rejects a push consumer whose
`ack_policy` is `none` and whose `max_ack_pending` is positive.  It is
ungrouped, so the grouped non-explicit refusal does not apply. -/
private def noneConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some noneConsumerName
    durable_name := some noneConsumerName
    ack_policy := .none
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some noneWorkSubject
    deliver_subject := some noneDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable explicit pull consumer for the pull positive
control.  It has no delivery subject and no queue group. -/
private def pullControlConsumer : ConsumerConfig :=
  { JetStreamService.pullConsumer with
    name := some pullControlConsumerName
    durable_name := some pullControlConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some pullControlWorkSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable pull `.none` consumer whose consumer-next subject
is the trace subject of the pull refusal case.  It has no delivery subject, no
queue group, and no finite pending bound. -/
private def pullNoneConsumer : ConsumerConfig :=
  { JetStreamService.pullConsumer with
    name := some pullNoneConsumerName
    durable_name := some pullNoneConsumerName
    ack_policy := .none
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some pullNoneWorkSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none }

/-- The delivery engine configuration of one ensured consumer, with the
acknowledgement wait taken from the consumer's nanosecond value. -/
private def deliveryFromConsumer (config : ConsumerConfig) : Delivery.Config where
  ackPolicy := config.ack_policy
  ackWait := ((config.ack_wait).getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- The explicit push control's delivery configuration. -/
private def explicitDelivery : Delivery.Config :=
  deliveryFromConsumer explicitConsumer

/-- The valid `.none` push delivery configuration. -/
private def noneDelivery : Delivery.Config :=
  deliveryFromConsumer noneConsumer

/-- The explicit pull control's delivery configuration. -/
private def pullControlDelivery : Delivery.Config :=
  deliveryFromConsumer pullControlConsumer

/-- The pull `.none` refusal's delivery configuration. -/
private def pullNoneDelivery : Delivery.Config :=
  deliveryFromConsumer pullNoneConsumer

/-- The invalid `.none` push configuration declaring a finite pending bound.
It keeps the ensured `.none` consumer's acknowledgement policy and wait and adds
`maxAckPending := some 1`, which both push validation routes refuse. -/
private def finiteMaxAckPendingDelivery : Delivery.Config :=
  { noneDelivery with maxAckPending := some 1 }

/-- The direct push refusal case's exact delivery subject. -/
private def pushRefusalSubject : String := "service.deliver.jsb4.refuse.push"

/-- The service push refusal case's exact delivery subject. -/
private def servicePushRefusalSubject : String := "service.deliver.jsb4.refuse.service"

/-- The pull control consumer-next subject derived from the ensured consumer. -/
private def pullControlFetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{consumerNameOf pullControlConsumer}"

/-- The pull `.none` refusal case's exact consumer-next subject derived from the
ensured consumer. -/
private def pullNoneFetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{consumerNameOf pullNoneConsumer}"

/-- The one work item the valid service push `.none` phase publishes and the
handler must receive. -/
private def serviceNoneWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb4.none.service", body := "JSB4 service none body 6a1c" }

/-- The one work item the direct push `.none` phase publishes and the handler
must receive. -/
private def pushNoneWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb4.none.push", body := "JSB4 push none body 8d27" }

/-- The one work item the explicit push control publishes. -/
private def explicitControlWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb4.explicit.control",
    body := "JSB4 explicit push control body 3f9e" }

/-- The one work item the explicit pull control publishes. -/
private def pullControlWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb4.pull.control", body := "JSB4 pull control body 5b40" }

/-- The exact message a `.none` push service with finite `maxAckPending`
returns. -/
private def expectedServiceRefusalMessage : String :=
  "an ack_policy none push service cannot declare maxAckPending"

/-- The exact message a direct `.none` push run with finite `maxAckPending`
returns. -/
private def expectedPushRefusalMessage : String :=
  "invalid Push config: ack_policy none cannot declare maxAckPending"

/-- The exact message a pull `.none` service returns. -/
private def expectedPullRefusalMessage : String :=
  "pull mode requires explicit acknowledgement"

/-- The acknowledgement command the transport publishes for `.ack`, derived
from the same protocol value the transport publishes. -/
private def acknowledgement : String :=
  Nats.Wire.render (Ack.AckKind.body .ack)

/-- The settlement bodies the runtime can publish, derived from the same
protocol values the transport publishes.  A dispatch-only `.none` connection
must carry none of them. -/
private def settlementBodies : List String :=
  [Ack.AckKind.ack, Ack.AckKind.nak, Ack.AckKind.inProgress, Ack.AckKind.term].map
    fun kind => Nats.Wire.render (Ack.AckKind.body kind)

/-- How long the driver waits for a setup subscription, fetch or delivery. -/
private def setupDeadlineMs : Nat := 10000

/-- How long the driver waits for a control delivery, settlement or handler
invocation. -/
private def traceWaitDeadlineMs : Nat := 20000

/-- How long the driver waits for a refusal run to return or show transport
activity. -/
private def refusalDeadlineMs : Nat := 10000

/-- How long the driver waits for a run task to finish after closing its
client. -/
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

/-- The ensured consumer's delivery subject, required by a push route. -/
private def requiredDeliverySubject (config : ConsumerConfig) (label : String) :
    IO String := do
  match config.deliver_subject with
  | some subject => pure subject
  | none => setupFailure s!"the ensured {label} consumer names no delivery subject"

/-- The ensured consumer's filter subject, the work subject its route publishes
on. -/
private def requiredFilterSubject (config : ConsumerConfig) (label : String) :
    IO String := do
  match config.filter_subject with
  | some subject => pure subject
  | none => setupFailure s!"the ensured {label} consumer names no filter subject"

/-- Render a queue group token for a diagnostic. -/
private def queueText : Option String → String
  | some group => toString (repr group)
  | none => "no queue group"

/-! ## The caller's invocation counter -/

/-- A counter of handler invocations for one case. -/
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

/-- Wait, within a bounded deadline, for the handler to have run at least the
expected number of times.  Returns `false` if the deadline passes first; the
caller still observes the run and reports the count as an assertion. -/
private partial def awaitHandlerCount (counter : InvocationCounter)
    (expected : Nat) (deadline : Nat) : IO Bool := do
  if (← counter.value) >= expected then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitHandlerCount counter expected deadline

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
reply and the payload row that followed it on that connection. -/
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
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB4 does)"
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

/-- Every delivery on one connection whose acknowledgement reply decodes to
`SERVICE` and the named consumer, with its parsed payload. -/
private def identifyDeliveries (rows : List TraceRow) (cid : Nat)
    (consumerName : String) : Except String (List TracedDelivery) := do
  (deliveryRows rows cid).mapM fun row => do
    let address ←
      match Ack.AckAddress.parse row.reply with
      | .ok address => pure address
      | .error message =>
        throw s!"the delivery's reply subject {repr row.reply} is not an acknowledgement \
            address: {message}"
    if address.stream != streamName || address.consumer != consumerName then
      throw s!"the delivery's reply {repr row.reply} decodes to \
          {address.stream}/{address.consumer}, not {streamName}/{consumerName}"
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

/-! ## Waiting for subscriptions, fetches, deliveries and runs -/

/-- Wait, within a bounded deadline, for an inbound `SUB` on the subject with
the expected queue group, optionally excluding a connection already observed.
Returns the connection that made the subscription. -/
private partial def awaitSubscriptionExcept (label : String) (subject : String)
    (expectedQueue : Option String) (excludeCid : Option Nat) (deadline : Nat) :
    IO Nat := do
  let rows ← readTrace
  let rowMatches : SubRow → Bool := fun row =>
    row.subject == subject && row.queue == expectedQueue &&
      (match excludeCid with
        | some cid => row.cid != cid
        | none => true)
  match (subRows rows).find? rowMatches with
  | some row => pure row.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: the broker trace shows no subscription on {repr subject} with \
            {queueText expectedQueue} within {setupDeadlineMs} ms"
    sleepMillis 20
    awaitSubscriptionExcept label subject expectedQueue excludeCid deadline

/-- Wait, within a bounded deadline, for an inbound fetch request `PUB` on the
consumer-next subject and return the connection that published it. -/
private partial def awaitFetchRequest (label : String) (subject : String)
    (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (inboundEntries rows).find? (fun entry => entry.publication.subject == subject) with
  | some entry => pure entry.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: the broker trace shows no inbound fetch request PUB on {repr subject} \
            within {setupDeadlineMs} ms"
    sleepMillis 20
    awaitFetchRequest label subject deadline

/-- The count of inbound complete-acknowledgement publications on one raw reply
subject on one connection. -/
private def settlementEntries (rows : List TraceRow) (cid : Nat) (reply : String) :
    List InboundEntry :=
  (inboundEntries rows).filter fun entry =>
    entry.cid == cid &&
    entry.publication.subject == reply &&
    entry.body == some acknowledgement

/-- Whether the trace shows a delivery of the published work item with at least
one inbound publication of the acknowledgement body on its raw reply subject. -/
private def controlReadyInTrace (rows : List TraceRow) (cid : Nat)
    (consumerName : String) (work : JetStreamService.Work) : Bool :=
  match identifyDeliveries rows cid consumerName with
  | .error _ => false
  | .ok deliveries =>
    match deliveries.filter (fun (delivery : TracedDelivery) => delivery.work == work) with
    | [] => false
    | delivery :: _ => !(settlementEntries rows cid delivery.row.reply).isEmpty

/-- Wait, within a bounded deadline, for the traced control delivery and its
settlement publication; a bounded expiry is a setup failure because the
positive control's delivery or settlement is required before its assertions can
be read. -/
private partial def awaitDeliverySettled (label : String) (cid : Nat)
    (consumerName : String) (work : JetStreamService.Work) (deadline : Nat) :
    IO Unit := do
  let rows ← readTrace
  if controlReadyInTrace rows cid consumerName work then return ()
  if (← IO.monoMsNow) ≥ deadline then
    let detail :=
      match identifyDeliveries rows cid consumerName with
      | .error message => message
      | .ok deliveries =>
        match deliveries.filter (fun (delivery : TracedDelivery) =>
            delivery.work == work) with
        | [] =>
          s!"no outbound delivery of {repr work} on connection {cid}"
        | delivery :: _ =>
          s!"no acknowledged settlement for {repr work} on {repr delivery.row.reply}"
    setupFailure
      s!"{label}: the broker trace shows no control delivery and settlement within \
          {traceWaitDeadlineMs} ms ({detail})"
  sleepMillis 25
  awaitDeliverySettled label cid consumerName work deadline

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

/-- Wait, within a bounded deadline, for either the run returning (represented
by the task finishing) or a traced inbound fetch request `PUB` on the exact
consumer-next subject.  Returns `true` when the fetch appeared first.  A bounded
expiry with neither is a setup failure, never an assertion. -/
private partial def awaitOutcomeOrFetch {α : Type} (label : String)
    (task : Task (Except IO.Error α)) (subject : String) (deadline : Nat) :
    IO Bool := do
  if ← IO.hasFinished task then return false
  let rows ← readTrace
  if (inboundEntries rows).any (fun entry => entry.publication.subject == subject) then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure
      s!"{label}: neither a run result nor a traced fetch request PUB on \
          {repr subject} appeared within {refusalDeadlineMs} ms"
  sleepMillis 20
  awaitOutcomeOrFetch label task subject deadline

/-! ## Trace relation problems -/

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

/-- A refused pull consumer-next subject must have zero inbound fetch request
`PUB` frames in the parsed trace. -/
private def fetchAbsenceProblems (label : String) (subject : String)
    (rows : List TraceRow) : List String :=
  let matching := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == subject
  match matching with
  | [] => []
  | found =>
    found.map fun entry =>
      s!"{label}: the broker trace shows an inbound fetch request PUB on the refused \
          consumer-next subject {repr subject} (connection {entry.cid})"

/-- A case's handler invocation count must equal its expected count. -/
private def handlerCountProblems (label : String) (expected : Nat)
    (invocations : Nat) : List String :=
  if invocations == expected then []
  else
    [s!"{label}: the handler ran {invocations} times, expected {expected} invocation(s)"]

/-- A dispatch-only `.none` connection must show zero inbound settlement
publications: a complete body equal to any settlement body on that connection. -/
private def settlementPublicationProblems (label : String) (rows : List TraceRow)
    (cid : Nat) : List String :=
  let entries := (inboundEntries rows).filter fun entry => entry.cid == cid
  entries.filterMap fun entry =>
    match entry.body with
    | some traced =>
      match bodyOf entry.publication.headerSize entry.publication.totalSize traced with
      | .ok body =>
        if settlementBodies.contains body then
          some s!"{label}: the broker trace shows an inbound settlement publication on \
              {repr entry.publication.subject} with complete body {repr body} on connection {cid}"
        else none
      | .error _ => none
    | none => none

/-- The positive control's subscription must be the one inbound `SUB` on the
control subject on the control service connection, with the ensured consumer's
queue group. -/
private def subscriptionProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (subject : String) (expectedQueue : Option String) : List String :=
  match (subRows rows).filter (fun row => row.subject == subject) with
  | [] => [s!"{label}: the broker trace shows no inbound SUB on {repr subject}"]
  | [row] =>
    let connectionProblems :=
      if row.cid == cid then []
      else
        [s!"{label}: the inbound SUB on {repr subject} was made on connection {row.cid}, not \
            the control service connection {cid}"]
    connectionProblems ++
      if row.queue == expectedQueue then []
      else
        [s!"{label}: the inbound SUB on {repr subject} carries {queueText row.queue}, not the \
            ensured consumer's {queueText expectedQueue}"]
  | rows' =>
    [s!"{label}: the broker trace shows {rows'.length} inbound SUBs on {repr subject}, \
        expected exactly one"]

/-- The one inbound complete `+ACK` on a delivery's exact raw reply subject, on
its connection. -/
private def controlSettlementProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (delivery : TracedDelivery) : List String :=
  match settlementEntries rows cid delivery.row.reply with
  | [] =>
    [s!"{label}: the broker trace shows no inbound PUB on the delivery's raw reply \
        {repr delivery.row.reply} with the complete body {acknowledgement}"]
  | [entry] =>
    if entry.publication.headerSize.isSome then
      [s!"{label}: the inbound publication on {repr delivery.row.reply} carries a header block, \
          not the complete {acknowledgement} body"]
    else if entry.publication.totalSize != acknowledgement.toUTF8.size then
      [s!"{label}: the inbound publication on {repr delivery.row.reply} declares \
          {entry.publication.totalSize} bytes, not the complete \
          {acknowledgement.toUTF8.size}-byte {acknowledgement} body"]
    else []
  | entries =>
    [s!"{label}: the broker trace shows {entries.length} inbound PUBs on the delivery's raw \
        reply {repr delivery.row.reply} with body {acknowledgement}, expected exactly one"]

/-- The traced broker delivery of the published work item must decode through
the acknowledgement grammar to the named consumer, and its exact raw reply must
carry exactly one complete `+ACK` on that connection. -/
private def deliverySettlementProblems (label : String) (rows : List TraceRow)
    (cid : Nat) (consumerName : String) (work : JetStreamService.Work) :
    List String :=
  match identifyDeliveries rows cid consumerName with
  | .error message => [s!"{label}: {message}"]
  | .ok deliveries =>
    match deliveries.filter (fun (delivery : TracedDelivery) => delivery.work == work) with
    | [] =>
      [s!"{label}: the broker trace shows no outbound broker delivery of the published work \
          {repr work} on the connection {cid}"]
    | [delivery] => controlSettlementProblems label rows cid delivery
    | many =>
      [s!"{label}: the broker trace shows {many.length} outbound broker deliveries of the \
          published work {repr work} on the connection {cid}, expected exactly one"]

/-- Check the pull control's parsed fetch requests: at least one inbound fetch
`PUB` on the consumer-next subject on that connection, each body decoded through
the fetch-request grammar with `batch` equal to the configured window. -/
private def fetchBatchProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (subject : String) (expectedBatch : Nat) : List String :=
  let matching := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  match matching with
  | [] =>
    [s!"{label}: the broker trace shows no inbound fetch request PUB on {repr subject} on \
        connection {cid}"]
  | entries =>
    entries.flatMap fun entry =>
      match entry.body with
      | none =>
        [s!"{label}: the fetch request PUB on {repr subject} has no traced payload line"]
      | some traced =>
        match bodyOf entry.publication.headerSize entry.publication.totalSize traced with
        | .error message =>
          [s!"{label}: the fetch request PUB on {repr subject} has no complete body: {message}"]
        | .ok body =>
          match Fetch.FetchRequest.ofJsonString? body with
          | .error message =>
            [s!"{label}: the fetch request body on {repr subject} is not a fetch request: \
                {message}"]
          | .ok request =>
            if request.batch == expectedBatch then []
            else
              [s!"{label}: the fetch request on {repr subject} asks for batch \
                  {request.batch}, expected {expectedBatch}"]

/-! ## Result and end problems -/

/-- A service push `.none` run must end `.ok .closed` after the caller closes,
never a missing-address failure or another end. -/
private def noneServiceEndProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected .ok .closed"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"{label}: observed .ok .deadline, expected .ok .closed"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"{label}: observed .ok (.closedWith {repr cause}), expected .ok .closed"]
  | .ok (.error failure) =>
    [s!"{label}: observed .error {repr failure}, expected .ok .closed"]

/-- A direct push `.none` run must end `.ok ()` after the caller closes, never a
missing-address failure or another end. -/
private def pushNoneEndProblems (label : String)
    (outcome : Except IO.Error (Except (Push.Failure ClientError) Unit)) :
    List String :=
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected .ok ()"]
  | .ok (.ok ()) => []
  | .ok (.error failure) =>
    [s!"{label}: observed .error {repr failure}, expected .ok ()"]

/-- The explicit push control's run must end `.ok .closed` after the caller
closes. -/
private def controlEndProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error => [s!"{label}: the run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"{label}: the run ended at its deadline instead of the caller's clean close"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"{label}: the run ended with the cause {repr cause} instead of a clean close"]
  | .ok (.error failure) => [s!"{label}: the run failed: {repr failure}"]

/-- A `.none` push service with finite `maxAckPending` must return exactly the
typed `invalidConfiguration` failure with the expected message. -/
private def serviceRefusalOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  let expected := s!".error (.invalidConfiguration {repr expectedServiceRefusalMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.invalidConfiguration message) =>
      if message == expectedServiceRefusalMessage then []
      else
        [s!"{label}: observed .error (.invalidConfiguration {repr message}), expected \
            {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok endValue => [s!"{label}: observed .ok {repr endValue}, expected {expected}"]

/-- A direct push `.none` run with finite `maxAckPending` must return exactly the
typed handler failure with the expected message. -/
private def pushRefusalOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Push.Failure ClientError) Unit)) :
    List String :=
  let expected := s!".error (.handler {repr expectedPushRefusalMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.handler message) =>
      if message == expectedPushRefusalMessage then []
      else [s!"{label}: observed .error (.handler {repr message}), expected {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok () => [s!"{label}: observed .ok (), expected {expected}"]

/-- A pull `.none` service must return exactly the typed `invalidConfiguration`
failure with the expected message. -/
private def pullRefusalOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  let expected := s!".error (.invalidConfiguration {repr expectedPullRefusalMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.invalidConfiguration message) =>
      if message == expectedPullRefusalMessage then []
      else
        [s!"{label}: observed .error (.invalidConfiguration {repr message}), expected \
            {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok endValue => [s!"{label}: observed .ok {repr endValue}, expected {expected}"]

/-! ## Phase 1: valid ungrouped push `.none` dispatch -/

/-- Run the valid ungrouped push `.none` phases: `Service.run` then direct
`Push.run`, each on its own fresh client, publishing one work item and awaiting
its handler invocation before closing the client and awaiting the clean end.
Each phase's `.none` connection must show zero inbound settlement publications. -/
private def runNonePushPhases (port : UInt16) (admin : Client) : IO (List String) := do
  let deliverySubject ← requiredDeliverySubject noneConsumer "none-worker"
  let workSubject ← requiredFilterSubject noneConsumer "none-worker"

  let serviceLabel := "Service.run push .none"
  let serviceClient ← startClient port "jsb4-none-service"
  let (serviceProblems, serviceCid) ←
    try
      let invocations ← InvocationCounter.new
      let spec : Service.Spec :=
        { delivery := noneDelivery
          deliverSubject := some deliverySubject
          deliverGroup := noneConsumer.deliver_group }
      let binding : Service.Binding Client Subscription ClientError :=
        { spec := spec
          mode := .push JetStreamService.pushOps none
          handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
            invocations.record
            pure (.settle .ack)
          publish := fun client inbox body => client.publish inbox body }
      let task ← IO.asTask (Service.run binding serviceClient)
      let cid ← awaitSubscriptionExcept serviceLabel deliverySubject
        noneConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
      publishWork admin workSubject serviceNoneWork.reply serviceNoneWork.body
      let _ ← awaitHandlerCount invocations 1 ((← IO.monoMsNow) + traceWaitDeadlineMs)
      match ← serviceClient.close with
      | .error error =>
        setupFailure
          s!"{serviceLabel}: closing the case's client was refused: {error.message}"
      | .ok () => pure ()
      let outcome ← awaitRunOutcome serviceLabel task
        ((← IO.monoMsNow) + drainDeadlineMs)
      let rows ← readTrace
      let seen ← invocations.value
      let problems := noneServiceEndProblems serviceLabel outcome ++
        handlerCountProblems serviceLabel 1 seen ++
        settlementPublicationProblems serviceLabel rows cid
      pure (problems, cid)
    finally
      let _ ← serviceClient.close

  let pushLabel := "Push.run .none"
  let pushClient ← startClient port "jsb4-none-push"
  let pushProblems ←
    try
      let invocations ← InvocationCounter.new
      let config : Push.Config :=
        { delivery := noneDelivery
          subject := deliverySubject
          deliverGroup := noneConsumer.deliver_group
          maxInFlight := none }
      let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
        fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          pure .ack
      let task ← IO.asTask (Push.run JetStreamService.pushOps pushClient config handler)
      let cid ← awaitSubscriptionExcept pushLabel deliverySubject
        noneConsumer.deliver_group (some serviceCid)
        ((← IO.monoMsNow) + setupDeadlineMs)
      publishWork admin workSubject pushNoneWork.reply pushNoneWork.body
      let _ ← awaitHandlerCount invocations 1 ((← IO.monoMsNow) + traceWaitDeadlineMs)
      match ← pushClient.close with
      | .error error =>
        setupFailure
          s!"{pushLabel}: closing the case's client was refused: {error.message}"
      | .ok () => pure ()
      let outcome ← awaitRunOutcome pushLabel task
        ((← IO.monoMsNow) + drainDeadlineMs)
      let rows ← readTrace
      let seen ← invocations.value
      pure (pushNoneEndProblems pushLabel outcome ++
        handlerCountProblems pushLabel 1 seen ++
        settlementPublicationProblems pushLabel rows cid)
    finally
      let _ ← pushClient.close

  return serviceProblems ++ pushProblems

/-! ## Phase 2: explicit push settlement control -/

/-- Run the explicit push positive control: the ensured explicit consumer's
delivery subject is subscribed without a queue group, the published control
work item is delivered with an acknowledgement reply decoding to `SERVICE` and
the control consumer, and exactly one complete `+ACK` lands on that delivery's
exact raw reply before the run ends `.ok .closed` after the caller's close. -/
private def runExplicitPushControl (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push explicit control"
  let client ← startClient port "jsb4-explicit-push-control"
  try
    let deliverySubject ← requiredDeliverySubject explicitConsumer "explicit-worker"
    let workSubject ← requiredFilterSubject explicitConsumer "explicit-worker"
    let spec : Service.Spec :=
      { delivery := explicitDelivery
        deliverSubject := some deliverySubject
        deliverGroup := explicitConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      explicitConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject explicitControlWork.reply explicitControlWork.body
    awaitDeliverySettled label cid (consumerNameOf explicitConsumer) explicitControlWork
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    match ← client.close with
    | .error error =>
      setupFailure s!"{label}: closing the control's client was refused: {error.message}"
    | .ok () => pure ()
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    return subscriptionProblems label rows cid deliverySubject
        explicitConsumer.deliver_group ++
      deliverySettlementProblems label rows cid (consumerNameOf explicitConsumer)
        explicitControlWork ++
      controlEndProblems label outcome
  finally
    let _ ← client.close

/-! ## Phase 3: explicit pull settlement control -/

/-- Run the explicit pull positive control: the ensured pull consumer's
consumer-next subject receives a fetch request whose batch is the configured
window, the published control work item is delivered with an acknowledgement
reply decoding to `SERVICE` and the control consumer, reaches the handler, and
settles with exactly one complete `+ACK` on that delivery's exact raw reply. -/
private def runPullControl (port : UInt16) (admin : Client) : IO (List String) := do
  let label := "Service.run pull explicit control"
  let client ← startClient port "jsb4-pull-control"
  try
    let invocations ← InvocationCounter.new
    let consumer := consumerNameOf pullControlConsumer
    let workSubject ← requiredFilterSubject pullControlConsumer "pull-control"
    let fetchSubject := pullControlFetchSubject
    let now ← IO.monoMsNow
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := pullControlDelivery
            deliverSubject := none
            deliverGroup := none }
        mode := .pull (JetStreamService.pullOps streamName consumer) 1 (now + 30000)
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitFetchRequest label fetchSubject ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject pullControlWork.reply pullControlWork.body
    awaitDeliverySettled label cid consumer pullControlWork
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    match ← client.close with
    | .error error =>
      setupFailure s!"{label}: closing the control's client was refused: {error.message}"
    | .ok () => pure ()
    let _ ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let seen ← invocations.value
    return fetchBatchProblems label rows cid fetchSubject 1 ++
      deliverySettlementProblems label rows cid consumer pullControlWork ++
      handlerCountProblems label 1 seen
  finally
    let _ ← client.close

/-! ## Phase 4: refusal cases -/

/-- Run the direct `Push.run` `.none` + finite `maxAckPending` refusal case on
its own fresh client. -/
private def runPushRefusal (port : UInt16) : IO (List String) := do
  let label := "Push.run push .none finite maxAckPending"
  let client ← startClient port "jsb4-refuse-push"
  try
    let invocations ← InvocationCounter.new
    let config : Push.Config :=
      { delivery := finiteMaxAckPendingDelivery
        subject := pushRefusalSubject
        deliverGroup := none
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
    let seen ← invocations.value
    return pushRefusalOutcomeProblems label outcome ++
      subjectAbsenceProblems label config.subject rows ++
      handlerCountProblems label 0 seen
  finally
    let _ ← client.close

/-- Run the `Service.run` push `.none` + finite `maxAckPending` refusal case on
its own fresh client. -/
private def runServicePushRefusal (port : UInt16) : IO (List String) := do
  let label := "Service.run push .none finite maxAckPending"
  let client ← startClient port "jsb4-refuse-service"
  try
    let invocations ← InvocationCounter.new
    let spec : Service.Spec :=
      { delivery := finiteMaxAckPendingDelivery
        deliverSubject := some servicePushRefusalSubject
        deliverGroup := none }
    let refusedSubject ←
      match spec.deliverSubject with
      | some subject => pure subject
      | none =>
        setupFailure s!"{label}: the refusal binding's spec names no deliver subject"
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
    let seen ← invocations.value
    return serviceRefusalOutcomeProblems label outcome ++
      subjectAbsenceProblems label refusedSubject rows ++
      handlerCountProblems label 0 seen
  finally
    let _ ← client.close

/-- Run the `Service.run` pull `.none` refusal case on its own fresh client,
waiting bounded for either the typed result or an inbound fetch request on that
consumer's exact consumer-next subject. -/
private def runPullRefusal (port : UInt16) : IO (List String) := do
  let label := "Service.run pull .none"
  let client ← startClient port "jsb4-refuse-pull"
  try
    let invocations ← InvocationCounter.new
    let consumer := consumerNameOf pullNoneConsumer
    let fetchSubject := pullNoneFetchSubject
    let now ← IO.monoMsNow
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := pullNoneDelivery
            deliverSubject := none
            deliverGroup := none }
        mode := .pull (JetStreamService.pullOps streamName consumer) 1 (now + 30000)
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let sawFetch ← awaitOutcomeOrFetch label task fetchSubject
      ((← IO.monoMsNow) + refusalDeadlineMs)
    let outcome ←
      if sawFetch then
        sleepMillis 200
        match ← client.close with
        | .error error =>
          setupFailure
            s!"{label}: closing the case's client after its traced fetch was refused: {error.message}"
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
    let seen ← invocations.value
    return pullRefusalOutcomeProblems label outcome ++
      fetchAbsenceProblems label fetchSubject rows ++
      handlerCountProblems label 0 seen
  finally
    let _ ← client.close

/-- Run the scenario once against the harness's broker and return the process
status: `0` when every assertion holds, `1` when an assertion fails, and `2`
when setup prevented the assertions from running. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jsb4-admin"
    try
      ensureStream admin
      createConsumer admin explicitConsumer
      createConsumer admin noneConsumer
      createConsumer admin pullControlConsumer
      createConsumer admin pullNoneConsumer
      let mut problems : List String := []
      problems := problems ++ (← runNonePushPhases port admin)
      problems := problems ++ (← runExplicitPushControl port admin)
      problems := problems ++ (← runPullControl port admin)
      problems := problems ++ (← runPushRefusal port)
      problems := problems ++ (← runServicePushRefusal port)
      problems := problems ++ (← runPullRefusal port)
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

end JetStreamServiceAckPolicyNoneContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceAckPolicyNoneContract.runScenario args)
