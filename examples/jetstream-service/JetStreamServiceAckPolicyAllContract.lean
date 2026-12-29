/-
  JSB5: a library caller runs an ungrouped push `.all` service with a finite
  handler window, explicit push and pull settlement controls, and the unsafe
  `ack_policy` refusals against one fresh broker, observing the typed results,
  cumulative `+ACK` ordering, the consumer acknowledgement floor and the
  broker's protocol trace.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` and `Nats.JetStream.Runtime.Push.run`
  against the harness's real `nats-server` v2.15.3.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result, `Push.run`'s public entry point and
  its `Except (Push.Failure ClientError) Unit` result, the real service client
  connections as the broker's `-DV` protocol trace records them, the broker's
  `$JS.API.CONSUMER.MSG.NEXT` fetch requests for the pull cases, and the
  broker's `$JS.API.CONSUMER.INFO` acknowledgement-floor response for the valid
  `.all` phase.  No private field, runtime coordinator state, fake ops, fake
  broker, or scripted clock is inspected.

  Given: a fresh broker with a temporary store; the `SERVICE` stream; and three
  durable consumers the driver creates through the public
  `Api.Consumer.CreateRequest` exchange route: an ungrouped push `.all` worker,
  an ungrouped explicit push control, and an explicit pull control.  Each
  refusal case uses its own fresh service client and unique ungrouped delivery
  or consumer values.

  When: the driver runs its phases sequentially on fresh clients: the valid
  ungrouped push `.all` cumulative ordered phase through `Service.run` with a
  finite handler window; an explicit push settlement control; an explicit pull
  settlement control; and the six refusal cases (Service push `.flowControl`,
  Service push `.all` with finite `maxAckPending`, direct Push `.all` and
  `.flowControl` with finite `maxAckPending`, and Service pull `.all` and
  `.flowControl`).  Each refusal invocation runs as a task while the driver
  waits bounded for either its result or the external transport event — a
  traced `SUB` on that case's exact refused delivery subject for the push
  cases, or an inbound `PUB` fetch request on the exact consumer-next subject
  for the pull cases; if the event appears first, the driver closes that case's
  client so the run returns and records the observed result.  A bounded expiry
  with neither is a setup failure.

  Then: each refusal returns its exact typed failure with zero `SUB` or zero
  fetch on that case's exact subject and zero handler invocations; the valid
  push `.all` phase delivers both published work items once each, carries
  exactly one complete `+ACK` on each delivery's exact raw reply in
  first-work-before-second-work trace order, raises the consumer's
  `ack_floor.stream_seq` to at least the higher decoded stream sequence, and
  ends `.ok .closed` after the caller's close; and the same-run explicit push
  and pull controls subscribe, deliver, decode their acknowledgement replies
  and settle exactly one complete `+ACK` on the delivery's exact raw reply,
  with the pull control's fetch request carrying the configured batch.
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

namespace JetStreamServiceAckPolicyAllContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service acknowledgement policy all: ungrouped push all settles cumulatively in delivery order and refuses unsafe configurations, with same-run explicit push and pull controls"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- A consumer's configured name, for diagnostics and routes. -/
private def consumerNameOf (config : ConsumerConfig) : String :=
  (config.name).getD ""

/-- The ungrouped push `.all` worker consumer's name. -/
private def allConsumerName : String := "jsb5-all-worker"

/-- The ungrouped push `.all` worker consumer's delivery subject. -/
private def allDeliverySubject : String := "service.deliver.jsb5.all"

/-- The work subject the push `.all` worker consumer filters. -/
private def allWorkSubject : String := "service.work.jsb5.all"

/-- The explicit push control consumer's name. -/
private def explicitConsumerName : String := "jsb5-explicit-control"

/-- The explicit push control consumer's delivery subject. -/
private def explicitDeliverySubject : String := "service.deliver.jsb5.explicit"

/-- The work subject the explicit push control consumer filters. -/
private def explicitWorkSubject : String := "service.work.jsb5.explicit"

/-- The explicit pull control consumer's name. -/
private def pullControlConsumerName : String := "jsb5-pull-control"

/-- The work subject the explicit pull control consumer filters. -/
private def pullControlWorkSubject : String := "service.work.jsb5.pull.control"

/-- The Service push `.flowControl` refusal case's exact delivery subject. -/
private def serviceFlowControlRefusalSubject : String :=
  "service.deliver.jsb5.refuse.service.flowControl"

/-- The Service push `.all` finite-bound refusal case's exact delivery subject. -/
private def serviceAllRefusalSubject : String :=
  "service.deliver.jsb5.refuse.service.all"

/-- The direct Push `.all` finite-bound refusal case's exact delivery subject. -/
private def pushAllRefusalSubject : String :=
  "service.deliver.jsb5.refuse.push.all"

/-- The direct Push `.flowControl` finite-bound refusal case's exact delivery
subject. -/
private def pushFlowControlRefusalSubject : String :=
  "service.deliver.jsb5.refuse.push.flowControl"

/-- The Service pull `.all` refusal case's consumer name. -/
private def pullAllRefusalConsumer : String := "jsb5-pull-refuse-all"

/-- The Service pull `.flowControl` refusal case's consumer name. -/
private def pullFlowControlRefusalConsumer : String := "jsb5-pull-refuse-flow"

/-- The exact consumer-next subject for a stream and consumer. -/
private def consumerNextSubject (consumer : String) : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{consumer}"

/-- The driver-created durable ungrouped push `.all` consumer.

Cumulative acknowledgement, all delivery, a 30-second acknowledgement wait, and
no finite pending bound are the configuration the cumulative push route
requires.  The queue group is none. -/
private def allConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some allConsumerName
    durable_name := some allConsumerName
    ack_policy := .all
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some allWorkSubject
    deliver_subject := some allDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped explicit push control consumer.

Explicit acknowledgement, all delivery, a 30-second acknowledgement wait, and
no finite pending bound are the configuration the explicit push settlement
route requires.  The queue group is none. -/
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

/-- The driver-created durable explicit pull control consumer.  It has no
delivery subject and no queue group. -/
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

/-- The delivery engine configuration of one ensured consumer, with the
acknowledgement wait taken from the consumer's nanosecond value. -/
private def deliveryFromConsumer (config : ConsumerConfig) : Delivery.Config where
  ackPolicy := config.ack_policy
  ackWait := ((config.ack_wait).getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- The valid push `.all` phase's delivery configuration. -/
private def allDelivery : Delivery.Config :=
  deliveryFromConsumer allConsumer

/-- The explicit push control's delivery configuration. -/
private def explicitDelivery : Delivery.Config :=
  deliveryFromConsumer explicitConsumer

/-- The explicit pull control's delivery configuration. -/
private def pullControlDelivery : Delivery.Config :=
  deliveryFromConsumer pullControlConsumer

/-- A refusal case's delivery configuration, reusing the ensured worker's
acknowledgement wait with the case's own acknowledgement policy and pending
bound. -/
private def refusalDelivery (policy : AckPolicy) (maxAckPending : Option Nat) :
    Delivery.Config :=
  { allDelivery with ackPolicy := policy, maxAckPending := maxAckPending }

/-- The pull control consumer-next subject derived from the ensured consumer. -/
private def pullControlFetchSubject : String :=
  consumerNextSubject (consumerNameOf pullControlConsumer)

/-- The pull `.all` refusal case's exact consumer-next subject derived from its
consumer name. -/
private def pullAllRefusalFetchSubject : String :=
  consumerNextSubject pullAllRefusalConsumer

/-- The pull `.flowControl` refusal case's exact consumer-next subject derived
from its consumer name. -/
private def pullFlowControlRefusalFetchSubject : String :=
  consumerNextSubject pullFlowControlRefusalConsumer

/-- The first work item the valid push `.all` phase publishes. -/
private def firstAllWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb5.all.first", body := "JSB5 all first body 4c7a" }

/-- The second work item the valid push `.all` phase publishes. -/
private def secondAllWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb5.all.second", body := "JSB5 all second body 9e12" }

/-- The one work item the explicit push control publishes. -/
private def explicitControlWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb5.explicit.control",
    body := "JSB5 explicit push control body 2d63" }

/-- The one work item the explicit pull control publishes. -/
private def pullControlWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb5.pull.control", body := "JSB5 pull control body 7a85" }

/-- The exact message a Service push `.flowControl` binding returns. -/
private def expectedServiceFlowControlMessage : String :=
  "flow_control acknowledgement is not supported by the service binding"

/-- The exact message a Service push `.all` binding with finite
`maxAckPending` returns. -/
private def expectedServiceAllFiniteMessage : String :=
  "a cumulative acknowledgement policy requires maxAckPending none"

/-- The exact message a direct Push `.all` or `.flowControl` run with finite
`maxAckPending` returns. -/
private def expectedPushCumulativeFiniteMessage : String :=
  "invalid Push config: a cumulative acknowledgement policy requires maxAckPending none"

/-- The exact message a Service pull binding with a non-explicit policy
returns. -/
private def expectedPullRefusalMessage : String :=
  "pull mode requires explicit acknowledgement"

/-- The acknowledgement command the transport publishes for `.ack`, derived
from the same protocol value the transport publishes. -/
private def acknowledgement : String :=
  Nats.Wire.render (Ack.AckKind.body .ack)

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

/-! ## The caller's invocation counters and release latch -/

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

/-- A one-way release latch held by one handler until the driver opens it. -/
private structure ReleaseLatch where
  /-- Whether the latch has been released, mutated under one mutex. -/
  released : Std.Mutex Bool

private def ReleaseLatch.new : IO ReleaseLatch := do
  return { released := ← Std.Mutex.new false }

/-- Release the latch so the waiting handler returns. -/
private def ReleaseLatch.release (latch : ReleaseLatch) : IO Unit :=
  latch.released.atomically do set true

/-- Wait until the latch is released, polling between short sleeps. -/
private partial def ReleaseLatch.waitReleased (latch : ReleaseLatch) : IO Unit := do
  let done ← latch.released.atomically do return (← get)
  if done then return ()
  sleepMillis 10
  latch.waitReleased

/-- A log of handler-side setup problems, mutated under one mutex. -/
private structure ProblemLog where
  /-- The problems recorded so far. -/
  state : Std.Mutex (List String)

private def ProblemLog.new : IO ProblemLog := do
  return { state := ← Std.Mutex.new ([] : List String) }

/-- Record one handler-side setup problem. -/
private def ProblemLog.record (log : ProblemLog) (message : String) : IO Unit :=
  log.state.atomically do
    let current ← get
    set (current ++ [message])

/-- The problems recorded so far. -/
private def ProblemLog.value (log : ProblemLog) : IO (List String) :=
  log.state.atomically do return (← get)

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
connection in the same direction, when that row is a payload line. -/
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
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB5 does)"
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
exchange route.  The broker is fresh for every run, so a create is sufficient. -/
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

/-- Ask the broker for one consumer's description. -/
private def consumerInfo? (client : Client) (name : String) :
    IO (Except String Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName name with
    | .ok request => pure request
    | .error message => return .error message
  match ← client.request request.subject
      (Api.Consumer.InfoRequest.body request).compress.toUTF8 5000 with
  | .error error => return .error s!"the {name} consumer info request failed: {error.message}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | none => return .error s!"the {name} consumer info answer is not UTF-8 text"
    | some text =>
      match Api.Consumer.InfoResult.ofJsonString? text with
      | .ok (.ok info) => return .ok info
      | .ok (.error apiError) =>
        return .error s!"the {name} consumer info request was refused: \
            {JetStreamService.describe apiError}"
      | .error message => return .error s!"could not decode the {name} consumer info: {message}"
  | .ok (.error reason) => return .error s!"no {name} consumer info answer: {repr reason}"

/-- Poll the named consumer's description until its acknowledged floor reaches
`minimum`, returning the last observed floor at or before the deadline. -/
private partial def awaitAckFloor (client : Client) (name : String) (minimum : Nat)
    (deadline : Nat) : IO Nat := do
  match ← consumerInfo? client name with
  | .error message => setupFailure s!"could not read the {name} consumer info: {message}"
  | .ok info =>
    if info.ack_floor.stream_seq >= minimum then return info.ack_floor.stream_seq
    if (← IO.monoMsNow) ≥ deadline then return info.ack_floor.stream_seq
    sleepMillis 25
    awaitAckFloor client name minimum deadline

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

/-- The valid push `.all` phase's relations: both published work items are
delivered once each with distinct nonzero decoded stream sequences, each exact
raw reply carries one complete `+ACK`, the first work item's `+ACK` precedes the
second's in trace order, and the consumer's acknowledged floor reaches at least
the higher decoded stream sequence. -/
private def orderedCumulativeProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumerName : String) (firstWork secondWork : JetStreamService.Work)
    (observedFloor : Nat) : List String :=
  match identifyDeliveries rows cid consumerName with
  | .error message => [s!"{label}: {message}"]
  | .ok deliveries =>
    let firstDeliveries := deliveries.filter fun delivery => delivery.work == firstWork
    let secondDeliveries := deliveries.filter fun delivery => delivery.work == secondWork
    let countProblems (which : String) (work : JetStreamService.Work)
        (found : List TracedDelivery) : List String :=
      match found with
      | [] =>
        [s!"{label}: the broker trace shows no outbound broker delivery of the {which} published \
            work {repr work} on connection {cid}"]
      | [_] => []
      | many =>
        [s!"{label}: the broker trace shows {many.length} outbound broker deliveries of the \
            {which} published work {repr work} on connection {cid}, expected exactly one"]
    let firstCount := countProblems "first" firstWork firstDeliveries
    let secondCount := countProblems "second" secondWork secondDeliveries
    let presentAckProblems :=
      (match firstDeliveries with
        | [delivery] => controlSettlementProblems label rows cid delivery
        | _ => []) ++
      (match secondDeliveries with
        | [delivery] => controlSettlementProblems label rows cid delivery
        | _ => [])
    match firstDeliveries, secondDeliveries with
    | [first], [second] =>
      let sequenceProblems :=
        if first.address.streamSeq == second.address.streamSeq then
          [s!"{label}: the first and second deliveries both decode to the stream sequence \
              {first.address.streamSeq}, expected distinct nonzero stream sequences"]
        else []
      let orderProblems :=
        match settlementEntries rows cid first.row.reply,
            settlementEntries rows cid second.row.reply with
        | [firstAck], [secondAck] =>
          if firstAck.ordinal < secondAck.ordinal then []
          else
            [s!"{label}: the second work item's {acknowledgement} on \
                {repr second.row.reply} (trace position {secondAck.ordinal}) does not follow \
                the first work item's {acknowledgement} on {repr first.row.reply} (trace \
                position {firstAck.ordinal})"]
        | _, _ => []
      let expectedMin := max first.address.streamSeq second.address.streamSeq
      let floorProblems :=
        if observedFloor >= expectedMin then []
        else
          [s!"{label}: the {consumerName} ack_floor.stream_seq is {observedFloor}, below the \
              higher decoded delivery stream sequence {expectedMin}"]
      firstCount ++ secondCount ++ presentAckProblems ++ sequenceProblems ++
        orderProblems ++ floorProblems
    | _, _ => firstCount ++ secondCount ++ presentAckProblems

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

/-- A clean push run must end `.ok .closed` after the caller closes. -/
private def closedEndProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error => [s!"{label}: the run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"{label}: observed .ok .deadline, expected .ok .closed"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"{label}: observed .ok (.closedWith {repr cause}), expected .ok .closed"]
  | .ok (.error failure) =>
    [s!"{label}: observed .error {repr failure}, expected .ok .closed"]

/-- A Service run must return exactly the typed `invalidConfiguration` failure
with the expected message. -/
private def serviceRefusalOutcomeProblems (label : String) (expectedMessage : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  let expected := s!".error (.invalidConfiguration {repr expectedMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.invalidConfiguration message) =>
      if message == expectedMessage then []
      else
        [s!"{label}: observed .error (.invalidConfiguration {repr message}), expected \
            {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok endValue => [s!"{label}: observed .ok {repr endValue}, expected {expected}"]

/-- A direct push run must return exactly the typed handler failure with the
expected message. -/
private def pushRefusalOutcomeProblems (label : String) (expectedMessage : String)
    (outcome : Except IO.Error (Except (Push.Failure ClientError) Unit)) :
    List String :=
  let expected := s!".error (.handler {repr expectedMessage})"
  match outcome with
  | .error error => [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok result =>
    match result with
    | .error (.handler message) =>
      if message == expectedMessage then []
      else [s!"{label}: observed .error (.handler {repr message}), expected {expected}"]
    | .error other => [s!"{label}: observed {repr other}, expected {expected}"]
    | .ok () => [s!"{label}: observed .ok (), expected {expected}"]

/-! ## Phase 1: valid ungrouped push `.all` cumulative ordered phase -/

/-- Run the valid push `.all` phase: bind the ensured `.all` consumer's delivery
subject with a two-handler window, hold the first handler until the second has
returned, release it, and check both deliveries settle in first-then-second
trace order with the acknowledged floor advanced past both stream sequences. -/
private def runAllPushPhase (port : UInt16) (admin : Client) : IO (List String) := do
  let label := "Service.run push .all cumulative ordered"
  let client ← startClient port "jsb5-all-service"
  let latch ← ReleaseLatch.new
  try
    let deliverySubject ← requiredDeliverySubject allConsumer "all-worker"
    let workSubject ← requiredFilterSubject allConsumer "all-worker"
    let firstInvocations ← InvocationCounter.new
    let secondInvocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let spec : Service.Spec :=
      { delivery := allDelivery
        deliverSubject := some deliverySubject
        deliverGroup := allConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps (some 2)
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record s!"the handler could not decode a delivery payload: {problem}"
            pure (.settle .ack)
          | .ok work =>
            if work.body == firstAllWork.body then do
              firstInvocations.record
              latch.waitReleased
              pure (.settle .ack)
            else if work.body == secondAllWork.body then do
              secondInvocations.record
              pure (.settle .ack)
            else do
              handlerProblems.record s!"the handler received an unexpected work payload \
                  {repr work}"
              pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      allConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject firstAllWork.reply firstAllWork.body
    publishWork admin workSubject secondAllWork.reply secondAllWork.body
    let firstStarted ← awaitHandlerCount firstInvocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    let secondReturned ← awaitHandlerCount secondInvocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !firstStarted || !secondReturned then
      latch.release
      setupFailure
        s!"{label}: the handlers did not reach the release gate within \
            {traceWaitDeadlineMs} ms (first started: {firstStarted}, second returned: \
            {secondReturned})"
    latch.release
    awaitDeliverySettled label cid (consumerNameOf allConsumer) firstAllWork
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    awaitDeliverySettled label cid (consumerNameOf allConsumer) secondAllWork
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    match ← client.close with
    | .error error =>
      setupFailure s!"{label}: closing the case's client was refused: {error.message}"
    | .ok () => pure ()
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let rows ← readTrace
    let seenFirst ← firstInvocations.value
    let seenSecond ← secondInvocations.value
    let observedFloor ←
      match identifyDeliveries rows cid (consumerNameOf allConsumer) with
      | .error _ => pure 0
      | .ok deliveries =>
        match deliveries.filter (fun delivery => delivery.work == firstAllWork),
              deliveries.filter (fun delivery => delivery.work == secondAllWork) with
        | [first], [second] =>
          let expectedMin := max first.address.streamSeq second.address.streamSeq
          awaitAckFloor admin (consumerNameOf allConsumer) expectedMin
            ((← IO.monoMsNow) + traceWaitDeadlineMs)
        | _, _ => pure 0
    return handlerCountProblems (label ++ " first work") 1 seenFirst ++
      handlerCountProblems (label ++ " second work") 1 seenSecond ++
      orderedCumulativeProblems label rows cid (consumerNameOf allConsumer)
        firstAllWork secondAllWork observedFloor ++
      closedEndProblems label outcome
  finally
    latch.release
    let _ ← client.close

/-! ## Phase 2: explicit push settlement control -/

/-- Run the explicit push positive control: the ensured explicit consumer's
delivery subject is subscribed without a queue group, the published control
work item is delivered with an acknowledgement reply decoding to `SERVICE` and
the control consumer, and exactly one complete `+ACK` lands on that delivery's
exact raw reply before the run ends `.ok .closed` after the caller's close. -/
private def runExplicitPushControl (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push explicit control"
  let client ← startClient port "jsb5-explicit-push-control"
  try
    let deliverySubject ← requiredDeliverySubject explicitConsumer "explicit-control"
    let workSubject ← requiredFilterSubject explicitConsumer "explicit-control"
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
      closedEndProblems label outcome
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
  let client ← startClient port "jsb5-pull-control"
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

/-- Run a Service push refusal case on its own fresh client. -/
private def runServicePushRefusal (port : UInt16) (label : String) (subject : String)
    (policy : AckPolicy) (maxAckPending : Option Nat) (expectedMessage : String)
    (inboxId : String) : IO (List String) := do
  let client ← startClient port inboxId
  try
    let invocations ← InvocationCounter.new
    let spec : Service.Spec :=
      { delivery := refusalDelivery policy maxAckPending
        deliverSubject := some subject
        deliverGroup := none }
    let refusedSubject ←
      match spec.deliverSubject with
      | some refusedSubject => pure refusedSubject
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
            s!"{label}: closing the case's client after its traced SUB was refused: \
                {error.message}"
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
    return serviceRefusalOutcomeProblems label expectedMessage outcome ++
      subjectAbsenceProblems label refusedSubject rows ++
      handlerCountProblems label 0 seen
  finally
    let _ ← client.close

/-- Run a direct `Push.run` refusal case on its own fresh client. -/
private def runPushRefusal (port : UInt16) (label : String) (subject : String)
    (policy : AckPolicy) (inboxId : String) : IO (List String) := do
  let client ← startClient port inboxId
  try
    let invocations ← InvocationCounter.new
    let config : Push.Config :=
      { delivery := refusalDelivery policy (some 1)
        subject := subject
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
            s!"{label}: closing the case's client after its traced SUB was refused: \
                {error.message}"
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
    return pushRefusalOutcomeProblems label expectedPushCumulativeFiniteMessage outcome ++
      subjectAbsenceProblems label config.subject rows ++
      handlerCountProblems label 0 seen
  finally
    let _ ← client.close

/-- Run a Service pull refusal case on its own fresh client, waiting bounded for
either the typed result or an inbound fetch request on that case's exact
consumer-next subject. -/
private def runPullRefusal (port : UInt16) (label : String) (consumer : String)
    (policy : AckPolicy) (inboxId : String) : IO (List String) := do
  let client ← startClient port inboxId
  try
    let invocations ← InvocationCounter.new
    let fetchSubject := consumerNextSubject consumer
    let now ← IO.monoMsNow
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := refusalDelivery policy none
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
            s!"{label}: closing the case's client after its traced fetch was refused: \
                {error.message}"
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
    return serviceRefusalOutcomeProblems label expectedPullRefusalMessage outcome ++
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
    let admin ← startClient port "jsb5-admin"
    try
      ensureStream admin
      createConsumer admin allConsumer
      createConsumer admin explicitConsumer
      createConsumer admin pullControlConsumer
      let mut problems : List String := []
      problems := problems ++ (← runAllPushPhase port admin)
      problems := problems ++ (← runExplicitPushControl port admin)
      problems := problems ++ (← runPullControl port admin)
      problems := problems ++ (← runServicePushRefusal port
        "Service.run push .flowControl"
        serviceFlowControlRefusalSubject .flowControl none
        expectedServiceFlowControlMessage "jsb5-refuse-service-flowControl")
      problems := problems ++ (← runServicePushRefusal port
        "Service.run push .all finite maxAckPending"
        serviceAllRefusalSubject .all (some 1)
        expectedServiceAllFiniteMessage "jsb5-refuse-service-all")
      problems := problems ++ (← runPushRefusal port
        "Push.run push .all finite maxAckPending"
        pushAllRefusalSubject .all "jsb5-refuse-push-all")
      problems := problems ++ (← runPushRefusal port
        "Push.run push .flowControl finite maxAckPending"
        pushFlowControlRefusalSubject .flowControl "jsb5-refuse-push-flowControl")
      problems := problems ++ (← runPullRefusal port
        "Service.run pull .all"
        pullAllRefusalConsumer .all "jsb5-refuse-pull-all")
      problems := problems ++ (← runPullRefusal port
        "Service.run pull .flowControl"
        pullFlowControlRefusalConsumer .flowControl "jsb5-refuse-pull-flowControl")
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

end JetStreamServiceAckPolicyAllContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceAckPolicyAllContract.runScenario args)
