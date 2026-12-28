/-
  JSB6: a library caller runs working-settlement phases through
  `Nats.JetStream.Service` against one fresh broker, observing the typed
  results, the exposed `+WPI` settlement on the delivery's exact raw reply,
  redelivery to a terminal `+ACK`, cumulative withholding and bounded ordering,
  the explicit answer control, and the push `.none` working refusals, both
  through the broker's protocol trace and through handler invocation counts.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` against the harness's real
  `nats-server` v2.15.3.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result, the real service client
  connections as the broker's `-DV` protocol trace records them, and the
  broker's `$JS.API.CONSUMER.MSG.NEXT` fetch request for the pull phase.  No
  private field, runtime coordinator state, fake ops, fake broker, or scripted
  clock is inspected.  The refusal assertion uses the public derived `Repr`
  instance of `Service.Failure` rather than inspecting a private field.

  Given: a fresh broker with a temporary store; the `SERVICE` stream; and six
  durable consumers the driver creates through the public
  `Api.Consumer.CreateRequest` exchange route: an explicit push working
  consumer with a one-second acknowledgement wait, an explicit ordered consumer,
  an ungrouped push `.all` working consumer, an explicit pull working consumer,
  an ungrouped push `.none` worker, and an explicit push control consumer.

  When: the driver runs its phases sequentially on fresh clients: push explicit
  `.working` redelivery; bounded-window ordering of `.working` before a later
  `.ack`; push `.all` working withholding; pull explicit `.working` redelivery;
  the explicit answer control; push `.none` `.settle .working` refusal; and push
  `.none` `.answer ... .working` refusal.  The refusal phases publish one work
  item each after the service subscribes, and close the case client when a
  continuing run does not return on its own.  All waits are bounded setup
  controls; no assertion compares elapsed time.

  Then: each exposed working outcome publishes exactly one complete `+WPI` on
  the delivery's exact raw reply, its redelivery decodes to the same stream
  sequence and publishes one complete `+ACK`, the bounded-window phase orders
  the first work's `+WPI` trace position before the second work's `+ACK`, the
  push `.all` phase withholds the second work's `+ACK` until after the first
  work's redelivery `+ACK`, the pull phase's fetch asks for batch `1` and its
  working delivery redelivers to `+ACK`, the explicit answer control publishes
  its result before the delivery's `+ACK`, and each push `.none` working case
  returns a failure whose derived `Repr` is the unsupported working outcome
  rather than an invalid-configuration, push, or pull failure, with one
  handler invocation, no result publication, and no settlement publication on
  the case connection.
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

namespace JetStreamServiceWorkingContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service working: working settlements publish nonterminal +WPI on the exact raw reply and redeliver to +ACK under explicit, all and pull explicit with ordered withholding, while push none refuses a working outcome typed with no result or settlement publication"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- A consumer's configured name, for diagnostics and routes. -/
private def consumerNameOf (config : ConsumerConfig) : String :=
  (config.name).getD ""

/-- The explicit push working consumer's name. -/
private def explicitWorkingConsumerName : String := "jsb6-explicit-working"

/-- The explicit push working consumer's delivery subject. -/
private def explicitWorkingDeliverySubject : String :=
  "service.deliver.jsb6.explicit"

/-- The work subject the explicit push working consumer filters. -/
private def explicitWorkingWorkSubject : String := "service.work.jsb6.explicit"

/-- The explicit ordered consumer's name. -/
private def orderedConsumerName : String := "jsb6-ordered"

/-- The explicit ordered consumer's delivery subject. -/
private def orderedDeliverySubject : String := "service.deliver.jsb6.ordered"

/-- The work subject the ordered consumer filters. -/
private def orderedWorkSubject : String := "service.work.jsb6.ordered"

/-- The ungrouped push `.all` working consumer's name. -/
private def allWorkingConsumerName : String := "jsb6-all-working"

/-- The ungrouped push `.all` working consumer's delivery subject. -/
private def allWorkingDeliverySubject : String := "service.deliver.jsb6.all"

/-- The work subject the push `.all` working consumer filters. -/
private def allWorkingWorkSubject : String := "service.work.jsb6.all"

/-- The explicit pull working consumer's name. -/
private def pullWorkingConsumerName : String := "jsb6-pull-working"

/-- The work subject the pull working consumer filters. -/
private def pullWorkingWorkSubject : String := "service.work.jsb6.pull"

/-- The ungrouped push `.none` worker consumer's name. -/
private def noneWorkerConsumerName : String := "jsb6-none-worker"

/-- The ungrouped push `.none` worker consumer's delivery subject. -/
private def noneWorkerDeliverySubject : String := "service.deliver.jsb6.none"

/-- The work subject the push `.none` worker consumer filters. -/
private def noneWorkerWorkSubject : String := "service.work.jsb6.none"

/-- The explicit push control consumer's name. -/
private def controlConsumerName : String := "jsb6-explicit-control"

/-- The explicit push control consumer's delivery subject. -/
private def controlDeliverySubject : String := "service.deliver.jsb6.control"

/-- The work subject the explicit push control consumer filters. -/
private def controlWorkSubject : String := "service.work.jsb6.control"

/-- The result inbox the explicit answer control publishes on. -/
private def controlResultInbox : String := "_INBOX.jsb6.control.result"

/-- The result inbox the push `.none` answer refusal handler names. -/
private def noneResultInbox : String := "_INBOX.jsb6.none.result"

/-- The exact message a refused push `.none` working outcome reports through the
derived `Repr` instance. -/
private def expectedUnsupportedWorkingRepr : String :=
  "Nats.JetStream.Service.Failure.unsupportedOutcome (Nats.JetStream.Service.Outcome.working)"

/-- The driver-created durable ungrouped push explicit working consumer.

It uses a one-second acknowledgement wait so a `.working` outcome leaves the
delivery pending and the server redelivers it within the bounded setup wait.
The queue group is none and no finite pending bound is set. -/
private def explicitWorkingConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some explicitWorkingConsumerName
    durable_name := some explicitWorkingConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 1_000_000_000
    max_deliver := none
    filter_subject := some explicitWorkingWorkSubject
    deliver_subject := some explicitWorkingDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped push explicit ordered consumer.  Its
acknowledgement wait is thirty seconds, so the bounded-window phase settles by
handler outcomes rather than by redelivery. -/
private def orderedConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some orderedConsumerName
    durable_name := some orderedConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some orderedWorkSubject
    deliver_subject := some orderedDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped push `.all` working consumer.  Its
one-second acknowledgement wait makes the working delivery redeliver so the
redelivery's terminal acknowledgement can release the cumulative frontier. -/
private def allWorkingConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some allWorkingConsumerName
    durable_name := some allWorkingConsumerName
    ack_policy := .all
    deliver_policy := .all
    ack_wait := some 1_000_000_000
    max_deliver := none
    filter_subject := some allWorkingWorkSubject
    deliver_subject := some allWorkingDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable explicit pull working consumer.  It has no
delivery subject and no queue group, and its one-second acknowledgement wait
redelivers the pending working delivery. -/
private def pullWorkingConsumer : ConsumerConfig :=
  { JetStreamService.pullConsumer with
    name := some pullWorkingConsumerName
    durable_name := some pullWorkingConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 1_000_000_000
    max_deliver := none
    filter_subject := some pullWorkingWorkSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped push `.none` worker consumer.  Its
`max_ack_pending` is omitted because the server rejects a push consumer whose
`ack_policy` is `none` and whose `max_ack_pending` is positive. -/
private def noneWorkerConsumer : ConsumerConfig :=
  { JetStreamService.pushConsumer with
    name := some noneWorkerConsumerName
    durable_name := some noneWorkerConsumerName
    ack_policy := .none
    deliver_policy := .all
    ack_wait := some 30_000_000_000
    max_deliver := none
    filter_subject := some noneWorkerWorkSubject
    deliver_subject := some noneWorkerDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The driver-created durable ungrouped explicit push control consumer. -/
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
    deliver_group := none
    max_ack_pending := none }

/-- The delivery engine configuration of one ensured consumer, with the
acknowledgement wait taken from the consumer's nanosecond value. -/
private def deliveryFromConsumer (config : ConsumerConfig) : Delivery.Config where
  ackPolicy := config.ack_policy
  ackWait := ((config.ack_wait).getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- The explicit push working phase's delivery configuration. -/
private def explicitWorkingDelivery : Delivery.Config :=
  deliveryFromConsumer explicitWorkingConsumer

/-- The ordered phase's delivery configuration. -/
private def orderedDelivery : Delivery.Config :=
  deliveryFromConsumer orderedConsumer

/-- The push `.all` working phase's delivery configuration. -/
private def allWorkingDelivery : Delivery.Config :=
  deliveryFromConsumer allWorkingConsumer

/-- The pull working phase's delivery configuration. -/
private def pullWorkingDelivery : Delivery.Config :=
  deliveryFromConsumer pullWorkingConsumer

/-- The push `.none` refusal binding's delivery configuration. -/
private def noneDelivery : Delivery.Config :=
  deliveryFromConsumer noneWorkerConsumer

/-- The explicit answer control's delivery configuration. -/
private def controlDelivery : Delivery.Config :=
  deliveryFromConsumer controlConsumer

/-- The pull working consumer's exact consumer-next fetch subject. -/
private def pullWorkingFetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{(consumerNameOf pullWorkingConsumer)}"

/-- The one work item the explicit push working phase publishes. -/
private def explicitWorkingWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.explicit.work", body := "JSB6 explicit working body 0a11" }

/-- The first work item the ordered phase publishes. -/
private def orderedFirstWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.ordered.first", body := "JSB6 ordered first body 1b22" }

/-- The second work item the ordered phase publishes. -/
private def orderedSecondWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.ordered.second", body := "JSB6 ordered second body 2c33" }

/-- The first work item the push `.all` working phase publishes. -/
private def allFirstWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.all.first", body := "JSB6 all first body 3d44" }

/-- The second work item the push `.all` working phase publishes. -/
private def allSecondWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.all.second", body := "JSB6 all second body 4e55" }

/-- The one work item the pull working phase publishes. -/
private def pullWorkingWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.pull.work", body := "JSB6 pull working body 5f66" }

/-- The one work item the explicit answer control publishes. -/
private def controlWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.control", body := "JSB6 explicit control body 6a77" }

/-- The one work item the push `.none` `.settle .working` refusal phase
publishes. -/
private def noneSettleWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.none.settle", body := "JSB6 none settle body 7b88" }

/-- The one work item the push `.none` `.answer ... .working` refusal phase
publishes. -/
private def noneAnswerWork : JetStreamService.Work :=
  { reply := "_INBOX.jsb6.none.answer", body := "JSB6 none answer body 8c99" }

/-- The result body the explicit answer control composes from the delivered
work. -/
private def controlResult (work : JetStreamService.Work) : String :=
  s!"jsb6-control:{work.body}"

/-- The acknowledgement command the transport publishes for `.ack`, derived
from the same protocol value the transport publishes. -/
private def acknowledgement : String :=
  Nats.Wire.render (Ack.AckKind.body .ack)

/-- The working acknowledgement command the transport publishes for `.working`,
derived from the same protocol value the transport publishes. -/
private def workingAcknowledgement : String :=
  Nats.Wire.render (Ack.AckKind.body .inProgress)

/-- The settlement bodies the runtime can publish, derived from the same
protocol values the transport publishes.  A `.none` connection must carry none
of them. -/
private def settlementBodies : List String :=
  [Ack.AckKind.ack, Ack.AckKind.nak, Ack.AckKind.inProgress, Ack.AckKind.term].map
    fun kind => Nats.Wire.render (Ack.AckKind.body kind)

/-- How long the driver waits for a setup subscription, fetch or delivery. -/
private def setupDeadlineMs : Nat := 10000

/-- How long the driver waits for a delivery, redelivery, settlement or handler
invocation. -/
private def traceWaitDeadlineMs : Nat := 20000

/-- How long the driver waits for a refusal run to return or show transport
activity. -/
private def refusalDeadlineMs : Nat := 10000

/-- How long the driver waits for a run task to finish after closing its
client. -/
private def drainDeadlineMs : Nat := 10000

/-- How long the driver lets a handler-invoked refusal run stop on its own
before closing the case client to record a continuing run's result. -/
private def candidateWaitMs : Nat := 2000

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

/-- Close a case client, reporting a refused close as a setup failure. -/
private def closeClient (label : String) (client : Client) : IO Unit := do
  match ← client.close with
  | .ok () => pure ()
  | .error error =>
    setupFailure s!"{label}: closing the case's client was refused: {error.message}"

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

/-- Record one handler invocation and return the new count. -/
private def InvocationCounter.recordReturning (counter : InvocationCounter) : IO Nat :=
  counter.state.atomically do
    let current ← get
    let next := current + 1
    set next
    return next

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

/-- The complete body an inbound entry records, when its declared size agrees
with the traced payload. -/
private def completePayload? (entry : InboundEntry) : Option String :=
  match entry.body with
  | none => none
  | some traced =>
    match bodyOf entry.publication.headerSize entry.publication.totalSize traced with
    | .ok body => some body
    | .error _ => none

/-- Every inbound publication on one connection whose complete body equals the
given body on the given subject. -/
private def inboundBodyEntries (rows : List TraceRow) (cid : Nat) (subject : String)
    (body : String) : List InboundEntry :=
  (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject &&
      completePayload? entry == some body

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
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB6 does)"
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

/-- The traced deliveries of one published work item to one consumer on one
connection, in trace order.  A delivery that cannot be decoded yields no
entry here; the assertion helpers report the decode error. -/
private def deliveriesOf (rows : List TraceRow) (cid : Nat) (consumerName : String)
    (work : JetStreamService.Work) : List TracedDelivery :=
  match identifyDeliveries rows cid consumerName with
  | .error _ => []
  | .ok deliveries => deliveries.filter fun delivery => delivery.work == work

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

/-- Wait, within a bounded deadline, for the trace to satisfy a condition.  A
bounded expiry is a setup failure because the expected delivery, redelivery,
settlement or publication is required before its assertions can be read. -/
private partial def awaitTraceWhen (label : String) (deadline : Nat)
    (detail : List TraceRow → String) (condition : List TraceRow → Bool) : IO Unit := do
  let rows ← readTrace
  if condition rows then return ()
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure s!"{label}: the expected broker trace event did not appear within \
        {traceWaitDeadlineMs} ms ({detail rows})"
  sleepMillis 25
  awaitTraceWhen label deadline detail condition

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

/-- The number of traced ungrouped subscriptions on a subject already in the
trace.  A refusal phase records this before it starts its run so its own
subscription is distinguished from any earlier phase's subscription on the same
consumer delivery subject. -/
private def subscriptionCount (subject : String) : IO Nat := do
  let rows ← readTrace
  pure ((subRows rows).filter (fun row => row.subject == subject && row.queue == none)).length

/-- Wait, within a bounded deadline, for either the run returning (represented
by the task finishing) or a new traced ungrouped `SUB` on the exact delivery
subject beyond the recorded baseline.  Returns the subscription's connection
when the `SUB` appeared first, and `none` when the run finished first.  A
bounded expiry with neither is a setup failure, never an assertion. -/
private partial def awaitOutcomeOrSubCid {α : Type} (label : String)
    (task : Task (Except IO.Error α)) (subject : String) (baseline : Nat)
    (deadline : Nat) : IO (Option Nat) := do
  if ← IO.hasFinished task then return none
  let rows ← readTrace
  let matching := (subRows rows).filter fun row =>
    row.subject == subject && row.queue == none
  match (matching.drop baseline).head? with
  | some row => pure (some row.cid)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: neither a run result nor a traced ungrouped SUB on {repr subject} \
            appeared within {refusalDeadlineMs} ms"
    sleepMillis 20
    awaitOutcomeOrSubCid label task subject baseline deadline

/-- Wait, within a bounded deadline, for either the run finishing or the handler
having run at least once.  Returns the finished outcome when the task completed
first, and `none` once the handler has run while the task is still running. -/
private partial def awaitHandlerOrFinish {α : Type} (label : String)
    (counter : InvocationCounter) (task : Task (Except IO.Error α))
    (deadline : Nat) : IO (Option (Except IO.Error α)) := do
  if ← IO.hasFinished task then return some (← IO.wait task)
  if (← counter.value) >= 1 then return none
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure
      s!"{label}: neither the handler invocation nor the run result appeared within \
          {traceWaitDeadlineMs} ms"
  sleepMillis 10
  awaitHandlerOrFinish label counter task deadline

/-- Wait, within a bounded deadline, for a task to finish, returning whether it
did before the deadline. -/
private partial def awaitTaskFinish {α : Type} (task : Task (Except IO.Error α))
    (deadline : Nat) : IO Bool := do
  if ← IO.hasFinished task then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitTaskFinish task deadline

/-- Wait, within a bounded deadline, for either the run task finishing or a
result publication on the inbox on the case connection.  Returns `true` when
the task finished, `false` when the publication appeared first, and reports a
setup failure when neither appeared. -/
private partial def awaitFinishOrResultPublication {α : Type} (label : String)
    (task : Task (Except IO.Error α)) (cid : Nat) (subject : String)
    (deadline : Nat) : IO Bool := do
  if ← IO.hasFinished task then return true
  let rows ← readTrace
  if (inboundEntries rows).any (fun entry =>
      entry.cid == cid && entry.publication.subject == subject) then
    return false
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure
      s!"{label}: neither the run result nor an inbound result publication on \
          {repr subject} appeared within {traceWaitDeadlineMs} ms"
  sleepMillis 20
  awaitFinishOrResultPublication label task cid subject deadline

/-- A trace-presence predicate: at least `expected` deliveries of the work
appeared on the connection. -/
private def deliveriesAtLeast (rows : List TraceRow) (cid : Nat)
    (consumerName : String) (work : JetStreamService.Work) (expected : Nat) : Bool :=
  (deliveriesOf rows cid consumerName work).length >= expected

/-- A trace-presence predicate: the delivery at `index` of the work has an
inbound publication with the complete given body on its exact raw reply. -/
private def deliveryHasBody (rows : List TraceRow) (cid : Nat)
    (consumerName : String) (work : JetStreamService.Work) (index : Nat)
    (body : String) : Bool :=
  match (deliveriesOf rows cid consumerName work)[index]? with
  | some delivery => !(inboundBodyEntries rows cid delivery.row.reply body).isEmpty
  | none => false

/-! ## Trace relation problems -/

/-- A body on one subject on one connection must appear exactly once and be a
complete body with the declared size. -/
private def exactBodyProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (subject : String) (body : String) : List String :=
  match inboundBodyEntries rows cid subject body with
  | [] =>
    [s!"{label}: the broker trace shows no inbound PUB on {repr subject} on connection \
        {cid} with complete body {body}"]
  | [entry] =>
    if entry.publication.headerSize.isSome then
      [s!"{label}: the inbound publication on {repr subject} carries a header block, not the \
          complete {body} body"]
    else if entry.publication.totalSize != body.toUTF8.size then
      [s!"{label}: the inbound publication on {repr subject} declares \
          {entry.publication.totalSize} bytes, not the complete \
          {body.toUTF8.size}-byte {body} body"]
    else []
  | entries =>
    [s!"{label}: the broker trace shows {entries.length} inbound PUBs on {repr subject} on \
        connection {cid} with body {body}, expected exactly one"]

/-- A body on one subject on one connection must appear zero times. -/
private def zeroBodyProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (subject : String) (body : String) : List String :=
  (inboundBodyEntries rows cid subject body).map fun entry =>
    s!"{label}: the broker trace shows an inbound PUB on {repr subject} for {repr body} \
        on connection {cid} (trace position {entry.ordinal}), expected none"

/-- A `.none` connection must show zero inbound settlement publications: a
complete body equal to any settlement body on that connection. -/
private def connectionSettlementAbsenceProblems (label : String) (rows : List TraceRow)
    (cid : Nat) : List String :=
  let entries := (inboundEntries rows).filter fun entry =>
    entry.cid == cid &&
      (match completePayload? entry with
        | some body => settlementBodies.contains body
        | none => false)
  entries.map fun entry =>
    s!"{label}: the broker trace shows an inbound settlement publication on \
        {repr entry.publication.subject} on connection {cid} (trace position \
        {entry.ordinal}), expected none"

/-- A result inbox must have zero inbound publications on that connection. -/
private def inboxAbsenceProblems (label : String) (rows : List TraceRow)
    (cid : Nat) (subject : String) : List String :=
  let matching := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  matching.map fun entry =>
    s!"{label}: the broker trace shows an inbound PUB on result inbox {repr subject} on \
        connection {cid} (trace position {entry.ordinal}), expected none"

/-- A result inbox on that connection must carry exactly one inbound publication
whose complete body equals the expected result bytes. -/
private def resultPublicationProblems (label : String) (rows : List TraceRow)
    (cid : Nat) (subject : String) (expectedBody : String) : List String :=
  let matching := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  match matching with
  | [] =>
    [s!"{label}: the broker trace shows no inbound PUB on result inbox {repr subject} on \
        connection {cid}, expected one with body {repr expectedBody}"]
  | [entry] =>
    let bodyProblems :=
      match completePayload? entry with
      | some body =>
        if body == expectedBody then []
        else
          [s!"{label}: the inbound PUB on {repr subject} carries body {repr body}, expected \
              {repr expectedBody}"]
      | none =>
        [s!"{label}: the inbound PUB on {repr subject} has no complete traced body"]
    bodyProblems ++
      if entry.publication.headerSize.isSome then
        [s!"{label}: the inbound result PUB on {repr subject} carries a header block, not the \
            complete result body"]
      else []
  | entries =>
    [s!"{label}: the broker trace shows {entries.length} inbound PUBs on result inbox \
        {repr subject} on connection {cid}, expected exactly one"]

/-- The count of outbound broker deliveries of one published work item must
equal the expected count. -/
private def deliveryCountProblems (label : String) (which : String)
    (work : JetStreamService.Work) (cid : Nat) (expected : Nat)
    (found : List TracedDelivery) : List String :=
  if found.length == expected then []
  else
    [s!"{label}: the broker trace shows {found.length} outbound broker deliveries of the \
        {which} published work {repr work} on connection {cid}, expected {expected}"]

/-- A case's handler invocation count must equal its expected count. -/
private def handlerCountProblems (label : String) (expected : Nat)
    (invocations : Nat) : List String :=
  if invocations == expected then []
  else
    [s!"{label}: the handler ran {invocations} times, expected {expected} invocation(s)"]

/-- Check a pull fetch request's body decodes with the configured batch. -/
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

/-- A clean run must end `.ok .closed` after the caller closes. -/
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

set_option match.ignoreUnusedAlts true

/-- The base constructors of `Service.Failure`, matched through a wildcard arm
so a failure constructor outside those three is distinct from them.  The wildcard
is the arm that keeps this predicate source-compatible with a failure type that
does not yet declare the unsupported-outcome constructor. -/
private def isBaseFailure (failure : Service.Failure ClientError) : Bool :=
  match failure with
  | .invalidConfiguration _ => true
  | .push _ => true
  | .pull _ => true
  | _ => false

/-- A refused push `.none` working outcome must return a failure that is not
any of the base constructors and whose derived `Repr` equals the unsupported
working outcome. -/
private def unsupportedWorkingOutcomeProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  let expected :=
    s!".error failure where failure is not invalidConfiguration/push/pull and repr \
        failure is {repr expectedUnsupportedWorkingRepr}"
  match outcome with
  | .error error =>
    [s!"{label}: the run task raised {error}, expected {expected}"]
  | .ok (.ok endValue) =>
    [s!"{label}: observed .ok {repr endValue}, expected {expected}"]
  | .ok (.error failure) =>
    let rendered := toString (repr failure)
    let constructorProblems :=
      if isBaseFailure failure then
        [s!"{label}: observed a base failure constructor (invalidConfiguration, push or \
            pull) with repr {repr rendered}, expected {expected}"]
      else []
    let reprProblems :=
      if rendered == expectedUnsupportedWorkingRepr then []
      else
        [s!"{label}: observed failure repr {repr rendered}, expected \
            {repr expectedUnsupportedWorkingRepr}"]
    constructorProblems ++ reprProblems

/-! ## Phase assertions -/

/-- Push explicit working redelivery: exactly two deliveries of the work, first
raw reply decoding to the consumer and stream sequence S carrying one complete
`+WPI` and zero `+ACK`, redelivery raw reply decoding to the same S with a
later delivery count carrying one complete `+ACK`, and the `+WPI` trace
position before the `+ACK` one. -/
private def explicitWorkingProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumer : String) (work : JetStreamService.Work) : List String :=
  match identifyDeliveries rows cid consumer with
  | .error message => [s!"{label}: {message}"]
  | .ok deliveries =>
    let found := deliveries.filter fun delivery => delivery.work == work
    let count := deliveryCountProblems label "working" work cid 2 found
    match found with
    | [first, redelivery] =>
      let sequenceProblems :=
        if first.address.streamSeq != redelivery.address.streamSeq then
          [s!"{label}: the redelivery's raw reply decodes to stream sequence \
              {redelivery.address.streamSeq}, not the first delivery's \
              {first.address.streamSeq}"]
        else if redelivery.address.delivery <= first.address.delivery then
          [s!"{label}: the redelivery's delivery count {redelivery.address.delivery} is not \
              later than the first delivery's {first.address.delivery}"]
        else []
      let firstProblems :=
        exactBodyProblems (label ++ " first delivery") rows cid first.row.reply
            workingAcknowledgement ++
          zeroBodyProblems (label ++ " first delivery") rows cid first.row.reply
            acknowledgement
      let redeliveryProblems :=
        exactBodyProblems (label ++ " redelivery") rows cid redelivery.row.reply
            acknowledgement ++
          zeroBodyProblems (label ++ " redelivery") rows cid redelivery.row.reply
            workingAcknowledgement
      let orderProblems :=
        match inboundBodyEntries rows cid first.row.reply workingAcknowledgement,
            inboundBodyEntries rows cid redelivery.row.reply acknowledgement with
        | [wpi], [ack] =>
          if wpi.ordinal < ack.ordinal then []
          else
            [s!"{label}: the first delivery's {workingAcknowledgement} at trace position \
                {wpi.ordinal} does not precede the redelivery's {acknowledgement} at trace \
                position {ack.ordinal}"]
        | _, _ => []
      count ++ sequenceProblems ++ firstProblems ++ redeliveryProblems ++ orderProblems
    | _ => count

/-- Bounded-window ordering: one delivery of each work with distinct nonzero
stream sequences, one complete `+WPI` on the first work's exact raw reply, one
complete `+ACK` on the second work's exact raw reply, and the first work's
`+WPI` trace position before the second work's `+ACK`. -/
private def boundedWorkingOrderProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumer : String) (firstWork secondWork : JetStreamService.Work) : List String :=
  match identifyDeliveries rows cid consumer with
  | .error message => [s!"{label}: {message}"]
  | .ok deliveries =>
    let firstFound := deliveries.filter fun delivery => delivery.work == firstWork
    let secondFound := deliveries.filter fun delivery => delivery.work == secondWork
    let counts :=
      deliveryCountProblems label "first" firstWork cid 1 firstFound ++
      deliveryCountProblems label "second" secondWork cid 1 secondFound
    match firstFound, secondFound with
    | [first], [second] =>
      let sequenceProblems :=
        if first.address.streamSeq == second.address.streamSeq then
          [s!"{label}: the first and second deliveries both decode to stream sequence \
              {first.address.streamSeq}, expected distinct nonzero stream sequences"]
        else []
      let firstProblems :=
        exactBodyProblems (label ++ " first work") rows cid first.row.reply
            workingAcknowledgement ++
          zeroBodyProblems (label ++ " first work") rows cid first.row.reply acknowledgement
      let secondProblems :=
        exactBodyProblems (label ++ " second work") rows cid second.row.reply
            acknowledgement ++
          zeroBodyProblems (label ++ " second work") rows cid second.row.reply
            workingAcknowledgement
      let orderProblems :=
        match inboundBodyEntries rows cid first.row.reply workingAcknowledgement,
            inboundBodyEntries rows cid second.row.reply acknowledgement with
        | [wpi], [ack] =>
          if wpi.ordinal < ack.ordinal then []
          else
            [s!"{label}: the first work's {workingAcknowledgement} at trace position \
                {wpi.ordinal} does not precede the second work's {acknowledgement} at \
                trace position {ack.ordinal}"]
        | _, _ => []
      counts ++ sequenceProblems ++ firstProblems ++ secondProblems ++ orderProblems
    | _, _ => counts

/-- Push `.all` working withholding: two deliveries of the first work (first
carrying one complete `+WPI` and zero `+ACK`, redelivery with the same stream
sequence and a later delivery count carrying one complete `+ACK`), one delivery
of the second work carrying one complete `+ACK`, and the second work's `+ACK`
trace position after the redelivery's `+ACK`. -/
private def allWorkingProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumer : String) (firstWork secondWork : JetStreamService.Work) : List String :=
  match identifyDeliveries rows cid consumer with
  | .error message => [s!"{label}: {message}"]
  | .ok deliveries =>
    let firstFound := deliveries.filter fun delivery => delivery.work == firstWork
    let secondFound := deliveries.filter fun delivery => delivery.work == secondWork
    let secondPresence :=
      match secondFound with
      | [] =>
        [s!"{label}: the broker trace shows no outbound broker delivery of the \
            second published work {repr secondWork} on connection {cid}, expected at \
            least one"]
      | _ => []
    let counts :=
      deliveryCountProblems label "first" firstWork cid 2 firstFound ++ secondPresence
    match firstFound, secondFound with
    | [first, redelivery], second :: _ =>
      let sequenceProblems :=
        if first.address.streamSeq != redelivery.address.streamSeq then
          [s!"{label}: the redelivery's raw reply decodes to stream sequence \
              {redelivery.address.streamSeq}, not the first delivery's \
              {first.address.streamSeq}"]
        else if redelivery.address.delivery <= first.address.delivery then
          [s!"{label}: the redelivery's delivery count {redelivery.address.delivery} is not \
              later than the first delivery's {first.address.delivery}"]
        else []
      let firstProblems :=
        exactBodyProblems (label ++ " first delivery") rows cid first.row.reply
            workingAcknowledgement ++
          zeroBodyProblems (label ++ " first delivery") rows cid first.row.reply
            acknowledgement
      let redeliveryProblems :=
        exactBodyProblems (label ++ " first redelivery") rows cid redelivery.row.reply
            acknowledgement ++
          zeroBodyProblems (label ++ " first redelivery") rows cid redelivery.row.reply
            workingAcknowledgement
      let secondProblems :=
        exactBodyProblems (label ++ " second work") rows cid second.row.reply
            acknowledgement ++
          zeroBodyProblems (label ++ " second work") rows cid second.row.reply
            workingAcknowledgement
      let orderProblems :=
        match inboundBodyEntries rows cid redelivery.row.reply acknowledgement,
            inboundBodyEntries rows cid second.row.reply acknowledgement with
        | [redeliveryAck], [secondAck] =>
          if redeliveryAck.ordinal < secondAck.ordinal then []
          else
            [s!"{label}: the second work's {acknowledgement} at trace position \
                {secondAck.ordinal} does not follow the first work's redelivery \
                {acknowledgement} at trace position {redeliveryAck.ordinal}"]
        | _, _ => []
      counts ++ sequenceProblems ++ firstProblems ++ redeliveryProblems ++ secondProblems ++
        orderProblems
    | _, _ => counts

/-- Pull explicit working: an inbound fetch request with batch `1`, two
deliveries of the work (first raw reply carrying one complete `+WPI` and zero
`+ACK`, redelivery decoding to the same stream sequence with a later delivery
count carrying one complete `+ACK`). -/
private def pullWorkingProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumer : String) (fetchSubject : String) (work : JetStreamService.Work) :
    List String :=
  let fetchProblems := fetchBatchProblems label rows cid fetchSubject 1
  match identifyDeliveries rows cid consumer with
  | .error message => fetchProblems ++ [s!"{label}: {message}"]
  | .ok deliveries =>
    let found := deliveries.filter fun delivery => delivery.work == work
    let count := deliveryCountProblems label "pull working" work cid 2 found
    match found with
    | [first, redelivery] =>
      let sequenceProblems :=
        if first.address.streamSeq != redelivery.address.streamSeq then
          [s!"{label}: the redelivery's raw reply decodes to stream sequence \
              {redelivery.address.streamSeq}, not the first delivery's \
              {first.address.streamSeq}"]
        else if redelivery.address.delivery <= first.address.delivery then
          [s!"{label}: the redelivery's delivery count {redelivery.address.delivery} is not \
              later than the first delivery's {first.address.delivery}"]
        else []
      let firstProblems :=
        exactBodyProblems (label ++ " first delivery") rows cid first.row.reply
            workingAcknowledgement ++
          zeroBodyProblems (label ++ " first delivery") rows cid first.row.reply
            acknowledgement
      let redeliveryProblems :=
        exactBodyProblems (label ++ " redelivery") rows cid redelivery.row.reply
            acknowledgement ++
          zeroBodyProblems (label ++ " redelivery") rows cid redelivery.row.reply
            workingAcknowledgement
      fetchProblems ++ count ++ sequenceProblems ++ firstProblems ++ redeliveryProblems
    | _ => fetchProblems ++ count

/-- Explicit answer control: one delivery of the control work whose raw reply
decodes to `SERVICE` and the control consumer, exactly one inbound publication
on the result inbox carrying the composed result bytes on the control
connection, exactly one complete `+ACK` on that delivery's exact raw reply, and
the result publication's trace position before the settlement's. -/
private def explicitControlProblems (label : String) (rows : List TraceRow) (cid : Nat)
    (consumer : String) (work : JetStreamService.Work) (resultInbox : String)
    (resultBody : String) : List String :=
  let resultProblems := resultPublicationProblems label rows cid resultInbox resultBody
  match identifyDeliveries rows cid consumer with
  | .error message => resultProblems ++ [s!"{label}: {message}"]
  | .ok deliveries =>
    let found := deliveries.filter fun delivery => delivery.work == work
    let count := deliveryCountProblems label "control" work cid 1 found
    match found with
    | [delivery] =>
      let settlementProblems :=
        exactBodyProblems (label ++ " settlement") rows cid delivery.row.reply
          acknowledgement
      let orderProblems :=
        let resultEntries := (inboundEntries rows).filter fun entry =>
          entry.cid == cid && entry.publication.subject == resultInbox
        match resultEntries, inboundBodyEntries rows cid delivery.row.reply acknowledgement with
        | [resultEntry], [ackEntry] =>
          if resultEntry.ordinal < ackEntry.ordinal then []
          else
            [s!"{label}: the result publication at trace position {resultEntry.ordinal} does \
                not precede the delivery {acknowledgement} at trace position \
                {ackEntry.ordinal}"]
        | _, _ => []
      resultProblems ++ count ++ settlementProblems ++ orderProblems
    | _ => resultProblems ++ count

/-! ## Phase 1: push explicit `.working` redelivery -/

/-- Run the push explicit working redelivery phase: bind the ensured consumer's
delivery subject, publish one work item, first handler invocation settles
`.working` and the redelivery invocation settles `.ack`, then check the trace
settlements, same stream sequence, later delivery count, order and closed end. -/
private def runExplicitWorkingPhase (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push explicit working redelivery"
  let consumer := consumerNameOf explicitWorkingConsumer
  let client ← startClient port "jsb6-explicit-working-service"
  try
    let deliverySubject ← requiredDeliverySubject explicitWorkingConsumer "explicit-working"
    let workSubject ← requiredFilterSubject explicitWorkingConsumer "explicit-working"
    let invocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let spec : Service.Spec :=
      { delivery := explicitWorkingDelivery
        deliverSubject := some deliverySubject
        deliverGroup := explicitWorkingConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          let invocation ← invocations.recordReturning
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record
              s!"the handler could not decode a delivery payload: {problem}"
            pure (.settle .ack)
          | .ok work =>
            if work.body == explicitWorkingWork.body then
              if invocation == 1 then pure (.settle .working)
              else pure (.settle .ack)
            else do
              handlerProblems.record
                s!"the handler received an unexpected work payload {repr work}"
              pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      explicitWorkingConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject explicitWorkingWork.reply explicitWorkingWork.body
    awaitTraceWhen (label ++ " first delivery") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer explicitWorkingWork 1 then
          "the first delivery is in the trace; waiting for the handler"
        else "no outbound delivery of the published work on the service connection")
      (fun rows => deliveriesAtLeast rows cid consumer explicitWorkingWork 1)
    let firstInvocation ← awaitHandlerCount invocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !firstInvocation then
      setupFailure
        s!"{label}: the first handler invocation did not occur within \
            {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " redelivery") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer explicitWorkingWork 2 then
          "the redelivery is in the trace; waiting for the handler"
        else "no redelivery of the same work on the service connection")
      (fun rows => deliveriesAtLeast rows cid consumer explicitWorkingWork 2)
    let secondInvocation ← awaitHandlerCount invocations 2
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !secondInvocation then
      setupFailure
        s!"{label}: the redelivery handler invocation did not occur within \
            {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " settlements") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveryHasBody rows cid consumer explicitWorkingWork 0 workingAcknowledgement &&
            deliveryHasBody rows cid consumer explicitWorkingWork 1 acknowledgement then
          ""
        else "expected working then acknowledgement settlements on the two deliveries")
      (fun rows =>
        deliveryHasBody rows cid consumer explicitWorkingWork 0 workingAcknowledgement &&
          deliveryHasBody rows cid consumer explicitWorkingWork 1 acknowledgement)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let seen ← invocations.value
    return handlerCountProblems label 2 seen ++
      explicitWorkingProblems label rows cid consumer explicitWorkingWork ++
      closedEndProblems label outcome
  finally
    let _ ← client.close

/-! ## Phase 2: bounded-window ordering of `.working` before a later `.ack` -/

/-- Run the bounded-window ordering phase with `maxInFlight := some 2`: hold the
first handler until the second has returned `.settle .ack`, release the first to
return `.settle .working`, then check both deliveries, the single `+WPI` and
single `+ACK`, their trace order and the closed end. -/
private def runBoundedWorkingOrderPhase (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push bounded window working before ack"
  let consumer := consumerNameOf orderedConsumer
  let client ← startClient port "jsb6-ordered-service"
  let latch ← ReleaseLatch.new
  try
    let deliverySubject ← requiredDeliverySubject orderedConsumer "ordered"
    let workSubject ← requiredFilterSubject orderedConsumer "ordered"
    let firstInvocations ← InvocationCounter.new
    let secondInvocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let spec : Service.Spec :=
      { delivery := orderedDelivery
        deliverSubject := some deliverySubject
        deliverGroup := orderedConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps (some 2)
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record
              s!"the handler could not decode a delivery payload: {problem}"
            pure (.settle .ack)
          | .ok work =>
            if work.body == orderedFirstWork.body then do
              firstInvocations.record
              latch.waitReleased
              pure (.settle .working)
            else if work.body == orderedSecondWork.body then do
              secondInvocations.record
              pure (.settle .ack)
            else do
              handlerProblems.record
                s!"the handler received an unexpected work payload {repr work}"
              pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      orderedConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject orderedFirstWork.reply orderedFirstWork.body
    publishWork admin workSubject orderedSecondWork.reply orderedSecondWork.body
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
    awaitTraceWhen (label ++ " settlements") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveryHasBody rows cid consumer orderedFirstWork 0 workingAcknowledgement &&
            deliveryHasBody rows cid consumer orderedSecondWork 0 acknowledgement then
          ""
        else "expected working on the first work's delivery and acknowledgement on the \
            second work's delivery")
      (fun rows =>
        deliveryHasBody rows cid consumer orderedFirstWork 0 workingAcknowledgement &&
          deliveryHasBody rows cid consumer orderedSecondWork 0 acknowledgement)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let seenFirst ← firstInvocations.value
    let seenSecond ← secondInvocations.value
    return handlerCountProblems (label ++ " first work") 1 seenFirst ++
      handlerCountProblems (label ++ " second work") 1 seenSecond ++
      boundedWorkingOrderProblems label rows cid consumer orderedFirstWork orderedSecondWork ++
      closedEndProblems label outcome
  finally
    latch.release
    let _ ← client.close

/-! ## Phase 3: push `.all` working withholding -/

/-- Run the push `.all` working phase: publish two works; the first work's first
handler invocation settles `.working` and its redelivery invocation settles
`.ack`; the second work settles `.ack` immediately, and its cumulative
acknowledgement is withheld until the first work's redelivery acknowledgement.
Check both works' deliveries, settlements, handler counts, trace order and
closed end. -/
private def runAllWorkingPhase (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push .all working withholding"
  let consumer := consumerNameOf allWorkingConsumer
  let client ← startClient port "jsb6-all-working-service"
  try
    let deliverySubject ← requiredDeliverySubject allWorkingConsumer "all-working"
    let workSubject ← requiredFilterSubject allWorkingConsumer "all-working"
    let firstInvocations ← InvocationCounter.new
    let secondInvocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let spec : Service.Spec :=
      { delivery := allWorkingDelivery
        deliverSubject := some deliverySubject
        deliverGroup := allWorkingConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record
              s!"the handler could not decode a delivery payload: {problem}"
            pure (.settle .ack)
          | .ok work =>
            if work.body == allFirstWork.body then do
              let invocation ← firstInvocations.recordReturning
              if invocation == 1 then pure (.settle .working)
              else pure (.settle .ack)
            else if work.body == allSecondWork.body then do
              secondInvocations.record
              pure (.settle .ack)
            else do
              handlerProblems.record
                s!"the handler received an unexpected work payload {repr work}"
              pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      allWorkingConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject allFirstWork.reply allFirstWork.body
    publishWork admin workSubject allSecondWork.reply allSecondWork.body
    awaitTraceWhen (label ++ " first deliveries") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer allFirstWork 1 &&
            deliveriesAtLeast rows cid consumer allSecondWork 1 then ""
        else "expected a delivery of each published work on the service connection")
      (fun rows =>
        deliveriesAtLeast rows cid consumer allFirstWork 1 &&
          deliveriesAtLeast rows cid consumer allSecondWork 1)
    let firstSeen ← awaitHandlerCount firstInvocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    let secondSeen ← awaitHandlerCount secondInvocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !firstSeen || !secondSeen then
      setupFailure
        s!"{label}: the initial handler invocations did not occur within \
            {traceWaitDeadlineMs} ms (first: {firstSeen}, second: {secondSeen})"
    awaitTraceWhen (label ++ " redelivery") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer allFirstWork 2 then
          "the redelivery is in the trace; waiting for the handler"
        else "no redelivery of the first work on the service connection")
      (fun rows => deliveriesAtLeast rows cid consumer allFirstWork 2)
    let redeliverySeen ← awaitHandlerCount firstInvocations 2
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !redeliverySeen then
      setupFailure
        s!"{label}: the first work's redelivery handler invocation did not occur within \
            {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " settlements") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        if deliveryHasBody rows cid consumer allFirstWork 0 workingAcknowledgement &&
            deliveryHasBody rows cid consumer allFirstWork 1 acknowledgement &&
            deliveryHasBody rows cid consumer allSecondWork 0 acknowledgement then ""
        else "expected working on the first delivery and acknowledgements on the \
            first work's redelivery and the second work's delivery")
      (fun rows =>
        deliveryHasBody rows cid consumer allFirstWork 0 workingAcknowledgement &&
          deliveryHasBody rows cid consumer allFirstWork 1 acknowledgement &&
          deliveryHasBody rows cid consumer allSecondWork 0 acknowledgement)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let seenFirst ← firstInvocations.value
    let seenSecond ← secondInvocations.value
    return handlerCountProblems (label ++ " first work") 2 seenFirst ++
      handlerCountProblems (label ++ " second work") 1 seenSecond ++
      allWorkingProblems label rows cid consumer allFirstWork allSecondWork ++
      closedEndProblems label outcome
  finally
    let _ ← client.close

/-! ## Phase 4: pull explicit `.working` redelivery -/

/-- Run the pull explicit working phase: wait for the fetch request, publish one
work item, first handler invocation settles `.working` and the redelivery
invocation settles `.ack`; check the fetch batch, both deliveries, settlements,
handler count and closed end. -/
private def runPullWorkingPhase (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run pull explicit working redelivery"
  let consumer := consumerNameOf pullWorkingConsumer
  let client ← startClient port "jsb6-pull-working-service"
  try
    let invocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let workSubject ← requiredFilterSubject pullWorkingConsumer "pull-working"
    let fetchSubject := pullWorkingFetchSubject
    let now ← IO.monoMsNow
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := pullWorkingDelivery
            deliverSubject := none
            deliverGroup := none }
        mode := .pull (JetStreamService.pullOps streamName consumer) 1 (now + 30000)
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          let invocation ← invocations.recordReturning
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record
              s!"the handler could not decode a delivery payload: {problem}"
            pure (.settle .ack)
          | .ok work =>
            if work.body == pullWorkingWork.body then
              if invocation == 1 then pure (.settle .working)
              else pure (.settle .ack)
            else do
              handlerProblems.record
                s!"the handler received an unexpected work payload {repr work}"
              pure (.settle .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitFetchRequest label fetchSubject ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject pullWorkingWork.reply pullWorkingWork.body
    awaitTraceWhen (label ++ " first delivery and working") ((← IO.monoMsNow) +
        traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer pullWorkingWork 1 &&
            deliveryHasBody rows cid consumer pullWorkingWork 0 workingAcknowledgement then
          ""
        else "expected the first pull delivery and its working settlement")
      (fun rows =>
        deliveriesAtLeast rows cid consumer pullWorkingWork 1 &&
          deliveryHasBody rows cid consumer pullWorkingWork 0 workingAcknowledgement)
    let firstInvocation ← awaitHandlerCount invocations 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !firstInvocation then
      setupFailure
        s!"{label}: the first handler invocation did not occur within \
            {traceWaitDeadlineMs} ms"
    let secondInvocation ← awaitHandlerCount invocations 2
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !secondInvocation then
      setupFailure
        s!"{label}: the redelivery handler invocation did not occur within \
            {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " redelivery and acknowledgement") ((← IO.monoMsNow) +
        traceWaitDeadlineMs)
      (fun rows =>
        if deliveriesAtLeast rows cid consumer pullWorkingWork 2 &&
            deliveryHasBody rows cid consumer pullWorkingWork 1 acknowledgement then ""
        else "expected the redelivery and its acknowledgement settlement")
      (fun rows =>
        deliveriesAtLeast rows cid consumer pullWorkingWork 2 &&
          deliveryHasBody rows cid consumer pullWorkingWork 1 acknowledgement)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let seen ← invocations.value
    return handlerCountProblems label 2 seen ++
      pullWorkingProblems label rows cid consumer fetchSubject pullWorkingWork ++
      closedEndProblems label outcome
  finally
    let _ ← client.close

/-! ## Phase 5: same-run explicit answer control -/

/-- Run the explicit answer control: the handler publishes the composed result
on the control inbox and settles `.ack`; check the delivery, result publication,
result-before-settlement order, handler count and closed end. -/
private def runExplicitControlPhase (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push explicit answer control"
  let consumer := consumerNameOf controlConsumer
  let client ← startClient port "jsb6-control-service"
  try
    let deliverySubject ← requiredDeliverySubject controlConsumer "explicit-control"
    let workSubject ← requiredFilterSubject controlConsumer "explicit-control"
    let invocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let expectedResult := controlResult controlWork
    let spec : Service.Spec :=
      { delivery := controlDelivery
        deliverSubject := some deliverySubject
        deliverGroup := controlConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          match JetStreamService.decodeWork message with
          | .error problem => do
            handlerProblems.record
              s!"the handler could not decode a delivery payload: {problem}"
            pure (.answer controlResultInbox (controlResult controlWork).toUTF8 .ack)
          | .ok work =>
            pure (.answer controlResultInbox (controlResult work).toUTF8 .ack)
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitSubscriptionExcept label deliverySubject
      controlConsumer.deliver_group none ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork admin workSubject controlWork.reply controlWork.body
    awaitTraceWhen (label ++ " result and settlement") ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        match deliveriesOf rows cid consumer controlWork with
        | delivery :: _ =>
          let resultSeen := (inboundEntries rows).any (fun entry =>
            entry.cid == cid && entry.publication.subject == controlResultInbox)
          if resultSeen &&
              !(inboundBodyEntries rows cid delivery.row.reply acknowledgement).isEmpty then
            ""
          else "expected the result publication and the delivery acknowledgement settlement"
        | [] => "expected an outbound broker delivery of the control work")
      (fun rows =>
        match deliveriesOf rows cid consumer controlWork with
        | delivery :: _ =>
          (inboundEntries rows).any (fun entry =>
            entry.cid == cid && entry.publication.subject == controlResultInbox) &&
            !(inboundBodyEntries rows cid delivery.row.reply acknowledgement).isEmpty
        | [] => false)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    let seen ← invocations.value
    return handlerCountProblems label 1 seen ++
      explicitControlProblems label rows cid consumer controlWork controlResultInbox
        expectedResult ++
      closedEndProblems label outcome
  finally
    let _ ← client.close

/-! ## Phase 6: push `.none` `.settle .working` refusal -/

/-- Run the push `.none` `.settle .working` refusal phase on its own fresh
client: wait bounded for the run result or traced ungrouped subscription,
publish one work item, wait for the handler invocation or run result, then
close the client when the run continues and record the observed outcome.  Check
the typed refusal predicate, exactly one handler invocation and no settlement
publication on the case connection. -/
private def runNoneSettleWorkingRefusal (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push .none settle working refusal"
  let client ← startClient port "jsb6-none-settle-service"
  try
    let invocations ← InvocationCounter.new
    let deliverySubject ← requiredDeliverySubject noneWorkerConsumer "none-worker"
    let workSubject ← requiredFilterSubject noneWorkerConsumer "none-worker"
    let spec : Service.Spec :=
      { delivery := noneDelivery
        deliverSubject := some deliverySubject
        deliverGroup := noneWorkerConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          pure (.settle .working)
        publish := fun client inbox body => client.publish inbox body }
    let baselineSubs ← subscriptionCount deliverySubject
    let task ← IO.asTask (Service.run binding client)
    let cid? ← awaitOutcomeOrSubCid label task deliverySubject baselineSubs
      ((← IO.monoMsNow) + refusalDeadlineMs)
    let cid := (cid?).getD 0
    publishWork admin workSubject noneSettleWork.reply noneSettleWork.body
    let outcome? ← awaitHandlerOrFinish label invocations task
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    let outcome ←
      match outcome? with
      | some outcome =>
        closeClient label client
        pure outcome
      | none =>
        if ← awaitTaskFinish task ((← IO.monoMsNow) + candidateWaitMs) then
          let outcome ← IO.wait task
          closeClient label client
          pure outcome
        else do
          closeClient label client
          awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let seen ← invocations.value
    return unsupportedWorkingOutcomeProblems label outcome ++
      handlerCountProblems label 1 seen ++
      connectionSettlementAbsenceProblems label rows cid
  finally
    let _ ← client.close

/-! ## Phase 7: push `.none` `.answer ... .working` refusal -/

/-- Run the push `.none` `.answer ... .working` refusal phase on its own fresh
client: wait bounded for the run result or traced ungrouped subscription,
publish the second distinct work item, wait for the handler invocation or run
result, then wait bounded for either the run result or a result publication on
the answer inbox before closing a continuing run.  Check the typed refusal
predicate, exactly one handler invocation, zero result publications on the
inbox and zero settlement publications on the case connection. -/
private def runNoneAnswerWorkingRefusal (port : UInt16) (admin : Client) :
    IO (List String) := do
  let label := "Service.run push .none answer working refusal"
  let client ← startClient port "jsb6-none-answer-service"
  try
    let invocations ← InvocationCounter.new
    let handlerProblems ← ProblemLog.new
    let deliverySubject ← requiredDeliverySubject noneWorkerConsumer "none-worker"
    let workSubject ← requiredFilterSubject noneWorkerConsumer "none-worker"
    let spec : Service.Spec :=
      { delivery := noneDelivery
        deliverSubject := some deliverySubject
        deliverGroup := noneWorkerConsumer.deliver_group }
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := spec
        mode := .push JetStreamService.pushOps none
        handler := fun (message : Nats.Msg) (_ : Option AckAddress) => do
          invocations.record
          let body ←
            match JetStreamService.decodeWork message with
            | .ok work => pure work.body
            | .error problem => do
              handlerProblems.record
                s!"the handler could not decode a delivery payload: {problem}"
              pure noneAnswerWork.body
          pure (.answer noneResultInbox body.toUTF8 .working)
        publish := fun client inbox body => client.publish inbox body }
    let baselineSubs ← subscriptionCount deliverySubject
    let task ← IO.asTask (Service.run binding client)
    let cid? ← awaitOutcomeOrSubCid label task deliverySubject baselineSubs
      ((← IO.monoMsNow) + refusalDeadlineMs)
    let cid := (cid?).getD 0
    publishWork admin workSubject noneAnswerWork.reply noneAnswerWork.body
    let outcome? ← awaitHandlerOrFinish label invocations task
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    let outcome ←
      match outcome? with
      | some outcome =>
        closeClient label client
        pure outcome
      | none =>
        if ← awaitFinishOrResultPublication label task cid noneResultInbox
            ((← IO.monoMsNow) + traceWaitDeadlineMs) then
          let outcome ← IO.wait task
          closeClient label client
          pure outcome
        else do
          closeClient label client
          awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let rows ← readTrace
    let seen ← invocations.value
    let log ← handlerProblems.value
    if !log.isEmpty then
      setupFailure s!"{label}: {String.intercalate "; " log}"
    return unsupportedWorkingOutcomeProblems label outcome ++
      handlerCountProblems label 1 seen ++
      inboxAbsenceProblems label rows cid noneResultInbox ++
      connectionSettlementAbsenceProblems label rows cid
  finally
    let _ ← client.close

/-- Run the scenario once against the harness's broker and return the process
status: `0` when every assertion holds, `1` when an assertion fails, and `2`
when setup prevented the assertions from running. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jsb6-admin"
    try
      ensureStream admin
      createConsumer admin explicitWorkingConsumer
      createConsumer admin orderedConsumer
      createConsumer admin allWorkingConsumer
      createConsumer admin pullWorkingConsumer
      createConsumer admin noneWorkerConsumer
      createConsumer admin controlConsumer
      let mut problems : List String := []
      problems := problems ++ (← runExplicitWorkingPhase port admin)
      problems := problems ++ (← runBoundedWorkingOrderPhase port admin)
      problems := problems ++ (← runAllWorkingPhase port admin)
      problems := problems ++ (← runPullWorkingPhase port admin)
      problems := problems ++ (← runExplicitControlPhase port admin)
      problems := problems ++ (← runNoneSettleWorkingRefusal port admin)
      problems := problems ++ (← runNoneAnswerWorkingRefusal port admin)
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

end JetStreamServiceWorkingContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceWorkingContract.runScenario args)
