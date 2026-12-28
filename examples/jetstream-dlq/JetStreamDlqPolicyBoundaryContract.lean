/-
  JDP4: the delivery policy accepts only explicit-acknowledgement bindings,
  passes a working outcome through without recording it in the dedupe store,
  records a later terminal answer, settles a same-key duplicate from the store,
  and preserves retry and dead-letter accounting.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.Policy.run` in-process against the harness's
  real `nats-server` on the `DLQ` stream.

  Boundary: `Policy.run`'s public entry point and its
  `IO (Except (Service.Failure ClientError) Service.End)` result, the real
  service client connections as the broker's `-DV` protocol trace records them,
  the observer client's result, duplicate and dead-letter subscriptions, and the
  driver's handler invocation counts.  No private policy or store state is
  inspected; the dedupe store is observed through handler counts and result
  publications.

  Given: a fresh broker with a temporary store; the `DLQ` stream ensured through
  the example's `ensureStream` and one durable push consumer
  `jdp4-working-worker` created through the public
  `Api.Consumer.CreateRequest` exchange route with explicit acknowledgement, a
  one-second acknowledgement wait and no queue group; one observer client
  subscribed to `_INBOX.jdp4.result`, `_INBOX.jdp4.duplicate` and `policy.dlq`;
  the example's `policyConfig` unchanged.

  When: the driver runs three phases sequentially.  The explicit working/dedupe
  phase starts `Policy.run` over the explicit binding, publishes a keyed work
  item whose first handler invocation settles `.working` and whose redelivery
  invocation answers `_INBOX.jdp4.result` with `JetStreamDlq.resultText` and
  settles `.ack`, then publishes a distinct same-key work item.  The dead-letter
  control phase runs a fresh policy and service client over the same consumer
  and publishes an unkeyed failing work item whose handler raises on every
  delivery.  The refusal phase invokes `Policy.run` in a bounded task for each
  of `.all`, `.none` and `.flowControl` on a fresh client, closing the client if
  a traced ungrouped subscription appears on that case's refused delivery
  subject.  Every wait is a bounded setup control; no assertion compares elapsed
  time.

  Then: each non-explicit binding returns exactly
  `.error (.Service.Failure.invalidConfiguration "the delivery policy requires
  explicit acknowledgement")`, with zero subscriptions on its exact refused
  delivery subject, zero handler invocations and no publication on the case
  connection or `policy.dlq`.  On the explicit binding, the first delivery's
  raw `$JS.ACK` reply decodes to `DLQ`/`jdp4-working-worker` and a nonzero stream
  sequence, carries exactly one complete `+WPI` and zero `+ACK`, and the
  redelivery decodes to the same stream sequence with a later delivery count
  and carries exactly one complete `+ACK`; the first work's handler runs once
  after its first delivery and twice in all; the result publication on
  `_INBOX.jdp4.result` carries `JetStreamDlq.resultText` of the delivered work
  between the `+WPI` and the redelivery's `+ACK`, arrives on the observer and
  leaves `_INBOX.jdp4.duplicate` and `policy.dlq` silent; the second same-key
  work is delivered on its own distinct stream sequence and settles `+ACK` with
  no handler invocation and no duplicate-inbox publication; the run ends
  `.ok .closed`.  In the dead-letter control, the failing work is handled
  `maxAttempts` times, exactly one publication on `policy.dlq` decodes as the
  policy's `DeadLetter` with that attempt count, `JetStreamDlq.failureText` of
  the delivered body and the work subject, that publication precedes exactly
  one complete `+TERM` on the exhausted delivery's exact raw reply, the observer
  receives that dead letter, and the run ends `.ok .closed`.
-/
import JetStreamDlqSupport
import JetStreamDlqTransport
import JetStreamDlqWorker
import JetStreamDlqTrace
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Api
import Nats.JetStream.Delivery
import Nats.JetStream.Service
import Nats.JetStream.Service.Policy
import Lean.Data.Json
import Std.Sync.Mutex

namespace JetStreamDlqPolicyBoundaryContract

open Lean
open Nats
open TransportBridge
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Service
open JetStreamDlq

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream dlq policy boundary: the delivery policy requires explicit acknowledgement and passes working without a dedupe record while terminal recording, retry and dead-letter accounting remain intact"

/-! ## The fixture's values -/

/-- The durable consumer the scenario ensures. -/
private def workingConsumerName : String := "jdp4-working-worker"

/-- The subject the working consumer delivers to. -/
private def workingDeliverySubject : String := "dlq.deliver.jdp4.working"

/-- The work subject the working consumer filters. -/
private def workingWorkSubject : String := "dlq.work.jdp4.working"

/-- The application inbox the working handler answers on its second invocation. -/
private def resultInbox : String := "_INBOX.jdp4.result"

/-- The duplicate work item's inbox, which must stay silent. -/
private def duplicateInbox : String := "_INBOX.jdp4.duplicate"

/-- The failing control work item's inbox, which the raising handler never answers. -/
private def controlInbox : String := "_INBOX.jdp4.control"

/-- The first keyed work item's payload inbox. -/
private def firstWorkInbox : String := "_INBOX.jdp4.work"

/-- The distinct bodies the keyed work items carry. -/
private def firstWorkBody : String := "JDP4 first delivery 3a7c"

private def secondWorkBody : String := "JDP4 duplicate delivery 8f21"

/-- The failing control work item's body. -/
private def controlWorkBody : String := "JDP4 failing control 5d94"

/-- The shared `Idempotency-Key` value the two keyed work items carry. -/
private def dedupeKey : String := "jdp4-key"

/-- The exact refusal message the policy returns for a non-explicit binding. -/
private def expectedRefusalMessage : String :=
  "the delivery policy requires explicit acknowledgement"

/-- The durable ungrouped push explicit consumer the driver creates.  Its
one-second acknowledgement wait makes the working delivery redeliver so the
second handler invocation can settle it terminally. -/
private def workingConsumer : ConsumerConfig :=
  { JetStreamDlq.pushConsumer with
    name := some workingConsumerName
    durable_name := some workingConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    ack_wait := some 1_000_000_000
    max_deliver := none
    filter_subject := some workingWorkSubject
    deliver_subject := some workingDeliverySubject
    deliver_group := none
    max_ack_pending := none }

/-- The delivery engine configuration of one ensured consumer, with the
acknowledgement wait taken from the consumer's nanosecond value. -/
private def deliveryFromConsumer (config : ConsumerConfig) : Delivery.Config where
  ackPolicy := config.ack_policy
  ackWait := (config.ack_wait.getD 0) / 1_000_000
  maxDeliver := none
  maxAckPending := none

/-- The explicit working phase's delivery configuration. -/
private def workingDelivery : Delivery.Config :=
  deliveryFromConsumer workingConsumer

/-- One refusal case's binding configuration: the case's acknowledgement policy
with no finite pending bound, its own ungrouped delivery subject, and no group. -/
private structure RefusalCase where
  /-- The policy name, for failure wording. -/
  label : String
  /-- The acknowledgement policy the binding carries. -/
  policy : AckPolicy
  /-- The exact delivery subject the binding places in its spec. -/
  subject : String
  deriving Repr

private def refusalCases : List RefusalCase :=
  [ { label := ".all", policy := .all, subject := "dlq.deliver.jdp4.refuse.all" },
    { label := ".none", policy := .none, subject := "dlq.deliver.jdp4.refuse.none" },
    { label := ".flowControl", policy := .flowControl,
      subject := "dlq.deliver.jdp4.refuse.flowControl" } ]

private def refusalSpec (refusal : RefusalCase) : Service.Spec where
  delivery :=
    { workingDelivery with
      ackPolicy := refusal.policy
      maxAckPending := none }
  deliverSubject := some refusal.subject
  deliverGroup := none

/-- The first keyed work item: its payload inbox is `_INBOX.jdp4.work` while
the handler answers `_INBOX.jdp4.result` on its second invocation. -/
private def firstWork : JetStreamDlq.Work :=
  { reply := firstWorkInbox, body := firstWorkBody }

/-- The second distinct work item carrying the same dedupe key. -/
private def secondWork : JetStreamDlq.Work :=
  { reply := duplicateInbox, body := secondWorkBody }

/-- The unkeyed failing control work item. -/
private def controlWork : JetStreamDlq.Work :=
  { reply := controlInbox, body := controlWorkBody, fail := true }

/-- The complete body a successful settlement publishes, derived from the
protocol value the transport publishes. -/
private def acknowledgementBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .ack))).getD ""

/-- The complete body a working settlement publishes, derived from the protocol
value the transport publishes. -/
private def workingAcknowledgementBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .inProgress))).getD ""

/-- The complete body an exhausted settlement publishes, derived from the
protocol value the transport publishes. -/
private def terminationBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .term))).getD ""


/-- The header block a keyed work item is published with, built from the
example's own dedupe header field name. -/
private def headersFor (key : String) : Nats.Headers.HeaderBlock :=
  { fields :=
      [(Nats.Wire.viewOfString JetStreamDlq.idempotencyKeyField,
        Nats.Wire.viewOfString key)] }

/-- The run's task result. -/
private abbrev RunOutcome :=
  Except IO.Error (Except (Nats.JetStream.Service.Failure ClientError) Nats.JetStream.Service.End)

private abbrev RunTask := Task RunOutcome

/-- How long the driver waits for a setup subscription or new connection. -/
private def setupDeadlineMs : Nat := 10000

/-- How long the driver waits for a delivery, redelivery, settlement, result
publication, dead letter or handler invocation. -/
private def traceWaitDeadlineMs : Nat := 20000

/-- How long the driver waits for a refusal run to return or show transport
activity. -/
private def refusalDeadlineMs : Nat := 10000

/-- How long the driver waits for a run task to finish after its client closes. -/
private def drainDeadlineMs : Nat := 10000

/-- How long the driver waits for an observer receipt after the run ends. -/
private def receiptDeadlineMs : Nat := 5000

/-! ## Setup, waiting and small helpers -/

/-- Report a setup failure that prevented a scenario assertion from running. -/
private def setupFailure {α : Type} (message : String) : IO α :=
  throw (IO.userError s!"setup: {message}")

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_DLQ_PORT`. -/
private def brokerPort (args : List String) : IO UInt16 := do
  let portOf : Option String → Option UInt16
    | some text => text.toNat?.map (·.toUInt16)
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_DLQ_PORT") with
    | some port => pure port
    | none =>
      setupFailure
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_DLQ_PORT"

/-- Start one client against the broker, under its own inbox namespace. -/
private def startClient (port : UInt16) (inboxId : String) : IO Client := do
  match ← TransportBridge.start { host := "127.0.0.1", port, inboxId } with
  | .ok client => pure client
  | .error error =>
    setupFailure s!"the client could not start: {error.message}"

/-- Close the case's client, reporting a refused close as a setup failure. -/
private def closeClient (label : String) (client : Client) : IO Unit := do
  match ← client.close with
  | .ok () => pure ()
  | .error error =>
    setupFailure s!"{label}: closing the case's client was refused: {error.message}"

/-- Ensure the `DLQ` stream and the explicit push consumer `jdp4-working-worker`
through the example's stream helper and the public consumer-create exchange. -/
private def ensureFixture (client : Client) : IO Unit := do
  match ← JetStreamDlq.ensureStream client with
  | .error message =>
    setupFailure s!"could not ensure the {JetStreamDlq.dlqStreamName} stream: {message}"
  | .ok () => pure ()
  let request ←
    match Api.Consumer.CreateRequest.make? JetStreamDlq.dlqStreamName workingConsumerName
        JetStreamDlq.dlqStreamName workingConsumer with
    | .ok request => pure request
    | .error message =>
      setupFailure s!"the {workingConsumerName} create request was refused: {message}"
  match ← JetStreamDlq.exchange client request.subject
      (Api.Consumer.CreateRequest.body request) 5000 with
  | .error message =>
    setupFailure s!"could not create the {workingConsumerName} consumer: {message}"
  | .ok text =>
    match Api.Consumer.CreateResult.ofJsonString? text with
    | .error message =>
      setupFailure s!"could not decode the {workingConsumerName} consumer creation: {message}"
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      setupFailure
        s!"could not create the {workingConsumerName} consumer: \
          {JetStreamDlq.describe apiError}"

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

/-- Publish one work item on a work subject, with an optional header block. -/
private def publishWork (client : Client) (subject : String) (work : JetStreamDlq.Work)
    (headers : Option Nats.Headers.HeaderBlock := none) : IO Unit := do
  match ← client.publish subject (JetStreamDlq.Work.toJson work).compress.toUTF8 headers with
  | .ok () => pure ()
  | .error error =>
    setupFailure s!"the publication on {repr subject} was refused: {error.message}"

/-- One inbox message's text, or a rendering of the payload that is not text. -/
private def textOf (message : Nats.Msg) : String :=
  match Nats.Wire.viewText? message.payload with
  | some text => text
  | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"

/-- Subscribe one subject on the observer client, failing loudly on a refusal. -/
private def subscribeOn (client : Client) (subject : String) :
    IO TransportBridge.Subscription := do
  match ← client.subscribe subject with
  | .ok subscription => pure subscription
  | .error error =>
    setupFailure s!"the subscription on {repr subject} was refused: {error.message}"

/-- Flush once, so a result or dead letter cannot be published before every
subscription is registered. -/
private def flushObserver (client : Client) : IO Unit := do
  match ← client.flush 5000 with
  | .ok () => pure ()
  | .error error =>
    setupFailure s!"the flush after subscribing the observer's subjects was refused: {error.message}"

/-- Every message the subscription's mailbox already holds, in arrival order. -/
private partial def drain (subscription : TransportBridge.Subscription) : IO (List String) := do
  let rec go (acc : List String) : IO (List String) := do
    match ← subscription.tryNext with
    | some message => go (acc ++ [textOf message])
    | none => pure acc
  go []

/-- Wait within a bound for one observer receipt and return everything the
mailbox holds; a bounded expiry is a setup failure. -/
private partial def awaitReceipts (label : String)
    (subscription : TransportBridge.Subscription) (subject : String) (deadline : Nat) :
    IO (List String) := do
  match ← subscription.tryNext with
  | some message =>
    let rest ← drain subscription
    pure (textOf message :: rest)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: no observer receipt on {repr subject} appeared within {receiptDeadlineMs} ms"
    sleepMillis 25
    awaitReceipts label subscription subject deadline

/-! ## The handler's invocation log and setup problem log -/

/-- Per-body and total handler invocation counts, mutated under one mutex. -/
private structure InvocationLog where
  /-- The recorded counts per delivered work body. -/
  entries : Std.Mutex (List (String × Nat))

private def InvocationLog.new : IO InvocationLog := do
  return { entries := ← Std.Mutex.new ([] : List (String × Nat)) }

/-- Record one handler invocation for a body and return that body's new count. -/
private def InvocationLog.record (log : InvocationLog) (body : String) : IO Nat :=
  log.entries.atomically do
    let entries ← get
    let current :=
      match entries.find? (fun entry => entry.1 == body) with
      | some entry => entry.2
      | none => 0
    let next := current + 1
    set ((body, next) :: entries.filter (fun entry => !(entry.1 == body)))
    return next

/-- The number of recorded invocations for one work body. -/
private def InvocationLog.count (log : InvocationLog) (body : String) : IO Nat :=
  log.entries.atomically do
    let entries ← get
    return ((entries.find? (fun entry => entry.1 == body)).map (·.2)).getD 0

/-- The total number of recorded handler invocations. -/
private def InvocationLog.total (log : InvocationLog) : IO Nat :=
  log.entries.atomically do
    let entries ← get
    return entries.foldl (fun sum entry => sum + entry.2) 0

/-- Wait, within a bounded deadline, for one body's handler count to reach
`expected`.  Returns `false` when the deadline passes first so the caller can
report a setup failure. -/
private partial def awaitBodyCount (log : InvocationLog) (body : String)
    (expected : Nat) (deadline : Nat) : IO Bool := do
  if (← log.count body) >= expected then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  awaitBodyCount log body expected deadline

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

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List Trace.TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_DLQ_BROKER_LOG" with
    | some path => pure path
    | none =>
      setupFailure
        "no broker trace: set NATS_JETSTREAM_DLQ_BROKER_LOG (scripts/test.sh policy-boundary does)"
  Trace.traceRows <$> IO.FS.readFile path

/-- The publications on one connection. -/
private def onConnection (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  Trace.publicationsFor rows cid

/-- Every connection id present in the trace, in first-appearance order. -/
private def connectionIds (rows : List Trace.TraceRow) : List Nat :=
  rows.foldl (fun seen row =>
    if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The inbound publications on one connection. -/
private def inboundPubs (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  (onConnection rows cid).filter fun publication => publication.direction == .inbound

/-- The inbound publications on one subject on one connection. -/
private def inboundOn (rows : List Trace.TraceRow) (cid : Nat) (subject : String) :
    List Trace.Publication :=
  (inboundPubs rows cid).filter fun publication => publication.subject == subject

/-- The inbound publications on one subject and complete body on one connection. -/
private def inboundBodyPubs (rows : List Trace.TraceRow) (cid : Nat)
    (subject body : String) : List Trace.Publication :=
  (inboundOn rows cid subject).filter fun publication => publication.body == body

/-- The inbound publications on one subject across every connection. -/
private def inboundOnAll (rows : List Trace.TraceRow) (subject : String) :
    List Trace.Publication :=
  (connectionIds rows).flatMap fun cid => inboundOn rows cid subject

/-- The number of traced ungrouped subscriptions on a subject already in the
trace, so a phase's own subscription is distinguished from earlier phases. -/
private def subscriptionCount (rows : List Trace.TraceRow) (subject : String) : Nat :=
  ((Trace.subRows rows).filter fun row => row.subject == subject && row.queue.isNone).length

/-- Wait, within a bounded deadline, for a new traced ungrouped `SUB` on the
subject beyond the recorded baseline, returning the connection that made it. -/
private partial def awaitNewSubscription (label : String) (subject : String)
    (baseline : Nat) (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  let matching := (Trace.subRows rows).filter fun row =>
    row.subject == subject && row.queue.isNone
  match (matching.drop baseline).head? with
  | some row => pure row.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: the broker trace shows no new ungrouped subscription on \
            {repr subject} within {setupDeadlineMs} ms"
    sleepMillis 20
    awaitNewSubscription label subject baseline deadline

/-- Wait, within a bounded deadline, for the trace to satisfy a condition.  A
bounded expiry is a setup failure because the expected delivery, redelivery,
settlement, result or dead letter is required before its assertions can be read. -/
private partial def awaitTraceWhen (label : String) (deadline : Nat)
    (detail : List Trace.TraceRow → String) (condition : List Trace.TraceRow → Bool) :
    IO Unit := do
  let rows ← readTrace
  if condition rows then return ()
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure s!"{label}: the expected broker trace event did not appear within \
        {traceWaitDeadlineMs} ms ({detail rows})"
  sleepMillis 25
  awaitTraceWhen label deadline detail condition

/-- Wait, within a bounded deadline, for a run task to finish. -/
private partial def awaitRunOutcome (label : String) (task : RunTask) (deadline : Nat) :
    IO RunOutcome := do
  if ← IO.hasFinished task then return (← IO.wait task)
  if (← IO.monoMsNow) ≥ deadline then
    setupFailure s!"{label}: the policy run did not finish within {drainDeadlineMs} ms after \
      its client closed"
  sleepMillis 10
  awaitRunOutcome label task deadline

/-- Wait, within a bounded deadline, for either the run task returning or a
traced ungrouped `SUB` on the exact refused delivery subject.  Returns the
subscription's connection when the `SUB` appeared first, and `none` when the
run finished first.  A bounded expiry with neither is a setup failure. -/
private partial def awaitOutcomeOrRefusedSub (label : String) (task : RunTask)
    (subject : String) (deadline : Nat) : IO (Option Nat) := do
  if ← IO.hasFinished task then return none
  let rows ← readTrace
  match (Trace.subRows rows).find?
      (fun row => row.subject == subject && row.queue.isNone) with
  | some row => pure (some row.cid)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure
        s!"{label}: neither a run result nor a traced ungrouped SUB on {repr subject} appeared \
            within {refusalDeadlineMs} ms"
    sleepMillis 20
    awaitOutcomeOrRefusedSub label task subject deadline

/-- Wait, within a bounded deadline, for the case's new broker connection to
appear in the trace and return its connection id. -/
private partial def awaitNewConnection (label : String) (before : List Nat)
    (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  let fresh := (connectionIds rows).filter fun cid => !before.contains cid
  match fresh with
  | [cid] => pure cid
  | [] =>
    if (← IO.monoMsNow) ≥ deadline then
      setupFailure s!"{label}: no new broker connection appeared in the trace"
    sleepMillis 20
    awaitNewConnection label before deadline
  | _ =>
    setupFailure
      s!"{label}: expected one new broker connection in the trace, saw {repr fresh}"

/-! ## Parsing traced work and deliveries -/

/-- One traced work publication and the work it carries. -/
private structure TracedWork where
  /-- The traced publication. -/
  publication : Trace.Publication
  /-- The work the payload decodes to. -/
  work : JetStreamDlq.Work

/-- Every work publication the server received on the work subject on one
connection, decoded through the example's own decoder. -/
private def worksOn (rows : List Trace.TraceRow) (cid : Nat) (subject : String) :
    List TracedWork :=
  (inboundOn rows cid subject).filterMap fun publication =>
    match Json.parse publication.body with
    | .ok json =>
      match JetStreamDlq.Work.ofJson? json with
      | .ok work => some { publication, work }
      | .error _ => none
    | .error _ => none

/-- The one traced work publication equal to `work`. -/
private def selectWork (works : List TracedWork) (work : JetStreamDlq.Work)
    (label : String) (cid : Nat) : Except String TracedWork := do
  match works.filter (fun traced => traced.work == work) with
  | [traced] => pure traced
  | [] =>
    throw s!"the broker trace shows no {label} work publication matching {repr work} on \
        connection {cid}"
  | found =>
    throw s!"the broker trace shows {found.length} {label} work publications matching \
        {repr work} on connection {cid}, expected exactly one"

/-- One traced delivery of the working consumer, with its acknowledgement
address and the work its payload carries. -/
private structure TracedDelivery where
  /-- The traced outbound message. -/
  publication : Trace.Publication
  /-- The delivery's decoded acknowledgement address. -/
  address : AckAddress
  /-- The delivery's parsed work payload. -/
  work : JetStreamDlq.Work

/-- Every outbound delivery on one connection whose reply is an acknowledgement
address, with its decoded address; no stream or consumer filter is applied yet
so a wrong reply is reported rather than hidden. -/
private def deliveries (rows : List Trace.TraceRow) (cid : Nat) :
    List (Trace.Publication × AckAddress) :=
  (onConnection rows cid).filterMap fun publication =>
    (Trace.ackPublication? publication).map fun address => (publication, address)

/-- Every delivery of the working consumer on one connection, with its parsed
payload, refusing a delivery whose raw reply decodes to some other
stream/consumer, to stream sequence zero, or whose payload is not work. -/
private def tracedDeliveries (rows : List Trace.TraceRow) (cid : Nat) :
    Except String (List TracedDelivery) := do
  (deliveries rows cid).mapM fun (publication, address) => do
    if address.stream != JetStreamDlq.dlqStreamName
        || address.consumer != workingConsumerName then
      throw s!"the broker trace shows a delivery whose raw reply \
          {repr (publication.reply.getD "")} decodes to {address.stream}/{address.consumer}, \
          not {JetStreamDlq.dlqStreamName}/{workingConsumerName}"
    if address.streamSeq == 0 then
      throw s!"the delivery's raw reply {repr (publication.reply.getD "")} decodes to stream \
          sequence 0, not a delivered message's stream sequence"
    let json ←
      match Json.parse publication.body with
      | .ok json => pure json
      | .error message =>
        throw s!"the delivery on {repr publication.subject} has a traced payload that is not \
            JSON: {message}"
    let work ←
      match JetStreamDlq.Work.ofJson? json with
      | .ok work => pure work
      | .error message =>
        throw s!"the delivery on {repr publication.subject} does not decode as work: {message}"
    pure { publication, address, work }

/-- A safe parse of the traced outbound deliveries of one published work for
setup wait conditions: each pair is the delivery publication and its decoded
address, present only when the raw reply decodes to the working consumer and
the payload decodes to the work. -/
private def decodedWorkingDeliveries (rows : List Trace.TraceRow) (cid : Nat)
    (work : JetStreamDlq.Work) :
    List (Trace.Publication × AckAddress) :=
  (deliveries rows cid).filterMap fun (publication, address) =>
    if address.stream != JetStreamDlq.dlqStreamName
        || address.consumer != workingConsumerName then
      none
    else
      match Json.parse publication.body with
      | .ok json =>
        match JetStreamDlq.Work.ofJson? json with
        | .ok parsed =>
          if parsed == work then some (publication, address) else none
        | .error _ => none
      | .error _ => none

/-- A publication that must appear exactly once on one subject on one
connection, with its complete body equal to `expectedBody`. -/
private def singleBodyProblems (label : String) (rows : List Trace.TraceRow)
    (cid : Nat) (subject expectedBody : String) : List String :=
  match inboundOn rows cid subject with
  | [] =>
    [s!"{label}: the broker trace shows no inbound publication on {repr subject} on connection \
        {cid}, expected one with body {repr expectedBody}"]
  | [entry] =>
    if entry.headerSize.isSome then
      [s!"{label}: the inbound publication on {repr subject} at trace position \
          {entry.ordinal} carries a header block, not the complete body \
          {repr expectedBody}"]
    else if entry.body != expectedBody then
      [s!"{label}: the inbound publication on {repr subject} carries body \
          {repr entry.body}, expected {repr expectedBody}"]
    else []
  | found =>
    [s!"{label}: the broker trace shows {found.length} inbound publications on \
        {repr subject} on connection {cid}, expected exactly one"]

/-- A body on one subject on one connection must appear exactly once as a
complete plain publication. -/
private def exactBodyProblems (label : String) (rows : List Trace.TraceRow)
    (cid : Nat) (subject body : String) : List String :=
  match inboundBodyPubs rows cid subject body with
  | [] =>
    [s!"{label}: the broker trace shows no inbound publication on {repr subject} on \
        connection {cid} with complete body {repr body}"]
  | [entry] =>
    if entry.headerSize.isSome then
      [s!"{label}: the inbound publication on {repr subject} at trace position \
          {entry.ordinal} carries a header block, not the complete body {repr body}"]
    else []
  | found =>
    [s!"{label}: the broker trace shows {found.length} inbound publications on \
        {repr subject} on connection {cid} with body {repr body}, expected exactly one"]

/-- A body on one subject on one connection must appear zero times. -/
private def zeroBodyProblems (label : String) (rows : List Trace.TraceRow)
    (cid : Nat) (subject body : String) : List String :=
  (inboundBodyPubs rows cid subject body).map fun entry =>
    s!"{label}: the broker trace shows an inbound publication on {repr subject} for \
        {repr body} on connection {cid} (trace position {entry.ordinal}), expected none"

/-- No inbound publication may cross one connection. -/
private def connectionPublicationProblems (label : String)
    (rows : List Trace.TraceRow) (cid : Nat) : List String :=
  (inboundPubs rows cid).map fun entry =>
    s!"{label}: the broker trace shows an inbound publication on {repr entry.subject} with \
        body {repr entry.body} on the refused case's connection {cid} (trace position \
        {entry.ordinal}), expected none"

/-- No publication on the dead-letter subject may appear after the recorded
before-case rows. -/
private def deadLetterSinceProblems (label : String)
    (rows : List Trace.TraceRow) (beforeOrdinals : List Nat) : List String :=
  let subject := JetStreamDlq.policyConfig.deadLetter
  (inboundOnAll rows subject).filterMap fun publication =>
    if beforeOrdinals.contains publication.ordinal then none
    else
      some s!"{label}: the broker trace shows a publication on {repr subject} with body \
          {repr publication.body} (trace position {publication.ordinal}), expected none"

/-- The handler invocation count problem for one body or total. -/
private def handlerCountProblems (label : String) (expected observed : Nat) : List String :=
  if observed == expected then []
  else
    [s!"{label}: the handler wrapper ran {observed} times, expected {expected}"]

/-- A clean run must end `.ok .closed` after the caller closes. -/
private def closedEndProblems (label : String) (outcome : RunOutcome) : List String :=
  match outcome with
  | .error error => [s!"{label}: the policy run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"{label}: observed .ok .deadline, expected .ok .closed"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"{label}: observed .ok (.closedWith {repr cause}), expected .ok .closed"]
  | .ok (.error failure) =>
    [s!"{label}: observed .error {repr failure}, expected .ok .closed"]

/-! ## Phase 1: explicit working and dedupe -/

/-- The problems of the explicit working/dedupe phase against the trace
snapshot taken before the next phase. -/
private def explicitWorkingProblems (label : String)
    (rows : List Trace.TraceRow) (cid : Nat) (workSubject : String)
    (firstObserved firstCount secondCount totalCount : Nat)
    (resultReceipts duplicateReceipts deadLetterReceipts : List String)
    (outcome : RunOutcome) : List String :=
  let counterProblems :=
    (if firstObserved == 1 then []
      else
        [s!"{label}: the handler invocation count for the first work after its first \
            delivery was {firstObserved}, expected 1"])
    ++ handlerCountProblems (label ++ " first work") 2 firstCount
    ++ (if secondCount == 0 then []
      else
        [s!"{label}: the handler wrapper ran {secondCount} times for the second same-key \
            work, expected 0; a terminal key recorded by the first work's answer settles the \
            duplicate from the store"])
    ++ handlerCountProblems (label ++ " total") 2 totalCount
  let relationProblems : Except String (List String) := do
    let works := worksOn rows cid workSubject
    if works.length != 2 then
      throw s!"the broker trace shows {works.length} work publications on {repr workSubject} on \
          the service connection, expected the first and second works"
    let tracedFirst ← selectWork works firstWork "first" cid
    let _tracedSecond ← selectWork works secondWork "duplicate" cid
    let allDeliveries ← tracedDeliveries rows cid
    let firstDeliveries := allDeliveries.filter fun delivery => delivery.work == firstWork
    let secondDeliveries := allDeliveries.filter fun delivery => delivery.work == secondWork
    let countProblems :=
      (if firstDeliveries.length == 2 then []
        else
          [s!"the broker trace shows {firstDeliveries.length} deliveries of the first work on \
              connection {cid}, expected the first delivery and its redelivery"])
      ++ (if secondDeliveries.length == 1 then []
        else
          [s!"the broker trace shows {secondDeliveries.length} deliveries of the second \
              same-key work on connection {cid}, expected exactly one"])
    match firstDeliveries, secondDeliveries with
    | [first, redelivery], [second] =>
      let sequenceProblems :=
        (if redelivery.address.streamSeq != first.address.streamSeq then
          [s!"the redelivery's raw reply decodes to stream sequence \
              {redelivery.address.streamSeq}, not the first delivery's \
              {first.address.streamSeq}"]
        else if redelivery.address.delivery <= first.address.delivery then
          [s!"the redelivery's delivery count {redelivery.address.delivery} is not later than \
              the first delivery's {first.address.delivery}"]
        else [])
        ++ (if second.address.streamSeq == first.address.streamSeq then
          [s!"the second work's raw reply decodes to stream sequence \
              {second.address.streamSeq}, the same as the first work's; expected a distinct \
              stream sequence"]
        else [])
      let firstReply := first.publication.reply.getD ""
      let redeliveryReply := redelivery.publication.reply.getD ""
      let secondReply := second.publication.reply.getD ""
      let settlementProblems :=
        exactBodyProblems (label ++ " first delivery") rows cid firstReply
            workingAcknowledgementBody
        ++ zeroBodyProblems (label ++ " first delivery") rows cid firstReply
            acknowledgementBody
        ++ exactBodyProblems (label ++ " redelivery") rows cid redeliveryReply
            acknowledgementBody
        ++ exactBodyProblems (label ++ " second work") rows cid secondReply
            acknowledgementBody
      let expectedResult := JetStreamDlq.resultText tracedFirst.work.body
      let resultProblems :=
        singleBodyProblems (label ++ " result publication") rows cid resultInbox expectedResult
      let orderProblems :=
        let wpiEntries := inboundBodyPubs rows cid firstReply workingAcknowledgementBody
        let ackEntries := inboundBodyPubs rows cid redeliveryReply acknowledgementBody
        let resultEntries := inboundOn rows cid resultInbox
        match wpiEntries, ackEntries, resultEntries with
        | [wpi], [ack], [resultEntry] =>
          (if wpi.ordinal < resultEntry.ordinal then []
            else
              [s!"the first delivery's {workingAcknowledgementBody} at trace position \
                  {wpi.ordinal} does not precede the result publication at trace position \
                  {resultEntry.ordinal}"])
          ++ (if resultEntry.ordinal < ack.ordinal then []
            else
              [s!"the result publication at trace position {resultEntry.ordinal} does not \
                  precede the redelivery's {acknowledgementBody} at trace position \
                  {ack.ordinal}"])
        | _, _, _ => []
      let inboxProblems :=
        (match resultReceipts with
          | [text] =>
            if text == expectedResult then []
            else
              [s!"the observer's inbox {repr resultInbox} received {repr text}, but the \
                  handler's result for the delivered body is {repr expectedResult}"]
          | [] =>
            [s!"the observer's inbox {repr resultInbox} received nothing, although its result \
                publication is traced"]
          | texts =>
            [s!"the observer's inbox {repr resultInbox} received {texts.length} publications, \
                expected exactly one"])
        ++ (if duplicateReceipts.isEmpty then []
          else
            [s!"the observer's inbox {repr duplicateInbox} received {repr duplicateReceipts}, \
                although a duplicate settles from the store with no result"])
        ++ (if deadLetterReceipts.isEmpty then []
          else
            [s!"the observer's dead-letter subscription on \
                {repr JetStreamDlq.policyConfig.deadLetter} received \
                {repr deadLetterReceipts}, although nothing failed in the working phase"])
      let duplicateProblems :=
        let traced := inboundOn rows cid duplicateInbox
        if traced.isEmpty then []
        else
          [s!"the broker trace shows {traced.length} publication(s) on {repr duplicateInbox} on \
              connection {cid}, carrying {repr (traced.map (fun p => p.body))}, although a \
              duplicate settles from the store with no result"]
      let deadLetterProblems :=
        let traced := inboundOnAll rows JetStreamDlq.policyConfig.deadLetter
        if traced.isEmpty then []
        else
          [s!"the broker trace shows {traced.length} publication(s) on \
              {repr JetStreamDlq.policyConfig.deadLetter}, although no delivery failed in the \
              working phase"]
      pure (countProblems ++ sequenceProblems ++ settlementProblems ++ resultProblems
        ++ orderProblems ++ inboxProblems ++ duplicateProblems ++ deadLetterProblems)
    | _, _ =>
      pure countProblems
  counterProblems
    ++ (match relationProblems with
        | .ok found => found
        | .error message => [message])
    ++ closedEndProblems label outcome

/-- Run the explicit working/dedupe phase on one fresh service client. -/
private def runExplicitWorkingPhase (port : UInt16) (observer : Client)
    (resultSub duplicateSub deadLetterSub : TransportBridge.Subscription) :
    IO (List String) := do
  let label := "Policy.run explicit working/dedupe"
  let client ← startClient port "jdp4-working-service"
  try
    let deliverySubject ← requiredDeliverySubject workingConsumer workingConsumerName
    let workSubject ← requiredFilterSubject workingConsumer workingConsumerName
    let spec : Service.Spec :=
      { delivery := workingDelivery
        deliverSubject := some deliverySubject
        deliverGroup := workingConsumer.deliver_group }
    let invocations ← InvocationLog.new
    let handlerProblems ← ProblemLog.new
    let policy ← Nats.JetStream.Service.Policy.new JetStreamDlq.policyConfig
    let baseBinding := JetStreamDlq.binding (JetStreamDlq.clientResult client)
    let binding : Service.Binding Client TransportBridge.Subscription ClientError :=
      { baseBinding with
        spec := spec
        handler := fun (message : Nats.Msg) (address : Option AckAddress) => do
          match JetStreamDlq.decodeWork message with
          | .error problem => do
            handlerProblems.record s!"could not decode a delivered work payload: {problem}"
            pure (.settle .term)
          | .ok work => do
            let invocation ← invocations.record work.body
            if work.body == firstWork.body then
              if invocation == 1 then pure (.settle .working)
              else
                pure (.answer resultInbox
                  (JetStreamDlq.resultText work.body).toUTF8 .ack)
            else
              JetStreamDlq.handleDelivery message address }
    let baseline := subscriptionCount (← readTrace) deliverySubject
    let task : RunTask ←
      IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
    let cid ← awaitNewSubscription label deliverySubject baseline
      ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork client workSubject firstWork (some (headersFor dedupeKey))
    awaitTraceWhen (label ++ " first delivery and working")
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | (first, _) :: _ =>
          if (inboundBodyPubs rows cid (first.reply.getD "") workingAcknowledgementBody).isEmpty
          then
            s!"the first delivery is in the trace but its raw reply has no complete \
                {workingAcknowledgementBody}"
          else "waiting for the first delivery and its working settlement"
        | [] => "no outbound delivery of the first work on the service connection")
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | (first, _) :: _ =>
          !(inboundBodyPubs rows cid (first.reply.getD "") workingAcknowledgementBody).isEmpty
        | [] => false)
    let firstSeen ← awaitBodyCount invocations firstWork.body 1
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !firstSeen then
      setupFailure s!"{label}: the first handler invocation did not occur within \
        {traceWaitDeadlineMs} ms"
    let firstInvocationObserved ← invocations.count firstWork.body
    awaitTraceWhen (label ++ " redelivery")
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | first :: second :: _ =>
          if second.2.streamSeq != first.2.streamSeq then
            s!"the redelivery decodes to stream sequence {second.2.streamSeq}, not \
                {first.2.streamSeq}"
          else if second.2.delivery <= first.2.delivery then
            s!"the redelivery's delivery count {second.2.delivery} is not later than \
                {first.2.delivery}"
          else "waiting for the redelivery's handler invocation"
        | _ => "no redelivery of the first work's stream sequence on the service connection")
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | first :: second :: _ =>
          second.2.streamSeq == first.2.streamSeq && second.2.delivery > first.2.delivery
        | _ => false)
    let secondSeen ← awaitBodyCount invocations firstWork.body 2
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !secondSeen then
      setupFailure s!"{label}: the redelivery handler invocation for the first work did not \
        occur within {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " result and redelivery acknowledgement")
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | _ :: redelivery :: _ =>
          let resultSeen := !(inboundOn rows cid resultInbox).isEmpty
          let ackSeen := !(inboundBodyPubs rows cid (redelivery.1.reply.getD "")
            acknowledgementBody).isEmpty
          if resultSeen && ackSeen then ""
          else "expected the result publication and the redelivery's acknowledgement"
        | _ => "no redelivery is in the trace")
      (fun rows =>
        match decodedWorkingDeliveries rows cid firstWork with
        | _ :: redelivery :: _ =>
          !(inboundOn rows cid resultInbox).isEmpty &&
            !(inboundBodyPubs rows cid (redelivery.1.reply.getD "")
                acknowledgementBody).isEmpty
        | _ => false)
    publishWork client workSubject secondWork (some (headersFor dedupeKey))
    awaitTraceWhen (label ++ " same-key duplicate delivery and acknowledgement")
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        match decodedWorkingDeliveries rows cid secondWork with
        | (second, _) :: _ =>
          if (inboundBodyPubs rows cid (second.reply.getD "") acknowledgementBody).isEmpty then
            "the duplicate delivery is in the trace but its raw reply has no complete " ++
              acknowledgementBody
          else "waiting for the duplicate delivery and its acknowledgement"
        | [] => "no outbound delivery of the second same-key work on the service connection")
      (fun rows =>
        match decodedWorkingDeliveries rows cid secondWork with
        | (second, _) :: _ =>
          !(inboundBodyPubs rows cid (second.reply.getD "") acknowledgementBody).isEmpty
        | [] => false)
    flushObserver observer
    let resultReceipts ← awaitReceipts (label ++ " result") resultSub resultInbox
      ((← IO.monoMsNow) + receiptDeadlineMs)
    let duplicateReceipts ← drain duplicateSub
    let deadLetterReceipts ← drain deadLetterSub
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let log ← handlerProblems.value
    if !log.isEmpty then setupFailure s!"{label}: {String.intercalate "; " log}"
    let firstCount ← invocations.count firstWork.body
    let secondCount ← invocations.count secondWork.body
    let totalCount ← invocations.total
    let rows ← readTrace
    return explicitWorkingProblems label rows cid workSubject firstInvocationObserved
      firstCount secondCount totalCount resultReceipts duplicateReceipts deadLetterReceipts
      outcome
  finally
    let _ ← client.close

/-! ## Phase 2: same-run dead-letter accounting control -/

/-- The problems of the dead-letter accounting control against its trace
snapshot. -/
private def deadLetterControlProblems (label : String)
    (rows : List Trace.TraceRow) (cid : Nat) (workSubject : String)
    (controlCount totalCount : Nat)
    (deadLetterReceipts : List String) (outcome : RunOutcome) : List String :=
  let bound := JetStreamDlq.policyConfig.maxAttempts
  let counterProblems :=
    handlerCountProblems (label ++ " control work") bound controlCount
    ++ handlerCountProblems (label ++ " total") bound totalCount
  let relationProblems : Except String (List String) := do
    let works := worksOn rows cid workSubject
    if works.length != 1 then
      throw s!"the broker trace shows {works.length} work publications on {repr workSubject} on \
          the dead-letter control's service connection, expected exactly the failing control work"
    let _tracedWork ← selectWork works controlWork "failing control" cid
    let allDeliveries ← tracedDeliveries rows cid
    let controlDeliveries := allDeliveries.filter fun delivery => delivery.work == controlWork
    let failing := controlDeliveries.filter fun delivery => delivery.address.delivery == bound
    let deliveryProblems :=
      match failing with
      | [_] => []
      | [] =>
        [s!"the broker trace shows no delivery of the failing control work at delivery count \
            {bound} (observed delivery counts are {repr (controlDeliveries.map fun d => d.address.delivery)})"]
      | found =>
        [s!"the broker trace shows {found.length} deliveries of the failing control work at \
            delivery count {bound}, expected exactly one"]
    let letterSubject := JetStreamDlq.policyConfig.deadLetter
    let expectedFailure := JetStreamDlq.failureText controlWork.body
    let expectedAttempts := bound
    let expectedLetter : Nats.JetStream.Service.Policy.DeadLetter :=
      { subject := workSubject, failure := expectedFailure, attempts := expectedAttempts }
    let letterPublications := inboundOn rows cid letterSubject
    let letterProblems :=
      match letterPublications with
      | [] =>
        [s!"the broker trace shows no publication on {repr letterSubject} on connection \
            {cid}, although an exhausted delivery must be published there before it is \
            terminated"]
      | [publication] =>
        if publication.headerSize.isSome then
          [s!"the publication on {repr letterSubject} at trace position \
              {publication.ordinal} carries a header block, not the complete dead-letter \
              payload"]
        else
          match Json.parse publication.body with
          | .error message =>
            [s!"the publication on {repr letterSubject} is not JSON: {message}"]
          | .ok json =>
            match Nats.JetStream.Service.Policy.DeadLetter.ofJson? json with
            | .error message =>
              [s!"the publication on {repr letterSubject} does not decode as a dead letter: \
                  {message}"]
            | .ok letter =>
              (if letter.attempts != expectedAttempts then
                [s!"the dead letter names {letter.attempts} attempts, expected {expectedAttempts}"]
              else [])
              ++ (if letter.subject != workSubject then
                [s!"the dead letter names subject {repr letter.subject}, expected \
                    {repr workSubject}"]
              else [])
              ++ (if letter.failure != expectedFailure then
                [s!"the dead letter's failure is {repr letter.failure}, expected \
                    {repr expectedFailure}"]
              else [])
      | found =>
        [s!"the broker trace shows {found.length} publications on {repr letterSubject} on \
            connection {cid}, expected exactly one"]
    let termProblems :=
      match failing with
      | [delivery] =>
        let reply := delivery.publication.reply.getD ""
        exactBodyProblems (label ++ " exhausted delivery") rows cid reply terminationBody
        ++ (match letterPublications, inboundBodyPubs rows cid reply terminationBody with
          | [letter], [term] =>
            if letter.ordinal < term.ordinal then []
            else
              [s!"the dead-letter publication at trace position {letter.ordinal} does not \
                  precede the {terminationBody} at trace position {term.ordinal} on the \
                  exhausted delivery's raw reply {repr reply}"]
          | _, _ => [])
      | _ => []
    let receiptProblems :=
      match deadLetterReceipts with
      | [text] =>
        match Json.parse text with
        | .error message =>
          [s!"the observer's dead-letter receipt on {repr letterSubject} is not JSON: {message}"]
        | .ok json =>
          match Nats.JetStream.Service.Policy.DeadLetter.ofJson? json with
          | .error message =>
            [s!"the observer's dead-letter receipt on {repr letterSubject} does not decode \
                as a dead letter: {message}"]
          | .ok letter =>
            if letter == expectedLetter then []
            else
              [s!"the observer received the dead letter {repr letter}, expected \
                  {repr expectedLetter}"]
      | [] =>
        [s!"the observer's dead-letter subscription on {repr letterSubject} received \
            nothing, although one dead letter is traced"]
      | texts =>
        [s!"the observer's dead-letter subscription on {repr letterSubject} received \
            {texts.length} publications, expected exactly one"]
    pure (deliveryProblems ++ letterProblems ++ termProblems ++ receiptProblems)
  counterProblems
    ++ (match relationProblems with
        | .ok found => found
        | .error message => [message])
    ++ closedEndProblems label outcome

/-- Run the same-run dead-letter accounting control on a fresh service client
and fresh policy over the same ensured consumer. -/
private def runDeadLetterControlPhase (port : UInt16) (observer : Client)
    (deadLetterSub : TransportBridge.Subscription) : IO (List String) := do
  let label := "Policy.run dead-letter accounting control"
  let client ← startClient port "jdp4-dead-letter-service"
  try
    let deliverySubject ← requiredDeliverySubject workingConsumer workingConsumerName
    let workSubject ← requiredFilterSubject workingConsumer workingConsumerName
    let spec : Service.Spec :=
      { delivery := workingDelivery
        deliverSubject := some deliverySubject
        deliverGroup := workingConsumer.deliver_group }
    let invocations ← InvocationLog.new
    let handlerProblems ← ProblemLog.new
    let policy ← Nats.JetStream.Service.Policy.new JetStreamDlq.policyConfig
    let baseBinding := JetStreamDlq.binding (JetStreamDlq.clientResult client)
    let binding : Service.Binding Client TransportBridge.Subscription ClientError :=
      { baseBinding with
        spec := spec
        handler := fun (message : Nats.Msg) (address : Option AckAddress) => do
          match JetStreamDlq.decodeWork message with
          | .error problem => do
            handlerProblems.record s!"could not decode a delivered work payload: {problem}"
            pure (.settle .term)
          | .ok work => do
            let _ ← invocations.record work.body
            JetStreamDlq.handleDelivery message address }
    let baseline := subscriptionCount (← readTrace) deliverySubject
    let task : RunTask ←
      IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
    let cid ← awaitNewSubscription label deliverySubject baseline
      ((← IO.monoMsNow) + setupDeadlineMs)
    publishWork client workSubject controlWork
    let bound := JetStreamDlq.policyConfig.maxAttempts
    let controlSeen ← awaitBodyCount invocations controlWork.body bound
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
    if !controlSeen then
      setupFailure s!"{label}: the failing control work's handler was not invoked \
        {bound} times within {traceWaitDeadlineMs} ms"
    awaitTraceWhen (label ++ " dead letter and termination")
      ((← IO.monoMsNow) + traceWaitDeadlineMs)
      (fun rows =>
        let deliveries := decodedWorkingDeliveries rows cid controlWork
        match deliveries.find? (fun entry => entry.2.delivery == bound) with
        | some (delivery, _) =>
          let letterSeen := !(inboundOn rows cid JetStreamDlq.policyConfig.deadLetter).isEmpty
          let termSeen := !(inboundBodyPubs rows cid (delivery.reply.getD "") terminationBody).isEmpty
          if letterSeen && termSeen then ""
          else "expected the dead-letter publication and the exhausted delivery's termination"
        | none => "no control delivery at the attempt bound is in the trace")
      (fun rows =>
        let deliveries := decodedWorkingDeliveries rows cid controlWork
        match deliveries.find? (fun entry => entry.2.delivery == bound) with
        | some (delivery, _) =>
          !(inboundOn rows cid JetStreamDlq.policyConfig.deadLetter).isEmpty &&
            !(inboundBodyPubs rows cid (delivery.reply.getD "") terminationBody).isEmpty
        | none => false)
    flushObserver observer
    let deadLetterReceipts ← awaitReceipts (label ++ " dead letter") deadLetterSub
      JetStreamDlq.policyConfig.deadLetter ((← IO.monoMsNow) + receiptDeadlineMs)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let log ← handlerProblems.value
    if !log.isEmpty then setupFailure s!"{label}: {String.intercalate "; " log}"
    let controlCount ← invocations.count controlWork.body
    let totalCount ← invocations.total
    let rows ← readTrace
    return deadLetterControlProblems label rows cid workSubject controlCount totalCount
      deadLetterReceipts outcome
  finally
    let _ ← client.close

/-! ## Phase 3: non-explicit policy refusals -/

/-- The problems of one refusal case's exact typed result. -/
private def refusalResultProblems (label : String) (outcome : RunOutcome) : List String :=
  let expected :=
    s!".error (.invalidConfiguration {repr expectedRefusalMessage})"
  match outcome with
  | .error error =>
    [s!"{label}: the policy run task raised {error}, expected {expected}"]
  | .ok (.error (.invalidConfiguration message)) =>
    if message == expectedRefusalMessage then []
    else
      [s!"{label}: observed .error (.invalidConfiguration {repr message}), expected \
          {expected}"]
  | .ok (.error failure) =>
    [s!"{label}: observed .error {repr failure}, expected {expected}"]
  | .ok (.ok endValue) =>
    [s!"{label}: observed .ok {repr endValue}, expected {expected}"]

/-- The problems of one refusal case: the exact refusal, zero `SUB` on the exact
refused subject, zero handler invocations, no inbound publication on the case
connection and no publication on `policy.dlq` during the case. -/
private def refusalProblems (label : String) (rows : List Trace.TraceRow)
    (refusal : RefusalCase) (cid : Nat) (handlerCount : Nat)
    (beforeOrdinals : List Nat) (outcome : RunOutcome) : List String :=
  let subProblems :=
    ((Trace.subRows rows).filter fun row => row.subject == refusal.subject).map fun row =>
      s!"{label}: the broker trace shows an inbound SUB on the refused delivery subject \
          {repr refusal.subject} on connection {row.cid} (queue {repr row.queue}, sid \
          {row.sid}), expected none"
  refusalResultProblems label outcome
    ++ subProblems
    ++ handlerCountProblems label 0 handlerCount
    ++ connectionPublicationProblems label rows cid
    ++ deadLetterSinceProblems label rows beforeOrdinals

/-- Run one refusal case on its fresh client, closing the client if its
subscription appears in the trace, and return the case's own problems. -/
private def runRefusalCase (port : UInt16) (refusal : RefusalCase) : IO (List String) := do
  let label := s!"Policy.run {refusal.label} refusal"
  let beforeRows ← readTrace
  let beforeCids := connectionIds beforeRows
  let beforeOrdinals := beforeRows.map fun row => row.ordinal
  let client ← startClient port s!"jdp4-refuse-{refusal.label}"
  try
    let counter ← IO.mkRef (0 : Nat)
    let policy ← Nats.JetStream.Service.Policy.new JetStreamDlq.policyConfig
    let baseBinding := JetStreamDlq.binding (JetStreamDlq.clientResult client)
    let binding : Service.Binding Client TransportBridge.Subscription ClientError :=
      { baseBinding with
        spec := refusalSpec refusal
        handler := fun (_ : Nats.Msg) (_ : Option AckAddress) => do
          counter.modify (· + 1)
          pure (.settle .ack) }
    let task : RunTask ←
      IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
    let subCid? ← awaitOutcomeOrRefusedSub label task refusal.subject
      ((← IO.monoMsNow) + refusalDeadlineMs)
    closeClient label client
    let outcome ← awaitRunOutcome label task ((← IO.monoMsNow) + drainDeadlineMs)
    let cid ←
      match subCid? with
      | some cid => pure cid
      | none => awaitNewConnection label beforeCids ((← IO.monoMsNow) + 2000)
    let rows ← readTrace
    let handlerCount ← counter.get
    return refusalProblems label rows refusal cid handlerCount beforeOrdinals outcome
  finally
    let _ ← client.close

/-- Run all three refusal cases and verify the observer received nothing on the
result, duplicate or dead-letter subscriptions during them. -/
private def runRefusalPhase (port : UInt16) (observer : Client)
    (resultSub duplicateSub deadLetterSub : TransportBridge.Subscription) :
    IO (List String) := do
  let mut problems : List String := []
  for refusal in refusalCases do
    let caseProblems ← runRefusalCase port refusal
    problems := problems ++ caseProblems
  flushObserver observer
  let resultReceipts ← drain resultSub
  let duplicateReceipts ← drain duplicateSub
  let deadLetterReceipts ← drain deadLetterSub
  if !resultReceipts.isEmpty then
    problems := problems ++
      [s!"the refusal cases: the observer's result inbox {repr resultInbox} received \
          {repr resultReceipts}, expected none"]
  if !duplicateReceipts.isEmpty then
    problems := problems ++
      [s!"the refusal cases: the observer's duplicate inbox {repr duplicateInbox} received \
          {repr duplicateReceipts}, expected none"]
  if !deadLetterReceipts.isEmpty then
    problems := problems ++
      [s!"the refusal cases: the observer's dead-letter subscription received \
          {repr deadLetterReceipts}, expected none"]
  pure problems

/-! ## The scenario -/

/-- Run the scenario once against the harness's broker and return the process
status: `0` when every assertion holds, `1` when an assertion fails, and `2`
when setup prevented the assertions from running. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jdp4-admin"
    try
      ensureFixture admin
    finally
      let _ ← admin.close
    let observer ← startClient port "jdp4-observer"
    try
      let resultSub ← subscribeOn observer resultInbox
      let duplicateSub ← subscribeOn observer duplicateInbox
      let deadLetterSub ← subscribeOn observer JetStreamDlq.policyConfig.deadLetter
      flushObserver observer
      let mut problems : List String := []
      problems := problems ++ (← runExplicitWorkingPhase port observer
        resultSub duplicateSub deadLetterSub)
      problems := problems ++ (← runDeadLetterControlPhase port observer deadLetterSub)
      problems := problems ++ (← runRefusalPhase port observer
        resultSub duplicateSub deadLetterSub)
      if !problems.isEmpty then
        throw (IO.userError (String.intercalate "; " problems))
      IO.println s!"PASS  {checkName}"
      return 0
    finally
      let _ ← observer.close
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

end JetStreamDlqPolicyBoundaryContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamDlqPolicyBoundaryContract.runScenario args)
