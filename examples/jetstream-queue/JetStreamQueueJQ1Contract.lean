/-
  JQ1: a consumer's `deliver_group` reaches the subscription as its queue
  group, and each published payload is handled exactly once by one of the two
  grouped explicit-ack workers collectively, settled once on the delivery's own
  raw reply; the same consumer without a group keeps the subject-only route as
  an affirmative control.

  Actor: a caller that starts two independent LeanIn workers through
  `Nats.JetStream.Runtime.Push.run` for the queue example's explicit-ack push
  consumer, with `ConsumerConfig.deliver_group = some "s2-workers"`, then
  publishes a finite, uniquely tagged batch; the same caller runs a no-group
  control against a second fresh broker.

  Boundary: the caller's public `Push.run` use with real LeanIn `Push.Ops`,
  observed at the broker's `-DV` SUB, delivery and PUB trace and at the
  caller-supplied handler effects.

  Given: stream `QUEUE`, work subject `queue.work`, delivery subject
  `queue.deliver`, durable push consumer `queue-worker`, and explicit
  acknowledgements.  The grouped phase names `s2-workers`; the control phase
  names no group and runs against its own fresh broker and store, because the
  durable consumer's definition is reused once it exists.

  When: after both worker subscriptions are established in a phase, the caller
  publishes the batch on `queue.work`.

  Then: the parsed SUB records on the worker connections name
  `queue.deliver`; in the grouped phase their queue field is exactly
  `s2-workers`, and in the control phase it is absent.  For every published
  payload, exactly one broker delivery appears on one worker connection with
  that payload as its body, exactly one handler invocation records that
  payload from that same worker with the delivery's raw reply, and exactly one
  inbound `PUB` with the complete body `+ACK` appears on that delivery's exact
  raw reply subject from that same connection.  The control phase is run and
  evaluated before the grouped phase's assertions, so its affirmative result
  does not depend on the grouped predicate.

  The two brokers are supplied by `scripts/test.sh`, each with its own
  temporary store and a kernel-chosen loopback port; the driver reads each
  broker's trace.  Readiness is the traced SUB on the delivery subject plus a
  successful post-subscribe `Ops.flush`, never the worker's startup output and
  never the queue field.  The acknowledgement wait is the queue example's
  explicit 30 seconds while the wait for the batch's settlements is bounded
  well below it.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push
import Lean.Data.Json

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime
open Std
open Std.Async

namespace JetStreamQueueJQ1Contract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "JQ1 jetstream queue (grouped push): each queued payload is handled exactly once by one of the two explicit-ack workers named by the consumer's deliver group, which collectively receive the batch and settle each payload once on its delivery's own raw reply, while the same consumer without a group keeps the subject-only route"

/-- The stream the example stores work on. -/
private def streamName : String := "QUEUE"

/-- The subject the batch is published on. -/
private def workSubject : String := "queue.work"

/-- The subject the consumer's deliveries arrive on. -/
private def deliverySubject : String := "queue.deliver"

/-- The durable push consumer's name. -/
private def consumerName : String := "queue-worker"

/-- The queue group the grouped phase's consumer names. -/
private def groupName : String := "s2-workers"

/-- The acknowledgement command the push runtime publishes for `.ack`. -/
private def acknowledgement : String := "+ACK"

/-- The payloads the caller publishes, distinct and plain printable ASCII so
each survives the JSON payload trace unchanged. -/
private def payloads : List String :=
  ["jq1-work-01", "jq1-work-02", "jq1-work-03", "jq1-work-04", "jq1-work-05", "jq1-work-06"]

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-! ## The consumer, its settings and the runtime's operations -/

/-- The stream the example stores work on: unlimited limits retention with file
storage, so the stream and the durable consumer keep their state for as long as
the broker's store directory does. -/
private def queueStream : StreamConfig where
  name := streamName
  subjects := #[workSubject]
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

/-- The durable explicit-ack push consumer, with the group the phase names. -/
private def queueConsumer (group : Option String) : ConsumerConfig where
  name := some consumerName
  durable_name := some consumerName
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some workSubject
  deliver_subject := some deliverySubject
  deliver_group := group
  max_ack_pending := none
  max_waiting := none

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

/-- The push configuration a consumer's settings describe.  The group is the
consumer's own `deliver_group` value, copied rather than retyped. -/
private def pushConfigOf (consumer : ConsumerConfig) : Push.Config :=
  { delivery :=
      { ackPolicy := consumer.ack_policy
        ackWait := ackWaitMs consumer
        maxDeliver := boundOf consumer.max_deliver
        maxAckPending := boundOf consumer.max_ack_pending }
    subject := consumer.deliver_subject.getD deliverySubject
    deliverGroup := consumer.deliver_group }

/-- The acknowledgement body a settlement command publishes. -/
private def acknowledgementBody : Delivery.Settlement → Nats.Wire.Bytes
  | .ack => Ack.AckKind.body .ack
  | .nak _ => Ack.AckKind.body .nak
  | .working _ => Ack.AckKind.body .inProgress
  | .term => Ack.AckKind.body .term

/-- The transport operations the push runtime drives: real LeanIn subscription,
reading, flushing and settlement, with the queue-aware route for a named
group.  The monotonic clock is the one input fixed to zero, so no
acknowledgement wait expires during the run. -/
private def pushOps : Push.Ops Client Subscription ClientError where
  subscribe := fun client subject => client.subscribe subject
  subscribeWithQueue := fun client subject group =>
    match group with
    | none => client.subscribe subject
    | some queueGroup => client.subscribeWithQueue subject queueGroup
  unsubscribe := fun client subscription => client.unsubscribe subscription
  next := fun subscription => Subscription.next subscription
  settle := fun client subject settlement =>
    client.publish subject (acknowledgementBody settlement)
  nowMs := pure 0
  flush := fun client timeoutMs => client.flush timeoutMs
  errorMessage := fun error => error.message

/-! ## The broker's protocol trace -/

/-- One trace line, with its position in the trace, the connection id the
server named it by, and the protocol text after that id. -/
private structure TraceRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection id the line names. -/
  cid : Nat
  /-- The protocol text after the connection id and, once present, the tag. -/
  text : String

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

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The trace lines of one connection, in the order that connection emitted
them. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced `SUB`, with the connection that issued it. -/
private structure SubRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the subscription was made on. -/
  cid : Nat
  /-- The subject claimed. -/
  subject : String
  /-- The queue group, when the subscription names one. -/
  queue : Option String
  /-- The subscription id the session allocated. -/
  sid : String

/-- The `SUB` a trace row records, when it records one.  The protocol form is
`[SUB <subject> <sid>]` without a group and `[SUB <subject> <group> <sid>]`
with one. -/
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

/-- Every parsed `SUB` the trace records. -/
private def allSubRows (rows : List TraceRow) : List SubRow :=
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

/-- The decoded body of a trace payload array. -/
private def payloadOf (inner : String) : Option String :=
  match Json.parse inner with
  | .ok json =>
    match json.getArr? with
    | .ok array =>
      match array[0]? with
      | some first => first.getStr?.toOption
      | none => none
    | .error _ => none
  | .error _ => none

/-- The next inbound payload line after `rows`, skipping unrelated lines on the
same connection but stopping at another inbound publication. -/
private partial def nextInboundPayload? : List TraceRow → Option String
  | [] => none
  | row :: rest =>
    match inboundPublication? row.text with
    | some _ => none
    | none =>
      match row.text.dropPrefix? "<<- MSG_PAYLOAD: " with
      | some inner => payloadOf inner.toString
      | none => nextInboundPayload? rest

/-- The next outbound payload line after `rows`, skipping unrelated lines on
the same connection but stopping at another outbound message. -/
private partial def nextOutboundPayload? : List TraceRow → Option String
  | [] => none
  | row :: rest =>
    match outboundMessage? row.text with
    | some _ => none
    | none =>
      match row.text.dropPrefix? "->> MSG_PAYLOAD: " with
      | some inner => payloadOf inner.toString
      | none => nextOutboundPayload? rest

/-- One inbound publication, with its trace position, connection and the body
the line after it recorded. -/
private structure InboundEntry where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication was received on. -/
  cid : Nat
  /-- The publication's fields. -/
  publication : InboundPublication
  /-- The body the following payload line recorded, when it recorded one. -/
  body : Option String

/-- Every inbound publication the trace records, paired with the payload row
that follows it on the same connection. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          { ordinal := header.ordinal, cid, publication,
            body := nextInboundPayload? rest } :: collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- One broker delivery: the outbound message an acknowledgement reply and the
payload row that followed it on that connection. -/
private structure DeliveryRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the delivery was sent on. -/
  cid : Nat
  /-- The message's subject. -/
  subject : String
  /-- The receiving subscription's sid. -/
  sid : String
  /-- The exact raw acknowledgement reply subject. -/
  reply : String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes. -/
  totalSize : Nat
  /-- The payload row's decoded body, when it recorded one. -/
  body : Option String

/-- Every outbound message carrying a reply subject, paired with the payload
row that followed it on the same connection.  A message without a reply is
not a delivery with an acknowledgement address and is not collected. -/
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
              body := nextOutboundPayload? rest } :: collect rest
          | none => collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace (path : String) : IO (List TraceRow) := do
  traceRows <$> IO.FS.readFile path

/-! ## The consumer's administration -/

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

/-- Ensure the `QUEUE` stream exists: `STREAM.INFO` decides, and only the
server's 404 creates. -/
private def ensureStream (client : Client) : IO Unit := do
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => throw (IO.userError message)
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message => throw (IO.userError s!"could not decode the QUEUE stream info: {message}")
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        throw (IO.userError s!"the QUEUE stream info failed: {describe apiError}")
      let create ←
        match Api.Stream.CreateRequest.make? streamName queueStream with
        | .ok create => pure create
        | .error message => throw (IO.userError message)
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => throw (IO.userError message)
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message => throw (IO.userError s!"could not decode the QUEUE stream creation: {message}")
        | .ok (.ok _) => pure ()
        | .ok (.error createError) =>
          throw (IO.userError s!"could not create the QUEUE stream: {describe createError}")

/-- Ensure the durable push consumer exists with this phase's group:
`CONSUMER.INFO` decides and only a 404 creates, so an existing store's
definition is reused rather than replaced. -/
private def ensureConsumer (client : Client) (group : Option String) : IO Unit := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => throw (IO.userError message)
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      throw (IO.userError s!"could not decode the {consumerName} consumer info: {message}")
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        throw (IO.userError s!"the {consumerName} consumer info failed: {describe apiError}")
      let create ←
        match Api.Consumer.CreateRequest.make? streamName consumerName streamName
            (queueConsumer group) with
        | .ok create => pure create
        | .error message => throw (IO.userError message)
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => throw (IO.userError message)
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          throw (IO.userError s!"could not decode the {consumerName} consumer creation: {message}")
        | .ok (.ok _) => pure ()
        | .ok (.error createError) =>
          throw (IO.userError s!"could not create the {consumerName} consumer: {describe createError}")

/-! ## The workers and their handler effects -/

/-- One handler's observation: which worker handled which payload, and the raw
reply subject the delivery carried. -/
private structure HandlerRecord where
  /-- The worker index the handler belongs to. -/
  worker : Nat
  /-- The decoded payload. -/
  payload : String
  /-- The delivery's raw reply subject, when the message carried one. -/
  reply : Option String

/-- The handler for one worker: record the delivery and accept it. -/
private def handlerFor (worker : Nat) (records : Std.Mutex (List HandlerRecord)) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message _address => do
    let payload :=
      match Nats.Wire.viewText? message.payload with
      | some text => text
      | none => s!"<{message.payload.toByteArray.size} non-text bytes>"
    let reply := message.reply.bind fun view => Nats.Wire.viewText? view
    records.atomically do
      let current ← get
      set (current ++ [{ worker := worker, payload := payload, reply := reply }] :
        List HandlerRecord)
    pure .ack

/-- A push-loop failure in words. -/
private def describeFailure : Push.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address, so no settlement could be published"

/-- The background task a worker's `Push.run` runs in. -/
private abbrev RunTask := Task (Except IO.Error (Except (Push.Failure ClientError) Unit))

/-- The worker task's failure, when it has finished. -/
private def workerFailure? (task : RunTask) : IO (Option String) := do
  if ← IO.hasFinished task then
    match ← IO.wait task with
    | .ok (.ok ()) => pure none
    | .ok (.error failure) => pure (some (describeFailure failure))
    | .error error => pure (some s!"the push worker raised: {error}")
  else
    pure none

/-- Connect a LeanIn client to the broker. -/
private def startClient (port : UInt16) : IO Client := do
  match ← TransportBridge.start { host := "127.0.0.1", port } with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"could not connect to nats://127.0.0.1:{port}: {error.message}")

/-- Wait until a worker's traced `SUB` on the delivery subject appears on a
connection not already claimed, then report that connection.  Readiness is the
SUB itself and never its queue field. -/
private partial def awaitSubscription (tracePath : String) (taken : List Nat)
    (task : RunTask) (deadline : Nat) : IO Nat := do
  let rows ← readTrace tracePath
  let candidates := (allSubRows rows).filter fun sub =>
    sub.subject == deliverySubject && !taken.contains sub.cid
  match candidates with
  | [sub] => pure sub.cid
  | [] =>
    match ← workerFailure? task with
    | some failure =>
      throw (IO.userError
        s!"the push worker failed before its subscription appeared: {failure}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the broker trace shows no SUB on {repr deliverySubject} within the deadline")
      sleepMillis 20
      awaitSubscription tracePath taken task deadline
  | subs =>
    throw (IO.userError
      s!"the broker trace shows {subs.length} new SUBs on {repr deliverySubject}, expected one")

/-- Start the workers one at a time: each subscription is observed before the
next worker connects, so a worker index binds to exactly one broker
connection; each worker's post-subscribe flush is then confirmed before the
batch is published. -/
private partial def startWorkers (tracePath : String) (port : UInt16)
    (config : Push.Config) (records : Std.Mutex (List HandlerRecord))
    (clientsRef : IO.Ref (List Client)) (tasksRef : IO.Ref (List RunTask))
    (cidsRef : IO.Ref (List Nat)) (remaining : Nat) : IO Unit := do
  match remaining with
  | 0 => pure ()
  | n + 1 =>
    let cids ← cidsRef.get
    let client ← startClient port
    clientsRef.modify fun clients => client :: clients
    let task ← IO.asTask (Push.run pushOps client config (handlerFor cids.length records))
    tasksRef.modify fun tasks => task :: tasks
    let cid ← awaitSubscription tracePath cids task ((← IO.monoMsNow) + 15000)
    match ← client.flush 5000 with
    | .error error =>
      throw (IO.userError
        s!"the post-subscribe flush on {repr config.subject} was refused: {error.message}")
    | .ok () => pure ()
    match ← workerFailure? task with
    | some failure =>
      throw (IO.userError
        s!"the push worker failed before the batch was published: {failure}")
    | none => pure ()
    cidsRef.modify fun cids => cids ++ [cid]
    startWorkers tracePath port config records clientsRef tasksRef cidsRef n

/-! ## Waiting for the batch's settlements -/

/-- The counts the wait watches and whether every published payload already has
a delivery, a handler invocation and a settlement on that delivery's reply. -/
private structure SettlementSnapshot where
  /-- Deliveries on the worker connections. -/
  deliveries : Nat
  /-- Handler invocations. -/
  handlers : Nat
  /-- `+ACK` publications on the worker connections. -/
  acks : Nat
  /-- Whether every payload already has its delivery, handler and settlement. -/
  satisfied : Bool
  deriving Repr, DecidableEq, BEq

/-- One reading of the trace and the handler records. -/
private def settlementSnapshot (tracePath : String)
    (records : Std.Mutex (List HandlerRecord)) (workerCids : List Nat)
    (batch : List String) : IO SettlementSnapshot := do
  let rows ← readTrace tracePath
  let deliveries := (deliveryRows rows).filter fun delivery => workerCids.contains delivery.cid
  let acks := (inboundEntries rows).filter fun entry =>
    workerCids.contains entry.cid && entry.body == some acknowledgement
  let handlers ← records.atomically do get
  let satisfied := batch.all fun payload =>
    let payloadDeliveries := deliveries.filter fun delivery => delivery.body == some payload
    let payloadHandlers := handlers.filter fun handler => handler.payload == payload
    !payloadDeliveries.isEmpty && !payloadHandlers.isEmpty &&
      payloadDeliveries.all fun delivery =>
        acks.any fun ack => ack.publication.subject == delivery.reply && ack.cid == delivery.cid
  pure
    { deliveries := deliveries.length
      handlers := handlers.length
      acks := acks.length
      satisfied }

/-- Poll until the batch's settlements are present and the counts have been
unchanged for four readings, or the deadline passes. -/
private partial def awaitSettlementLoop (tracePath : String)
    (records : Std.Mutex (List HandlerRecord)) (workerCids : List Nat)
    (batch : List String) (deadline : Nat) (previous : Option SettlementSnapshot)
    (stable : Nat) : IO Unit := do
  let snapshot ← settlementSnapshot tracePath records workerCids batch
  let stable :=
    match previous with
    | some earlier => if earlier == snapshot && snapshot.satisfied then stable + 1 else 0
    | none => 0
  if snapshot.satisfied && stable ≥ 4 then return ()
  if (← IO.monoMsNow) ≥ deadline then return ()
  sleepMillis 50
  awaitSettlementLoop tracePath records workerCids batch deadline (some snapshot) stable

/-- Wait a bounded time, well inside the consumer's 30-second acknowledgement
wait, for the batch's deliveries, handlers and settlements. -/
private def awaitSettlement (tracePath : String)
    (records : Std.Mutex (List HandlerRecord)) (workerCids : List Nat)
    (batch : List String) : IO Unit := do
  awaitSettlementLoop tracePath records workerCids batch ((← IO.monoMsNow) + 8000) none 0

/-- Every worker failure observed so far. -/
private def collectFailures (tasksRef : IO.Ref (List RunTask)) : IO (List String) := do
  let tasks ← tasksRef.get
  let mut failures : List String := []
  for task in tasks do
    match ← workerFailure? task with
    | some failure => failures := failure :: failures
    | none => pure ()
  pure failures

/-! ## One phase -/

/-- What one phase observed. -/
private structure PhaseObservation where
  /-- The phase's name for its report. -/
  label : String
  /-- The worker connections, in worker-index order. -/
  workerCids : List Nat
  /-- Every parsed `SUB` in the phase's trace. -/
  subs : List SubRow
  /-- Every delivery with a reply subject. -/
  deliveries : List DeliveryRow
  /-- Every handler invocation. -/
  handlers : List HandlerRecord
  /-- Every inbound `+ACK`. -/
  acks : List InboundEntry
  /-- Worker failures observed before the batch's settlements were read. -/
  runFailures : List String
  /-- A setup failure, when the phase never reached its assertions. -/
  setupError : Option String

/-- Run one phase against its own fresh broker: ensure the stream and the
durable consumer with this phase's group, start the workers, publish the
batch, wait for its settlements, and read the trace and handler records.
Setup failures are returned rather than thrown, so the other phase still
runs. -/
private def runPhase (label : String) (port : UInt16) (tracePath : String)
    (group : Option String) (workerCount : Nat) (batch : List String) :
    IO PhaseObservation := do
  let records ← Std.Mutex.new ([] : List HandlerRecord)
  let clientsRef ← IO.mkRef ([] : List Client)
  let tasksRef ← IO.mkRef ([] : List RunTask)
  let cidsRef ← IO.mkRef ([] : List Nat)
  let consumer := queueConsumer group
  let config := pushConfigOf consumer
  try
    let admin ← startClient port
    clientsRef.modify fun clients => admin :: clients
    ensureStream admin
    ensureConsumer admin group
    startWorkers tracePath port config records clientsRef tasksRef cidsRef workerCount
    let workerCids ← cidsRef.get
    for payload in batch do
      match ← admin.publish workSubject payload.toUTF8 with
      | .error error =>
        throw (IO.userError
          s!"the batch publication of {repr payload} was refused: {error.message}")
      | .ok () => pure ()
    match ← admin.flush 5000 with
    | .error error =>
      throw (IO.userError s!"the flush after the batch was refused: {error.message}")
    | .ok () => pure ()
    awaitSettlement tracePath records workerCids batch
    let rows ← readTrace tracePath
    let handlers ← records.atomically do get
    let runFailures ← collectFailures tasksRef
    pure
      { label
        workerCids
        subs := allSubRows rows
        deliveries := deliveryRows rows
        handlers
        acks := (inboundEntries rows).filter fun entry =>
          entry.body == some acknowledgement
        runFailures
        setupError := none }
  catch error =>
    let workerCids ← cidsRef.get
    let handlers ← records.atomically do get
    pure
      { label
        workerCids
        subs := []
        deliveries := []
        handlers
        acks := []
        runFailures := []
        setupError := some (toString error) }
  finally
    for client in (← clientsRef.get) do
      let _ ← client.close

/-! ## The phase's assertions -/

/-- The worker index a connection belongs to, from the order the subscriptions
were observed. -/
private def workerIndexOf (cids : List Nat) (cid : Nat) : Option Nat :=
  let rec go (index : Nat) : List Nat → Option Nat
    | [] => none
    | head :: rest => if head == cid then some index else go (index + 1) rest
  go 0 cids

/-- A group in words for a report. -/
private def groupText : Option String → String
  | some group => s!"{repr group}"
  | none => "no queue group"

/-- The problems one phase's observations raise.  Both phases use the same
detector; only the expected queue field differs. -/
private def phaseProblems (observation : PhaseObservation) (expectedGroup : Option String)
    (workerCount : Nat) (batch : List String) : List String :=
  let deliverySubs := observation.subs.filter fun sub => sub.subject == deliverySubject
  let subCountProblems : List String :=
    if deliverySubs.length == workerCount then []
    else
      [s!"the broker trace shows {deliverySubs.length} SUBs on {repr deliverySubject}, expected \
          {workerCount} from the workers"]
  let straySubProblems : List String :=
    deliverySubs.filterMap fun sub =>
      if observation.workerCids.contains sub.cid then none
      else
        some s!"a SUB on {repr deliverySubject} was made on connection {sub.cid}, which is not a \
            worker connection ({repr observation.workerCids})"
  let workerSubProblems : List String :=
    observation.workerCids.flatMap fun cid =>
      let subs := deliverySubs.filter fun sub => sub.cid == cid
      match subs with
      | [sub] =>
        if sub.queue == expectedGroup then []
        else
          [s!"the SUB on worker connection {cid} names queue field {groupText sub.queue}; \
              expected {groupText expectedGroup}"]
      | [] =>
        [s!"worker connection {cid} made no SUB on {repr deliverySubject}"]
      | subs =>
        [s!"worker connection {cid} made {subs.length} SUBs on {repr deliverySubject}, \
            expected one"]
  let payloadProblems : List String :=
    batch.flatMap fun payload =>
      let deliveries := observation.deliveries.filter fun delivery =>
        delivery.body == some payload
      match deliveries with
      | [] =>
        [s!"the broker trace shows no delivery of {repr payload} on the worker connections"]
      | [delivery] =>
        let bodyProblems : List String :=
          if delivery.headerSize.isSome then
            [s!"the delivery of {repr payload} carries a header block, not the published body"]
          else if delivery.totalSize != payload.toUTF8.size then
            [s!"the delivery of {repr payload} declares {delivery.totalSize} bytes but the payload \
                is {payload.toUTF8.size} bytes"]
          else []
        let addressProblems : List String :=
          match Ack.AckAddress.parse delivery.reply with
          | .ok address =>
            if address.stream == streamName && address.consumer == consumerName then []
            else
              [s!"the delivery of {repr payload} carries reply {repr delivery.reply}, which \
                  decodes to {repr address.stream}/{repr address.consumer}, not \
                  {repr streamName}/{repr consumerName}"]
          | .error message =>
            [s!"the delivery of {repr payload} carries reply {repr delivery.reply}, which is not an \
                acknowledgement subject: {message}"]
        let handlerProblems : List String :=
          match observation.handlers.filter fun handler => handler.payload == payload with
          | [handler] =>
            let workerProblems : List String :=
              match workerIndexOf observation.workerCids delivery.cid with
              | some index =>
                if handler.worker == index then []
                else
                  [s!"{repr payload} was delivered on worker connection {delivery.cid} (worker \
                      {index}) but handled by worker {handler.worker}"]
              | none =>
                [s!"{repr payload} was delivered on connection {delivery.cid}, which is not one of \
                    the worker connections {repr observation.workerCids}"]
            let replyProblems : List String :=
              if handler.reply == some delivery.reply then []
              else
                [s!"the handler for {repr payload} observed the reply \
                    {repr handler.reply}, not the delivery's raw reply {repr delivery.reply}"]
            workerProblems ++ replyProblems
          | [] =>
            [s!"no handler invocation recorded {repr payload}"]
          | handlers =>
            [s!"{handlers.length} handler invocations recorded {repr payload}, expected exactly one"]
        let settleProblems : List String :=
          let settling := observation.acks.filter fun ack =>
            ack.publication.subject == delivery.reply
              && ack.body == some acknowledgement && ack.cid == delivery.cid
          match settling with
          | [ack] =>
            if ack.publication.headerSize.isNone
                && ack.publication.totalSize == acknowledgement.toUTF8.size then []
            else
              [s!"the inbound publication on {repr delivery.reply} declares \
                  {ack.publication.totalSize} bytes, not the complete \
                  {acknowledgement.toUTF8.size}-byte {acknowledgement} body"]
          | [] =>
            [s!"the broker trace shows no inbound PUB with the complete body {acknowledgement} on \
                the delivery's own reply subject {repr delivery.reply} from connection \
                {delivery.cid}"]
          | acks =>
            [s!"the broker trace shows {acks.length} inbound PUBs with body {acknowledgement} on \
                {repr delivery.reply} from connection {delivery.cid}, expected exactly one"]
        bodyProblems ++ addressProblems ++ handlerProblems ++ settleProblems
      | deliveries =>
        [s!"the broker trace shows {deliveries.length} deliveries of {repr payload}, expected \
            exactly one"]
  let unknownHandlerProblems : List String :=
    (observation.handlers.filter fun handler => !batch.contains handler.payload).map fun handler =>
      s!"a handler recorded the payload {repr handler.payload}, which is not in the published batch"
  let unknownDeliveryProblems : List String :=
    (observation.deliveries.filter fun delivery => !batch.contains (delivery.body.getD "")).map
      fun delivery =>
        s!"the broker trace shows a delivery of {repr delivery.body} on connection {delivery.cid}, \
            which is not in the published batch"
  let runFailureProblems : List String :=
    observation.runFailures.map fun failure => s!"a worker run failed: {failure}"
  subCountProblems ++ straySubProblems ++ workerSubProblems ++ payloadProblems
    ++ unknownHandlerProblems ++ unknownDeliveryProblems ++ runFailureProblems

/-- One phase's report line and any problems. -/
private def reportPhase (observation : PhaseObservation) (problems : List String) : IO Unit := do
  let verdict := if problems.isEmpty then "PASS" else "FAIL"
  IO.println s!"JQ1 {observation.label}: {verdict}"
  IO.println s!"      worker connections {repr observation.workerCids}; deliveries \
    {observation.deliveries.length}; handler invocations {observation.handlers.length}; \
    {acknowledgement} publications {observation.acks.length}"
  for failure in observation.runFailures do
    IO.println s!"      a worker failed: {failure}"
  for problem in problems do
    IO.println s!"      {problem}"

/-- The problems a phase raises, including a setup failure that never reached
the assertions. -/
private def problemsOf (observation : PhaseObservation) (expectedGroup : Option String)
    (workerCount : Nat) (batch : List String) : List String :=
  match observation.setupError with
  | some error => [s!"the {observation.label} phase could not be run: {error}"]
  | none => phaseProblems observation expectedGroup workerCount batch

/-! ## The entry point -/

/-- Parse the harness's four arguments: the grouped broker's port and trace
path, then the control broker's. -/
private def endpoints (args : List String) : IO (UInt16 × String × UInt16 × String) := do
  match args with
  | [groupedPort, groupedTrace, controlPort, controlTrace] =>
    let portOf (text : String) : IO UInt16 :=
      match text.toNat? with
      | some port => pure port.toUInt16
      | none => throw (IO.userError s!"not a broker port: {repr text}")
    pure (← portOf groupedPort, groupedTrace, ← portOf controlPort, controlTrace)
  | _ =>
    throw (IO.userError
      "expected four arguments: grouped port, grouped trace path, control port, control trace \
        path (scripts/test.sh JQ1 supplies them)")

/-- Run both phases and evaluate the control first, so its affirmative result
does not depend on the grouped predicate. -/
private def runScenario (args : List String) : IO UInt32 := do
  let (groupedPort, groupedTrace, controlPort, controlTrace) ← endpoints args
  let groupedConsumer := queueConsumer (some groupName)
  let controlConsumer := queueConsumer none
  let grouped ←
    runPhase "grouped (queue group s2-workers, two workers)" groupedPort groupedTrace
      groupedConsumer.deliver_group 2 payloads
  let control ←
    runPhase "control (no queue group, one worker)" controlPort controlTrace
      controlConsumer.deliver_group 1 payloads
  let controlProblems :=
    problemsOf control controlConsumer.deliver_group 1 payloads
  let groupedProblems :=
    problemsOf grouped groupedConsumer.deliver_group 2 payloads
  reportPhase control controlProblems
  reportPhase grouped groupedProblems
  let problems := controlProblems ++ groupedProblems
  if problems.isEmpty then
    IO.println s!"PASS  {checkName}"
    return 0
  else
    IO.println s!"FAIL  {checkName}"
    return 1

end JetStreamQueueJQ1Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamQueueJQ1Contract.runScenario args)
