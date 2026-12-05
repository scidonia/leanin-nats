/-
  JDP1: a duplicate delivery carrying the same `Idempotency-Key` is settled from
  the policy store without a second handler invocation and without a second
  result.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.Policy.run` in-process against the harness's
  real `nats-server` on the `DLQ` stream.

  Boundary: `Policy.run`'s public entry point and its
  `IO (Except (Service.Failure ClientError) Service.End)` result; the driver's
  own handler-invocation counter and its observer client's inbox subscriptions
  (a second real connection, because the core's CONNECT sets `echo:false`); the
  broker's `-DV` trace.  `Store.size` is not consulted here, and no private
  policy or runtime state is inspected.

  Given: a fresh broker with a temporary store; the `DLQ` stream and the
  durable push consumer `dlq-worker` ensured on a setup client through the
  example's own administration helpers; one observer client and one service
  client; two work items published on the example's work subject, each an
  encoded `Work` with a distinct body and its own inbox, each carrying the
  `Idempotency-Key` header the example reads as its dedupe key and the same key
  value, no `Nats-Msg-Id` header, and no `fail` member; the policy is
  `JetStreamDlq.policyConfig` unchanged.

  When: the driver subscribes both inboxes on the observer and flushes once;
  builds the policy and starts `Policy.run` over the example's binding with its
  handler replaced by a counted wrapper around `JetStreamDlq.handleDelivery`;
  waits within a bound for the trace's subscription on the consumer's delivery
  subject; publishes the first item and waits within a bound until one
  acknowledgement is traced; publishes the second item and waits until a second
  distinct acknowledged stream sequence is traced; closes the service client;
  awaits the run.

  Then: the wrapper's counter is exactly one; the trace shows exactly two
  deliveries whose raw replies decode to `DLQ`/`dlq-worker` with two distinct
  stream sequences, one per published item; each of those deliveries has
  exactly one complete `+ACK` on its own raw reply; the first item's inbox
  received exactly one publication carrying `JetStreamDlq.resultText` of the
  body the trace shows it published; the duplicate item's inbox received no
  publication, and the trace shows none either; and the run ends
  `.ok .closed` after the driver's close.

  Run it through `scripts/test.sh duplicate`, which starts the isolated broker
  and passes its port in `NATS_JETSTREAM_DLQ_PORT` and its trace's path in
  `NATS_JETSTREAM_DLQ_BROKER_LOG`.
-/
import JetStreamDlqSupport
import JetStreamDlqTransport
import JetStreamDlqWorker
import JetStreamDlqTrace
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Service.Policy

namespace JetStreamDlqDuplicateContract

open Lean
open Nats
open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Service
open JetStreamDlq

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream dlq duplicate: a second delivery carrying the same Idempotency-Key settles from the policy store with no second handler invocation and no second result"

/-! ## The fixture's values -/

/-- The inbox the first item names. -/
private def item1Inbox : String := "_INBOX.jdp1.first"

/-- The inbox the duplicate item names. -/
private def item2Inbox : String := "_INBOX.jdp1.second"

/-- The distinctive body the first item carries. -/
private def item1Body : String := "JDP1 first delivery 4c7a"

/-- The distinctive body the duplicate item carries. -/
private def item2Body : String := "JDP1 second delivery 9e1b"

/-- The dedupe key both items carry. -/
private def dedupeKey : String := "jdp1-key-6d21"

/-- The complete body a successful settlement publishes, as the repository's
own acknowledgement encoder spells it. -/
private def acknowledgementBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .ack))).getD ""

/-- The header block a work item is published with: one `Idempotency-Key`
field, built from the example's own field name. -/
private def headersFor (key : String) : Nats.Headers.HeaderBlock :=
  { fields :=
      [(Nats.Wire.viewOfString JetStreamDlq.idempotencyKeyField, Nats.Wire.viewOfString key)] }

/-- The run's task result. -/
private abbrev RunTask :=
  Task (Except IO.Error (Except (Nats.JetStream.Service.Failure ClientError) Nats.JetStream.Service.End))

/-! ## Small connection helpers -/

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
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_DLQ_PORT")

/-- Start one client against the broker, under its own inbox namespace. -/
private def startClient (port : UInt16) (inboxId : String) : IO Client := do
  match ← Nats.Transport.TCP.start { host := "127.0.0.1", port, inboxId } with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"the client could not start: {error.message}")

/-- Ensure the `DLQ` stream and the durable `dlq-worker` consumer through the
example's public administration helpers. -/
private def ensureAll (client : Client) : IO Unit := do
  match ← JetStreamDlq.ensureStream client with
  | .error message =>
    throw (IO.userError s!"could not ensure the {JetStreamDlq.dlqStreamName} stream: {message}")
  | .ok () => pure ()
  match ← JetStreamDlq.ensurePushConsumer client with
  | .error message =>
    throw (IO.userError
      s!"could not ensure the {JetStreamDlq.pushConsumerName} consumer: {message}")
  | .ok () => pure ()

/-- Subscribe one inbox on the observer client, failing loudly on a refusal. -/
private def subscribeInbox (client : Client) (inbox : String) : IO Nats.Transport.TCP.Subscription := do
  match ← client.subscribe inbox with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the subscription on {repr inbox} was refused: {error.message}")

/-- Flush once, so a result cannot be published before every inbox is
registered. -/
private def flushObserver (client : Client) : IO Unit := do
  match ← client.flush 5000 with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError
      s!"the flush after subscribing the observer's inboxes was refused: {error.message}")

/-- Publish one work item on the example's work subject, naming the inbox to
answer on and carrying the shared dedupe key. -/
private def publishWork (client : Client) (inbox body key : String) : IO Unit := do
  let work : JetStreamDlq.Work := { reply := inbox, body }
  match ← client.publish JetStreamDlq.workSubject
      (JetStreamDlq.Work.toJson work).compress.toUTF8 (some (headersFor key)) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError
      s!"the publication on {repr JetStreamDlq.workSubject} was refused: {error.message}")

/-- One inbox message's text, or a rendering of the payload that is not text. -/
private def textOf (message : Nats.Msg) : String :=
  match Nats.Wire.viewText? message.payload with
  | some text => text
  | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"

/-- Every message the subscription's mailbox already holds, in arrival order. -/
private partial def drain (subscription : Nats.Transport.TCP.Subscription) : IO (List String) := do
  let rec go (acc : List String) : IO (List String) := do
    match ← Std.CloseableChannel.tryRecv subscription.mailbox with
    | some message => go (acc ++ [textOf message])
    | none => pure acc
  go []

/-- Wait within a bound for the inbox's first message, then take everything the
mailbox holds, so a single observation is possible without coupling the
assertion to the wait. -/
private def awaitReceipts (subscription : Nats.Transport.TCP.Subscription) (inbox : String) (deadline : Nat) :
    IO (List String) := do
  let first ← Trace.waitFor s!"a receipt on the inbox {repr inbox}" deadline do
    match ← Std.CloseableChannel.tryRecv subscription.mailbox with
    | some message => pure (some (textOf message))
    | none => pure none
  let rest ← drain subscription
  pure (first :: rest)

/-! ## The broker's protocol trace -/

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List Trace.TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_DLQ_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_DLQ_BROKER_LOG (scripts/test.sh does)")
  Trace.traceRows <$> IO.FS.readFile path

/-! ## The setup controls -/

/-- Wait, within a bounded deadline, for the policy run's subscription on the
consumer's delivery subject, and return the service connection that made it.
The wait names only the delivery subject, never an outcome. -/
private def awaitDeliverySubscription (deadline : Nat) : IO Nat := do
  Trace.waitFor
    s!"the service's subscription on {repr JetStreamDlq.pushDeliverySubject}" deadline do
    let rows ← readTrace
    pure <| ((Trace.subRows rows).find? fun row =>
      row.subject == JetStreamDlq.pushDeliverySubject && row.queue.isNone).map (·.cid)

/-- The publications on one connection. -/
private def onConnection (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  Trace.publicationsFor rows cid

/-- The deliveries of the example's consumer on one connection, with the
acknowledgement address their raw reply decodes to.  A publication the server
received, or one whose reply is not an acknowledgement subject, is not a
delivery and is not listed. -/
private def deliveries (rows : List Trace.TraceRow) (cid : Nat) :
    List (Trace.Publication × AckAddress) :=
  (onConnection rows cid).filterMap fun publication =>
    (Trace.ackPublication? publication).map fun address => (publication, address)

/-- The complete acknowledgement publications on one connection. -/
private def acknowledgements (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.body == acknowledgementBody

/-- The distinct stream sequences whose delivery has a complete `+ACK` on its
own raw reply, on the given connection. -/
private def acknowledgedSeqs (rows : List Trace.TraceRow) (cid : Nat) : List Nat :=
  let acks := acknowledgements rows cid
  let seqs := (deliveries rows cid).filterMap fun (delivery, address) =>
    if address.stream != JetStreamDlq.dlqStreamName
        || address.consumer != JetStreamDlq.pushConsumerName then
      none
    else if acks.any fun ack => ack.subject == delivery.reply.getD "" then
      some address.streamSeq
    else
      none
  seqs.foldl (fun seen seq => if seen.contains seq then seen else seen ++ [seq]) []

/-- Wait, within a bounded deadline, until the count of distinct acknowledged
stream sequences reaches `target`. -/
private def awaitAcknowledgements (cid target : Nat) (deadline : Nat) : IO Unit := do
  Trace.waitFor
    s!"{target} distinct acknowledged stream sequence(s) on the service connection" deadline do
    let rows ← readTrace
    pure (if (acknowledgedSeqs rows cid).length ≥ target then some () else none)

/-! ## Parsing the traced work -/

/-- One traced work publication and the work it carries. -/
private structure TracedWork where
  /-- The traced publication. -/
  publication : Trace.Publication
  /-- The work the payload decodes to. -/
  work : JetStreamDlq.Work

/-- Every work publication the server received on the example's work subject,
on one connection, decoded through the example's own decoder. -/
private def worksOn (rows : List Trace.TraceRow) (cid : Nat) : List TracedWork :=
  (onConnection rows cid).filterMap fun publication =>
    if publication.direction == .inbound && publication.subject == JetStreamDlq.workSubject then
      match Json.parse publication.body with
      | .ok json =>
        match JetStreamDlq.Work.ofJson? json with
        | .ok work => some { publication, work }
        | .error _ => none
      | .error _ => none
    else
      none

/-- The one work publication whose payload names `inbox`. -/
private def selectWork (works : List TracedWork) (inbox label : String) :
    Except String TracedWork := do
  match works.filter (fun traced => traced.work.reply == inbox) with
  | [traced] => pure traced
  | [] =>
    throw s!"the broker trace shows no {label} work publication whose payload names the inbox \
        {repr inbox}"
  | found =>
    throw s!"the broker trace shows {found.length} {label} work publications whose payload \
        names the inbox {repr inbox}, expected exactly one"

/-- One traced delivery of the example's consumer, with its acknowledgement
address and the work its payload carries. -/
private structure TracedDelivery where
  /-- The traced outbound message. -/
  publication : Trace.Publication
  /-- The delivery's decoded acknowledgement address. -/
  address : AckAddress
  /-- The delivery's parsed work payload. -/
  work : JetStreamDlq.Work

/-- Every delivery of the example's consumer on one connection, with its parsed
payload, refusing a delivery whose raw reply decodes to some other
stream/consumer or whose payload is not work. -/
private def tracedDeliveries (rows : List Trace.TraceRow) (cid : Nat) :
    Except String (List TracedDelivery) := do
  (deliveries rows cid).mapM fun (publication, address) => do
    if address.stream != JetStreamDlq.dlqStreamName
        || address.consumer != JetStreamDlq.pushConsumerName then
      throw s!"the broker trace shows a delivery whose raw reply \
          {repr (publication.reply.getD "")} decodes to {address.stream}/{address.consumer}, \
          not {JetStreamDlq.dlqStreamName}/{JetStreamDlq.pushConsumerName}"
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

/-- The one delivery whose payload carries `body`. -/
private def selectDelivery (deliveries : List TracedDelivery) (body label : String) :
    Except String TracedDelivery := do
  match deliveries.filter (fun delivery => delivery.work.body == body) with
  | [delivery] => pure delivery
  | [] =>
    throw s!"the broker trace shows no {label} delivery whose payload body is {repr body}"
  | found =>
    throw s!"the broker trace shows {found.length} {label} deliveries whose payload body is \
        {repr body}, expected exactly one"

/-! ## The scenario's own relations -/

/-- Whether a delivery has exactly one complete `+ACK` on its own raw reply, as
the problems a run observed. -/
private def acknowledgementProblems (rows : List Trace.TraceRow) (cid : Nat)
    (delivery : TracedDelivery) : List String :=
  let reply := delivery.publication.reply.getD ""
  let found := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == reply
      && publication.body == acknowledgementBody
  match found with
  | [ack] =>
    if ack.headerSize.isSome then
      [s!"the acknowledgement on the delivery's raw reply {repr reply} carries a header block, \
          not the complete {acknowledgementBody} body"]
    else
      []
  | [] =>
    [s!"the broker trace shows no complete {acknowledgementBody} on the delivery's raw reply \
        {repr reply}"]
  | found =>
    [s!"the broker trace shows {found.length} {acknowledgementBody} publications on the \
        delivery's raw reply {repr reply}, expected exactly one"]

/-- The publications the server received on one inbox, on one connection. -/
private def inboxPublications (rows : List Trace.TraceRow) (cid : Nat) (inbox : String) :
    List Trace.Publication :=
  (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == inbox

/-- The first item's inbox relation: exactly one publication, carrying the
handler's result for the body the traced work publication carried, both as the
trace records it and as the observer's subscription received it. -/
private def firstInboxProblems (rows : List Trace.TraceRow) (cid : Nat)
    (body inbox : String) (receipts : List String) : List String :=
  let expected := JetStreamDlq.resultText body
  let traced := (inboxPublications rows cid inbox).map (fun publication => publication.body)
  let traceProblems :=
    match traced with
    | [text] =>
      if text == expected then
        []
      else
        [s!"the first item's inbox {repr inbox} carries {repr text}, but the handler's result \
            for the body its delivery carried is {repr expected}"]
    | [] =>
      [s!"the broker trace shows no publication on the first item's inbox {repr inbox}, \
          although its delivery was handled and acknowledged"]
    | texts =>
      [s!"the broker trace shows {texts.length} publications on the first item's inbox \
          {repr inbox}, expected exactly one"]
  let receiptProblems :=
    match receipts with
    | [text] =>
      if text == expected then
        []
      else
        [s!"the first item's inbox subscription on {repr inbox} received {repr text}, but the \
            handler's result for the body its delivery carried is {repr expected}"]
    | [] =>
      [s!"the first item's inbox subscription on {repr inbox} received nothing, although its \
          delivery was handled and acknowledged"]
    | texts =>
      [s!"the first item's inbox subscription on {repr inbox} received {texts.length} \
          publications, expected exactly one"]
  traceProblems ++ receiptProblems

/-- The duplicate item's inbox relation: no publication at all, on the trace or
on the observer's subscription, although the handler would have answered it had
it been invoked. -/
private def duplicateInboxProblems (rows : List Trace.TraceRow) (cid : Nat)
    (body inbox : String) (receipts : List String) : List String :=
  let expected := JetStreamDlq.resultText body
  let traced := (inboxPublications rows cid inbox).map (fun publication => publication.body)
  let traceProblems :=
    if traced.isEmpty then
      []
    else
      [s!"the broker trace shows {traced.length} publication(s) on the duplicate item's inbox \
          {repr inbox}, carrying {repr traced}, although a duplicate settles from the store \
          with no result; the handler's result for the body its delivery carried would be \
          {repr expected}"]
  let receiptProblems :=
    if receipts.isEmpty then
      []
    else
      [s!"the duplicate item's inbox subscription on {repr inbox} received {repr receipts}, \
          although a duplicate settles from the store with no result"]
  traceProblems ++ receiptProblems

/-- The problems the run's `Then` observed: the counter, the delivery and
acknowledgement relations, the inbox relations, and the run's typed end. -/
private def problems (rows : List Trace.TraceRow) (cid counter : Nat)
    (item1Receipts item2Receipts : List String) : List String :=
  let counterProblems :=
    if counter == 1 then
      []
    else
      [s!"the handler wrapper ran {counter} times; the second delivery carries the same \
          Idempotency-Key, so it must settle from the policy store and the handler may run \
          exactly once"]
  let relationProblems :=
    let attempt : Except String (List String) := do
      let works := worksOn rows cid
      if works.length != 2 then
        throw s!"the broker trace shows {works.length} work publications on \
            {repr JetStreamDlq.workSubject} on the service connection, expected the two items"
      let first ← selectWork works item1Inbox "first"
      let second ← selectWork works item2Inbox "duplicate"
      let traced ← tracedDeliveries rows cid
      if traced.length != 2 then
        throw s!"the broker trace shows {traced.length} deliveries of \
            {JetStreamDlq.dlqStreamName}/{JetStreamDlq.pushConsumerName} on the service \
            connection, expected the two items"
      let seqs := traced.map (fun delivery => delivery.address.streamSeq)
      if seqs.eraseDups.length != 2 then
        throw s!"the deliveries' acknowledgement stream sequences are {repr seqs}, expected two \
            distinct sequences"
      let deliveredFirst ← selectDelivery traced first.work.body "first"
      let deliveredSecond ← selectDelivery traced second.work.body "duplicate"
      pure <|
        acknowledgementProblems rows cid deliveredFirst
        ++ acknowledgementProblems rows cid deliveredSecond
        ++ firstInboxProblems rows cid first.work.body item1Inbox item1Receipts
        ++ duplicateInboxProblems rows cid second.work.body item2Inbox item2Receipts
    match attempt with
    | .ok problems => problems
    | .error message => [message]
  counterProblems ++ relationProblems

/-- The problems a run's typed end states: the caller-owned close must reach
`.closed`. -/
private def endProblems
    (outcome : Except IO.Error
      (Except (Nats.JetStream.Service.Failure ClientError) Nats.JetStream.Service.End)) :
    List String :=
  match outcome with
  | .error error =>
    [s!"the policy run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    ["the policy run ended at its deadline instead of the caller's clean close"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"the policy run ended with the cause {repr cause} instead of a clean close"]
  | .ok (.error failure) =>
    [s!"the policy run failed: {repr failure}"]

/-! ## The scenario -/

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jdp1-admin"
    try
      ensureAll admin
    finally
      let _ ← admin.close
    let observer ← startClient port "jdp1-observer"
    try
      let item1Subscription ← subscribeInbox observer item1Inbox
      let item2Subscription ← subscribeInbox observer item2Inbox
      flushObserver observer
      let client ← startClient port "jdp1-service"
      try
        let counter ← IO.mkRef (0 : Nat)
        let policy ← Nats.JetStream.Service.Policy.new JetStreamDlq.policyConfig
        let binding : Service.Binding Client Nats.Transport.TCP.Subscription ClientError :=
          { JetStreamDlq.binding (JetStreamDlq.clientResult client) with
            handler := fun message address => do
              counter.modify (· + 1)
              JetStreamDlq.handleDelivery message address }
        let task : RunTask ←
          IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
        let cid ← awaitDeliverySubscription ((← IO.monoMsNow) + 10000)
        publishWork client item1Inbox item1Body dedupeKey
        awaitAcknowledgements cid 1 ((← IO.monoMsNow) + 15000)
        publishWork client item2Inbox item2Body dedupeKey
        awaitAcknowledgements cid 2 ((← IO.monoMsNow) + 15000)
        match ← client.close with
        | .error error =>
          throw (IO.userError s!"closing the service client was refused: {error.message}")
        | .ok () => pure ()
        let outcome ← Trace.waitFor "the policy run to end" ((← IO.monoMsNow) + 10000) do
          if ← IO.hasFinished task then
            pure (some (← IO.wait task))
          else
            pure none
        let item1Receipts ←
          awaitReceipts item1Subscription item1Inbox ((← IO.monoMsNow) + 5000)
        let item2Receipts ← drain item2Subscription
        let rows ← readTrace
        let observed := problems rows cid (← counter.get) item1Receipts item2Receipts
          ++ endProblems outcome
        if !observed.isEmpty then
          throw (IO.userError (String.intercalate "; " observed))
        IO.println s!"PASS  {checkName}"
        return 0
      finally
        let _ ← client.close
    finally
      let _ ← observer.close
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamDlqDuplicateContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  JetStreamDlqDuplicateContract.runScenario args
