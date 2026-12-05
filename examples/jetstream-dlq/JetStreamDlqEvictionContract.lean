/-
  JDP3: the dedupe store is bounded and evicts without changing a settled
  delivery's meaning.

  Actor: the example's driver process as a library caller running one `Policy`
  over a burst with `capacity := 2`.

  Boundary: `Policy.run`'s result; the driver's handler counter; `Store.size`
  on the policy value the driver itself constructed (a read-only accessor, read
  after the run, changing no decision); the service connection as the `-DV`
  trace records it.

  Given: a fresh broker; the `DLQ` stream and the `dlq-worker` consumers
  ensured through the example's own helpers; one observer client and one
  service client; one policy `{ JetStreamDlq.policyConfig with capacity := 2 }`
  and every other field the example's own; five work items on the example's
  work subject, each an encoded `Work` with a distinct body and its own inbox,
  each carrying an `Idempotency-Key` header: `A(k1)`, `B(k2)`, `C(k3)`,
  `D(k1)`, `E(k3)`.

  When: the driver subscribes the five inboxes on the observer and flushes;
  starts `Policy.run` over the example's binding with a counted wrapper around
  `JetStreamDlq.handleDelivery`; waits for the trace's subscription on the
  delivery subject; publishes in the order above, waiting after each
  publication until the count of distinct acknowledged stream sequences rises
  to that item's position (five waits); closes; awaits `.ok .closed`; then
  reads `Store.size policy.store`.

  Then: the counter after `C` is 3; after `D(k1)` it is 4 — the oldest
  recorded key was evicted, so the recurring key is handled afresh; after
  `E(k3)` it is still 4 — a resident key settles from the store with no
  handler invocation; `Store.size` is exactly the configured capacity, 2; each
  of the five deliveries has exactly one complete `+ACK` on its own raw
  `$JS.ACK` reply (including `A`'s); each of `A`-`D`'s inboxes carries exactly
  one `resultText` for its own body and `E`'s inbox carries nothing; the run
  ends `.ok .closed`.

  Run it through `scripts/test.sh eviction`, which starts the isolated broker
  and passes its port in `NATS_JETSTREAM_DLQ_PORT` and its trace's path in
  `NATS_JETSTREAM_DLQ_BROKER_LOG`.
-/
import JetStreamDlqSupport
import JetStreamDlqTransport
import JetStreamDlqWorker
import JetStreamDlqTrace
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Service.Policy

namespace JetStreamDlqEvictionContract

open Lean
open Nats
open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Service
open JetStreamDlq

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream dlq dedupe bound: the store keeps at most the configured capacity, evicts the oldest recorded key so a recurring key is handled afresh, and still settles a resident key from the store without changing any earlier settlement"

/-! ## The fixture's values -/

/-- One work item of the burst. -/
private structure Item where
  /-- The item's letter, for a failure's wording. -/
  label : String
  /-- The application inbox the item names. -/
  inbox : String
  /-- The distinctive body the item carries. -/
  body : String
  /-- The dedupe key the item carries. -/
  key : String
  deriving Repr

/-- The five items, published in this order. -/
private def items : List Item :=
  [ { label := "A", inbox := "_INBOX.jdp3.a", body := "JDP3 item A 3f81", key := "jdp3-k1" },
    { label := "B", inbox := "_INBOX.jdp3.b", body := "JDP3 item B 7c42", key := "jdp3-k2" },
    { label := "C", inbox := "_INBOX.jdp3.c", body := "JDP3 item C 1d95", key := "jdp3-k3" },
    { label := "D", inbox := "_INBOX.jdp3.d", body := "JDP3 item D 6a27", key := "jdp3-k1" },
    { label := "E", inbox := "_INBOX.jdp3.e", body := "JDP3 item E 2b58", key := "jdp3-k3" } ]

/-- The policy the driver runs: the example's own configuration with the
capacity the scenario bounds. -/
private def policyConfig : Nats.JetStream.Service.Policy.Config :=
  { JetStreamDlq.policyConfig with capacity := 2 }

/-- The expected handler counter after each item that is handled afresh: the
three distinct keys of `A`-`C`, then `D`'s recurring key after eviction, then
`E`'s resident key which settles from the store. -/
private def expectedCounterAfter : List (String × Nat) :=
  [("C", 3), ("D", 4), ("E", 4)]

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
  Task (Except IO.Error
    (Except (Nats.JetStream.Service.Failure ClientError) Nats.JetStream.Service.End))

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
private def subscribeInbox (client : Client) (inbox : String) :
    IO Nats.Transport.TCP.Subscription := do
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
answer on and carrying the item's dedupe key. -/
private def publishWork (client : Client) (item : Item) : IO Unit := do
  let work : JetStreamDlq.Work := { reply := item.inbox, body := item.body }
  match ← client.publish JetStreamDlq.workSubject
      (JetStreamDlq.Work.toJson work).compress.toUTF8 (some (headersFor item.key)) with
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
private partial def drain (subscription : Nats.Transport.TCP.Subscription) :
    IO (List String) := do
  let rec go (acc : List String) : IO (List String) := do
    match ← Std.CloseableChannel.tryRecv subscription.mailbox with
    | some message => go (acc ++ [textOf message])
    | none => pure acc
  go []

/-- Take every message each subscription's mailbox already holds, appending to
the readings already collected for it. -/
private def drainEach (subscriptions : List Nats.Transport.TCP.Subscription)
    (readings : List (List String)) : IO (List (List String)) := do
  let rec go : List (Nats.Transport.TCP.Subscription × List String) →
      IO (List (List String))
    | [] => pure []
    | (subscription, receipts) :: rest => do
      let more ← drain subscription
      let tail ← go rest
      pure ((receipts ++ more) :: tail)
  go (subscriptions.zip readings)

/-- Poll the inbox subscriptions until the first `required` of them each hold a
message or the deadline passes, and return every reading either way.

The first four items are answered in both the bounded and the unbounded store;
the fifth may legitimately never be answered.  The last reading is returned
whether or not the wait completed, so a missing receipt is reported by the
scenario's own assertion rather than by this wait. -/
private partial def awaitInboxReceipts
    (subscriptions : List Nats.Transport.TCP.Subscription) (required : Nat)
    (deadline : Nat) (readings : List (List String)) : IO (List (List String)) := do
  let readings ← drainEach subscriptions readings
  if (readings.take required).all (fun receipts => !receipts.isEmpty) then
    return readings
  if (← IO.monoMsNow) ≥ deadline then return readings
  Trace.sleepMillis 25
  awaitInboxReceipts subscriptions required deadline readings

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

/-- The publications on one connection. -/
private def onConnection (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  Trace.publicationsFor rows cid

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

/-- The complete acknowledgement publications on one connection. -/
private def acknowledgements (rows : List Trace.TraceRow) (cid : Nat) :
    List Trace.Publication :=
  (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.body == acknowledgementBody

/-- The deliveries of the example's consumer on one connection, with the
acknowledgement address their raw reply decodes to. -/
private def deliveries (rows : List Trace.TraceRow) (cid : Nat) :
    List (Trace.Publication × AckAddress) :=
  (onConnection rows cid).filterMap fun publication =>
    match Trace.ackPublication? publication with
    | some address =>
      if address.stream == JetStreamDlq.dlqStreamName
          && address.consumer == JetStreamDlq.pushConsumerName then
        some (publication, address)
      else
        none
    | none => none

/-- The distinct stream sequences whose delivery has a complete `+ACK` on its
own raw reply, on the given connection. -/
private def acknowledgedSeqs (rows : List Trace.TraceRow) (cid : Nat) : List Nat :=
  let acks := acknowledgements rows cid
  let seqs := (deliveries rows cid).filterMap fun (delivery, address) =>
    if acks.any fun ack => ack.subject == delivery.reply.getD "" then
      some address.streamSeq
    else
      none
  seqs.foldl (fun seen seq => if seen.contains seq then seen else seen ++ [seq]) []

/-- Wait, within a bounded deadline, until the count of distinct acknowledged
stream sequences reaches `target`, so the next publication cannot overtake the
previous item's settlement. -/
private def awaitAcknowledgements (cid target : Nat) (deadline : Nat) : IO Unit := do
  Trace.waitFor
    s!"{target} distinct acknowledged stream sequence(s) on the service connection" deadline do
    let rows ← readTrace
    pure (if (acknowledgedSeqs rows cid).length ≥ target then some () else none)

/-! ## Parsing the traced work and deliveries -/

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
    throw s!"the broker trace shows no work publication for item {label}, whose payload names \
        the inbox {repr inbox}"
  | found =>
    throw s!"the broker trace shows {found.length} work publications for item {label}, expected \
        exactly one"

/-- One traced delivery, with its acknowledgement address and the work its
payload carries. -/
private structure TracedDelivery where
  /-- The traced outbound message. -/
  publication : Trace.Publication
  /-- The delivery's decoded acknowledgement address. -/
  address : AckAddress
  /-- The delivery's parsed work payload. -/
  work : JetStreamDlq.Work

/-- Every delivery of the example's consumer on one connection, with its parsed
payload, refusing a delivery whose payload is not work. -/
private def tracedDeliveries (rows : List Trace.TraceRow) (cid : Nat) :
    Except String (List TracedDelivery) := do
  (deliveries rows cid).mapM fun (publication, address) => do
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
    throw s!"the broker trace shows no delivery for item {label}, whose traced payload body is \
        {repr body}"
  | found =>
    throw s!"the broker trace shows {found.length} deliveries for item {label}, expected exactly \
        one"

/-! ## The scenario's own relations -/

/-- Whether a counter reading matches the expected handler count. -/
private def counterProblems (label : String) (expected observed : Nat) : List String :=
  if observed == expected then
    []
  else
    [s!"the handler counter was {observed} after item {label}, but the store's bound requires \
        {expected}"]

/-- Whether a delivery has exactly one complete `+ACK` on its own raw reply. -/
private def acknowledgementProblems (rows : List Trace.TraceRow) (cid : Nat)
    (label : String) (delivery : TracedDelivery) : List String :=
  let reply := delivery.publication.reply.getD ""
  let found := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == reply
      && publication.body == acknowledgementBody
  match found with
  | [_] => []
  | [] =>
    [s!"the broker trace shows no complete {acknowledgementBody} on item {label}'s raw reply \
        {repr reply}"]
  | found =>
    [s!"the broker trace shows {found.length} {acknowledgementBody} publications on item \
        {label}'s raw reply {repr reply}, expected exactly one"]

/-- The publications the server received on one inbox, on one connection. -/
private def inboxPublications (rows : List Trace.TraceRow) (cid : Nat) (inbox : String) :
    List Trace.Publication :=
  (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == inbox

/-- The relations for one answered item's inbox: exactly one traced publication
and one observer receipt, each carrying the handler's result for the body the
item's delivery carried. -/
private def answeredInboxProblems (rows : List Trace.TraceRow) (cid : Nat)
    (item : Item) (body : String) (receipts : List String) : List String :=
  let expected := JetStreamDlq.resultText body
  let traced := (inboxPublications rows cid item.inbox).map fun publication => publication.body
  let traceProblems :=
    match traced with
    | [text] =>
      if text == expected then
        []
      else
        [s!"item {item.label}'s inbox {repr item.inbox} carries {repr text}, but the handler's \
            result for the body its delivery carried is {repr expected}"]
    | [] =>
      [s!"the broker trace shows no publication on item {item.label}'s inbox \
          {repr item.inbox}, although its delivery was handled and acknowledged"]
    | texts =>
      [s!"the broker trace shows {texts.length} publications on item {item.label}'s inbox \
          {repr item.inbox}, expected exactly one"]
  let receiptProblems :=
    match receipts with
    | [text] =>
      if text == expected then
        []
      else
        [s!"item {item.label}'s inbox subscription on {repr item.inbox} received {repr text}, \
            but the handler's result for the body its delivery carried is {repr expected}"]
    | [] =>
      [s!"item {item.label}'s inbox subscription on {repr item.inbox} received nothing, \
          although its delivery was handled and acknowledged"]
    | texts =>
      [s!"item {item.label}'s inbox subscription on {repr item.inbox} received {texts.length} \
          publications, expected exactly one"]
  traceProblems ++ receiptProblems

/-- The relations for the duplicate item's inbox: no publication at all, on the
trace or on the observer's subscription, although the handler would have
answered it had it been invoked. -/
private def silentInboxProblems (rows : List Trace.TraceRow) (cid : Nat)
    (item : Item) (body : String) (receipts : List String) : List String :=
  let expected := JetStreamDlq.resultText body
  let traced := (inboxPublications rows cid item.inbox).map fun publication => publication.body
  let traceProblems :=
    if traced.isEmpty then
      []
    else
      [s!"the broker trace shows {traced.length} publication(s) on item {item.label}'s inbox \
          {repr item.inbox}, carrying {repr traced}, although its key is resident and it must \
          settle from the store with no result; the handler's result for the body its delivery \
          carried would be {repr expected}"]
  let receiptProblems :=
    if receipts.isEmpty then
      []
    else
      [s!"item {item.label}'s inbox subscription on {repr item.inbox} received {repr receipts}, \
          although its key is resident and it must settle from the store with no result"]
  traceProblems ++ receiptProblems

/-- The problems the run's `Then` observed: the counter readings, the store's
size, the five settlements, the four answers and the duplicate's silence. -/
private def problems (rows : List Trace.TraceRow) (cid : Nat)
    (counters : List (String × Nat)) (storeSize : Nat)
    (receipts : List (List String)) : List String :=
  let countProblems :=
    expectedCounterAfter.flatMap fun (label, expected) =>
      match counters.find? fun (observedLabel, _) => observedLabel == label with
      | some (_, observed) => counterProblems label expected observed
      | none => [s!"the driver recorded no handler counter reading after item {label}"]
  let sizeProblems :=
    if storeSize == policyConfig.capacity then
      []
    else
      [s!"the dedupe store held {storeSize} decisions after the run, but its configured \
          capacity is {policyConfig.capacity}; it must never exceed the bound"]
  let relationProblems : Except String (List String) := do
    let works := worksOn rows cid
    let traced ← tracedDeliveries rows cid
    if traced.length != items.length then
      throw s!"the broker trace shows {traced.length} deliveries of \
          {JetStreamDlq.dlqStreamName}/{JetStreamDlq.pushConsumerName} on the service \
          connection, expected the five items"
    let seqs := traced.map fun delivery => delivery.address.streamSeq
    if seqs.eraseDups.length != items.length then
      throw s!"the deliveries' acknowledgement stream sequences are {repr seqs}, expected five \
          distinct sequences"
    let mut found : List String := []
    for item in items do
      let tracedWork ← selectWork works item.inbox item.label
      let delivery ← selectDelivery traced tracedWork.work.body item.label
      found := found ++ acknowledgementProblems rows cid item.label delivery
    -- The four answered items and the duplicate that settles from the store.
    let mut index := 0
    for item in items do
      let tracedWork ← selectWork works item.inbox item.label
      let itemReceipts :=
        match receipts[index]? with
        | some readings => readings
        | none => []
      if item.label == "E" then
        found := found ++ silentInboxProblems rows cid item tracedWork.work.body itemReceipts
      else
        found := found ++ answeredInboxProblems rows cid item tracedWork.work.body itemReceipts
      index := index + 1
    pure found
  countProblems ++ sizeProblems
    ++ (match relationProblems with
        | .ok found => found
        | .error message => [message])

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
    let admin ← startClient port "jdp3-admin"
    try
      ensureAll admin
    finally
      let _ ← admin.close
    let observer ← startClient port "jdp3-observer"
    try
      let subscriptions ← items.mapM fun item => subscribeInbox observer item.inbox
      flushObserver observer
      let client ← startClient port "jdp3-service"
      try
        let counter ← IO.mkRef (0 : Nat)
        let policy ← Nats.JetStream.Service.Policy.new policyConfig
        let binding : Service.Binding Client Nats.Transport.TCP.Subscription ClientError :=
          { JetStreamDlq.binding (JetStreamDlq.clientResult client) with
            handler := fun message address => do
              counter.modify (· + 1)
              JetStreamDlq.handleDelivery message address }
        let task : RunTask ←
          IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
        let cid ← awaitDeliverySubscription ((← IO.monoMsNow) + 10000)
        let mut readings : List (String × Nat) := []
        let mut position := 0
        for item in items do
          publishWork client item
          position := position + 1
          awaitAcknowledgements cid position ((← IO.monoMsNow) + 15000)
          if ["C", "D", "E"].contains item.label then
            readings := readings ++ [(item.label, ← counter.get)]
        match ← client.close with
        | .error error =>
          throw (IO.userError s!"closing the service client was refused: {error.message}")
        | .ok () => pure ()
        let outcome ← Trace.waitFor "the policy run to end" ((← IO.monoMsNow) + 10000) do
          if ← IO.hasFinished task then
            pure (some (← IO.wait task))
          else
            pure none
        let storeSize ← Nats.JetStream.Service.Policy.Store.size policy.store
        let receipts ← awaitInboxReceipts subscriptions 4 ((← IO.monoMsNow) + 2000)
          (items.map fun _ => [])
        let rows ← readTrace
        let observed := problems rows cid readings storeSize receipts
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

end JetStreamDlqEvictionContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  JetStreamDlqEvictionContract.runScenario args
