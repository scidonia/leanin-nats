/-
  JDP2: an exhausted delivery is retried with the configured delay, published
  as a dead letter, and then terminated.

  Actor: the example's driver process as a library caller running `Policy.run`
  over the example's binding with a handler that raises.

  Boundary: `Policy.run`'s result; the driver's own invocation counter and
  `IO.monoMsNow` readings; its observer client's subscriptions on the
  dead-letter subject and on the failing item's named inbox; the service
  connection as the `-DV` trace records it.

  Given: a fresh broker; the `DLQ` stream and the `dlq-worker` consumer ensured
  through the example's own helpers; one observer client and one service
  client; one work item on the example's work subject whose payload is the
  example's `Work` with a distinct body, `fail := true` and its own inbox, and
  no `Idempotency-Key` header, so the dedupe store plays no part; the policy is
  `JetStreamDlq.policyConfig` unchanged.

  When: the driver subscribes the dead-letter subject and the item's inbox on
  the observer and flushes; starts `Policy.run` over the example's binding with
  its handler replaced by a wrapper that increments a counter, records
  `IO.monoMsNow`, and then calls `JetStreamDlq.handleDelivery`; waits within a
  bound for the trace's subscription on the delivery subject; publishes the
  item; waits within a bound until the exhausted delivery's `+TERM` is traced;
  closes the service client; awaits the run.

  Then: the counter is exactly `JetStreamDlq.policyConfig.maxAttempts`; every
  consecutive pair of readings satisfies `t[i+1] + 5 ≥ t[i] + delayMs` (a 5 ms
  allowance for millisecond truncation, one-sided so a faster machine cannot
  violate it); exactly one publication is traced on the dead-letter subject,
  and `DeadLetter.ofJson?` of its payload yields the configured attempt bound,
  the example's failure text for the body the trace shows the item published,
  and the example's work subject; exactly one complete `+TERM` is traced on the
  failing delivery's own raw `$JS.ACK` reply, and the dead-letter publication
  is earlier in the service connection's trace order; the item's inbox received
  nothing and no complete `+ACK` is traced for the item's deliveries; and the
  run ends `.ok .closed` after the driver's close.

  Run it through `scripts/test.sh dead-letter`, which starts the isolated broker
  and passes its port in `NATS_JETSTREAM_DLQ_PORT` and its trace's path in
  `NATS_JETSTREAM_DLQ_BROKER_LOG`.
-/
import JetStreamDlqSupport
import JetStreamDlqTransport
import JetStreamDlqWorker
import JetStreamDlqTrace
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Service.Policy

namespace JetStreamDlqDeadLetterContract

open Lean
open Nats
open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Service
open JetStreamDlq

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream dlq dead letter: an exhausted delivery is retried with the configured delay, published once as a dead letter before its +TERM, and terminated without an answer"

/-! ## The fixture's values -/

/-- The inbox the failing item names. -/
private def itemInbox : String := "_INBOX.jdp2.item"

/-- The distinctive body the failing item carries. -/
private def itemBody : String := "JDP2 failing delivery 8b4d"

/-- The complete body a successful settlement publishes, as the repository's
own acknowledgement encoder spells it. -/
private def acknowledgementBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .ack))).getD ""

/-- The complete body an exhausted delivery's settlement publishes, as the
repository's own acknowledgement encoder spells it. -/
private def terminationBody : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes (Ack.AckKind.body .term))).getD ""

/-- How far a reading may fall short of the configured delay: millisecond
readings truncate, so a pair can differ by one millisecond less than the delay
even when the policy slept the configured amount. -/
private def truncationAllowanceMs : Nat := 5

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

/-- Subscribe one subject on the observer client, failing loudly on a
refusal. -/
private def subscribeOn (client : Client) (subject : String) :
    IO Nats.Transport.TCP.Subscription := do
  match ← client.subscribe subject with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the subscription on {repr subject} was refused: {error.message}")

/-- Flush once, so an observation cannot be published before every
subscription is registered. -/
private def flushObserver (client : Client) : IO Unit := do
  match ← client.flush 5000 with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError
      s!"the flush after subscribing the observer's subjects was refused: {error.message}")

/-- Publish the failing work item on the example's work subject, naming the
inbox to answer on.  It carries no header, so the dedupe store plays no
part. -/
private def publishWork (client : Client) (inbox body : String) : IO Unit := do
  let work : JetStreamDlq.Work := { reply := inbox, body, fail := true }
  match ← client.publish JetStreamDlq.workSubject
      (JetStreamDlq.Work.toJson work).compress.toUTF8 with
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

/-- The acknowledgement addresses of the example's consumer deliveries on one
connection, in trace order.  A publication the server received, or one whose
raw reply is not an acknowledgement subject, is not a delivery. -/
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

/-- Wait, within a bounded deadline, until the exhausted delivery's complete
`+TERM` is traced on one of the item's raw replies.

The dead-letter publication precedes the settlement on the same connection, so
by the instant the `+TERM` is traced the dead letter is either already traced
or never published.  This wait therefore never decides whether the dead letter
exists; that is the scenario's own assertion. -/
private def awaitSettlement (cid : Nat) (deadline : Nat) : IO Unit := do
  Trace.waitFor s!"a complete {terminationBody} on the item's delivery replies" deadline do
    let rows ← readTrace
    let replies := (deliveries rows cid).map fun (publication, _) =>
      publication.reply.getD ""
    let terminators := (onConnection rows cid).filter fun publication =>
      publication.direction == .inbound && publication.body == terminationBody
        && replies.contains publication.subject
    pure (if terminators.isEmpty then none else some ())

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

/-! ## The scenario's own relations -/

/-- The spacing relations between consecutive handler invocations. -/
private def timingProblems (times : List Nat) : List String :=
  let delay := JetStreamDlq.policyConfig.delayMs
  (times.zip (times.drop 1)).filterMap fun (before, after) =>
    if after + truncationAllowanceMs ≥ before + delay then
      none
    else
      some s!"two consecutive handler invocations are {after - before} ms apart, but the policy's \
          retry delay is {delay} ms (readings {repr times})"

/-- The counter and spacing relations: the handler ran exactly the configured
attempt bound, and each retry waited at least the configured delay. -/
private def attemptProblems (counter : Nat) (times : List Nat) : List String :=
  let bound := JetStreamDlq.policyConfig.maxAttempts
  let counterProblems :=
    if counter == bound then
      []
    else
      [s!"the handler wrapper ran {counter} times, but maxAttempts is {bound}; a delivery that \
          raises must be retried up to the attempt bound before it is dead-lettered"]
  counterProblems ++ timingProblems times

/-- The dead-letter relations: exactly one publication on the dead-letter
subject, and its payload names the configured attempt bound, the example's
failure text for the body the item carried, and the example's work subject. -/
private def letterProblems (rows : List Trace.TraceRow) (cid : Nat) (body : String) :
    List String :=
  let bound := JetStreamDlq.policyConfig.maxAttempts
  let publications := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == JetStreamDlq.deadLetterSubject
  match publications with
  | [publication] =>
    match Json.parse publication.body with
    | .error message =>
      [s!"the publication on {repr JetStreamDlq.deadLetterSubject} is not JSON: {message}"]
    | .ok json =>
      match Nats.JetStream.Service.Policy.DeadLetter.ofJson? json with
      | .error message =>
        [s!"the publication on {repr JetStreamDlq.deadLetterSubject} does not decode as a dead \
            letter: {message}"]
      | .ok letter =>
        let expectedFailure := JetStreamDlq.failureText body
        (if letter.attempts != bound then
          [s!"the dead letter names {letter.attempts} attempts, but the policy's bound is {bound}"]
        else [])
        ++ (if letter.subject != JetStreamDlq.workSubject then
              [s!"the dead letter names the subject {repr letter.subject}, but the item was \
                  published on {repr JetStreamDlq.workSubject}"]
            else [])
        ++ (if letter.failure != expectedFailure then
              [s!"the dead letter's failure is {repr letter.failure}, but the example's failure \
                  text for the delivered body is {repr expectedFailure}"]
            else [])
  | [] =>
    [s!"the broker trace shows no publication on {repr JetStreamDlq.deadLetterSubject}, \
        although an exhausted delivery must be published there before it is terminated"]
  | found =>
    [s!"the broker trace shows {found.length} publications on \
        {repr JetStreamDlq.deadLetterSubject}, expected exactly one"]

/-- The settlement relations: exactly one complete `+TERM` on the delivery that
reached the attempt bound, and the dead-letter publication earlier than it. -/
private def terminationProblems (rows : List Trace.TraceRow) (cid : Nat)
    (letter : Option Trace.Publication) : List String :=
  let bound := JetStreamDlq.policyConfig.maxAttempts
  let delivered := deliveries rows cid
  let replies := delivered.map fun (publication, _) => publication.reply.getD ""
  let terminators := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.body == terminationBody
      && replies.contains publication.subject
  let failing := delivered.filter fun (_, address) => address.delivery == bound
  let deliveryProblems :=
    match failing with
    | [_] => []
    | [] =>
      [s!"the broker trace shows no delivery whose acknowledgement address names attempt {bound} \
          (the observed attempt counts are {repr (delivered.map fun (_, address) => address.delivery)})"]
    | found =>
      [s!"the broker trace shows {found.length} deliveries at attempt {bound}, expected one"]
  let termProblems :=
    match terminators with
    | [] =>
      [s!"the broker trace shows no complete {terminationBody} on the item's delivery replies \
          {repr replies}"]
    | [terminator] =>
      match failing with
      | [(publication, _)] =>
        let reply := publication.reply.getD ""
        if terminator.subject == reply then
          []
        else
          [s!"the {terminationBody} was published on {repr terminator.subject}, not the failing \
              delivery's raw reply {repr reply}"]
      | _ =>
        -- The missing or ambiguous failing delivery is already reported above.
        []
    | found =>
      [s!"the broker trace shows {found.length} {terminationBody} publications on the item's \
          delivery replies, expected exactly one"]
  let orderingProblems :=
    match terminators, letter with
    | [terminator], some publication =>
      if terminator.ordinal < publication.ordinal then
        [s!"the {terminationBody} (trace position {terminator.ordinal}) precedes the dead-letter \
            publication (trace position {publication.ordinal}); the dead letter must be \
            published before the delivery is terminated"]
      else
        []
    | [_], none =>
      [s!"the {terminationBody} on the item's delivery reply has no earlier dead-letter \
          publication"]
    | _, _ => []
  deliveryProblems ++ termProblems ++ orderingProblems

/-- The inbox relations: no publication on the failing item's inbox, either in
the trace or on the observer's subscription, although a handled item would have
answered there. -/
private def inboxProblems (rows : List Trace.TraceRow) (cid : Nat) (inbox : String)
    (receipts : List String) : List String :=
  let traced := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.subject == inbox
  let traceProblems :=
    if traced.isEmpty then
      []
    else
      [s!"the broker trace shows {traced.length} publication(s) on the failing item's inbox \
          {repr inbox}, carrying {repr (traced.map fun publication => publication.body)}, \
          although a delivery that raises is never answered"]
  let receiptProblems :=
    if receipts.isEmpty then
      []
    else
      [s!"the failing item's inbox subscription on {repr inbox} received {repr receipts}, \
          although a delivery that raises is never answered"]
  traceProblems ++ receiptProblems

/-- The acknowledgement relation: no complete `+ACK` on any of the item's
delivery replies, because an exhausted delivery is terminated. -/
private def acknowledgementProblems (rows : List Trace.TraceRow) (cid : Nat) :
    List String :=
  let replies := (deliveries rows cid).map fun (publication, _) => publication.reply.getD ""
  let found := (onConnection rows cid).filter fun publication =>
    publication.direction == .inbound && publication.body == acknowledgementBody
      && replies.contains publication.subject
  if found.isEmpty then
    []
  else
    [s!"the broker trace shows {found.length} complete {acknowledgementBody} publication(s) on \
        the item's delivery replies {repr replies}, although an exhausted delivery is terminated"]

/-- The problems the run's `Then` observed: the attempts, the dead letter, the
termination and its order, the silent inbox, the absent acknowledgement, and
the run's typed end. -/
private def problems (rows : List Trace.TraceRow) (cid counter : Nat)
    (times : List Nat) (receipts : List String) : List String :=
  let attempt := attemptProblems counter times
  let rest : Except String (List String) := do
    let works := worksOn rows cid
    let body ←
      match works with
      | [traced] => pure traced.work.body
      | [] =>
        throw s!"the broker trace shows no work publication on \
            {repr JetStreamDlq.workSubject} on the service connection"
      | found =>
        throw s!"the broker trace shows {found.length} work publications on \
            {repr JetStreamDlq.workSubject} on the service connection, expected exactly one"
    let letters := (onConnection rows cid).filter fun publication =>
      publication.direction == .inbound && publication.subject == JetStreamDlq.deadLetterSubject
    pure <|
      letterProblems rows cid body
      ++ terminationProblems rows cid letters.head?
      ++ inboxProblems rows cid itemInbox receipts
      ++ acknowledgementProblems rows cid
  attempt ++ (match rest with | .ok found => found | .error message => [message])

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
    let admin ← startClient port "jdp2-admin"
    try
      ensureAll admin
    finally
      let _ ← admin.close
    let observer ← startClient port "jdp2-observer"
    try
      let _deadLetterSubscription ← subscribeOn observer JetStreamDlq.deadLetterSubject
      let itemSubscription ← subscribeOn observer itemInbox
      flushObserver observer
      let client ← startClient port "jdp2-service"
      try
        let counter ← IO.mkRef (0 : Nat)
        let times ← IO.mkRef ([] : List Nat)
        let policy ← Nats.JetStream.Service.Policy.new JetStreamDlq.policyConfig
        let binding : Service.Binding Client Nats.Transport.TCP.Subscription ClientError :=
          { JetStreamDlq.binding (JetStreamDlq.clientResult client) with
            handler := fun message address => do
              let now ← IO.monoMsNow
              counter.modify (· + 1)
              times.modify (fun readings => readings ++ [now])
              JetStreamDlq.handleDelivery message address }
        let task : RunTask ←
          IO.asTask (Nats.JetStream.Service.Policy.run policy binding client)
        let cid ← awaitDeliverySubscription ((← IO.monoMsNow) + 10000)
        publishWork client itemInbox itemBody
        awaitSettlement cid ((← IO.monoMsNow) + 15000)
        match ← client.close with
        | .error error =>
          throw (IO.userError s!"closing the service client was refused: {error.message}")
        | .ok () => pure ()
        let outcome ← Trace.waitFor "the policy run to end" ((← IO.monoMsNow) + 10000) do
          if ← IO.hasFinished task then
            pure (some (← IO.wait task))
          else
            pure none
        let receipts ← drain itemSubscription
        let rows ← readTrace
        let observed := problems rows cid (← counter.get) (← times.get) receipts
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

end JetStreamDlqDeadLetterContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  JetStreamDlqDeadLetterContract.runScenario args
