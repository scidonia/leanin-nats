/-
  Checks for `Nats.JetStream.Runtime.Flow`: flow-control replies, idle
  heartbeats and ordered delivery above the push runtime.

  The scenarios drive the public `Flow.run` against injected operations backed
  by `IO.Ref`s, so the transport is a scripted subscription rather than a
  broker.  The fake carries the push runtime's own surface plus the two
  operations Flow adds — an empty-body `reply` and a bounded `nextWithin` — and
  keeps one ordered log of what the runtime asked: the subscription, the
  interest flush, every read, every handler invocation, every settlement and
  every control reply.  A control reply's refusal is scripted, so the check
  observes whether a refused first publish stops the queued ones behind it.

  The checks cover the drain the contract promises: an accepted delivery's work
  ticket and the caller's running handler both withhold a flow-control reply
  under the explicit and cumulative policies and under `.none`; an active
  duplicate is forwarded without a second ticket and a negative acknowledgement
  keeps the ticket until the deferred retry runs; a redelivery that arrives
  after the negative acknowledgement is a new attempt with a new ticket; a
  stale redelivery of an accepted or terminated sequence withholds nothing; an
  idle heartbeat refreshes the monotonic deadline and its silence is the typed
  stall; ordered mode forwards the expected sequence, refuses a gap without
  invoking the handler, and keeps reading; a deferred retry taken under the
  pending bound refuses the next sequence without a ticket while the queued
  flow-control reply waits for that retry's accepted acknowledgement; and a
  reply batch already publishing is not overlapped by a later batch.  A handler
  the check holds on a latch runs beside the reading loop, and the scripted
  reads block at the subscription's end so a reply that the contract withholds
  is observed as absent rather than inferred from timing.
-/
import Nats.JetStream.Runtime.Flow
import NatsTest.Harness

namespace NatsTest.JetStream.RuntimeFlow

open NatsTest
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime

/-- The subject the consumer's server delivers messages to. -/
private def deliverySubject : String := "deliveries.ORDERS.C"

/-- The reply subject a flow-control request names. -/
private def firstFlowControlSubject : String := "$JS.FC.ORDERS.C.1"

/-- A second flow-control reply subject, distinct from the first so a second
attempt is visible in the record. -/
private def secondFlowControlSubject : String := "$JS.FC.ORDERS.C.2"

/-- A third flow-control reply subject, used for the flow-control policy's
scripted parity run. -/
private def thirdFlowControlSubject : String := "$JS.FC.ORDERS.C.3"

/-- The stalled reply subject an idle heartbeat may carry. -/
private def heartbeatStalledSubject : String := "$JS.FC.ORDERS.C.HB"

/-- The transport error a refused control reply reports. -/
private def replyRefusal : String := "the control reply was refused"

/-- The transport error a refused settlement reports. -/
private def settlementRefusal : String := "the settlement was refused"

/-- How long a gated handler waits for its release before reporting that the
release never arrived. -/
private def gateDeadlineMs : Nat := 30000

/-- How long a check waits for a dispatch, a read, or a run's completion. -/
private def eventDeadlineMs : Nat := 10000

/-- How long a check watches for a control reply that must be withheld while
work is outstanding. -/
private def withholdWindowMs : Nat := 1000

/-- Sleep between two readings of what a scripted run produced. -/
private def pause : IO Unit := IO.sleep 5

/-- Poll `ready` until it holds or the absolute `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadline then
    return false
  else do
    pause
    pollUntil deadline ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
private def awaitPromiseWithin (promise : IO.Promise Unit)
    (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds)
    (do return (← IO.Promise.isResolved promise))

/-- Wait for the latch a gated handler holds.  A release that never comes is
reported rather than waited for. -/
private partial def waitForRelease (release : IO.Promise Unit)
    (deadline : Nat) : IO Unit := do
  if ← IO.Promise.isResolved release then
    return ()
  else if (← IO.monoMsNow) ≥ deadline then
    throw (IO.userError "the handler's release never arrived")
  else do
    pause
    waitForRelease release deadline

/-- One operation the runtime asked of the transport, or the handler it
invoked, in the order it happened. -/
private inductive Effect where
  /-- Claim the consumer's delivery subject. -/
  | subscribe (subject : String)
  /-- Wait for the transport to acknowledge the interest, up to a limit. -/
  | flush (milliseconds : Nat)
  /-- The unbounded read that yielded a message. -/
  | next (message : Nats.Msg)
  /-- One bounded read, with the milliseconds it was given. -/
  | nextWithin (milliseconds : Nat)
  /-- Withdraw the subscription. -/
  | unsubscribe
  /-- The caller's handler, with the message and address it received. -/
  | handler (message : Nats.Msg) (address : Option AckAddress)
  /-- Publish one settlement on a delivery's exact reply subject. -/
  | settle (reply : String) (settlement : Delivery.Settlement)
  /-- Publish an empty control body on a control message's reply subject. -/
  | reply (subject : String)
  deriving Repr, BEq

/-- What one scripted bounded read produced, and the fake clock it leaves. -/
private inductive TimedArrival where
  /-- A message arrived. -/
  | message (message : Nats.Msg) (clockAfter : Nat)
  /-- The bound elapsed with no message. -/
  | silent (clockAfter : Nat)
  /-- The subscription ended. -/
  | ended (clockAfter : Nat)

/-- One scripted run's state: the messages still to read, the bounded reads,
the ordered effects, the flow replies attempted, the settlements accepted, the
refusals, and the fake clock and read gate the scenario scripts. -/
private structure Script where
  /-- The messages the unbounded read still yields, in order. -/
  remaining : IO.Ref (List Nats.Msg)
  /-- The bounded reads still to script, in order. -/
  timed : IO.Ref (List TimedArrival)
  /-- Every operation the runtime asked and every settlement it published, in
  the order it happened. -/
  effects : IO.Ref (List Effect)
  /-- Every control reply the runtime attempted, in order. -/
  replies : IO.Ref (List String)
  /-- Every settlement the transport accepted, in the order it was published. -/
  settlements : IO.Ref (List (String × Delivery.Settlement))
  /-- The reply subjects whose settlement the transport refuses. -/
  settleRefusals : IO.Ref (List String)
  /-- Whether the transport refuses the first control reply it is asked for. -/
  refuseFirstReply : IO.Ref Bool
  /-- The fake monotonic clock, in milliseconds. -/
  clock : IO.Ref Nat
  /-- Whether an empty read waits instead of reporting the subscription ended. -/
  holdEmptyRead : IO.Ref Bool
  /-- Resolved when that waiting read may report the subscription ended. -/
  closeReads : IO.Ref Bool
  /-- Whether the read reached its wait. -/
  readBlocked : IO.Ref Bool
  /-- Whether an accepted negative acknowledgement arms the clock gate. -/
  armNakGate : IO.Ref Bool
  /-- Whether the clock read after an accepted negative acknowledgement waits. -/
  gateNextNow : IO.Ref Bool
  /-- Whether a gated clock read has been reached. -/
  nowGated : IO.Ref Bool
  /-- Resolved when the gated clock read may return. -/
  nowRelease : IO.Promise Unit
  /-- The reply subject whose publication waits for `replyRelease`, so a batch
  that is still publishing is observable. -/
  replyGate : IO.Ref (Option String)
  /-- Whether a gated reply attempt has been reached. -/
  replyGateReached : IO.Ref Bool
  /-- Resolved when the gated reply attempt may return. -/
  replyRelease : IO.Promise Unit

/-- A fresh script over `messages`, with the fake clock starting at 10. -/
private def newScript (messages : List Nats.Msg) : IO Script := do
  let remaining ← IO.mkRef messages
  let timed ← IO.mkRef ([] : List TimedArrival)
  let effects ← IO.mkRef ([] : List Effect)
  let replies ← IO.mkRef ([] : List String)
  let settlements ← IO.mkRef ([] : List (String × Delivery.Settlement))
  let settleRefusals ← IO.mkRef ([] : List String)
  let refuseFirstReply ← IO.mkRef false
  let clock ← IO.mkRef 10
  let holdEmptyRead ← IO.mkRef false
  let closeReads ← IO.mkRef false
  let readBlocked ← IO.mkRef false
  let armNakGate ← IO.mkRef false
  let gateNextNow ← IO.mkRef false
  let nowGated ← IO.mkRef false
  let nowRelease ← IO.Promise.new
  let replyGate ← IO.mkRef (none : Option String)
  let replyGateReached ← IO.mkRef false
  let replyRelease ← IO.Promise.new
  let script : Script :=
    { remaining
      timed
      effects
      replies
      settlements
      settleRefusals
      refuseFirstReply
      clock
      holdEmptyRead
      closeReads
      readBlocked
      armNakGate
      gateNextNow
      nowGated
      nowRelease
      replyGate
      replyGateReached
      replyRelease }
  return script

/-- Wait for a message to be appended, or for the run to close the reads. -/
private partial def awaitReadable (script : Script) : IO Unit := do
  let remaining ← script.remaining.get
  if !remaining.isEmpty then
    return ()
  else if ← script.closeReads.get then
    return ()
  else do
    pause
    awaitReadable script

/-- The scripted transport: the push runtime's surface plus the control reply
and the bounded read, with one ordered record of what the runtime asked.

A settlement or a control reply the scenario scripts is refused instead of
recorded as accepted, so a run that publishes past a refusal is visible. -/
private def scriptOps (script : Script) : Flow.Ops Unit Unit String :=
  { push :=
      { subscribe := fun _ subject => do
          script.effects.modify (fun effects => effects ++ [.subscribe subject])
          pure (.ok ())
        unsubscribe := fun _ _ => do
          script.effects.modify (fun effects => effects ++ [.unsubscribe])
          script.closeReads.set true
          pure (.ok ())
        next := fun _ => do
          let remaining ← script.remaining.get
          match remaining with
          | [] => do
            if ← script.holdEmptyRead.get then
              script.readBlocked.set true
              awaitReadable script
              let after ← script.remaining.get
              match after with
              | [] => pure none
              | message :: rest => do
                script.remaining.set rest
                script.effects.modify
                  (fun effects => effects ++ [.next message])
                pure (some message)
            else
              pure none
          | message :: rest => do
            script.remaining.set rest
            script.effects.modify
              (fun effects => effects ++ [.next message])
            pure (some message)
        settle := fun _ reply settlement => do
          script.effects.modify
            (fun effects => effects ++ [.settle reply settlement])
          let refusals ← script.settleRefusals.get
          if refusals.contains reply then
            pure (.error settlementRefusal)
          else do
            script.settlements.modify
              (fun settlements => settlements ++ [(reply, settlement)])
            match settlement with
            | .nak _ =>
              if ← script.armNakGate.get then do
                script.armNakGate.set false
                script.gateNextNow.set true
              else
                pure ()
            | _ => pure ()
            pure (.ok ())
        nowMs := do
          if ← script.gateNextNow.get then do
            script.gateNextNow.set false
            script.nowGated.set true
            waitForRelease script.nowRelease
              ((← IO.monoMsNow) + gateDeadlineMs)
          script.clock.get
        flush := fun _ milliseconds => do
          script.effects.modify
            (fun effects => effects ++ [.flush milliseconds])
          pure (.ok ())
        errorMessage := id }
    reply := fun _ subject => do
      script.effects.modify (fun effects => effects ++ [.reply subject])
      let prior ← script.replies.get
      script.replies.modify (fun replies => replies ++ [subject])
      if (← script.replyGate.get) == some subject then do
        script.replyGateReached.set true
        waitForRelease script.replyRelease
          ((← IO.monoMsNow) + gateDeadlineMs)
      if (← script.refuseFirstReply.get) && prior.isEmpty then
        pure (.error replyRefusal)
      else
        pure (.ok ())
    nextWithin := fun _ milliseconds => do
      script.effects.modify
        (fun effects => effects ++ [.nextWithin milliseconds])
      let arrivals ← script.timed.get
      match arrivals with
      | [] => pure (.ok (Flow.Arrival.ended))
      | arrival :: rest => do
        script.timed.set rest
        match arrival with
        | .message message clockAfter => do
          script.clock.set clockAfter
          pure (.ok (Flow.Arrival.message message))
        | .silent clockAfter => do
          script.clock.set clockAfter
          pure (.ok (Flow.Arrival.silent))
        | .ended clockAfter => do
          script.clock.set clockAfter
          pure (.ok (Flow.Arrival.ended)) }

/-- Run one scripted loop. -/
private def execute (script : Script) (config : Flow.Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome) :
    IO (Except (Flow.Failure String) Flow.Report) :=
  Flow.run (scriptOps script) () config handler

/-- Start one scripted loop on its own task, so the check can act while a
handler is held. -/
private def start (script : Script) (config : Flow.Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome) :
    IO (Task (Except IO.Error
      (Except (Flow.Failure String) Flow.Report))) :=
  IO.asTask (execute script config handler)

/-- Wait for a started loop to finish; `none` when it did not finish inside
the deadline. -/
private def awaitRun
    (task : Task (Except IO.Error
      (Except (Flow.Failure String) Flow.Report))) :
    IO (Option (Except (Flow.Failure String) Flow.Report)) := do
  if ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
      (do return (← IO.hasFinished task)) then
    match ← IO.wait task with
    | .ok outcome => pure (some outcome)
    | .error failure =>
      throw (IO.userError s!"the scripted loop task failed: {failure}")
  else
    pure none

/-- The version-1 acknowledgement subject naming `address`.  A scripted
delivery's reply bytes and the address its handler receives are derived from
the same address, so the two cannot disagree. -/
private def acknowledgementSubject (address : AckAddress) : String :=
  String.intercalate "."
    [ "$JS", "ACK", address.stream, address.consumer
    , toString address.delivery, toString address.streamSeq
    , toString address.consumerSeq, toString address.timestamp
    , toString address.pending ]

/-- The acknowledgement address a scripted delivery carries. -/
private def scriptedAddress (delivery streamSeq consumerSeq : Nat) :
    AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery
    streamSeq
    consumerSeq
    timestamp := 1700000000000000000 + streamSeq
    pending := 9 }

/-- The delivery `address` names, pushed on the consumer's delivery subject,
carrying `payload`. -/
private def addressedMessage (address : AckAddress) (payload : String) :
    Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfString (acknowledgementSubject address))
    payload := viewOfString payload }

/-- A flow-control request: status 100 with the description the server sends,
answered on the reply subject it names. -/
private def flowControlMessage (reply : String) : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfString reply)
    headers := some
      { status := some
          { code := 100, description := viewOfString "FlowControl Request" } }
    payload := default }

/-- An idle heartbeat: status 100 with the server's description, optionally
carrying the reply subject of a flow-control request the server waits on. -/
private def heartbeatMessage (stalled : Option String) : Nats.Msg :=
  { subject := viewOfString deliverySubject
    headers := some
      { status := some
          { code := 100, description := viewOfString "Idle Heartbeat" }
        fields :=
          match stalled with
          | none => []
          | some reply =>
            [(viewOfString "Nats-Consumer-Stalled", viewOfString reply)] }
    payload := default }

/-- The flow loop's configuration for one check. -/
private def configWith (ackPolicy : AckPolicy)
    (heartbeatTimeoutMs : Option Nat := none)
    (orderedFrom : Option Nat := none)
    (maxAckPending : Option Nat := none) : Flow.Config :=
  { push :=
      { delivery :=
          { ackPolicy
            ackWait := 30
            maxDeliver := some 3
            maxAckPending }
        subject := deliverySubject }
    heartbeatTimeoutMs
    orderedFrom }

/-- One scripted run's observations: whether its assertions held and, in
words, what it produced. -/
private structure Observation where
  /-- Whether the run's assertions held. -/
  ok : Bool
  /-- What the run produced, for the combined check's failure summary. -/
  detail : String

/-- The first index at which `predicate` holds. -/
private def firstIndex? (predicate : Effect → Bool) : List Effect → Option Nat
  | [] => none
  | effect :: rest =>
    if predicate effect then some 0
    else (firstIndex? predicate rest).map (fun index => index + 1)

/-- Whether an effect the predicate selects appears in the record. -/
private def effectPresent (predicate : Effect → Bool)
    (effects : List Effect) : Bool :=
  (firstIndex? predicate effects).isSome

/-- Whether the run recorded this exact effect. -/
private def recorded (script : Script) (effect : Effect) : IO Bool := do
  let effects ← script.effects.get
  return effects.contains effect

/-- The messages a handler received, in the order it received them. -/
private def handlerMessages (effects : List Effect) : List Nats.Msg :=
  effects.filterMap fun effect =>
    match effect with
    | .handler message _ => some message
    | _ => none

/-- Whether the transport accepted this settlement. -/
private def accepted (script : Script) (subject : String)
    (settlement : Delivery.Settlement) : IO Bool := do
  let settlements ← script.settlements.get
  return settlements.contains (subject, settlement)

/-- The failure a run reported, when it did not return a clean report. -/
private def runFailure? (outcome : Except (Flow.Failure String) Flow.Report) :
    Option (Flow.Failure String) :=
  match outcome with
  | .error failure => some failure
  | .ok _ => none

/-- The report a clean run returned. -/
private def runReport? (outcome : Except (Flow.Failure String) Flow.Report) :
    Option Flow.Report :=
  match outcome with
  | .ok report => some report
  | .error _ => none

/-- Report several observations of one requirement as one check; a scaffold
failure is reported as the check's own failure rather than aborting the
module. -/
private def attempt (name : String) (observations : IO (List Observation)) :
    IO Result := do
  try
    let observed ← observations
    check name (observed.all (fun observation => observation.ok))
      (String.intercalate "; "
        (observed.map (fun observation => observation.detail)))
  catch error =>
    check name false s!"the scenario could not run: {error}"

/-- F1 under `.explicit` or `.all`: a delivery's handler is held, a
flow-control request arrives while it runs, and the reply is published only
after the handler returns and its accepted settlement retires the work
ticket.  The request reaches no handler and is answered on its own reply
subject, after the settlement in the record. -/
private def flowControlWaitsRun (policy : AckPolicy) (subject : String) :
    IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let request := flowControlMessage subject
  let replySubject := acknowledgementSubject address
  let script ← newScript [message, request]
  script.holdEmptyRead.set true
  let release ← IO.Promise.new
  let started ← IO.Promise.new
  let seen ← IO.mkRef (none : Option (Nats.Msg × Option AckAddress))
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      seen.set (some (received, receivedAddress))
      IO.Promise.resolve () started
      waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
      pure .ack
  let task ← start script (configWith policy) handler
  let held ← awaitPromiseWithin started eventDeadlineMs
  let requestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next request))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  IO.sleep withholdWindowMs.toUInt32
  let withheld ← script.replies.get
  IO.Promise.resolve () release
  let replied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies.contains subject)
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let pair ← seen.get
  let settleFirst := firstIndex? (fun effect =>
      match effect with
      | .settle reply settlement =>
        reply == replySubject && settlement == Delivery.Settlement.ack
      | _ => false) effects
  let replyFirst := firstIndex? (fun effect =>
      match effect with
      | .reply published => published == subject
      | _ => false) effects
  let settlementBeforeReply :=
    match settleFirst, replyFirst with
    | some settle, some reply => decide (settle < reply)
    | _, _ => false
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        held && requestRead && waiting && withheld.isEmpty && replied &&
          replies == [subject] && settlementBeforeReply &&
          settlements == [(replySubject, Delivery.Settlement.ack)] &&
          pair == some (message, some address) && completed
      detail :=
        s!"held {held}, request read {requestRead}, read waiting {waiting}, \
           withheld {repr withheld}, replied {replied}, replies {repr replies}, \
           settlement before reply {settlementBeforeReply}, \
           settlements {repr settlements}, handled {repr pair}, \
           outcome {repr outcome?}" }

/-- The flow-control reply waits for both the accepted work and the handler
under the explicit and the cumulative acknowledgement policy. -/
def flowControlWaitsForDrain : IO Result := do
  let name :=
    "a flow-control reply waits for the accepted delivery and the running \
     handler under the explicit and cumulative policies"
  attempt name do
    let explicit ← flowControlWaitsRun .explicit firstFlowControlSubject
    let cumulative ← flowControlWaitsRun .all secondFlowControlSubject
    pure [explicit, cumulative]

/-- Under `.flowControl`, the accepted delivery takes its ticket and the
flow-control reply waits for the handler and its accepted settlement, exactly
as under `.all`. -/
def flowControlPolicyWithholdsReply : IO Result := do
  let name :=
    "under the flow_control acknowledgement policy, a flow-control reply waits \
     for the accepted delivery and the running handler"
  attempt name do
    let parity ← flowControlWaitsRun .flowControl thirdFlowControlSubject
    pure [parity]

/-- F1 under `.none`: the loop dispatches and settles nothing, its ticket
retires when the handler returns, and only then is the flow-control reply
published.  No settlement appears in the record. -/
private def noneDrainRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let request := flowControlMessage firstFlowControlSubject
  let script ← newScript [message, request]
  script.holdEmptyRead.set true
  let release ← IO.Promise.new
  let started ← IO.Promise.new
  let seen ← IO.mkRef (none : Option (Nats.Msg × Option AckAddress))
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      seen.set (some (received, receivedAddress))
      IO.Promise.resolve () started
      waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
      pure .ack
  let task ← start script (configWith .none) handler
  let held ← awaitPromiseWithin started eventDeadlineMs
  let requestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next request))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  IO.sleep withholdWindowMs.toUInt32
  let withheld ← script.replies.get
  IO.Promise.resolve () release
  let replied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies.contains firstFlowControlSubject)
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let pair ← seen.get
  let handlerAt := firstIndex? (fun effect =>
      match effect with
      | .handler received _ => received == message
      | _ => false) effects
  let replyAt := firstIndex? (fun effect =>
      match effect with
      | .reply published => published == firstFlowControlSubject
      | _ => false) effects
  let handlerBeforeReply :=
    match handlerAt, replyAt with
    | some handled, some replied => decide (handled < replied)
    | _, _ => false
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        held && requestRead && waiting && withheld.isEmpty && replied &&
          replies == [firstFlowControlSubject] && settlements.isEmpty &&
          handlerBeforeReply && pair == some (message, some address) &&
          completed
      detail :=
        s!"held {held}, request read {requestRead}, read waiting {waiting}, \
           withheld {repr withheld}, replied {replied}, replies {repr replies}, \
           settlements {repr settlements}, handler before reply \
           {handlerBeforeReply}, handled {repr pair}, outcome {repr outcome?}" }

/-- A consumer whose policy is none publishes its flow-control reply only
after its handler returns, and publishes no settlement. -/
def nonePublishesAfterHandler : IO Result := do
  let name :=
    "a consumer whose policy is none publishes its flow-control reply only \
     after its handler returns"
  attempt name do
    let dispatchOnly ← noneDrainRun
    pure [dispatchOnly]

/-- F1 with a deferred retry: the first delivery's handler is held, its
redelivery arrives while it runs so the push runtime defers it, a
flow-control request is queued, and the handler rejects the delivery.  The
negative acknowledgement's accepted settlement keeps the work ticket, the
deferred copy is returned to the handler, and the reply is withheld until the
retry returns. -/
private def deferredRetryRun : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let duplicate := scriptedAddress 2 7 1
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let duplicateMessage := addressedMessage duplicate "orders.created:7"
  let request := flowControlMessage firstFlowControlSubject
  let earlierReply := acknowledgementSubject earlier
  let duplicateReply := acknowledgementSubject duplicate
  let script ← newScript [earlierMessage, duplicateMessage, request]
  script.holdEmptyRead.set true
  let firstRelease ← IO.Promise.new
  let retryRelease ← IO.Promise.new
  let retryStarted ← IO.Promise.new
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      if received == earlierMessage then do
        waitForRelease firstRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .nak
      else if received == duplicateMessage then do
        IO.Promise.resolve () retryStarted
        waitForRelease retryRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .ack
      else
        pure .ack
  let task ← start script (configWith .explicit) handler
  let duplicateRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next duplicateMessage))
  let requestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next request))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheldBeforeRelease ← script.replies.get
  script.armNakGate.set true
  IO.Promise.resolve () firstRelease
  let gated ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.nowGated.get)
  let nakAccepted ← accepted script earlierReply (Delivery.Settlement.nak 10)
  let withheldAfterSettlement ← script.replies.get
  IO.Promise.resolve () script.nowRelease
  let retryRan ← awaitPromiseWithin retryStarted eventDeadlineMs
  let withheldDuringRetry ← script.replies.get
  IO.Promise.resolve () retryRelease
  let replied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies.contains firstFlowControlSubject)
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let handled := handlerMessages effects
  let retryAt := firstIndex? (fun effect =>
      match effect with
      | .handler received _ => received == duplicateMessage
      | _ => false) effects
  let replyAt := firstIndex? (fun effect =>
      match effect with
      | .reply published => published == firstFlowControlSubject
      | _ => false) effects
  let retryAckAt := firstIndex? (fun effect =>
      match effect with
      | .settle settledReply .ack => settledReply == duplicateReply
      | _ => false) effects
  let retryAckBeforeReply :=
    match retryAckAt, replyAt with
    | some acked, some published => decide (acked < published)
    | _, _ => false
  let retryBeforeReply :=
    match retryAt, replyAt with
    | some retried, some published => decide (retried < published)
    | _, _ => false
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        duplicateRead && requestRead && waiting &&
          withheldBeforeRelease.isEmpty && gated && nakAccepted &&
          withheldAfterSettlement.isEmpty && retryRan &&
          withheldDuringRetry.isEmpty && replied &&
          replies == [firstFlowControlSubject] && retryBeforeReply &&
          retryAckBeforeReply &&
          settlements ==
            [ (earlierReply, Delivery.Settlement.nak 10)
            , (duplicateReply, Delivery.Settlement.ack) ] &&
          handled == [earlierMessage, duplicateMessage] && completed
      detail :=
        s!"duplicate read {duplicateRead}, request read {requestRead}, \
           read waiting {waiting}, withheld before release \
           {repr withheldBeforeRelease}, clock gate reached {gated}, nak \
           accepted {nakAccepted}, withheld after settlement \
           {repr withheldAfterSettlement}, retry ran {retryRan}, withheld \
           during retry {repr withheldDuringRetry}, replied {replied}, replies \
           {repr replies}, retry before reply {retryBeforeReply}, retry ACK \
           before reply {retryAckBeforeReply}, settlements \
           {repr settlements}, handled {repr handled}, outcome \
           {repr outcome?}" }

/-- A negative acknowledgement keeps its ticket through the deferred retry
that it started, so the flow-control reply waits for the retry. -/
def deferredRetryPreservesTicket : IO Result := do
  let name :=
    "a negative acknowledgement keeps its work ticket until the deferred \
     retry runs, and the flow-control reply waits for the retry"
  attempt name do
    let retried ← deferredRetryRun
    pure [retried]

/-- F1 without a deferred copy: the delivery's handler is held, a
flow-control request arrives, and the handler rejects the delivery.  No
redelivery was read while the handler ran, so the accepted negative
acknowledgement retires the ticket and the reply is published.  A later
redelivery is a new attempt with a new ticket, and a second request is
withheld until that attempt returns. -/
private def freshRedeliveryRun : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let fresh := scriptedAddress 2 7 1
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let freshMessage := addressedMessage fresh "orders.created:7"
  let firstRequest := flowControlMessage firstFlowControlSubject
  let secondRequest := flowControlMessage secondFlowControlSubject
  let earlierReply := acknowledgementSubject earlier
  let freshReply := acknowledgementSubject fresh
  let script ← newScript [earlierMessage, firstRequest]
  script.holdEmptyRead.set true
  let firstRelease ← IO.Promise.new
  let freshRelease ← IO.Promise.new
  let freshStarted ← IO.Promise.new
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      if received == earlierMessage then do
        waitForRelease firstRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .nak
      else if received == freshMessage then do
        IO.Promise.resolve () freshStarted
        waitForRelease freshRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .ack
      else
        pure .ack
  let task ← start script (configWith .explicit) handler
  let firstRequestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next firstRequest))
  let firstWaiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheldBeforeRelease ← script.replies.get
  IO.Promise.resolve () firstRelease
  let nakAccepted ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (accepted script earlierReply (Delivery.Settlement.nak 10))
  let firstReplied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies == [firstFlowControlSubject])
  script.readBlocked.set false
  script.remaining.modify
    (fun messages => messages ++ [freshMessage, secondRequest])
  let freshRan ← awaitPromiseWithin freshStarted eventDeadlineMs
  let secondRequestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next secondRequest))
  let secondWaiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheldAfterFresh ← script.replies.get
  IO.Promise.resolve () freshRelease
  let secondReplied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies == [firstFlowControlSubject, secondFlowControlSubject])
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let handled := handlerMessages effects
  let freshAt := firstIndex? (fun effect =>
      match effect with
      | .handler received _ => received == freshMessage
      | _ => false) effects
  let secondReplyAt := firstIndex? (fun effect =>
      match effect with
      | .reply published => published == secondFlowControlSubject
      | _ => false) effects
  let freshBeforeReply :=
    match freshAt, secondReplyAt with
    | some retried, some published => decide (retried < published)
    | _, _ => false
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        firstRequestRead && firstWaiting && withheldBeforeRelease.isEmpty &&
          nakAccepted && firstReplied && freshRan && secondRequestRead &&
          secondWaiting && withheldAfterFresh == [firstFlowControlSubject] &&
          secondReplied &&
          replies == [firstFlowControlSubject, secondFlowControlSubject] &&
          freshBeforeReply &&
          settlements ==
            [ (earlierReply, Delivery.Settlement.nak 10)
            , (freshReply, Delivery.Settlement.ack) ] &&
          handled == [earlierMessage, freshMessage] && completed
      detail :=
        s!"first request read {firstRequestRead}, first waiting \
           {firstWaiting}, withheld before release {repr withheldBeforeRelease}, \
           nak accepted {nakAccepted}, first replied {firstReplied}, fresh ran \
           {freshRan}, second request read {secondRequestRead}, second waiting \
           {secondWaiting}, withheld after fresh {repr withheldAfterFresh}, \
           second replied {secondReplied}, replies {repr replies}, fresh \
           before reply {freshBeforeReply}, settlements {repr settlements}, \
           handled {repr handled}, outcome {repr outcome?}" }

/-- A redelivery that arrives after the negative acknowledgement is a new
attempt with a new ticket, so a later flow-control reply waits for it. -/
def freshRedeliveryTakesNewTicket : IO Result := do
  let name :=
    "a redelivery that arrives after a negative acknowledgement is a new \
     attempt whose work withholds a later flow-control reply"
  attempt name do
    let fresh ← freshRedeliveryRun
    pure [fresh]

/-- One terminal repeat run: the delivery is decided `settlement`/`outcome`,
its handler is released, and then a stale copy of the same stream sequence and
a flow-control request arrive.  The stale copy reaches no handler and takes no
ticket, so the request is answered at once. -/
private def terminalRepeatRun (outcome : Push.Outcome)
    (settlement : Delivery.Settlement) : IO Observation := do
  let first := scriptedAddress 1 7 1
  let stale := scriptedAddress 2 7 1
  let firstMessage := addressedMessage first "orders.created:7"
  let staleMessage := addressedMessage stale "orders.created:7"
  let request := flowControlMessage firstFlowControlSubject
  let firstReply := acknowledgementSubject first
  let script ← newScript [firstMessage]
  script.holdEmptyRead.set true
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      pure outcome
  let task ← start script (configWith .explicit) handler
  let settled ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (accepted script firstReply settlement)
  script.remaining.modify
    (fun messages => messages ++ [staleMessage, request])
  let requestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next request))
  let replied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies.contains firstFlowControlSubject)
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let handled := handlerMessages effects
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        settled && requestRead && replied &&
          replies == [firstFlowControlSubject] &&
          settlements == [(firstReply, settlement)] &&
          handled == [firstMessage] && completed
      detail :=
        s!"settled {settled}, request read {requestRead}, replied {replied}, \
           replies {repr replies}, settlements {repr settlements}, \
           handled {repr handled}, outcome {repr outcome?}" }

/-- Only an accept or a term makes a repeat stale: under each, the repeat
neither reaches the handler nor withholds a flow-control reply. -/
def terminalRepeatWithholdsNothing : IO Result := do
  let name :=
    "a stale repeat of an accepted or terminated sequence neither reaches \
     the handler nor withholds a flow-control reply"
  attempt name do
    let acknowledged ← terminalRepeatRun .ack Delivery.Settlement.ack
    let terminated ← terminalRepeatRun .term Delivery.Settlement.term
    pure [acknowledged, terminated]

/-- F2: an idle heartbeat carrying a stalled reply subject refreshes the
monotonic deadline and is answered at once; the silence after it is the typed
stall.  The second bounded read is given the full configured timeout rather
than the remainder of the deadline established before the heartbeat. -/
private def heartbeatRun : IO Observation := do
  let stalled := heartbeatStalledSubject
  let heartbeat := heartbeatMessage (some stalled)
  let script ← newScript []
  script.timed.set
    [ .message heartbeat 20
    , .silent 120 ]
  let outcome ← execute script (configWith .none (some 100))
    (fun _ _ => pure .ack)
  let effects ← script.effects.get
  let replies ← script.replies.get
  let bounds := effects.filterMap fun effect =>
    match effect with
    | .nextWithin milliseconds => some milliseconds
    | _ => none
  let stalledTyped : Bool := runFailure? outcome == some (Flow.Failure.stalled 100)
  let answered := effectPresent (fun effect =>
    match effect with
    | .reply published => published == stalled
    | _ => false) effects
  pure
    { ok :=
        bounds == [100, 100] && replies == [stalled] && answered &&
          stalledTyped
      detail :=
        s!"bounded reads {repr bounds}, replies {repr replies}, answered \
           {answered}, outcome {repr outcome}" }

/-- An idle heartbeat refreshes the flow-control deadline, its stalled subject
is answered, and the silence after it is the typed stall. -/
def heartbeatRefreshesAndStalls : IO Result := do
  let name :=
    "an idle heartbeat refreshes the flow-control deadline, its stalled \
     subject is answered, and the silence after it is the typed stall"
  attempt name do
    let heartbeat ← heartbeatRun
    pure [heartbeat]

/-- F3: ordered mode forwards the expected stream sequence, refuses a gap
without invoking the handler, records the gap, and goes on to forward the
sequence that fills it. -/
private def orderedGapRun : IO Observation := do
  let first := scriptedAddress 1 7 1
  let missing := scriptedAddress 1 9 2
  let filled := scriptedAddress 1 8 3
  let firstMessage := addressedMessage first "orders.created:7"
  let missingMessage := addressedMessage missing "orders.created:9"
  let filledMessage := addressedMessage filled "orders.created:8"
  let script ← newScript [firstMessage, missingMessage, filledMessage]
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      pure .ack
  let outcome ← execute script (configWith .none none (some 7)) handler
  let effects ← script.effects.get
  let handled := handlerMessages effects
  let expectedReport : Flow.Report :=
    { gaps := [{ expected := 8, received := 9 }] }
  let completed : Bool := runReport? outcome == some expectedReport
  -- Handlers execute concurrently, so their completion order is not asserted;
  -- each expected message must be handled exactly once.
  pure
    { ok :=
        handled.length == 2 && handled.contains firstMessage &&
          handled.contains filledMessage && completed &&
          !handled.contains missingMessage
      detail :=
        s!"handled {repr handled}, outcome {repr outcome}" }

/-- Ordered mode forwards the expected sequence, refuses a gap without
invoking its handler, and keeps reading the sequence that fills it. -/
def orderedGapRefused : IO Result := do
  let name :=
    "ordered mode forwards the expected sequence, refuses a gap without \
     invoking the handler, and keeps reading"
  attempt name do
    let ordered ← orderedGapRun
    pure [ordered]

/-- F1's ordered-failure rule: two flow-control replies are queued while a
handler is held, and the first publish is refused.  The refusal stops the
queue, so the second reply is never attempted, and the first typed failure is
what the run reports. -/
private def refusedReplyRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let first := flowControlMessage firstFlowControlSubject
  let second := flowControlMessage secondFlowControlSubject
  let script ← newScript [message, first, second]
  script.holdEmptyRead.set true
  script.refuseFirstReply.set true
  let release ← IO.Promise.new
  let started ← IO.Promise.new
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun _ _ => do
      IO.Promise.resolve () started
      waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
      pure .ack
  let task ← start script (configWith .explicit) handler
  let held ← awaitPromiseWithin started eventDeadlineMs
  let firstRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next first))
  let secondRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next second))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheld ← script.replies.get
  IO.Promise.resolve () release
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let firstAttempts :=
    (effects.filter fun effect =>
      effect == .reply firstFlowControlSubject).length
  let secondAttempts :=
    (effects.filter fun effect =>
      effect == .reply secondFlowControlSubject).length
  let reported :=
    match outcome? with
    | some (.error (.transport error)) => error == replyRefusal
    | _ => false
  pure
    { ok :=
        held && firstRead && secondRead && waiting && withheld.isEmpty &&
          replies == [firstFlowControlSubject] && firstAttempts == 1 &&
          secondAttempts == 0 && reported
      detail :=
        s!"held {held}, first read {firstRead}, second read {secondRead}, \
           read waiting {waiting}, withheld {repr withheld}, replyCalls \
           {repr replies}, expected replyCalls \
           {repr [firstFlowControlSubject]}, first attempts {firstAttempts}, \
           second attempts {secondAttempts}, settlements {repr settlements}, \
           outcome {repr outcome?}" }

/-- A refused first flow-control reply stops the queued ones behind it and is
the failure the run reports. -/
def refusedReplyStopsLaterPublishes : IO Result := do
  let name :=
    "a refused first flow-control reply stops the queued replies behind it \
     and is the first typed failure the run reports"
  attempt name do
    let refused ← refusedReplyRun
    pure [refused]

/-- F1 under the pending bound: an accepted delivery is in flight, its
redelivery is deferred, and a flow-control request is queued.  The handler
rejects the delivery, so the negative acknowledgement is accepted and the clock
read that precedes the push runtime's deferred retry take is held.  A later
distinct sequence is delivered while that retry is still being admitted; the
pending bound refuses it, so it reaches no handler and takes no work ticket.
The retry is then entered and held, and its accepted acknowledgement is what
retires the outstanding work and publishes the queued reply. -/
private def pendingBoundRetryRun : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let duplicate := scriptedAddress 2 7 1
  let later := scriptedAddress 3 8 2
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let duplicateMessage := addressedMessage duplicate "orders.created:7"
  let laterMessage := addressedMessage later "orders.created:8"
  let request := flowControlMessage firstFlowControlSubject
  let earlierReply := acknowledgementSubject earlier
  let duplicateReply := acknowledgementSubject duplicate
  let laterReply := acknowledgementSubject later
  let script ← newScript [earlierMessage, duplicateMessage, request]
  script.holdEmptyRead.set true
  let firstRelease ← IO.Promise.new
  let retryRelease ← IO.Promise.new
  let retryStarted ← IO.Promise.new
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      if received == earlierMessage then do
        waitForRelease firstRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .nak
      else if received == duplicateMessage then do
        IO.Promise.resolve () retryStarted
        waitForRelease retryRelease ((← IO.monoMsNow) + gateDeadlineMs)
        pure .ack
      else
        pure .ack
  let task ← start script (configWith .explicit none none (some 1)) handler
  let duplicateRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next duplicateMessage))
  let requestRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next request))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheldBeforeRelease ← script.replies.get
  script.armNakGate.set true
  IO.Promise.resolve () firstRelease
  let gated ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.nowGated.get)
  let nakAccepted ← accepted script earlierReply (Delivery.Settlement.nak 10)
  let withheldAfterSettlement ← script.replies.get
  script.readBlocked.set false
  script.remaining.modify (fun messages => messages ++ [laterMessage])
  let laterRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next laterMessage))
  IO.Promise.resolve () script.nowRelease
  let retryRan ← awaitPromiseWithin retryStarted eventDeadlineMs
  let withheldDuringRetry ← script.replies.get
  let effectsDuringRetry ← script.effects.get
  let handledDuringRetry := handlerMessages effectsDuringRetry
  IO.Promise.resolve () retryRelease
  let replied ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let replies ← script.replies.get
    return replies.contains firstFlowControlSubject)
  script.closeReads.set true
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let handled := handlerMessages effects
  let replyAt := firstIndex? (fun effect =>
      match effect with
      | .reply published => published == firstFlowControlSubject
      | _ => false) effects
  let retryAckAt := firstIndex? (fun effect =>
      match effect with
      | .settle settledReply .ack => settledReply == duplicateReply
      | _ => false) effects
  let retryAckBeforeReply :=
    match retryAckAt, replyAt with
    | some acked, some published => decide (acked < published)
    | _, _ => false
  let laterSettled := effectPresent (fun effect =>
      match effect with
      | .settle settledReply _ => settledReply == laterReply
      | _ => false) effects
  let completed :=
    match outcome? with
    | some (.ok report) => report == { gaps := [] }
    | _ => false
  pure
    { ok :=
        duplicateRead && requestRead && waiting &&
          withheldBeforeRelease.isEmpty && gated && nakAccepted &&
          withheldAfterSettlement.isEmpty && laterRead && retryRan &&
          withheldDuringRetry.isEmpty &&
          handledDuringRetry == [earlierMessage, duplicateMessage] &&
          replied && replies == [firstFlowControlSubject] &&
          retryAckBeforeReply && !laterSettled &&
          settlements ==
            [ (earlierReply, Delivery.Settlement.nak 10)
            , (duplicateReply, Delivery.Settlement.ack) ] &&
          handled == [earlierMessage, duplicateMessage] && completed
      detail :=
        s!"duplicate read {duplicateRead}, request read {requestRead}, read \
           waiting {waiting}, withheld before release \
           {repr withheldBeforeRelease}, clock gate reached {gated}, nak \
           accepted {nakAccepted}, withheld after settlement \
           {repr withheldAfterSettlement}, later read during the gate \
           {laterRead}, retry ran {retryRan}, withheld during retry \
           {repr withheldDuringRetry}, handled during retry \
           {repr handledDuringRetry}, replied {replied}, replies \
           {repr replies}, retry ACK before reply {retryAckBeforeReply}, later \
           settled {laterSettled}, settlements {repr settlements}, handled \
           {repr handled}, outcome {repr outcome?}" }

/-- A deferred retry admitted under the pending bound refuses the sequence
behind it without a ticket, and the queued flow-control reply follows the
retry's accepted acknowledgement rather than staying blocked. -/
def pendingBoundRetryRefusesNext : IO Result := do
  let name :=
    "a deferred retry admitted under the pending bound refuses the next \
     sequence without a work ticket, and the flow-control reply follows the \
     retry's accepted acknowledgement"
  attempt name do
    let bounded ← pendingBoundRetryRun
    pure [bounded]

/-- F1's reply batching: a held delivery's accepted settlement starts
publishing the reply for a queued request, and that publication is held.  A
second request is read while the first batch is still publishing, and the check
waits for the reading loop to block again on an empty read: reaching that block
after the second request was returned proves the loop handled it and its drain
returned, so an overlapping publish would already be in the record.  The first
publication is then refused: only the first reply is ever attempted, and the
first typed refusal is the run's failure. -/
private def concurrentReplyBatchRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let first := flowControlMessage firstFlowControlSubject
  let second := flowControlMessage secondFlowControlSubject
  let replySubject := acknowledgementSubject address
  let script ← newScript [message, first]
  script.holdEmptyRead.set true
  script.refuseFirstReply.set true
  script.replyGate.set (some firstFlowControlSubject)
  let release ← IO.Promise.new
  let started ← IO.Promise.new
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun received receivedAddress => do
      script.effects.modify
        (fun effects => effects ++ [.handler received receivedAddress])
      IO.Promise.resolve () started
      waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
      pure .ack
  let task ← start script (configWith .explicit) handler
  let held ← awaitPromiseWithin started eventDeadlineMs
  let firstRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next first))
  let waiting ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let withheld ← script.replies.get
  IO.Promise.resolve () release
  let publishing ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.replyGateReached.get)
  let acknowledged ← accepted script replySubject Delivery.Settlement.ack
  let duringPublish ← script.replies.get
  script.readBlocked.set false
  script.remaining.modify (fun messages => messages ++ [second])
  let secondRead ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (recorded script (.next second))
  let blockedAfterSecond ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
    (script.readBlocked.get)
  let whileHeld ← script.replies.get
  IO.Promise.resolve () script.replyRelease
  let outcome? ← awaitRun task
  let replies ← script.replies.get
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let handled := handlerMessages effects
  let firstAttempts :=
    (effects.filter fun effect =>
      effect == .reply firstFlowControlSubject).length
  let secondAttempts :=
    (effects.filter fun effect =>
      effect == .reply secondFlowControlSubject).length
  let reported :=
    match outcome? with
    | some (.error (.transport error)) => error == replyRefusal
    | _ => false
  pure
    { ok :=
        held && firstRead && waiting && withheld.isEmpty && publishing &&
          acknowledged && duringPublish == [firstFlowControlSubject] &&
          secondRead && blockedAfterSecond &&
          whileHeld == [firstFlowControlSubject] &&
          replies == [firstFlowControlSubject] &&
          firstAttempts == 1 && secondAttempts == 0 &&
          settlements == [(replySubject, Delivery.Settlement.ack)] &&
          handled == [message] && reported
      detail :=
        s!"held {held}, first read {firstRead}, read waiting {waiting}, \
           withheld {repr withheld}, first batch publishing {publishing}, ack \
           accepted {acknowledged}, replies during publish \
           {repr duringPublish}, second read {secondRead}, next read blocked \
           {blockedAfterSecond}, replies while the first batch is held \
           {repr whileHeld}, reply calls {repr replies}, first attempts \
           {firstAttempts}, second attempts {secondAttempts}, settlements \
           {repr settlements}, handled {repr handled}, outcome {repr outcome?}" }

/-- A reply batch already publishing is not overlapped by a later batch, and a
refusal of the batch in flight is the run's first typed failure. -/
def replyBatchesSerialize : IO Result := do
  let name :=
    "a flow-control reply batch already publishing is not overlapped by a \
     later batch, and the batch's refusal is the run's first typed failure"
  attempt name do
    let serialized ← concurrentReplyBatchRun
    pure [serialized]

/-- Every check of the flow loop: the drain that withholds a control reply
until the accepted work and the running handler finish under each
acknowledgement policy, the deferred-retry ticket, the retry admitted under the
pending bound, the fresh redelivery's new ticket, the stale repeat, the
heartbeat deadline and typed stall, ordered delivery, the refused reply that
stops the queue, and the reply batch that is never overlapped. -/
def run : IO (List Result) := do
  let flowControl ← flowControlWaitsForDrain
  let flowControlPolicy ← flowControlPolicyWithholdsReply
  let dispatchOnly ← nonePublishesAfterHandler
  let deferred ← deferredRetryPreservesTicket
  let boundedRetry ← pendingBoundRetryRefusesNext
  let fresh ← freshRedeliveryTakesNewTicket
  let stale ← terminalRepeatWithholdsNothing
  let heartbeat ← heartbeatRefreshesAndStalls
  let ordered ← orderedGapRefused
  let refused ← refusedReplyStopsLaterPublishes
  let batchedReplies ← replyBatchesSerialize
  let results : List Result :=
    [ flowControl
    , flowControlPolicy
    , dispatchOnly
    , deferred
    , boundedRetry
    , fresh
    , stale
    , heartbeat
    , ordered
    , refused
    , batchedReplies ]
  return results

end NatsTest.JetStream.RuntimeFlow
