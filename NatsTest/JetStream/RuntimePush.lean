/-
  Checks for `Nats.JetStream.Runtime.Push`: the push loop's subscription, its
  interest flush, and its dispatch.

  The scenario drives the public `Push.run` against injected operations backed
  by `IO.Ref`s, so the transport is a scripted subscription rather than a
  broker.  Each run keeps one ordered log of what the runtime asked: the fake
  client carries that log, and `subscribe` and `flush` append to the client
  they were handed, so an operation the runtime asked of another object would
  not reach this record.  The read that yields a delivery and the caller's
  handler append to the same log, so the accepted run's check compares one
  ordered sequence — subscribe, flush, delivery, handler — beside the handler's
  own record of the delivery and address it received.  A runtime that never
  subscribed, subscribed to another subject, dispatched before flushing the
  interest, flushed for another interval, never dispatched, or handed the
  handler another message or another acknowledgement address fails it.

  The one check runs the loop three times over the same controlled delivery:
  an accepted flush, a refused flush whose withdrawal succeeds, and a refused
  flush whose withdrawal also fails.  Each refusal must withdraw the interest,
  return the transport failure without reading or dispatching, and report the
  withdrawal's own error when the withdrawal also fails.

  The controlled delivery's reply is a valid version-1 acknowledgement subject
  whose fields are all distinct, so an address taken from another delivery, a
  rebuilt address, or `none` is visible in the comparison.  The delivery is
  passed as a `Nats.Msg`, so its equality covers the exact reply bytes.

  The remaining checks drive the same boundary over what each handler outcome
  publishes and what the acknowledgement policy allows: an accept acknowledged
  only after its handler returns, a negative or working decision carrying the
  time it was made rather than the take time, a term, a delivery with no
  usable address, a refused settlement, a handler that raises while the reading
  loop is blocked (the failure withdraws the subscription, releasing the read),
  a redelivery that arrives while the same delivery's handler runs, dispatch
  without settlement under `.none`, and the cumulative policy that withholds a
  later acknowledgement until every earlier delivery has a terminal decision.
  A handler the check holds on a latch runs beside the reading loop, and the
  run's own record marks a settlement published while its delivery, or an
  earlier one, had not decided, so the withholding is observed rather than
  inferred from timing.  A grouped consumer whose acknowledgement policy is not
  `.explicit` is refused before subscribing as the exact handler configuration
  failure, with no subscription, flush, read, handler or settlement.  An
  ungrouped `.none` consumer that declares a finite `maxAckPending`, and an
  ungrouped `.all` or `.flowControl` consumer that declares a finite
  `maxAckPending`, are refused the same way before any transport call, while a
  valid `.none` consumer dispatches without taking or settling.  A bounded
  `.all` run holds an earlier handler while a later handler completes, observes
  the later acknowledgement withheld, and publishes both in consumer-delivery
  order once the earlier handler accepts.
-/
import Nats.JetStream.Runtime.Push
import NatsTest.Harness
import Std.Async
import Std.Sync.Channel

namespace NatsTest.JetStream.RuntimePush

open NatsTest
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime
open Std.Async

/-- The subject the consumer's server delivers messages to. -/
private def deliverySubject : String := "deliveries.ORDERS.C"

/-- The controlled delivery's reply subject: `$JS.ACK.<stream>.<consumer>
.<delivery>.<streamSeq>.<consumerSeq>.<timestamp>.<pending>` in the version-1
form, with every field distinct. -/
private def acknowledgementReply : String :=
  "$JS.ACK.ORDERS.C.3.7.2.1700000000123456789.9"

/-- The address the controlled reply subject names. -/
private def acknowledgementAddress : AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery := 3
    streamSeq := 7
    consumerSeq := 2
    timestamp := 1700000000123456789
    pending := 9 }

/-- The single controlled delivery: pushed on the delivery subject, answered on
the acknowledgement reply, with a payload that identifies it. -/
private def delivery : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfString acknowledgementReply)
    payload := viewOfString "orders.created:11" }

/-- The consumer configuration the runtime is run with. -/
private def consumerConfig : Push.Config :=
  { delivery :=
      { ackPolicy := .explicit
        ackWait := 30
        maxDeliver := some 3
        maxAckPending := none }
    subject := deliverySubject }

/-- The transport error a refused flush reports. -/
private def flushError : String := "the flush was refused"

/-- The transport error a refused withdrawal reports; distinct from the
flush's, so a run that reported the wrong one is visible. -/
private def cleanupError : String := "the withdrawal was refused"

/-- One operation the runtime asked of the transport, or the handler it
invoked, in the order it happened. -/
private inductive Effect where
  /-- Claim the consumer's delivery subject. -/
  | subscribe (subject : String)
  /-- Wait for the transport to acknowledge the interest, up to a limit. -/
  | flush (milliseconds : Nat)
  /-- Withdraw the subscription. -/
  | unsubscribe
  /-- The read that yielded a delivery.  A read that reports the subscription
  ended yields no delivery and so records no effect. -/
  | next (delivery : Nats.Msg)
  /-- The caller's handler, with the delivery it received and the
  acknowledgement address that delivery's reply names. -/
  | handler (message : Nats.Msg) (address : Option AckAddress)
  /-- Publish one settlement command on a delivery's exact reply subject. -/
  | settle (reply : String) (settlement : Delivery.Settlement)
  deriving Repr, BEq

/-- The fake client: the run's ordered effect log.

`subscribe` and `flush` append to the client the runtime handed them, so an
entry appears here only for the client the runtime actually passed. -/
private abbrev RecordingClient := IO.Ref (List Effect)

/-- The fake subscription: the deliveries still to be read, in order, and the
run's effect log, which each yielding read appends to. -/
private structure ScriptedSubscription where
  /-- The deliveries still to be read, in order. -/
  remaining : IO.Ref (List Nats.Msg)
  /-- The run's ordered effect log. -/
  effects : RecordingClient

/-- The injected transport operations.

`subscribe` records the subject against the client it was handed and hands
back a subscription over the controlled delivery; `flush` records the interval
it was given against the same client and returns `flushResult`; `unsubscribe`
records the withdrawal and returns `unsubscribeResult`; `next` hands out the
scripted delivery and records it.  The subscription is seeded with the
controlled delivery even when the flush is refused, so a read the runtime
should not make is visible in the log.  `settle`, `nowMs` and `errorMessage`
belong to settlement and timing, which these runs do not exercise; they record
nothing. -/
private def scriptedOps (flushResult : Except String Unit)
    (unsubscribeResult : Except String Unit) :
    Push.Ops RecordingClient ScriptedSubscription String :=
  { subscribe := fun client subject => do
      client.modify (fun effects => effects ++ [.subscribe subject])
      let remaining ← IO.mkRef [delivery]
      pure (.ok { remaining := remaining, effects := client })
    next := fun subscription => do
      let remaining ← subscription.remaining.get
      match remaining with
      | [] => pure none
      | message :: rest =>
        subscription.remaining.set rest
        subscription.effects.modify (fun effects => effects ++ [.next message])
        pure (some message)
    unsubscribe := fun client _ => do
      client.modify (fun effects => effects ++ [.unsubscribe])
      pure unsubscribeResult
    settle := fun _ _ _ => pure (.ok ())
    nowMs := pure 0
    flush := fun client milliseconds => do
      client.modify (fun effects => effects ++ [.flush milliseconds])
      pure flushResult
    errorMessage := id }

/-- The caller's handler: record the delivery and the address it came with in
the run's log and in its own record, then accept it. -/
private def recordingHandler (effects : RecordingClient)
    (handled : IO.Ref (List (Nats.Msg × Option AckAddress))) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    effects.modify (fun log => log ++ [.handler message address])
    handled.modify (fun pairs => pairs ++ [(message, address)])
    pure .ack

/-- One scripted run's observations: whether its assertions held and, in words,
what it produced. -/
private structure Observation where
  /-- Whether the run's assertions held. -/
  ok : Bool
  /-- What the run produced, for the combined check's failure summary. -/
  detail : String

/-- Run the loop with an accepted flush: the ordered log must read subscribe,
flush 5000, the yielding read, and the handler with the exact delivery — exact
reply bytes included — and the parsed address, and the run must end `ok ()`. -/
private def acceptedFlushRun : IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let outcome ←
    Push.run (scriptedOps (.ok ()) (.ok ())) client consumerConfig
      (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next delivery
    , .handler delivery (some acknowledgementAddress) ]
  let completed : Bool :=
    match outcome with
    | .ok () => true
    | .error _ => false
  let held : Bool :=
    effects == expected &&
      pairs == [(delivery, some acknowledgementAddress)] && completed
  pure
    { ok := held
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- Run the loop with a refused flush whose withdrawal succeeds: the flush's
error is reported, the withdrawal is recorded, and nothing is read or
dispatched. -/
private def refusedFlushRun : IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let outcome ←
    Push.run (scriptedOps (.error flushError) (.ok ())) client consumerConfig
      (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : List Effect :=
    [ .subscribe deliverySubject, .flush 5000, .unsubscribe ]
  let reported : Bool :=
    match outcome with
    | .error (.transport error) => error == flushError
    | _ => false
  let held : Bool := effects == expected && pairs.isEmpty && reported
  pure
    { ok := held
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- Run the loop with a refused flush whose withdrawal also fails: the
withdrawal's own error is reported in the flush's place, because the caller
cannot be told the interest is withdrawn when it may still be live, and
nothing is read or dispatched. -/
private def refusedCleanupRun : IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let outcome ←
    Push.run (scriptedOps (.error flushError) (.error cleanupError)) client
      consumerConfig (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : List Effect :=
    [ .subscribe deliverySubject, .flush 5000, .unsubscribe ]
  let reported : Bool :=
    match outcome with
    | .error (.transport error) => error == cleanupError
    | _ => false
  let held : Bool := effects == expected && pairs.isEmpty && reported
  pure
    { ok := held
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- The push runtime flushes the interest after subscribing and before its
first read; a flush the transport refuses withdraws the subscription and is
reported as a transport failure, with the withdrawal's own error when the
withdrawal also fails, and no read or handler runs after either refusal.

Three scripted runs supply the observations and one check reports them
together: the accepted run's exact ordered effects and delivery/address
binding, the refused flush's withdrawal and reported error, and the refused
withdrawal's precedence over the flush's error. -/
def subscribesFlushesAndDispatches : IO Result := do
  let name :=
    "the push runtime flushes the interest before its first read, and a \
     refused flush withdraws the subscription and reports the transport failure"
  let accepted ← acceptedFlushRun
  let refused ← refusedFlushRun
  let cleanup ← refusedCleanupRun
  check name (accepted.ok && refused.ok && cleanup.ok)
    s!"accepted flush: {accepted.detail}; refused flush: {refused.detail}; \
      refused withdrawal: {cleanup.detail}"

/-- The version-1 acknowledgement subject naming `address`.  A scripted
delivery's reply bytes and the address its handler receives are derived from
the same address, so the two cannot disagree. -/
private def acknowledgementSubject (address : AckAddress) : String :=
  String.intercalate "."
    [ "$JS", "ACK", address.stream, address.consumer
    , toString address.delivery, toString address.streamSeq
    , toString address.consumerSeq, toString address.timestamp
    , toString address.pending ]

/-- The acknowledgement address a scripted delivery carries: the given
delivery count, stream sequence and consumer sequence, with a timestamp
derived from the stream sequence. -/
private def scriptedAddress (delivery streamSeq consumerSeq : Nat) :
    AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery := delivery
    streamSeq := streamSeq
    consumerSeq := consumerSeq
    timestamp := 1700000000000000000 + streamSeq
    pending := 9 }

/-- The delivery `address` names, pushed on the consumer's delivery subject,
carrying `payload`. -/
private def addressedMessage (address : AckAddress) (payload : String) :
    Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfString (acknowledgementSubject address))
    payload := viewOfString payload }

/-- A delivery with no reply subject: nothing can be settled for it. -/
private def unaddressedMessage (payload : String) : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := none
    payload := viewOfString payload }

/-- A delivery whose reply is not text, so it names no acknowledgement
subject. -/
private def unreadableReplyMessage (payload : String) : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfBytes (ByteArray.mk #[0xFF, 0x00, 0xFE]))
    payload := viewOfString payload }

/-- The consumer configuration the settlement and policy checks run with. -/
private def configWith (ackPolicy : AckPolicy) : Push.Config :=
  { delivery :=
      { ackPolicy := ackPolicy
        ackWait := 30
        maxDeliver := some 3
        maxAckPending := none }
    subject := deliverySubject }

/-- The transport error a refused settlement reports; distinct from the
flush's, so a run that reported the wrong failure is visible. -/
private def settlementRefusal : String := "the settlement was refused"

/-- The fault a throwing handler raises. -/
private def handlerFault : String := "the handler refused this delivery"

/-- The text a handler failure reports for `handlerFault`: the runtime renders
the caught exception with `toString`, so the expected text is derived the same
way rather than retyped. -/
private def handlerFaultText : String := toString (IO.userError handlerFault)

/-- How long a gated handler waits for its release before reporting that the
release never arrived. -/
private def gateDeadlineMs : Nat := 30000

/-- How long a check waits for a dispatch, a read, or a run's completion; the wider deadline avoids false timeouts under heavy host load while each check stays bounded. -/
private def eventDeadlineMs : Nat := 60000

/-- How long a check watches for a settlement that must be withheld while an
earlier handler has not decided yet. -/
private def withholdWindowMs : Nat := 1000

/-- Sleep between two readings of what a scripted run produced. -/
private def pause : IO Unit := IO.sleep 5

/-- Sleep for a number of milliseconds without polling the clock. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Wait for a signal on `channel` for at most `milliseconds`; `true` when it
arrived.  The wait races a receive selector against a timer, so it neither
polls the clock nor depends on when the scheduler next runs the signaller. -/
private def awaitSignal (channel : Std.CloseableChannel.Sync Unit)
    (milliseconds : Nat) : IO Bool := do
  let timer ← Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    return Sleep.selector timer
  let arriving : Selectable Bool :=
    { selector := Std.CloseableChannel.recvSelector channel
      cont := fun _ => pure true }
  let expiring : Selectable Bool :=
    { selector := timer, cont := fun () => pure false }
  Async.block (Selectable.one #[arriving, expiring])

/-- Wait for a release signal on `channel` for at most `milliseconds`, so a
run whose check never releases it still ends. -/
private def awaitRelease (channel : Std.CloseableChannel.Sync Unit)
    (milliseconds : Nat) : IO Unit := do
  let timer ← Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    return Sleep.selector timer
  let arriving : Selectable Unit :=
    { selector := Std.CloseableChannel.recvSelector channel
      cont := fun _ => pure () }
  let expiring : Selectable Unit :=
    { selector := timer, cont := fun () => pure () }
  Async.block (Selectable.one #[arriving, expiring])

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

/-- One scripted run's state: the deliveries still to read, the ordered
effects the runtime produced, the settlements it published, and the fake
clock, refused settlements and held-handler flags the scenario scripts. -/
private structure Script where
  /-- The deliveries the subscription still yields, in order. -/
  remaining : IO.Ref (List Nats.Msg)
  /-- Every operation the runtime asked and every settlement it published, in
  the order it happened. -/
  effects : IO.Ref (List Effect)
  /-- Every settlement the transport accepted, in the order it was published. -/
  settlements : IO.Ref (List (String × Delivery.Settlement))
  /-- The fake monotonic clock, in milliseconds. -/
  clock : IO.Ref Nat
  /-- The reply subjects whose settlement the transport refuses. -/
  refusals : IO.Ref (List String)
  /-- Whether the transport refuses the withdrawal the runtime asks for. -/
  refuseCleanup : IO.Ref Bool
  /-- The reply subject of the delivery whose handler the scenario holds: a
  settlement published on it while that handler runs arrived before the
  handler's decision. -/
  heldReply : IO.Ref (Option String)
  /-- The consumer sequence of an earlier delivery whose handler the scenario
  holds: a settlement above it published while that handler runs settled past
  a delivery that has not decided yet. -/
  heldConsumerSeq : IO.Ref (Option Nat)
  /-- Every settlement published while the corresponding decision was still
  outstanding, in the order the runtime published it. -/
  premature : IO.Ref (List (String × Delivery.Settlement))
  /-- Whether a read past the scripted deliveries waits for the withdrawal, as
  a live subscription's reader does while it waits for the next message. -/
  blockEmptyRead : IO.Ref Bool
  /-- Resolved when that read's wait ends: by the withdrawal, or by the check
  when it must tear the run down. -/
  readRelease : IO.Promise Unit
  /-- Whether the read reached its wait. -/
  readBlocked : IO.Ref Bool

/-- A fresh script for `deliveries`, with the fake clock starting at `clock`. -/
private def newScript (deliveries : List Nats.Msg) (clock : Nat := 10) :
    IO Script := do
  let remaining ← IO.mkRef deliveries
  let effects ← IO.mkRef ([] : List Effect)
  let settlements ← IO.mkRef ([] : List (String × Delivery.Settlement))
  let clockRef ← IO.mkRef clock
  let refusals ← IO.mkRef ([] : List String)
  let refuseCleanup ← IO.mkRef false
  let heldReply ← IO.mkRef (none : Option String)
  let heldConsumerSeq ← IO.mkRef (none : Option Nat)
  let premature ← IO.mkRef ([] : List (String × Delivery.Settlement))
  let blockEmptyRead ← IO.mkRef false
  let readRelease ← IO.Promise.new
  let readBlocked ← IO.mkRef false
  let script : Script :=
    { remaining := remaining
      effects := effects
      settlements := settlements
      clock := clockRef
      refusals := refusals
      refuseCleanup := refuseCleanup
      heldReply := heldReply
      heldConsumerSeq := heldConsumerSeq
      premature := premature
      blockEmptyRead := blockEmptyRead
      readRelease := readRelease
      readBlocked := readBlocked }
  return script

/-- The scripted transport: the deliveries the run reads, in order, and one
ordered record of every operation it asked and every settlement it published.

A settlement for the delivery whose handler the scenario holds, or above an
earlier delivery whose handler it holds, is recorded as premature, so a runtime
that settles before its handler decides is visible in the record rather than
only in a race. -/
private def scriptOps (script : Script) : Push.Ops Unit Unit String :=
  { subscribe := fun _ subject => do
      script.effects.modify (fun effects => effects ++ [.subscribe subject])
      pure (.ok ())
    unsubscribe := fun _ _ => do
      script.effects.modify (fun effects => effects ++ [.unsubscribe])
      IO.Promise.resolve () script.readRelease
      if ← script.refuseCleanup.get then
        pure (.error cleanupError)
      else
        pure (.ok ())
    next := fun _ => do
      let remaining ← script.remaining.get
      match remaining with
      | [] => do
        if ← script.blockEmptyRead.get then
          script.readBlocked.set true
          waitForRelease script.readRelease
            ((← IO.monoMsNow) + gateDeadlineMs)
        else
          pure ()
        pure none
      | message :: rest =>
        script.remaining.set rest
        script.effects.modify (fun effects => effects ++ [.next message])
        pure (some message)
    settle := fun _ reply settlement => do
      script.effects.modify
        (fun effects => effects ++ [.settle reply settlement])
      let held ← script.heldReply.get
      let earlier ← script.heldConsumerSeq.get
      let settledPastHeld :=
        match earlier with
        | some threshold =>
          match AckAddress.parse? reply with
          | some address => decide (threshold < address.consumerSeq)
          | none => false
        | none => false
      if held == some reply || settledPastHeld then
        script.premature.modify
          (fun premature => premature ++ [(reply, settlement)])
      else
        pure ()
      let refusals ← script.refusals.get
      if refusals.contains reply then
        pure (.error settlementRefusal)
      else do
        script.settlements.modify
          (fun settlements => settlements ++ [(reply, settlement)])
        pure (.ok ())
    nowMs := script.clock.get
    flush := fun _ milliseconds => do
      script.effects.modify (fun effects => effects ++ [.flush milliseconds])
      pure (.ok ())
    errorMessage := id }

/-- Record the delivery a handler received and the address parsed from its
reply. -/
private def recordHandler (script : Script) (message : Nats.Msg)
    (address : Option AckAddress) : IO Unit :=
  script.effects.modify (fun effects => effects ++ [.handler message address])

/-- A handler-dispatch record: the delivery a handler received and the address
parsed from its reply, set when that handler runs.  One handler writes it and
the check reads it. -/
private abbrev Seen := IO.Ref (Option (Nats.Msg × Option AckAddress))

/-- A dispatch record whose handler has not run yet. -/
private def newSeen : IO Seen := IO.mkRef none

/-- The delivery a dispatch record's handler received, once it has run. -/
private def seenPair (seen : Seen) :
    IO (Option (Nats.Msg × Option AckAddress)) :=
  seen.get

/-- The reply subject a message carries, as text. -/
private def replyText (message : Nats.Msg) : Option String :=
  message.reply.bind viewText?

/-- A handler that records its input and accepts the delivery. -/
private def acceptingHandler (script : Script) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    recordHandler script message address
    pure .ack

/-- A handler that records its input, advances the fake clock to `decidedAt`
and decides `outcome`.  A time-bearing settlement must carry the time the
decision was made, so a runtime that reuses the pre-handler take time is
visible here. -/
private def decidingAt (script : Script) (decidedAt : Nat)
    (outcome : Push.Outcome) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    recordHandler script message address
    script.clock.set decidedAt
    pure outcome

/-- A handler that records its input, waits until the reading loop's next read
is blocked so a withdrawal has a reader to release, advances the fake clock to
`decidedAt`, and decides `outcome`. -/
private def decidingAfterBlocked (script : Script) (decidedAt : Nat)
    (outcome : Push.Outcome) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    recordHandler script message address
    let _ ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
      return (← script.readBlocked.get))
    script.clock.set decidedAt
    pure outcome

/-- A handler that records its input, marks its delivery's reply as held,
waits for the release, and accepts.  While it waits, its reply subject is the
one a settlement must not be published on. -/
private def gatedAcceptingHandler (script : Script)
    (release : IO.Promise Unit) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    recordHandler script message address
    script.heldReply.set (replyText message)
    waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
    script.heldReply.set none
    pure .ack

/-- Run one scripted loop. -/
private def execute (script : Script) (config : Push.Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome) :
    IO (Except (Push.Failure String) Unit) :=
  Push.run (scriptOps script) () config handler

/-- Start one scripted loop on its own task, so the check can act while a
handler is held. -/
private def start (script : Script) (config : Push.Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome) :
    IO (Task (Except IO.Error (Except (Push.Failure String) Unit))) :=
  IO.asTask (execute script config handler)

/-- Wait for a started loop to finish; `none` when it did not finish inside
the deadline. -/
private def awaitRun
    (task : Task (Except IO.Error (Except (Push.Failure String) Unit))) :
    IO (Option (Except (Push.Failure String) Unit)) := do
  if ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs)
      (do return (← IO.hasFinished task)) then
    match ← IO.wait task with
    | .ok outcome => pure (some outcome)
    | .error failure =>
      throw (IO.userError s!"the scripted loop task failed: {failure}")
  else
    pure none

/-- Whether a run reported exactly this failure. -/
private def reports (outcome : Except (Push.Failure String) Unit)
    (expected : Push.Failure String) : Bool :=
  match outcome with
  | .error failure => failure == expected
  | .ok () => false

/-- Whether a run ended cleanly. -/
private def completed (outcome : Except (Push.Failure String) Unit) : Bool :=
  match outcome with
  | .ok () => true
  | .error _ => false

/-- Whether `effects` begins with `prefix` and continues with exactly the two
named effects, in either order.  The handler-failure stop path and the
settlement it publishes are both observable requirements, but which one the
runtime takes first is not part of what is promised. -/
private def prefixThenBoth (before : List Effect) (first second : Effect)
    (effects : List Effect) : Bool :=
  let rest := effects.drop before.length
  effects.take before.length == before &&
    rest.length == 2 && rest.contains first && rest.contains second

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

/-- RP2: an explicit delivery with a parsed address is acknowledged only after
its handler returns.  The handler is held on a latch, no settlement may be
published while it runs, and the acknowledgement published afterwards names the
delivery's exact reply subject. -/
private def acknowledgesAfterHandlerRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message]
  let release ← IO.Promise.new
  let task ← start script (configWith .explicit)
    (gatedAcceptingHandler script release)
  let held ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let current ← script.heldReply.get
    return current == some reply)
  let _ ← pollUntil ((← IO.monoMsNow) + withholdWindowMs) (do
    return !(← script.premature.get).isEmpty)
  let premature ← script.premature.get
  let current ← script.heldReply.get
  let stillHeld := current == some reply
  IO.Promise.resolve () release
  let outcome? ← awaitRun task
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address)
    , .settle reply .ack ]
  let completedRun :=
    match outcome? with
    | some (.ok ()) => true
    | _ => false
  pure
    { ok :=
        held && stillHeld && premature.isEmpty && completedRun &&
          effects == expected && settlements == [(reply, .ack)]
      detail :=
        s!"held {held}, held at release {stillHeld}, \
           premature {repr premature}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- RP2: a delivery with no reply subject still reaches the handler with no
parsed address; an accepting handler's outcome has nowhere to be settled, so
the run reports the missing address and publishes nothing. -/
private def missingAddressRun (policy : AckPolicy) : IO Observation := do
  let message := unaddressedMessage "orders.created:7"
  let script ← newScript [message]
  let outcome ← execute script (configWith policy) (acceptingHandler script)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message none ]
  pure
    { ok :=
        effects == expected && settlements.isEmpty &&
          reports outcome .missingAcknowledgementAddress
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- RP2: a delivery whose reply is not text names no acknowledgement address,
so under `.all` a `.working` outcome is reported as a missing address with no
settlement. -/
private def unreadableAddressRun : IO Observation := do
  let message := unreadableReplyMessage "orders.created:7"
  let script ← newScript [message]
  let outcome ← execute script (configWith .all)
    (decidingAt script 40 .working)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message none ]
  pure
    { ok :=
        effects == expected && settlements.isEmpty &&
          reports outcome .missingAcknowledgementAddress
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- RP2: a handler that raises on a delivery with no reply subject is a
handler failure, not a missing address, and stops the subscription without
publishing anything. -/
private def missingAddressExceptionRun : IO Observation := do
  let message := unaddressedMessage "orders.created:7"
  let script ← newScript [message]
  let outcome ← execute script (configWith .explicit)
    (fun message address => do
      recordHandler script message address
      throw (IO.userError handlerFault))
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message none
    , .unsubscribe ]
  pure
    { ok :=
        effects == expected && settlements.isEmpty &&
          reports outcome (.handler handlerFaultText)
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- RP2: a `.working` decision is observed when the handler returns, so the
settlement carries the clock's later reading rather than the take time. -/
private def workingTimeRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  let outcome ← execute script (configWith .explicit)
    (decidingAt script 40 .working)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address)
    , .settle reply (.working 40) ]
  pure
    { ok :=
        effects == expected && settlements == [(reply, .working 40)] &&
          completed outcome
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- The push runtime acknowledges an explicit delivery only after its handler
returns, and reports a missing or unreadable acknowledgement address instead of
publishing a settlement.

The accepted run holds the handler on a latch and observes that no settlement
appears while it runs; the remaining runs cover a delivery with no reply, one
whose reply is not text, a handler that raises without an address, and a
`.working` decision whose observation time is sampled after the handler. -/
def acknowledgesAfterHandler : IO Result := do
  let name :=
    "the push runtime acknowledges an explicit delivery only after its handler \
     returns, and reports a missing or unreadable acknowledgement address \
     without settling"
  attempt name do
    let accepted ← acknowledgesAfterHandlerRun
    let missing ← missingAddressRun .explicit
    let unreadable ← unreadableAddressRun
    let exception ← missingAddressExceptionRun
    let working ← workingTimeRun
    pure [accepted, missing, unreadable, exception, working]

/-- RP3: a `.nak` decision is observed when the handler returns, so the
settlement carries the clock's later reading rather than the take time. -/
private def negativeAcknowledgementTimeRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  let outcome ← execute script (configWith .explicit) (decidingAt script 40 .nak)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address)
    , .settle reply (.nak 40) ]
  pure
    { ok :=
        effects == expected && settlements == [(reply, .nak 40)] &&
          completed outcome
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- RP3: a refused negative acknowledgement is a transport failure, not a
clean completion; the failure withdraws the subscription, which releases the
reading loop's blocked read, and nothing is recorded as published. -/
private def refusedNegativeAcknowledgementRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  script.refusals.set [reply]
  let task ← start script (configWith .explicit)
    (decidingAfterBlocked script 40 .nak)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some outcome => reports outcome (.transport settlementRefusal)
    | none => false
  pure
    { ok := blocked && stopped && settlements.isEmpty && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- RP3: a withdrawal refused while stopping the reader does not mask the
settlement failure: the run still reports the refused settlement. -/
private def refusedNegativeAcknowledgementCleanupRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  script.refusals.set [reply]
  script.refuseCleanup.set true
  let task ← start script (configWith .explicit)
    (decidingAfterBlocked script 40 .nak)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some outcome => reports outcome (.transport settlementRefusal)
    | none => false
  pure
    { ok := blocked && stopped && settlements.isEmpty && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- A negative acknowledgement carries the time the handler decided, and a
refused settlement is reported as a transport failure rather than a clean
completion. -/
def negativeAcknowledgementTime : IO Result := do
  let name :=
    "a negative acknowledgement carries the time its handler decided, and a \
     refused settlement is reported as a transport failure rather than a \
     clean completion"
  attempt name do
    let timed ← negativeAcknowledgementTimeRun
    let refused ← refusedNegativeAcknowledgementRun
    let refusedCleanup ← refusedNegativeAcknowledgementCleanupRun
    pure [timed, refused, refusedCleanup]

/-- RP4: a refusal publishes TERM on the delivery's exact reply subject under
the given acknowledgement policy. -/
private def refusalRun (policy : AckPolicy) : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message]
  let outcome ← execute script (configWith policy)
    (fun message address => do
      recordHandler script message address
      pure .term)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address)
    , .settle reply .term ]
  pure
    { ok :=
        effects == expected && settlements == [(reply, .term)] &&
          completed outcome
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- An explicit refusal publishes TERM. -/
def refusalPublishesTerm : IO Result := do
  let name :=
    "an explicit refusal publishes a term on the delivery's acknowledgement \
     subject"
  attempt name do
    let refused ← refusalRun .explicit
    pure [refused]

/-- The handler RP5 uses: it records the delivery, waits until the reading
loop's next read is blocked so the withdrawal has a reader to release, advances
the clock, and raises. -/
private def throwingAfterBlockedHandler (script : Script) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    recordHandler script message address
    let _ ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
      return (← script.readBlocked.get))
    script.clock.set 40
    throw (IO.userError handlerFault)

/-- RP5: a handler exception on an addressed delivery is negative-acknowledged
at the time the exception was caught; the failure withdraws the subscription,
which releases the reading loop's blocked read, and the run reports the handler
failure rather than waiting for another message. -/
private def exceptionRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  let task ← start script (configWith .explicit)
    (throwingAfterBlockedHandler script)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some outcome => reports outcome (.handler handlerFaultText)
    | none => false
  pure
    { ok := blocked && stopped && settlements == [(reply, .nak 40)] && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- RP5: when the NAK published for a handler exception is refused, the
transport failure takes precedence over the handler failure; the failure
withdraws the subscription, which releases the reading loop's blocked read. -/
private def refusedExceptionSettlementRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  script.refusals.set [reply]
  let task ← start script (configWith .explicit)
    (throwingAfterBlockedHandler script)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some outcome => reports outcome (.transport settlementRefusal)
    | none => false
  pure
    { ok := blocked && stopped && settlements.isEmpty && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- RP5: a withdrawal refused while stopping the reader does not mask the
settlement failure: the run still reports the refused settlement. -/
private def refusedExceptionSettlementCleanupRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  script.refusals.set [reply]
  script.refuseCleanup.set true
  let task ← start script (configWith .explicit)
    (throwingAfterBlockedHandler script)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some outcome => reports outcome (.transport settlementRefusal)
    | none => false
  pure
    { ok := blocked && stopped && settlements.isEmpty && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- RP5: a withdrawal refused while stopping the reader is appended to the
handler failure as secondary detail: the constructor stays `.handler`, the
handler's own message is first, and the refusal is rendered through the same
`errorMessage` the transport supplies.  The refused withdrawal still releases
the blocked read, so the run returns. -/
private def refusedExceptionCleanupRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message] (clock := 10)
  script.blockEmptyRead.set true
  script.refuseCleanup.set true
  let task ← start script (configWith .explicit)
    (throwingAfterBlockedHandler script)
  let blocked ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    return (← script.readBlocked.get))
  let outcome? ←
    try
      awaitRun task
    finally
      IO.Promise.resolve () script.readRelease
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let renderedCleanup := (scriptOps script).errorMessage cleanupError
  let before : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  let stopped :=
    prefixThenBoth before (.settle reply (.nak 40)) .unsubscribe effects
  let reported :=
    match outcome? with
    | some (.error (.handler text)) =>
      text.startsWith handlerFaultText &&
        (text.splitOn renderedCleanup).length > 1
    | _ => false
  pure
    { ok := blocked && stopped && settlements == [(reply, .nak 40)] && reported
      detail :=
        s!"read blocked {blocked}, effects {repr effects}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- A handler that raises on an addressed delivery is negative-acknowledged at
the time it raised, the subscription is withdrawn to stop the reader, and the
run reports the handler failure, with a refused settlement reported instead and
a refused withdrawal kept as secondary detail. -/
def handlerExceptionSettlesAndReports : IO Result := do
  let name :=
    "a handler that raises is negative-acknowledged at the time it raised, the \
     subscription is withdrawn, and the handler failure is reported, with a \
     refused settlement reported instead and a refused withdrawal kept \
     secondary"
  attempt name do
    let raised ← exceptionRun
    let refusedSettlement ← refusedExceptionSettlementRun
    let refusedBoth ← refusedExceptionSettlementCleanupRun
    let refusedCleanup ← refusedExceptionCleanupRun
    pure [raised, refusedSettlement, refusedBoth, refusedCleanup]

/-- RP6: a redelivery read while the same delivery's handler is still running
is settled exactly once.  The first handler holds a latch; the redelivery is
read while it runs, and exactly one acknowledgement is published for the pair. -/
private def redeliveryRun : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let redelivered := scriptedAddress 2 7 1
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let redeliveredMessage := addressedMessage redelivered "orders.created:7"
  let earlierReply := acknowledgementSubject earlier
  let redeliveredReply := acknowledgementSubject redelivered
  let script ← newScript [earlierMessage, redeliveredMessage]
  let release ← IO.Promise.new
  let earlierSeen ← newSeen
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun message address => do
      if message == earlierMessage then
        earlierSeen.set (some (message, address))
        script.heldReply.set (some earlierReply)
        waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
        script.heldReply.set none
      else
        pure ()
      pure .ack
  let task ← start script (configWith .explicit) handler
  let readWhileHeld ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let effects ← script.effects.get
    let readRedelivery :=
      effects.any (fun effect => match effect with
        | .next message => message == redeliveredMessage
        | _ => false)
    return readRedelivery && (← script.heldReply.get) == some earlierReply)
  IO.Promise.resolve () release
  let outcome? ← awaitRun task
  let settlements ← script.settlements.get
  let earlierPair ← seenPair earlierSeen
  let settledOnce := settlements.length == 1
  let settlementIsExact :=
    settlements.all (fun entry =>
      (entry.1 == earlierReply || entry.1 == redeliveredReply) &&
        entry.2 == Delivery.Settlement.ack)
  let completedRun :=
    match outcome? with
    | some (.ok ()) => true
    | _ => false
  pure
    { ok :=
        readWhileHeld && settledOnce && settlementIsExact &&
          earlierPair == some (earlierMessage, some earlier) && completedRun
      detail :=
        s!"read while held {readWhileHeld}, settlements {repr settlements}, \
           earlier dispatched as {repr earlierPair}, outcome {repr outcome?}" }

/-- A redelivery that arrives while the same delivery's handler is still
running is settled exactly once. -/
def concurrentRedeliverySettlesOnce : IO Result := do
  let name :=
    "a redelivery read while the same delivery's handler is still running is \
     settled exactly once"
  attempt name do
    let redelivered ← redeliveryRun
    pure [redelivered]

/-- RP7: `.none` dispatches the delivery without settling; the same delivery
under `.explicit` is acknowledged, so the check observes settlements when they
exist. -/
private def dispatchOnlyRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let script ← newScript [message]
  let outcome ← execute script (configWith .none) (acceptingHandler script)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address) ]
  pure
    { ok :=
        effects == expected && settlements.isEmpty && completed outcome
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- RP7's affirmative control: the same delivery under `.explicit` is settled. -/
private def explicitControlRun : IO Observation := do
  let address := scriptedAddress 1 7 1
  let message := addressedMessage address "orders.created:7"
  let reply := acknowledgementSubject address
  let script ← newScript [message]
  let outcome ← execute script (configWith .explicit) (acceptingHandler script)
  let effects ← script.effects.get
  let settlements ← script.settlements.get
  let expected : List Effect :=
    [ .subscribe deliverySubject
    , .flush 5000
    , .next message
    , .handler message (some address)
    , .settle reply .ack ]
  pure
    { ok :=
        effects == expected && settlements == [(reply, .ack)] &&
          completed outcome
      detail :=
        s!"effects {repr effects}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- A consumer whose policy is `.none` dispatches its delivery without
publishing a settlement, while an explicit consumer settles the same delivery. -/
def noneDispatchesWithoutSettlement : IO Result := do
  let name :=
    "a consumer whose policy is none dispatches its delivery without \
     publishing a settlement, while an explicit consumer settles the same \
     delivery"
  attempt name do
    let dispatchOnly ← dispatchOnlyRun
    let explicit ← explicitControlRun
    pure [dispatchOnly, explicit]

/-- RP8: under a cumulative policy (`.all` or `.flowControl`), a later
delivery's acknowledgement is withheld while an earlier handler has not
decided.  The earlier handler holds a latch; the later
handler returns at once, and its acknowledgement may only be published after
the earlier handler is released.

The record marks a settlement premature when it arrives above a held earlier
consumer sequence.  A fresh control script sets that same hold and publishes
the later acknowledgement, so the control requires the detector to record it:
the withheld run's empty record then means the detector observed no premature
settlement, rather than that the detector never fires.  The control has its own
script, so it leaves the run's settlement record untouched. -/
private def cumulativeWithholdingRun (policy : AckPolicy) : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let later := scriptedAddress 1 9 2
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let laterMessage := addressedMessage later "orders.created:9"
  let laterReply := acknowledgementSubject later
  let script ← newScript [earlierMessage, laterMessage]
  let release ← Std.CloseableChannel.Sync.new (α := Unit)
  let earlierHeldSignal ← Std.CloseableChannel.Sync.new (α := Unit)
  let laterSignal ← Std.CloseableChannel.Sync.new (α := Unit)
  let laterHeld ← IO.mkRef false
  let earlierSeen ← newSeen
  let laterSeen ← newSeen
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun message address => do
      if message == earlierMessage then
        earlierSeen.set (some (message, address))
        script.heldConsumerSeq.set (some earlier.consumerSeq)
        let _ ← Std.CloseableChannel.Sync.trySend earlierHeldSignal ()
        awaitRelease release gateDeadlineMs
        script.heldConsumerSeq.set none
      else do
        laterSeen.set (some (message, address))
        let _ ← awaitSignal earlierHeldSignal eventDeadlineMs
        laterHeld.set
          ((← script.heldConsumerSeq.get) == some earlier.consumerSeq)
        let _ ← Std.CloseableChannel.Sync.trySend laterSignal ()
      pure .ack
  let task ← start script (configWith policy) handler
  let started ← awaitSignal laterSignal eventDeadlineMs
  let startedWhileHeld := started && (← laterHeld.get)
  let current ← script.heldConsumerSeq.get
  let earlierHeld := current == some earlier.consumerSeq
  sleepMillis withholdWindowMs
  let premature ← script.premature.get
  let current ← script.heldConsumerSeq.get
  let stillHeld := current == some earlier.consumerSeq
  let _ ← Std.CloseableChannel.Sync.trySend release ()
  let outcome? ← awaitRun task
  let settlements ← script.settlements.get
  let earlierPair ← seenPair earlierSeen
  let laterPair ← seenPair laterSeen
  let laterSettled := settlements.contains (laterReply, Delivery.Settlement.ack)
  let effects ← script.effects.get
  let laterSettleObserved :=
    (effects.filter (fun effect =>
      match effect with
      | .settle reply settlement =>
        reply == laterReply && settlement == Delivery.Settlement.ack
      | _ => false)).length == 1
  let controlScript ← newScript []
  controlScript.heldConsumerSeq.set (some earlier.consumerSeq)
  let _ ← (scriptOps controlScript).settle () laterReply
    Delivery.Settlement.ack
  let controlPremature ← controlScript.premature.get
  controlScript.heldConsumerSeq.set none
  let detectorFires :=
    controlPremature == [(laterReply, Delivery.Settlement.ack)]
  let completedRun :=
    match outcome? with
    | some (.ok ()) => true
    | _ => false
  pure
    { ok :=
        startedWhileHeld && earlierHeld && stillHeld && premature.isEmpty &&
          laterSettled && laterSettleObserved && detectorFires &&
          earlierPair == some (earlierMessage, some earlier) &&
          laterPair == some (laterMessage, some later) && completedRun
      detail :=
        s!"later handler started while held {startedWhileHeld}, earlier held \
           {earlierHeld}, held at release {stillHeld}, premature \
           {repr premature}, settlements {repr settlements}, later settlement \
           observed {laterSettleObserved}, detector recorded \
           {repr controlPremature}, outcome {repr outcome?}" }

/-- Under `.all`, a later acknowledgement is withheld until an earlier handler
has decided. -/
def cumulativeAcknowledgementWithholdsLaterAck : IO Result := do
  let name :=
    "under a cumulative policy, a later acknowledgement is withheld until an \
     earlier handler has decided"
  attempt name do
    let withheld ← cumulativeWithholdingRun .all
    pure [withheld]

/-- RP9: under a cumulative policy (`.all` or `.flowControl`), an earlier
delivery that was negative-acknowledged is redelivered and retried to a
terminal decision before a later acknowledgement may settle it.  The retry
handler holds a latch; the later handler accepts at once, and its
acknowledgement may only be published after the retry decides. -/
private def retryRun (policy : AckPolicy) : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let retried := scriptedAddress 2 7 1
  let later := scriptedAddress 1 9 2
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let retriedMessage := addressedMessage retried "orders.created:7"
  let laterMessage := addressedMessage later "orders.created:9"
  let earlierReply := acknowledgementSubject earlier
  let laterReply := acknowledgementSubject later
  let script ← newScript [earlierMessage, laterMessage, retriedMessage]
  let release ← IO.Promise.new
  let laterDone ← IO.Promise.new
  let laterSeen ← newSeen
  let retriedSeen ← newSeen
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun message address => do
      if message == retriedMessage then
        retriedSeen.set (some (message, address))
        script.heldConsumerSeq.set (some retried.consumerSeq)
        waitForRelease release ((← IO.monoMsNow) + gateDeadlineMs)
        script.heldConsumerSeq.set none
        pure .ack
      else if message == laterMessage then
        laterSeen.set (some (message, address))
        -- The later delivery's handler completes only once the earlier one has
        -- been rejected and its NAK is published, so which settlement the
        -- runtime withholds never depends on which handler finishes first.
        let _ ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
          let settlements ← script.settlements.get
          return settlements.contains
            (earlierReply, Delivery.Settlement.nak 10))
        IO.Promise.resolve () laterDone
        pure .ack
      else
        pure .nak
  let task ← start script (configWith policy) handler
  let laterRan ← awaitPromiseWithin laterDone eventDeadlineMs
  let retryHeld ← pollUntil ((← IO.monoMsNow) + eventDeadlineMs) (do
    let current ← script.heldConsumerSeq.get
    return current == some retried.consumerSeq)
  let _ ← pollUntil ((← IO.monoMsNow) + withholdWindowMs) (do
    return !(← script.premature.get).isEmpty)
  let premature ← script.premature.get
  let current ← script.heldConsumerSeq.get
  let stillHeld := current == some retried.consumerSeq
  IO.Promise.resolve () release
  let outcome? ← awaitRun task
  let settlements ← script.settlements.get
  let laterPair ← seenPair laterSeen
  let retriedPair ← seenPair retriedSeen
  let refusedPublished :=
    settlements.contains (earlierReply, Delivery.Settlement.nak 10)
  let laterSettled := settlements.contains (laterReply, Delivery.Settlement.ack)
  let completedRun :=
    match outcome? with
    | some (.ok ()) => true
    | _ => false
  pure
    { ok :=
        laterRan && retryHeld && stillHeld && premature.isEmpty &&
          refusedPublished && laterSettled &&
          laterPair == some (laterMessage, some later) &&
          retriedPair == some (retriedMessage, some retried) && completedRun
      detail :=
        s!"later handler returned {laterRan}, retry held {retryHeld}, \
           held at release {stillHeld}, premature {repr premature}, \
           settlements {repr settlements}, outcome {repr outcome?}" }

/-- Under `.all`, a negative-acknowledged delivery is retried to a terminal
decision before a later acknowledgement settles it. -/
def retriedDeliveryPrecedesLaterAck : IO Result := do
  let name :=
    "under a cumulative policy, a negative-acknowledged delivery is retried to \
     a terminal decision before a later acknowledgement settles it"
  attempt name do
    let retried ← retryRun .all
    pure [retried]

/-- Under `.flowControl`, the push runtime settles and withholds exactly like
`.all`: a refusal publishes TERM and drains, a delivery with no address reports
the missing acknowledgement address, a later acknowledgement is withheld while
an earlier handler has not decided, and a negative-acknowledged delivery is
retried to a terminal decision before a later acknowledgement settles it. -/
def flowControlSettlesLikeAll : IO Result := do
  let name :=
    "under the flow_control policy, settlements and withholding match the \
     cumulative all policy"
  attempt name do
    let refused ← refusalRun .flowControl
    let missing ← missingAddressRun .flowControl
    let withheld ← cumulativeWithholdingRun .flowControl
    let retried ← retryRun .flowControl
    pure [refused, missing, withheld, retried]

/-- The configuration for a grouped consumer with `ackPolicy`, over the
controlled delivery subject. -/
private def groupedConfig (ackPolicy : AckPolicy) : Push.Config :=
  { delivery :=
      { ackPolicy := ackPolicy
        ackWait := 30
        maxDeliver := some 3
        maxAckPending := none }
    subject := deliverySubject
    deliverGroup := some "workers" }

/-- Run one grouped consumer whose acknowledgement policy is not `.explicit`.

The operations record a subscription, flush, read or settlement in the effect
log, and the handler records an invocation.  A run must report the exact
handler configuration failure with an empty effect log and no handler call, so
no transport operation and no settlement happened. -/
private def groupedRefusalRun (ackPolicy : AckPolicy) : IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let ops : Push.Ops RecordingClient ScriptedSubscription String :=
    { scriptedOps (.ok ()) (.ok ()) with
      settle := fun client reply settlement => do
        client.modify (fun effects => effects ++ [.settle reply settlement])
        pure (.ok ()) }
  let outcome ←
    Push.run ops client (groupedConfig ackPolicy) (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : Push.Failure String :=
    .handler
      "invalid Push config: a grouped push consumer requires explicit acknowledgement"
  let reported : Bool :=
    match outcome with
    | .error failure => failure == expected
    | .ok () => false
  pure
    { ok := effects.isEmpty && pairs.isEmpty && reported
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- A grouped push consumer whose acknowledgement policy is `.all`, `.none` or
`.flowControl` is refused before subscribing as the exact handler
configuration failure, with no subscription, flush, read, handler or
settlement. -/
def refusesGroupedNonExplicit : IO Result := do
  let name :=
    "a grouped push consumer with a non-explicit acknowledgement policy is \
     refused before any transport call"
  attempt name do
    let all ← groupedRefusalRun .all
    let none ← groupedRefusalRun .none
    let flowControl ← groupedRefusalRun .flowControl
    pure [all, none, flowControl]

/-- The configuration for an ungrouped consumer with `ackPolicy` and
`maxAckPending`, over the controlled delivery subject. -/
private def pendingConfig (ackPolicy : AckPolicy) (maxAckPending : Option Nat) :
    Push.Config :=
  { delivery :=
      { ackPolicy := ackPolicy
        ackWait := 30
        maxDeliver := some 3
        maxAckPending := maxAckPending }
    subject := deliverySubject }

/-- Run an ungrouped `.none` consumer that declares a finite `maxAckPending`.

The operations record a subscription, flush, read or settlement in the effect
log, and the handler records an invocation.  A run must report the exact
handler configuration failure with an empty effect log and no handler call, so
no transport operation and no settlement happened. -/
private def noneMaxAckPendingRefusalRun : IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let outcome ←
    Push.run (scriptedOps (.ok ()) (.ok ())) client
      (pendingConfig .none (some 10)) (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : Push.Failure String :=
    .handler "invalid Push config: ack_policy none cannot declare maxAckPending"
  let reported : Bool :=
    match outcome with
    | .error failure => failure == expected
    | .ok () => false
  pure
    { ok := effects.isEmpty && pairs.isEmpty && reported
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- An ungrouped push consumer whose acknowledgement policy is `.none` and
whose `maxAckPending` is finite is refused before any transport call as the
exact handler configuration failure, with no subscription, flush, read, handler
or settlement. -/
def refusesNoneWithMaxAckPending : IO Result := do
  let name :=
    "an ungrouped none push consumer that declares maxAckPending is refused \
     before any transport call"
  attempt name do
    pure [← noneMaxAckPendingRefusalRun]

/-- Run an ungrouped cumulative-policy consumer that declares a finite
`maxAckPending`.

The operations record a subscription, flush, read or settlement in the effect
log, and the handler records an invocation.  A run must report the exact
handler configuration failure with an empty effect log and no handler call, so
no transport operation and no settlement happened. -/
private def cumulativeMaxAckPendingRefusalRun (ackPolicy : AckPolicy) :
    IO Observation := do
  let client ← IO.mkRef ([] : List Effect)
  let handled ← IO.mkRef ([] : List (Nats.Msg × Option AckAddress))
  let outcome ←
    Push.run (scriptedOps (.ok ()) (.ok ())) client
      (pendingConfig ackPolicy (some 10)) (recordingHandler client handled)
  let effects ← client.get
  let pairs ← handled.get
  let expected : Push.Failure String :=
    .handler
      "invalid Push config: a cumulative acknowledgement policy requires maxAckPending none"
  let reported : Bool :=
    match outcome with
    | .error failure => failure == expected
    | .ok () => false
  pure
    { ok := effects.isEmpty && pairs.isEmpty && reported
      detail :=
        s!"effects {repr effects}, handled {repr pairs}, outcome {repr outcome}" }

/-- An ungrouped push consumer whose acknowledgement policy is `.all` or
`.flowControl` and whose `maxAckPending` is finite is refused before any
transport call as the exact handler configuration failure, with no
subscription, flush, read, handler or settlement. -/
def refusesCumulativeWithMaxAckPending : IO Result := do
  let name :=
    "an ungrouped cumulative push consumer that declares maxAckPending is \
     refused before any transport call"
  attempt name do
    let all ← cumulativeMaxAckPendingRefusalRun .all
    let flowControl ← cumulativeMaxAckPendingRefusalRun .flowControl
    pure [all, flowControl]

/-- Under `.all` with a finite window, a later delivery's acknowledgement is
withheld while an earlier handler is still running, even though the later
handler completes first, and both acknowledgements publish in
consumer-delivery order once the earlier handler accepts.

The window is two so the later handler runs while the earlier one is held; a
runtime that merely serialized dispatch would let the later handler start only
after the earlier decision and would not exercise the ordered publication
queue.  The record marks a settlement premature when it arrives above a held
earlier consumer sequence, and a fresh control script sets that same hold and
publishes the later acknowledgement so the detector is shown firing. -/
private def boundedCumulativeOrderingRun : IO Observation := do
  let earlier := scriptedAddress 1 7 1
  let later := scriptedAddress 1 9 2
  let earlierMessage := addressedMessage earlier "orders.created:7"
  let laterMessage := addressedMessage later "orders.created:9"
  let earlierReply := acknowledgementSubject earlier
  let laterReply := acknowledgementSubject later
  let script ← newScript [earlierMessage, laterMessage]
  let release ← Std.CloseableChannel.Sync.new (α := Unit)
  let earlierHeldSignal ← Std.CloseableChannel.Sync.new (α := Unit)
  let laterRanSignal ← Std.CloseableChannel.Sync.new (α := Unit)
  let laterRanWhileHeld ← IO.mkRef false
  let earlierSeen ← newSeen
  let laterSeen ← newSeen
  let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
    fun message address => do
      if message == earlierMessage then
        earlierSeen.set (some (message, address))
        script.heldConsumerSeq.set (some earlier.consumerSeq)
        let _ ← Std.CloseableChannel.Sync.trySend earlierHeldSignal ()
        awaitRelease release gateDeadlineMs
        script.heldConsumerSeq.set none
      else do
        laterSeen.set (some (message, address))
        let _ ← awaitSignal earlierHeldSignal eventDeadlineMs
        laterRanWhileHeld.set
          ((← script.heldConsumerSeq.get) == some earlier.consumerSeq)
        let _ ← Std.CloseableChannel.Sync.trySend laterRanSignal ()
      pure .ack
  let config : Push.Config := { configWith .all with maxInFlight := some 2 }
  let task ← start script config handler
  let laterRan ← awaitSignal laterRanSignal eventDeadlineMs
  let ranWhileHeld ← laterRanWhileHeld.get
  let earlierStillHeld :=
    (← script.heldConsumerSeq.get) == some earlier.consumerSeq
  sleepMillis withholdWindowMs
  let premature ← script.premature.get
  let settlementsWhileHeld ← script.settlements.get
  let _ ← Std.CloseableChannel.Sync.trySend release ()
  let outcome? ← awaitRun task
  let settlements ← script.settlements.get
  let earlierPair ← seenPair earlierSeen
  let laterPair ← seenPair laterSeen
  let ordered :=
    settlements ==
      [ (earlierReply, Delivery.Settlement.ack)
      , (laterReply, Delivery.Settlement.ack) ]
  let controlScript ← newScript []
  controlScript.heldConsumerSeq.set (some earlier.consumerSeq)
  let _ ←
    (scriptOps controlScript).settle () laterReply Delivery.Settlement.ack
  let controlPremature ← controlScript.premature.get
  controlScript.heldConsumerSeq.set none
  let detectorFires :=
    controlPremature == [(laterReply, Delivery.Settlement.ack)]
  let completedRun :=
    match outcome? with
    | some (.ok ()) => true
    | _ => false
  pure
    { ok :=
        laterRan && ranWhileHeld && earlierStillHeld &&
          premature.isEmpty && settlementsWhileHeld.isEmpty && ordered &&
          detectorFires &&
          earlierPair == some (earlierMessage, some earlier) &&
          laterPair == some (laterMessage, some later) && completedRun
      detail :=
        s!"later handler ran while earlier held {ranWhileHeld}, later ran \
           {laterRan}, earlier still held {earlierStillHeld}, premature \
           {repr premature}, settlements while held \
           {repr settlementsWhileHeld}, settlements {repr settlements}, \
           detector recorded {repr controlPremature}, outcome \
           {repr outcome?}" }

/-- Under `.all` with a finite window, a later acknowledgement is withheld
behind an earlier unfinished delivery and both publish in consumer-delivery
order. -/
def boundedCumulativeWithholdsLaterAck : IO Result := do
  let name :=
    "under a finite window, a cumulative later acknowledgement is withheld \
     behind an earlier unfinished delivery and publishes in consumer-delivery \
     order"
  attempt name do
    let bounded ← boundedCumulativeOrderingRun
    pure [bounded]

/-- Every check of the push runtime: its subscription and interest flush, the
settlement each handler outcome publishes at the time it was decided, the
failures a delivery without an address and a refused settlement report, the
acknowledgement-policy semantics that decide when a settlement may be
published, the bounded-window cumulative publication order, and the grouped
non-explicit, none/maxAckPending and cumulative/maxAckPending configuration
refusals. -/
def run : IO (List Result) := do
  let subscription ← subscribesFlushesAndDispatches
  let settlement ← acknowledgesAfterHandler
  let negative ← negativeAcknowledgementTime
  let refusal ← refusalPublishesTerm
  let exception ← handlerExceptionSettlesAndReports
  let redelivery ← concurrentRedeliverySettlesOnce
  let dispatchOnly ← noneDispatchesWithoutSettlement
  let cumulative ← cumulativeAcknowledgementWithholdsLaterAck
  let retry ← retriedDeliveryPrecedesLaterAck
  let flowControl ← flowControlSettlesLikeAll
  let groupedRefusal ← refusesGroupedNonExplicit
  let nonePendingRefusal ← refusesNoneWithMaxAckPending
  let cumulativePendingRefusal ← refusesCumulativeWithMaxAckPending
  let boundedCumulative ← boundedCumulativeWithholdsLaterAck
  let results : List Result :=
    [ subscription, settlement, negative, refusal, exception, redelivery
    , dispatchOnly, cumulative, retry, flowControl, groupedRefusal
    , nonePendingRefusal, cumulativePendingRefusal, boundedCumulative ]
  return results

end NatsTest.JetStream.RuntimePush
