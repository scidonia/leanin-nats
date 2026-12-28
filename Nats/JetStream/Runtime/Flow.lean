/-
  The push-consumer loop above flow control, idle heartbeats and ordered
  delivery.

  A push consumer's server delivers messages to the subject the consumer names,
  and it also sends two kinds of control message on that same subject: a
  flow-control request asking the client to confirm it has caught up, and an
  idle heartbeat that says the consumer is still alive and may carry the reply
  subject of a flow-control request the server is waiting on.  This module is
  the loop above `Nats.JetStream.Runtime.Push`: it keeps that runtime's
  subscription, interest flush, dispatch and settlement behavior, and adds the
  responses, the liveness bound and the ordered mode below.

  The loop is transport-neutral.  `Ops` embeds the push runtime's own transport
  surface, so every operation Push already drives is supplied by the caller
  unchanged, and adds the two operations only this loop needs: `reply`, an
  empty-body publication on a control message's reply subject, and
  `nextWithin`, a read that gives up after a bound instead of waiting for the
  next message.  Each transport supplies its own client, subscription and error
  type, and the runtime never invents an error.

  Both control messages are intercepted before Push sees them, so neither
  reaches the caller's handler and neither is taken or settled as a delivery.
  A flow-control request is status 100 with the description `FlowControl
  Request`, and the subject to answer is its own reply subject.  An idle
  heartbeat is status 100 with the description `Idle Heartbeat`; when its
  header block carries `Nats-Consumer-Stalled`, that field's value is the reply
  subject of a flow-control request the server is waiting on, and it is
  answered the same way.  A heartbeat refreshes the liveness deadline whether
  or not it carries a stalled subject.  Any other status, including a status
  100 this model does not know, is passed on as a delivery, because Push's own
  surface is the place an unrecognized message becomes visible.

  `AckPolicy.flowControl` is accepted and accounted like `all`: the loop takes
  a ticket only when the mirrored engine holds the delivery, and settles it the
  way `.all` does.  A limitation of this loop is that `Ops.reply` publishes an
  empty body on the control message's reply subject, while the server's
  flow-control acknowledgement path reads the `Nats-Last-Consumer` and
  `Nats-Last-Stream` response headers (`server/consumer.go:6103-6122`).  The
  `Ops.reply` signature cannot express those headers, so the policy is
  accepted and settles like `all` here, but the server's flow-control response
  header expectation is not met by this transport surface.

  This loop runs its configuration through `Push.run`, so it inherits Push's
  pre-subscription refusals: a zero `maxInFlight`, a grouped non-explicit
  acknowledgement policy, a `.none` consumer with a finite `maxAckPending`, and
  a cumulative `.all` or `.flowControl` consumer with a finite `maxAckPending`
  are rejected before any transport call as `.handler` failures beginning
  `invalid Push config:`.  This module adds no validation of its own and keeps
  the flow-control reply-header limitation described above.

  A `.working` outcome is forwarded to Push as its existing settlement path:
  under `.explicit`, `.all` and `.flowControl` it publishes `+WPI` on the
  delivery's exact raw reply subject and leaves the delivery pending so the
  acknowledgement wait restarts; under `.none` raw `Push.run` ignores it like
  any other handler outcome.  The service binding refuses `.flowControl`
  bindings before transport and refuses `.working` under push `.none` as
  `unsupportedOutcome` before any result or settlement publication; a raw
  `Msg.reply` publication or `AckKind.inProgress` remains the documented escape
  hatch for a caller that needs a working acknowledgement where the binding
  refuses it.

  A control reply is published only after every piece of work the loop accepted
  has finished, under every acknowledgement policy, `.none` included:

  * An accepted delivery whose reply names a stream sequence takes a work
    ticket when the loop reads it for Push, unless it is already in flight or
    the delivery engine would not take it — settled, stale, or refused by the
    configured pending bound.  The ticket is what covers the gap between
    reading a delivery and its handler starting, and it is retired when that
    delivery's settlement is published — or, under `.none`, where nothing is
    settled, when its handler returns.
  * Every invocation of the caller's handler is counted when it starts and
    retired when it returns, so a running handler keeps the reply withheld
    however long it takes.
  * A redelivery of a sequence whose handler is still running is the server's
    deferred copy, not a second message: it takes no second ticket, and Push
    remembers it instead.  If that handler rejects the delivery and the
    negative acknowledgement is accepted, the ticket stays in the work set
    across that settlement and through the deferred retry's handler until the
    retry's own settlement is accepted, so the reply cannot slip into the gap
    between a refusal and the retry it started, nor ahead of the retry's
    settlement; the retry's entry leaves it in place.  The loop mirrors the
    retry's own take, so a retry Push refuses starts no work and retires the
    ticket with the settlement.  Accepting, ending, or restarting the
    acknowledgement wait retires the ticket when that settlement is accepted; a
    settlement the transport refuses abandons the ticket as the run returns.
  * Under `.none` Push dispatches every delivery it reads and settles nothing,
    so every forwarded message — a duplicate included — takes its own ticket,
    which its handler retires on return.

  The ticket rule needs the same admission decision Push makes.  The loop keeps
  the delivery engine's state beside Push's and applies the same `take` and
  `settle` events to it, so a ticket is taken exactly when Push dispatches the
  delivery: a stale redelivery, a sequence already settled out of order, and a
  sequence refused by the configured pending bound are forwarded but ignored by
  Push, and none of them leaves a ticket behind that could withhold a reply
  forever.  The mirrored take passes a zero observation time because the push
  loop never observes an acknowledgement-wait expiry, so only the pending
  membership, the floor and the bound decide admission.  After an accepted
  negative acknowledgement Push takes the deferred redelivery into that same
  engine with the deferred delivery's own address, and the loop mirrors that
  take too, so the pending bound a later delivery sees is the one Push applies.

  Awaiting a message is bounded only when a heartbeat timeout is configured.
  Each received message — a delivery or a control message — refreshes the
  monotonic deadline, because any message is evidence that the consumer is
  alive; the idle heartbeat is what the server sends while the consumer is
  otherwise quiet, so a missing heartbeat is silence that outlives the
  deadline.  The read then gives up when the deadline elapses, the reading loop
  stops, Push waits for the handler work it already started, and the run
  returns the typed stall failure.  Without a configured timeout the loop
  reads through the push runtime's own unbounded read.

  Ordered delivery is opt-in and starts from the caller's stream sequence.
  While it is enabled, a delivery whose stream sequence is the expected one is
  forwarded and the expectation advances; a delivery above the expectation is a
  gap, is recorded in the run's report, and is not forwarded, so the caller's
  handler never sees an out-of-order message; a delivery below the expectation
  is stale and is not forwarded.  A delivery whose reply names no stream
  sequence cannot be placed in that order, so it is forwarded and Push reports
  its own outcome.  A gap does not end the loop: the missing sequence may still
  arrive and be forwarded in order.

  Ending is typed.  `run` returns the ordered-mode gaps it refused, or a
  `Failure`: the push runtime's own transport, handler, or missing-address
  failure, this loop's `.stalled` failure, a `.protocol` failure for a control
  message that names no textual reply subject, or `.raised` for a transport
  operation that raised.  The first failure observed is the one reported, and a
  failure recorded while accepted work is still draining replaces the clean
  result.  A settlement the transport refuses is Push's failure and is
  reported with the push runtime's precedence.  The client is not closed here,
  and the subscription is withdrawn only to release a read blocked after a
  control reply could not be published, because the caller owns the client.

  A control reply is an empty-body publication on the request's reply subject;
  nothing about a broker is claimed here, only what the loop asks the transport
  to do with the messages a transport hands it.

  <https://docs.nats.io/reference/jetstream/api/headers>
  <https://docs.nats.io/nats-concepts/jetstream/consumers#pushconsumers>
-/
import Nats.Headers
import Nats.JetStream.Delivery
import Nats.JetStream.Runtime.Push
import Nats.Msg
import Nats.Wire
import Std.Sync.Mutex

namespace Nats
namespace JetStream
namespace Runtime
namespace Flow

open Nats.Wire
open Nats.JetStream.Ack

/-- What one bounded read produced. -/
inductive Arrival where
  /-- A message arrived within the bound. -/
  | message (message : Nats.Msg)
  /-- The subscription ended before the bound elapsed. -/
  | ended
  /-- The bound elapsed with no message. -/
  | silent
  deriving Repr

/-- The transport operations the flow loop is parameterized over.

`push` is the push runtime's own surface — `subscribe`, `unsubscribe`, `next`,
`settle`, `nowMs`, `flush` and `errorMessage` — supplied by the transport
unchanged.  `next` is the unbounded read the loop uses when no heartbeat
timeout is configured.  `reply` publishes the empty body that answers a
flow-control request on the reply subject the request named.  `nextWithin`
reads the next message but gives up after the given milliseconds, reporting
`silent` rather than waiting for a message that does not come; a transport that
ended reports `ended` instead.

A transport keeps its own error type.  A `reply`, `next` or `nextWithin` that
raises instead of returning is reported as `.raised`, and a `reply` the
transport refuses is a `.transport` failure. -/
structure Ops (Client Subscription Error : Type) where
  /-- The push runtime's transport surface. -/
  push : Push.Ops Client Subscription Error
  /-- Publish an empty body on a control message's reply subject. -/
  reply : Client → String → IO (Except Error Unit)
  /-- Read the next message, giving up after the given milliseconds. -/
  nextWithin : Subscription → Nat → IO (Except Error Arrival)

/-- The flow loop's configuration. -/
structure Config where
  /-- The push loop's own configuration. -/
  push : Push.Config
  /-- The monotonic heartbeat timeout in milliseconds; `none` disables both
  the bound on a read and stall reporting.  It is in the same unit as the push
  runtime's `nowMs`. -/
  heartbeatTimeoutMs : Option Nat := none
  /-- Ordered delivery's first expected stream sequence; `none` forwards every
  delivery whatever its order. -/
  orderedFrom : Option Nat := none
  deriving Repr, DecidableEq, BEq

/-- One ordered-mode delivery refused because a lower sequence was due. -/
structure Gap where
  /-- The stream sequence the ordered mode expected. -/
  expected : Nat
  /-- The stream sequence the delivery carried. -/
  received : Nat
  deriving Repr, DecidableEq, BEq

/-- What a clean run reports. -/
structure Report where
  /-- The ordered-mode deliveries refused as out of order, in arrival order. -/
  gaps : List Gap := []
  deriving Repr, DecidableEq, BEq

/-- A flow-loop failure.

A failure is not a clean result: the caller reads it instead of the report the
loop would otherwise return.  The push runtime's own failures keep their
meaning, and this loop adds the stall, a malformed control message, and an
operation that raised. -/
inductive Failure (Error : Type) where
  /-- A read, settlement, or control reply the transport refused. -/
  | transport (error : Error)
  /-- The caller's handler raised, with its exception's message. -/
  | handler (message : String)
  /-- A settlement-requiring outcome for a delivery with no parsed
  acknowledgement address. -/
  | missingAcknowledgementAddress
  /-- No idle heartbeat arrived inside the configured monotonic timeout. -/
  | stalled (timeoutMs : Nat)
  /-- A control message this loop cannot act on: a flow-control request or a
  `Nats-Consumer-Stalled` field whose reply subject is absent or is not
  UTF-8. -/
  | protocol (message : String)
  /-- A transport operation raised instead of returning.  `operation` names
  the callback and `message` carries the exception's text. -/
  | raised (operation : String) (message : String)
  deriving Repr, BEq

/-- The push runtime's failure, in this loop's vocabulary. -/
private def pushFailure {Error : Type} : Push.Failure Error → Failure Error
  | .transport error => .transport error
  | .handler message => .handler message
  | .missingAcknowledgementAddress => .missingAcknowledgementAddress

/-- How close a read's bound is. -/
private inductive Bound where
  /-- No heartbeat timeout is configured; read without a bound. -/
  | unbounded
  /-- Wait for the remaining milliseconds, under the configured timeout that
  a silence of that length reports. -/
  | wait (timeoutMs : Nat) (milliseconds : Nat)
  /-- The deadline has passed; the stall has been recorded. -/
  | expired

/-- What the reading loop decided about one message it read. -/
private inductive Decision where
  /-- Forward the delivery to the push runtime. -/
  | forward (message : Nats.Msg)
  /-- The message was consumed; keep reading. -/
  | again
  /-- The loop must stop and report what it recorded. -/
  | stop

/-- The control message a delivery carries, when it is one this loop answers.

The two descriptions are matched exactly, as the server sends them. -/
private inductive Control where
  /-- A flow-control request, answered on this reply subject. -/
  | flowControl (reply : String)
  /-- An idle heartbeat, with the stalled flow-control reply subject it may
  carry. -/
  | idleHeartbeat (stalled : Option String)

/-- The loop's own bookkeeping, read and written under one mutex.

`tickets` are the accepted deliveries not yet retired, one per dispatch under
`.explicit` and `.all`, and one per forwarded message under `.none`;
`unsequenced` counts accepted work whose message names no stream sequence.
`invocations` counts the handler calls that are running, and `active` keeps the
same count per stream sequence so a redelivery of a sequence whose handler runs
is recognized as a duplicate while its ticket is held for a settlement.
`deferred` holds the acknowledgement address of the latest redelivery that
arrived for a sequence while its handler was running; its ticket stays in
`tickets` until the deferred retry's settlement is accepted.
`mirror` is the delivery engine's admission state, which the loop applies the
same `take` and `settle` events to as Push does.  `pendingReplies` are the
control reply subjects waiting for the drain, and `replyDraining` is true while
one drain batch is publishing them, so a second completion or reader waits for
that batch instead of starting another. -/
private structure Model (Error : Type) where
  /-- Accepted deliveries not yet retired, by stream sequence. -/
  tickets : List Nat
  /-- Accepted deliveries whose message names no stream sequence. -/
  unsequenced : Nat
  /-- Handler invocations currently running. -/
  invocations : Nat
  /-- Running invocations per stream sequence. -/
  active : List (Nat × Nat)
  /-- The deferred redelivery for each sequence whose handler ran when it
  arrived, by its acknowledgement address. -/
  deferred : List AckAddress
  /-- Control reply subjects waiting for the drain. -/
  pendingReplies : List String
  /-- Whether a drain batch is publishing; only its owner takes the queue. -/
  replyDraining : Bool
  /-- The delivery engine's admission state, kept beside Push's. -/
  mirror : Delivery.State
  /-- The stream sequence the ordered mode expects next; `none` when disabled. -/
  ordered : Option Nat
  /-- The monotonic heartbeat deadline, once the first read established it. -/
  heartbeat : Option Nat
  /-- Ordered-mode deliveries refused as out of order. -/
  gaps : List Gap
  /-- The first failure the loop observed. -/
  failure : Option (Failure Error)
  /-- Whether the failure has already claimed the subscription withdrawal. -/
  withdrawalClaimed : Bool

/-- Whether every piece of accepted work has finished. -/
private def drained {Error : Type} (model : Model Error) : Bool :=
  model.tickets.isEmpty && model.unsequenced == 0 && model.invocations == 0

/-- The running invocation count for one stream sequence. -/
private def activeCount : List (Nat × Nat) → Nat → Nat
  | [], _ => 0
  | (streamSeq, count) :: rest, target =>
    if streamSeq == target then count + activeCount rest target
    else activeCount rest target

/-- One more running invocation for a stream sequence. -/
private def bumpActive : List (Nat × Nat) → Nat → List (Nat × Nat)
  | [], target => [(target, 1)]
  | (streamSeq, count) :: rest, target =>
    if streamSeq == target then
      (streamSeq, count + 1) :: rest
    else
      (streamSeq, count) :: bumpActive rest target

/-- One fewer running invocation for a stream sequence, dropping the entry when
the last one returns. -/
private def dropActive : List (Nat × Nat) → Nat → List (Nat × Nat)
  | [], _ => []
  | (streamSeq, count) :: rest, target =>
    if streamSeq == target then
      if count ≤ 1 then rest else (streamSeq, count - 1) :: rest
    else
      (streamSeq, count) :: dropActive rest target

/-- Remove one ticket for a stream sequence, leaving the others as they are. -/
private def removeTicket : List Nat → Nat → List Nat
  | [], _ => []
  | streamSeq :: rest, target =>
    if streamSeq == target then rest
    else streamSeq :: removeTicket rest target

/-- The deferred acknowledgement address for one stream sequence. -/
private def deferredAddress? (deferred : List AckAddress) (streamSeq : Nat) :
    Option AckAddress :=
  deferred.find? (fun address => address.streamSeq == streamSeq)

/-- Record a deferred redelivery, replacing the earlier copy for its sequence:
the push runtime remembers only the latest deferred delivery. -/
private def setDeferred (deferred : List AckAddress) (address : AckAddress) :
    List AckAddress :=
  deferred.filter (fun current => current.streamSeq != address.streamSeq) ++
    [address]

/-- Drop the deferred redelivery for one stream sequence. -/
private def removeDeferred (deferred : List AckAddress) (streamSeq : Nat) :
    List AckAddress :=
  deferred.filter (fun address => address.streamSeq != streamSeq)

/-- Record a failure unless one is already recorded.  The first failure the
loop observes is the one a caller reads. -/
private def recordFailure {Error : Type} (model : Std.Mutex (Model Error))
    (failure : Failure Error) : IO Unit :=
  model.atomically do
    let current ← get
    if current.failure.isSome then
      pure ()
    else
      set ({ current with failure := some failure } : Model Error)

/-- Read the monotonic clock, reporting a raise as a failure rather than
letting it escape with accepted work still running. -/
private def nowMsOr {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (model : Std.Mutex (Model Error)) :
    IO (Option Nat) := do
  try
    pure (some (← ops.push.nowMs))
  catch error => do
    recordFailure model (.raised "nowMs" (toString error))
    pure none

/-- Take a delivery into the mirrored engine, reporting the state it leaves
and whether the engine holds that delivery now.

This is the admission decision the push runtime makes, applied to the loop's
own copy of the engine's state: a sequence at or below the floor, or one
already settled out of order, is not held, and a new sequence at the configured
pending bound is not either. -/
private def takeMirror (config : Delivery.Config) (state : Delivery.State)
    (address : AckAddress) (now : Nat) : Delivery.State × Bool :=
  let next := Delivery.step config state (.take address now)
  let held := next.pending.any fun pending =>
    pending.ackAddress.streamSeq == address.streamSeq
  (next, held)

/-- The acknowledgement address a delivered message's reply names; `none` when
the message has no reply or its reply is not an acknowledgement subject. -/
private def acknowledgementAddress? (message : Nats.Msg) :
    Option AckAddress :=
  message.reply.bind fun reply =>
    match viewText? reply with
    | none => none
    | some subject => AckAddress.parse? subject

/-- The first value under the given header key, in wire order. -/
private def headerValue? (fields : List (View × View)) (name : String) :
    Option View :=
  match fields with
  | [] => none
  | (key, value) :: rest =>
    if viewText? key == some name then some value
    else headerValue? rest name

/-- Classify a message as a control message this loop answers.

A flow-control request must name a textual reply subject.  An idle heartbeat
may name one under `Nats-Consumer-Stalled`.  Any other message, including a
status this model does not know, is `none` and is left to the push runtime. -/
private def controlOf (message : Nats.Msg) :
    Except String (Option Control) := do
  match message.headers with
  | none => pure none
  | some block =>
    match block.status with
    | none => pure none
    | some status =>
      if status.code != 100 then
        pure none
      else
        let description ←
          match viewText? status.description with
          | some text => pure text
          | none => throw "a status 100 description is not UTF-8"
        if description == "FlowControl Request" then
          let reply ←
            match message.reply with
            | none =>
              throw "a flow control request carries no reply subject"
            | some reply =>
              match viewText? reply with
              | some text => pure text
              | none => throw "a flow control request's reply subject is not UTF-8"
          pure (some (.flowControl reply))
        else if description == "Idle Heartbeat" then
          let stalled ←
            match headerValue? block.fields "Nats-Consumer-Stalled" with
            | none => pure none
            | some value =>
              match viewText? value with
              | some text => pure (some text)
              | none => throw "a Nats-Consumer-Stalled value is not UTF-8"
          pure (some (.idleHeartbeat stalled))
        else
          pure none

/-- Queue one control reply subject unless it is already waiting. -/
private def queueReply {Error : Type} (model : Std.Mutex (Model Error))
    (reply : String) : IO Unit :=
  model.atomically do
    let current ← get
    if current.pendingReplies.contains reply then
      pure ()
    else
      set ({ current with
              pendingReplies := current.pendingReplies ++ [reply] }
        : Model Error)

/-- Publish one control reply's empty body, reporting whether the transport
accepted it. -/
private def publishReply {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (model : Std.Mutex (Model Error)) (reply : String) : IO Bool := do
  let refused : Option (Except Error Unit) ←
    try
      pure (some (← ops.reply client reply))
    catch error => do
      recordFailure model (.raised "reply" (toString error))
      pure none
  match refused with
  | none => pure false
  | some (.error error) => do
    recordFailure model (.transport error)
    pure false
  | some (.ok ()) => pure true

/-- Publish the queued control replies in order until one is refused,
reporting whether the whole list was accepted. -/
private partial def publishQueued {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (model : Std.Mutex (Model Error)) : List String → IO Bool
  | [] => pure true
  | reply :: rest => do
    if ← publishReply ops client model reply then
      publishQueued ops client model rest
    else
      pure false

/-- Publish every queued control reply once the drain is empty, in the order
the requests arrived.

One batch owns the drain at a time.  The caller that finds the accepted work
drained and the queue nonempty takes the queued subjects and the ownership
flag under the lock; a completion or reader that queues a reply meanwhile
leaves it for that batch rather than starting a second one.  The subjects are
published after the lock is released, so a transport that is slow to publish
does not stop a completion from recording its retirement.  A publish the
transport refuses stops the batch: the run is failing, the first failure stays
the result, and neither the rest of this batch nor a later batch is published.
After a batch the transport accepted, the owner releases the flag and looks at
the queue again, so a reply queued while it published is not lost. -/
private def drainReplies {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (model : Std.Mutex (Model Error)) : IO Unit := do
  let mut continuing := true
  while continuing do
    let due ← model.atomically do
      let current ← get
      if current.failure.isNone && drained current &&
          !current.replyDraining && !current.pendingReplies.isEmpty then
        set ({ current with
                pendingReplies := []
                replyDraining := true } : Model Error)
        return current.pendingReplies
      else
        return []
    if due.isEmpty then
      continuing := false
    else do
      let published ← publishQueued ops client model due
      model.atomically do
        let current ← get
        set ({ current with replyDraining := false } : Model Error)
      if !published then
        continuing := false

/-- Withdraw the subscription once, to release a read blocked after a control
reply could not be published.  A refused withdrawal is reported on the error
output; it is cleanup, so it does not replace the failure the run reports. -/
private def stopLoop {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (model : Std.Mutex (Model Error))
    (live : IO.Ref (Option Subscription)) : IO Unit := do
  let claimed ← model.atomically do
    let current ← get
    if current.withdrawalClaimed then
      return false
    else
      set ({ current with withdrawalClaimed := true } : Model Error)
      return true
  if claimed then
    match ← live.get with
    | none => pure ()
    | some subscription =>
      match ← ops.push.unsubscribe client subscription with
      | .ok () => pure ()
      | .error error =>
        IO.eprintln
          s!"the flow runtime could not withdraw the subscription: \
            {ops.push.errorMessage error}"

/-- How long the next read may wait, and whether the heartbeat deadline has
already passed.

The deadline is established by the first read and refreshed on every received
message.  An elapsed deadline records the stall and reports `expired`; the
existing failure, if one was recorded first, is kept. -/
private def readBound {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (config : Config)
    (model : Std.Mutex (Model Error)) : IO Bound := do
  match config.heartbeatTimeoutMs with
  | none => pure .unbounded
  | some timeout =>
    match ← nowMsOr ops model with
    | none => pure .expired
    | some now =>
      model.atomically do
        let current ← get
        match current.heartbeat with
        | none => do
          set ({ current with heartbeat := some (now + timeout) }
            : Model Error)
          return Bound.wait timeout timeout
        | some deadline =>
          if deadline ≤ now then
            let current :=
              match current.failure with
              | none => { current with failure := some (.stalled timeout) }
              | some _ => current
            set current
            return Bound.expired
          else
            return Bound.wait timeout (deadline - now)

/-- Read the next message without a bound, through the push runtime's own
read. -/
private def readUnbounded {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (model : Std.Mutex (Model Error))
    (subscription : Subscription) : IO (Option Nats.Msg) := do
  let arrival : Except String (Option Nats.Msg) ←
    try
      pure (.ok (← ops.push.next subscription))
    catch error =>
      pure (.error (toString error))
  match arrival with
  | .error message => do
    recordFailure model (.raised "next" message)
    pure none
  | .ok none => pure none
  | .ok (some message) => pure (some message)

/-- Read the next message, giving up after `milliseconds` of silence.

Silence inside the configured bound is the stall, so the typed failure is
recorded here; a read the transport ended returns `none` for the subscription.
A raise is reported rather than escaping with accepted work still running. -/
private def readWithin {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (model : Std.Mutex (Model Error))
    (subscription : Subscription) (timeoutMs milliseconds : Nat) :
    IO (Option Nats.Msg) := do
  let arrival : Option (Except Error Arrival) ←
    try
      pure (some (← ops.nextWithin subscription milliseconds))
    catch error => do
      recordFailure model (.raised "nextWithin" (toString error))
      pure none
  match arrival with
  | none => pure none
  | some (.error error) => do
    recordFailure model (.transport error)
    pure none
  | some (.ok .ended) => pure none
  | some (.ok .silent) => do
    recordFailure model (.stalled timeoutMs)
    pure none
  | some (.ok (.message message)) => pure (some message)

/-- Admit one delivery into the ordered mode, reporting whether it may be
forwarded.

The expected sequence is the caller's first sequence advanced by every
forwarded delivery.  A delivery above it is a gap and is recorded but not
forwarded; a delivery below it is stale and is not forwarded either.  A
delivery whose reply names no stream sequence cannot be placed, so it is
forwarded unchanged. -/
private def admitOrdered {Error : Type} (model : Std.Mutex (Model Error))
    (address : Option AckAddress) : IO Bool :=
  model.atomically do
    let current ← get
    match current.ordered with
    | none => return true
    | some expected =>
      match address with
      | none => return true
      | some address =>
        if address.streamSeq == expected then
          set ({ current with ordered := some (expected + 1) } : Model Error)
          return true
        else if expected < address.streamSeq then
          set ({ current with
                  gaps := current.gaps ++
                    [{ expected := expected
                       received := address.streamSeq }] }
            : Model Error)
          return false
        else
          return false

/-- Account the accepted work of one delivery that is about to be forwarded.

Under `.none` the push runtime dispatches every delivery it reads and settles
nothing, so every message takes its own ticket, retired when its handler
returns.  Under `.explicit`, `.all` and `.flowControl` the ticket is taken only
when the mirrored engine holds the delivery — the same decision Push will
make — and a redelivery of a sequence already in flight takes no ticket: Push
defers it instead, and the running handler's decision transfers the ticket
when it rejects the delivery.

The mirrored take passes time zero because the push loop never observes an
acknowledgement-wait expiry, so only the pending membership, the floor and the
pending bound decide admission. -/
private def recordAccepted {Error : Type} (config : Config)
    (model : Std.Mutex (Model Error)) (address : Option AckAddress) :
    IO Unit := do
  match config.push.delivery.ackPolicy with
  | .none =>
    model.atomically do
      let current ← get
      match address with
      | some address =>
        set ({ current with
                tickets := current.tickets ++ [address.streamSeq] }
          : Model Error)
      | none =>
        set ({ current with unsequenced := current.unsequenced + 1 }
          : Model Error)
  | .explicit | .all | .flowControl =>
    match address with
    | none =>
      model.atomically do
        let current ← get
        set ({ current with unsequenced := current.unsequenced + 1 }
          : Model Error)
    | some address =>
      model.atomically do
        let current ← get
        let streamSeq := address.streamSeq
        if current.tickets.contains streamSeq ||
            activeCount current.active streamSeq > 0 then
          set ({ current with deferred := setDeferred current.deferred address }
            : Model Error)
        else
          let (mirror, held) :=
            takeMirror config.push.delivery current.mirror address 0
          if held then
            set ({ current with
                    mirror
                    tickets := current.tickets ++ [streamSeq] }
              : Model Error)
          else
            set ({ current with mirror } : Model Error)

/-- Account a settlement the transport accepted and retire the work it
completes.

The mirrored engine takes the same event Push applies, so the admission state
stays in step.  A negative acknowledgement a handler decision produced, and a
working acknowledgement, reach Push's `settleNonterminal`, which takes the
deferred redelivery into its engine with the deferred delivery's own address
before it decides what to dispatch; that take is mirrored here, with the same
address, so the pending record a later delivery's `maxAckPending` admission
sees is Push's.  A negative acknowledgement whose retry Push dispatches retains
the ticket — creating it if it is somehow already gone — until the retry's own
settlement is accepted, when that settlement retires it; a retry the take
refused leaves no pending work to cover, so the ticket is retired like any other
settlement's.  A working acknowledgement starts no retry, and every other
settlement retires the ticket and clears the deferred mark.

The negative acknowledgement Push publishes for a handler that raised comes
from its exception path, which takes no deferred delivery and dispatches no
retry.  A settlement carries no marker for which path published it, so the
mirror applies the same deferred take there as well; the failure that produced
it ends the run, so the extra mirror transition is not followed by a retry. -/
private def accountSettlement {Error : Type} (config : Config)
    (model : Std.Mutex (Model Error)) (address : AckAddress)
    (settlement : Delivery.Settlement) : IO Unit :=
  model.atomically do
    let current ← get
    let mirror :=
      Delivery.step config.push.delivery current.mirror
        (.settle address settlement)
    let streamSeq := address.streamSeq
    match settlement with
    | .nak _ =>
      match deferredAddress? current.deferred streamSeq with
      | some deferred =>
        let (mirror, held) :=
          takeMirror config.push.delivery mirror deferred 0
        let deferred := removeDeferred current.deferred streamSeq
        if held then
          let tickets :=
            if current.tickets.contains streamSeq then current.tickets
            else current.tickets ++ [streamSeq]
          set ({ current with
                  mirror := mirror
                  tickets := tickets
                  deferred := deferred }
            : Model Error)
        else
          set ({ current with
                  mirror := mirror
                  tickets := removeTicket current.tickets streamSeq
                  deferred := deferred }
            : Model Error)
      | none =>
        set ({ current with
                mirror
                tickets := removeTicket current.tickets streamSeq
                deferred := removeDeferred current.deferred streamSeq }
          : Model Error)
    | .working _ =>
      let mirror :=
        match deferredAddress? current.deferred streamSeq with
        | some deferred => (takeMirror config.push.delivery mirror deferred 0).1
        | none => mirror
      set ({ current with
              mirror := mirror
              tickets := removeTicket current.tickets streamSeq
              deferred := removeDeferred current.deferred streamSeq }
        : Model Error)
    | _ =>
      set ({ current with
              mirror
              tickets := removeTicket current.tickets streamSeq
              deferred := removeDeferred current.deferred streamSeq }
        : Model Error)

/-- Publish one settlement through the push runtime's settlement operation and
account it here.

The settlement is published on the delivery's exact raw subject, exactly as the
push runtime received it.  Only an accepted settlement changes the loop's
books: a refusal is the push runtime's failure, and the run ends with it, so
the admitted work is not retired.  The control replies are considered after the
accounting, so a settlement that completes the last outstanding work publishes
a waiting flow-control reply. -/
private def settleAndAccount {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (model : Std.Mutex (Model Error))
    (live : IO.Ref (Option Subscription)) (subject : String)
    (settlement : Delivery.Settlement) : IO (Except Error Unit) := do
  match ← ops.push.settle client subject settlement with
  | .error error => pure (.error error)
  | .ok () => do
    match AckAddress.parse? subject with
    | none =>
      recordFailure model
        (.protocol s!"a settlement was published on a subject that is not an \
          acknowledgement subject: {repr subject}")
    | some address => accountSettlement config model address settlement
    drainReplies ops client model
    let failed ← model.atomically do
      return (← get).failure.isSome
    if failed then
      stopLoop ops client model live
    else
      pure ()
    pure (.ok ())

/-- Admit one message the reading loop received.

Every received message refreshes the liveness deadline.  A control message is
answered or queued and consumed; a delivery passes the ordered mode and, when
forwarded, is accounted as accepted work before Push reads it.  A gap or a
stale sequence is consumed without a handler, and a control reply that
completes the drain is published here. -/
private def handleMessage {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (model : Std.Mutex (Model Error)) (message : Nats.Msg) :
    IO Decision := do
  match config.heartbeatTimeoutMs with
  | none => pure ()
  | some timeout =>
    match ← nowMsOr ops model with
    | none => pure ()
    | some now =>
      model.atomically do
        let current ← get
        set ({ current with heartbeat := some (now + timeout) }
          : Model Error)
  match controlOf message with
  | .error problem => do
    recordFailure model (.protocol problem)
    pure .stop
  | .ok (some control) => do
    match control with
    | .flowControl reply => queueReply model reply
    | .idleHeartbeat stalled =>
      match stalled with
      | some reply => queueReply model reply
      | none => pure ()
    drainReplies ops client model
    let failed ← model.atomically do
      return (← get).failure.isSome
    if failed then pure .stop else pure .again
  | .ok none => do
    let address := acknowledgementAddress? message
    if ← admitOrdered model address then
      recordAccepted config model address
      pure (.forward message)
    else
      pure .again

/-- One read under the bound the deadline allows. -/
private def readOnce {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error)
    (model : Std.Mutex (Model Error)) (subscription : Subscription)
    (bound : Bound) : IO (Option Nats.Msg) :=
  match bound with
  | .expired => pure none
  | .unbounded => readUnbounded ops model subscription
  | .wait timeoutMs milliseconds =>
    readWithin ops model subscription timeoutMs milliseconds

/-- Read, intercept and admit messages until one is forwarded, the
subscription ends, the bound elapses, or a failure stops the loop.

A control message never reaches Push: it is consumed here and the loop reads
on.  The bound is recomputed for every read from the refreshed deadline, so a
busy subscription is never mistaken for a stalled one. -/
private partial def advance {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (model : Std.Mutex (Model Error))
    (live : IO.Ref (Option Subscription)) (subscription : Subscription) :
    IO (Option Nats.Msg) := do
  let stopped ← model.atomically do
    return (← get).failure.isSome
  if stopped then
    pure none
  else
    let bound ← readBound ops config model
    match ← readOnce ops model subscription bound with
    | none => pure none
    | some message =>
      match ← handleMessage ops client config model message with
      | .forward message => pure (some message)
      | .again => advance ops client config model live subscription
      | .stop => pure none

/-- The caller's handler, wrapped with the loop's work accounting.

The invocation is counted before the handler runs and retired when it returns,
including when it raises.  A ticket kept across a deferred retry stays in the
work set at that retry's entry, so it covers the retry's callback as well as the
gap that preceded it and this loop's own control replies wait for the
settlement the retry publishes.  Under `.none` the forwarded message's ticket
retires here; under the settlement policies it retires when the settlement is
accepted, and this loop's own control replies are published when the last work
retires. -/
private def guardedHandler {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome)
    (model : Std.Mutex (Model Error))
    (live : IO.Ref (Option Subscription)) :
    Nats.Msg → Option AckAddress → IO Push.Outcome :=
  fun message address => do
    let streamSeq? := address.map fun value => value.streamSeq
    model.atomically do
      let current ← get
      let active :=
        match streamSeq? with
        | some streamSeq => bumpActive current.active streamSeq
        | none => current.active
      set ({ current with
              active
              invocations := current.invocations + 1 }
        : Model Error)
    try
      handler message address
    finally
      model.atomically do
        let current ← get
        let active :=
          match streamSeq? with
          | some streamSeq => dropActive current.active streamSeq
          | none => current.active
        let (tickets, unsequenced) :=
          match config.push.delivery.ackPolicy with
          | .none =>
            match streamSeq? with
            | some streamSeq =>
              (removeTicket current.tickets streamSeq, current.unsequenced)
            | none => (current.tickets, current.unsequenced - 1)
          | .explicit | .all | .flowControl =>
            match streamSeq? with
            | some _ => (current.tickets, current.unsequenced)
            | none => (current.tickets, current.unsequenced - 1)
        set ({ current with
                tickets
                unsequenced
                active
                invocations := current.invocations - 1 }
          : Model Error)
      drainReplies ops client model
      let failed ← model.atomically do
        return (← get).failure.isSome
      if failed then
        stopLoop ops client model live
      else
        pure ()

/-- Run the push consumer's loop with flow control, idle heartbeats and ordered
delivery.

The loop subscribes, flushes the interest and dispatches through
`Nats.JetStream.Runtime.Push`, so the push runtime's delivery, settlement and
redelivery behavior is kept: this module only reads ahead of it, answering the
server's control messages, bounding the wait for one, and refusing an
out-of-order delivery.  Every message the push runtime would have read is read
here and passed to it unchanged, except the two control messages and the
ordered-mode refusals, which are consumed without reaching the caller's
handler.

A clean return reports the ordered-mode gaps the loop refused.  A failure — the
push runtime's, a stall, a malformed control message, or a raised transport
operation — is returned instead, after the handler work the push runtime
already started has finished.  The client is not closed here, because the
caller owns it. -/
def run {Client Subscription Error : Type} (ops : Ops Client Subscription Error)
    (client : Client) (config : Config)
    (handler : Nats.Msg → Option AckAddress → IO Push.Outcome) :
    IO (Except (Failure Error) Report) := do
  let model ← Std.Mutex.new
    ({ tickets := []
       unsequenced := 0
       invocations := 0
       active := []
       deferred := []
       pendingReplies := []
       replyDraining := false
       mirror := { pending := [], ackFloor := 0, deliveredSeqs := [] }
       ordered := config.orderedFrom
       heartbeat := none
       gaps := []
       failure := none
       withdrawalClaimed := false } : Model Error)
  let live ← IO.mkRef (none : Option Subscription)
  let wrapped : Push.Ops Client Subscription Error :=
    { subscribe := fun client subject => do
        match ← ops.push.subscribe client subject with
        | .error error => pure (.error error)
        | .ok subscription => do
          live.set (some subscription)
          pure (.ok subscription)
      unsubscribe := fun client subscription => do
        live.set none
        ops.push.unsubscribe client subscription
      next := fun subscription =>
        advance ops client config model live subscription
      settle := fun client subject settlement =>
        settleAndAccount ops client config model live subject settlement
      nowMs := ops.push.nowMs
      flush := ops.push.flush
      errorMessage := ops.push.errorMessage }
  let pushed ← Push.run wrapped client config.push
    (guardedHandler ops client config handler model live)
  let (failure, gaps) ← model.atomically do
    let current ← get
    return (current.failure, current.gaps)
  match failure with
  | some failure => return .error failure
  | none =>
    match pushed with
    | .error failure => return .error (pushFailure failure)
    | .ok () => return .ok { gaps := gaps }

end Flow
end Runtime
end JetStream
end Nats
