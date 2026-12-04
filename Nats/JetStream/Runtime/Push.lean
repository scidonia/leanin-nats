/-
  The transport-neutral push-consumer runtime.

  A push consumer's server delivers messages to a subject the consumer names.
  This module is the loop above the pure delivery engine: it subscribes to that
  delivery subject through caller-supplied operations, hands each delivery it
  accepts to the caller's handler together with the acknowledgement address the
  message's reply subject names, and publishes the handler's outcome as a
  settlement when the consumer's policy requires one.

  The loop is transport-neutral.  `Ops` is the transport surface the runtime is
  parameterized over, by the client, subscription, and error types each
  transport supplies, so this module depends only on the message and
  acknowledgement types and on the toolchain's standard library.  `subscribe`
  — or the queue-aware `subscribeWithQueue` a grouped transport overrides —
  `next`, `settle` and `nowMs` are what this loop calls, with `flush` ordering
  the first read after the server has processed the interest and `unsubscribe`
  withdrawing it when that ordering fails.

  The handler receives the delivery and its parsed acknowledgement address:
  `some` when the message's reply subject parses as an acknowledgement subject,
  and `none` when the message has no reply subject or its reply is not one.  The
  message is passed exactly as received, so its reply stays the original view:
  a settlement must publish on that raw subject rather than a reconstruction
  from the parsed address, because the parser's v2 form drops the opaque
  domain, account hash and extension tokens a valid subject may carry.

  Reading and handling are separate.  The reading loop takes one delivery at a
  time from the subscription and hands it to a task of its own, so a slow
  handler delays only its own delivery: later deliveries are read, examined and
  dispatched while it runs.  Every decision about a delivery — whether the
  engine accepts it, which settlement is published for it, and what an `.all`
  acknowledgement may settle — is made under one coordinator mutex, so
  concurrent completions are serialized even though the handler work is not.
  The loop waits for every handler task it started before it returns, and its
  result carries the first failure it observed.

  Under `.explicit` and `.all` the loop keeps the delivery engine's model: an
  addressed delivery is taken before it is dispatched, so a sequence the engine
  ignores — one at or below the acknowledgement floor, one already settled
  beyond it, or one the pending bound refuses — reaches no handler and has no
  effects.  A handler that returns has its outcome published as a settlement on
  the delivery's own reply subject, and the settlement updates the model before
  the next decision is made.  Under `.none` the engine acknowledges on delivery
  and keeps no bookkeeping, so the loop dispatches without taking a delivery or
  publishing a settlement.

  A stream sequence has at most one handler running at a time.  A delivery of a
  sequence whose handler is still running is the server's redelivery of the
  same message, not a second message: it reaches no second handler and settles
  nothing of its own.  It is remembered instead, and if the running handler
  rejects its delivery it becomes that delivery's next attempt, so a redelivery
  that the runtime asked for is retried while a duplicate it did not ask for is
  never settled twice.  A sequence whose handler has already decided terminally
  is ignored when the server delivers it again.

  An `.all` acknowledgement settles every pending delivery at or below its own
  consumer sequence, so it is published only once an out-of-engine completion
  frontier allows it: every delivery the runtime accepted with a consumer
  sequence at or below the acknowledgement's own must already have a terminal
  handler decision — an accept or a term.  A negative or working decision is
  not terminal, so a delivery rejected earlier keeps a later acknowledgement
  withheld until it has been redelivered and its retry has decided terminally,
  and an acknowledgement the frontier withholds is published as soon as the
  decisions ahead of it become terminal.  The frontier is the runtime's own
  record of the deliveries it accepted; it is not derived from the engine,
  whose pending set no longer names a delivery whose handler is merely running.

  A settlement-requiring outcome needs a parsed address.  A delivery whose
  reply is absent or not an acknowledgement subject still reaches the handler
  with `none`, but under `.explicit` and `.all` its outcome cannot be published:
  the loop returns `.missingAcknowledgementAddress` after the handler has
  returned and publishes nothing.  Under `.none` nothing is missing, because
  dispatch alone settles nothing.

  A handler that raises on an addressed delivery is settled like any other
  outcome: under `.explicit` and `.all` the runtime publishes a NAK for it,
  observed at the moment the exception was caught, and returns
  `.error (.handler message)`.  Without a parsed address it publishes nothing,
  as no settlement can be addressed there.

  A transport call the transport refuses — subscribing, flushing the interest,
  the withdrawal that follows a failed flush, or publishing a settlement — is
  reported as a transport failure, and a handler that raises is reported as a
  handler failure.  The first failure ends the reading loop: no later delivery
  is dispatched, no later settlement is published, and the tasks already
  running are waited for, so a settlement is never published after the loop has
  returned its failure.

  A handler failure also withdraws the subscription, so a reading loop blocked
  on the server returns instead of outliving the failure.  That withdrawal is
  the loop's own cleanup, not a new result: a withdrawal the transport refuses
  does not replace the handler's failure, and the handler's message stays
  first with the transport's rendering of the refusal following it.

  A settlement the transport refuses ends the loop the same way: the
  settlement's own error is the result, the subscription is withdrawn so a
  blocked read returns, and a refused withdrawal is reported on the error
  output rather than replacing the settlement's typed error, which has no text
  to carry the detail.

  <https://docs.nats.io/nats-concepts/jetstream/consumers#pushconsumers>
-/
import Nats.JetStream.Delivery
import Nats.Msg
import Nats.Wire
import Std.Sync.Mutex

namespace Nats
namespace JetStream
namespace Runtime
namespace Push

open Nats.JetStream.Ack

/-- The transport operations the push runtime is parameterized over.

Each transport supplies its own client, subscription, and error type and its
own implementation of these operations; the runtime never invents an error.

`subscribe` claims the consumer's delivery subject as the only member of its
interest, and `subscribeWithQueue` claims it as one member of a queue group
when the consumer names one; `next` reads the next message that subscription
received — `none` once it ended — and `unsubscribe` withdraws the claim.
`settle` publishes one settlement command on a delivery's exact raw
acknowledgement subject.  `nowMs` is the monotonic clock, in milliseconds, that
a take deadline and a negative or working acknowledgement's observation time
come from.  `flush` waits for the transport's acknowledgement up to the given
milliseconds, and `errorMessage` renders a transport error for a reported
fault.

A transport whose subscription route can join a queue group overrides
`subscribeWithQueue`; its default ignores the group and delegates to
`subscribe`, so a transport without that route, and a consumer that names no
group, keep the subject-only subscription. -/
structure Ops (Client Subscription Error : Type) where
  /-- Subscribe to the consumer's delivery subject. -/
  subscribe : Client → String → IO (Except Error Subscription)
  /-- Subscribe to the consumer's delivery subject as one member of a queue
  group; `none` names no group.

  A transport that can join the group overrides this.  The default ignores the
  group and delegates to `subscribe`, so a transport without a queue-group
  route keeps its subject-only behavior rather than inventing a refusal.

  The default is fixed where the record is constructed, so it delegates to the
  `subscribe` of that construction.  A record update that replaces `subscribe`
  on an existing value therefore keeps the earlier default: a transport that
  changes `subscribe` also sets this field, or constructs a fresh literal. -/
  subscribeWithQueue : Client → String → Option String →
    IO (Except Error Subscription) :=
    fun client subject _group => subscribe client subject
  /-- Withdraw a subscription. -/
  unsubscribe : Client → Subscription → IO (Except Error Unit)
  /-- The next message a subscription received, or `none` once it ended. -/
  next : Subscription → IO (Option Nats.Msg)
  /-- Publish one settlement command on a delivery's exact raw acknowledgement
  subject. -/
  settle : Client → String → Delivery.Settlement → IO (Except Error Unit)
  /-- The monotonic clock, in milliseconds, read as an input. -/
  nowMs : IO Nat
  /-- Wait for the transport's acknowledgement, up to the given milliseconds. -/
  flush : Client → Nat → IO (Except Error Unit)
  /-- A transport error in words, for a reported fault. -/
  errorMessage : Error → String

/-- What a completed handler decides about its delivery.

The constructors are the engine's settlement commands without a time: the
runtime supplies the observation time for `nak` and `working` from its clock. -/
inductive Outcome where
  /-- Accept the delivery. -/
  | ack
  /-- Reject the delivery and request its redelivery now. -/
  | nak
  /-- Keep the delivery pending and restart its acknowledgement wait. -/
  | working
  /-- Stop delivering the message; it is neither acknowledged nor redelivered. -/
  | term
  deriving Repr, DecidableEq, BEq

/-- The push loop's configuration. -/
structure Config where
  /-- The delivery engine's consumer configuration.  Its `ackWait` is in the
  same monotonic millisecond unit as `Ops.nowMs`. -/
  delivery : Delivery.Config
  /-- The subject the consumer's server delivers messages to. -/
  subject : String
  /-- The queue group the consumer names, when it names one.  `none` is the
  subject-only subscription: a consumer without a group keeps a single
  worker's interest. -/
  deliverGroup : Option String := none
  deriving Repr, DecidableEq, BEq

/-- A runtime failure.

A failure is not a successful completion: the caller reads it instead of the
clean return the subscription would otherwise produce. -/
inductive Failure (Error : Type) where
  /-- A subscription the transport refused. -/
  | transport (error : Error)
  /-- A handler that raised, with its exception's message.

  The message is the handler's own.  When the withdrawal that ends the loop is
  refused, the transport's rendering of that refusal follows it, so the
  failure still names the handler first. -/
  | handler (message : String)
  /-- A settlement-requiring outcome for a delivery with no parsed
  acknowledgement address, so no settlement can be published for it. -/
  | missingAcknowledgementAddress
  deriving Repr, BEq

/-- The reply an addressed delivery carries: the exact subject text, and the
acknowledgement address that text parses to.

The subject is kept as received, because a settlement publishes on it verbatim
rather than on a reconstruction from the parsed address. -/
private structure Acknowledgement where
  /-- The address the reply subject names. -/
  address : AckAddress
  /-- The reply subject exactly as received. -/
  subject : String

/-- The reply subject a delivered message carries, exactly as received,
together with the acknowledgement address it names; `none` when the message has
no reply subject or its reply is not an acknowledgement subject.

The reply is read through its own view, so the exact received subject is what
is parsed, and the message keeps that view for the caller. -/
private def acknowledgementOf (message : Nats.Msg) : Option Acknowledgement :=
  message.reply.bind fun reply =>
    match Nats.Wire.viewText? reply with
    | none => none
    | some subject =>
      (AckAddress.parse? subject).map fun address =>
        { address := address, subject := subject }

/-- The settlement command an outcome publishes at the time the loop observed
the delivery. -/
private def settlementOf (outcome : Outcome) (now : Nat) :
    Delivery.Settlement :=
  match outcome with
  | .ack => Delivery.Settlement.ack
  | .nak => Delivery.Settlement.nak now
  | .working => Delivery.Settlement.working now
  | .term => Delivery.Settlement.term

/-- Take an addressed delivery into the engine's model, reporting the state it
leaves and whether the engine holds that delivery now.

A take the engine ignores leaves the pending set without the sequence, so such
a delivery has no effects and is not dispatched. -/
private def takeDelivery (config : Delivery.Config) (state : Delivery.State)
    (address : AckAddress) (now : Nat) : Delivery.State × Bool :=
  let next := Delivery.step config state (.take address now)
  let held := next.pending.any (fun pending =>
    pending.ackAddress.streamSeq == address.streamSeq)
  (next, held)

/-- Invoke the handler, turning an exception into its message. -/
private def invokeHandler (handler : Nats.Msg → Option AckAddress → IO Outcome)
    (message : Nats.Msg) (address : Option AckAddress) :
    IO (Except String Outcome) := do
  let outcome : Except String Outcome ←
    try
      pure (.ok (← handler message address))
    catch error =>
      pure (.error (toString error))
  return outcome

/-- One delivery the reading loop decided to dispatch: the message exactly as
received, the address its handler is given, and the acknowledgement a
settlement for it publishes on.

`acknowledgement` is `some` only when a settlement is required for the delivery
and the message carried a parsed address. -/
private structure Planned where
  /-- The delivery, exactly as received. -/
  message : Nats.Msg
  /-- The acknowledgement address the handler is given. -/
  address : Option AckAddress
  /-- The raw reply subject and parsed address a settlement publishes on. -/
  acknowledgement : Option Acknowledgement

/-- Where a stream sequence stands in the runtime's completion frontier. -/
private inductive Stage where
  /-- A handler is running for it. -/
  | active
  /-- Its handler decided a negative or working outcome: it stays pending and
  is not terminal until a retry decides otherwise. -/
  | awaiting
  /-- Its handler decided an accept or a term. -/
  | terminal
  deriving Repr, DecidableEq, BEq

/-- What the runtime knows about one stream sequence it accepted.

A sequence is `active` while its handler runs, `awaiting` after a decision that
left it pending, and `terminal` once its handler accepted or ended it.  A
terminal entry is kept only until the engine's floor has crossed it, so a
redelivery of a settled sequence is still recognized and ignored; a
nonterminal entry is the frontier that withholds a later `.all`
acknowledgement.

`consumerSeq` is the earliest consumer sequence the sequence was delivered at,
because a cumulative acknowledgement at or above that position would settle the
sequence on the server.  It is kept across a retry, so a negative or working
decision keeps withholding a later acknowledgement even when the redelivery
carries a different consumer sequence.  `deferred` holds a redelivery of the
sequence that arrived while its handler was still running. -/
private structure Tracked where
  /-- The delivery's stream sequence, the engine's identity for it. -/
  streamSeq : Nat
  /-- The earliest consumer sequence the sequence was delivered at. -/
  consumerSeq : Nat
  /-- Where the sequence stands in the runtime's frontier. -/
  stage : Stage
  /-- A redelivery that arrived while the handler was running. -/
  deferred : Option (Nats.Msg × Acknowledgement)

/-- An `.all` acknowledgement the frontier withholds until the deliveries ahead
of it have terminal handler decisions. -/
private structure Held where
  /-- The consumer sequence the acknowledgement would settle up to. -/
  consumerSeq : Nat
  /-- The delivery whose reply subject publishes it. -/
  acknowledgement : Acknowledgement

/-- The coordinator's state: the delivery engine's model, the runtime's own
completion frontier, the withheld acknowledgements, and the first failure.

Every field is read and written under the coordinator mutex, so a handler
completion and the reading loop never act on a partly updated model. -/
private structure Coordination (Error : Type) where
  /-- The delivery engine's state. -/
  engine : Delivery.State
  /-- The stream sequences the runtime accepted and has not yet finished with. -/
  tracked : List Tracked
  /-- `.all` acknowledgements waiting for the frontier to open. -/
  held : List Held
  /-- The first failure the loop observed; `none` until one occurs. -/
  failure : Option (Failure Error)
  /-- Whether a handler failure has stopped the loop: no further dispatch or
  settlement is produced once it is set. -/
  stopped : Bool
  /-- Whether a handler failure has already claimed the loop's withdrawal, so
  only one task withdraws the subscription. -/
  withdrawn : Bool

/-- The coordinator's state before any delivery is read. -/
private def Coordination.initial {Error : Type} : Coordination Error :=
  { engine := { pending := [], ackFloor := 0, deliveredSeqs := [] }
    tracked := []
    held := []
    failure := none
    stopped := false
    withdrawn := false }

/-- Move one stream sequence to a stage, leaving the other entries as they
are. -/
private def stageOf (tracked : List Tracked) (streamSeq : Nat)
    (stage : Stage) : List Tracked :=
  tracked.map fun entry =>
    if entry.streamSeq == streamSeq then { entry with stage := stage }
    else entry

/-- Mark one stream sequence terminal and discard any redelivery held for it:
a settled sequence is never retried. -/
private def terminate (tracked : List Tracked) (streamSeq : Nat) :
    List Tracked :=
  tracked.map fun entry =>
    if entry.streamSeq == streamSeq then
      { entry with stage := .terminal, deferred := none }
    else entry

/-- Discard the terminal entries the engine's floor has crossed: a redelivery
of such a sequence is stale to the engine too, so the runtime no longer needs
to recognize it.

A terminal entry the floor has not crossed is behind an earlier pending
delivery, and the engine still carries it in its delivered frontier; the entry
stays so a redelivery of it is ignored rather than dispatched again. -/
private def prune {Error : Type} (coordination : Coordination Error) :
    Coordination Error :=
  { coordination with
      tracked := coordination.tracked.filter fun entry =>
        !(entry.stage == .terminal &&
          decide (entry.streamSeq ≤ coordination.engine.ackFloor)) }

/-- Whether a cumulative acknowledgement at the given consumer sequence is
still withheld: some delivery at or below it has no terminal handler decision.

A terminal entry does not withhold anything — its decision is made — even when
its own settlement is still waiting on an entry ahead of it. -/
private def blockedAt {Error : Type} (coordination : Coordination Error)
    (consumerSeq : Nat) : Bool :=
  coordination.tracked.any fun entry =>
    entry.stage != .terminal && decide (entry.consumerSeq ≤ consumerSeq)

/-- The withheld acknowledgements the frontier now allows, in the order they
were withheld, and those still withheld. -/
private def dueHeld {Error : Type} (coordination : Coordination Error) :
    List Held × List Held :=
  coordination.held.partition fun held =>
    !blockedAt coordination held.consumerSeq

/-- Publish a list of settlements in order, applying each one to the engine's
model as it is accepted.

A settlement the transport refuses stops the list: the refusal is recorded as
the transport failure and nothing after it is published, because the caller
reads that failure rather than a clean completion. -/
private partial def publishAll {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Coordination Error)
    (pending : List (Acknowledgement × Delivery.Settlement)) :
    IO (Coordination Error) :=
  match pending with
  | [] => pure coordination
  | (addressed, settlement) :: rest => do
    match ← ops.settle client addressed.subject settlement with
    | .error error =>
      pure { coordination with
              failure := some (.transport error), stopped := true }
    | .ok () => do
      let engine :=
        Delivery.step config.delivery coordination.engine
          (.settle addressed.address settlement)
      publishAll ops client config { coordination with engine := engine } rest

/-- Publish every withheld acknowledgement the frontier now allows, keeping the
rest withheld. -/
private def drainHeld {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Coordination Error) : IO (Coordination Error) := do
  let (due, remaining) := dueHeld coordination
  let published ←
    publishAll ops client config coordination
      (due.map fun held => (held.acknowledgement, Delivery.Settlement.ack))
  if published.stopped then
    pure published
  else
    pure (prune { published with held := remaining })

/-- Examine one delivery under the coordinator mutex and decide whether to
dispatch it.

A delivery the engine ignores, a redelivery of a sequence whose handler is
already running, and a redelivery of a sequence whose handler has already
decided terminally are all declined: none of them reaches a handler and none
publishes anything.  A redelivery of a sequence awaiting its retry is taken and
dispatched, and a redelivery that arrives while the handler runs is remembered
so a negative decision can retry it.

The take reads the clock here, before the handler is started, because a
delivery's acknowledgement wait begins when it arrives. -/
private def plan {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (config : Config)
    (coordination : Std.Mutex (Coordination Error))
    (message : Nats.Msg) (acknowledgement : Option Acknowledgement) :
    IO (Option Planned) :=
  coordination.atomically do
    let current ← get
    if current.stopped then
      return none
    match config.delivery.ackPolicy with
    | .none =>
      -- Nothing is settled, so nothing is taken and nothing is withheld.
      return some
        { message := message
          address := (acknowledgement.map fun addressed => addressed.address)
          acknowledgement := none }
    | .explicit | .all =>
      match acknowledgement with
      | none =>
        -- The handler still sees the delivery; its outcome will be a failure.
        return some { message := message, address := none, acknowledgement := none }
      | some delivery => do
        match current.tracked.find? (fun entry =>
            entry.streamSeq == delivery.address.streamSeq) with
        | some entry =>
          match entry.stage with
          | .terminal =>
            -- Already accepted or ended: the server's redelivery is stale.
            return none
          | .active =>
            -- The same stream sequence, redelivered while its handler runs.
            -- It is not a second message: settle it once, through the
            -- running attempt, and keep it for a retry if that attempt
            -- rejects its delivery.
            let tracked := current.tracked.map fun other =>
              if other.streamSeq == entry.streamSeq then
                { other with deferred := some (message, delivery) }
              else other
            set ({ current with tracked := tracked } : Coordination Error)
            return none
          | .awaiting => do
            let now ← ops.nowMs
            let (engine, held) :=
              takeDelivery config.delivery current.engine delivery.address now
            if !held then
              -- The engine no longer holds the sequence: nothing to retry.
              set ({ current with engine := engine } : Coordination Error)
              return none
            else
              let tracked := stageOf current.tracked delivery.address.streamSeq .active
              set ({ current with engine := engine, tracked := tracked } : Coordination Error)
              return some
                { message := message
                  address := some delivery.address
                  acknowledgement := some delivery }
        | none => do
          let now ← ops.nowMs
          let (engine, held) :=
            takeDelivery config.delivery current.engine delivery.address now
          if !held then
            -- Stale, already settled, or refused by the pending bound.
            set ({ current with engine := engine } : Coordination Error)
            return none
          else
            let tracked :=
              current.tracked ++
                [{ streamSeq := delivery.address.streamSeq
                   consumerSeq := delivery.address.consumerSeq
                   stage := .active
                   deferred := none }]
            set ({ current with engine := engine, tracked := tracked } : Coordination Error)
            return some
              { message := message
                address := some delivery.address
                acknowledgement := some delivery }

/-- Record a failure unless the loop has already stopped.

The first failure is the one the caller reads: a later failure, from a handler
that was already running when the loop stopped, does not replace it. -/
private def recordFailure {Error : Type}
    (coordination : Std.Mutex (Coordination Error)) (failure : Failure Error) :
    IO Unit :=
  coordination.atomically do
    let current ← get
    if current.failure.isSome then
      return ()
    else
      set ({ current with failure := some failure, stopped := true }
        : Coordination Error)

/-- Record a handler failure unless the loop has already stopped.

The first failure is the one the caller reads: a later failure, from a handler
that was already running when the loop stopped, does not replace it.  The
handler still withdraws the subscription through `claimWithdrawal`, because the
reading loop must stop for any handler that raised. -/
private def recordHandlerFailure {Error : Type}
    (coordination : Std.Mutex (Coordination Error)) (message : String) :
    IO Unit :=
  coordination.atomically do
    let current ← get
    if current.failure.isSome then
      return ()
    else
      set ({ current with
              failure := some (.handler message), stopped := true }
        : Coordination Error)

/-- Claim the loop's withdrawal after a handler failure, reporting whether this
task must perform it.

A handler that raises ends the loop: the subscription is withdrawn so a read
blocked on the server returns, and the tasks already running are waited for
before the failure is returned.  The claim is one-shot, so two failing handlers
withdraw once; it is independent of which failure is the loop's result, because
the reader must stop even when an earlier transport failure is the one
returned. -/
private def claimWithdrawal {Error : Type}
    (coordination : Std.Mutex (Coordination Error)) : IO Bool :=
  coordination.atomically do
    let current ← get
    if current.withdrawn then
      return false
    else
      set ({ current with withdrawn := true } : Coordination Error)
      return true

/-- Withdraw the subscription after a handler failure.

The withdrawal is what stops a reading loop blocked on the server.  A
withdrawal the transport refuses does not replace the handler failure that is
already the loop's result: the handler's message stays primary and the
transport's own rendering of its error is kept after it, so a caller can still
see that the interest could not be withdrawn.

The detail is attached under the coordinator lock, so the result the loop
returns carries it; the failing task holds its outstanding count until this
finishes, and the run also waits for the tasks it started, so the result is
never read before the withdrawal attempt is complete.

When the loop's result is a transport failure instead — a handler that raised
whose NAK the transport refused — the handler's text is not the result, and a
typed transport error carries no string to append to.  The refused withdrawal
is then reported on the error output, leaving the settlement's error as the
result. -/
private def withdrawOnFailure {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (coordination : Std.Mutex (Coordination Error))
    (subscription : Subscription) : IO Unit := do
  match ← ops.unsubscribe client subscription with
  | .ok () => pure ()
  | .error cleanup =>
    coordination.atomically do
      let current ← get
      match current.failure with
      | some (.handler stored) =>
        set ({ current with
                failure := some (.handler
                  s!"{stored} (the subscription could not be withdrawn: \
                    {ops.errorMessage cleanup})") }
          : Coordination Error)
      | _ =>
        IO.eprintln
          s!"the push runtime could not withdraw the subscription: \
            {ops.errorMessage cleanup}"

/-- Withdraw the subscription after a settlement the transport refused,
reporting a refused withdrawal on the error output.

A refused settlement is the loop's result — the transport's own error — and the
withdrawal is the loop's cleanup, so a reading loop blocked on the server
returns.  The claim is one-shot and considers only a transport failure: a
handler failure has already claimed the withdrawal, and a settlement that was
accepted must not withdraw anything.

The settlement's typed error stays the result.  A refused withdrawal cannot be
appended to it without replacing it, so the transport's own rendering of the
withdrawal error is reported on the error output and never masks the
settlement. -/
private def withdrawAfterRefusedSettlement {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client)
    (coordination : Std.Mutex (Coordination Error))
    (subscription : Subscription) : IO Unit := do
  let claimed ← coordination.atomically do
    let current ← get
    match current.failure with
    | some (.transport _) =>
      if current.withdrawn then
        return false
      else
        set ({ current with withdrawn := true } : Coordination Error)
        return true
    | _ => return false
  if claimed then
    match ← ops.unsubscribe client subscription with
    | .ok () => pure ()
    | .error cleanup =>
      IO.eprintln
        s!"the push runtime could not withdraw the subscription after a \
          refused settlement: {ops.errorMessage cleanup}"

/-- Settle a decided accept.

Under `.explicit` the acknowledgement settles its own delivery and is published
at once.  Under `.all` it is cumulative, so it is published only when the
frontier finds no delivery at or below its consumer sequence without a terminal
decision; otherwise it is withheld.  Either way the decisions already waiting
on this one are reconsidered, because this delivery's terminal decision is what
may open the frontier for them.

The settlement publishes on the delivery's exact received reply subject. -/
private def settleAck {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Std.Mutex (Coordination Error))
    (addressed : Acknowledgement) : IO (Option Planned) :=
  coordination.atomically do
    let current ← get
    if current.stopped then
      return none
    let current :=
      ({ current with
          tracked := terminate current.tracked addressed.address.streamSeq }
        : Coordination Error)
    match config.delivery.ackPolicy with
    | .all =>
      let blocked := blockedAt current addressed.address.consumerSeq
      let current :=
        if blocked then
          ({ current with
              held := current.held ++
                [{ consumerSeq := addressed.address.consumerSeq
                   acknowledgement := addressed }] } : Coordination Error)
        else current
      if blocked then
        let drained ← drainHeld ops client config current
        set drained
        return none
      else
        let published ←
          publishAll ops client config current [(addressed, Delivery.Settlement.ack)]
        if published.stopped then
          set published
          return none
        else
          let drained ← drainHeld ops client config published
          set drained
          return none
    | _ =>
      let published ←
        publishAll ops client config current [(addressed, Delivery.Settlement.ack)]
      set (prune published)
      return none

/-- Settle a decided term.

A term ends its own delivery and leaves the other deliveries alone, so it is
published at once under either settlement policy.  Under `.all` it is a
terminal decision like an accept, so the acknowledgements waiting on it are
reconsidered. -/
private def settleTerm {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Std.Mutex (Coordination Error))
    (addressed : Acknowledgement) : IO (Option Planned) :=
  coordination.atomically do
    let current ← get
    if current.stopped then
      return none
    let current :=
      ({ current with
          tracked := terminate current.tracked addressed.address.streamSeq }
        : Coordination Error)
    let published ← publishAll ops client config current [(addressed, .term)]
    if published.stopped then
      set published
      return none
    else
      match config.delivery.ackPolicy with
      | .all =>
        let drained ← drainHeld ops client config published
        set drained
        return none
      | _ =>
        set (prune published)
        return none

/-- Settle a decided negative or working outcome.

The settlement is published at once — it settles only its own delivery and
leaves the sequence pending — and the sequence stays in the frontier as
nonterminal, so a later `.all` acknowledgement cannot settle it until a retry
decides terminally.

A redelivery held while the handler ran is this delivery's next attempt when
the handler rejected the delivery, and is ignored when the handler asked for
its wait to be restarted.  The retry is taken at the time it is dispatched,
which is the time its own handler is about to run. -/
private def settleNonterminal {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Std.Mutex (Coordination Error))
    (addressed : Acknowledgement) (settlement : Delivery.Settlement)
    (retryDeferred : Bool) : IO (Option Planned) :=
  coordination.atomically do
    let current ← get
    if current.stopped then
      return none
    match ← ops.settle client addressed.subject settlement with
    | .error error =>
      set ({ current with
              failure := some (.transport error), stopped := true }
        : Coordination Error)
      return none
    | .ok () =>
      let engine :=
        Delivery.step config.delivery current.engine
          (.settle addressed.address settlement)
      let current :=
        ({ current with
            engine := engine
            tracked :=
              stageOf current.tracked addressed.address.streamSeq .awaiting }
          : Coordination Error)
      match current.tracked.find? (fun entry =>
          entry.streamSeq == addressed.address.streamSeq) with
      | some entry =>
        match entry.deferred with
        | some (message, delivery) =>
          let now ← ops.nowMs
          let (engine, held) :=
            takeDelivery config.delivery current.engine delivery.address now
          let tracked := current.tracked.map fun other =>
            if other.streamSeq == entry.streamSeq then
              { other with
                  deferred := none
                  stage := if retryDeferred && held then .active else other.stage }
            else other
          set ({ current with engine := engine, tracked := tracked } : Coordination Error)
          if retryDeferred && held then
            return some
              { message := message
                address := some delivery.address
                acknowledgement := some delivery }
          else
            return none
        | none =>
          set current
          return none
      | none =>
        set current
        return none

/-- Settle a handler that raised on an addressed delivery.

The NAK is observed at the moment the exception was caught, so a long handler
does not make its delivery's retry look earlier than it was.  The handler
failure is the loop's result unless the transport refuses the NAK, in which
case the transport failure takes precedence.

The failure stops the loop: the delivery stays nonterminal, but no retry is
dispatched and no further settlement is published.  The caller withdraws the
subscription in every case, because the loop is ending after a handler raised;
only the failure's constructor follows the settlement precedence. -/
private def settleException {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (coordination : Std.Mutex (Coordination Error))
    (addressed : Acknowledgement) (message : String) : IO Unit := do
  let now ← ops.nowMs
  coordination.atomically do
    let current ← get
    if current.failure.isSome then
      return ()
    let settlement := settlementOf .nak now
    match ← ops.settle client addressed.subject settlement with
    | .error error =>
      set ({ current with
              failure := some (.transport error), stopped := true }
        : Coordination Error)
    | .ok () =>
      let engine :=
        Delivery.step config.delivery current.engine
          (.settle addressed.address settlement)
      set ({ current with
              engine := engine
              tracked :=
                stageOf current.tracked addressed.address.streamSeq .awaiting
              failure := some (.handler message)
              stopped := true }
        : Coordination Error)

/-- Hand one planned delivery to the handler in this task, then settle what it
decided.

The handler runs without the coordinator mutex held, so its work does not stop
the reading loop or another completion.  Deciding the outcome, applying it to
the engine, and publishing it all happen under the mutex, so completions are
serialized in the order they decide.

A retry the decision produced — a redelivery held while this handler ran — is
dispatched from here, before this task releases its outstanding count, so the
run's wait for its handler tasks cannot finish while the retry is still
unstarted.

An exception the handler raises is a handler failure; a settlement-requiring
outcome with no parsed address is `.missingAcknowledgementAddress`; neither
publishes a settlement.  A handler failure also withdraws the subscription, so
a reading loop blocked on the server returns; a missing address does not,
because the handler itself completed. -/
private partial def serve {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (handler : Nats.Msg → Option AckAddress → IO Outcome)
    (coordination : Std.Mutex (Coordination Error))
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar)
    (subscription : Subscription) (planned : Planned) : IO Unit := do
  try
    let outcome ← invokeHandler handler planned.message planned.address
    let retry ←
      match planned.acknowledgement with
      | none =>
        match config.delivery.ackPolicy with
        | .none =>
          match outcome with
          | .error message => do
            recordHandlerFailure coordination message
            if ← claimWithdrawal coordination then
              withdrawOnFailure ops client coordination subscription
            pure none
          | .ok _ => pure none
        | .explicit | .all =>
          match outcome with
          | .error message => do
            recordHandlerFailure coordination message
            if ← claimWithdrawal coordination then
              withdrawOnFailure ops client coordination subscription
            pure none
          | .ok _ => do
            recordFailure coordination .missingAcknowledgementAddress
            pure none
      | some addressed =>
        match outcome with
        | .error message => do
          settleException ops client config coordination addressed message
          if ← claimWithdrawal coordination then
            withdrawOnFailure ops client coordination subscription
          pure none
        | .ok decided =>
          match decided with
          | .ack => do
            let _ ← settleAck ops client config coordination addressed
            withdrawAfterRefusedSettlement ops client coordination subscription
            pure none
          | .term => do
            let _ ← settleTerm ops client config coordination addressed
            withdrawAfterRefusedSettlement ops client coordination subscription
            pure none
          | .nak => do
            let now ← ops.nowMs
            let retry ←
              settleNonterminal ops client config coordination addressed
                (Delivery.Settlement.nak now) true
            withdrawAfterRefusedSettlement ops client coordination subscription
            pure retry
          | .working => do
            let now ← ops.nowMs
            let retry ←
              settleNonterminal ops client config coordination addressed
                (Delivery.Settlement.working now) false
            withdrawAfterRefusedSettlement ops client coordination subscription
            pure retry
    match retry with
    | none => pure ()
    | some next => do
      outstanding.atomically (modify fun count => count + 1)
      let _ ← IO.asTask
        (serve ops client config handler coordination outstanding idle
          subscription next)
  finally
    outstanding.atomically (modify fun count => count - 1)
    idle.notifyAll

/-- Stop reading and report what the loop produced.

Every handler task the loop started is waited for, including any retry it
dispatched, so a settlement is never published after the result is returned.
The first failure, if any, is the result; a subscription that ended with none
returns `ok ()`. -/
private def finish {Error : Type}
    (coordination : Std.Mutex (Coordination Error))
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar) :
    IO (Except (Failure Error) Unit) := do
  outstanding.atomicallyOnce idle
    (fun count => return (← count.get) == 0)
    (fun _ => pure ())
  let failure ← coordination.atomically do
    return (← get).failure
  match failure with
  | some failure => return .error failure
  | none => return .ok ()

/-- Read the subscription to its end, dispatching each delivery the coordinator
accepts and waiting for the handlers it started.

A failure recorded by a completion stops the reading loop before the next read:
no later delivery is examined or dispatched.  A read already in progress when a
handler decides is the one thing the loop cannot interrupt, so it may return
one delivery that is then declined.

The handler task is started after the take, so a delivery reaches the handler
only once the engine has accepted it and the coordinator has recorded it in the
completion frontier.  The task releases its outstanding count after its
settlement has been published, so the run cannot return while a settlement it
decided is still in flight. -/
private partial def drive {Client Subscription Error : Type}
    (ops : Ops Client Subscription Error) (client : Client) (config : Config)
    (handler : Nats.Msg → Option AckAddress → IO Outcome)
    (coordination : Std.Mutex (Coordination Error))
    (outstanding : Std.Mutex Nat) (idle : Std.Condvar)
    (subscription : Subscription) : IO (Except (Failure Error) Unit) := do
  let stopped ← coordination.atomically do
    return (← get).stopped
  if stopped then
    finish coordination outstanding idle
  else
    match ← ops.next subscription with
    | none => finish coordination outstanding idle
    | some message => do
      let planned ←
        plan ops config coordination message (acknowledgementOf message)
      match planned with
      | none =>
        drive ops client config handler coordination outstanding idle
          subscription
      | some planned => do
        outstanding.atomically (modify fun count => count + 1)
        let _ ← IO.asTask
          (serve ops client config handler coordination outstanding idle
            subscription planned)
        drive ops client config handler coordination outstanding idle
          subscription

/-- Subscribe to the consumer's delivery subject and dispatch every delivery the
subscription receives to the caller's handler, until the subscription ends.

Under `.explicit` or `.all` each delivery is taken into the delivery engine's
model and its handler outcome is published as a settlement on the delivery's own
reply subject; under `.none` the loop dispatches without taking or settling.
Handlers run concurrently, one per accepted stream sequence, while the delivery
engine, the completion frontier, and the published settlements are serialized
under one coordinator mutex.

The configured `deliverGroup`, when present, is passed to the transport's
queue-aware subscription, so a consumer that names a group joins it; the
default operation ignores the group, and a consumer without one passes `none`,
so both keep the subject-only subscription.

The subscription is flushed before the first read, so the server has processed
the interest and a read cannot race it.  A flush the transport refuses withdraws
the subscription and is returned as a transport failure, with the withdrawal's
own error reported instead when the withdrawal also fails, because the caller
must not be told the interest is withdrawn when it may still be live; no read or
handler runs after a failed flush.

A subscription, flush, or settlement the transport refuses is returned as a
transport failure.  A handler that raises is returned as a handler failure, and
a settlement-requiring outcome for a delivery with no parsed acknowledgement
address is returned as `.missingAcknowledgementAddress`.  A handler failure
withdraws the subscription so a blocked read returns; that withdrawal is
secondary, so refusing it leaves the handler failure in place and only appends
the transport's rendering of the refusal to the handler's message.  A refused
settlement withdraws the subscription the same way; a refused withdrawal is
reported on the error output there, leaving the settlement's own typed error as
the result.  The first failure the loop observes is the one returned, after
every handler task it started has finished and its settlement attempt has
completed.  A subscription that ends cleanly returns `ok ()`; the client is not
closed here, because the caller owns it. -/
def run {Client Subscription Error : Type} (ops : Ops Client Subscription Error)
    (client : Client) (config : Config)
    (handler : Nats.Msg → Option AckAddress → IO Outcome) :
    IO (Except (Failure Error) Unit) := do
  match ← ops.subscribeWithQueue client config.subject config.deliverGroup with
  | .error error => return .error (.transport error)
  | .ok subscription =>
    match ← ops.flush client 5000 with
    | .error error =>
      match ← ops.unsubscribe client subscription with
      | .error cleanup => return .error (.transport cleanup)
      | .ok () => return .error (.transport error)
    | .ok () =>
      let coordination ← Std.Mutex.new (Coordination.initial (Error := Error))
      let outstanding ← Std.Mutex.new (0 : Nat)
      let idle ← Std.Condvar.new
      drive ops client config handler coordination outstanding idle subscription

end Push
end Runtime
end JetStream
end Nats
