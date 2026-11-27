/-
  Bounded delivery queues for a client subscription.

  An arriving message is either enqueued at the tail, dropped at the bound, or
  held as the single `block` pending message.  A dequeue returns the head and
  may make room, and a pending message enters the queue as soon as both the
  item capacity and the byte cap admit it.  Every transition accounts for
  exactly one message, so `received = delivered + dropped + queued + blocked` is
  preserved by construction rather than by a later repair.

  The queue never reports a byte count as a `String` length: the byte cap is
  `Msg.encodedSize`, which is the encoded header block plus the payload.

  `slowConsumer` is edge-triggered.  The subscription's `slowConsumerArmed`
  latch starts set, is cleared by the first drop of a full episode, and is set
  again only when the queue has room, so a run of drops in one episode reports
  once.  No policy drops silently: a drop increments `dropped` whether the
  incoming message or the oldest queued one left.

  `run` records the accepted arrivals and the deliveries in order, which is
  what the FIFO statement in `Nats.Client.Invariants.Queue` talks about.  The
  module is pure: no clock, no IO, no transport.
-/
import Nats.Subscription

namespace Nats
namespace Client
namespace Queue

open Nats

/-! ## Signals -/

/-- What a queue transition tells the caller beyond the next subscription.

`slowConsumer` is the rising-edge report for a drop at the bound; `suspended`
is the `block` policy's signal that the arriving message is waiting outside the
queue.  Neither is an error: the connection stays live and no message is lost
without being counted in `dropped`. -/
inductive QueueEvent where
  /-- A drop at the bound, reported once per full episode. -/
  | slowConsumer (sid : String)
  /-- A message held outside a full queue under the `block` policy. -/
  | suspended (sid : String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Whether an event is the slow-consumer edge report. -/
def QueueEvent.isSlowConsumer : QueueEvent → Bool
  | .slowConsumer _ => true
  | .suspended _ => false

/-- How many slow-consumer reports an event list carries. -/
def slowConsumerCount (events : List QueueEvent) : Nat :=
  events.countP QueueEvent.isSlowConsumer

end Queue
end Client

/-! ## Capacity predicates -/

/-- Whether the queue holds fewer items than the configured capacity. -/
def Options.hasItemRoom (options : Options) (subscription : Subscription) : Bool :=
  decide (subscription.queue.length < options.queueCapacity)

/-- Whether `used` bytes plus `msg` fit the optional byte cap. -/
def Options.fits (options : Options) (used : Nat) (msg : Msg) : Bool :=
  match options.queueByteCap with
  | none => true
  | some cap => decide (used + msg.encodedSize ≤ cap)

/-- Whether the queued messages plus `msg` fit the optional byte cap. -/
def Options.hasByteRoom (options : Options) (subscription : Subscription)
    (msg : Msg) : Bool :=
  options.fits subscription.queueBytes msg

/-- Whether `msg` fits both limits of the subscription's queue. -/
def Options.hasRoom (options : Options) (subscription : Subscription)
    (msg : Msg) : Bool :=
  options.hasItemRoom subscription && options.hasByteRoom subscription msg

/-- Whether `msg` fits both limits of a queue holding `queue`. -/
def Options.hasRoomIn (options : Options) (queue : List Msg) (msg : Msg) : Bool :=
  decide (queue.length < options.queueCapacity) && options.fits (messageBytes queue) msg

/-- Whether the queue has room for another positive-size message: an item slot
and, when a byte cap is set, strictly fewer bytes than the cap. -/
def Options.hasSpace (options : Options) (subscription : Subscription) : Bool :=
  options.hasItemRoom subscription &&
    (match options.queueByteCap with
     | none => true
     | some cap => decide (subscription.queueBytes < cap))

/-- The proposition that a queue stays within the optional byte cap. -/
def Options.withinByteCap (options : Options) (subscription : Subscription) : Prop :=
  match options.queueByteCap with
  | none => True
  | some cap => subscription.queueBytes ≤ cap

namespace Client
namespace Queue

/-! ## Transitions -/

/-- What one transition produced: the next subscription, the signals it
reported, and the message it delivered or accepted, when there was one. -/
structure StepResult where
  /-- The subscription to hand to the next transition. -/
  subscription : Subscription
  /-- The signals this transition reported, in order. -/
  events : List QueueEvent := []
  /-- The message a dequeue returned. -/
  delivered : Option Msg := none
  /-- The arriving message this transition accepted into the queue or into the
  single `block` slot. -/
  accepted : Option Msg := none
  deriving Repr, BEq, Inhabited

/-- Accept an arriving message, or account for refusing it.

A closed subscription or one configured with a zero capacity refuses the
message without accounting.  A subscription already holding a `block` pending
message counts a later frame for that sid as a drop: the older message keeps the
block slot until room returns, and the arriving frame is accounted for rather
than overtaken.  Otherwise the message enters the queue
when both limits admit it; when they do not, the configured policy decides.

The slow-consumer latch follows the action: a no-room drop or replacement
clears it, so only the first drop of an episode reports; an accepted arrival
sets it when the queue still has space and otherwise preserves the current
latch, so a queue filled from empty stays armed. -/
def receive (options : Options) (subscription : Subscription) (msg : Msg) :
    StepResult :=
  if subscription.closed then
    { subscription }
  else if !options.valid then
    { subscription }
  else if subscription.blocked.isSome then
    let next :=
      { subscription with
        received := subscription.received + 1
        dropped := subscription.dropped + 1
        slowConsumerArmed := options.hasSpace subscription }
    { subscription := next
      events :=
        if subscription.slowConsumerArmed && !options.hasSpace subscription then
          [.slowConsumer subscription.sid]
        else [] }
  else if options.hasRoom subscription msg then
    let next :=
      { subscription with
        queue := subscription.queue ++ [msg]
        received := subscription.received + 1 }
    { subscription :=
        { next with slowConsumerArmed :=
            options.hasSpace next || subscription.slowConsumerArmed }
      accepted := some msg }
  else
    match options.queuePolicy with
    | .dropNewest =>
      let next :=
        { subscription with
          received := subscription.received + 1
          dropped := subscription.dropped + 1
          slowConsumerArmed := options.hasSpace subscription }
      { subscription := next
        events :=
          if subscription.slowConsumerArmed && !options.hasSpace subscription then [.slowConsumer subscription.sid] else [] }
    | .dropOldest =>
      match subscription.queue with
      | [] =>
        let next :=
          { subscription with
            received := subscription.received + 1
            dropped := subscription.dropped + 1
            slowConsumerArmed := options.hasSpace subscription }
        { subscription := next
          events :=
            if subscription.slowConsumerArmed && !options.hasSpace subscription then
              [.slowConsumer subscription.sid]
            else [] }
      | _head :: tail =>
        -- The oldest message leaves only when the arriving one then fits; a
        -- message too large for an empty queue is dropped by itself.
        if options.hasRoomIn tail msg then
          let queue := tail ++ [msg]
          let next :=
            { subscription with
              queue
              received := subscription.received + 1
              dropped := subscription.dropped + 1
              slowConsumerArmed := options.hasSpace { subscription with queue } }
          { subscription := next
            events :=
              if subscription.slowConsumerArmed && !options.hasSpace subscription then
                [.slowConsumer subscription.sid]
              else []
            accepted := some msg }
        else
          let next :=
            { subscription with
              received := subscription.received + 1
              dropped := subscription.dropped + 1
              slowConsumerArmed := options.hasSpace subscription }
          { subscription := next
            events :=
              if subscription.slowConsumerArmed && !options.hasSpace subscription then
                [.slowConsumer subscription.sid]
              else [] }
    | .block =>
      { subscription :=
          { subscription with
            blocked := some msg
            received := subscription.received + 1 }
        events := [.suspended subscription.sid]
        accepted := some msg }

/-- Return the queue's head, or nothing when the subscription is closed or its
queue is empty.

A dequeue may make room: the `block` pending message enters only when both
limits now admit it.  A dequeue that restores space sets the slow-consumer
latch; one that does not preserves the current latch. -/
def deliver (options : Options) (subscription : Subscription) : StepResult :=
  if subscription.closed then
    { subscription }
  else
    match subscription.queue with
    | [] => { subscription }
    | head :: tail =>
      let base :=
        { subscription with
          queue := tail
          delivered := subscription.delivered + 1 }
      match subscription.blocked with
      | some pending =>
        if options.hasRoomIn tail pending then
          let final := { base with queue := tail ++ [pending], blocked := none }
          { subscription :=
              { final with slowConsumerArmed :=
                  options.hasSpace final || subscription.slowConsumerArmed }
            delivered := some head }
        else
          { subscription :=
              { base with slowConsumerArmed :=
                  options.hasSpace base || subscription.slowConsumerArmed }
            delivered := some head }
      | none =>
        { subscription :=
            { base with slowConsumerArmed :=
                options.hasSpace base || subscription.slowConsumerArmed }
          delivered := some head }

/-- One step against a subscription: an arrival or a dequeue. -/
inductive Step where
  /-- The server delivered a message against the subscription. -/
  | receive (msg : Msg)
  /-- The caller took the oldest queued message, when there was one. -/
  | deliver
  deriving Repr, BEq, Inhabited

/-- Apply one step. -/
def step (options : Options) (subscription : Subscription) : Step → StepResult
  | .receive msg => receive options subscription msg
  | .deliver => deliver options subscription

/-- What a whole trace produced. -/
structure RunResult where
  /-- The subscription after the last step. -/
  subscription : Subscription
  /-- Every message the subscription accepted, in FIFO order: the messages it
  already held before the trace, then the arrivals the trace accepted. -/
  accepted : List Msg := []
  /-- The messages the trace delivered, in order. -/
  delivered : List Msg := []
  /-- The signals the trace reported, in order. -/
  events : List QueueEvent := []

/-- Apply the remaining trace with the histories accumulated in reverse, in
order, and put them in order once at the end: one step appends at most two
messages, so a step costs its own length rather than the whole history's. -/
def runAuxRev (options : Options) (subscription : Subscription)
    (acceptedRev deliveredRev : List Msg) (eventsRev : List QueueEvent) :
    List Step → RunResult
  | [] =>
    { subscription
      accepted := acceptedRev.reverse
      delivered := deliveredRev.reverse
      events := eventsRev.reverse }
  | next :: rest =>
    let first := step options subscription next
    runAuxRev options first.subscription
      (first.accepted.toList.reverse ++ acceptedRev)
      (first.delivered.toList.reverse ++ deliveredRev)
      (first.events.reverse ++ eventsRev)
      rest

/-- Apply a trace, carrying the accepted, delivered and reported history. -/
def runAux (options : Options) (subscription : Subscription)
    (accepted delivered : List Msg) (events : List QueueEvent) :
    List Step → RunResult
  | [] => { subscription, accepted, delivered, events }
  | steps =>
    runAuxRev options subscription accepted.reverse delivered.reverse
      events.reverse steps

/-- One step of a trace, with the histories appended in order.  The walk itself
accumulates in reverse; this equation is what a proof that reads the histories
step by step uses. -/
theorem runAux_cons (options : Options) (subscription : Subscription)
    (accepted delivered : List Msg) (events : List QueueEvent)
    (next : Step) (rest : List Step) :
    runAux options subscription accepted delivered events (next :: rest) =
      runAux options (step options subscription next).subscription
        (accepted ++ (step options subscription next).accepted.toList)
        (delivered ++ (step options subscription next).delivered.toList)
        (events ++ (step options subscription next).events) rest := by
  cases rest with
  | nil =>
    simp only [runAux, runAuxRev, List.reverse_append, List.reverse_reverse]
  | cons r rs =>
    simp only [runAux, runAuxRev, List.reverse_append]

/-- Apply a trace from a subscription, starting the accepted history with the
messages the subscription already holds. -/
def run (options : Options) (subscription : Subscription) (steps : List Step) :
    RunResult :=
  runAux options subscription (subscription.queue ++ subscription.blocked.toList) [] [] steps

/-- The trace that only receives `msgs`, in order. -/
def receiveAll (options : Options) (subscription : Subscription)
    (msgs : List Msg) : RunResult :=
  run options subscription (msgs.map Step.receive)

/-- A receive accounts for exactly one message: queued, blocked, or dropped. -/
private theorem receive_accounting (options : Options) (subscription : Subscription) (msg : Msg)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    (receive options subscription msg).subscription.received
      = (receive options subscription msg).subscription.delivered
        + (receive options subscription msg).subscription.dropped
        + (receive options subscription msg).subscription.queue.length
        + (receive options subscription msg).subscription.blockedCount := by
  unfold receive
  repeat' split
  all_goals simp_all [Subscription.blockedCount]
  all_goals omega

/-- A dequeue moves one message from the queue to the delivered count, admitting
the blocked message when both limits then admit it. -/
private theorem deliver_accounting (options : Options) (subscription : Subscription)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    (deliver options subscription).subscription.received
      = (deliver options subscription).subscription.delivered
        + (deliver options subscription).subscription.dropped
        + (deliver options subscription).subscription.queue.length
        + (deliver options subscription).subscription.blockedCount := by
  unfold deliver
  repeat' split
  all_goals simp_all [Subscription.blockedCount]
  all_goals omega

/-- One step preserves the conservation equation. -/
private theorem step_accounting (options : Options) (subscription : Subscription) (st : Step)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    (step options subscription st).subscription.received
      = (step options subscription st).subscription.delivered
        + (step options subscription st).subscription.dropped
        + (step options subscription st).subscription.queue.length
        + (step options subscription st).subscription.blockedCount := by
  cases st with
  | receive msg => exact receive_accounting options subscription msg h
  | deliver => exact deliver_accounting options subscription h

/-- A trace preserves the conservation equation. -/
private theorem runAuxRev_accounting (options : Options) (steps : List Step)
    (subscription : Subscription) (acceptedRev deliveredRev : List Msg)
    (eventsRev : List QueueEvent)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    (runAuxRev options subscription acceptedRev deliveredRev eventsRev steps).subscription.received
      = (runAuxRev options subscription acceptedRev deliveredRev eventsRev steps).subscription.delivered
        + (runAuxRev options subscription acceptedRev deliveredRev eventsRev steps).subscription.dropped
        + (runAuxRev options subscription acceptedRev deliveredRev eventsRev steps).subscription.queue.length
        + (runAuxRev options subscription acceptedRev deliveredRev eventsRev steps).subscription.blockedCount := by
  induction steps generalizing subscription acceptedRev deliveredRev eventsRev with
  | nil => exact h
  | cons st rest ih =>
    simp only [runAuxRev]
    exact ih (step options subscription st).subscription
      ((step options subscription st).accepted.toList.reverse ++ acceptedRev)
      ((step options subscription st).delivered.toList.reverse ++ deliveredRev)
      ((step options subscription st).events.reverse ++ eventsRev)
      (step_accounting options subscription st h)

private theorem runAux_accounting (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    (runAux options subscription accepted delivered events steps).subscription.received
      = (runAux options subscription accepted delivered events steps).subscription.delivered
        + (runAux options subscription accepted delivered events steps).subscription.dropped
        + (runAux options subscription accepted delivered events steps).subscription.queue.length
        + (runAux options subscription accepted delivered events steps).subscription.blockedCount := by
  cases steps with
  | nil => exact h
  | cons st rest =>
    simp only [runAux]
    exact runAuxRev_accounting options (st :: rest) subscription accepted.reverse
      delivered.reverse events.reverse h

/-- Every message the subscription accounted for is exactly one of delivered,
dropped, queued, or blocked. -/
theorem queue_accounting_conserved (options : Options) (subscription : Subscription)
    (steps : List Step)
    (h : subscription.received
          = subscription.delivered + subscription.dropped
            + subscription.queue.length + subscription.blockedCount) :
    let result := run options subscription steps
    result.subscription.received
      = result.subscription.delivered + result.subscription.dropped
        + result.subscription.queue.length + result.subscription.blockedCount := by
  unfold run
  exact runAux_accounting options steps subscription
    (subscription.queue ++ subscription.blocked.toList) [] [] h

end Queue
end Client
end Nats
