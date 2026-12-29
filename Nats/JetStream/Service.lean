/-
  The transport-neutral service binding.

  A service binds one caller's handler to one JetStream consumer: the
  consumer's delivered spec, the mode that reads it, the handler's outcome
  mapped to that delivery's settlement, and an optional result published on a
  caller inbox before the settlement.

  `Spec` is the consumer the service reads: the delivery engine's effective
  configuration and the push route the consumer names.  A push-mode service
  requires the consumer's deliver subject, subscribes as the consumer's queue
  group when it names one, and holds the configured in-flight window; a
  pull-mode service drives the pull loop with its window and absolute deadline.
  The binding composes `Nats.JetStream.Runtime.Push` and
  `Nats.JetStream.Runtime.Pull` and adds no delivery engine: it forwards the
  delivery configuration and the mode's own settings unchanged, maps each
  handler outcome one-to-one to that runtime's outcome, and publishes the
  optional result before the settlement.

  Grouped explicit acknowledgement.  A push binding whose spec names
  `deliverGroup` subscribes with that group through the transport's
  queue-aware subscription: `Push.Ops.subscribeWithQueue` receives the
  consumer's deliver subject and the group the spec names, so the transport
  claims the subject as one member of that group.  The binding forwards the
  group and the delivery configuration unchanged and adds no group-specific
  settlement path.  Under `ack_policy := .explicit` a delivery that carries a
  parsed acknowledgement address is settled once on that address, after its
  handler returns and after any result it answers; an `.ack` outcome publishes
  one terminal `+ACK` for the delivered work, and the binding publishes no
  second settlement for it.  A handler's `.working` outcome is forwarded on
  that same address as the runtime's working acknowledgement (`+WPI`): it is
  not a terminal settlement, so the delivery stays pending, the server restarts
  its acknowledgement wait, and the redelivery reaches the handler again.  The
  settlements of the remaining outcomes are the promise boundary recorded below.
  A consumer that names no group keeps the subject-only subscription, and a
  transport without a queue-aware route keeps its subject-only behavior, as
  `Push.Ops` documents.

  Promise boundary.  The binding promises a settlement under an
  explicit-acknowledgement consumer (`ack_policy := .explicit`) and, for an
  ungrouped push binding with `maxAckPending := none`, under a cumulative
  `.all` consumer: `.ack` publishes `+ACK`, a handler that raises is settled
  `-NAK` by the runtime's existing rule, a refused result publication settles
  `-NAK`, `.working` publishes `+WPI` on the delivery's exact raw
  acknowledgement reply after the handler returns and after any answered result
  publication succeeded, and `.term` publishes `+TERM`.  `.working` is a
  nonterminal settlement: the delivery stays pending, the server restarts its
  acknowledgement wait, and the redelivery reaches the handler again.  Under
  `.explicit` other deliveries are unaffected.  Under `.all` the runtime
  settles cumulatively through its local completion frontier: an
  acknowledgement is withheld until every accepted delivery at or below its
  consumer sequence has a terminal handler decision, `.working` and `.nak`
  leave a delivery nonterminal in that frontier and withhold later
  acknowledgements until a redelivery decides terminally, and `.term` is
  terminal and drains withheld acknowledgements.  Under a finite
  `maxInFlight`, the working acknowledgement publishes in consumer-delivery
  order with every other settlement; an unbounded push run publishes it in
  handler-completion order, and a pull binding publishes it on its completion
  path.  An ungrouped `.none` binding with `maxAckPending := none` is
  dispatch-only: the runtime hands each delivery to the handler without taking
  it into the engine, publishing a settlement, or keeping acknowledgement
  bookkeeping, and a delivery without a parsed address is not a failure.  A
  handler that asks for `.working` under a `.none` push binding is refused:
  the binding records the unsupported outcome before publishing any result or
  handing any settlement to the runtime, stops the push run, and `run` returns
  `.error (.unsupportedOutcome .working)`; the handler has run once and no
  result or working acknowledgement is published for that delivery.  The other
  handler outcomes remain dispatch-only accepted under `.none`.  A raw
  `Msg.reply` publication or `AckKind.inProgress` remains the documented escape
  hatch for a caller that needs a working acknowledgement where the binding
  refuses it; it is not library-managed there.  A `.flowControl` push
  binding is refused before any transport call as an `invalidConfiguration`
  failure with the message `flow_control acknowledgement is not supported by
  the service binding`, because the protocol creates no acknowledgement
  subscription for that policy and settlement cannot be promised.  A `.none`
  push binding that declares a finite `maxAckPending` is refused before any
  transport call as an `invalidConfiguration` failure with the message
  `an ack_policy none push service cannot declare maxAckPending`, because the
  server rejects a push consumer whose `ack_policy` is `none` and whose
  `max_ack_pending` is positive.  A `.all` push binding that declares a finite
  `maxAckPending` is refused the same way with the message `a cumulative
  acknowledgement policy requires maxAckPending none`, because a local pending
  bound can refuse a delivery that a later cumulative acknowledgement would
  settle server-side.  A deliver group is supported by the binding only under
  `.explicit`: a grouped binding whose acknowledgement policy is `.all`,
  `.none` or `.flowControl` is refused before any transport call as an
  `invalidConfiguration` failure with the message `a grouped service requires
  explicit acknowledgement`, so the binding makes no settlement or
  group-delivery promise for those combinations.

  Result before settlement.  A `Reply.answer`'s publication is awaited inside
  the handler wrapper, so a delivery's settlement — a `.working` acknowledgement
  included — is never published before its own result.  The promise is per
  delivery: across deliveries an unbounded push
  run may publish answers and settlements in handler-completion order, while a
  finite push window publishes every settlement in consumer-delivery order —
  the explicit acknowledgement, the failure negative acknowledgement, `.term`,
  `working`, cumulative `.all` acknowledgements once the completion frontier
  allows them, and deferred retries — and answers still follow handler order.

  A refused result publication settles `.nak` whatever outcome the handler
  supplied.  `Binding.onRefused` is called with the inbox and the transport's
  error before that `.nak` is returned to the runtime, so the refusal is
  reported before the delivery is rejected; it is not a `Failure` and never
  ends a push run.  A `Binding.publish` closure that raises is a raised handler,
  not a reported refusal, and the runtime's documented handler-failure rule
  settles it as one: under explicit acknowledgement that delivery is settled
  `-NAK` in either mode — an unbounded push run included — and the handler
  failure is then reported.  A raising publisher is therefore documented rather
  than defended against; the example's publication returns `Except` instead.

  The push mode requires `Spec.deliverSubject`; the pull mode does not read
  `deliverSubject` or `deliverGroup`, and a pull consumer's queue group, when it
  has one, belongs to the fetch route the transport owns.  A pull binding whose
  spec names a delivery subject is not refused; the field is unread.  Each mode
  refuses its own invalid setting before any transport call: a push binding
  without a deliver subject, a push window of zero, a grouped push binding whose
  acknowledgement policy is not `.explicit`, a `.flowControl` push binding, a
  `.none` or `.all` push binding with a finite `maxAckPending`, a pull window of
  zero, or a pull binding whose acknowledgement policy is not `.explicit` is an
  `invalidConfiguration` failure.  A grouped push binding is refused before the
  policy-specific checks, so a grouped non-explicit binding reports the grouped
  message.

  The pull mode refuses a non-explicit binding (`.all`, `.none` or
  `.flowControl`) before any pull operation as `invalidConfiguration` with the
  message `pull mode requires explicit acknowledgement`, because the pull
  runtime requires a parsed acknowledgement reply for every delivery and always
  publishes a settlement, while an `AckNone` consumer has no acknowledgement
  subscription or reply, so `.none` is not dispatch-only under pull, and a
  cumulative or flow-control consumer has no completion frontier there.

  This module is not imported by `Nats.lean` and is outside the core's import
  graph: a caller imports `Nats.JetStream.Service` explicitly and supplies its
  own client, consumer and transport.

  <https://docs.nats.io/nats-concepts/jetstream/consumers#pushconsumers>
  <https://docs.nats.io/nats-concepts/jetstream/consumers#pullconsumers>
-/
import Nats.JetStream.Delivery
import Nats.JetStream.Runtime.Pull
import Nats.JetStream.Runtime.Push
import Nats.Msg
import Nats.Wire

namespace Nats
namespace JetStream
namespace Service

open Nats.JetStream.Ack
open Nats.JetStream.Runtime

/-- The consumer a service reads: the delivery engine's configuration and the
push route the consumer names. -/
structure Spec where
  /-- The consumer's effective delivery configuration, in the same monotonic
  millisecond unit as the runtime's clock. -/
  delivery : Delivery.Config
  /-- The subject the consumer's server delivers to; required by the push mode
  and unread by the pull mode. -/
  deliverSubject : Option String := none
  /-- The queue group the consumer names, when it names one; the push mode
  joins it through the transport's queue-aware subscription, and the pull mode
  does not read it. -/
  deliverGroup : Option String := none
  deriving Repr, DecidableEq, BEq

/-- How the service reads its consumer, with the settings of that mode.  The
mode's transport surface is carried here, so a push caller supplies only the
push operations and a pull caller only the pull operations. -/
inductive Mode (Client Subscription Error : Type) where
  /-- Read the consumer's delivery subject with the push runtime, joining the
  consumer's queue group and holding at most the given number of handlers when
  `maxInFlight` is `some n`. -/
  | push (ops : Push.Ops Client Subscription Error) (maxInFlight : Option Nat)
  /-- Fetch the consumer in batches with the pull runtime, holding at most
  `window` deliveries and stopping at the absolute monotonic `deadlineMs`. -/
  | pull (ops : Pull.Ops Client Error) (window : Nat) (deadlineMs : Nat)

/-- What a completed handler decides about its delivery. -/
inductive Outcome where
  /-- Accept the delivery. -/
  | ack
  /-- Reject the delivery and request its redelivery now. -/
  | nak
  /-- Keep the delivery pending and restart its acknowledgement wait.  Settled
  as `+WPI` under explicit acknowledgement and push `.all`, and refused as
  `unsupportedOutcome` under push `.none`. -/
  | working
  /-- Stop delivering the message; it is neither acknowledged nor redelivered. -/
  | term
  deriving Repr, DecidableEq, BEq

/-- What a handler asks the service to do besides settling. -/
inductive Reply where
  /-- Settle the delivery with this outcome and publish no result. -/
  | settle (outcome : Outcome)
  /-- Publish `body` on `inbox`, then settle the delivery with this outcome.
  A refused publication settles `.nak` instead. -/
  | answer (inbox : String) (body : Nats.Wire.Bytes) (outcome : Outcome)
  deriving Repr, BEq

/-- A handler bound to a consumer: the delivery, its acknowledgement address
when the message's reply names one, and what to do with it. -/
abbrev Handler := Nats.Msg → Option AckAddress → IO Reply

/-- One bound service value: the consumer, the mode, the handler the caller
binds, and how an optional result is published. -/
structure Binding (Client Subscription Error : Type) where
  /-- The consumer the service reads. -/
  spec : Spec
  /-- How the service reads it. -/
  mode : Mode Client Subscription Error
  /-- The handler every delivery reaches. -/
  handler : Handler
  /-- Publish the handler's optional result on the payload's inbox.  A policy
  built on the binding publishes its dead letter through this same surface by
  naming the dead-letter subject. -/
  publish : Client → String → Nats.Wire.Bytes → IO (Except Error Unit)
  /-- Report a refused result publication before its delivery is negatively
  acknowledged. -/
  onRefused : String → Error → IO Unit := fun _ _ => pure ()

/-- Why a service stopped cleanly. -/
inductive End where
  /-- The transport ended without a cause. -/
  | closed
  /-- The pull mode's deadline was reached. -/
  | deadline
  /-- The transport ended with the cause it reported. -/
  | closedWith (cause : String)
  deriving Repr, DecidableEq, BEq

/-- A service failure. -/
inductive Failure (Error : Type) where
  /-- The binding's own configuration is invalid and no transport call was
  made. -/
  | invalidConfiguration (message : String)
  /-- A handler asked for an outcome the binding's acknowledgement policy cannot
  settle.  Currently a `.working` outcome under a push `.none` binding, where
  the server auto-acknowledges on delivery and has no acknowledgement
  subscription or pending wait to extend; the run stops before publishing any
  result or settlement. -/
  | unsupportedOutcome (outcome : Outcome)
  /-- The push runtime failed. -/
  | push (failure : Push.Failure Error)
  /-- The pull runtime failed. -/
  | pull (failure : Pull.Failure Error)
  deriving Repr, BEq

/-- Map the binding's outcome one-to-one to the push runtime's. -/
private def toPush : Outcome → Push.Outcome
  | .ack => .ack
  | .nak => .nak
  | .working => .working
  | .term => .term

/-- Map the binding's outcome one-to-one to the pull runtime's. -/
private def toPull : Outcome → Pull.Outcome
  | .ack => .ack
  | .nak => .nak
  | .working => .working
  | .term => .term

/-- The outcome a reply asks the runtime to settle with. -/
private def replyOutcome : Reply → Outcome
  | .settle outcome => outcome
  | .answer _ _ outcome => outcome

/-- The exception the push handler wrapper raises to stop a run whose handler
asked for an outcome the binding cannot settle.  The wrapper records the
outcome before raising, and the binding's push branch reports that outcome
instead of the runtime's handler-failure rendering. -/
private def unsupportedOutcomeSignal : IO.Error :=
  IO.userError "service: the handler chose an outcome this binding cannot settle"

/-- Publish a reply's optional result and return the outcome the runtime
settles with.

A `.settle` reply returns its outcome with no publication.  An `.answer` reply
awaits its publication on the payload's inbox: a successful publication returns
the handler's outcome, and a refused one reports through `onRefused` and returns
`.nak`, so the runtime rejects the delivery. -/
private def answer {Client Subscription Error : Type}
    (binding : Binding Client Subscription Error) (client : Client) :
    Reply → IO Outcome
  | .settle outcome => pure outcome
  | .answer inbox body outcome => do
    let published ← binding.publish client inbox body
    match published with
    | .ok () => pure outcome
    | .error error =>
      binding.onRefused inbox error
      pure .nak

/-- Run the binding's consumer on one client until the transport ends or the
pull deadline is reached, and report the typed end.

The handler is part of the value, so a caller constructs one `Binding` and runs
it with the client alone.  The mode decides which runtime runs: the push mode
refuses a spec without a deliver subject, a zero in-flight window, a grouped
binding whose acknowledgement policy is not `.explicit`, a `.flowControl`
binding, and a `.none` or `.all` binding that declares a finite `maxAckPending`
before it calls any push operation, and the pull mode refuses a zero window and
any non-explicit acknowledgement policy before it calls any pull operation.  A
clean push end is `.closed`; the pull mode's
deadline is `.deadline`, its clean transport end is `.closed`, and a transport
end with a cause becomes `.closedWith` that cause.  Every runtime failure is
reported as the matching `Failure`.

A `Reply.answer`'s result is published before that delivery's settlement is
handed to the runtime, so the runtime cannot publish the settlement first.  A
handler that asks for `.working` under a push `.none` binding is refused before
any result publication or settlement handoff: the push run stops, the handler
has run once, and the result is `.error (.unsupportedOutcome .working)`; other
handler outcomes under `.none` remain dispatch-only accepted. -/
def run {Client Subscription Error : Type} (binding : Binding Client Subscription Error)
    (client : Client) : IO (Except (Failure Error) End) := do
  match binding.mode with
  | .push ops maxInFlight =>
    match binding.spec.deliverSubject with
    | none =>
      return .error (.invalidConfiguration
        "a push service needs the consumer's deliver subject")
    | some subject =>
      if maxInFlight = some 0 then
        return .error (.invalidConfiguration "maxInFlight must be positive")
      else if binding.spec.deliverGroup.isSome &&
          binding.spec.delivery.ackPolicy != .explicit then
        return .error (.invalidConfiguration
          "a grouped service requires explicit acknowledgement")
      else if binding.spec.delivery.ackPolicy == .flowControl then
        return .error (.invalidConfiguration
          "flow_control acknowledgement is not supported by the service binding")
      else if binding.spec.delivery.ackPolicy == .none &&
          binding.spec.delivery.maxAckPending.isSome then
        return .error (.invalidConfiguration
          "an ack_policy none push service cannot declare maxAckPending")
      else if binding.spec.delivery.ackPolicy == .all &&
          binding.spec.delivery.maxAckPending.isSome then
        return .error (.invalidConfiguration
          "a cumulative acknowledgement policy requires maxAckPending none")
      else
        let config : Push.Config :=
          { delivery := binding.spec.delivery
            subject := subject
            deliverGroup := binding.spec.deliverGroup
            maxInFlight := maxInFlight }
        let refused ← IO.mkRef (none : Option Outcome)
        let handler : Nats.Msg → Option AckAddress → IO Push.Outcome :=
          fun message address => do
            let reply ← binding.handler message address
            if binding.spec.delivery.ackPolicy == .none &&
                replyOutcome reply == .working then
              refused.set (some .working)
              throw unsupportedOutcomeSignal
            pure (toPush (← answer binding client reply))
        let result ← Push.run ops client config handler
        match ← refused.get with
        | some outcome => return .error (.unsupportedOutcome outcome)
        | none =>
          match result with
          | .ok () => return .ok .closed
          | .error failure => return .error (.push failure)
  | .pull ops window deadlineMs =>
    if window = 0 then
      return .error (.invalidConfiguration
        "the pull window must be at least one")
    else if binding.spec.delivery.ackPolicy != .explicit then
      return .error (.invalidConfiguration
        "pull mode requires explicit acknowledgement")
    else
      let config : Pull.Config :=
        { delivery := binding.spec.delivery
          window := window
          deadlineMs := deadlineMs }
      let handler : AckAddress → Nats.Msg → IO Pull.Outcome :=
        fun address message => do
          let reply ← binding.handler message (some address)
          pure (toPull (← answer binding client reply))
      match ← Pull.run ops client config handler with
      | .ok .deadline => return .ok .deadline
      | .ok (.closed none) => return .ok .closed
      | .ok (.closed (some cause)) => return .ok (.closedWith cause)
      | .error failure => return .error (.pull failure)

end Service
end JetStream
end Nats
