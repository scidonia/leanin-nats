/-
  The queue example's translation from a consumer's own settings to the push
  runtime, and the LeanIn operations the runtime drives.

  A consumer that names `deliver_group` subscribes to its delivery subject
  with that group: `Client.subscribeWithQueue` emits the group in the `SUB`,
  which is what places the subscription in the group.  A consumer without one
  uses the ordinary subject-only subscription.  The push runtime's
  `subscribeWithQueue` default ignores the group; this module overrides it
  because the LeanIn client has a queue-group route.

  The group is passed through as the consumer names it.  This adapter's
  `ConsumerConfig` to queue-`SUB` route is not independently supported or
  verified by JQ1: the example's grouped claim is the direct `Push.run` route,
  driven by a caller that builds `Push.Config` from a consumer naming
  `deliver_group` and supplies its own `Push.Ops`.  Grouped non-explicit
  acknowledgement policies are refused before transport: `Push.run` returns
  `.handler "invalid Push config: a grouped push consumer requires explicit
  acknowledgement"` and the Service binding returns `.invalidConfiguration "a
  grouped service requires explicit acknowledgement"`; grouped explicit
  acknowledgement is unchanged.  The flow runtime, ordered delivery and flow
  control are outside JQ1; it inherits Push's grouped non-explicit refusal, and
  no grouped behavior is claimed for it beyond that refusal.
-/
import TransportBridge
import Nats.JetStream.Config.Consumer
import Nats.JetStream.Runtime.Push

namespace JetStreamQueue

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The server's default acknowledgement wait, in nanoseconds. -/
private def defaultAckWaitNs : Nat := 30_000_000_000

/-- A wire `ack_wait` in the runtime's millisecond unit.

The consumer carries nanoseconds and `Delivery.Config.ackWait` is in the unit
`Push.Ops.nowMs` reports, which the LeanIn operations read in milliseconds.  An
absent wire value leaves the server's default, 30 seconds, in place.  A
positive wait is rounded up to the next millisecond, so the runtime never
observes a shorter wait than the server names, and a positive wait never
becomes no wait at all. -/
def ackWaitMs (config : ConsumerConfig) : Nat :=
  let nanoseconds := config.ack_wait.getD defaultAckWaitNs
  (nanoseconds + 999_999) / 1_000_000

/-- A wire delivery bound as the runtime's normalized value.

The wire's `-1` is unlimited, and so is an omitted value, so both become
`none`; a positive value is kept.  A decoded configuration never carries a
zero override. -/
def boundOf (value : Option Int) : Option Nat :=
  match value with
  | some bound => if bound > 0 then some bound.toNat else none
  | none => none

/-- The delivery configuration a consumer's settings describe. -/
def deliveryConfig (config : ConsumerConfig) : Delivery.Config where
  ackPolicy := config.ack_policy
  ackWait := ackWaitMs config
  maxDeliver := boundOf config.max_deliver
  maxAckPending := boundOf config.max_ack_pending

/-- The push configuration a consumer's settings describe.

The consumer's delivery subject is the subject the runtime subscribes, and its
`deliver_group` is passed through as the subscription's group.  A consumer
without a delivery subject is pull-based and has nothing for the push runtime
to subscribe, so it is reported rather than served.  This mapping is not an
independently supported grouped route; the grouped claim is `Push.run` driven
directly with the caller's own `Push.Config` and `Push.Ops`. -/
def pushConfigOf (config : ConsumerConfig) : Except String Push.Config :=
  match config.deliver_subject with
  | none =>
    .error "the consumer has no deliver_subject, so it is a pull consumer and not a push consumer"
  | some subject =>
    .ok
      { delivery := deliveryConfig config
        subject := subject
        deliverGroup := config.deliver_group }

/-- The acknowledgement body a settlement command publishes.

A negative acknowledgement is immediate and a working acknowledgement keeps the
delivery pending, which is `-NAK` and `+WPI` respectively. -/
def acknowledgementBody : Delivery.Settlement → Nats.Wire.Bytes
  | .ack => Ack.AckKind.body .ack
  | .nak _ => Ack.AckKind.body .nak
  | .working _ => Ack.AckKind.body .inProgress
  | .term => Ack.AckKind.body .term

/-- Publish one settlement command on a delivery's exact acknowledgement
subject. -/
def settle (client : Client) (subject : String)
    (settlement : Delivery.Settlement) : IO (Except ClientError Unit) :=
  client.publish subject (acknowledgementBody settlement)

/-- The transport operations the push runtime drives.

A named group subscribes with `Client.subscribeWithQueue`, and no group keeps
`Client.subscribe`.  Every other operation is the LeanIn client's own.  This
override is not an independently supported grouped route; the grouped claim is
`Push.run` driven directly by a caller with its own `Push.Ops`. -/
def pushOps : Push.Ops Client Subscription ClientError where
  subscribe := fun client subject => client.subscribe subject
  subscribeWithQueue := fun client subject group =>
    match group with
    | none => client.subscribe subject
    | some queueGroup => client.subscribeWithQueue subject queueGroup
  unsubscribe := fun client subscription => client.unsubscribe subscription
  next := fun subscription => Subscription.next subscription
  settle := fun client subject settlement => settle client subject settlement
  nowMs := IO.monoMsNow
  flush := fun client timeoutMs => client.flush timeoutMs
  errorMessage := fun error => error.message

end JetStreamQueue
