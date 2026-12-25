/-
  The consumer's acknowledgement bookkeeping: which delivered messages are
  awaiting acknowledgement, and how each acknowledgement policy settles them.

  A delivery is identified by its stream sequence.  Under the `explicit`, `all`
  and `flow_control` policies the model keeps one record per pending stream
  sequence: a delivery whose sequence is already pending refreshes that record
  in place — its delivery count and acknowledgement subject change, its
  position does not — and a delivery for a sequence that is not pending is
  appended.  The policies differ only in what an acknowledgement settles:
  `explicit` removes exactly the acknowledged sequence, while `all` and
  `flow_control` remove every pending sequence at or below it, and they keep
  the remaining records in order.  `flow_control` settles exactly like `all`:
  the server's `AckFlowControl` path shares the `AckAll` case.  `none`
  acknowledges on delivery, so it keeps no bookkeeping at all: a delivery or
  an acknowledgement under `none` leaves the state unchanged.

  A delivered message's `reply` subject is its acknowledgement subject — the
  `$JS.ACK` subject `AckAddress.parse` reads — not the reply subject of the
  publish request that stored the message: the acknowledgement is published on
  the delivery's own `reply` subject.  The `ackSubject` a
  pending record carries is that delivered message's `reply` subject as text.
  Application correlation therefore travels in the payload or through a second
  result stream.

  The module is pure: it has no `IO`, and the state carries no proof field.  The
  transition is therefore a plain function, and `State.wellFormed` states the
  invariant about the values it produces rather than about a value it accepts.
-/
import Nats.JetStream.Types

namespace Nats
namespace JetStream
namespace Consumer

/-- One delivered message that is awaiting an acknowledgement. -/
structure Delivery where
  /-- The message's stream sequence. -/
  streamSeq : Nat
  /-- How many times the consumer has delivered this message, starting at 1. -/
  deliveryCount : Nat
  /-- The subject an acknowledgement of this delivery is published to. -/
  ackSubject : String
  deriving Repr, DecidableEq, BEq

/-- The consumer's acknowledgement bookkeeping. -/
structure State where
  /-- The deliveries awaiting acknowledgement, in delivery order. -/
  ackPending : List Delivery
  deriving Repr, DecidableEq, BEq

/-- A pending state is well formed when no two pending deliveries share a stream
sequence: each sequence has at most one record awaiting acknowledgement. -/
def State.wellFormed (state : State) : Prop :=
  (state.ackPending.map Delivery.streamSeq).Nodup

/-- Something that happens to a consumer: a delivery arrives, or an
acknowledgement for a stream sequence arrives. -/
inductive Input where
  /-- A delivery arrives. -/
  | deliver (d : Delivery)
  /-- An acknowledgement for a stream sequence arrives. -/
  | ack (sequence : Nat)

/-- The consumer state after a transition. -/
structure Outcome where
  /-- The consumer's new state. -/
  state : State

/-- Apply one input under an acknowledgement policy.

Under `explicit`, `all` and `flow_control`, a delivery whose stream sequence is
already pending refreshes that record in place, and a delivery for a new
sequence is appended.  An acknowledgement under `explicit` settles exactly its
own sequence; under `all` and `flow_control` it settles every pending sequence
at or below it.  Under `none` the consumer keeps no acknowledgement
bookkeeping, so the state is unchanged. -/
def step (policy : AckPolicy) (state : State) (input : Input) : Outcome :=
  let refresh := fun (d : Delivery) =>
    if state.ackPending.any (fun current => current.streamSeq == d.streamSeq) then
      state.ackPending.map (fun current =>
        if current.streamSeq == d.streamSeq then d else current)
    else
      state.ackPending ++ [d]
  match policy, input with
  | .none, _ => { state }
  | .explicit, .deliver d => { state := { ackPending := refresh d } }
  | .explicit, .ack sequence =>
      { state :=
          { ackPending :=
              state.ackPending.filter (fun current => current.streamSeq != sequence) } }
  | .all, .deliver d => { state := { ackPending := refresh d } }
  | .flowControl, .deliver d => { state := { ackPending := refresh d } }
  | .all, .ack sequence =>
      { state :=
          { ackPending :=
              state.ackPending.filter (fun current => decide (sequence < current.streamSeq)) } }
  | .flowControl, .ack sequence =>
      { state :=
          { ackPending :=
              state.ackPending.filter (fun current => decide (sequence < current.streamSeq)) } }

end Consumer
end JetStream
end Nats
