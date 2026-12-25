/-
  The pure engine for one consumer's deliveries.

  A delivery is taken with the acknowledgement address the server attached to
  it, and it stays in the pending set until a settlement command arrives on
  that address: `ack` settles it, `term` settles it without redelivery, `nak`
  requests redelivery, and `working` keeps it pending while the acknowledgement
  wait starts again.  An explicit acknowledgement settles the one addressed
  delivery, while an `all` or `flow_control` acknowledgement settles every
  pending delivery whose consumer sequence is at or below the addressed
  consumer sequence (the server's `AckFlowControl` path shares the `AckAll`
  case, so `.flowControl` settles through `ackAll`).  A pending
  delivery whose acknowledgement wait elapsed is redelivered by the next expiry
  event, and a delivery that has already been delivered its configured maximum
  number of times is removed instead of delivered again.

  The `AckAddress` a delivery is taken with is parsed from the delivered
  message's `reply` subject, not the reply subject of the publish request that
  stored the message; application correlation travels in the payload or through
  a second result stream.

  Time is an input, never a clock: a take, a `nak` and a `working` carry the
  time they happened, and `ackWaitExpiry` carries the time it observes.  A take,
  a `working` and a redelivery derive the stored deadline as the event time plus
  the configured `ackWait`, while a `nak` stores the time it carries as the
  deadline.  An expiry compares each stored deadline with the time it observes.
  The module has no `IO` and no state carries a proof field, so a transition is
  a plain function.

  A delivery is identified by its stream sequence, carried in the
  acknowledgement address: the pending set holds at most one record per stream
  sequence.  The address's `consumerSeq` is interpreted as well: it is the
  threshold an `all` acknowledgement settles up to.  So is its `delivery`
  count: max-deliver exhaustion compares it with `maxDeliver`, and a redelivery
  increments it.  The remaining fields are carried, not interpreted: the
  `timestamp` is not the acknowledgement-wait clock (that is the stored
  deadline) and `pending` is not the pending count (that is the length of the
  pending list).

  `State.wellFormed` states the invariant the engine maintains: pending stream
  sequences are distinct, a finite `maxAckPending` bounds the pending list, the
  delivered frontier is strictly increasing and entirely above the floor, every
  pending stream sequence appears in the frontier, and when the frontier is
  nonempty its head is pending.

  The delivered frontier, `deliveredSeqs`, is the ordered list of accepted
  deliveries above the floor, holding the active pending deliveries together
  with settled out-of-order deliveries that no earlier active delivery has let
  through.  If the frontier is nonempty its head is pending, so a settled entry
  occurs only behind an earlier active blocker.  A settlement — an explicit
  acknowledgement, a `term`, or max-deliver exhaustion — removes its pending
  record and then advances the floor over the ordered prefix of delivered
  sequences that are no longer pending: each such sequence moves the floor, a
  never-delivered numeric gap is skipped because it is not in the list, and the
  first active pending delivery stops the advance.  A settled sequence stays in
  the frontier behind an earlier active delivery and is crossed by a later
  settlement.  A negative acknowledgement keeps the delivery pending and queues
  redelivery, a working acknowledgement restarts its wait, and an ordinary
  acknowledgement-wait expiry redelivers it while keeping it pending.
  `AckPolicy.none` keeps the current no-op.  A caller whose consumer starts
  partway through a stream initializes the floor to one less than the first
  delivered sequence.

  `AckPolicy.none` acknowledges on delivery, so the engine keeps no
  acknowledgement bookkeeping for it: every event under that policy leaves the
  state, including the floor, unchanged.
-/
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Types

namespace Nats
namespace JetStream
namespace Delivery

open Nats.JetStream.Ack

/-- A consumer's delivery configuration, as the effective values the engine
uses: `maxDeliver` and `maxAckPending` are already normalized, so `none` is an
unlimited value rather than the wire's omitted or `-1` sentinel. -/
structure Config where
  /-- How the consumer acknowledges its deliveries. -/
  ackPolicy : AckPolicy
  /-- How long a delivery may stay unacknowledged, in the time unit the caller
  supplies. -/
  ackWait : Nat
  /-- The delivery limit; `none` is unlimited. -/
  maxDeliver : Option Nat
  /-- The maximum outstanding acknowledgement count; `none` is no finite
  bound. -/
  maxAckPending : Option Nat
  deriving Repr, DecidableEq, BEq

/-- One delivery awaiting acknowledgement.

The delivery count is the acknowledgement address's `delivery` field, which the
server increments on each redelivery; the engine increments it in the same
place rather than keeping a second count. -/
structure Pending where
  /-- The acknowledgement address the delivery was taken with. -/
  ackAddress : AckAddress
  /-- The time at which the acknowledgement wait expires.  An expired delivery
  becomes eligible for redelivery only while it is not exhausted; an expired
  delivery that has reached `maxDeliver` is removed instead of redelivered. -/
  deadline : Nat
  deriving Repr, DecidableEq, BEq

/-- The engine's state for one consumer. -/
structure State where
  /-- The deliveries awaiting acknowledgement, in delivery order. -/
  pending : List Pending
  /-- The greatest stream sequence the delivered frontier has passed. -/
  ackFloor : Nat
  /-- The accepted-delivery frontier above the floor: the strictly increasing,
  duplicate-free stream sequences of every accepted delivery above the floor,
  including active pending deliveries and settled deliveries not yet crossed.
  A sequence above `ackFloor` that is absent from this list was never
  delivered; a value below the floor may have been delivered and already
  crossed, as when floor 11 leaves the frontier `[12]`. -/
  deliveredSeqs : List Nat
  deriving Repr, DecidableEq, BEq

/-- A state is well formed when pending stream sequences are unique, a finite
`maxAckPending` bounds the pending list, the delivered frontier is strictly
increasing and entirely above the floor, every pending sequence appears in
the frontier, and when the frontier is nonempty its head is pending. -/
def State.wellFormed (config : Config) (state : State) : Prop :=
  (state.pending.map (fun delivery => delivery.ackAddress.streamSeq)).Nodup ∧
    (match config.maxAckPending with
     | some limit => state.pending.length ≤ limit
     | none => True) ∧
    state.deliveredSeqs.Pairwise (fun left right => left < right) ∧
    (∀ sequence ∈ state.deliveredSeqs, state.ackFloor < sequence) ∧
    (∀ delivery ∈ state.pending,
      delivery.ackAddress.streamSeq ∈ state.deliveredSeqs) ∧
    (∀ sequence,
      state.deliveredSeqs.head? = some sequence →
        sequence ∈ state.pending.map
          (fun delivery => delivery.ackAddress.streamSeq))

/-- A settlement command on a delivery's acknowledgement address.

The commands that restart or request a redelivery carry the time they happened,
so the engine can reset the acknowledgement wait without reading a clock. -/
inductive Settlement where
  /-- Accept the delivery. -/
  | ack
  /-- Reject the delivery and request its redelivery now. -/
  | nak (now : Nat)
  /-- Keep the delivery pending and start its acknowledgement wait again. -/
  | working (now : Nat)
  /-- Stop delivering the message; it is neither acknowledged nor redelivered. -/
  | term
  deriving Repr, DecidableEq, BEq

/-- Something that happens to a consumer: a delivery is taken, a settlement
command arrives, or the acknowledgement wait is observed to have elapsed. -/
inductive Event where
  /-- Take a delivery described by its acknowledgement address. -/
  | take (address : AckAddress) (now : Nat)
  /-- A settlement command arrives on an acknowledgement address. -/
  | settle (address : AckAddress) (settlement : Settlement)
  /-- Observe the acknowledgement wait at a time; every pending delivery whose
  deadline has passed is redelivered or removed. -/
  | ackWaitExpiry (now : Nat)
  deriving Repr, DecidableEq, BEq

namespace Pending

/-- The record after one redelivery: the carried delivery count advances by
one and the acknowledgement wait starts again at `now`. -/
def redelivered (config : Config) (now : Nat) (delivery : Pending) : Pending :=
  { ackAddress :=
      { delivery.ackAddress with delivery := delivery.ackAddress.delivery + 1 }
    deadline := now + config.ackWait }

end Pending

namespace Config

/-- Whether a delivery has been delivered as many times as the configuration
allows, so the next redelivery attempt removes it instead. -/
def deliveryExhausted (config : Config) (delivery : Pending) : Bool :=
  match config.maxDeliver with
  | none => false
  | some limit => decide (limit ≤ delivery.ackAddress.delivery)

/-- Whether a new delivery fits under the pending bound.  An existing pending
sequence is refreshed in place, so only a new sequence consults this. -/
def hasAckPendingRoom (config : Config) (state : State) : Bool :=
  match config.maxAckPending with
  | none => true
  | some limit => decide (state.pending.length < limit)

end Config

/-- Insert a stream sequence into an increasing frontier list, keeping it
ordered.  The caller inserts only a sequence the list does not contain. -/
def insertSeq (sequence : Nat) : List Nat → List Nat
  | [] => [sequence]
  | current :: rest =>
      if sequence < current then sequence :: current :: rest
      else current :: insertSeq sequence rest

/-- Advance the floor over the delivered frontier: consume the ordered prefix
whose stream sequences are no longer pending, setting the floor to each, and
stop at the first sequence that is still an active pending delivery.  Because
the frontier holds only delivered sequences, a never-delivered numeric gap is
not counted through: the floor jumps to each delivered sequence in turn.  The
returned list is the frontier that remains, headed by the active pending
delivery that blocked the advance, if any. -/
def advanceFloor (floor : Nat) (pending : List Pending) :
    List Nat → Nat × List Nat
  | [] => (floor, [])
  | sequence :: rest =>
      if pending.any (fun current => current.ackAddress.streamSeq == sequence) then
        (floor, sequence :: rest)
      else
        advanceFloor sequence pending rest

/-- Take a delivery.  A sequence at or below the floor, or one already settled
in the frontier, is stale and ignored.  A sequence already pending refreshes
its record in place; a new sequence that fits the bound is appended and
inserted into the ordered frontier; a new sequence at the bound stalls. -/
def take (config : Config) (state : State) (address : AckAddress)
    (now : Nat) : State :=
  let delivery : Pending := { ackAddress := address, deadline := now + config.ackWait }
  if address.streamSeq ≤ state.ackFloor then
    state
  else if state.deliveredSeqs.contains address.streamSeq then
    if state.pending.any (fun current => current.ackAddress.streamSeq == address.streamSeq) then
      { state with
          pending :=
            state.pending.map (fun current =>
              if current.ackAddress.streamSeq == address.streamSeq then delivery
              else current) }
    else
      state
  else if config.hasAckPendingRoom state then
    { state with
        pending := state.pending ++ [delivery]
        deliveredSeqs := insertSeq address.streamSeq state.deliveredSeqs }
  else
    state

/-- Settle one stream sequence under `explicit`: remove exactly its pending
record and advance the floor over the remaining delivered frontier. -/
def ackExplicit (state : State) (address : AckAddress) : State :=
  let remaining :=
    state.pending.filter (fun current => current.ackAddress.streamSeq != address.streamSeq)
  let advanced := advanceFloor state.ackFloor remaining state.deliveredSeqs
  { pending := remaining, ackFloor := advanced.1, deliveredSeqs := advanced.2 }

/-- Settle the consumer-sequence prefix under `all`: remove every pending record
whose consumer sequence is at or below the acknowledgement address's consumer
sequence, and advance the floor over the remaining delivered frontier. -/
def ackAll (state : State) (address : AckAddress) : State :=
  let remaining :=
    state.pending.filter (fun current =>
      decide (address.consumerSeq < current.ackAddress.consumerSeq))
  let advanced := advanceFloor state.ackFloor remaining state.deliveredSeqs
  { pending := remaining, ackFloor := advanced.1, deliveredSeqs := advanced.2 }

/-- Settle a delivery without acknowledgement: remove its pending record and
advance the floor over the remaining delivered frontier.  The settled frontier
entry is crossed when no earlier active delivery blocks it. -/
def term (state : State) (address : AckAddress) : State :=
  let remaining :=
    state.pending.filter (fun current => current.ackAddress.streamSeq != address.streamSeq)
  let advanced := advanceFloor state.ackFloor remaining state.deliveredSeqs
  { pending := remaining, ackFloor := advanced.1, deliveredSeqs := advanced.2 }

/-- Handle a negative acknowledgement: keep the delivery pending and queue its
redelivery by making it eligible at this time.  The delivery count advances
when the queued redelivery actually happens. -/
def nak (state : State) (address : AckAddress) (now : Nat) : State :=
  { state with
      pending :=
        state.pending.map (fun current =>
          if current.ackAddress.streamSeq == address.streamSeq then
            { current with deadline := now }
          else current) }

/-- Handle a working acknowledgement: the delivery stays pending and its
acknowledgement wait starts again. -/
def working (config : Config) (state : State) (address : AckAddress)
    (now : Nat) : State :=
  { state with
      pending :=
        state.pending.map (fun current =>
          if current.ackAddress.streamSeq == address.streamSeq then
            { current with deadline := now + config.ackWait }
          else current) }

/-- Observe the acknowledgement wait.  An expired delivery whose delivery
count is exhausted has its pending record removed; any other expired delivery
is redelivered in place with an incremented count and stays pending.  The
removal is followed by a floor advance over the frontier.  When no earlier
active delivery blocks the advance, the exhausted sequence is crossed; when an
earlier active delivery blocks it, the exhausted sequence remains in the
frontier and the floor does not cross it until that blocker settles.  Nothing
is removed when no delivery is exhausted, so the floor does not move. -/
def expiry (config : Config) (state : State) (now : Nat) : State :=
  let retained :=
    state.pending.filter (fun current =>
      !(decide (current.deadline ≤ now) && config.deliveryExhausted current))
  let redelivered :=
    retained.map (fun current =>
      if decide (current.deadline ≤ now) then current.redelivered config now
      else current)
  if retained.length < state.pending.length then
    let advanced := advanceFloor state.ackFloor redelivered state.deliveredSeqs
    { pending := redelivered, ackFloor := advanced.1, deliveredSeqs := advanced.2 }
  else
    { state with pending := redelivered }

/-- Apply one event under the configured acknowledgement policy. -/
def step (config : Config) (state : State) (event : Event) : State :=
  match config.ackPolicy, event with
  | .none, _ => state
  | _, .take address now => take config state address now
  | .explicit, .settle address .ack => ackExplicit state address
  | .all, .settle address .ack => ackAll state address
  | .flowControl, .settle address .ack => ackAll state address
  | _, .settle address (.nak now) => nak state address now
  | _, .settle address (.working now) => working config state address now
  | _, .settle address .term => term state address
  | _, .ackWaitExpiry now => expiry config state now

end Delivery
end JetStream
end Nats
