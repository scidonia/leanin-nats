/-
  Checks for `Nats.JetStream.Delivery`: the delivery and acknowledgement
  engine's literal transitions.

  Every check drives `step` through a scripted sequence with literal
  acknowledgement addresses and times and asserts the exact resulting pending
  list, floor, delivery count and deadline.  A record that settled a sequence it
  should have left alone, duplicated a pending key, failed to restart an
  acknowledgement wait, redelivered past the configured limit, or advanced the
  floor past an earlier active pending delivery fails.  An acknowledgement, a
  `term`, and max-deliver exhaustion each settle their delivery and attempt
  contiguous floor advancement; an earlier active pending delivery blocks the
  advance, and a never-delivered numeric gap is skipped.  A negative
  acknowledgement, a working acknowledgement, and an ordinary acknowledgement
  expiry keep their delivery pending.
-/
import Nats.JetStream.Delivery
import NatsTest.Harness

namespace NatsTest.JetStream.Delivery

open NatsTest
open Nats.JetStream
open Nats.JetStream.Delivery
open Nats.JetStream.Ack

/-- An acknowledgement address for a delivered message.  The stream sequence
and the delivery count identify the delivery; the other fields are the literal
values a server-shaped address carries. -/
private def address (streamSeq consumerSeq delivery : Nat) : AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery := delivery
    streamSeq := streamSeq
    consumerSeq := consumerSeq
    timestamp := 0
    pending := 0 }

/-- A pending record for an acknowledgement address and deadline. -/
private def pending (ackAddress : AckAddress) (deadline : Nat) : Pending :=
  { ackAddress := ackAddress, deadline := deadline }

/-- A state holding exactly `deliveries` at `floor`, with the frontier derived
from the pending stream sequences. -/
private def stateWith (deliveries : List Pending) (floor : Nat) : State :=
  { pending := deliveries
    ackFloor := floor
    deliveredSeqs := deliveries.map (fun delivery => delivery.ackAddress.streamSeq) }

/-- An expected state with an explicit delivered frontier. -/
private def stateOf (deliveries : List Pending) (floor : Nat) (frontier : List Nat) : State :=
  { pending := deliveries, ackFloor := floor, deliveredSeqs := frontier }

/-- The explicit-policy configuration: a 30-unit acknowledgement wait, at most
three deliveries, and a finite pending bound of two. -/
private def explicitConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := some 3, maxAckPending := some 2 }

/-- A configuration whose first delivery exhausts the delivery limit. -/
private def onceConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := some 1, maxAckPending := none }

/-- A configuration with a single pending-delivery slot. -/
private def singleSlotConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := none, maxAckPending := some 1 }

/-- The no-acknowledgement configuration. -/
private def noneConfig : Config :=
  { ackPolicy := .none, ackWait := 30, maxDeliver := none, maxAckPending := none }

/-- The cumulative configuration: `all` acknowledgement, a 30-unit
acknowledgement wait, three deliveries, and a finite pending bound of two. -/
private def cumulativeConfig : Config :=
  { ackPolicy := .all, ackWait := 30, maxDeliver := some 3, maxAckPending := some 2 }

/-- An explicit configuration that admits three pending deliveries. -/
private def roomyConfig : Config :=
  { ackPolicy := .explicit, ackWait := 30, maxDeliver := some 3, maxAckPending := some 3 }

/-- Addresses for stream sequences 11, 12 and 13. -/
private def firstAddress : AckAddress := address 11 1 1
private def secondAddress : AckAddress := address 12 2 1
private def thirdAddress : AckAddress := address 13 3 1

/-- Taking a delivery carries its acknowledgement address into the pending
state, with the acknowledgement wait starting at the take's time. -/
def takeCarriesAckAddress : IO Result :=
  let result := step explicitConfig (stateWith [] 10) (.take firstAddress 0)
  checkEq
    "taking a delivery carries its acknowledgement address into the pending state and frontier"
    (stateOf [pending firstAddress 30] 10 [11]) result

/-- Under explicit acknowledgement, an acknowledgement removes exactly its own
stream sequence and leaves the unrelated pending delivery where it was. -/
def ackRemovesExactly : IO Result :=
  let state := stateWith [pending firstAddress 30, pending secondAddress 30] 10
  let result := step explicitConfig state (.settle firstAddress .ack)
  checkEq
    "under explicit ack, an acknowledgement removes exactly its own pending delivery and advances the floor"
    (stateOf [pending secondAddress 30] 11 [12]) result

/-- A negative acknowledgement keeps the delivery pending and queues its
redelivery, without duplicating the pending stream sequence; the next
acknowledgement-wait expiry then redelivers it once. -/
def nakRedelivers : IO Result :=
  let state := stateWith [pending firstAddress 30] 10
  let queued := step explicitConfig state (.settle firstAddress (.nak 40))
  let redelivered := step explicitConfig queued (.ackWaitExpiry 40)
  let retained := queued == stateOf [pending firstAddress 40] 10 [11]
  let once := redelivered == stateOf [pending (address 11 1 2) 70] 10 [11]
  check
    "a negative acknowledgement retains and queues the delivery, then the expiry redelivers it once"
    (retained && once)
    s!"queued {repr queued.pending}, redelivered {repr redelivered.pending}"

/-- A working acknowledgement keeps the delivery pending, leaves its delivery
count alone, and restarts its acknowledgement wait. -/
def workingResetsAckWait : IO Result :=
  let state := stateWith [pending firstAddress 30] 10
  let result := step explicitConfig state (.settle firstAddress (.working 40))
  checkEq
    "a working acknowledgement keeps the delivery pending and restarts its wait"
    (stateOf [pending firstAddress 70] 10 [11]) result

/-- A term removes the delivery and no later acknowledgement-wait expiry
redelivers it; the floor advances once the settled sequence is unblocked. -/
def termStopsRedelivery : IO Result :=
  let state := stateWith [pending firstAddress 30, pending secondAddress 30] 10
  let afterTerm := step explicitConfig state (.settle firstAddress .term)
  let afterExpiry := step explicitConfig afterTerm (.ackWaitExpiry 1000)
  let removed := afterTerm == stateOf [pending secondAddress 30] 11 [12]
  let stillAbsent :=
    !afterExpiry.pending.any (fun current => current.ackAddress.streamSeq == 11)
  let frontierKept := afterExpiry == stateOf [pending (address 12 2 2) 1030] 11 [12]
  check
    "a term removes its delivery, stops its redelivery, and advances the floor"
    (removed && stillAbsent && frontierKept)
    s!"after term {repr afterTerm.pending}, after expiry {repr afterExpiry.pending}, \
      floor {afterTerm.ackFloor} and {afterExpiry.ackFloor}"

/-- An elapsed acknowledgement wait redelivers the pending delivery: the stream
sequence stays, the delivery count advances, and the wait restarts at the
observation time. -/
def ackWaitExpiryRedelivers : IO Result :=
  let state := stateWith [pending firstAddress 10] 10
  let result := step explicitConfig state (.ackWaitExpiry 10)
  checkEq
    "an elapsed acknowledgement wait redelivers, keeping the stream sequence and counting the delivery"
    (stateOf [pending (address 11 1 2) 40] 10 [11]) result

/-- A delivery at its maximum count is removed instead of redelivered, no
later expiry brings it back, and the unblocked floor advances past it. -/
def maxDeliverExhaustionStops : IO Result :=
  let state := stateWith [pending firstAddress 10] 10
  let first := step onceConfig state (.ackWaitExpiry 10)
  let second := step onceConfig first (.ackWaitExpiry 100)
  let removed := first == stateOf [] 11 [] && second == stateOf [] 11 []
  check
    "an exhausted delivery is removed instead of redelivered, stays gone, and advances the floor and frontier"
    removed
    s!"after exhaustion {repr first.pending} floor {first.ackFloor}, \
      after a later expiry {repr second.pending} floor {second.ackFloor}"

/-- At the pending bound a new stream sequence stalls, while a redelivery of a
sequence that is already pending still refreshes its record in place. -/
def pendingBoundAtCapacity : IO Result :=
  let first := step singleSlotConfig (stateWith [] 10) (.take firstAddress 0)
  let second := step singleSlotConfig first (.take secondAddress 0)
  let refreshed := step singleSlotConfig second (.take (address 11 1 2) 5)
  let admitted := first == stateOf [pending firstAddress 30] 10 [11]
  let stalled := second == stateOf [pending firstAddress 30] 10 [11]
  let refreshedInPlace := refreshed == stateOf [pending (address 11 1 2) 35] 10 [11]
  check
    "a new delivery stalls at the pending bound and an existing sequence still refreshes"
    (admitted && stalled && refreshedInPlace)
    s!"admitted {repr first.pending}, at capacity {repr second.pending}, \
      refreshed {repr refreshed.pending}"

/-- Every settlement that removes a pending delivery attempts floor
advancement: an acknowledgement, a term, and max-deliver exhaustion each
advance an unblocked frontier.  Events that retain pending — a negative
acknowledgement, a working acknowledgement, an ordinary expiry, a take — leave
the floor at 10, as do a non-pending acknowledgement and every event under the
no-acknowledgement policy. -/
def settlementAdvancesFloor : IO Result :=
  let state := stateWith [pending firstAddress 30, pending secondAddress 30] 10
  let settled := stateOf [pending secondAddress 30] 11 [12]
  let acked := step explicitConfig state (.settle firstAddress .ack) == settled
  let termed := step explicitConfig state (.settle firstAddress .term) == settled
  let limitedState := stateWith [pending firstAddress 10] 10
  let exhausted := step onceConfig limitedState (.ackWaitExpiry 10) == stateOf [] 11 []
  let retained :=
    (step explicitConfig state (.settle firstAddress (.nak 40))).ackFloor == 10 &&
      (step explicitConfig state (.settle firstAddress (.working 40))).ackFloor == 10 &&
      (step explicitConfig state (.ackWaitExpiry 1000)).ackFloor == 10 &&
      (step explicitConfig state (.take thirdAddress 0)).ackFloor == 10 &&
      (step explicitConfig state (.settle (address 99 9 1) .ack)).ackFloor == 10 &&
      (step noneConfig state (.take firstAddress 0)).ackFloor == 10
  let retainedFrontier :=
    (step explicitConfig state (.settle firstAddress (.nak 40))).deliveredSeqs == [11, 12] &&
      (step explicitConfig state (.settle firstAddress (.working 40))).deliveredSeqs ==
        [11, 12] &&
      (step explicitConfig state (.ackWaitExpiry 1000)).deliveredSeqs == [11, 12] &&
      (step explicitConfig state (.take thirdAddress 0)).deliveredSeqs == [11, 12] &&
      (step explicitConfig state (.settle (address 99 9 1) .ack)).deliveredSeqs == [11, 12] &&
      (step noneConfig state (.take firstAddress 0)).deliveredSeqs == [11, 12]
  check
    "acknowledgement, term and exhaustion advance an unblocked floor and frontier; retaining events leave them"
    (acked && termed && exhausted && retained && retainedFrontier)
    s!"acknowledgement {acked}, term {termed}, exhaustion {exhausted}, \
      retaining floors {retained}, retaining frontiers {retainedFrontier}"

/-- Under `all`, the settled prefix is chosen by consumer sequence: an ACK
whose consumer sequence is 1 settles the pending record at consumer sequence 1
and keeps the record at consumer sequence 2, even though that kept record has
the lower stream sequence. -/
def ackAllUsesConsumerSequence : IO Result :=
  let kept := pending (address 11 2 1) 30
  let settled := pending (address 12 1 1) 30
  let state := stateWith [kept, settled] 10
  let result := step cumulativeConfig state (.settle (address 12 1 1) .ack)
  checkEq
    "under all ack, the settled prefix is chosen by consumer sequence and not by stream sequence"
    (stateOf [kept] 10 [11, 12]) result

/-- Sparse delivered stream sequences: an ACK of 13 keeps the floor at 10 while
11 is still pending, and a later ACK of 11 advances the floor to 13 across the
absent sequence 12. -/
def sparseStreamSequencesAdvanceFloor : IO Result :=
  let state := stateWith [pending firstAddress 30, pending thirdAddress 30] 10
  let afterThirteen := step explicitConfig state (.settle thirdAddress .ack)
  let afterEleven := step explicitConfig afterThirteen (.settle firstAddress .ack)
  let blocked := afterThirteen == stateOf [pending firstAddress 30] 10 [11, 13]
  let advanced := afterEleven == stateOf [] 13 []
  check
    "a sparse acknowledgement stops at an earlier pending record, and a later acknowledgement crosses to 13"
    (blocked && advanced)
    s!"after 13 floor {afterThirteen.ackFloor} pending {repr afterThirteen.pending}, \
      after 11 floor {afterEleven.ackFloor} pending {repr afterEleven.pending}"

/-- A term settles its entry without moving the floor while an earlier delivery
is still active; a later acknowledgement crosses the settled entry and then
stops at the next active delivery, and the last acknowledgement crosses the
absent gap 12. -/
def laterAckCrossesTermRemoval : IO Result :=
  let tenth := pending (address 10 1 1) 30
  let eleventh := pending (address 11 2 1) 30
  let thirteenth := pending (address 13 3 1) 30
  let state := stateWith [tenth, eleventh, thirteenth] 9
  let afterTerm := step roomyConfig state (.settle (address 11 2 1) .term)
  let afterTenth := step roomyConfig afterTerm (.settle (address 10 1 1) .ack)
  let afterThirteenth := step roomyConfig afterTenth (.settle (address 13 3 1) .ack)
  let blocked := afterTerm == stateOf [tenth, thirteenth] 9 [10, 11, 13]
  let crossed := afterTenth == stateOf [thirteenth] 11 [13]
  let finished := afterThirteenth == stateOf [] 13 []
  check
    "a term behind an active delivery waits, and later acknowledgements cross it to 13"
    (blocked && crossed && finished)
    s!"after term floor {afterTerm.ackFloor} pending {repr afterTerm.pending}, \
      after ack 10 floor {afterTenth.ackFloor} pending {repr afterTenth.pending}, \
      after ack 13 floor {afterThirteenth.ackFloor} pending {repr afterThirteenth.pending}"

/-- Max-deliver exhaustion settles its entry without moving the floor while an
earlier delivery is still active; a later acknowledgement crosses the settled
entry and then stops at the next active delivery, and the last acknowledgement
crosses the absent gap 12. -/
def laterAckCrossesExhaustionRemoval : IO Result :=
  let tenth := pending (address 10 1 1) 1000
  let eleventh := pending (address 11 2 1) 10
  let thirteenth := pending (address 13 3 1) 1000
  let state := stateWith [tenth, eleventh, thirteenth] 9
  let afterExhaustion := step onceConfig state (.ackWaitExpiry 10)
  let afterTenth := step onceConfig afterExhaustion (.settle (address 10 1 1) .ack)
  let afterThirteenth := step onceConfig afterTenth (.settle (address 13 3 1) .ack)
  let blocked := afterExhaustion == stateOf [tenth, thirteenth] 9 [10, 11, 13]
  let crossed := afterTenth == stateOf [thirteenth] 11 [13]
  let finished := afterThirteenth == stateOf [] 13 []
  check
    "max-deliver exhaustion behind an active delivery waits, and later acknowledgements cross it to 13"
    (blocked && crossed && finished)
    s!"after exhaustion floor {afterExhaustion.ackFloor} \
      pending {repr afterExhaustion.pending}, \
      after ack 10 floor {afterTenth.ackFloor} pending {repr afterTenth.pending}, \
      after ack 13 floor {afterThirteenth.ackFloor} pending {repr afterThirteenth.pending}"

/-- Under `flow_control`, every event produces the same state as under `all`: an
acknowledgement settles the consumer-sequence prefix (leaving the later pending
record, unlike `explicit`), and take, nak, working, term and expiry match the
`all` policy's state on the same input. -/
def flowControlSettlesLikeAll : IO Result :=
  let flowControlConfig : Config := { cumulativeConfig with ackPolicy := .flowControl }
  let first := pending (address 11 1 1) 30
  let second := pending (address 12 2 1) 30
  let third := pending thirdAddress 30
  let state := stateWith [first, second, third] 10
  let ackAddress := address 12 2 1
  let settled := step flowControlConfig state (.settle ackAddress .ack)
  let allPrefix := step cumulativeConfig state (.settle ackAddress .ack)
  let explicitPrefix := step explicitConfig state (.settle ackAddress .ack)
  let events : List Event :=
    [ .take thirdAddress 0
    , .settle firstAddress (.nak 40)
    , .settle firstAddress (.working 40)
    , .settle firstAddress .term
    , .settle secondAddress .ack
    , .ackWaitExpiry 1000 ]
  let parity := events.all fun event =>
    step flowControlConfig state event == step cumulativeConfig state event
  check
    "under flow_control ack, a settlement uses the cumulative prefix and every event matches all"
    (settled == stateOf [third] 12 [13] &&
      settled == allPrefix &&
      explicitPrefix == stateOf [first, third] 10 [11, 12, 13] &&
      parity)
    s!"flowControl ack {repr settled.pending} floor {settled.ackFloor}, \
      all ack {repr allPrefix.pending} floor {allPrefix.ackFloor}, \
      explicit ack {repr explicitPrefix.pending}, event parity {parity}"

/-- Every Delivery check. -/
def run : IO (List Result) := do
  let take ← takeCarriesAckAddress
  let ack ← ackRemovesExactly
  let nak ← nakRedelivers
  let working ← workingResetsAckWait
  let term ← termStopsRedelivery
  let expiry ← ackWaitExpiryRedelivers
  let exhausted ← maxDeliverExhaustionStops
  let bound ← pendingBoundAtCapacity
  let floor ← settlementAdvancesFloor
  let allSequence ← ackAllUsesConsumerSequence
  let sparse ← sparseStreamSequencesAdvanceFloor
  let termCross ← laterAckCrossesTermRemoval
  let exhaustionCross ← laterAckCrossesExhaustionRemoval
  let flowControl ← flowControlSettlesLikeAll
  return [take, ack, nak, working, term, expiry, exhausted, bound, floor,
    allSequence, sparse, termCross, exhaustionCross, flowControl]

end NatsTest.JetStream.Delivery
