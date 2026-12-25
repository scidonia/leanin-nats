/-
  Checks for `Nats.JetStream.Consumer`: the acknowledgement-pending transitions
  under each acknowledgement policy.

  Every check drives `step` through a scripted sequence and asserts the exact
  resulting `ackPending` list, so a record that moved, duplicated, kept a stale
  delivery count or acknowledgement subject, or settled a sequence it should
  have left alone fails.  The well-formedness checks evaluate `State.wellFormed`
  directly for the empty state and for every state the scripted sequences pass
  through; they are checks of the values, not of the transition theorems.
-/
import Nats.JetStream.Consumer
import NatsTest.Harness

namespace NatsTest.JetStream.Consumer

open NatsTest
open Nats.JetStream
open Nats.JetStream.Consumer

/-- A first delivery, awaiting acknowledgement. -/
private def first : Delivery :=
  { streamSeq := 1
    deliveryCount := 1
    ackSubject := "$JS.ACK.ORDERS.C.1.1.1.1.1" }

/-- A second delivery, distinct from `first` in every field. -/
private def second : Delivery :=
  { streamSeq := 2
    deliveryCount := 1
    ackSubject := "$JS.ACK.ORDERS.C.1.2.2.2.1" }

/-- A third delivery, distinct from `first` and `second` in every field. -/
private def third : Delivery :=
  { streamSeq := 3
    deliveryCount := 1
    ackSubject := "$JS.ACK.ORDERS.C.1.3.3.3.1" }

/-- A redelivery of `first`: same stream sequence, later delivery count, and the
acknowledgement subject the server attaches to a redelivery. -/
private def firstRedelivered : Delivery :=
  { streamSeq := 1
    deliveryCount := 2
    ackSubject := "$JS.ACK.ORDERS.C.2.1.3.3.1" }

/-- A state whose pending list is exactly `deliveries`. -/
private def pending (deliveries : List Delivery) : State :=
  { ackPending := deliveries }

/-- The state before any delivery. -/
private def emptyState : State := pending []

/-- Under `explicit`, two deliveries for distinct sequences accumulate in
arrival order. -/
def explicitAccumulates : IO Result :=
  let afterFirst := step .explicit emptyState (.deliver first)
  let afterSecond := step .explicit afterFirst.state (.deliver second)
  checkEq "under explicit ack, two deliveries accumulate in arrival order"
    (pending [first, second]) afterSecond.state

/-- Under `explicit`, a redelivery of a pending sequence refreshes that record in
place: the new delivery count and acknowledgement subject replace the old ones,
the record keeps its position, and the sequence is not duplicated. -/
def explicitRedeliveryRefreshes : IO Result :=
  checkEq
    "under explicit ack, a redelivery refreshes its pending record in place without duplicating the sequence"
    (pending [firstRedelivered, second])
    (step .explicit (pending [first, second]) (.deliver firstRedelivered)).state

/-- Under `explicit`, an acknowledgement removes exactly the record with its own
stream sequence and leaves the other record where it was. -/
def explicitAckTargetsOnly : IO Result :=
  checkEq "under explicit ack, an ack removes only the record with its own stream sequence"
    (pending [second])
    (step .explicit (pending [first, second]) (.ack 1)).state

/-- Under `explicit`, an acknowledgement for a sequence that is not pending
removes nothing. -/
def explicitAckAbsent : IO Result :=
  checkEq "under explicit ack, an ack for a sequence that is not pending leaves the state unchanged"
    (pending [first, second])
    (step .explicit (pending [first, second]) (.ack 9)).state

/-- Under `all`, an acknowledgement settles every pending sequence at or below
the acknowledged one and leaves the later records in order. -/
def allAckPrefix : IO Result :=
  checkEq "under all ack, acknowledging a middle sequence leaves only the later pending records"
    (pending [third])
    (step .all (pending [first, second, third]) (.ack 2)).state

/-- Under `all`, an acknowledgement for sequence 0 is below every pending
sequence, so every record remains. -/
def allAckZero : IO Result :=
  checkEq "under all ack, acknowledging sequence 0 leaves every pending record"
    (pending [first, second, third])
    (step .all (pending [first, second, third]) (.ack 0)).state

/-- Under `all`, an acknowledgement of the last pending sequence settles the
whole pending list. -/
def allAckLast : IO Result :=
  checkEq "under all ack, acknowledging the last pending sequence empties the pending list"
    (pending [])
    (step .all (pending [first, second, third]) (.ack 3)).state

/-- Under `none`, the consumer keeps no acknowledgement bookkeeping, so neither
a delivery nor an acknowledgement changes the state. -/
def noneLeavesState : IO Result :=
  let state := pending [first, second]
  let delivered := (step .none state (.deliver third)).state
  let acknowledged := (step .none state (.ack 1)).state
  check "under the no-ack policy, a delivery and an acknowledgement leave the pending list unchanged"
    (delivered == state && acknowledged == state)
    s!"delivered {repr delivered}, acknowledged {repr acknowledged}"

/-- The states a scripted run passes through: empty, two explicit-policy
deliveries, a redelivery, an explicit acknowledgement, and an `all`
acknowledgement. -/
private def scriptedStates : List State :=
  let s0 := emptyState
  let s1 := (step .explicit s0 (.deliver first)).state
  let s2 := (step .explicit s1 (.deliver second)).state
  let s3 := (step .explicit s2 (.deliver firstRedelivered)).state
  let s4 := (step .explicit s3 (.ack 1)).state
  let s5 := (step .all (pending [first, second, third]) (.ack 2)).state
  [s0, s1, s2, s3, s4, s5]

/-- `State.wellFormed`, decided for a check.  The definition is unfolded here so
the `Nodup` decider applies to the proposition the invariant names. -/
private def wellFormedHolds (state : State) : Bool :=
  @decide (State.wellFormed state) (by
    unfold State.wellFormed
    infer_instance)

/-- The empty pending state is well formed. -/
def wellFormedEmpty : IO Result :=
  check "an empty acknowledgement-pending state is well formed"
    (wellFormedHolds emptyState)

/-- Every state a scripted run passes through is well formed. -/
def wellFormedScripted : IO Result :=
  check "every state a scripted run passes through is well formed"
    (scriptedStates.all wellFormedHolds)
    s!"pending {repr (scriptedStates.map fun state => state.ackPending)}"

/-- Under `all`, a delivery for a new sequence is appended, and a redelivery of a
pending sequence refreshes that record in place with the new delivery count and
acknowledgement subject, keeping its position and leaving the state well formed. -/
def allDeliversRefresh : IO Result :=
  let afterNew := step .all (pending [first]) (.deliver second)
  let result := (step .all afterNew.state (.deliver firstRedelivered)).state
  let appended := afterNew.state == pending [first, second]
  let refreshed := result == pending [firstRedelivered, second]
  let wellFormed := wellFormedHolds result
  check
    "under all ack, a new delivery is appended and a redelivery refreshes its pending record in place"
    (appended && refreshed && wellFormed)
    s!"appended {repr afterNew.state.ackPending}, refreshed {repr result.ackPending}, \
      well formed {wellFormed}"

/-- Under `flow_control`, delivery and acknowledgement settle exactly like `all`:
acknowledging a middle sequence leaves only the later pending records, delivery
refreshes or appends, and every transition matches the `all` policy's state.
The explicit policy on the same input leaves an earlier pending record behind,
so the check observes cumulative settlement rather than any prefix removal. -/
def flowControlSettlesLikeAll : IO Result :=
  let three := pending [first, second, third]
  let settled := step .flowControl three (.ack 2)
  let zero := step .flowControl three (.ack 0)
  let last := step .flowControl three (.ack 3)
  let delivered := step .flowControl (pending [first]) (.deliver second)
  let refreshed := step .flowControl delivered.state (.deliver firstRedelivered)
  let parity :=
    settled.state == (step .all three (.ack 2)).state &&
      zero.state == (step .all three (.ack 0)).state &&
      last.state == (step .all three (.ack 3)).state &&
      delivered.state == (step .all (pending [first]) (.deliver second)).state &&
      refreshed.state ==
        (step .all (step .all (pending [first]) (.deliver second)).state
          (.deliver firstRedelivered)).state
  let explicitDiffers :=
    (step .explicit three (.ack 2)).state == pending [first, third]
  let wellFormed := wellFormedHolds refreshed.state
  check
    "under flow_control ack, deliveries and acknowledgements settle exactly like all"
    (settled.state == pending [third] && zero.state == three &&
      last.state == pending [] && delivered.state == pending [first, second] &&
      refreshed.state == pending [firstRedelivered, second] &&
      parity && explicitDiffers && wellFormed)
    s!"prefix {repr settled.state.ackPending}, zero {repr zero.state.ackPending}, \
      last {repr last.state.ackPending}, delivered {repr delivered.state.ackPending}, \
      refreshed {repr refreshed.state.ackPending}, parity {parity}, \
      explicit differs {explicitDiffers}, well formed {wellFormed}"

/-- Every consumer check. -/
def run : IO (List Result) := do
  let explicit ← explicitAccumulates
  let redelivery ← explicitRedeliveryRefreshes
  let ackTargets ← explicitAckTargetsOnly
  let ackAbsent ← explicitAckAbsent
  let allPrefix ← allAckPrefix
  let allZero ← allAckZero
  let allLast ← allAckLast
  let allDelivers ← allDeliversRefresh
  let flowControl ← flowControlSettlesLikeAll
  let none ← noneLeavesState
  let wfEmpty ← wellFormedEmpty
  let wfScripted ← wellFormedScripted
  return [explicit, redelivery, ackTargets, ackAbsent, allPrefix, allZero,
    allLast, allDelivers, flowControl, none, wfEmpty, wfScripted]

end NatsTest.JetStream.Consumer
