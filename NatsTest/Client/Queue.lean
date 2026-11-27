/-
  Checks for the bounded delivery queues in `Nats.Client.Queue`.

  Each check drives the public queue transitions with literal messages and
  asserts the exact retained queue, counters, events, and delivered messages.
  The byte-cap check includes the ratified edge: under `dropOldest`, an arrival
  too large even after hypothetically removing the head is dropped once with
  the queue unchanged, and a too-large arrival in an empty queue is dropped and
  counted.  The status-bearing header literal asserts the exact encoded-header
  plus payload boundary, so a header byte count that adds a spurious line
  terminator cannot pass.
-/
import Nats.Client.Queue
import NatsTest.Harness

namespace NatsTest.Client.Queue

open NatsTest
open Nats
open Nats.Wire
open Nats.Client.Queue

/-- A plain message with a literal payload. -/
private def msg (payload : String) : Nats.Msg :=
  { subject := viewOfString "orders.created", payload := viewOfString payload }

/-- An empty subscription with the given sid. -/
private def sub (sid : String) : Subscription :=
  { sid, subject := "orders.created" }

/-- Options with every bound named. -/
private def opts (capacity : Nat) (policy : QueuePolicy)
    (byteCap : Option Nat := none) : Options :=
  { queueCapacity := capacity, queuePolicy := policy, queueByteCap := byteCap }

/-- The default options are capacity 64 and `dropNewest`, and a zero capacity
is refused: no message enters the queue and no counter moves. -/
def defaultsAndZeroCapacity : IO Result :=
  let name := "the default queue is 64 dropNewest, and a zero capacity is refused"
  let defaults : Options := {}
  let zero := { defaults with queueCapacity := 0 }
  let refused := receive zero (sub "1") (msg "a")
  check name
    (defaults.queueCapacity == 64
      && defaults.queuePolicy == .dropNewest
      && defaults.queueByteCap == none
      && defaults.valid == true
      && zero.valid == false
      && refused.subscription.queue == []
      && refused.subscription.received == 0
      && refused.subscription.dropped == 0
      && refused.subscription.blocked == none
      && refused.events == [])

/-- At capacity two, `dropNewest` keeps the first two arrivals and counts the
third as dropped; `dropOldest` evicts the first and keeps the last two.  Both
count every arrival once. -/
def exactDropPolicies : IO Result :=
  let name := "dropNewest keeps the oldest and dropOldest keeps the newest at capacity"
  let newest := receiveAll (opts 2 .dropNewest) (sub "2")
    [msg "a", msg "b", msg "c"]
  let oldest := receiveAll (opts 2 .dropOldest) (sub "2")
    [msg "a", msg "b", msg "c"]
  check name
    (newest.subscription.queue == [msg "a", msg "b"]
      && newest.subscription.received == 3
      && newest.subscription.delivered == 0
      && newest.subscription.dropped == 1
      && oldest.subscription.queue == [msg "b", msg "c"]
      && oldest.subscription.received == 3
      && oldest.subscription.delivered == 0
      && oldest.subscription.dropped == 1)

/-- The byte cap counts encoded header bytes plus payload bytes.  A statusless
block, a status-only block (code without description), a status-and-description
block, and a block with fields all contribute exactly their parsed segment's
size.  At the boundary the queue admits the exact fit and drops the next byte;
an arrival too large for an empty queue is dropped by itself, and under
`dropOldest` an arrival too large even after hypothetically removing the head is
dropped once with the queue unchanged. -/
def byteCapBoundary : IO Result :=
  let name := "the byte cap counts encoded headers plus payload and drops at the exact boundary"
  let statuslessRaw := viewOfString "NATS/1.0\r\n\r\n"
  let statusOnlyRaw := viewOfString "NATS/1.0 503\r\n\r\n"
  let statusRaw := viewOfString "NATS/1.0 503 No Responders\r\n\r\n"
  let fieldRaw := viewOfString "NATS/1.0\r\nNats-Request-Status: 503\r\n\r\n"
  let exactSize (raw : View) : Bool :=
    match Headers.parseHeaders raw with
    | .ok block => block.encodedSize == raw.size
    | .error _ => false
  let four := receiveAll (opts 10 .dropNewest (some 4)) (sub "3")
    [msg "ab", msg "cd", msg "e"]
  let exactFit := receive (opts 10 .dropNewest (some 4)) four.subscription (msg "")
  let statusOnlyBlock : Headers.HeaderBlock :=
    { status := some { code := 503, description := default } }
  let statusOnlyMsg : Nats.Msg :=
    { subject := viewOfString "orders.created", headers := some statusOnlyBlock,
      payload := viewOfString "z" }
  let statusOnlyFits := receiveAll (opts 10 .dropNewest (some 17)) (sub "3")
    [statusOnlyMsg, msg "y"]
  let statusOnlyTooLarge := receive (opts 10 .dropNewest (some 16)) (sub "3")
    statusOnlyMsg
  let statusBlock : Headers.HeaderBlock :=
    { status := some { code := 503, description := viewOfString "No Responders" } }
  let statusMsg : Nats.Msg :=
    { subject := viewOfString "orders.created", headers := some statusBlock,
      payload := viewOfString "x" }
  let statusFits := receiveAll (opts 10 .dropNewest (some 31)) (sub "3")
    [statusMsg, msg "y"]
  let statusTooLarge := receive (opts 10 .dropNewest (some 30)) (sub "3") statusMsg
  let tooLargeEmpty := receive (opts 2 .dropOldest (some 3)) (sub "3") (msg "aaaaa")
  let fillOldest := receiveAll (opts 2 .dropOldest (some 10)) (sub "3")
    [msg "aaaa", msg "bbbb"]
  let cannotFitAfterEvict := receive (opts 2 .dropOldest (some 10))
    fillOldest.subscription (msg "ccccccc")
  check name
    (exactSize statuslessRaw
      && exactSize statusOnlyRaw
      && exactSize statusRaw
      && exactSize fieldRaw
      && statusOnlyBlock.encodedSize == 16
      && statusOnlyMsg.encodedSize == 17
      && statusBlock.encodedSize == 30
      && statusMsg.encodedSize == 31
      && four.subscription.queue == [msg "ab", msg "cd"]
      && four.subscription.received == 3
      && four.subscription.dropped == 1
      && exactFit.subscription.queue == [msg "ab", msg "cd", msg ""]
      && exactFit.subscription.received == 4
      && exactFit.subscription.dropped == 1
      && statusOnlyFits.subscription.queue == [statusOnlyMsg]
      && statusOnlyFits.subscription.received == 2
      && statusOnlyFits.subscription.dropped == 1
      && statusOnlyTooLarge.subscription.queue == []
      && statusOnlyTooLarge.subscription.received == 1
      && statusOnlyTooLarge.subscription.dropped == 1
      && statusFits.subscription.queue == [statusMsg]
      && statusFits.subscription.received == 2
      && statusFits.subscription.dropped == 1
      && statusTooLarge.subscription.queue == []
      && statusTooLarge.subscription.received == 1
      && statusTooLarge.subscription.dropped == 1
      && tooLargeEmpty.subscription.queue == []
      && tooLargeEmpty.subscription.received == 1
      && tooLargeEmpty.subscription.dropped == 1
      && tooLargeEmpty.accepted == none
      && tooLargeEmpty.events == []
      && four.events == [.slowConsumer "3"]
      && cannotFitAfterEvict.subscription.queue
        == [msg "aaaa", msg "bbbb"]
      && cannotFitAfterEvict.subscription.received == 3
      && cannotFitAfterEvict.subscription.dropped == 1
      && cannotFitAfterEvict.accepted == none)

/-- `block` holds one arrival with a suspension signal and no drop, counts a
later frame while that arrival waits as a dropped message and reports it once,
reports no second drop in the same episode, and admits the waiting message when
a dequeue makes room. -/
def blockSuspendsAndResumes : IO Result :=
  let name := "block holds one arrival without dropping and resumes it after a dequeue"
  let options := opts 1 .block
  let first := receive options (sub "4") (msg "a")
  let second := receive options first.subscription (msg "b")
  let third := receive options second.subscription (msg "c")
  let fourth := receive options third.subscription (msg "d")
  let after := deliver options fourth.subscription
  let afterSecond := deliver options after.subscription
  check name
    (first.subscription.queue == [msg "a"]
      && second.subscription.queue == [msg "a"]
      && second.subscription.blocked == some (msg "b")
      && second.subscription.received == 2
      && second.subscription.dropped == 0
      && second.events == [.suspended "4"]
      && third.subscription.queue == [msg "a"]
      && third.subscription.blocked == some (msg "b")
      && third.subscription.received == 3
      && third.subscription.dropped == 1
      && third.subscription.slowConsumerArmed == false
      && third.events == [.slowConsumer "4"]
      && fourth.subscription.received == 4
      && fourth.subscription.dropped == 2
      && fourth.events == []
      && after.subscription.queue == [msg "b"]
      && after.subscription.blocked == none
      && after.subscription.delivered == 1
      && after.delivered == some (msg "a")
      && afterSecond.subscription.queue == []
      && afterSecond.subscription.delivered == 2
      && afterSecond.delivered == some (msg "b"))

/-- One slow-consumer event per full episode: the first drop reports, later
drops in the same episode report nothing, and a dequeue that makes room re-arms
the latch so the next drop reports once more.  The same edge behavior holds when
the queue is byte-cap full while item slots remain: the first byte drop reports,
the next reports nothing, a dequeue re-arms, and the next byte drop reports
again. -/
def slowConsumerEdge : IO Result :=
  let name := "one slow-consumer event per full episode, item- or byte-full, re-armed after space"
  let options := opts 2 .dropNewest
  let filled := receiveAll options (sub "5") [msg "a", msg "b"]
  let firstDrop := receive options filled.subscription (msg "c")
  let secondDrop := receive options firstDrop.subscription (msg "d")
  let afterDeliver := deliver options secondDrop.subscription
  let acceptedAgain := receive options afterDeliver.subscription (msg "e")
  let dropAgain := receive options acceptedAgain.subscription (msg "f")
  let byteOptions := opts 10 .dropNewest (some 4)
  let byteFilled := receiveAll byteOptions (sub "5") [msg "ab", msg "cd"]
  let byteFirst := receive byteOptions byteFilled.subscription (msg "e")
  let byteSecond := receive byteOptions byteFirst.subscription (msg "f")
  let byteAfterDeliver := deliver byteOptions byteSecond.subscription
  let byteAccepted := receive byteOptions byteAfterDeliver.subscription (msg "gh")
  let byteDropAgain := receive byteOptions byteAccepted.subscription (msg "i")
  let atomicOptions := opts 4 .dropOldest (some 6)
  let atomicFilled := receiveAll atomicOptions (sub "5")
    [msg "ab", msg "cd", msg "ef"]
  let atomicFirst := receive atomicOptions atomicFilled.subscription (msg "ghi")
  let atomicSecond := receive atomicOptions atomicFirst.subscription (msg "jkl")
  let atomicAfterDeliver := deliver atomicOptions atomicSecond.subscription
  let replaceFirst := receive atomicOptions atomicFilled.subscription (msg "g")
  let c4Options := opts 4 .dropOldest (some 6)
  let c4Filled := receiveAll c4Options (sub "5") [msg "ab", msg "cd", msg "ef"]
  let c4Drop := receive c4Options c4Filled.subscription (msg "ghi")
  let c4Replace := receive c4Options c4Drop.subscription (msg "gh")
  let c4Deliver := deliver c4Options c4Replace.subscription
  let c5Options := opts 5 .dropOldest (some 6)
  let c5Filled := receiveAll c5Options (sub "5") [msg "ab", msg "cd", msg "ef"]
  let c5Drop := receive c5Options c5Filled.subscription (msg "ghi")
  let c5Zero := receive c5Options c5Drop.subscription (msg "")
  let c5Replace := receive c5Options c5Zero.subscription (msg "gh")
  let c5Deliver := deliver c5Options c5Replace.subscription
  let zeroHeadOptions := opts 5 .dropNewest (some 4)
  let zeroHead : Subscription :=
    { sid := "5", subject := "orders.created"
      queue := [msg "", msg "ab", msg "cd"]
      received := 3, slowConsumerArmed := false }
  let zeroHeadDeliver := deliver zeroHeadOptions zeroHead
  check name
    (slowConsumerCount filled.events == 0
      && firstDrop.events == [.slowConsumer "5"]
      && slowConsumerCount firstDrop.events == 1
      && secondDrop.events == []
      && slowConsumerCount secondDrop.events == 0
      && firstDrop.subscription.slowConsumerArmed == false
      && afterDeliver.subscription.slowConsumerArmed == true
      && acceptedAgain.events == []
      && dropAgain.events == [.slowConsumer "5"]
      && slowConsumerCount dropAgain.events == 1
      && firstDrop.subscription.dropped == 1
      && secondDrop.subscription.dropped == 2
      && dropAgain.subscription.dropped == 3
      && byteFilled.subscription.queue.length == 2
      && byteFilled.subscription.queue.length < byteOptions.queueCapacity
      && byteFilled.subscription.queueBytes == 4
      && byteFirst.subscription.queue == [msg "ab", msg "cd"]
      && byteFirst.subscription.received == 3
      && byteFirst.subscription.dropped == 1
      && byteFirst.events == [.slowConsumer "5"]
      && byteFirst.subscription.slowConsumerArmed == false
      && byteSecond.events == []
      && byteSecond.subscription.slowConsumerArmed == false
      && byteSecond.subscription.dropped == 2
      && byteAfterDeliver.subscription.slowConsumerArmed == true
      && byteAfterDeliver.subscription.queue == [msg "cd"]
      && byteAfterDeliver.subscription.delivered == 1
      && byteAccepted.events == []
      && byteAccepted.subscription.queue == [msg "cd", msg "gh"]
      && byteDropAgain.events == [.slowConsumer "5"]
      && slowConsumerCount byteDropAgain.events == 1
      && byteDropAgain.subscription.dropped == 3
      && atomicFilled.subscription.queue.length == 3
      && atomicFilled.subscription.queue.length < atomicOptions.queueCapacity
      && atomicFilled.subscription.queueBytes == 6
      && atomicFirst.subscription.queue == [msg "ab", msg "cd", msg "ef"]
      && atomicFirst.subscription.received == 4
      && atomicFirst.subscription.dropped == 1
      && atomicFirst.accepted == none
      && atomicFirst.events == [.slowConsumer "5"]
      && atomicFirst.subscription.slowConsumerArmed == false
      && atomicSecond.events == []
      && atomicSecond.subscription.queue == [msg "ab", msg "cd", msg "ef"]
      && atomicSecond.subscription.received == 5
      && atomicSecond.subscription.slowConsumerArmed == false
      && atomicSecond.subscription.dropped == 2
      && atomicAfterDeliver.subscription.slowConsumerArmed == true
      && atomicAfterDeliver.subscription.queue == [msg "cd", msg "ef"]
      && atomicAfterDeliver.subscription.delivered == 1
      && replaceFirst.subscription.queue == [msg "cd", msg "ef", msg "g"]
      && replaceFirst.accepted == some (msg "g")
      && replaceFirst.subscription.received == 4
      && replaceFirst.subscription.dropped == 1
      && replaceFirst.subscription.delivered == 0
      && replaceFirst.events == [.slowConsumer "5"]
      && replaceFirst.subscription.slowConsumerArmed == true
      && filled.subscription.slowConsumerArmed == true
      && c4Filled.subscription.slowConsumerArmed == true
      && c4Drop.events == [.slowConsumer "5"]
      && c4Drop.subscription.queue == [msg "ab", msg "cd", msg "ef"]
      && c4Drop.subscription.dropped == 1
      && c4Replace.accepted == some (msg "gh")
      && c4Replace.subscription.queue == [msg "cd", msg "ef", msg "gh"]
      && c4Replace.events == []
      && c4Replace.subscription.dropped == 2
      && c4Replace.subscription.slowConsumerArmed == false
      && c4Deliver.subscription.queue == [msg "ef", msg "gh"]
      && c4Deliver.subscription.delivered == 1
      && c4Deliver.subscription.slowConsumerArmed == true
      && c5Filled.subscription.slowConsumerArmed == true
      && c5Drop.events == [.slowConsumer "5"]
      && c5Drop.subscription.slowConsumerArmed == false
      && c5Zero.accepted == some (msg "")
      && c5Zero.subscription.queue == [msg "ab", msg "cd", msg "ef", msg ""]
      && c5Zero.events == []
      && c5Zero.subscription.dropped == 1
      && c5Zero.subscription.slowConsumerArmed == false
      && c5Replace.accepted == some (msg "gh")
      && c5Replace.subscription.queue == [msg "cd", msg "ef", msg "", msg "gh"]
      && c5Replace.events == []
      && c5Replace.subscription.dropped == 2
      && c5Replace.subscription.slowConsumerArmed == false
      && c5Deliver.subscription.queue == [msg "ef", msg "", msg "gh"]
      && c5Deliver.subscription.delivered == 1
      && c5Deliver.subscription.slowConsumerArmed == true
      && zeroHeadDeliver.subscription.queue == [msg "ab", msg "cd"]
      && zeroHeadDeliver.subscription.delivered == 1
      && zeroHeadDeliver.subscription.slowConsumerArmed == false)

/-- Per-subscription delivery is FIFO: three queued messages come back in the
order they arrived.  Closing with messages still queued delivers none of them,
while the same queue without the close is the affirmative control that the
delivery assertion is sensitive. -/
def fifoAndClosed : IO Result :=
  let name := "deliveries are FIFO per subscription and a closed subscription delivers none"
  let options := opts 3 .dropNewest
  let queued := receiveAll options (sub "6") [msg "a", msg "b", msg "c"]
  let delivered := run options queued.subscription [.deliver, .deliver, .deliver]
  let closedState :=
    (receiveAll options (sub "7") [msg "a", msg "b"]).subscription.close
  let closedDelivery := deliver options closedState
  let openControl := deliver options
    (receiveAll options (sub "8") [msg "a", msg "b"]).subscription
  check name
    (delivered.delivered == [msg "a", msg "b", msg "c"]
      && queued.accepted == [msg "a", msg "b", msg "c"]
      && delivered.delivered.isSublist queued.accepted
      && closedState.queue == [msg "a", msg "b"]
      && closedDelivery.delivered == none
      && closedDelivery.subscription.queue == [msg "a", msg "b"]
      && (run options closedState [.deliver, .deliver]).delivered == []
      && openControl.delivered == some (msg "a"))

/-- Every queue check in this module. -/
def run : IO (List Result) :=
  [ defaultsAndZeroCapacity
  , exactDropPolicies
  , byteCapBoundary
  , blockSuspendsAndResumes
  , slowConsumerEdge
  , fifoAndClosed
  ].mapM id

end NatsTest.Client.Queue
