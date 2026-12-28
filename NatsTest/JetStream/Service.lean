/-
  Checks for `Nats.JetStream.Service`: the grouped push route and its
  settlement of delivered work.

  Each check drives the public `Service.run` against injected `Push.Ops`, so
  the transport is a scripted subscription rather than a broker.  The fake
  transport keeps one ordered record of the operations the binding asked of it
  — the queue-aware subscription with the subject and group the spec's
  delivery names, the interest flush, and the deliveries read — and a second
  record of every settlement it accepted.  The records are separate because the
  reads are made by the runtime's reading loop while settlements are published
  by handler tasks under the coordinator mutex; the settlement record is
  therefore appended one at a time.

  The grouped run's spec names `deliverGroup := some "workers"` and
  `ack_policy := .explicit`, and its two deliveries carry distinct
  acknowledgement replies.  The check requires one queue-aware subscription
  carrying that group, one interest flush, both deliveries read, and exactly
  one `+ACK` settlement on each delivery's own reply subject.  The settlements
  are compared as a multiset — length equality plus one occurrence of each
  expected pair — because an unbounded push run publishes settlements in
  handler-completion order, which is not part of what this route promises.

  The no-group run is the control for the grouped run: the same binding,
  differing only in the spec's group, must subscribe with no group and still
  settle each work once.  A transport that records a constant group, or a
  binding that drops the group, therefore fails one of the two runs.

  The working run uses the grouped explicit-ack spec over one delivery whose
  handler answers `.working`, and requires exactly one working settlement on
  that delivery's own reply and no terminal `.ack` or `.term` for it: the
  binding forwards the runtime's working acknowledgement instead of settling
  the work.

  The refusal runs bind a grouped spec with each non-explicit acknowledgement
  policy — `.all`, `.none` and `.flowControl` — and require the exact
  `invalidConfiguration` failure before the transport is called: no
  subscription, interest flush, delivery read or settlement.

  The ungrouped `.none` checks compare an explicit control, which settles the
  addressed delivery after publishing its result, with a `.none` binding whose
  handler runs and whose result is still published but is settled not at all;
  a second `.none` run delivers a message with no reply subject and requires
  the handler to run without a missing-address failure.  A push `.none` binding
  with a finite `maxAckPending` is refused before any transport call, a push
  `.flowControl` binding is refused before any transport call, an ungrouped
  `.all` push binding with a finite `maxAckPending` is refused before any
  transport call, and an ungrouped `.all` push binding with no pending bound
  settles its delivery `+ACK`.  A pull binding whose acknowledgement policy is
  `.all`, `.none` or `.flowControl` is refused before any fetch, while an
  explicit pull control reaches the fetch operation.

  The working checks cover the exposed and refused cases: an ungrouped `.all`
  push binding over two works whose first handler decides `.working` and whose
  second decides `.ack` publishes exactly one working settlement on the first
  work's reply and withholds the later cumulative acknowledgement, while an
  ungrouped `.none` push binding whose handler returns `.working` through
  either `.settle` or `.answer` returns `.error (.unsupportedOutcome .working)`
  with one handler invocation, no result publication and no settlement.  The
  grouped explicit working check remains the control publishing `+WPI` on its
  own reply.

  The delivery-policy validation check runs `Policy.run` over scripted
  bindings: an explicit control reaches the transport and settles its delivery
  `+ACK`, each non-explicit binding is refused before any transport call with
  the exact `invalidConfiguration` message for the acknowledgement policy, and
  the capacity and attempt-bound checks precede that refusal.
-/
import Nats.JetStream.Service
import Nats.JetStream.Service.Policy
import NatsTest.Harness

namespace NatsTest.JetStream.Service

open NatsTest
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime

/-- The subject the consumer's server delivers to. -/
private def deliverySubject : String := "deliveries.ORDERS.C"

/-- The queue group the grouped run's consumer names. -/
private def workerGroup : String := "workers"

/-- The version-1 acknowledgement subject naming `address`:

`$JS.ACK.<stream>.<consumer>.<delivery>.<streamSeq>.<consumerSeq>
.<timestamp>.<pending>`. -/
private def acknowledgementSubject (address : AckAddress) : String :=
  String.intercalate "."
    [ "$JS", "ACK", address.stream, address.consumer
    , toString address.delivery, toString address.streamSeq
    , toString address.consumerSeq, toString address.timestamp
    , toString address.pending ]

/-- The acknowledgement address one delivered work carries. -/
private def scriptedAddress (streamSeq consumerSeq : Nat) : AckAddress :=
  { stream := "ORDERS"
    consumer := "C"
    delivery := 1
    streamSeq := streamSeq
    consumerSeq := consumerSeq
    timestamp := 1700000000000000000 + streamSeq
    pending := 9 }

/-- The work `address` names, delivered on the consumer's delivery subject and
answered on that address's reply. -/
private def deliveredWork (address : AckAddress) : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := some (viewOfString (acknowledgementSubject address))
    payload := viewOfString s!"work:{address.streamSeq}" }

/-- A consumer configuration with `ackPolicy`, a bounded redelivery count and
no pending bound. -/
private def deliveryWithPolicy (ackPolicy : AckPolicy) : Delivery.Config :=
  { ackPolicy := ackPolicy
    ackWait := 30
    maxDeliver := some 3
    maxAckPending := none }

/-- The consumer configuration both runs use: explicit acknowledgement with a
bounded redelivery count and no pending bound. -/
private def explicitDelivery : Delivery.Config :=
  deliveryWithPolicy .explicit

/-- One scripted run's records: the deliveries still to read, the
queue-aware subscriptions, the interest flushes, the deliveries read, and the
settlements the transport accepted. -/
private structure Script where
  /-- The deliveries the subscription still yields, in order. -/
  remaining : IO.Ref (List Nats.Msg)
  /-- Every queue-aware subscription, as the subject and group it named. -/
  subscriptions : IO.Ref (List (String × Option String))
  /-- Every interest flush's limit. -/
  flushes : IO.Ref (List Nat)
  /-- Every delivery the reading loop took off the subscription. -/
  reads : IO.Ref (List Nats.Msg)
  /-- Every settlement the transport accepted, with the reply subject it
  published on. -/
  settlements : IO.Ref (List (String × Delivery.Settlement))

/-- A script that yields `deliveries`, in order. -/
private def newScript (deliveries : List Nats.Msg) : IO Script := do
  let remaining ← IO.mkRef deliveries
  let subscriptions ← IO.mkRef ([] : List (String × Option String))
  let flushes ← IO.mkRef ([] : List Nat)
  let reads ← IO.mkRef ([] : List Nats.Msg)
  let settlements ← IO.mkRef ([] : List (String × Delivery.Settlement))
  pure
    { remaining := remaining
      subscriptions := subscriptions
      flushes := flushes
      reads := reads
      settlements := settlements }

/-- The scripted transport.  `subscribeWithQueue` records the exact subject
and group the push runtime forwarded, so a binding that drops or replaces the
spec's group is visible in the record; `subscribe` records a subscription that
named no group, so a transport route bypassing the queue-aware operation is
visible too.  `settle` records the settlement under the runtime's coordinator
mutex, which serializes the handler tasks that publish it. -/
private def scriptOps (script : Script) : Push.Ops Unit Unit String :=
  { subscribe := fun _ subject => do
      script.subscriptions.modify
        (fun entries => entries ++ [(subject, none)])
      pure (.ok ())
    subscribeWithQueue := fun _ subject group => do
      script.subscriptions.modify
        (fun entries => entries ++ [(subject, group)])
      pure (.ok ())
    unsubscribe := fun _ _ => pure (.ok ())
    next := fun _ => do
      let remaining ← script.remaining.get
      match remaining with
      | [] => pure none
      | message :: rest =>
        script.remaining.set rest
        script.reads.modify (fun messages => messages ++ [message])
        pure (some message)
    settle := fun _ reply settlement => do
      script.settlements.modify
        (fun entries => entries ++ [(reply, settlement)])
      pure (.ok ())
    nowMs := pure 0
    flush := fun _ milliseconds => do
      script.flushes.modify (fun entries => entries ++ [milliseconds])
      pure (.ok ())
    errorMessage := id }

/-- How many times `target` occurs in `items`, so each work's settlement can
be counted rather than assumed from the list's length. -/
private def countOf [BEq α] (target : α) (items : List α) : Nat :=
  items.foldl
    (fun count item => if item == target then count + 1 else count) 0

/-- One scripted run's observations: whether its assertions held and, in
words, what the run produced. -/
private structure Observation where
  /-- Whether the run's assertions held. -/
  ok : Bool
  /-- What the run produced, for the check's failure summary. -/
  detail : String

/-- Report one scripted run as a check; a scaffold failure is the check's own
failure rather than an aborted module. -/
private def attempt (name : String) (observation : IO Observation) : IO Result := do
  try
    let observed ← observation
    check name observed.ok observed.detail
  catch error =>
    check name false s!"the scenario could not run: {error}"

/-- Run one grouped or ungrouped explicit-ack binding over two deliveries.

The binding's spec differs between runs only in `deliverGroup`; its mode is an
unbounded push over the scripted transport, and its handler settles every work
it receives with `.ack`.  A run must subscribe once with the spec's subject and
group, flush the interest once, read both deliveries, settle each delivery's
reply exactly once with `+ACK`, and end `.closed`. -/
private def runCase (group : Option String) : IO Observation := do
  let first := scriptedAddress 7 1
  let second := scriptedAddress 8 2
  let firstReply := acknowledgementSubject first
  let secondReply := acknowledgementSubject second
  let deliveries := [deliveredWork first, deliveredWork second]
  let script ← newScript deliveries
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := explicitDelivery
          deliverSubject := some deliverySubject
          deliverGroup := group }
      mode := .push (scriptOps script) none
      handler := fun _ _ => pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let expectedSubscriptions := [(deliverySubject, group)]
  let expectedSettlements : List (String × Delivery.Settlement) :=
    [(firstReply, .ack), (secondReply, .ack)]
  let settledOnce :=
    settlements.length == expectedSettlements.length &&
      expectedSettlements.all (fun entry => countOf entry settlements == 1)
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == expectedSubscriptions &&
          flushes == [5000] &&
          reads == deliveries &&
          settledOnce && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- A grouped explicit-ack push binding subscribes with the spec's deliver
group and publishes exactly one terminal settlement for each delivered work.

Both deliveries are read and settled `+ACK` on their own acknowledgement
replies; a second settlement for either work, a settlement on another work's
reply, or a subscription that does not carry `workers` fails the check. -/
def settlesEachWorkOnce : IO Result := do
  let name :=
    "a grouped explicit-ack service subscribes with its deliver group and \
     settles each delivered work once"
  attempt name (runCase (some workerGroup))

/-- The no-group control: a spec that names no deliver group is forwarded as
no group, and each delivered work is still settled exactly once.

The observation depends only on the spec's group, which differs from the
grouped run, so a constant group in the transport or a dropped group in the
binding cannot satisfy both runs. -/
def forwardsNoGroupWithoutAName : IO Result := do
  let name :=
    "a service whose spec names no deliver group subscribes with no group and \
     still settles each delivered work once"
  attempt name (runCase none)

/-- Run one grouped explicit-ack binding whose handler keeps its delivery
pending, over one delivered work.

The binding's spec names the worker group and explicit acknowledgement, its
mode is an unbounded push over the scripted transport, and its handler answers
`.working`.  A run must subscribe once with the spec's subject and group, flush
the interest once, read the delivery, publish exactly one working settlement on
that delivery's own reply and no terminal settlement for it, and end
`.closed`. -/
private def runWorkingCase : IO Observation := do
  let address := scriptedAddress 7 1
  let reply := acknowledgementSubject address
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := explicitDelivery
          deliverSubject := some deliverySubject
          deliverGroup := some workerGroup }
      mode := .push (scriptOps script) none
      handler := fun _ _ => pure (.settle .working)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let expectedSettlements : List (String × Delivery.Settlement) :=
    [(reply, .working 0)]
  let settledOnce := settlements == expectedSettlements
  let noTerminal :=
    settlements.all fun entry =>
      match entry.2 with
      | .ack => false
      | .term => false
      | _ => true
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, some workerGroup)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          settledOnce && noTerminal && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- A delivery with no reply subject: nothing can be settled for it. -/
private def unaddressedWork : Nats.Msg :=
  { subject := viewOfString deliverySubject
    reply := none
    payload := viewOfString "work:no-reply" }

/-- A consumer configuration with `ackPolicy` and a finite `maxAckPending`. -/
private def deliveryWithPending (ackPolicy : AckPolicy)
    (maxAckPending : Option Nat) : Delivery.Config :=
  { deliveryWithPolicy ackPolicy with maxAckPending := maxAckPending }

/-- Run one bound push service over one addressed delivery whose handler
publishes a result and settles `.ack`.

The explicit run must settle the delivery `+ACK` on its own reply after the
result publication, and the `.none` run must dispatch to the handler and
publish the result without any settlement.  Both runs subscribe with no group
and flush once. -/
private def runPushPolicyCase (ackPolicy : AckPolicy) : IO Observation := do
  let address := scriptedAddress 7 1
  let reply := acknowledgementSubject address
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let published ← IO.mkRef ([] : List String)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy ackPolicy
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.answer "results.inbox" "ok".toUTF8 .ack)
      publish := fun _ inbox _body => do
        published.modify (fun entries => entries ++ [inbox])
        pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let publishedInboxes ← published.get
  let expectedSettlements : List (String × Delivery.Settlement) :=
    match ackPolicy with
    | .explicit => [(reply, .ack)]
    | _ => []
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          handledMessages == [delivery] &&
          publishedInboxes == ["results.inbox"] &&
          settlements == expectedSettlements && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, published \
           {repr publishedInboxes}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- Run one ungrouped `.none` push binding over a delivery with no reply
subject.

The handler must run and the run must end `.closed` with no settlement and no
missing-address failure, because dispatch alone settles nothing under
`.none`. -/
private def runPushNoneUnaddressedCase : IO Observation := do
  let delivery := unaddressedWork
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy .none
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          handledMessages == [delivery] &&
          settlements.isEmpty && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, settlements \
           {repr settlements}, outcome {repr outcome}" }

/-- Run one ungrouped `.none` push binding whose consumer declares a finite
`maxAckPending`.

A run must return the exact `invalidConfiguration` failure before any
transport call, with no subscription, flush, read, handler or settlement. -/
private def runPushNoneMaxAckPendingRefusal : IO Observation := do
  let address := scriptedAddress 7 1
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPending .none (some 10)
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let expected : Nats.JetStream.Service.Failure String :=
    .invalidConfiguration
      "an ack_policy none push service cannot declare maxAckPending"
  let refused :=
    match outcome with
    | .error failure => failure == expected
    | .ok _ => false
  pure
    { ok :=
        subscriptions.isEmpty && flushes.isEmpty && reads.isEmpty &&
          handledMessages.isEmpty && settlements.isEmpty && refused
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, settlements \
           {repr settlements}, outcome {repr outcome}" }

/-- Run one pull binding whose acknowledgement policy is `ackPolicy`.

The scripted pull transport records each fetch attempt and refuses it, so a
`.none` run must be refused as `invalidConfiguration` with no fetch, while an
explicit control must pass validation and reach the fetch, reporting the
transport refusal. -/
private def runPullPolicyCase (ackPolicy : AckPolicy) : IO Observation := do
  let fetches ← IO.mkRef (0 : Nat)
  let ops : Pull.Ops Unit String :=
    { fetch := fun _ _ _ => do
        fetches.modify (fun count => count + 1)
        pure (.error "reached fetch")
      settle := fun _ _ _ => pure (.ok ())
      nowMs := pure 0
      ended := fun _ => pure none }
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy ackPolicy
          deliverSubject := some deliverySubject }
      mode := .pull ops 1 1000
      handler := fun _ _ => pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let fetchCount ← fetches.get
  match ackPolicy with
  | .explicit =>
    let expected : Nats.JetStream.Service.Failure String :=
      .pull (.transport "reached fetch")
    let reached :=
      match outcome with
      | .error failure => failure == expected
      | .ok _ => false
    pure
      { ok := fetchCount == 1 && reached
        detail := s!"fetches {fetchCount}, outcome {repr outcome}" }
  | _ =>
    let expected : Nats.JetStream.Service.Failure String :=
      .invalidConfiguration "pull mode requires explicit acknowledgement"
    let refused :=
      match outcome with
      | .error failure => failure == expected
      | .ok _ => false
    pure
      { ok := fetchCount == 0 && refused
        detail := s!"fetches {fetchCount}, outcome {repr outcome}" }

/-- Run one grouped binding whose acknowledgement policy is not `.explicit`
over one scripted delivery.

The binding's mode is an unbounded push over the scripted transport, and its
handler settles every delivery with `.ack`.  A run must return the exact
`invalidConfiguration` failure for the grouped non-explicit policy without any
transport call or settlement: no queue-aware subscription, no interest flush,
no delivery read, and no settlement. -/
private def runGroupedRefusalCase (ackPolicy : AckPolicy) : IO Observation := do
  let address := scriptedAddress 7 1
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy ackPolicy
          deliverSubject := some deliverySubject
          deliverGroup := some workerGroup }
      mode := .push (scriptOps script) none
      handler := fun _ _ => pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let expected : Nats.JetStream.Service.Failure String :=
    .invalidConfiguration "a grouped service requires explicit acknowledgement"
  let refused :=
    match outcome with
    | .error failure => failure == expected
    | .ok _ => false
  pure
    { ok :=
        subscriptions.isEmpty && flushes.isEmpty && reads.isEmpty &&
          settlements.isEmpty && refused
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- A grouped explicit-ack service forwards a handler's `.working` outcome as
one working settlement on the delivered work's own acknowledgement reply,
without converting it to a terminal `.ack` or `.term`.

The run reads exactly the one delivery, and a settlement on another reply, a
second settlement for the same work, or any terminal settlement fails the
check. -/
def forwardsWorkingOnItsOwnReply : IO Result := do
  let name :=
    "a grouped explicit-ack service forwards a working outcome as one working \
     settlement on its own reply"
  attempt name runWorkingCase

/-- A grouped service refuses the cumulative all acknowledgement policy before
any transport call. -/
def refusesGroupedAll : IO Result := do
  let name :=
    "a grouped service refuses the all acknowledgement policy before any \
     transport call"
  attempt name (runGroupedRefusalCase .all)

/-- A grouped service refuses the none acknowledgement policy before any
transport call. -/
def refusesGroupedNone : IO Result := do
  let name :=
    "a grouped service refuses the none acknowledgement policy before any \
     transport call"
  attempt name (runGroupedRefusalCase .none)

/-- A grouped service refuses the flow-control acknowledgement policy before
any transport call. -/
def refusesGroupedFlowControl : IO Result := do
  let name :=
    "a grouped service refuses the flow-control acknowledgement policy before \
     any transport call"
  attempt name (runGroupedRefusalCase .flowControl)

/-- An ungrouped push service with explicit acknowledgement publishes its
result and settles the delivered work `+ACK`, while a `.none` service with no
finite `maxAckPending` dispatches the work and publishes the result without any
settlement. -/
def noneDispatchesWithoutSettlement : IO Result := do
  let name :=
    "an explicit push service publishes its result and settles +ACK, while a \
     none push service dispatches and publishes its result without settlement"
  attempt name do
    let explicit ← runPushPolicyCase .explicit
    let none ← runPushPolicyCase .none
    pure
      { ok := explicit.ok && none.ok
        detail := s!"explicit: {explicit.detail}; none: {none.detail}" }

/-- A `.none` push service dispatches a delivery with no reply subject to its
handler and ends cleanly, without a settlement or a missing-address failure. -/
def noneAcceptsUnaddressedDelivery : IO Result := do
  let name :=
    "a none push service dispatches a delivery without a reply subject \
     without settling or reporting a missing address"
  attempt name runPushNoneUnaddressedCase

/-- An ungrouped `.none` push service that declares a finite `maxAckPending` is
refused before any transport call. -/
def refusesNoneWithMaxAckPending : IO Result := do
  let name :=
    "an ungrouped none push service that declares maxAckPending is refused \
     before any transport call"
  attempt name runPushNoneMaxAckPendingRefusal

/-- A push service refuses a flow-control acknowledgement binding or an
ungrouped `.all` binding that declares a finite `maxAckPending` before any
transport call. -/
private def runPushConfigurationRefusal (ackPolicy : AckPolicy)
    (maxAckPending : Option Nat) (expectedMessage : String) : IO Observation := do
  let address := scriptedAddress 7 1
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPending ackPolicy maxAckPending
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let expected : Nats.JetStream.Service.Failure String :=
    .invalidConfiguration expectedMessage
  let refused :=
    match outcome with
    | .error failure => failure == expected
    | .ok _ => false
  pure
    { ok :=
        subscriptions.isEmpty && flushes.isEmpty && reads.isEmpty &&
          handledMessages.isEmpty && settlements.isEmpty && refused
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, settlements \
           {repr settlements}, outcome {repr outcome}" }

/-- A push service refuses the flow-control acknowledgement policy before any
transport call. -/
def refusesPushFlowControl : IO Result := do
  let name :=
    "a push service refuses the flow-control acknowledgement policy before \
     any transport call"
  attempt name
    (runPushConfigurationRefusal .flowControl none
      "flow_control acknowledgement is not supported by the service binding")

/-- An ungrouped `.all` push service that declares a finite `maxAckPending` is
refused before any transport call. -/
def refusesPushAllWithMaxAckPending : IO Result := do
  let name :=
    "an ungrouped all push service that declares maxAckPending is refused \
     before any transport call"
  attempt name
    (runPushConfigurationRefusal .all (some 10)
      "a cumulative acknowledgement policy requires maxAckPending none")

/-- Run one ungrouped push binding with cumulative acknowledgment over one
delivery whose handler settles `.ack`.

The binding must pass validation, subscribe with no group, flush once, read
the delivery, publish exactly one `+ACK` on that delivery's own reply, and end
`.closed`. -/
private def runPushAllCase : IO Observation := do
  let address := scriptedAddress 7 1
  let reply := acknowledgementSubject address
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy .all
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun _ _ => pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          settlements == [(reply, .ack)] && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- An ungrouped push service with cumulative acknowledgement passes
configuration validation and settles a delivery `+ACK` on its own reply. -/
def pushAllSettlesCumulatively : IO Result := do
  let name :=
    "an ungrouped all push service settles its delivery +ACK on its own reply"
  attempt name runPushAllCase

/-- A pull service refuses a non-explicit consumer (`.all`, `.none` or
`.flowControl`) before any fetch, while an explicit pull control reaches the
fetch operation. -/
def pullNonExplicitRefusedBeforeFetch : IO Result := do
  let name :=
    "a pull service refuses a non-explicit consumer (all, none or \
     flow-control) before fetching, while an explicit pull consumer reaches \
     fetch"
  attempt name do
    let none ← runPullPolicyCase .none
    let all ← runPullPolicyCase .all
    let flowControl ← runPullPolicyCase .flowControl
    let explicit ← runPullPolicyCase .explicit
    pure
      { ok := none.ok && all.ok && flowControl.ok && explicit.ok
        detail :=
          s!"none: {none.detail}; all: {all.detail}; flow-control: \
             {flowControl.detail}; explicit: {explicit.detail}" }

/-- Run one ungrouped `.all` push binding over two deliveries: the handler
decides `.working` for the first work and `.ack` for the second.

The working settlement must publish on the first work's own reply, and the
later cumulative acknowledgement must stay withheld because the first sequence
remains nonterminal in the completion frontier.  The run must subscribe with no
group, flush once, read both deliveries and end `.closed`. -/
private def runPushAllWorkingCase : IO Observation := do
  let first := scriptedAddress 7 1
  let second := scriptedAddress 8 2
  let firstReply := acknowledgementSubject first
  let secondReply := acknowledgementSubject second
  let deliveries := [deliveredWork first, deliveredWork second]
  let script ← newScript deliveries
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy .all
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun _ address => do
        match address with
        | some parsed =>
          if parsed.streamSeq == first.streamSeq then
            pure (.settle .working)
          else
            pure (.settle .ack)
        | none => pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let expectedSettlements : List (String × Delivery.Settlement) :=
    [(firstReply, .working 0)]
  let withheld := countOf (secondReply, Delivery.Settlement.ack) settlements == 0
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == deliveries &&
          settlements == expectedSettlements && withheld && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- Run one ungrouped `.none` push binding over one delivered work whose
handler returns `reply`.

The handler runs once, no result is published and no settlement accepted, and
the run returns `.error (.unsupportedOutcome .working)`. -/
private def runPushNoneWorkingRefusalCase (reply : Nats.JetStream.Service.Reply) :
    IO Observation := do
  let address := scriptedAddress 7 1
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let published ← IO.mkRef ([] : List String)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy .none
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure reply
      publish := fun _ inbox _body => do
        published.modify (fun entries => entries ++ [inbox])
        pure (.ok ()) }
  let outcome ← Nats.JetStream.Service.run binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let publishedInboxes ← published.get
  let expected : Nats.JetStream.Service.Failure String :=
    .unsupportedOutcome .working
  let refused :=
    match outcome with
    | .error failure => failure == expected
    | .ok _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          handledMessages == [delivery] &&
          publishedInboxes.isEmpty &&
          settlements.isEmpty && refused
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, published \
           {repr publishedInboxes}, settlements {repr settlements}, \
           outcome {repr outcome}" }

/-- An ungrouped `.all` push service publishes a working outcome as one
working settlement on its own reply and withholds a later cumulative
acknowledgement behind the nonterminal sequence. -/
def allExposesWorkingAndWithholdsLaterAck : IO Result := do
  let name :=
    "an ungrouped all push service publishes a working outcome on its own \
     reply and withholds a later cumulative acknowledgement until the working \
     sequence is terminal"
  attempt name runPushAllWorkingCase

/-- An ungrouped `.none` push service refuses a handler's `.working` outcome
through both `.settle` and `.answer` before publishing any result or
settlement, with the handler invoked once. -/
def noneRefusesWorking : IO Result := do
  let name :=
    "an ungrouped none push service refuses a working outcome through settle \
     and answer before any result or settlement publication"
  attempt name do
    let settled ← runPushNoneWorkingRefusalCase (.settle .working)
    let answered ←
      runPushNoneWorkingRefusalCase
        (.answer "results.inbox" "ok".toUTF8 .working)
    pure
      { ok := settled.ok && answered.ok
        detail := s!"settle: {settled.detail}; answer: {answered.detail}" }

/-- Run the scripted delivery-policy explicit control: one addressed delivery
over the scripted transport whose handler settles `.ack`.

The policy must pass validation, subscribe with no group, flush once, read the
delivery, invoke the handler once, settle `+ACK` on its own reply and end
`.closed`. -/
private def runPolicyExplicitCase : IO Observation := do
  let address := scriptedAddress 7 1
  let reply := acknowledgementSubject address
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := explicitDelivery
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let policy ← Nats.JetStream.Service.Policy.new
    { capacity := 4
      maxAttempts := 3
      delayMs := 0
      key := fun _ => none
      deadLetter := "policy.dlq" }
  let outcome ← Nats.JetStream.Service.Policy.run policy binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let completed :=
    match outcome with
    | .ok .closed => true
    | _ => false
  pure
    { ok :=
        subscriptions == [(deliverySubject, none)] &&
          flushes == [5000] &&
          reads == [delivery] &&
          handledMessages == [delivery] &&
          settlements == [(reply, .ack)] && completed
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, settlements \
           {repr settlements}, outcome {repr outcome}" }

/-- Run one scripted delivery-policy refusal case and require no transport
call, no handler invocation and no settlement beside the exact failure. -/
private def runPolicyRefusalCase (ackPolicy : AckPolicy) (capacity maxAttempts : Nat)
    (expectedMessage : String) : IO Observation := do
  let address := scriptedAddress 7 1
  let delivery := deliveredWork address
  let script ← newScript [delivery]
  let handled ← IO.mkRef ([] : List Nats.Msg)
  let binding : Nats.JetStream.Service.Binding Unit Unit String :=
    { spec :=
        { delivery := deliveryWithPolicy ackPolicy
          deliverSubject := some deliverySubject }
      mode := .push (scriptOps script) none
      handler := fun message _ => do
        handled.modify (fun messages => messages ++ [message])
        pure (.settle .ack)
      publish := fun _ _ _ => pure (.ok ()) }
  let policy ← Nats.JetStream.Service.Policy.new
    { capacity := capacity
      maxAttempts := maxAttempts
      delayMs := 0
      key := fun _ => none
      deadLetter := "policy.dlq" }
  let outcome ← Nats.JetStream.Service.Policy.run policy binding ()
  let subscriptions ← script.subscriptions.get
  let flushes ← script.flushes.get
  let reads ← script.reads.get
  let settlements ← script.settlements.get
  let handledMessages ← handled.get
  let expected : Nats.JetStream.Service.Failure String :=
    .invalidConfiguration expectedMessage
  let refused :=
    match outcome with
    | .error failure => failure == expected
    | .ok _ => false
  pure
    { ok :=
        subscriptions.isEmpty && flushes.isEmpty && reads.isEmpty &&
          handledMessages.isEmpty && settlements.isEmpty && refused
      detail :=
        s!"subscriptions {repr subscriptions}, flushes {repr flushes}, \
           reads {repr reads}, handled {repr handledMessages}, settlements \
           {repr settlements}, outcome {repr outcome}" }

/-- The delivery policy refuses each non-explicit acknowledgement binding before
any transport call, while an explicit binding passes validation and settles its
delivery `+ACK`; the capacity and attempt-bound checks precede that refusal. -/
def policyValidatesExplicitBindingFirst : IO Result := do
  let name :=
    "the delivery policy refuses non-explicit acknowledgement bindings before \
     transport, after the capacity and attempt-bound checks, while an explicit \
     binding reaches the transport"
  attempt name do
    let explicit ← runPolicyExplicitCase
    let all ← runPolicyRefusalCase .all 4 3
      "the delivery policy requires explicit acknowledgement"
    let none ← runPolicyRefusalCase .none 4 3
      "the delivery policy requires explicit acknowledgement"
    let flowControl ← runPolicyRefusalCase .flowControl 4 3
      "the delivery policy requires explicit acknowledgement"
    let capacity ← runPolicyRefusalCase .none 0 3
      "the dedupe capacity must be positive"
    let attempts ← runPolicyRefusalCase .none 4 0
      "maxAttempts must be positive"
    pure
      { ok := explicit.ok && all.ok && none.ok && flowControl.ok &&
          capacity.ok && attempts.ok
        detail :=
          s!"explicit: {explicit.detail}; all: {all.detail}; none: \
             {none.detail}; flow-control: {flowControl.detail}; capacity: \
             {capacity.detail}; attempts: {attempts.detail}" }

/-- Every JetStream service check. -/
def run : IO (List Result) := do
  let grouped ← settlesEachWorkOnce
  let control ← forwardsNoGroupWithoutAName
  let working ← forwardsWorkingOnItsOwnReply
  let all ← refusesGroupedAll
  let none ← refusesGroupedNone
  let flowControl ← refusesGroupedFlowControl
  let dispatchOnly ← noneDispatchesWithoutSettlement
  let unaddressed ← noneAcceptsUnaddressedDelivery
  let nonePending ← refusesNoneWithMaxAckPending
  let pushFlowControl ← refusesPushFlowControl
  let pushAllPending ← refusesPushAllWithMaxAckPending
  let pushAll ← pushAllSettlesCumulatively
  let pullNonExplicit ← pullNonExplicitRefusedBeforeFetch
  let allWorking ← allExposesWorkingAndWithholdsLaterAck
  let noneWorking ← noneRefusesWorking
  let policyValidation ← policyValidatesExplicitBindingFirst
  return [grouped, control, working, all, none, flowControl, dispatchOnly,
    unaddressed, nonePending, pushFlowControl, pushAllPending, pushAll,
    pullNonExplicit, allWorking, noneWorking, policyValidation]

end NatsTest.JetStream.Service
