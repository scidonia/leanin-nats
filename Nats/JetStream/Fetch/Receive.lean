/-
  The pull consumer's receive state machine.

  A fetch's reply inbox receives, in order, either delivered messages or status
  headers.  This module owns the counting decision between them: which received
  messages a batch retains, when a status ends the batch, and what an adapter
  hands back as a `Batch`.  It is pure — a received `Msg` or a classified
  `Status` goes in, the next state comes out — and it never reads or writes the
  wire.

  A delivery appends to `State.messages` only while the batch still has room,
  `State.messages.size < FetchRequest.batch`, and no status has ended the batch.
  A delivery past either bound is dropped, so the retained messages never exceed
  the count the caller asked for.  `State.messages` is an `Array`: its size is
  constant-time and an accepted delivery appends in amortized constant time, so
  counting and filling a batch do not re-copy the messages already retained.  A
  message whose header block carries a status is classified as that status
  rather than appended, because a status reply has no message body and would
  otherwise occupy a slot.  An idle heartbeat is nonterminal: it changes
  nothing, so it neither ends the batch nor consumes a slot.  A terminal status
  ends the batch and is recorded; once it is recorded, later deliveries are not
  retained and a later status does not replace it.  No transition changes
  `State.request`, so the bound a batch is held to is the caller's own request
  throughout.

  `State.toBatch` is what a transport adapter returns when it stops reading:
  the retained messages in arrival order, converted once to the `Batch`'s list,
  with the status that ended the batch when one did.
  `Nats.JetStream.Invariants.FetchReceive` proves that every transition
  preserves the batch bound for a state that begins within it.

  <https://docs.nats.io/nats-concepts/jetstream/consumers#pullconsumers>
-/
import Nats.JetStream.Fetch

namespace Nats
namespace JetStream
namespace Fetch
namespace Receive

/-- The receive state of one fetch: the caller's request, the messages retained
so far, and the status that ended the batch when one did. -/
structure State where
  /-- The request this batch answers; no transition changes it. -/
  request : FetchRequest
  /-- The deliveries retained so far, in arrival order; an array, so appending
  and counting do not re-copy the messages already retained. -/
  messages : Array Msg := #[]
  /-- The status that ended the batch, when one did. -/
  status : Option Status := none
  deriving Repr, BEq

/-- The state before the first reply arrives: the request and nothing else. -/
def State.initial (request : FetchRequest) : State :=
  { request }

/-- Whether a terminal status has ended the batch. -/
def State.finished (state : State) : Bool :=
  state.status.isSome

/-- Whether the batch may retain another delivery: its retained count is below
the request's batch. -/
def State.hasRoom (state : State) : Bool :=
  decide (state.messages.size < state.request.batch)

/-- What arrives on a fetch's reply inbox. -/
inductive Event where
  /-- A message arrived; classification decides whether it is a delivery or a
  status. -/
  | delivery (message : Msg)
  /-- A status arrived, already classified by the adapter. -/
  | status (status : Status)
  deriving Repr, BEq

/-- Record a status: a terminal status ends the batch when none has ended it
yet, while an idle heartbeat and a later status change nothing. -/
def recordStatus (state : State) (status : Status) : State :=
  if status.endsBatch && !state.finished then
    { state with status := some status }
  else state

/-- Retain a delivery when the batch is still open and has room, and drop it
otherwise. -/
def acceptDelivery (state : State) (message : Msg) : State :=
  if !state.finished && state.hasRoom then
    { state with messages := state.messages.push message }
  else state

/-- Apply one received message: a status header is recorded as its status, and
an ordinary message is retained while the batch has room. -/
def stepMessage (state : State) (message : Msg) : State :=
  match classify message with
  | .delivery delivered => acceptDelivery state delivered
  | .status status => recordStatus state status

/-- The next state after one event: no component of the request changes. -/
def step (state : State) (event : Event) : State :=
  match event with
  | .delivery message => stepMessage state message
  | .status status => recordStatus state status

/-- The batch this state represents: the retained messages in arrival order,
with the status that ended it when one did. -/
def State.toBatch (state : State) : Batch :=
  { messages := state.messages.toList, status := state.status }

end Receive
end Fetch
end JetStream
end Nats
