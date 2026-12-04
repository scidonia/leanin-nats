/-
  The client's request tracker.

  A request publishes one message and names one reply inbox for the answer, so
  the tracker holds what that costs: the instances still waiting, the counters
  that make each handle, inbox and subscription id distinct, and nothing else.
  The tracker allocates each instance.  `request` takes the caller's stable
  inbox id, builds the inbox `INBOX.<id>.<counter>` from `Nats.Subject`,
  subscribes to it, publishes the caller's message with that inbox as its reply
  subject, and returns the instance handle it allocated.  An instance's handle
  names it for `timeout`; an answer names it by the exact inbox bytes, which the
  tracker binds to that handle when the instance is begun, or by the
  subscription id the inbox was subscribed under, which still names the
  instance when a broker redelivers the answer on a stored subject.

  A request instance settles once.  Settlement is the effect `.settle` carrying
  the instance's `Except RequestError Msg` outcome, and removing the pending
  instance is the fence: `respond` and `timeout` look the instance up and the
  entry is gone, so an answer that arrives for a settled inbox is discarded and
  a deadline for a settled handle is a no-op.  Every settlement travels with
  exactly one unsubscribe of its inbox.  A settlement that is not the answer is
  `timeout`, or `noResponders` for a status-503 response, or `closed` when the
  client closes: `none` for a clean close, which a drain completion also is, and
  `some cause` when the end carried one.

  The handle, inbox and subscription-id counters only move forward, so no two
  instances ever share a handle, an inbox or a sid, and a settled instance's
  names are never handed out again.  Closing settles every pending instance
  with the close's outcome and unsubscribes each inbox, one settlement and one
  unsubscribe per instance, in request order.

  Nothing here reads a clock or a random source: a deadline is the caller's
  `timeout` event and the inbox id is the caller's.  The module is pure and
  holds no transport.
-/
import Nats.Request
import Nats.Subject

namespace Nats
namespace Client
namespace Request

open Nats
open Nats.Wire

/-! ## Effects -/

/-- A request instance's settlement handed to the caller.

The handle names the instance, the sid is the subscription its inbox was made
under, and the result is the outcome the instance settles as.  Keeping the sid
here is what lets a settlement and the unsubscribe that withdraws its inbox be
matched without a second lookup. -/
structure Settlement where
  /-- The instance handle the tracker allocated for this request. -/
  handle : Nat
  /-- The subscription id of the instance's inbox. -/
  sid : String
  /-- The outcome the instance settles as. -/
  result : RequestResult
  deriving Repr, BEq, Inhabited

/-- What the request layer asks of the transport and the caller, in order.

The values are structured rather than pre-encoded bytes, so a caller compares
a subscription's subject and sid as fields.  `subscribe` and `publish` are the
two commands that begin an instance, `unsubscribe` withdraws its inbox, and
`settle` hands its one outcome to the caller. -/
inductive Effect where
  /-- `SUB <subject> <sid>`: interest in a request's reply inbox. -/
  | subscribe (subject sid : String)
  /-- The request itself: `PUB <subject> <reply> <payload>` without headers,
  `HPUB` with the block. -/
  | publish (subject reply : String) (payload : Bytes)
      (headers : Option Headers.HeaderBlock)
  /-- `UNSUB <sid>`: the inbox is no longer wanted. -/
  | unsubscribe (sid : String)
  /-- One request instance's outcome, handed to the caller. -/
  | settle (settlement : Settlement)
  deriving Repr, BEq, Inhabited

/-! ## State -/

/-- One request instance waiting for its answer.

`handle` is the instance handle the tracker allocated, `inbox` is the reply
subject the answer must arrive on, and `sid` is the subscription that inbox was
made under. -/
structure Pending where
  /-- The instance handle the tracker allocated for this request. -/
  handle : Nat
  /-- The reply inbox the answer arrives on. -/
  inbox : String
  /-- The subscription id the inbox was subscribed under. -/
  sid : String
  deriving Repr, BEq, DecidableEq, Inhabited

/-- The tracker's state.

`pending` is in request order.  `nextHandle`, `nextInbox` and `nextSid`
allocate the instance handle, the reply subject and the subscription id; none
of the counters moves backwards, so two instances share neither a handle, an
inbox nor a sid and a settled instance's names are never handed out again. -/
structure State where
  /-- The request instances waiting for an answer, in request order. -/
  pending : List Pending := []
  /-- The next instance handle to allocate. -/
  nextHandle : Nat := 0
  /-- The counter for the next reply inbox. -/
  nextInbox : Nat := 0
  /-- The subscription id for the next reply inbox. -/
  nextSid : Nat := 1
  deriving Repr, BEq, DecidableEq, Inhabited

/-- The pending instance an answer on `inbox` settles, when there is one. -/
def State.findByInbox (state : State) (inbox : String) : Option Pending :=
  state.pending.find? (fun pending => pending.inbox == inbox)

/-- The pending instance an answer whose subject is a view settles, when there
is one.

An answer's subject is a view of the answer's own frame bytes, so it is compared
by its bytes against each pending inbox's text; the inbox is the text the
tracker built at request time, and the answer must carry exactly those bytes. -/
def State.findByInboxView (state : State) (inbox : View) : Option Pending :=
  state.pending.find? (fun pending => viewEqString inbox pending.inbox)

/-- The pending instance a delivery on `sid` names, when there is one.

The sid is the subscription the instance's inbox was made under, so a delivery
carrying a stored subject rather than the inbox text still names the instance
that bound that subscription. -/
def State.findBySidView (state : State) (sid : View) : Option Pending :=
  state.pending.find? (fun pending => viewEqString sid pending.sid)

/-- The pending instance whose handle is `handle`, when there is one. -/
def State.findByHandle (state : State) (handle : Nat) : Option Pending :=
  state.pending.find? (fun pending => pending.handle == handle)

/-! ## Transitions -/

/-- What beginning a request produced: the instance's handle, the tracker's
next state, and the commands that start the instance. -/
structure Started where
  /-- The instance handle the caller names this request by. -/
  handle : Nat
  /-- The tracker state with the instance recorded as pending. -/
  state : State
  /-- `SUB <inbox> <sid>` then the request's publish, in order. -/
  effects : List Effect

/-- Begin a request instance: allocate its handle, inbox and subscription id,
record it as pending, and emit the commands that start it.

The inbox is `INBOX.<inboxId>.<counter>` and the subscription id is the next
one; every counter advances only here.  `headers` travels with the request's own
publish; it is not stored, because an outgoing block is not part of how the
answer is correlated—the generated inbox is. -/
def request (state : State) (inboxId : String) (subject : String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock := none) : Started :=
  let reply := inbox defaultInboxPrefix inboxId state.nextInbox
  let sid := toString state.nextSid
  let pending : Pending := { handle := state.nextHandle, inbox := reply, sid }
  { handle := state.nextHandle
    state :=
      { state with
        pending := state.pending ++ [pending]
        nextHandle := state.nextHandle + 1
        nextInbox := state.nextInbox + 1
        nextSid := state.nextSid + 1 }
    effects :=
      [.subscribe pending.inbox pending.sid,
       .publish subject pending.inbox payload headers] }

/-- The outcome an answer settles as: a status-503 header means no subscriber
answered on the inbox; every other answer carries the message. -/
def settledResult (msg : Msg) : RequestResult :=
  match msg.headers with
  | some block => if Headers.isNoResponders block then .error .noResponders else .ok msg
  | none => .ok msg

/-- Settle the instance waiting on this answer's inbox, if any.

A settled instance is removed here, which is the fence: a later answer on the
same inbox finds no pending entry.  The settlement is the answer, or
`noResponders` when the answer carries status 503, and it is paired with one
unsubscribe of the inbox. -/
def respond (state : State) (msg : Msg) : State × List Effect :=
  match state.findByInboxView msg.subject with
  | none => (state, [])
  | some pending =>
    ({ state with pending := state.pending.filter (fun other => other.handle != pending.handle) },
     [.settle { handle := pending.handle, sid := pending.sid, result := settledResult msg },
      .unsubscribe pending.sid])

/-- Settle the instance a delivery on this subscription id names, when one is
pending.

A delivery normally names its inbox as the subject, which `respond` matches
exactly.  A broker that stores a request's answer and redelivers it, as JetStream
`MSG.NEXT` does, keeps the stored subject instead, so the subscription id is what
still names the instance: it is the one the inbox was subscribed under.  The
instance is removed here, which is the fence, and the settlement and its
unsubscribe are the pair `respond` emits.  The outcome carries `msg` unchanged,
so the settlement keeps the subject and payload the delivery actually had.  A
subscription id with no pending instance leaves the tracker and the effects
untouched. -/
def respondBySid (state : State) (sid : View) (msg : Msg) :
    Option (State × List Effect) :=
  match state.findBySidView sid with
  | none => none
  | some pending =>
    some
      ({ state with pending := state.pending.filter (fun other => other.handle != pending.handle) },
       [.settle { handle := pending.handle, sid := pending.sid, result := settledResult msg },
        .unsubscribe pending.sid])

/-- Settle the instance named by this handle as timed out, if it is still
pending.

A settled instance is not pending, so a repeated deadline is a no-op.  The
settlement is `timeout` and is paired with one unsubscribe of the instance's
inbox. -/
def timeout (state : State) (handle : Nat) : State × List Effect :=
  match state.findByHandle handle with
  | none => (state, [])
  | some pending =>
    ({ state with pending := state.pending.filter (fun other => other.handle != pending.handle) },
     [.settle { handle := pending.handle, sid := pending.sid, result := .error .timeout },
      .unsubscribe pending.sid])

/-- Settle every pending instance with the close's outcome and withdraw each
inbox.

`none` is a clean close — a drain completion is one — and `some cause` an end
that carries a cause.  One settlement and one unsubscribe per pending instance,
in request order; the pending list is emptied.  An instance that already settled
is not pending, so it is not settled again. -/
def close (state : State) (cause : Option String) : State × List Effect :=
  ({ state with pending := [] },
   state.pending.flatMap (fun pending =>
     [.settle { handle := pending.handle, sid := pending.sid, result := .error (.closed cause) },
      .unsubscribe pending.sid]))

/-! ## Traces -/

/-- One input to the tracker: a request, an answer, a deadline, or a close. -/
inductive Event where
  /-- Begin an instance with the given inbox id, subject and payload. -/
  | request (inboxId : String) (subject : String) (payload : Bytes)
  /-- Begin an instance whose request carries a header block. -/
  | requestWithHeaders (inboxId : String) (subject : String) (payload : Bytes)
      (headers : Headers.HeaderBlock)
  /-- An answer delivered on an instance's inbox. -/
  | respond (msg : Msg)
  /-- The caller's deadline for the instance with this handle elapsed. -/
  | timeout (handle : Nat)
  /-- The client closed, cleanly or with a cause. -/
  | close (cause : Option String)
  deriving Repr, BEq, Inhabited

/-- Apply one event. -/
def step (state : State) : Event → State × List Effect
  | .request inboxId subject payload =>
    let started := request state inboxId subject payload
    (started.state, started.effects)
  | .requestWithHeaders inboxId subject payload headers =>
    let started := request state inboxId subject payload (some headers)
    (started.state, started.effects)
  | .respond msg => respond state msg
  | .timeout handle => timeout state handle
  | .close cause => close state cause

/-- Apply a trace, accumulating each event's effects in order.

The body is an explicit `match` rather than equation arms: in Lean 4.35 a `[]`
equation arm whose result type is a product elaborates its right-hand side
against a function type, and the explicit `match` avoids that. -/
def run (state : State) (trace : List Event) : State × List Effect :=
  match trace with
  | [] => (state, [])
  | event :: rest =>
    let first := step state event
    let later := run first.1 rest
    (later.1, first.2 ++ later.2)

/-! ## Reading an effect list -/

/-- The settlements an effect list carries, in order. -/
def settlementsOf (effects : List Effect) : List Settlement :=
  effects.filterMap (fun effect =>
    match effect with
    | .settle settlement => some settlement
    | _ => none)

/-- The unsubscribed subscription ids an effect list carries, in order. -/
def unsubscribesOf (effects : List Effect) : List String :=
  effects.filterMap (fun effect =>
    match effect with
    | .unsubscribe sid => some sid
    | _ => none)

end Request
end Client
end Nats
