/-
  The pure client session.

  A session is one `Nats.Connection` and the state a client keeps above it: the
  subscriptions it made and their bounded delivery queues, the request instances
  still waiting, and the drain/close lifecycle.  Its inputs are the caller's
  commands, the bytes a server sends, and two timers the caller supplies — a
  request deadline and the drain deadline.  Its output is one ordered effect
  list: bytes to send, messages handed to a subscriber, events, request
  settlements, and the close.

  <https://docs.nats.io/nats-concepts/core-nats/reqreply>
  <https://docs.nats.io/using-nats/developer/connecting/drain>

  The model reads no clock, opens no socket and starts no thread.  A deadline is
  an input, not a timer, and an inbox id is the caller's, not a random source.

  ## What reaches the caller, and when

  A message the server delivers is first matched against the pending request
  inboxes: a reply on a waiting inbox settles that request directly through
  `Request.respond`, with no subscription queue involved.  A delivery whose
  subject names no pending inbox is received into the subscription its sid
  names; the queue's policy decides whether it is kept, whether an older message
  leaves, or whether the `block` policy holds it outside the queue.  A delivery
  that names no live subscription either settles a pending instance by its
  subscription id through `Request.respondBySid`, so a broker that redelivers an
  answer on a stored subject still completes the request that named that inbox.
  Messages reach the caller as `deliver`
  effects at the points the protocol gives a client to hand them over: an
  open-phase caller `dequeue`, which hands over the queue head and lets one
  blocked message enter the freed slot, and a clean close.  A clean close —
  drain completion, the drain deadline, or the caller's `close` — emits the
  queued prefix in FIFO order and counts each message
  delivered, then discards at most one pending `block` message and counts it
  once as dropped.  A fatal close discards every queued and blocked message,
  counts each as dropped, and delivers none of them.  No close emits
  `slowConsumer`: a drop at the bound is the only thing that reports it, once
  per full episode.

  ## Failure channels

  An invalid subject, queue group, queue option or a command the phase does not
  allow is refused with a typed `CommandError` and no outcome at all, so no
  effect exists for it to carry out.  A handshake the client cannot complete is
  refused with a typed `ConnectError`: a server that demands TLS over a carrier
  that established no verified TLS, and one that requires credentials with none
  supplied, are distinct values because the caller's repair differs.  A frame
  out of phase, an oversized payload and a generic fatal server `-ERR` end the
  session with one `closed (some cause)` carrying the cause, and nothing follows
  it.  A malformed remainder after complete frames is a recoverable connection
  loss: the frames before it keep their effects, the session retains its
  interests and requests, and the effect list ends with `reconnect cause`.
  A recoverable server `-ERR` is reported with the server's exact text and the
  session stays where it was.

  Server errors are classified by `Nats.Connection.isRecoverable`, so
  `Invalid Subject` and the permission violations report while an authorization
  violation requests one recovery and a later one terminates the session.
  Every other text, including one this client does not know, ends the
  session.  That is the sender's own table, and it is the safe direction:
  continuing past an error whose meaning is unknown acts on a connection the
  server has already given up on.

  ## Interest and identity

  The session allocates a client subscription's sid as `s<n>`, so no caller input
  can collide with the request tracker's own numeric sids; a request's reply
  inbox is `INBOX.<id>.<counter>` and the answer identifies its instance by that
  exact subject.  A settled instance's inbox is unsubscribed on the wire once,
  but its sid stays in the connection's table: an answer the server sent before
  it processed the `UNSUB` is still in flight, and it must be absorbed rather
  than end the connection.  That is also why a delivery whose subject names no
  pending instance and whose sid names no client subscription is discarded
  without an effect.

  A client `unsubscribe` is the connection's own transition, so a delivery for a
  sid that unsubscribe removed is the connection's protocol violation.  Only a
  request inbox has an in-flight answer window, because only a request settles
  by a subject rather than by a live subscription.
-/
import Nats.Connection
import Nats.Client.Inbound
import Nats.Client.Queue
import Nats.Client.Request
import Nats.Subject
import Nats.Connection.Invariants.Machine

namespace Nats
namespace Client
namespace Session

open Nats
open Nats.Wire

/-! ## What the session reports -/

/-- Something the caller should know that is neither a message nor a close.

`report` carries a recoverable server `-ERR`'s exact text.  `slowConsumer` is
the rising-edge report for a drop at a subscription's bound; `suspended` is the
`block` policy's signal that an arrival waits outside a full queue.  None of the
three ends the session or moves it to another phase. -/
inductive Event where
  /-- A recoverable server error, in the server's own words. -/
  | report (text : String)
  /-- A drop at a subscription's bound, reported once per full episode. -/
  | slowConsumer (sid : String)
  /-- A message held outside a full queue under the `block` policy. -/
  | suspended (sid : String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- The client-queue signal a `Nats.Client.Queue` transition reports, in the
session's vocabulary. -/
def ofQueueEvent : Queue.QueueEvent → Event
  | .slowConsumer sid => .slowConsumer sid
  | .suspended sid => .suspended sid

/-- What the session asks of the world after one input, in order.

`send` is bytes for the transport; `deliver` is a queued message handed to the
subscriber a sid names; `event` is a report the caller should see; `settle` is
one request instance's outcome; `closed` ends the session, carrying the cause
when there is one (`none` is a clean completion).  A connection flush
acknowledgement is not here: the session issues a flush only for its own drain,
so the acknowledgement is an internal completion signal rather than something
the caller acts on. -/
inductive Effect where
  /-- Bytes to put on the wire. -/
  | send (bytes : Bytes)
  /-- Bytes the transport holds in its bounded pending writer until a
  replacement connection can carry them, in submission order. -/
  | buffer (bytes : Bytes)
  /-- A message handed to the subscriber the sid names. -/
  | deliver (sid : String) (msg : Msg)
  /-- Something the caller should know that does not end the session. -/
  | event (event : Event)
  /-- One request instance's outcome. -/
  | settle (settlement : Request.Settlement)
  /-- A flush that was in flight when the connection was lost; it failed with
  `nats: connection closed` and is not re-armed. -/
  | flushClosed (id : Nat)
  /-- The connection was lost with this cause and a replacement should be
  attempted.  It is not a close: the session retains its interests and live
  requests. -/
  | reconnect (cause : String)
  /-- The session ended; `none` means it completed cleanly. -/
  | closed (cause : Option String)
  deriving Repr, BEq, Inhabited

/-! ## Phase and state -/

/-- Where the session is in its life.

`open` accepts the caller's commands and applies every frame the connection
accepts.  `draining` accepts no new interest and no new publish, keeps applying
frames, and ends as soon as the flush it issued and the requests still pending
are done, or when the caller reports the drain deadline.  `closed` is terminal
and carries the cause when there was one. -/
inductive Phase where
  /-- Accepting commands and frames. -/
  | open
  /-- Closing: no new interest or publish, waiting for the flush and requests. -/
  | draining
  /-- Terminal, carrying the cause of a fatal end and `none` of a clean one. -/
  | closed (cause : Option String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Whether the phase is terminal. -/
def Phase.isClosed : Phase → Bool
  | .closed _ => true
  | _ => false

/-- One client subscription: its connection-level entry and the bounds its
queue obeys.

`Nats.Subscription` carries the subject, queue group, sid, queue and counters;
`Nats.Options` is per subscription, so each interest carries its own queue
bounds independently of other interests. -/
structure Interest where
  /-- The subscription, its queue and its counters. -/
  subscription : Subscription
  /-- The bounds its queue obeys. -/
  options : Options := {}
  /-- Whether the protocol SID was retired at its finite limit while the
  accepted queue prefix may still be draining. -/
  retired : Bool := false
  deriving Repr, BEq, Inhabited

/-- Everything the session knows, as data.

`connection` is the protocol machine below it.  `interests` are the client's own
subscriptions, by sid, in the order they were made.  `requests` is the request
tracker.  `nextSid` allocates the `s<n>` client sids, which cannot collide with
the tracker's numeric sids. -/
structure State where
  /-- The protocol machine below the session. -/
  connection : Connection.State
  /-- The client's own subscriptions, in the order they were made. -/
  interests : List Interest := []
  /-- The request instances still waiting. -/
  requests : Request.State := {}
  /-- Where the session is in its life. -/
  phase : Phase := .open
  /-- The counter for the next client subscription id. -/
  nextSid : Nat := 1
  /-- Whether `Connection`'s authorization-violation class has already been
  retried, so a later failure of that class terminates instead of reconnecting
  again. -/
  authRetried : Bool := false

/-- What one input produced: the state to keep and the effects to carry out. -/
structure Outcome where
  /-- The state to hand to the next input. -/
  state : State
  /-- The effects to carry out, in order. -/
  effects : List Effect := []

/-! ## Refusals -/

/-- Why a command was refused.

A refusal is returned instead of an outcome, so a refused command cannot carry
an effect: there is nothing for one to be carried in.  The constructors name the
input that was wrong rather than restating a message, so a caller can branch on
the kind without matching text. -/
inductive CommandError where
  /-- The publish subject, or the reply subject it names, is not valid to publish
  on: a wildcard or a malformed token. -/
  | publishSubject (subject : String)
  /-- The subscription subject is not valid to subscribe to. -/
  | subscribeSubject (subject : String)
  /-- The queue group is not a single token. -/
  | queueGroup (queue : String)
  /-- The request's inbox id is not a single token. -/
  | inboxId (ident : String)
  /-- The queue options are not usable: the capacity is below one. -/
  | capacity (capacity : Nat)
  /-- The named subscription is not live. -/
  | subscription (sid : String)
  /-- The session's phase does not allow the command. -/
  | phase (phase : Phase)
  /-- The reconnect publish buffer is already at or above its configured
  threshold, so an offline publish was refused before it was appended. -/
  | reconnectBufferExceeded
  /-- The connection refused the command in its own words, because of its phase
  or a payload over the limit the server announced. -/
  | connection (reason : String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Why a handshake was refused.

The server's greeting can ask for something this client cannot supply, and the
two requests that matter to a caller differ in the repair: TLS demanded over a
carrier that establishes no verified TLS is a transport the caller chose wrong,
while authentication is a credential the caller could supply and retry.  A
credential that is present but cannot bind its fields is refused with the
binding's own reason. -/
inductive ConnectError where
  /-- The server requires TLS, but this connection's carrier has not established
  verified TLS.  The same greeting is accepted when the carrier has. -/
  | tlsRequired
  /-- The server requires authentication and the caller supplied no credential. -/
  | authRequired
  /-- The credential supplied could not be bound, with the reason. -/
  | credential (reason : String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-! ## Reading an effect list -/

/-- The deliveries an effect list carries, with their subscription ids. -/
def deliveriesOf (effects : List Effect) : List (String × Msg) :=
  effects.filterMap (fun effect =>
    match effect with
    | .deliver sid msg => some (sid, msg)
    | _ => none)

/-- The events an effect list carries, in order. -/
def eventsOf (effects : List Effect) : List Event :=
  effects.filterMap (fun effect =>
    match effect with
    | .event event => some event
    | _ => none)

/-- The request settlements an effect list carries, in order. -/
def settlementsOf (effects : List Effect) : List Request.Settlement :=
  effects.filterMap (fun effect =>
    match effect with
    | .settle settlement => some settlement
    | _ => none)

/-- The close causes an effect list names, in order. -/
def closesOf (effects : List Effect) : List (Option String) :=
  effects.filterMap (fun effect =>
    match effect with
    | .closed cause => some cause
    | _ => none)

/-- The bytes an effect list puts on the wire, in order. -/
def sendsOf (effects : List Effect) : List Bytes :=
  effects.filterMap (fun effect =>
    match effect with
    | .send bytes => some bytes
    | _ => none)

/-! ## Interest lookup and receipt -/

/-- The client subscription a sid names, when there is one. -/
def State.findInterest (state : State) (sid : String) : Option Interest :=
  state.interests.find? (fun interest => interest.subscription.sid == sid)

/-- The client subscription a viewed sid names, when there is one. -/
def State.findInterestView (state : State) (sid : View) : Option Interest :=
  state.interests.find? (fun interest => viewEqString sid interest.subscription.sid)

/-- Receive a message into the subscription a sid names, or discard it.

A sid with no client subscription is discarded without an effect.  The session
reaches this path with such a sid only when no pending request instance names
it: an answer whose instance already settled, or a delivery for a subscription
the client never made. -/
def receiveInto (state : State) (sid : View) (msg : Msg) : State × List Effect :=
  match state.findInterestView sid with
  | none => (state, [])
  | some interest =>
    if interest.retired then
      (state, [])
    else
      let received := Queue.receive interest.options interest.subscription msg
      let retired :=
        (Nats.Connection.findSub state.connection.subscriptions interest.subscription.sid).isNone
      ({ state with
          interests := state.interests.map (fun other =>
            if viewEqString sid other.subscription.sid then
              { interest with subscription := received.subscription, retired := interest.retired || retired }
            else other) },
       received.events.map (fun event => Effect.event (ofQueueEvent event)))

/-- Take the head of the subscription a sid names for the caller.

A dequeue is the caller taking a message the session already holds, so it is
valid only while the session is `open`: a draining or terminal session, an
unknown sid, a closed subscription and an empty queue all leave the session as
it was and carry no effect.  When there is a head, the session reports it as its
`deliver` effect and updates that interest through `Queue.deliver`, which also
promotes the pending `block` message when the removed head made room. -/
def dequeueInto (state : State) (sid : String) : State × List Effect :=
  match state.phase with
  | .open =>
    match state.findInterest sid with
    | none => (state, [])
    | some interest =>
      let result := Queue.deliver interest.options interest.subscription
      match result.delivered with
      | none => (state, [])
      | some msg =>
        ({ state with
            interests := state.interests.map (fun other =>
              if other.subscription.sid == sid then
                { interest with subscription := result.subscription }
              else other) },
         [Effect.deliver sid msg])
  | _ => (state, [])

/-- The session effects a request tracker's effects become, in order.

A settlement is the instance's outcome; its unsubscribe is the wire `UNSUB`
that withdraws the inbox.  The session's other request effects cannot appear in
the tracker's answer or deadline paths. -/
def translateRequestEffects (effects : List Request.Effect) : List Effect :=
  effects.filterMap (fun effect =>
    match effect with
    | .settle settlement => some (.settle settlement)
    | .unsubscribe sid => some (.send (encode (.unsub sid none)))
    | _ => none)

/-- Route a message the connection delivered.

A delivery whose subject names a pending request instance settles that instance:
the exact inbox bytes are the identity the tracker bound at request time.  A
delivery whose sid names a live client interest is received into that
subscription's queue, whose policy decides whether it is kept, evicts an older
message, or waits.  A delivery that names neither settles a pending request by
its subscription id, which still names the instance when a broker redelivers the
answer on a stored subject; only a sid with no live interest takes that route,
and the settlement keeps the message the connection delivered.  A delivery that
names no pending instance and no interest is discarded. -/
def deliverTo (state : State) (headers : Option Headers.HeaderBlock)
    (delivery : Connection.Delivery) : State × List Effect :=
  let msg : Msg :=
    { subject := delivery.subject
      reply := delivery.replyTo
      headers
      payload := delivery.payload }
  match state.requests.findByInboxView delivery.subject with
  | some _ =>
    let answered := Request.respond state.requests msg
    ({ state with requests := answered.1 }, translateRequestEffects answered.2)
  | none =>
    match state.findInterestView delivery.sid with
    | some _ => receiveInto state delivery.sid msg
    | none =>
      match Request.respondBySid state.requests delivery.sid msg with
      | some answered =>
        ({ state with requests := answered.1 }, translateRequestEffects answered.2)
      | none => receiveInto state delivery.sid msg

/-! ## Closing -/

/-- Settle every pending request with the close's outcome and withdraw each inbox.

The tracker removes the pending instance here, which is the fence: nothing later
can settle it.  A fatal close has no live connection to send on, so only the
settlements travel; a clean close still withdraws each inbox on the wire with
its `UNSUB`.  Either way the settlement carries the close's own cause: `none`
for a clean close, which a drain completion also is, and `some cause` for an end
the server or the protocol named. -/
def settleForClose (state : State) (cause : Option String) :
    Request.State × List Effect :=
  let settled := Request.close state.requests cause
  let effects :=
    settled.2.filterMap (fun effect =>
      match effect with
      | .settle settlement => some (.settle settlement)
      | .unsubscribe sid =>
        match cause with
        | some _ => none
        | none => some (.send (encode (.unsub sid none)))
      | _ => none)
  (settled.1, effects)

/-- Retire one subscription at a close.

A clean close hands the queued prefix to the caller in FIFO order and counts
each message delivered, then discards at most one pending `block` message and
counts it once as dropped.  A fatal close discards the whole queue and the
pending message, counts each as dropped, and hands over nothing.  Either way the
subscription keeps the accounting equation
`received = delivered + dropped + queued + blocked`. -/
def retire (cause : Option String) (interest : Interest) : Interest × List Effect :=
  let subscription := interest.subscription
  match cause with
  | none =>
    let next :=
      { subscription with
        queue := []
        blocked := none
        delivered := subscription.delivered + subscription.queue.length
        dropped := subscription.dropped + subscription.blockedCount }
    ({ interest with subscription := next },
     subscription.queue.map (fun msg => Effect.deliver subscription.sid msg))
  | some _ =>
    let next :=
      { subscription with
        queue := []
        blocked := none
        dropped := subscription.dropped + subscription.queue.length
          + subscription.blockedCount }
    ({ interest with subscription := next }, [])

/-- Retire every subscription at a close, in subscription order.

The interests keep their order, and their effects are concatenated in that same
order, so a clean close's deliveries are the queued prefix in subscription then
FIFO order. -/
def retireAll (cause : Option String) : List Interest → List Interest × List Effect
  | [] => ([], [])
  | interest :: rest =>
    let first := retire cause interest
    let later := retireAll cause rest
    (first.1 :: later.1, first.2 ++ later.2)

/-- The connection state a close leaves: the phase the close names, and nothing
still waiting for an acknowledgement.

A fatal close's cause is the one the connection already failed with; setting it
again is the same state.  A clean close moves the connection to `closed`, since
the session has stopped reading whether or not a flush was still outstanding. -/
def closeConnection (connection : Connection.State) (cause : Option String) :
    Connection.State :=
  let phase :=
    match cause with
    | some text => Connection.Phase.failed text
    | none => Connection.Phase.closed
  let connection := { connection with phase := phase }
  { connection with pendingPings := [], missedPings := 0, buffer := Buffer.empty }

/-- End the session with this cause, reconciling every retained message.

The session becomes terminal, its requests settle, and its queues reconcile:
a clean close delivers the queued prefix and drops at most one pending blocked
message, a fatal close drops every queued and blocked message without
delivering.  The close is the last effect; a clean close's deliveries and every
settlement precede it. -/
def closeReconcile (state : State) (cause : Option String) : Outcome :=
  let settled := settleForClose state cause
  let retired := retireAll cause state.interests
  let connection := closeConnection state.connection cause
  { state :=
      { state with
          connection
          interests := retired.1
          requests := settled.1
          phase := .closed cause }
    effects := settled.2 ++ retired.2 ++ [.closed cause] }

/-- End the session with a cause, unless it is already terminal. -/
def closeWith (state : State) (cause : String) : Outcome :=
  match state.phase with
  | .closed _ => { state, effects := [] }
  | _ => closeReconcile state (some cause)

/-! ## Applying a connection outcome -/

/-- Absorb one connection effect into the session, then the rest.

A send is carried through; a delivery is routed to a request instance or a
subscription queue; a report becomes an event; a flush acknowledgement is the
session's own completion signal and carries no effect of its own; and a close
reconciles the session and then absorbs nothing further, because the session is
terminal by then. -/
def absorbEffects (state : State) (headers : Option Headers.HeaderBlock) :
    List Connection.Effect → State × List Effect
  | [] => (state, [])
  | effect :: rest =>
    match state.phase with
    | .closed _ => (state, [])
    | _ =>
      match effect with
      | .send bytes =>
        let absorbed := absorbEffects state headers rest
        (absorbed.1, .send bytes :: absorbed.2)
      | .deliver delivery =>
        let first := deliverTo state headers delivery
        let absorbed := absorbEffects first.1 headers rest
        (absorbed.1, first.2 ++ absorbed.2)
      | .flushAcked _ => absorbEffects state headers rest
      | .flushClosed id =>
        let absorbed := absorbEffects state headers rest
        (absorbed.1, .flushClosed id :: absorbed.2)
      | .stale =>
        let absorbed := absorbEffects state headers rest
        (absorbed.1, absorbed.2 ++ [.reconnect Connection.staleCause])
      | .authFailure text =>
        if state.authRetried then
          -- An authorization failure after its one retry: terminate.
          let closing := closeReconcile state (some text)
          let absorbed := absorbEffects closing.state headers rest
          (absorbed.1, closing.effects ++ absorbed.2)
        else
          let state := { state with authRetried := true }
          let absorbed := absorbEffects state headers rest
          (absorbed.1, absorbed.2 ++ [.reconnect text])
      | .report text =>
        let absorbed := absorbEffects state headers rest
        (absorbed.1, .event (.report text) :: absorbed.2)
      | .closed cause =>
        let closing := closeReconcile state cause
        let absorbed := absorbEffects closing.state headers rest
        (absorbed.1, closing.effects ++ absorbed.2)

/-- Absorb a whole connection outcome: its state and its effects in order. -/
def absorb (state : State) (connectionOutcome : Connection.Outcome)
    (headers : Option Headers.HeaderBlock) : Outcome :=
  let state := { state with connection := connectionOutcome.state }
  let absorbed := absorbEffects state headers connectionOutcome.effects
  { state := absorbed.1, effects := absorbed.2 }

/-! ## Recovery -/

/-- Record an established connection's loss and prepare the same client for a
replacement at the configured endpoint.

The session keeps its interests, request instances and their deadlines; only
the connection-local state resets through `Connection.disconnect`.  Each flush
that was in flight is reported as `flushClosed` so the transport fails its
waiter with `nats: connection closed`; it is not re-armed.  The effect list ends
with `reconnect cause`, which tells the transport to retry rather than to
reconcile the session terminally.  A terminal session is left alone.

A session that was draining is the caller's stop in progress: the transport
turns this into the typed `nats: connection reconnecting` close instead of
pretending the drain completed. -/
def onLoss (state : State) (cause : String) : Outcome :=
  match state.phase with
  | .closed _ => { state, effects := [] }
  | _ =>
    let disconnected := Connection.disconnect state.connection
    let absorbed := absorb state disconnected none
    { state := absorbed.state, effects := absorbed.effects ++ [.reconnect cause] }

/-- After a replacement greeting has been answered, send every retained
subscription's current-state `SUB` and active finite-limit `UNSUB`.

The effects are ordinary sends; the transport writes them before any buffered
publish data, which is what makes replayed interest precede offline publishes on
one replacement connection. -/
def replayOnRecovery (state : State) : Except String Outcome :=
  match Connection.replay state.connection with
  | .error reason => .error reason
  | .ok outcome => .ok (absorb state outcome none)

/-- After replay, write the `PING` for each flush the caller submitted while
reconnecting.

Those flushes were recorded in the ordered purpose queue when they were asked
for; this makes them observable on the replacement connection, and each then
settles through the ordinary FIFO `PONG` path. -/
def resendFlushesOnRecovery (state : State) : Outcome :=
  absorb state (Connection.resendPings state.connection) none

/-- Whether a payload is within the limit the connection carries now. -/
def withinLimit (state : State) (payload : View) : Bool :=
  match state.connection.policy.maxPayload with
  | none => true
  | some limit => decide (payload.size ≤ limit)

/-- Complete a drain that has nothing left to wait for.

The session waits for two things: the flush it issued when the caller asked it
to drain, and every request instance still pending.  When both are done, the
session closes cleanly: the queued prefix is handed over, any pending blocked
message is counted as dropped, and exactly one clean close follows. -/
def finishDrain (outcome : Outcome) : Outcome :=
  if outcome.state.phase == .draining
      && outcome.state.connection.pendingFlushes.isEmpty
      && outcome.state.requests.pending.isEmpty then
    let closing := closeReconcile outcome.state none
    { state := closing.state, effects := outcome.effects ++ closing.effects }
  else outcome

/-! ## Connecting and frames -/

/-- Apply the server's greeting, refusing what this client cannot do.

The two refusals a caller can repair differently are typed: a TLS demand the
carrier cannot meet — the carrier established no verified TLS, as a plaintext
`ws://` or TCP transport does — and a missing credential.  A credential that
cannot bind its fields is the third, with its own reason.  The carrier's fact is
the connection state's, so a verified `wss://` or direct TLS transport answers
the same greeting, and this check and the handshake's can never disagree.  A
refusal returns no outcome, so nothing reaches `Send`. -/
def connect (state : State) (info : Info.Info) : Except ConnectError Outcome := do
  if Connection.tlsDemandUnmet state.connection info then
    throw .tlsRequired
  if info.authRequired && state.connection.credential.isNone then
    throw .authRequired
  match Connection.handshake state.connection info with
  | .error reason => throw (.credential reason)
  | .ok outcome => pure (absorb state outcome none)

/-- Apply one server frame.

A terminal session ignores every frame.  Before the greeting only `INFO` can
mean anything, and a greeting the client cannot complete is a typed refusal
rather than a close, because the caller has no session to continue with.  An
`HMSG` whose payload is within the carried limit has its header block parsed
before delivery, so a subscriber reads a status and ordered fields; one over the
limit ends the session through the inbound guard before its header block is
interpreted at all.  Every other frame is the connection's own transition. -/
def stepFrame (state : State) (frame : ServerMessage) : Except ConnectError Outcome :=
  match state.phase with
  | .closed _ => .ok { state, effects := [] }
  | _ =>
    match frame, state.connection.phase with
    | .info json, .awaitingInfo =>
      match Info.parse json.toUTF8 with
      | .error message => .ok (closeWith state s!"malformed INFO: {message}")
      | .ok info =>
        match connect state info with
        | .error error => .error error
        | .ok outcome => .ok outcome
    | .hmsg message, _ =>
      if withinLimit state message.payload then
        match Headers.parseHeaders message.header with
        | .error error =>
          .ok (closeWith state s!"malformed server frame: header block {repr error}")
        | .ok block =>
          .ok (absorb state (Inbound.step state.connection frame) (some block))
      else
        .ok (absorb state (Inbound.step state.connection frame) none)
    | _, _ => .ok (absorb state (Inbound.step state.connection frame) none)

/-- Drop the recovery requests from a read's effects.

A retry is only actionable while the connection can still be replaced.  Once a
later frame of the same read has ended the session, the close supersedes the
`reconnect` an earlier frame asked for: the transport would tear the connection
down before it reached the close, so the read offers no such request.  Every
other effect, including the deliveries and settlements before the close, stays
in order. -/
def dropReconnects : List Effect → List Effect
  | [] => []
  | effect :: rest =>
    match effect with
    | .reconnect _ => dropReconnects rest
    | effect => effect :: dropReconnects rest

/-- Apply the frames one read produced, in order.

A greeting refusal stops the read with the typed error.  Otherwise the frames
are applied in order, each followed by the drain-completion test: once the flush
the session issued is acknowledged and no request is pending, the session closes
before the next frame is read, so nothing in the same read follows the close.
When a later frame ends the session, the retry an earlier frame of that read
requested is not carried: the read's effect list has no `reconnect` before its
terminal close.

This is an internal implementation helper rather than caller-facing API: `feed`
is the caller's read, and the frame walk is exposed so the invariants above the
model can state what it preserves. -/
def feedFrames (state : State) :
    List ServerMessage → Except ConnectError Outcome
  | [] => .ok { state, effects := [] }
  | frame :: rest =>
    match stepFrame state frame with
    | .error error => .error error
    | .ok first =>
      let first := finishDrain first
      match feedFrames first.state rest with
      | .error error => .error error
      | .ok later =>
        .ok { state := later.state
              effects :=
                match later.state.phase with
                | .closed _ => dropReconnects (first.effects ++ later.effects)
                | _ => first.effects ++ later.effects }

/-- Feed bytes from the server.

The bytes join whatever the connection buffered across reads, so a frame split
across two reads is applied once, when it completes.  Complete frames before a
malformed remainder keep every effect they produced — a delivery reaches its
subscription before the replacement handshake — and the remainder is then
classified as a recoverable connection loss rather than a terminal close: the
session retains its interests and live requests and ends the effect list with
`reconnect cause`.  A prefix that already ended the session stays terminal.  A
terminal session carries out nothing at all, and a greeting refusal is the
read's result and leaves no state to continue with. -/
def feedLive (state : State) (bytes : Bytes) : Except ConnectError Outcome :=
  match Inbound.takeFrames (state.connection.buffer.append bytes).view [] with
  | (frames, rest) =>
    match feedFrames
        { state with connection := { state.connection with buffer := Buffer.empty } } frames with
    | .error error => .error error
    | .ok outcome =>
      match rest with
    | .error message =>
      let cause := s!"malformed server frame: {message}"
      match outcome.state.phase with
      | .closed _ => .ok outcome
      | _ =>
        let loss := onLoss outcome.state cause
        .ok { state := loss.state, effects := outcome.effects ++ loss.effects }
    | .ok leftover =>
      .ok { outcome with
              state :=
                { outcome.state with
                    connection :=
                      { outcome.state.connection with buffer := Buffer.ofView leftover } } }

/-- Feed bytes from the server, once the session is live.

The bytes join whatever the connection buffered across reads, so a frame split
across two reads is applied once, when it completes.  A frame that can never
become valid ends the session with the decoder's reason after the frames before
it, and a greeting refusal is the read's result and leaves no state to continue
with. -/
def feed (state : State) (bytes : Bytes) : Except ConnectError Outcome :=
  match state.phase with
  | .closed _ => .ok { state, effects := [] }
  | _ => feedLive state bytes

/-! ## Caller commands -/

/-- Publish a message on a subject, optionally naming the subject to answer on
and optionally carrying a header block.

The subject and the reply subject are checked before any state is consulted, so
a malformed name is always refused the same way.  A publish during drain is
refused: the caller has asked the session to stop.  Without headers the command
is `PUB`; with a block it is `HPUB`, and the connection refuses it on a server
that did not announce header support or a complete body over its limit, so that
refusal is returned here as `CommandError.connection` with no outcome. -/
def publish (state : State) (subject : String) (reply : Option String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock := none) :
    Except CommandError Outcome := do
  if !isPublishSubject subject then
    throw (.publishSubject subject)
  if let some target := reply then
    if !isPublishSubject target then
      throw (.publishSubject target)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match Connection.publish state.connection subject reply payload headers with
  | .error reason => throw (.connection reason)
  | .ok outcome => pure (absorb state outcome none)

/-- Subscribe to a subject, returning the sid the session allocated for it.

The subscription subject, the queue group and the queue options are checked
before the phase, so a malformed subscription is refused the same way in every
phase.  The sid is `s<n>`: a caller-supplied sid could collide with the request
tracker's numeric sids, and a collision would make a delivery's meaning
ambiguous. -/
def subscribe (state : State) (subject : String) (queueGroup : Option String)
    (options : Options) : Except CommandError (String × Outcome) := do
  if !isSubscribeSubject subject then
    throw (.subscribeSubject subject)
  if let some queue := queueGroup then
    if !isQueueGroup queue then
      throw (.queueGroup queue)
  if !options.valid then
    throw (.capacity options.queueCapacity)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  let sid := s!"s{state.nextSid}"
  match Connection.subscribe state.connection subject queueGroup sid with
  | .error reason => throw (.connection reason)
  | .ok subscribed =>
    let absorbed := absorb state subscribed none
    let interest : Interest := { subscription := { subject, queueGroup, sid }, options }
    pure (sid, { state :=
                  { absorbed.state with
                      interests := absorbed.state.interests ++ [interest]
                      nextSid := state.nextSid + 1 },
                 effects := absorbed.effects })

/-- Withdraw a subscription's interest.

Unsubscribing is still accepted while draining: withdrawing interest is not new
interest, and a caller that no longer wants a subscription should be able to say
so while the drain completes. -/
def unsubscribe (state : State) (sid : String) : Except CommandError Outcome := do
  match state.findInterest sid with
  | none => throw (.subscription sid)
  | some _ => pure ()
  match state.phase with
  | .closed cause => throw (.phase (.closed cause))
  | _ => pure ()
  match Connection.unsubscribe state.connection sid none with
  | .error reason => throw (.connection reason)
  | .ok unsubscribed =>
    let absorbed := absorb state unsubscribed none
    pure { state :=
             { absorbed.state with
                 interests := absorbed.state.interests.filter
                   (fun other => other.subscription.sid != sid) },
           effects := absorbed.effects }

/-- Set or retire a subscription's finite server-delivery limit.

`maxMsgs` is the server's absolute delivered count, read from the connection's
subscription table.  A positive limit above that count is recorded for replay
and written as `UNSUB sid maxMsgs`; zero or a limit already met writes a plain
`UNSUB sid`, retires the protocol SID, and keeps the accepted local queue for
draining.  While a replacement connection is awaited, the same decision updates
the retained table without writing to the old socket. -/
def autoUnsubscribe (state : State) (sid : String) (maxMsgs : Nat) :
    Except CommandError Outcome := do
  let some interest := state.findInterest sid
    | throw (.subscription sid)
  if interest.retired then
    throw (.subscription sid)
  match state.phase with
  | .closed cause => throw (.phase (.closed cause))
  | _ => pure ()
  let some connectionSubscription :=
      Nats.Connection.findSub state.connection.subscriptions sid
    | throw (.subscription sid)
  let retire := maxMsgs == 0 || connectionSubscription.delivered >= maxMsgs
  let markRetired (interests : List Interest) : List Interest :=
    interests.map (fun other =>
      if other.subscription.sid == sid then { other with retired := true } else other)
  if state.connection.phase == .awaitingInfo then
    let subscriptions :=
      if retire then
        state.connection.subscriptions.filter (fun other => other.sid != sid)
      else
        state.connection.subscriptions.map (fun other =>
          if other.sid == sid then { other with maxMsgs := some maxMsgs } else other)
    return { state :=
               { state with
                   connection := { state.connection with subscriptions }
                   interests := if retire then markRetired state.interests else state.interests }
             effects := [] }
  else
    let requested := if retire then none else some maxMsgs
    match Nats.Connection.unsubscribe state.connection sid requested with
    | .error reason => throw (.connection reason)
    | .ok unsubscribed =>
      let absorbed := absorb state unsubscribed none
      pure { state :=
               { absorbed.state with
                   interests :=
                     if retire then markRetired absorbed.state.interests
                     else absorbed.state.interests }
             effects := absorbed.effects }

/-- Reclaim a retired interest once its accepted delivery queue is empty.

The runtime calls this after it has closed and removed that subscription's
mailbox at the drain boundary, so a long-lived client does not retain one
completed interest per finite subscription.  A nonempty queue keeps the row
drainable; an unknown sid is already reclaimed. -/
def reclaimRetiredInterest (state : State) (sid : String) : State :=
  match state.findInterest sid with
  | some interest =>
    if interest.retired && interest.subscription.queue.isEmpty then
      { state with
          interests := state.interests.filter
            (fun other => other.subscription.sid != sid) }
    else state
  | none => state

/-- Translate a request instance's opening commands into the connection's own.

The tracker emits the `SUB` for the reply inbox and the request's publish, in
that order; each becomes the connection's command, so the wire bytes and the
connection's subscription table are the connection's.  A refusal has no
outcome, so a payload or a header block the server would reject leaves no
subscription behind.

This is an internal implementation helper rather than caller-facing API: `request`
is the caller's command, and the translation is exposed so the invariants above
the model can state what it preserves. -/
def startEffects (state : State) :
    List Request.Effect → Except String (State × List Effect)
  | [] => .ok (state, [])
  | effect :: rest =>
    match effect with
    | .subscribe subject sid =>
      match Connection.subscribe state.connection subject none sid with
      | .error reason => .error reason
      | .ok outcome =>
        let absorbed := absorb state outcome none
        match startEffects absorbed.state rest with
        | .error reason => .error reason
        | .ok (state, effects) => .ok (state, absorbed.effects ++ effects)
    | .publish subject reply payload headers =>
      match Connection.publish state.connection subject (some reply) payload headers with
      | .error reason => .error reason
      | .ok outcome =>
        let absorbed := absorb state outcome none
        match startEffects absorbed.state rest with
        | .error reason => .error reason
        | .ok (state, effects) => .ok (state, absorbed.effects ++ effects)
    | _ => startEffects state rest

/-- Begin a request, returning the handle the caller names it by.

The request's subject and the caller's inbox id are checked first, then the
phase, so a malformed request is refused the same way in every phase.  The
handle is allocated by the tracker, so a settled instance's handle is never
handed out again.  A header block travels with the request's own publish; the
answer is still correlated by the generated inbox, which is the publish's reply
subject whether the request is `PUB` or `HPUB`, and a delivery on that inbox's
subscription settles the instance. -/
def request (state : State) (inboxId : String) (subject : String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock := none) :
    Except CommandError (Nat × Outcome) := do
  if !isPublishSubject subject then
    throw (.publishSubject subject)
  if !isToken inboxId then
    throw (.inboxId inboxId)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  let started := Request.request state.requests inboxId subject payload headers
  match startEffects { state with requests := started.state } started.effects with
  | .error reason => throw (.connection reason)
  | .ok (state, effects) => pure (started.handle, { state, effects })

/-- Absorbing a send-only outcome leaves the interests as they were. -/
private theorem absorb_send_interests (sess : State) (connection : Connection.State)
    (bytes : Bytes) :
    (absorb sess { state := connection, effects := [Connection.Effect.send bytes] } none).state.interests
      = sess.interests := by
  cases hphase : sess.phase <;> simp [absorb, absorbEffects, hphase]

/-- A successful subscribe's only effect is its `SUB`. -/
private theorem connection_subscribe_sends (state : Connection.State) (subject : String)
    (queueGroup : Option String) (sid : String) (outcome : Connection.Outcome)
    (h : Connection.subscribe state subject queueGroup sid = .ok outcome) :
    ∃ bytes, outcome.effects = [Connection.Effect.send bytes] := by
  have hphase := Connection.Invariants.Machine.subscribe_ok_phase state subject queueGroup sid outcome h
  cases hsid : sid.isEmpty with
  | true =>
    have h2 := Connection.Invariants.Machine.subscribe_empty_sid state subject queueGroup sid hphase hsid
    rw [h2] at h; cases h
  | false =>
    cases hfind : Connection.findSub state.subscriptions sid with
    | some existing =>
      have h2 := Connection.Invariants.Machine.subscribe_duplicate state subject queueGroup sid existing hphase hsid hfind
      rw [h2] at h; cases h
    | none =>
      rw [Connection.Invariants.Machine.subscribe_ok state subject queueGroup sid hphase hsid hfind] at h
      cases h
      exact ⟨_, rfl⟩

/-- A successful publish's only effect is its `PUB`. -/
private theorem connection_publish_sends (state : Connection.State) (subject : String)
    (reply : Option String) (payload : Bytes) (outcome : Connection.Outcome)
    (h : Connection.publish state subject reply payload = .ok outcome) :
    ∃ bytes, outcome.effects = [Connection.Effect.send bytes] := by
  have hphase := Connection.Invariants.Machine.publish_ok_phase state subject reply payload outcome h
  cases hlimit : state.policy.maxPayload with
  | none =>
    rw [Connection.Invariants.Machine.publish_connected_unlimited state subject reply payload hphase hlimit] at h
    cases h
    exact ⟨_, rfl⟩
  | some limit =>
    by_cases hsize : payload.size ≤ limit
    · rw [Connection.Invariants.Machine.publish_connected_within_limit state subject reply payload limit hphase hlimit hsize] at h
      cases h
      exact ⟨_, rfl⟩
    · have hover : payload.size > limit := by omega
      rw [Connection.Invariants.Machine.publish_connected_oversize state subject reply payload limit hphase hlimit hover] at h
      cases h

/-- A request's opening commands leave the session's subscriptions alone. -/
private theorem startEffects_interests (sess : State) :
    ∀ (effects : List Request.Effect) (final : State) (out : List Effect),
      startEffects sess effects = .ok (final, out) → final.interests = sess.interests
  | [], final, out, heq => by
    simp only [startEffects] at heq
    cases heq
    rfl
  | effect :: rest, final, out, heq => by
    cases effect with
    | subscribe subject sid =>
      simp only [startEffects] at heq
      cases hsub : Connection.subscribe sess.connection subject none sid with
      | error reason => rw [hsub] at heq; dsimp only at heq; cases heq
      | ok outcome =>
        rw [hsub] at heq; dsimp only at heq
        obtain ⟨bytes, hbytes⟩ := connection_subscribe_sends sess.connection subject none sid outcome hsub
        let absorbed := absorb sess outcome none
        cases hrec : startEffects absorbed.state rest with
        | error reason => rw [hrec] at heq; dsimp only at heq; cases heq
        | ok pair =>
          rw [hrec] at heq; dsimp only at heq; cases heq
          rw [startEffects_interests absorbed.state rest pair.1 pair.2 hrec]
          have hsend : absorbed.state.interests = sess.interests := by
            cases outcome with
            | mk ostate oeffects =>
              cases hbytes
              exact absorb_send_interests sess ostate bytes
          rw [hsend]
    | publish subject reply payload headers =>
      simp only [startEffects] at heq
      cases hpub : Connection.publish sess.connection subject (some reply) payload headers with
      | error reason => rw [hpub] at heq; dsimp only at heq; cases heq
      | ok outcome =>
        rw [hpub] at heq; dsimp only at heq
        obtain ⟨bytes, hbytes⟩ := by
          cases headers with
          | none =>
            exact connection_publish_sends sess.connection subject (some reply) payload
              outcome hpub
          | some block =>
            have hphase := Connection.Invariants.Machine.publish_hpub_ok_phase
              sess.connection subject (some reply) payload block outcome hpub
            cases hsupp : sess.connection.policy.headers with
            | false =>
              rw [Connection.Invariants.Machine.publish_hpub_unadvertised_headers
                sess.connection subject (some reply) payload block hphase hsupp] at hpub
              cases hpub
            | true =>
              cases hmax : sess.connection.policy.maxPayload with
              | none =>
                cases henc : Headers.HeaderBlock.encode block with
                | ok headerBytes =>
                  rw [Connection.Invariants.Machine.publish_hpub_connected_unlimited
                    sess.connection subject (some reply) payload block headerBytes
                    hphase hsupp hmax henc] at hpub
                  cases hpub
                  exact ⟨_, rfl⟩
                | error error =>
                  rw [Connection.Invariants.Machine.publish_hpub_invalid_header
                    sess.connection subject (some reply) payload block error
                    hphase hsupp (Or.inl hmax) henc] at hpub
                  cases hpub
              | some limit =>
                rcases Nat.lt_or_ge limit (block.encodedSize + payload.size) with hbig | hfit
                · rw [Connection.Invariants.Machine.publish_hpub_oversize
                    sess.connection subject (some reply) payload block limit
                    hphase hsupp hmax hbig] at hpub
                  cases hpub
                · cases henc : Headers.HeaderBlock.encode block with
                  | ok headerBytes =>
                    rw [Connection.Invariants.Machine.publish_hpub_connected_within_limit
                      sess.connection subject (some reply) payload block headerBytes
                      limit hphase hsupp hmax hfit henc] at hpub
                    cases hpub
                    exact ⟨_, rfl⟩
                  | error error =>
                    rw [Connection.Invariants.Machine.publish_hpub_invalid_header
                      sess.connection subject (some reply) payload block error
                      hphase hsupp (Or.inr ⟨limit, hmax, hfit⟩) henc] at hpub
                    cases hpub
        let absorbed := absorb sess outcome none
        cases hrec : startEffects absorbed.state rest with
        | error reason => rw [hrec] at heq; dsimp only at heq; cases heq
        | ok pair =>
          rw [hrec] at heq; dsimp only at heq; cases heq
          rw [startEffects_interests absorbed.state rest pair.1 pair.2 hrec]
          have hsend : absorbed.state.interests = sess.interests := by
            cases outcome with
            | mk ostate oeffects =>
              cases hbytes
              exact absorb_send_interests sess ostate bytes
          rw [hsend]
    | unsubscribe sid =>
      simp only [startEffects] at heq
      exact startEffects_interests sess rest final out heq
    | settle settlement =>
      simp only [startEffects] at heq
      exact startEffects_interests sess rest final out heq

/-- A request command leaves the session's subscription table alone. -/
theorem request_interests (sess : State) (inboxId subject : String) (payload : Bytes)
    (handle : Nat) (outcome : Outcome)
    (h : request sess inboxId subject payload = .ok (handle, outcome)) :
    outcome.state.interests = sess.interests := by
  unfold request at h
  cases hcond1 : (!isPublishSubject subject) with
  | true => rw [hcond1] at h; dsimp only at h; cases h
  | false =>
    cases hcond2 : (!isToken inboxId) with
    | true => rw [hcond1, hcond2] at h; dsimp only at h; cases h
    | false =>
      rw [hcond1, hcond2] at h; dsimp only at h
      cases hphase : sess.phase with
      | closed cause => rw [hphase] at h; dsimp only at h; cases h
      | draining => rw [hphase] at h; dsimp only at h; cases h
      | «open» =>
        rw [hphase] at h; dsimp only at h
        cases hstep : startEffects
          { connection := sess.connection, interests := sess.interests,
            requests := (Request.request sess.requests inboxId subject payload).state,
            phase := Phase.open, nextSid := sess.nextSid,
            authRetried := sess.authRetried }
          (Request.request sess.requests inboxId subject payload).effects with
        | error reason => rw [hstep] at h; dsimp only at h; cases h
        | ok pair =>
          rw [hstep] at h; dsimp only at h; cases h
          exact startEffects_interests
            { connection := sess.connection, interests := sess.interests,
              requests := (Request.request sess.requests inboxId subject payload).state,
              phase := Phase.open, nextSid := sess.nextSid,
              authRetried := sess.authRetried }
            (Request.request sess.requests inboxId subject payload).effects pair.1 pair.2 hstep

/-- The per-interest accounting equation: every message a subscription has
accounted for is delivered, dropped, queued or blocked.  The model's preservation
lemmas are stated over it, and the invariant layer lifts them. -/
def InterestsAccounted (interests : List Interest) : Prop :=
  ∀ interest ∈ interests,
    interest.subscription.received =
      interest.subscription.delivered + interest.subscription.dropped
        + interest.subscription.queue.length + interest.subscription.blockedCount

/-- Retiring one subscription keeps its accounting equation. -/
private theorem retire_accounted (cause : Option String) (interest : Interest)
    (h : interest.subscription.received = interest.subscription.delivered
      + interest.subscription.dropped + interest.subscription.queue.length
      + interest.subscription.blockedCount) :
    (retire cause interest).1.subscription.received
      = (retire cause interest).1.subscription.delivered
        + (retire cause interest).1.subscription.dropped
        + (retire cause interest).1.subscription.queue.length
        + (retire cause interest).1.subscription.blockedCount := by
  cases cause with
  | none =>
    simp [retire, Subscription.blockedCount] at h ⊢
    omega
  | some cause =>
    simp [retire, Subscription.blockedCount] at h ⊢
    omega

/-- Retiring every subscription keeps every accounting equation. -/
private theorem retireAll_accounted (cause : Option String) :
    ∀ (interests : List Interest), InterestsAccounted interests →
      InterestsAccounted (retireAll cause interests).1
  | [], _ => by
    intro interest hmem
    simp [retireAll] at hmem
  | other :: rest, h => by
    intro interest hmem
    simp only [retireAll] at hmem
    rcases List.mem_cons.mp hmem with rfl | hmem
    · exact retire_accounted cause other (h other (List.mem_cons_self ..))
    · exact retireAll_accounted cause rest
        (fun i hi => h i (List.mem_cons_of_mem _ hi)) interest hmem

/-- Closing with a cause keeps every subscription's accounting equation. -/
theorem closeReconcile_accounted (state : State) (cause : Option String)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (closeReconcile state cause).state.interests := by
  simp only [InterestsAccounted, closeReconcile]
  exact retireAll_accounted cause state.interests h

/-- Receiving a message into a subscription keeps every accounting equation. -/
private theorem receiveInto_accounted (state : State) (sid : View) (msg : Msg)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (receiveInto state sid msg).1.interests := by
  unfold InterestsAccounted at *
  unfold receiveInto State.findInterestView
  split
  · exact h
  · rename_i interest hfind
    split
    · exact h
    · intro other hmem
      simp only [List.mem_map] at hmem
      obtain ⟨j, hj, rfl⟩ := hmem
      cases hb : (viewEqString sid j.subscription.sid) with
      | false => exact h j hj
      | true =>
        have hmemInterest : interest ∈ state.interests :=
          List.mem_of_find?_eq_some hfind
        have hcons := Nats.Client.Queue.queue_accounting_conserved interest.options
          interest.subscription [Nats.Client.Queue.Step.receive msg]
          (h interest hmemInterest)
        simpa [Nats.Client.Queue.run, Nats.Client.Queue.runAux, Nats.Client.Queue.runAuxRev,
          Nats.Client.Queue.step]
          using hcons

/-- Routing a delivery keeps every accounting equation. -/
private theorem deliverTo_accounted (state : State)
    (headers : Option Headers.HeaderBlock) (delivery : Connection.Delivery)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (deliverTo state headers delivery).1.interests := by
  unfold deliverTo
  unfold Request.respondBySid
  repeat' split
  all_goals first
    | exact h
    | exact receiveInto_accounted state delivery.sid _ h

/-- Absorbing a connection effect list keeps every accounting equation. -/
private theorem absorbEffects_accounted (state : State)
    (headers : Option Headers.HeaderBlock) (effects : List Connection.Effect)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (absorbEffects state headers effects).1.interests := by
  induction effects generalizing state with
  | nil =>
    dsimp only [absorbEffects]
    exact h
  | cons effect rest ih =>
    cases hphase : state.phase with
    | closed cause =>
      dsimp only [absorbEffects]
      rw [hphase]
      dsimp only
      exact h
    | «open» =>
      cases effect with
      | send bytes =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | deliver delivery =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih _ (deliverTo_accounted state headers delivery h)
      | flushAcked id =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | flushClosed id =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | stale =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | authFailure text =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · split
          · try dsimp only
            exact ih _ (closeReconcile_accounted state (some text) h)
          · try dsimp only
            exact ih { state with authRetried := true } h
      | report text =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | closed cause =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih _ (closeReconcile_accounted state cause h)
    | draining =>
      cases effect with
      | send bytes =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | deliver delivery =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih _ (deliverTo_accounted state headers delivery h)
      | flushAcked id =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | flushClosed id =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | stale =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | authFailure text =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · split
          · try dsimp only
            exact ih _ (closeReconcile_accounted state (some text) h)
          · try dsimp only
            exact ih { state with authRetried := true } h
      | report text =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih state h
      | closed cause =>
        dsimp only [absorbEffects]
        split
        · rename_i hclosed; rw [hphase] at hclosed; cases hclosed
        · try dsimp only
          exact ih _ (closeReconcile_accounted state cause h)

/-- Absorbing a whole connection outcome keeps every accounting equation. -/
theorem absorb_accounted (state : State) (outcome : Connection.Outcome)
    (headers : Option Headers.HeaderBlock) (h : InterestsAccounted state.interests) :
    InterestsAccounted (absorb state outcome headers).state.interests := by
  simpa [absorb] using
    absorbEffects_accounted { state with connection := outcome.state } headers
      outcome.effects h

/-- Ask the session to drain and close.

The session stops accepting new interest and new publishes, tells the
subscriber the retained messages as its flush completes, and ends cleanly once
the flush it issues here is acknowledged and every request still pending has
settled — or when the caller reports the drain deadline.  A flush the connection
cannot issue is refused with the connection's own reason, which names the phase
that forbids it. -/
def drain (state : State) : Except CommandError Outcome := do
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match Connection.flush state.connection with
  | .error reason => throw (.connection reason)
  | .ok flushed =>
    let absorbed := absorb state flushed none
    pure { state := { absorbed.state with phase := .draining },
           effects := absorbed.effects }

/-- Close the session now.

The caller's close is clean: every pending request settles, the queued prefix is
handed over in order, at most one pending blocked message is counted once as
dropped, and exactly one `closed none` follows.  Closing an already closing or
closed session is a misuse and is refused. -/
def close (state : State) : Except CommandError Outcome := do
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  pure (closeReconcile state none)

/-! ## Commands while a replacement connection is awaited -/

/-- The bytes a publish carries, with the header block's encoding error kept as
a connection refusal.

This is the same wire command the connected path produces; the offline path
needs its size before it can decide whether the bounded pending writer has room. -/
def encodePublish (subject : String) (reply : Option String) (payload : Bytes)
    (headers : Option Headers.HeaderBlock) : Except String Bytes :=
  match headers with
  | none => .ok (encode (.pub subject reply payload))
  | some block =>
    match Headers.HeaderBlock.encode block with
    | .error error => .error s!"publish: invalid header block: {reprStr error}"
    | .ok headerBytes => .ok (encode (.hpub subject reply headerBytes payload))

/-- Publish while the client is reconnecting: validate the command, then hand
its whole wire command to the transport's bounded pending writer.

The threshold is Go's pre-append one: a command is refused when the pending byte
count is already at or above it, and an admitted command is appended whole even
when it crosses the threshold.  A zero threshold therefore refuses the first
offline publish.  The call does not consult the lost connection's INFO-derived
policy, which `Connection.disconnect` cleared; the replacement greeting supplies
the policy before buffered bytes are written. -/
def publishWhileReconnecting (state : State) (subject : String)
    (reply : Option String) (payload : Bytes)
    (headers : Option Headers.HeaderBlock) (pendingBytes threshold : Nat) :
    Except CommandError Outcome := do
  if !isPublishSubject subject then
    throw (.publishSubject subject)
  if let some target := reply then
    if !isPublishSubject target then
      throw (.publishSubject target)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match state.connection.phase with
  | .awaitingInfo => pure ()
  | _ => throw (.connection "publish: the connection is not reconnecting")
  let bytes ←
    match encodePublish subject reply payload headers with
    | .ok bytes => pure bytes
    | .error reason => throw (.connection reason)
  if pendingBytes ≥ threshold then
    throw .reconnectBufferExceeded
  return { state, effects := [.buffer bytes] }

/-- Subscribe while the client is reconnecting: record the interest in the
session and the connection's replay table, and write nothing until a replacement
greeting is answered.

The sid is allocated exactly as the connected path allocates it, so the caller's
handle and later deliveries name the same interest. -/
def subscribeWhileReconnecting (state : State) (subject : String)
    (queueGroup : Option String) (options : Options) :
    Except CommandError (String × Outcome) := do
  if !isSubscribeSubject subject then
    throw (.subscribeSubject subject)
  if let some queue := queueGroup then
    if !isQueueGroup queue then
      throw (.queueGroup queue)
  if !options.valid then
    throw (.capacity options.queueCapacity)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match state.connection.phase with
  | .awaitingInfo => pure ()
  | _ => throw (.connection "subscribe: the connection is not reconnecting")
  let sid := s!"s{state.nextSid}"
  let subscription : Connection.Subscription := { subject, queueGroup, sid }
  let interest : Interest := { subscription := { subject, queueGroup, sid }, options }
  return (sid,
    { state :=
        { state with
            connection :=
              { state.connection with
                  subscriptions := state.connection.subscriptions ++ [subscription] }
            interests := state.interests ++ [interest]
            nextSid := state.nextSid + 1 }
      effects := [] })

/-- Unsubscribe while the client is reconnecting.

The interest leaves both the session and the replay table, so the replacement
handshake has nothing to re-establish for it.  Withdrawing interest is not new
interest, so it is accepted in the same phases the connected path accepts it. -/
def unsubscribeWhileReconnecting (state : State) (sid : String) :
    Except CommandError Outcome := do
  match state.findInterest sid with
  | none => throw (.subscription sid)
  | some _ => pure ()
  match state.phase with
  | .closed cause => throw (.phase (.closed cause))
  | _ => pure ()
  match state.connection.phase with
  | .awaitingInfo => pure ()
  | _ => throw (.connection "unsubscribe: the connection is not reconnecting")
  return { state :=
             { state with
                 connection :=
                   { state.connection with
                       subscriptions :=
                         state.connection.subscriptions.filter
                           (fun other => other.sid != sid) }
                 interests :=
                   state.interests.filter (fun other => other.subscription.sid != sid) }
           effects := [] }

/-- Walk a request's opening commands into the replay table and the bounded
writer, in order.

A `SUB` adds its inbox to the connection's current-state table so replay
subscribes it before any buffered publish; a `PUB` is encoded once and either
admitted whole or refused at the pre-append threshold.  The recursion
accumulates effects in order, so the inbox subscription is established before
the request publish when the handshake replays. -/
def collectRequestStart (connection : Connection.State) (effects : List Request.Effect)
    (pendingBytes threshold : Nat) :
    Except CommandError (Connection.State × List Effect) :=
  match effects with
  | [] => .ok (connection, [])
  | effect :: rest =>
    match effect with
    | .subscribe inbox sid =>
      collectRequestStart
        { connection with
            subscriptions := connection.subscriptions ++ [{ subject := inbox, sid }] }
        rest pendingBytes threshold
    | .publish subject reply payload headers =>
      match encodePublish subject (some reply) payload headers with
      | .error reason => .error (.connection reason)
      | .ok bytes =>
        if pendingBytes ≥ threshold then
          .error .reconnectBufferExceeded
        else
          match collectRequestStart connection rest pendingBytes threshold with
          | .error error => .error error
          | .ok (connection, later) => .ok (connection, .buffer bytes :: later)
    | .unsubscribe _ => collectRequestStart connection rest pendingBytes threshold
    | .settle _ => collectRequestStart connection rest pendingBytes threshold

/-- Begin a request while the client is reconnecting.

The tracker records the request instance, its reply inbox and the caller's
deadline unchanged; the inbox becomes a replay-table entry so the replacement
handshake subscribes it before any buffered publish, and the request's `PUB`
joins the same bounded pending writer as an ordinary offline publish.  A request
that cannot be appended is refused before its instance is recorded. -/
def requestWhileReconnecting (state : State) (inboxId : String) (subject : String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock)
    (pendingBytes threshold : Nat) : Except CommandError (Nat × Outcome) := do
  if !isPublishSubject subject then
    throw (.publishSubject subject)
  if !isToken inboxId then
    throw (.inboxId inboxId)
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match state.connection.phase with
  | .awaitingInfo => pure ()
  | _ => throw (.connection "request: the connection is not reconnecting")
  let started := Request.request state.requests inboxId subject payload headers
  match collectRequestStart state.connection started.effects pendingBytes threshold with
  | .error error => throw error
  | .ok (connection, effects) =>
    return (started.handle,
      { state :=
          { state with
              connection := connection
              requests := started.state }
        effects })

/-- Record a flush the caller asked for while reconnecting.

The flush takes its number now, so the caller's waiter and the later `PONG` name
the same flush; its `PING` is written after the replacement handshake, which is
`resendFlushesOnRecovery`.  Nothing is written on the lost connection, and no
`PONG` from it can settle this flush because `Connection.disconnect` cleared the
old queue. -/
def flushWhileReconnecting (state : State) : Except CommandError (Nat × Outcome) := do
  match state.phase with
  | .open => pure ()
  | phase => throw (.phase phase)
  match state.connection.phase with
  | .awaitingInfo => pure ()
  | _ => throw (.connection "flush: the connection is not reconnecting")
  let id := state.connection.nextFlush
  return (id,
    { state :=
        { state with
            connection :=
              { state.connection with
                  pendingPings := state.connection.pendingPings ++ [.flush id]
                  nextFlush := id + 1 } }
      effects := [] })

/-! ## The caller's timers -/

/-- The caller's deadline for one request instance elapsed.

The settlement names the handle the caller supplied, so it settles only the
instance it names; a deadline for a settled or absent handle is a no-op.  When
the deadline settles the last request a draining session was waiting for, the
drain completes. -/
def onTimeout (state : State) (handle : Nat) : Outcome :=
  match state.phase with
  | .closed _ => { state, effects := [] }
  | _ =>
    let timed := Request.timeout state.requests handle
    match state.connection.phase with
    | .awaitingInfo =>
      -- During reconnect the inbox is only desired state: removing it from the
      -- replay table withdraws it without a wire command on a dead connection.
      let (connection, effects) :=
        timed.2.foldl
          (fun (acc : Connection.State × List Effect) effect =>
            match effect with
            | .settle settlement => (acc.1, acc.2 ++ [.settle settlement])
            | .unsubscribe sid =>
              ({ acc.1 with
                   subscriptions := acc.1.subscriptions.filter (fun other => other.sid != sid) },
               acc.2)
            | _ => acc)
          (state.connection, [])
      finishDrain { state := { state with connection, requests := timed.1 }, effects }
    | _ =>
      let state := { state with requests := timed.1 }
      finishDrain { state, effects := translateRequestEffects timed.2 }

/-- The caller's drain deadline elapsed.

While draining, this is the end of the wait: the session closes cleanly even if
the flush it issued was never acknowledged, so a server that has stopped
answering cannot hold the close forever.  In any other phase the deadline is a
late timer and carries out nothing. -/
def onDrainDeadline (state : State) : Outcome :=
  match state.phase with
  | .draining => closeReconcile state none
  | _ => { state, effects := [] }

/-! ## Driving the session with a trace -/

/-- One input to the session. -/
inductive Input where
  /-- A publish command. -/
  | publish (subject : String) (reply : Option String) (payload : Bytes)
  /-- A publish command carrying a header block. -/
  | publishWithHeaders (subject : String) (reply : Option String) (payload : Bytes)
      (headers : Headers.HeaderBlock)
  /-- A subscribe command. -/
  | subscribe (subject : String) (queueGroup : Option String) (options : Options)
  /-- An unsubscribe command. -/
  | unsubscribe (sid : String)
  /-- The caller took the oldest queued message of a subscription. -/
  | dequeue (sid : String)
  /-- A request command. -/
  | request (inboxId : String) (subject : String) (payload : Bytes)
  /-- A request command carrying a header block. -/
  | requestWithHeaders (inboxId : String) (subject : String) (payload : Bytes)
      (headers : Headers.HeaderBlock)
  /-- A drain command. -/
  | drain
  /-- A close command. -/
  | close
  /-- Bytes the server sent. -/
  | feed (bytes : Bytes)
  /-- A request deadline the caller reported. -/
  | timeout (handle : Nat)
  /-- The drain deadline the caller reported. -/
  | drainDeadline
  deriving Repr, BEq, Inhabited

/-- Apply one input: a refused command or a refused handshake carries out
nothing, so its effects are empty and the state is unchanged. -/
def stepInput (state : State) : Input → State × List Effect
  | .publish subject reply payload =>
    match publish state subject reply payload with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .publishWithHeaders subject reply payload headers =>
    match publish state subject reply payload (some headers) with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .subscribe subject queueGroup options =>
    match subscribe state subject queueGroup options with
    | .error _ => (state, [])
    | .ok (_, outcome) => (outcome.state, outcome.effects)
  | .unsubscribe sid =>
    match unsubscribe state sid with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .dequeue sid => dequeueInto state sid
  | .request inboxId subject payload =>
    match request state inboxId subject payload with
    | .error _ => (state, [])
    | .ok (_, outcome) => (outcome.state, outcome.effects)
  | .requestWithHeaders inboxId subject payload headers =>
    match request state inboxId subject payload (some headers) with
    | .error _ => (state, [])
    | .ok (_, outcome) => (outcome.state, outcome.effects)
  | .drain =>
    match drain state with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .close =>
    match close state with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .feed bytes =>
    match feed state bytes with
    | .error _ => (state, [])
    | .ok outcome => (outcome.state, outcome.effects)
  | .timeout handle =>
    let timed := onTimeout state handle
    (timed.state, timed.effects)
  | .drainDeadline =>
    let ended := onDrainDeadline state
    (ended.state, ended.effects)

/-- Apply a trace, accumulating every input's effects in order.

The body is an explicit `match` rather than equation arms: a `[]` equation arm
whose result type is a product elaborates its right-hand side against a function
type on this toolchain, and the explicit `match` avoids that. -/
def run (state : State) (trace : List Input) : State × List Effect :=
  match trace with
  | [] => (state, [])
  | input :: rest =>
    let first := stepInput state input
    let later := run first.1 rest
    (later.1, first.2 ++ later.2)

/-- One input of a trace, with the rest applied to the state it left. -/
theorem run_cons (state : State) (input : Input) (rest : List Input) :
    run state (input :: rest) =
      ((run (stepInput state input).1 rest).1,
        (stepInput state input).2 ++ (run (stepInput state input).1 rest).2) :=
  rfl

end Session
end Client
end Nats
