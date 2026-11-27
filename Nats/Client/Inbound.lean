/-
  The client's inbound path over `Nats.Connection`.

  `Nats.Connection.feed` applies whatever frames a server sends.  That is right
  for a server that keeps to the connection's stated limits, but the payload
  limit `INFO` announces is a byte boundary this client enforces on what it
  delivers as well: a body over the carried limit ends the connection instead of
  reaching a caller, so no caller sees a payload past the size the connection
  was told to expect.

  This module walks the decoded frames in order and checks each `MSG`/`HMSG`
  payload against the limit the connection carries *at that frame*.  The limit
  lives in `Connection.State.policy`, which a later `INFO` replaces, so a frame
  that follows an `INFO` is measured against the new limit rather than the
  greeting's.  An over-limit payload is terminal: the client ends with one
  `closed` effect carrying the cause, and the frames after it contribute no
  effect, so nothing is sent or delivered after the frame that crossed the
  limit.  Earlier effects keep their order, because the walk accumulates them
  with `++`.

  The comparison is on the payload's byte count — `ByteArray.size` — because
  that is what the server counts and what `MSG`/`PUB` write into their headers,
  not a `String` length.  The layer stays pure: it imports no transport, and
  `feed` is a total function from a state and bytes to the outcome a transport
  would carry out.
-/
import Nats.Connection
import Nats.Connection.Invariants.Wire

namespace Nats
namespace Client
namespace Inbound

open Nats.Wire

/-! ## The carried payload limit -/

/-- The payload a decoded frame would deliver, when the frame carries one. -/
def payloadOf : ServerMessage → Option Bytes
  | .msg message => some message.payload
  | .hmsg message => some message.payload
  | _ => none

/-- The cause an over-limit payload ends the client with.  It names both byte
counts, so the diagnostic says which limit the peer crossed. -/
def oversizedCause (limit : Nat) (payload : Bytes) : String :=
  s!"the server delivered a {payload.size}-byte payload, over the {limit}-byte limit it announced"

/-- A state that can still receive frames: a terminal connection ignores every
frame, so its limit cannot end anything. -/
def Live (state : Connection.State) : Prop :=
  state.phase ≠ .closed ∧ (∀ cause, state.phase ≠ .failed cause)

/-! ## The guarded frame step -/

/-- Apply the frame for a payload that must be checked first.

The payload is compared against the limit the connection carries now, before
`Nats.Connection.step` is given the frame, so an over-limit payload never
reaches the delivery path. -/
def guarded (state : Connection.State) (frame : ServerMessage) (payload : Bytes) :
    Connection.Outcome :=
  match state.policy.maxPayload with
  | none => Connection.step state frame
  | some limit =>
    if payload.size ≤ limit then
      Connection.step state frame
    else
      Connection.failure state (oversizedCause limit payload)

/-- Apply one inbound frame, ending the client before delivery when the frame's
payload is over the carried limit.

A terminal connection ignores the frame, exactly as `Nats.Connection.step`
does, so no effect can follow the one that ended it.  Every other frame is the
connection's own transition, which is why the guarded layer changes nothing
about a frame that carries no payload. -/
def step (state : Connection.State) (frame : ServerMessage) : Connection.Outcome :=
  match state.phase with
  | .closed => { state, effects := [] }
  | .failed _ => { state, effects := [] }
  | _ =>
    match frame with
    | .msg message => guarded state frame message.payload
    | .hmsg message => guarded state frame message.payload
    | _ => Connection.step state frame

/-! ## Applying a frame trace -/

/-- The deliveries an effect list carries, in order. -/
def deliveriesOf (effects : List Connection.Effect) : List Connection.Delivery :=
  effects.filterMap (fun effect =>
    match effect with
    | .deliver delivery => some delivery
    | _ => none)

/-- Apply whole frames in order, returning both the outcome and, for every
delivery, the payload limit the connection carried at the frame that produced
it.

The frame walk is the one `feed` performs: `feedFrames` is this function's
outcome, and the second component records what that walk delivered without
changing it.  A delivery is paired with `state.policy.maxPayload` read before
the frame is applied, which is the limit a later `INFO` moves. -/
def run (state : Connection.State) (frames : List ServerMessage) :
    Connection.Outcome × List (Option Nat × Connection.Delivery) :=
  match frames with
  | [] => ({ state, effects := [] }, [])
  | frame :: rest =>
    let first := step state frame
    let later := run first.state rest
    ({ state := later.1.state, effects := first.effects ++ later.1.effects },
     (deliveriesOf first.effects).map (fun delivery => (state.policy.maxPayload, delivery))
       ++ later.2)

/-- The outcome of applying whole frames under the carried limit. -/
def feedFrames (state : Connection.State) (frames : List ServerMessage) :
    Connection.Outcome :=
  (run state frames).1

/-- Split a buffer into whole frames, in order, and what is left of it: either a
frame that is not complete yet, or the reason the front of the buffer cannot
become one.

This is the decoder walk `Nats.Connection.feed` uses, kept here so the guarded
layer walks the same frames and a statement can name the frames a read applied.
The recursion terminates on `buf.size`: every successful `decode` strictly
consumes bytes, so each step hands the recursive call a strictly smaller
buffer. -/
def takeFrames (buf : Bytes) (frames : List ServerMessage) :
    List ServerMessage × Except String Bytes :=
  match _hdecode : decode buf with
  | .ok none => (frames.reverse, .ok buf)
  | .error message => (frames.reverse, .error message)
  | .ok (some (frame, rest)) => takeFrames rest (frame :: frames)
termination_by buf.size
decreasing_by exact Nats.Connection.Invariants.Wire.decode_success_strictly_consumes _hdecode

/-- Read one buffer for a nonterminal state: the outcome and the delivery log.

The splitter's report decides whether the read keeps an unfinished frame, ends
after a malformed one, or applied whole frames only; the delivery log is the
frame walk's own record either way. -/
def readBytes (state : Connection.State) (bytes : Bytes) :
    Connection.Outcome × List (Option Nat × Connection.Delivery) :=
  match takeFrames (state.buffer ++ bytes) [] with
  | (frames, rest) =>
    let walked := run { state with buffer := ByteArray.empty } frames
    let outcome := walked.1
    let log := walked.2
    match rest with
    | .error message =>
      let ended := Connection.failure outcome.state s!"malformed server frame: {message}"
      ({ state := ended.state, effects := outcome.effects ++ ended.effects }, log)
    | .ok leftover =>
      ({ outcome with state := { outcome.state with buffer := leftover } }, log)

/-- Feed bytes, keeping the delivery log alongside the outcome.

A terminal connection refuses the read, as `Nats.Connection.feed` does.  A
malformed suffix still ends the connection after the frames before it, but the
failure adds no delivery of its own, so it cannot hide an over-limit frame's
close. -/
def feedLog (state : Connection.State) (bytes : Bytes) :
    Except String (Connection.Outcome × List (Option Nat × Connection.Delivery)) :=
  match state.phase with
  | .closed => .error "feed: the connection is closed"
  | .failed cause => .error s!"feed: the connection failed: {cause}"
  | .awaitingInfo => .ok (readBytes state bytes)
  | .connected => .ok (readBytes state bytes)
  | .draining => .ok (readBytes state bytes)

/-- Feed bytes from the server under the carried payload limit.

Anything after the last whole frame stays in the state as a buffer, a malformed
frame ends the connection after the frames before it, and a frame that ends the
connection leaves every later frame in the same read without effect. -/
def feed (state : Connection.State) (bytes : Bytes) : Except String Connection.Outcome :=
  (feedLog state bytes).map Prod.fst

end Inbound
end Client
end Nats
