/-
  Invariants of the inbound payload limit.

  A server announces `max_payload` in `INFO` and may replace it with a later
  `INFO`.  The client's inbound path checks every delivered body against the
  limit the connection carries when the frame arrives.  Two properties follow:
  every delivered payload is within that limit, and a payload over it ends the
  client with one fatal close before any send or delivery from that frame or
  from the frames after it.

  The proofs lean on `Nats.Connection`'s own invariant bundle for two facts:
  a terminal connection emits nothing, and an `INFO`, `-ERR`, `PONG` or `+OK`
  frame can never deliver.  Only the `MSG`/`HMSG` path this module guards can
  produce a delivery, which is why its payload is the one the limit applies to.
-/
import Nats.Client.Inbound
import Nats.Connection.Invariants.Machine

namespace Nats
namespace Client
namespace Invariants
namespace Payload

open Nats.Wire
open Nats.Client.Inbound
open Nats.Connection.Invariants.Machine

/-! ## A delivery carries the payload of the frame that made it -/

/-- `failure` emits no `Deliver`: ending the connection delivers nothing. -/
private theorem failure_no_deliver (state : Connection.State) (cause : String)
    (delivery : Connection.Delivery) :
    Connection.Effect.deliver delivery ∉ (Connection.failure state cause).effects := by
  unfold Connection.failure
  cases state.phase <;> simp

/-- A delivery from `Connection.deliver` carries the payload it was handed. -/
private theorem deliver_member_payload {state : Connection.State} {subject sid : View}
    {replyTo : Option View} {header : Option View} {payload : View}
    {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈
      (Connection.deliver state subject sid replyTo header payload).effects) :
    delivery.payload = payload := by
  unfold Connection.deliver at h
  split at h
  · exact absurd h (failure_no_deliver _ _ _)
  · simp only [List.mem_singleton] at h
    injection h with heq
    rw [heq]

/-- A delivery recorded in an effect list's delivery list is an effect of that
list. -/
private theorem deliver_mem_of_mem_deliveriesOf {effects : List Connection.Effect}
    {delivery : Connection.Delivery}
    (h : delivery ∈ deliveriesOf effects) :
    Connection.Effect.deliver delivery ∈ effects := by
  unfold deliveriesOf at h
  rw [List.mem_filterMap] at h
  obtain ⟨effect, heffect, hsome⟩ := h
  cases effect with
  | deliver recorded =>
    simp only [Option.some.injEq] at hsome
    subst hsome
    exact heffect
  | send bytes => simp at hsome
  | flushAcked id => simp at hsome
  | report message => simp at hsome
  | closed cause => simp at hsome
  | flushClosed id => simp at hsome
  | stale => simp at hsome
  | authFailure message => simp at hsome

/-- A `MSG` step of the connection delivers the frame's own payload, or nothing
at all. -/
private theorem connection_step_msg_payload {state : Connection.State}
    {message : Nats.Wire.Msg} {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (Connection.step state (.msg message)).effects) :
    delivery.payload = message.payload := by
  cases hph : state.phase with
  | closed => simp [Connection.step, hph] at h
  | failed cause => simp [Connection.step, hph] at h
  | awaitingInfo => simp [Connection.step, hph, Connection.failure] at h
  | connected =>
    have hstep : Connection.step state (.msg message) =
        Connection.deliver state message.subject message.sid message.replyTo none
          message.payload := by
      simp [Connection.step, hph, Connection.applyFrame]
    rw [hstep] at h
    exact deliver_member_payload h
  | draining =>
    have hstep : Connection.step state (.msg message) =
        Connection.deliver state message.subject message.sid message.replyTo none
          message.payload := by
      simp [Connection.step, hph, Connection.applyFrame]
    rw [hstep] at h
    exact deliver_member_payload h

/-- An `HMSG` step of the connection delivers the frame's own payload, or
nothing at all. -/
private theorem connection_step_hmsg_payload {state : Connection.State}
    {message : Nats.Wire.HMsg} {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (Connection.step state (.hmsg message)).effects) :
    delivery.payload = message.payload := by
  cases hph : state.phase with
  | closed => simp [Connection.step, hph] at h
  | failed cause => simp [Connection.step, hph] at h
  | awaitingInfo => simp [Connection.step, hph, Connection.failure] at h
  | connected =>
    have hstep : Connection.step state (.hmsg message) =
        Connection.deliver state message.subject message.sid message.replyTo
          (some message.header) message.payload := by
      simp [Connection.step, hph, Connection.applyFrame]
    rw [hstep] at h
    exact deliver_member_payload h
  | draining =>
    have hstep : Connection.step state (.hmsg message) =
        Connection.deliver state message.subject message.sid message.replyTo
          (some message.header) message.payload := by
      simp [Connection.step, hph, Connection.applyFrame]
    rw [hstep] at h
    exact deliver_member_payload h

/-! ## The guard at a carried limit -/

/-- At a known carried limit the guard is the byte comparison against that
limit, with the fatal close on the failing side. -/
private theorem guarded_of_limit {state : Connection.State} {frame : ServerMessage}
    {payload : View} {limit : Nat} (hlimit : state.policy.maxPayload = some limit) :
    guarded state frame payload =
      (if payload.size ≤ limit then Connection.step state frame
       else Connection.failure state (oversizedCause limit payload)) := by
  unfold guarded
  rw [hlimit]

/-- A live `MSG` step is the guarded step. -/
private theorem step_msg_eq_guarded {state : Connection.State} {message : Nats.Wire.Msg}
    (hclosed : state.phase ≠ .closed)
    (hfailed : ∀ cause, state.phase ≠ .failed cause) :
    step state (.msg message) = guarded state (.msg message) message.payload := by
  cases hph : state.phase with
  | closed => exact absurd hph hclosed
  | failed cause => exact absurd hph (hfailed cause)
  | awaitingInfo => simp [step, hph]
  | connected => simp [step, hph]
  | draining => simp [step, hph]

/-- A live `HMSG` step is the guarded step. -/
private theorem step_hmsg_eq_guarded {state : Connection.State} {message : Nats.Wire.HMsg}
    (hclosed : state.phase ≠ .closed)
    (hfailed : ∀ cause, state.phase ≠ .failed cause) :
    step state (.hmsg message) = guarded state (.hmsg message) message.payload := by
  cases hph : state.phase with
  | closed => exact absurd hph hclosed
  | failed cause => exact absurd hph (hfailed cause)
  | awaitingInfo => simp [step, hph]
  | connected => simp [step, hph]
  | draining => simp [step, hph]

/-- A delivery from a live `MSG` step carries the frame's payload. -/
private theorem step_msg_payload_of_live {state : Connection.State}
    {message : Nats.Wire.Msg} {delivery : Connection.Delivery}
    (hclosed : state.phase ≠ .closed)
    (hfailed : ∀ cause, state.phase ≠ .failed cause)
    (h : Connection.Effect.deliver delivery ∈ (step state (.msg message)).effects) :
    delivery.payload = message.payload := by
  rw [step_msg_eq_guarded hclosed hfailed] at h
  unfold guarded at h
  split at h
  · exact connection_step_msg_payload h
  · split at h
    · exact connection_step_msg_payload h
    · exact absurd h (failure_no_deliver _ _ _)

/-- A delivery from a live `HMSG` step carries the frame's payload. -/
private theorem step_hmsg_payload_of_live {state : Connection.State}
    {message : Nats.Wire.HMsg} {delivery : Connection.Delivery}
    (hclosed : state.phase ≠ .closed)
    (hfailed : ∀ cause, state.phase ≠ .failed cause)
    (h : Connection.Effect.deliver delivery ∈ (step state (.hmsg message)).effects) :
    delivery.payload = message.payload := by
  rw [step_hmsg_eq_guarded hclosed hfailed] at h
  unfold guarded at h
  split at h
  · exact connection_step_hmsg_payload h
  · split at h
    · exact connection_step_hmsg_payload h
    · exact absurd h (failure_no_deliver _ _ _)

/-- A delivery from a `MSG` step carries the frame's payload. -/
private theorem step_msg_payload {state : Connection.State} {message : Nats.Wire.Msg}
    {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (step state (.msg message)).effects) :
    delivery.payload = message.payload := by
  cases hph : state.phase with
  | closed => simp [step, hph] at h
  | failed cause => simp [step, hph] at h
  | awaitingInfo =>
    exact step_msg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h
  | connected =>
    exact step_msg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h
  | draining =>
    exact step_msg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h

/-- A delivery from an `HMSG` step carries the frame's payload. -/
private theorem step_hmsg_payload {state : Connection.State} {message : Nats.Wire.HMsg}
    {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (step state (.hmsg message)).effects) :
    delivery.payload = message.payload := by
  cases hph : state.phase with
  | closed => simp [step, hph] at h
  | failed cause => simp [step, hph] at h
  | awaitingInfo =>
    exact step_hmsg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h
  | connected =>
    exact step_hmsg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h
  | draining =>
    exact step_hmsg_payload_of_live (by simp [hph])
      (by intro cause hc; simp [hph] at hc) h

/-! ## Frames without a payload never deliver -/

/-- For a frame that carries no payload the guarded layer is exactly the
connection's own step. -/
private theorem step_eq_connection_of_no_payload {state : Connection.State}
    {frame : ServerMessage} (hpayload : payloadOf frame = none) :
    step state frame = Connection.step state frame := by
  cases frame with
  | msg message => simp [payloadOf] at hpayload
  | hmsg message => simp [payloadOf] at hpayload
  | info json => cases hph : state.phase <;> simp [step, Connection.step, hph]
  | ok => cases hph : state.phase <;> simp [step, Connection.step, hph]
  | err message => cases hph : state.phase <;> simp [step, Connection.step, hph]
  | ping => cases hph : state.phase <;> simp [step, Connection.step, hph]
  | pong => cases hph : state.phase <;> simp [step, Connection.step, hph]

/-- A connection frame other than `MSG`/`HMSG` delivers nothing. -/
private theorem applyFrame_no_deliver {state : Connection.State} {frame : ServerMessage}
    (hpayload : payloadOf frame = none) {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (Connection.applyFrame state frame).effects) :
    False := by
  cases frame with
  | info json =>
    simp [Connection.applyFrame] at h
    exact update_noDeliver state json delivery h
  | msg message => simp [payloadOf] at hpayload
  | hmsg message => simp [payloadOf] at hpayload
  | ok => simp [Connection.applyFrame] at h
  | err message =>
    simp [Connection.applyFrame] at h
    exact complaint_noDeliver state message delivery h
  | ping => simp [Connection.applyFrame] at h
  | pong =>
    simp [Connection.applyFrame] at h
    exact acknowledged_noDeliver state delivery h

/-- A connection step of a frame other than `MSG`/`HMSG` delivers nothing. -/
private theorem connection_step_no_deliver {state : Connection.State}
    {frame : ServerMessage} (hpayload : payloadOf frame = none) :
    NoDeliver (Connection.step state frame).effects := by
  intro delivery h
  cases hph : state.phase with
  | closed => simp [Connection.step, hph] at h
  | failed cause => simp [Connection.step, hph] at h
  | awaitingInfo =>
    cases frame with
    | info json =>
      simp [Connection.step, hph] at h
      exact greet_noDeliver state json delivery h
    | msg message => simp [payloadOf] at hpayload
    | hmsg message => simp [payloadOf] at hpayload
    | ok => simp [Connection.step, hph] at h
    | err message =>
      simp [Connection.step, hph] at h
      exact complaint_noDeliver state message delivery h
    | ping => simp [Connection.step, hph, Connection.failure] at h
    | pong => simp [Connection.step, hph, Connection.failure] at h
  | connected =>
    have h' : Connection.Effect.deliver delivery ∈
        (Connection.applyFrame state frame).effects := by
      simpa [Connection.step, hph] using h
    exact applyFrame_no_deliver hpayload h'
  | draining =>
    have h' : Connection.Effect.deliver delivery ∈
        (Connection.applyFrame state frame).effects := by
      simpa [Connection.step, hph] using h
    exact applyFrame_no_deliver hpayload h'

/-! ## The per-frame bound -/

/-- Every delivery a single guarded step emits is within the limit the
connection carried before the frame. -/
private theorem step_delivery_bound (state : Connection.State) (frame : ServerMessage)
    (limit : Nat) (hlimit : state.policy.maxPayload = some limit)
    {delivery : Connection.Delivery}
    (h : Connection.Effect.deliver delivery ∈ (step state frame).effects) :
    delivery.payload.size ≤ limit := by
  cases frame with
  | msg message =>
    rw [step_msg_payload h]
    cases hph : state.phase with
    | closed => simp [step, hph] at h
    | failed cause => simp [step, hph] at h
    | awaitingInfo =>
      rw [step_msg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
    | connected =>
      rw [step_msg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
    | draining =>
      rw [step_msg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
  | hmsg message =>
    rw [step_hmsg_payload h]
    cases hph : state.phase with
    | closed => simp [step, hph] at h
    | failed cause => simp [step, hph] at h
    | awaitingInfo =>
      rw [step_hmsg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
    | connected =>
      rw [step_hmsg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
    | draining =>
      rw [step_hmsg_eq_guarded (by simp [hph]) (by intro cause hc; simp [hph] at hc)] at h
      rw [guarded_of_limit hlimit] at h
      split at h
      · assumption
      · exact absurd h (failure_no_deliver _ _ _)
  | info json =>
    have hconn := h
    rw [step_eq_connection_of_no_payload (state := state) (frame := .info json) (by rfl)] at hconn
    exact absurd hconn
      (connection_step_no_deliver (state := state) (frame := .info json) (by rfl) delivery)
  | ok =>
    have hconn := h
    rw [step_eq_connection_of_no_payload (state := state) (frame := .ok) (by rfl)] at hconn
    exact absurd hconn
      (connection_step_no_deliver (state := state) (frame := .ok) (by rfl) delivery)
  | err message =>
    have hconn := h
    rw [step_eq_connection_of_no_payload (state := state) (frame := .err message) (by rfl)] at hconn
    exact absurd hconn
      (connection_step_no_deliver (state := state) (frame := .err message) (by rfl) delivery)
  | ping =>
    have hconn := h
    rw [step_eq_connection_of_no_payload (state := state) (frame := .ping) (by rfl)] at hconn
    exact absurd hconn
      (connection_step_no_deliver (state := state) (frame := .ping) (by rfl) delivery)
  | pong =>
    have hconn := h
    rw [step_eq_connection_of_no_payload (state := state) (frame := .pong) (by rfl)] at hconn
    exact absurd hconn
      (connection_step_no_deliver (state := state) (frame := .pong) (by rfl) delivery)

/-! ## The frame trace -/

/-- Every delivery in the frame walk's log is within the limit carried at its
frame.

The induction is the walk itself: a delivery in the head frame's log is bounded
by `step_delivery_bound` at the state the frame was applied to, and a delivery
in the tail is bounded by the induction hypothesis at the state the head left
behind. -/
private theorem run_log_bound (state : Connection.State) (frames : List ServerMessage) :
    ∀ (limit : Nat) (delivery : Connection.Delivery),
      (some limit, delivery) ∈ (run state frames).2 →
      delivery.payload.size ≤ limit := by
  induction frames generalizing state with
  | nil =>
    intro limit delivery h
    simp [run] at h
  | cons frame rest ih =>
    intro limit delivery h
    simp only [run, List.mem_append, List.mem_map, Prod.mk.injEq] at h
    rcases h with ⟨logged, hlogged, hlimit, rfl⟩ | hrest
    · exact step_delivery_bound state frame limit hlimit
        (deliver_mem_of_mem_deliveriesOf hlogged)
    · exact ih (step state frame).state limit delivery hrest

/-- A successful `feedLog` is the byte-level read. -/
private theorem feedLog_ok_read {state : Connection.State} {bytes : Bytes}
    {pair : Connection.Outcome × List (Option Nat × Connection.Delivery)}
    (h : feedLog state bytes = .ok pair) :
    pair = Inbound.readBytes state bytes := by
  unfold feedLog at h
  split at h
  · cases h
  · cases h
  · have hread : Inbound.readBytes state bytes = pair := by
      simpa only [Except.ok.injEq] using h
    exact hread.symm
  · have hread : Inbound.readBytes state bytes = pair := by
      simpa only [Except.ok.injEq] using h
    exact hread.symm
  · have hread : Inbound.readBytes state bytes = pair := by
      simpa only [Except.ok.injEq] using h
    exact hread.symm

/-- The byte-level read's log is the frame walk's log for the frames the
splitter found. -/
private theorem read_log (state : Connection.State) (bytes : Bytes) :
    (Inbound.readBytes state bytes).2 =
      (run { state with buffer := Buffer.empty }
        (takeFrames (state.buffer.append bytes).view []).1).2 := by
  unfold Inbound.readBytes
  cases htake : takeFrames (state.buffer.append bytes).view [] with
  | mk frames rest =>
    cases rest with
    | error message => rfl
    | ok leftover => rfl

set_option linter.unusedVariables false in
/-- Every message the inbound path delivers is within the payload limit the
connection carried at the frame that delivered it.

`feedLog` is the same frame walk as `feed`, with each delivery paired with the
limit read before its frame was applied.  `hlog` ties that log to the outcome's
own effects: its delivery list is exactly the messages the outcome delivers, in
order, so a delivery in `outcome.effects` is a delivery in the log and cannot be
left out of the statement.  A later `INFO` replaces the carried limit, so the
pairing, not a fixed greeting value, is what the statement is about.

The binding is a premise of the claim rather than an input to its proof: it
stays named so a reader of `#print` sees what the bound is relative to. -/
theorem delivered_payload_within_carried_max_payload
    (state : Connection.State) (bytes : Bytes) {outcome : Connection.Outcome}
    {log : List (Option Nat × Connection.Delivery)}
    (hfeed : feedLog state bytes = .ok (outcome, log))
    (hlog : log.map Prod.snd = deliveriesOf outcome.effects)
    {limit : Nat} {delivery : Connection.Delivery}
    (hdelivery : (some limit, delivery) ∈ log) :
    delivery.payload.size ≤ limit := by
  have hpair : (outcome, log) = Inbound.readBytes state bytes := feedLog_ok_read hfeed
  have hlogeq : log = (Inbound.readBytes state bytes).2 := by
    rw [← hpair]
  rw [hlogeq, read_log] at hdelivery
  exact run_log_bound _ _ limit delivery hdelivery

/-! ## The fatal close -/

/-- `failure` on a live state carries the cause, fails the phase, and its only
effect is the close. -/
private theorem failure_effects_live {state : Connection.State} (hlive : Live state)
    (cause : String) :
    (Connection.failure state cause).effects = [.closed (some cause)] := by
  obtain ⟨hclosed, hfailed⟩ := hlive
  unfold Connection.failure
  cases hph : state.phase with
  | closed => exact absurd hph hclosed
  | failed c => exact absurd hph (hfailed c)
  | awaitingInfo => simp
  | connected => simp
  | draining => simp

/-- `failure` on a live state leaves the phase failed with that cause. -/
private theorem failure_phase_live {state : Connection.State} (hlive : Live state)
    (cause : String) :
    (Connection.failure state cause).state.phase = .failed cause := by
  obtain ⟨hclosed, hfailed⟩ := hlive
  unfold Connection.failure
  cases hph : state.phase with
  | closed => exact absurd hph hclosed
  | failed c => exact absurd hph (hfailed c)
  | awaitingInfo => simp
  | connected => simp
  | draining => simp

/-- A live `MSG` whose payload is over the carried limit ends the client with
exactly the fatal close. -/
private theorem step_oversized (state : Connection.State) (limit : Nat) (payload : View)
    (hlive : Live state) (hlimit : state.policy.maxPayload = some limit)
    (hover : limit < payload.size)
    {frame : ServerMessage} (hpayload : payloadOf frame = some payload) :
    step state frame = Connection.failure state (oversizedCause limit payload) := by
  obtain ⟨hclosed, hfailed⟩ := hlive
  cases frame with
  | msg message =>
    have hpay : message.payload = payload := by simpa [payloadOf] using hpayload
    rw [step_msg_eq_guarded (state := state) (message := message) hclosed hfailed,
      guarded_of_limit hlimit, hpay]
    have hgt : ¬ payload.size ≤ limit := by omega
    simp [hgt]
  | hmsg message =>
    have hpay : message.payload = payload := by simpa [payloadOf] using hpayload
    rw [step_hmsg_eq_guarded (state := state) (message := message) hclosed hfailed,
      guarded_of_limit hlimit, hpay]
    have hgt : ¬ payload.size ≤ limit := by omega
    simp [hgt]
  | info json => simp [payloadOf] at hpayload
  | ok => simp [payloadOf] at hpayload
  | err message => simp [payloadOf] at hpayload
  | ping => simp [payloadOf] at hpayload
  | pong => simp [payloadOf] at hpayload

/-- A failed state ignores every later frame: the walk keeps the state. -/
private theorem run_terminal_state (state : Connection.State) (cause : String)
    (h : state.phase = .failed cause) (frames : List ServerMessage) :
    (run state frames).1.state = state := by
  induction frames generalizing state with
  | nil => rfl
  | cons frame rest ih =>
    have hstep : step state frame = { state, effects := [] } := by simp [step, h]
    simp [run, hstep, ih state h]

/-- A failed state ignores every later frame: the walk emits nothing. -/
private theorem run_terminal_effects (state : Connection.State) (cause : String)
    (h : state.phase = .failed cause) (frames : List ServerMessage) :
    (run state frames).1.effects = [] := by
  induction frames generalizing state with
  | nil => rfl
  | cons frame rest ih =>
    have hstep : step state frame = { state, effects := [] } := by simp [step, h]
    simp [run, hstep, ih state h]

/-- A decoded payload larger than the carried limit ends the client with one
fatal close, and neither that frame nor any later frame in the same walk sends
or delivers.

The frame's own effects are the single close, so the over-limit body never
reaches a delivery; every later frame meets a failed connection, which ignores
it. -/
theorem oversized_payload_fails_before_effects
    (state : Connection.State) (limit : Nat) (payload : View)
    (hlive : Live state) (hlimit : state.policy.maxPayload = some limit)
    (hover : limit < payload.size)
    {frame : ServerMessage} (hpayload : payloadOf frame = some payload)
    (rest : List ServerMessage) :
    (step state frame).effects = [.closed (some (oversizedCause limit payload))] ∧
    (feedFrames state (frame :: rest)).effects =
      [.closed (some (oversizedCause limit payload))] ∧
    (feedFrames state (frame :: rest)).state.phase =
      .failed (oversizedCause limit payload) := by
  have hstep : step state frame = Connection.failure state (oversizedCause limit payload) :=
    step_oversized state limit payload hlive hlimit hover hpayload
  have hfailed : (Connection.failure state (oversizedCause limit payload)).state.phase =
      .failed (oversizedCause limit payload) :=
    failure_phase_live hlive _
  have hrstate : (run (Connection.failure state (oversizedCause limit payload)).state rest).1.state
      = (Connection.failure state (oversizedCause limit payload)).state :=
    run_terminal_state _ _ hfailed rest
  have hreffects : (run (Connection.failure state (oversizedCause limit payload)).state rest).1.effects
      = [] :=
    run_terminal_effects _ _ hfailed rest
  have houtcome : feedFrames state (frame :: rest) =
      { state := (Connection.failure state (oversizedCause limit payload)).state,
        effects := [.closed (some (oversizedCause limit payload))] } := by
    unfold feedFrames
    simp only [run]
    rw [hstep, failure_effects_live hlive]
    rw [hrstate, hreffects]
    simp
  refine ⟨?_, ?_, ?_⟩
  · rw [hstep, failure_effects_live hlive]
  · rw [houtcome]
  · rw [houtcome]
    exact hfailed

/-! ## Literal witnesses -/

/-- A connected machine with one live subscription and a five-byte carried
limit. -/
def limitFive : Connection.State :=
  { phase := .connected
    policy := { maxPayload := some 5 }
    subscriptions := [{ subject := "news", sid := "1" }] }

/-- The five-byte payload exactly at that limit. -/
def atLimitFrame : ServerMessage :=
  .msg { subject := viewOfString "news", sid := viewOfString "1",
         payload := viewOfString "AAAAA" }

/-- A payload exactly at the carried limit is delivered. -/
example : (feedFrames limitFive [atLimitFrame]).effects =
    [.deliver { subject := viewOfString "news", sid := viewOfString "1",
                payload := viewOfString "AAAAA" }] := by
  rfl

/-- A connected machine with one live subscription and a four-byte carried
limit. -/
def limitFour : Connection.State :=
  { phase := .connected
    policy := { maxPayload := some 4 }
    subscriptions := [{ subject := "news", sid := "1" }] }

/-- The limit-plus-one payload, followed by a `PING`. -/
def overLimitTrace : List ServerMessage :=
  [.msg { subject := viewOfString "news", sid := viewOfString "1",
          payload := viewOfString "AAAAA" }, .ping]

/-- The over-limit payload ends the client with one fatal close and no later
`PONG`, so the `PING` after it produced nothing. -/
example : (feedFrames limitFour overLimitTrace).effects =
    [.closed (some (oversizedCause 4 (viewOfString "AAAAA")))] := by
  rfl

/-- The same trace leaves the client failed with that cause. -/
example : (feedFrames limitFour overLimitTrace).state.phase =
    .failed (oversizedCause 4 (viewOfString "AAAAA")) := by
  rfl

/-- The literal over-limit witness instantiates the fatal-close theorem: the
frame's effects are the single close, and so are the whole walk's. -/
example : (feedFrames limitFour overLimitTrace).effects =
    [.closed (some (oversizedCause 4 (viewOfString "AAAAA")))] :=
  (oversized_payload_fails_before_effects limitFour 4 (viewOfString "AAAAA")
    (by
      refine ⟨?_, ?_⟩
      · intro h
        simp [limitFour] at h
      · intro cause h
        simp [limitFour] at h)
    rfl (by decide)
    (frame := .msg { subject := viewOfString "news", sid := viewOfString "1",
                     payload := viewOfString "AAAAA" }) rfl
    [.ping]).2.1

end Payload
end Invariants
end Client
end Nats
