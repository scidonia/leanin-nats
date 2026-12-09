/-
  Invariants of the connection machine.

  The machine in `Nats.Connection` is pure data and functions: every operation
  takes a `State` and returns either an `Outcome` (a next state and the effects
  a transport and the caller's subscribers would carry out) or a refusal.  The
  theorems here say what remains true of every state an operation can reach, and
  of every effect an operation can emit.  They say nothing about a server: a
  scripted byte sequence establishes what the client emits for those bytes, not
  what a NATS server accepts.

  The claims are stated over the transition relation `Step`, whose constructors
  are exactly the public caller commands, one decoded server frame, and a batch
  of bytes handed to `feed`.  `Reachable` closes the relation from `start`, and
  `Reaches` is the forward closure used for "no operation after this one".

  One boundary is deliberate.  `Nats.Connection`'s frame splitter `takeFrames`
  is private, so no statement here can name it, and the theorems in this module
  say what follows from the splitter's report rather than from the splitter
  itself: the malformed-frame theorem below characterises the machine's answer
  to that report — the `failure` it builds from the report's text — and proves
  that the effects the frames produced before it are an earlier prefix while the
  report itself adds no `Send`.  Which inputs the splitter rejects, and that a
  decoder error reaches this branch, are established in `Nats.Connection` by the
  splitter's totality and `feed_refines_decoded_frames` (C34), over
  `DecodeTrace`; nothing in either module says anything about a server.
-/
import Nats.Connection

namespace Nats
namespace Connection
namespace Invariants
namespace Machine

open Nats.Wire

/-! ## Operations and the transition relation -/

/-- One thing the machine can be asked to do: a caller command, one decoded
server frame, or a read's worth of bytes. -/
inductive Operation where
  /-- Publish a payload. -/
  | publish (subject : String) (replyTo : Option String) (payload : Bytes)
  /-- Publish a payload with a header block. -/
  | publishWithHeaders (subject : String) (replyTo : Option String) (payload : Bytes)
      (headers : Nats.Headers.HeaderBlock)
  /-- Subscribe to a subject under a sid. -/
  | subscribe (subject : String) (queueGroup : Option String) (sid : String)
  /-- Unsubscribe, optionally after a number of messages. -/
  | unsubscribe (sid : String) (maxMsgs : Option Nat)
  /-- Ask the server to confirm everything sent so far. -/
  | flush
  /-- Close the connection. -/
  | close
  /-- Apply one decoded server frame. -/
  | frame (frame : ServerMessage)
  /-- Apply the bytes of one read. -/
  | feed (bytes : Bytes)

/-- One transition the machine can perform: the operation it ran, the effects it
emitted in order, and the state it left.  Each constructor requires the operation
to have succeeded, so a caller command the phase refuses has no transition here;
its refusal is an `Except.error` and nothing reaches `Send`. -/
inductive Step : State → Operation → List Effect → State → Prop where
  /-- A publish that was accepted. -/
  | publish (s : State) (subject : String) (replyTo : Option String) (payload : Bytes)
      (out : Outcome)
      (h : Nats.Connection.publish s subject replyTo payload = .ok out) :
      Step s (.publish subject replyTo payload) out.effects out.state
  /-- A header-bearing publish that was accepted. -/
  | publishWithHeaders (s : State) (subject : String) (replyTo : Option String)
      (payload : Bytes) (headers : Nats.Headers.HeaderBlock) (out : Outcome)
      (h : Nats.Connection.publish s subject replyTo payload (some headers) = .ok out) :
      Step s (.publishWithHeaders subject replyTo payload headers) out.effects out.state
  /-- A subscribe that was accepted. -/
  | subscribe (s : State) (subject : String) (queueGroup : Option String) (sid : String)
      (out : Outcome)
      (h : Nats.Connection.subscribe s subject queueGroup sid = .ok out) :
      Step s (.subscribe subject queueGroup sid) out.effects out.state
  /-- An unsubscribe that was accepted. -/
  | unsubscribe (s : State) (sid : String) (maxMsgs : Option Nat) (out : Outcome)
      (h : Nats.Connection.unsubscribe s sid maxMsgs = .ok out) :
      Step s (.unsubscribe sid maxMsgs) out.effects out.state
  /-- A flush that was accepted. -/
  | flush (s : State) (out : Outcome)
      (h : Nats.Connection.flush s = .ok out) :
      Step s .flush out.effects out.state
  /-- A close that was accepted. -/
  | close (s : State) (out : Outcome)
      (h : Nats.Connection.close s = .ok out) :
      Step s .close out.effects out.state
  /-- One decoded server frame, applied by `step`. -/
  | frame (s : State) (frame : ServerMessage) :
      Step s (.frame frame) (Nats.Connection.step s frame).effects
        (Nats.Connection.step s frame).state
  /-- One read, applied by `feed`. -/
  | feed (s : State) (bytes : Bytes) (out : Outcome)
      (h : Nats.Connection.feed s bytes = .ok out) :
      Step s (.feed bytes) out.effects out.state

/-- The states the machine can actually occupy: `start`, and whatever a
transition reaches.  A `State` is a bag of fields, so this is what says the bag
was produced by the machine rather than chosen by hand. -/
inductive Reachable : State → Prop where
  /-- Every credential and signer starts a machine. -/
  | start (credential : Option Credential) (signer : Auth.Signer) :
      Reachable (Nats.Connection.start credential signer)
  /-- A transition from a reachable state reaches its next state. -/
  | step {s : State} {op : Operation} {e : List Effect} {t : State}
      (hs : Reachable s) (h : Step s op e t) : Reachable t

/-- `Reaches s t` holds when a finite sequence of transitions takes the machine
from `s` to `t`. -/
inductive Reaches : State → State → Prop where
  /-- Every state reaches itself, by no transition at all. -/
  | refl (s : State) : Reaches s s
  /-- One transition extends a reachability claim. -/
  | step {s : State} {op : Operation} {e : List Effect} {t u : State}
      (h : Step s op e t) (ht : Reaches t u) : Reaches s u

/-! ## What "no send", "no acknowledgement" and "terminal" mean -/

/-- No effect in the list is a `Send`. -/
def NoSend (effects : List Effect) : Prop :=
  ∀ effect ∈ effects, ∀ bytes, effect ≠ .send bytes

/-- No effect in the list is a `flushAcked`. -/
def NoAck (effects : List Effect) : Prop :=
  ∀ effect ∈ effects, ∀ id, effect ≠ .flushAcked id

/-- The connection has ended: it is closed, or it failed with a cause. -/
def Terminal (s : State) : Prop := s.phase = .closed ∨ ∃ cause, s.phase = .failed cause

/-- The effects of applying a decoded batch of frames, starting from the state
`feed` starts from for `s`: the buffered bytes are dropped because they are part
of the batch being applied. -/
def stepBatch (s : State) (frames : List ServerMessage) : Outcome :=
  stepAll frames { state := { s with buffer := Buffer.empty }, effects := [] }

/-! ## Operations that never send -/

/-- `failure` leaves a terminal phase: it keeps an already terminal phase and
otherwise fails with its cause. -/
theorem failure_terminal (s : State) (cause : String) :
    Terminal (failure s cause).state := by
  unfold Nats.Connection.failure Terminal
  cases hph : s.phase <;> simp [hph]

/-- `failure` emits no `Send`: its effects are empty or the single close effect. -/
theorem failure_noSend (s : State) (cause : String) :
    NoSend (failure s cause).effects := by
  unfold Nats.Connection.failure NoSend
  cases hph : s.phase <;> simp [hph]

/-- `failure` emits no flush acknowledgement. -/
theorem failure_noAck (s : State) (cause : String) :
    NoAck (failure s cause).effects := by
  unfold Nats.Connection.failure NoAck
  cases hph : s.phase <;> simp [hph]

/-- `deliver` emits no `Send`: a delivery is a `Deliver` effect, and a delivery
for an unknown sid ends the connection, whose close effect is not a `Send`. -/
theorem deliver_noSend (s : State) (subject sid : View) (replyTo : Option View)
    (header : Option View) (payload : View) :
    NoSend (Nats.Connection.deliver s subject sid replyTo header payload).effects := by
  unfold Nats.Connection.deliver NoSend
  split
  · exact failure_noSend s _
  · simp

/-- `deliver` emits no flush acknowledgement. -/
theorem deliver_noAck (s : State) (subject sid : View) (replyTo : Option View)
    (header : Option View) (payload : View) :
    NoAck (Nats.Connection.deliver s subject sid replyTo header payload).effects := by
  unfold Nats.Connection.deliver NoAck
  split
  · exact failure_noAck s _
  · simp

/-- Applying a later `INFO` emits no `Send`: it either updates the policy or ends
the connection. -/
theorem update_noSend (s : State) (json : String) :
    NoSend (update s json).effects := by
  unfold update NoSend
  split
  · exact failure_noSend s _
  · simp

/-- Applying a later `INFO` emits no flush acknowledgement. -/
theorem update_noAck (s : State) (json : String) :
    NoAck (update s json).effects := by
  unfold update NoAck
  split
  · exact failure_noAck s _
  · simp

/-- A complaint emits no `Send`: a report, an authorization-failure report and a
failure are all send-free. -/
theorem complaint_noSend (s : State) (message : String) :
    NoSend (complaint s message).effects := by
  unfold complaint NoSend
  split
  · simp
  · split
    · simp
    · exact failure_noSend s message

/-- A complaint emits no flush acknowledgement. -/
theorem complaint_noAck (s : State) (message : String) :
    NoAck (complaint s message).effects := by
  unfold complaint NoAck
  split
  · simp
  · split
    · simp
    · exact failure_noAck s message

/-- A successful handshake was not refused for TLS: the greeting's demand is one
the connection's carrier meets. -/
theorem handshake_tls_demand_met {s : State} {info : Nats.Info.Info} {out : Outcome}
    (h : handshake s info = .ok out) : tlsDemandUnmet s info = false := by
  unfold handshake at h
  by_cases hfailed : tlsDemandUnmet s info = true
  · simp [hfailed] at h
    cases h
  · cases hidden : tlsDemandUnmet s info with
    | false => rfl
    | true => exact absurd hidden hfailed

/-- A greeting that requires TLS is answered only over a carrier that
established verified TLS: the machine speaks no TLS itself, so a plaintext
carrier never emits its `CONNECT`. -/
theorem handshake_tls_requires_verified_carrier {s : State} {info : Nats.Info.Info}
    {out : Outcome} (h : handshake s info = .ok out) (htls : info.tlsRequired = true) :
    s.carrierTlsEstablished = true := by
  have hmet := handshake_tls_demand_met h
  cases hcarrier : s.carrierTlsEstablished with
  | true => rfl
  | false => simp [tlsDemandUnmet, htls, hcarrier] at hmet

/-- The greeting that requires TLS is accepted once the carrier has established
verified TLS, and the `CONNECT` it produces declares TLS. -/
theorem handshake_accepts_verified_carrier :
    handshake { carrierTlsEstablished := true } { tlsRequired := true } =
      .ok
        { state := { carrierTlsEstablished := true, phase := .connected }
          effects :=
            [.send (encode (.connect
              "{\"verbose\":false,\"pedantic\":false,\"tls_required\":true,\"name\":\"\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1}"))] } := by
  rfl

/-- A successful handshake emits no flush acknowledgement: its only effect is
`CONNECT`. -/
theorem handshake_noAck {s : State} {info : Nats.Info.Info} {out : Outcome}
    (h : handshake s info = .ok out) : NoAck out.effects := by
  have hmet : tlsDemandUnmet s info = false := handshake_tls_demand_met h
  unfold handshake at h
  simp [hmet] at h
  by_cases hauth : info.authRequired = true ∧ s.credential = none
  · simp [hauth] at h
    cases h
  · simp [hauth] at h
    cases hcred : s.credential with
    | none => simp [hcred] at h; cases h; simp [NoAck]
    | some credential =>
      simp [hcred] at h
      cases hf : credential.fields info.nonce s.signer with
      | error e => rw [hf] at h; cases h
      | ok fields => rw [hf] at h; cases h; simp [NoAck]

/-- Applying a greeting emits no flush acknowledgement: it is either a handshake
or a `failure`. -/
theorem greet_noAck (s : State) (json : String) :
    NoAck (greet s json).effects := by
  unfold greet
  split
  · exact failure_noAck s _
  · split
    · exact failure_noAck s _
    · exact handshake_noAck (by assumption)

/-- Acknowledging a flush emits no `Send`: its effects are the acknowledgement
and, when draining completes, the close effect. -/
theorem acknowledged_noSend (s : State) : NoSend (acknowledged s).effects := by
  unfold acknowledged
  split
  · simp [NoSend]
  · rename_i purpose rest _
    cases hph : s.phase <;> cases purpose <;>
      (simp [hph, NoSend]; try (split <;> simp [NoSend]))

/-- A server frame other than `PONG` emits no flush acknowledgement.  A `PONG` is
the only frame that can settle a flush, because it is the only frame `applyFrame`
routes to `acknowledged`. -/
theorem applyFrame_noAck (s : State) (frame : ServerMessage) (hframe : frame ≠ .pong) :
    NoAck (applyFrame s frame).effects := by
  cases frame with
  | info json => simp [applyFrame]; exact update_noAck s json
  | msg m => simp [applyFrame]; exact deliver_noAck s _ _ _ _ _
  | hmsg m => simp [applyFrame]; exact deliver_noAck s _ _ _ _ _
  | ping => simp [applyFrame, NoAck]
  | pong => exact absurd rfl hframe
  | ok => simp [applyFrame, NoAck]
  | err e => simp [applyFrame]; exact complaint_noAck s e

/-- A server frame other than `PONG` emits no flush acknowledgement, in every
phase: `step` ignores it in a terminal phase, refuses it before the greeting, and
routes it through `applyFrame` otherwise. -/
theorem step_noAck_of_not_pong (s : State) (frame : ServerMessage)
    (hframe : frame ≠ .pong) : NoAck (step s frame).effects := by
  cases hph : s.phase with
  | closed => simp [step, hph, NoAck]
  | failed cause => simp [step, hph, NoAck]
  | connected => simpa [step, hph] using applyFrame_noAck s frame hframe
  | draining => simpa [step, hph] using applyFrame_noAck s frame hframe
  | awaitingInfo =>
    cases frame with
    | info json => simpa [step, hph] using greet_noAck s json
    | msg m => simp [step, hph, Nats.Connection.failure, NoAck]
    | hmsg m => simp [step, hph, Nats.Connection.failure, NoAck]
    | ping => simp [step, hph, Nats.Connection.failure, NoAck]
    | pong => exact absurd rfl hframe
    | ok => simp [step, hph, NoAck]
    | err e => simp [step, hph]; exact complaint_noAck s e

/-! ## C15 — a known payload limit is respected

`publish` compares the payload's byte count against `policy.maxPayload` before it
builds any byte, so an accepted publish fits the limit the state states.  The
theorems give each branch's exact outcome, then the property over `Step`. -/

/-- An unlimited publish in the connected phase is accepted and emits the `PUB`
frame for exactly the payload. -/
theorem publish_connected_unlimited (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (hphase : s.phase = .connected)
    (hlimit : s.policy.maxPayload = none) :
    publish s subject replyTo payload
      = .ok { state := s, effects := [.send (encode (.pub subject replyTo payload))] } := by
  simp [publish, requireConnected, hphase, hlimit] <;> rfl

/-- A publish whose payload fits the known limit is accepted and emits the `PUB`
frame for exactly the payload. -/
theorem publish_connected_within_limit (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes) (limit : Nat)
    (hphase : s.phase = .connected) (hlimit : s.policy.maxPayload = some limit)
    (hsize : payload.size ≤ limit) :
    publish s subject replyTo payload
      = .ok { state := s, effects := [.send (encode (.pub subject replyTo payload))] } := by
  have hnot : ¬ payload.size > limit := Nat.not_lt.mpr hsize
  simp [publish, requireConnected, hphase, hlimit, hnot] <;> rfl

/-- A publish whose payload is larger than the known limit is refused with the
byte counts, before any `PUB` byte is built. -/
theorem publish_connected_oversize (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes) (limit : Nat)
    (hphase : s.phase = .connected) (hlimit : s.policy.maxPayload = some limit)
    (hsize : payload.size > limit) :
    publish s subject replyTo payload
      = .error s!"publish: the payload is {payload.size} bytes and the server accepts at most {limit}" := by
  simp [publish, requireConnected, hphase, hlimit, hsize] <;> rfl

/-- A publish before the greeting is refused because `CONNECT` must be the
client's first command. -/
theorem publish_awaiting (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (hphase : s.phase = .awaitingInfo) :
    publish s subject replyTo payload
      = .error "publish: the server's INFO has not arrived, so no command is legal yet" := by
  simp [publish, requireConnected, hphase] <;> rfl

/-- A publish while draining is refused: the caller has asked to stop and accepts
no new command. -/
theorem publish_draining (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (hphase : s.phase = .draining) :
    publish s subject replyTo payload = .error "publish: the connection is closing" := by
  simp [publish, requireConnected, hphase] <;> rfl

/-- A publish on a closed connection is refused. -/
theorem publish_closed (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (hphase : s.phase = .closed) :
    publish s subject replyTo payload = .error "publish: the connection is closed" := by
  simp [publish, requireConnected, hphase] <;> rfl

/-- A publish on a failed connection is refused, carrying the failure's cause. -/
theorem publish_failed (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (cause : String) (hphase : s.phase = .failed cause) :
    publish s subject replyTo payload = .error s!"publish: the connection failed: {cause}" := by
  simp [publish, requireConnected, hphase] <;> rfl

/-- C19: an accepted publish is in the connected phase.  A publish is refused
before `CONNECT`, while draining and in either terminal phase. -/
theorem publish_ok_phase (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (out : Outcome)
    (h : publish s subject replyTo payload = .ok out) : s.phase = .connected := by
  cases hph : s.phase with
  | connected => rfl
  | awaitingInfo =>
    have h2 : publish s subject replyTo payload
        = .error "publish: the server's INFO has not arrived, so no command is legal yet" :=
      publish_awaiting s subject replyTo payload hph
    rw [h2] at h; cases h
  | draining =>
    have h2 : publish s subject replyTo payload
        = .error "publish: the connection is closing" :=
      publish_draining s subject replyTo payload hph
    rw [h2] at h; cases h
  | closed =>
    have h2 : publish s subject replyTo payload = .error "publish: the connection is closed" :=
      publish_closed s subject replyTo payload hph
    rw [h2] at h; cases h
  | failed cause =>
    have h2 : publish s subject replyTo payload
        = .error s!"publish: the connection failed: {cause}" :=
      publish_failed s subject replyTo payload cause hph
    rw [h2] at h; cases h

/-- C15: an accepted publish's payload fits the payload limit the state states,
so the `PUB` frame the machine then emits carries no oversized body. -/
theorem publish_body_within_limit (s : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (limit : Nat) (out : Outcome)
    (hlimit : s.policy.maxPayload = some limit)
    (h : publish s subject replyTo payload = .ok out) : payload.size ≤ limit := by
  have hphase := publish_ok_phase s subject replyTo payload out h
  rcases Nat.lt_or_ge limit payload.size with hsize | hfits
  · rw [publish_connected_oversize s subject replyTo payload limit hphase hlimit hsize] at h
    exact nomatch h
  · exact hfits

/-- C15 over the transition relation: a publish transition from a state with a
known payload limit sends only a body that fits it. -/
theorem publish_step_within_limit {s : State} {op : Operation} {e : List Effect}
    {t : State} (h : Step s op e t) {subject : String} {replyTo : Option String}
    {payload : Bytes} (hop : op = .publish subject replyTo payload) {limit : Nat}
    (hlimit : s.policy.maxPayload = some limit) : payload.size ≤ limit := by
  cases h with
  | publish subject0 replyTo0 payload0 out0 hpub =>
    cases hop
    exact publish_body_within_limit s subject replyTo payload limit out0 hlimit hpub
  | publishWithHeaders subject0 replyTo0 payload0 headers0 out0 hp => cases hop
  | subscribe _ _ _ _ _ => cases hop
  | unsubscribe _ _ _ _ => cases hop
  | flush _ _ => cases hop
  | close _ _ => cases hop
  | frame _ => cases hop
  | feed _ _ _ => cases hop

/-! ### Concretely instantiated witnesses for C15 -/

/-- C15 witness: a two-byte publish is within a known three-byte limit. -/
example : ("AB".toUTF8 : Bytes).size ≤ 3 := by
  let s : State := { phase := .connected, policy := { maxPayload := some 3 } }
  let out : Outcome :=
    { state := s, effects := [.send (encode (.pub "events" none "AB".toUTF8))] }
  have hpub : publish s "events" none "AB".toUTF8 = .ok out :=
    publish_connected_within_limit s "events" none "AB".toUTF8 3 rfl rfl (by decide)
  exact publish_body_within_limit s "events" none "AB".toUTF8 3 out rfl hpub

/-- C15 witness over the transition relation: the same two-byte publish is a
`Step.publish` from that state, and it fits the limit. -/
example : ("AB".toUTF8 : Bytes).size ≤ 3 := by
  let s : State := { phase := .connected, policy := { maxPayload := some 3 } }
  let out : Outcome :=
    { state := s, effects := [.send (encode (.pub "events" none "AB".toUTF8))] }
  have hpub : publish s "events" none "AB".toUTF8 = .ok out :=
    publish_connected_within_limit s "events" none "AB".toUTF8 3 rfl rfl (by decide)
  exact publish_step_within_limit (Step.publish s "events" none "AB".toUTF8 out hpub)
    (subject := "events") (replyTo := none) (payload := "AB".toUTF8) (limit := 3)
    (hop := rfl) (hlimit := rfl)

/-! ## C4 — the header-bearing publish

`publish` with `some` headers is `HPUB`'s transition.  A server that did not
announce header support is refused before the size is looked at, a body over the
advertised limit is refused next, and only then is the block encoded, so a
malformed block never becomes a frame.  Each theorem gives its branch's exact
outcome; the refusals are `Except.error`, which carries no `Outcome` and so no
effect list, and an accepted header publish leaves the state as it found it. -/

/-- An accepted header publish is in the connected phase: every other phase is
refused before the header block is looked at. -/
theorem publish_hpub_ok_phase (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock) (out : Outcome)
    (h : Nats.Connection.publish s subject replyTo payload (some headers) = .ok out) :
    s.phase = .connected := by
  cases hph : s.phase with
  | connected => rfl
  | awaitingInfo =>
    have h2 : Nats.Connection.publish s subject replyTo payload (some headers)
        = .error "publish: the server's INFO has not arrived, so no command is legal yet" := by
      simp [publish, requireConnected, hph] <;> rfl
    rw [h2] at h
    cases h
  | draining =>
    have h2 : Nats.Connection.publish s subject replyTo payload (some headers)
        = .error "publish: the connection is closing" := by
      simp [publish, requireConnected, hph] <;> rfl
    rw [h2] at h
    cases h
  | closed =>
    have h2 : Nats.Connection.publish s subject replyTo payload (some headers)
        = .error "publish: the connection is closed" := by
      simp [publish, requireConnected, hph] <;> rfl
    rw [h2] at h
    cases h
  | failed cause =>
    have h2 : Nats.Connection.publish s subject replyTo payload (some headers)
        = .error s!"publish: the connection failed: {cause}" := by
      simp [publish, requireConnected, hph] <;> rfl
    rw [h2] at h
    cases h

/-- An unlimited header publish in the connected phase is accepted and emits the
`HPUB` frame built from the encoder's exact block and the payload. -/
theorem publish_hpub_connected_unlimited (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock) (headerBytes : Bytes)
    (hphase : s.phase = .connected) (hsupport : s.policy.headers = true)
    (hlimit : s.policy.maxPayload = none)
    (hencode : Nats.Headers.HeaderBlock.encode headers = .ok headerBytes) :
    Nats.Connection.publish s subject replyTo payload (some headers) =
      .ok { state := s, effects :=
        [.send (Nats.Wire.encode (.hpub subject replyTo headerBytes payload))] } := by
  simp [publish, requireConnected, hphase, hsupport, hlimit, hencode] <;> rfl

/-- A header publish whose complete body fits the known limit is accepted and
emits the `HPUB` frame built from the encoder's exact block and the payload. -/
theorem publish_hpub_connected_within_limit (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock) (headerBytes : Bytes) (limit : Nat)
    (hphase : s.phase = .connected) (hsupport : s.policy.headers = true)
    (hlimit : s.policy.maxPayload = some limit)
    (hsize : headers.encodedSize + payload.size <= limit)
    (hencode : Nats.Headers.HeaderBlock.encode headers = .ok headerBytes) :
    Nats.Connection.publish s subject replyTo payload (some headers) =
      .ok { state := s, effects :=
        [.send (Nats.Wire.encode (.hpub subject replyTo headerBytes payload))] } := by
  have hnot : ¬ headers.encodedSize + payload.size > limit := Nat.not_lt.mpr hsize
  simp [publish, requireConnected, hphase, hsupport, hlimit, hnot, hencode] <;> rfl

/-- A header publish on a connected server that did not announce header support
is refused before the size or the encoding is considered. -/
theorem publish_hpub_unadvertised_headers (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock)
    (hphase : s.phase = .connected) (hsupport : s.policy.headers = false) :
    Nats.Connection.publish s subject replyTo payload (some headers) =
      .error "publish: server INFO does not advertise header support" := by
  simp [publish, requireConnected, hphase, hsupport] <;> rfl

/-- A header publish whose encoded block and payload are larger than the known
limit is refused with the complete body's byte count. -/
theorem publish_hpub_oversize (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock) (limit : Nat)
    (hphase : s.phase = .connected) (hsupport : s.policy.headers = true)
    (hlimit : s.policy.maxPayload = some limit)
    (hsize : headers.encodedSize + payload.size > limit) :
    Nats.Connection.publish s subject replyTo payload (some headers) =
      .error s!"publish: the header block and payload are {headers.encodedSize + payload.size} bytes and the server accepts at most {limit}" := by
  simp [publish, requireConnected, hphase, hsupport, hlimit, hsize] <;> rfl

/-- A header publish that passes the phase, capability and size checks but whose
block the encoder refuses is refused with the encoder's diagnosis. -/
theorem publish_hpub_invalid_header (s : State) (subject : String)
    (replyTo : Option String) (payload : Bytes)
    (headers : Nats.Headers.HeaderBlock) (error : Nats.Headers.HeaderError)
    (hphase : s.phase = .connected) (hsupport : s.policy.headers = true)
    (hwithin : s.policy.maxPayload = none ∨
      ∃ limit, s.policy.maxPayload = some limit ∧
        headers.encodedSize + payload.size ≤ limit)
    (hencode : Nats.Headers.HeaderBlock.encode headers = .error error) :
    Nats.Connection.publish s subject replyTo payload (some headers) =
      .error s!"publish: invalid header block: {reprStr error}" := by
  rcases hwithin with hlimit | ⟨limit, hlimit, hsize⟩
  · simp [publish, requireConnected, hphase, hsupport, hlimit, hencode] <;> rfl
  · have hnot : ¬ headers.encodedSize + payload.size > limit := Nat.not_lt.mpr hsize
    simp [publish, requireConnected, hphase, hsupport, hlimit, hnot, hencode] <;> rfl

/-- C4 over the transition relation: every accepted header-bearing transition
sends a complete body that fits the server's stated limit. -/
theorem publish_hpub_step_within_limit {s : State} {op : Operation}
    {effects : List Effect} {t : State} (h : Step s op effects t)
    {subject : String} {replyTo : Option String} {payload : Bytes}
    {headers : Nats.Headers.HeaderBlock}
    (hop : op = .publishWithHeaders subject replyTo payload headers)
    {limit : Nat} (hlimit : s.policy.maxPayload = some limit) :
    headers.encodedSize + payload.size <= limit := by
  cases h with
  | publish subject0 replyTo0 payload0 out0 hpub => cases hop
  | publishWithHeaders subject0 replyTo0 payload0 headers0 out0 hpub =>
    cases hop
    have hphase := publish_hpub_ok_phase s subject replyTo payload headers out0 hpub
    cases hsupp : s.policy.headers with
    | false =>
      rw [publish_hpub_unadvertised_headers s subject replyTo payload headers hphase hsupp] at hpub
      cases hpub
    | true =>
      rcases Nat.lt_or_ge limit (headers.encodedSize + payload.size) with hbig | hfits
      · rw [publish_hpub_oversize s subject replyTo payload headers limit hphase hsupp hlimit hbig] at hpub
        cases hpub
      · exact hfits
  | subscribe _ _ _ _ _ => cases hop
  | unsubscribe _ _ _ _ => cases hop
  | flush _ _ => cases hop
  | close _ _ => cases hop
  | frame _ => cases hop
  | feed _ _ _ => cases hop

/-- A header-bearing publish that is accepted leaves the state as it found it:
the frame is the only effect, and every refusal returns no `Outcome` at all. -/
theorem publish_with_headers_state_eq {s : State} {subject : String}
    {replyTo : Option String} {payload : Bytes}
    {headers : Nats.Headers.HeaderBlock} {out : Outcome}
    (h : publish s subject replyTo payload (some headers) = .ok out) : out.state = s := by
  have hphase := publish_hpub_ok_phase s subject replyTo payload headers out h
  cases hsupp : s.policy.headers with
  | false =>
    rw [publish_hpub_unadvertised_headers s subject replyTo payload headers hphase hsupp] at h
    exact nomatch h
  | true =>
    cases hmax : s.policy.maxPayload with
    | none =>
      cases henc : Nats.Headers.HeaderBlock.encode headers with
      | ok headerBytes =>
        rw [publish_hpub_connected_unlimited s subject replyTo payload headers headerBytes
          hphase hsupp hmax henc] at h
        cases h
        rfl
      | error error =>
        have hwithin : s.policy.maxPayload = none ∨
            ∃ limit, s.policy.maxPayload = some limit ∧
              headers.encodedSize + payload.size ≤ limit := Or.inl hmax
        rw [publish_hpub_invalid_header s subject replyTo payload headers error
          hphase hsupp hwithin henc] at h
        exact nomatch h
    | some limit =>
      rcases Nat.lt_or_ge limit (headers.encodedSize + payload.size) with hbig | hfits
      · rw [publish_hpub_oversize s subject replyTo payload headers limit hphase hsupp hmax hbig] at h
        exact nomatch h
      · cases henc : Nats.Headers.HeaderBlock.encode headers with
        | ok headerBytes =>
          rw [publish_hpub_connected_within_limit s subject replyTo payload headers headerBytes
            limit hphase hsupp hmax hfits henc] at h
          cases h
          rfl
        | error error =>
          have hwithin : s.policy.maxPayload = none ∨
              ∃ limit, s.policy.maxPayload = some limit ∧
                headers.encodedSize + payload.size ≤ limit :=
            Or.inr ⟨limit, hmax, hfits⟩
          rw [publish_hpub_invalid_header s subject replyTo payload headers error
            hphase hsupp hwithin henc] at h
          exact nomatch h

/-! ### Concretely instantiated witnesses for C4 -/

/-- C4 witness: an accepted header publish is in the connected phase. -/
example : ({ phase := .connected, policy := { headers := true } } : State).phase = .connected :=
  publish_hpub_ok_phase _ "events" none "hi".toUTF8 ({} : Nats.Headers.HeaderBlock) _
    (publish_hpub_connected_unlimited _ "events" none "hi".toUTF8
      ({} : Nats.Headers.HeaderBlock) "NATS/1.0\r\n\r\n".toUTF8 rfl rfl rfl rfl)

/-- C4 witness: the empty block encodes as `NATS/1.0\r\n\r\n`, so an unlimited
header publish with the reply `reply.inbox` and the payload `hi` sends that
literal `HPUB` frame. -/
example :
    publish { phase := .connected, policy := { headers := true } } "events" (some "reply.inbox")
        "hi".toUTF8 (some ({} : Nats.Headers.HeaderBlock)) =
      .ok { state := { phase := .connected, policy := { headers := true } },
            effects :=
              [.send "HPUB events reply.inbox 12 14\r\nNATS/1.0\r\n\r\nhi\r\n".toUTF8] } :=
  publish_hpub_connected_unlimited _ _ _ _ _ "NATS/1.0\r\n\r\n".toUTF8 rfl rfl rfl rfl

/-- C4 witness: the same twelve-byte block plus a two-byte payload is exactly a
fourteen-byte body, and at that limit it is accepted and sent. -/
example :
    publish { phase := .connected, policy := { headers := true, maxPayload := some 14 } }
        "events" (some "reply.inbox") "hi".toUTF8 (some ({} : Nats.Headers.HeaderBlock)) =
      .ok { state :=
              { phase := .connected, policy := { headers := true, maxPayload := some 14 } },
            effects :=
              [.send "HPUB events reply.inbox 12 14\r\nNATS/1.0\r\n\r\nhi\r\n".toUTF8] } :=
  publish_hpub_connected_within_limit _ _ _ _ _ "NATS/1.0\r\n\r\n".toUTF8 14 rfl rfl rfl
    (by decide) rfl

/-- C4 witness: a connected server that announced no header support refuses a
header publish before the size check, even though the body exceeds its limit
of zero. -/
example :
    publish { phase := .connected, policy := { headers := false, maxPayload := some 0 } }
        "events" none "hi".toUTF8 (some ({} : Nats.Headers.HeaderBlock)) =
      .error "publish: server INFO does not advertise header support" :=
  publish_hpub_unadvertised_headers _ _ _ _ _ rfl rfl

/-- C4 witness: the twelve-byte block plus a two-byte payload is fourteen bytes,
and a limit of thirteen refuses it naming both counts. -/
example :
    publish { phase := .connected, policy := { headers := true, maxPayload := some 13 } }
        "events" none "hi".toUTF8 (some ({} : Nats.Headers.HeaderBlock)) =
      .error "publish: the header block and payload are 14 bytes and the server accepts at most 13" :=
  publish_hpub_oversize _ _ _ _ _ 13 rfl rfl rfl (by decide)

/-- C4 witness: a block with an empty key is refused by the encoder, with its
diagnosis, after the phase, capability and size checks pass. -/
example :
    publish { phase := .connected, policy := { headers := true } } "events" none
        "hi".toUTF8
        (some { fields := [(viewOfString "", viewOfString "x")] }) =
      .error s!"publish: invalid header block: {reprStr Nats.Headers.HeaderError.emptyKey}" :=
  publish_hpub_invalid_header _ _ _ _ _ Nats.Headers.HeaderError.emptyKey rfl rfl
    (Or.inl rfl) rfl

/-- C4 witness over the transition relation: the empty twelve-byte block and
`hi` at a limit of exactly fourteen is a `Step.publishWithHeaders`, and its
complete body fits. -/
example : ({} : Nats.Headers.HeaderBlock).encodedSize + ("hi".toUTF8 : Bytes).size ≤ 14 := by
  let s : State := { phase := .connected, policy := { headers := true, maxPayload := some 14 } }
  let out : Outcome :=
    { state := s, effects :=
        [.send (encode (.hpub "events" none "NATS/1.0\r\n\r\n".toUTF8 "hi".toUTF8))] }
  have hpub : publish s "events" none "hi".toUTF8 (some ({} : Nats.Headers.HeaderBlock))
      = .ok out :=
    publish_hpub_connected_within_limit s "events" none "hi".toUTF8
      ({} : Nats.Headers.HeaderBlock) "NATS/1.0\r\n\r\n".toUTF8 14 rfl rfl rfl (by decide) rfl
  exact publish_hpub_step_within_limit
    (Step.publishWithHeaders s "events" none "hi".toUTF8 ({} : Nats.Headers.HeaderBlock) out hpub)
    (headers := ({} : Nats.Headers.HeaderBlock)) (hop := rfl) (hlimit := rfl)

/-! ## C30 — a later `INFO` replaces the payload limit it carries

The protocol lets a server send `INFO` again whenever something about it changes.
`update` applies the limit that frame carries and keeps everything else, so the
limit the machine enforces afterwards is the one the newest valid `INFO` stated,
not the one the greeting did. -/

/-- A later `INFO` whose parsed payload limit is `some limit` stores exactly that
limit in the connection's policy: the value the frame carries replaces whatever
the greeting had established. -/
theorem later_info_replaces_carried_max_payload
    (state : State) (json : String) (info : Nats.Info.Info) (limit : Nat)
    (hphase : state.phase = .connected)
    (hparse : Nats.Info.parse json.toUTF8 = .ok info)
    (hlimit : info.maxPayload = some limit) :
    (step state (.info json)).state.policy.maxPayload = some limit := by
  have hparse' : Nats.Info.parse json.toByteArray = .ok info := hparse
  simp [step, hphase, applyFrame, update, hparse', hlimit]

/-! ## C19 — commands are legal for the phase

A caller command that puts bytes on the wire is accepted only in the connected
phase.  `close` is the exception the protocol makes: it sends nothing, closes
from the two pre-connection phases, and refuses only the phases that are already
ending or ended. -/

/-- A subscribe in the connected phase with a fresh, non-empty sid is accepted,
records the subscription and emits the `SUB` frame. -/
theorem subscribe_ok (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (hphase : s.phase = .connected) (hsid : sid.isEmpty = false)
    (hfind : findSub s.subscriptions sid = none) :
    subscribe s subject queueGroup sid
      = .ok { state :=
                { s with subscriptions := s.subscriptions ++ [{ subject, queueGroup, sid }] }
              effects := [.send (encode (.sub subject queueGroup sid))] } := by
  simp [subscribe, requireConnected, hphase, hsid, hfind] <;> rfl

/-- A subscribe with an empty sid is refused: no delivery could name it. -/
theorem subscribe_empty_sid (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (hphase : s.phase = .connected) (hsid : sid.isEmpty = true) :
    subscribe s subject queueGroup sid
      = .error "subscribe: the subscription id is empty, so no delivery could name it" := by
  simp [subscribe, requireConnected, hphase, hsid] <;> rfl

/-- A subscribe under a live sid is refused: the sid keys the table, so a
duplicate would make every delivery to it ambiguous. -/
theorem subscribe_duplicate (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (existing : Subscription) (hphase : s.phase = .connected)
    (hsid : sid.isEmpty = false) (hfind : findSub s.subscriptions sid = some existing) :
    subscribe s subject queueGroup sid
      = .error s!"subscribe: subscription id {repr sid} is already live" := by
  simp [subscribe, requireConnected, hphase, hsid, hfind] <;> rfl

/-- A subscribe before the greeting is refused. -/
theorem subscribe_awaiting (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (hphase : s.phase = .awaitingInfo) :
    subscribe s subject queueGroup sid
      = .error "subscribe: the server's INFO has not arrived, so no command is legal yet" := by
  simp [subscribe, requireConnected, hphase] <;> rfl

/-- A subscribe while draining is refused. -/
theorem subscribe_draining (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (hphase : s.phase = .draining) :
    subscribe s subject queueGroup sid = .error "subscribe: the connection is closing" := by
  simp [subscribe, requireConnected, hphase] <;> rfl

/-- A subscribe on a closed connection is refused. -/
theorem subscribe_closed (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (hphase : s.phase = .closed) :
    subscribe s subject queueGroup sid = .error "subscribe: the connection is closed" := by
  simp [subscribe, requireConnected, hphase] <;> rfl

/-- A subscribe on a failed connection is refused, carrying the cause. -/
theorem subscribe_failed (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (cause : String) (hphase : s.phase = .failed cause) :
    subscribe s subject queueGroup sid = .error s!"subscribe: the connection failed: {cause}" := by
  simp [subscribe, requireConnected, hphase] <;> rfl

/-- C19: an accepted subscribe is in the connected phase. -/
theorem subscribe_ok_phase (s : State) (subject : String) (queueGroup : Option String)
    (sid : String) (out : Outcome)
    (h : subscribe s subject queueGroup sid = .ok out) : s.phase = .connected := by
  cases hph : s.phase with
  | connected => rfl
  | awaitingInfo =>
    have h2 := subscribe_awaiting s subject queueGroup sid hph
    rw [h2] at h; cases h
  | draining =>
    have h2 := subscribe_draining s subject queueGroup sid hph
    rw [h2] at h; cases h
  | closed =>
    have h2 := subscribe_closed s subject queueGroup sid hph
    rw [h2] at h; cases h
  | failed cause =>
    have h2 := subscribe_failed s subject queueGroup sid cause hph
    rw [h2] at h; cases h

/-- An unsubscribe with no limit, under a live sid, drops the subscription at once
and emits the `UNSUB` frame. -/
theorem unsubscribe_none_ok (s : State) (sid : String) (subscription : Subscription)
    (hphase : s.phase = .connected)
    (hfind : findSub s.subscriptions sid = some subscription) :
    unsubscribe s sid none
      = .ok { state :=
                { s with subscriptions :=
                    s.subscriptions.filter (fun (other : Subscription) => other.sid != sid) }
              effects := [.send (encode (.unsub sid none))] } := by
  simp [unsubscribe, requireConnected, hphase, hfind] <;> rfl

/-- An unsubscribe whose limit the subscription has already met drops it at once
and still emits the `UNSUB` frame, because the server counts its own deliveries. -/
theorem unsubscribe_limit_reached (s : State) (sid : String)
    (subscription : Subscription) (limit : Nat) (hphase : s.phase = .connected)
    (hfind : findSub s.subscriptions sid = some subscription)
    (hdelivered : subscription.delivered ≥ limit) :
    unsubscribe s sid (some limit)
      = .ok { state :=
                { s with subscriptions :=
                    s.subscriptions.filter (fun (other : Subscription) => other.sid != sid) }
              effects := [.send (encode (.unsub sid (some limit)))] } := by
  simp [unsubscribe, requireConnected, hphase, hfind, hdelivered] <;> rfl

/-- An unsubscribe whose limit is not yet reached keeps the subscription and
records the limit until the message that reaches it. -/
theorem unsubscribe_limit_pending (s : State) (sid : String)
    (subscription : Subscription) (limit : Nat) (hphase : s.phase = .connected)
    (hfind : findSub s.subscriptions sid = some subscription)
    (hdelivered : subscription.delivered < limit) :
    unsubscribe s sid (some limit)
      = .ok { state :=
                { s with subscriptions :=
                    s.subscriptions.map (fun (other : Subscription) => if other.sid == sid then { subscription with maxMsgs := some limit } else other) }
              effects := [.send (encode (.unsub sid (some limit)))] } := by
  have hnot : ¬ subscription.delivered ≥ limit := Nat.not_le.mpr hdelivered
  simp [unsubscribe, requireConnected, hphase, hfind, hnot] <;> rfl

/-- An unsubscribe for a sid that is not live is refused: there is nothing to
stop. -/
theorem unsubscribe_missing (s : State) (sid : String) (maxMsgs : Option Nat)
    (hphase : s.phase = .connected)
    (hfind : findSub s.subscriptions sid = none) :
    unsubscribe s sid maxMsgs
      = .error s!"unsubscribe: subscription id {repr sid} is not live" := by
  simp [unsubscribe, requireConnected, hphase, hfind] <;> rfl

/-- An unsubscribe before the greeting is refused. -/
theorem unsubscribe_awaiting (s : State) (sid : String) (maxMsgs : Option Nat)
    (hphase : s.phase = .awaitingInfo) :
    unsubscribe s sid maxMsgs
      = .error "unsubscribe: the server's INFO has not arrived, so no command is legal yet" := by
  simp [unsubscribe, requireConnected, hphase] <;> rfl

/-- An unsubscribe while draining is refused. -/
theorem unsubscribe_draining (s : State) (sid : String) (maxMsgs : Option Nat)
    (hphase : s.phase = .draining) :
    unsubscribe s sid maxMsgs = .error "unsubscribe: the connection is closing" := by
  simp [unsubscribe, requireConnected, hphase] <;> rfl

/-- An unsubscribe on a closed connection is refused. -/
theorem unsubscribe_closed (s : State) (sid : String) (maxMsgs : Option Nat)
    (hphase : s.phase = .closed) :
    unsubscribe s sid maxMsgs = .error "unsubscribe: the connection is closed" := by
  simp [unsubscribe, requireConnected, hphase] <;> rfl

/-- An unsubscribe on a failed connection is refused, carrying the cause. -/
theorem unsubscribe_failed (s : State) (sid : String) (maxMsgs : Option Nat)
    (cause : String) (hphase : s.phase = .failed cause) :
    unsubscribe s sid maxMsgs = .error s!"unsubscribe: the connection failed: {cause}" := by
  simp [unsubscribe, requireConnected, hphase] <;> rfl

/-- C19: an accepted unsubscribe is in the connected phase. -/
theorem unsubscribe_ok_phase (s : State) (sid : String) (maxMsgs : Option Nat)
    (out : Outcome) (h : unsubscribe s sid maxMsgs = .ok out) : s.phase = .connected := by
  cases hph : s.phase with
  | connected => rfl
  | awaitingInfo =>
    have h2 := unsubscribe_awaiting s sid maxMsgs hph
    rw [h2] at h; cases h
  | draining =>
    have h2 := unsubscribe_draining s sid maxMsgs hph
    rw [h2] at h; cases h
  | closed =>
    have h2 := unsubscribe_closed s sid maxMsgs hph
    rw [h2] at h; cases h
  | failed cause =>
    have h2 := unsubscribe_failed s sid maxMsgs cause hph
    rw [h2] at h; cases h

/-- A flush in the connected phase appends its number to the outstanding flushes,
increases the counter, and emits one `PING`. -/
theorem flush_ok (s : State) (hphase : s.phase = .connected) :
    flush s
      = .ok { state :=
                { s with pendingPings := s.pendingPings ++ [.flush s.nextFlush]
                         nextFlush := s.nextFlush + 1 }
              effects := [.send (encode .ping)] } := by
  simp [flush, requireConnected, hphase] <;> rfl

/-- A flush before the greeting is refused. -/
theorem flush_awaiting (s : State) (hphase : s.phase = .awaitingInfo) :
    flush s
      = .error "flush: the server's INFO has not arrived, so no command is legal yet" := by
  simp [flush, requireConnected, hphase] <;> rfl

/-- A flush while draining is refused. -/
theorem flush_draining (s : State) (hphase : s.phase = .draining) :
    flush s = .error "flush: the connection is closing" := by
  simp [flush, requireConnected, hphase] <;> rfl

/-- A flush on a closed connection is refused. -/
theorem flush_closed (s : State) (hphase : s.phase = .closed) :
    flush s = .error "flush: the connection is closed" := by
  simp [flush, requireConnected, hphase] <;> rfl

/-- A flush on a failed connection is refused, carrying the cause. -/
theorem flush_failed (s : State) (cause : String) (hphase : s.phase = .failed cause) :
    flush s = .error s!"flush: the connection failed: {cause}" := by
  simp [flush, requireConnected, hphase] <;> rfl

/-- C19: an accepted flush is in the connected phase. -/
theorem flush_ok_phase (s : State) (out : Outcome) (h : flush s = .ok out) :
    s.phase = .connected := by
  cases hph : s.phase with
  | connected => rfl
  | awaitingInfo =>
    have h2 := flush_awaiting s hph
    rw [h2] at h; cases h
  | draining =>
    have h2 := flush_draining s hph
    rw [h2] at h; cases h
  | closed =>
    have h2 := flush_closed s hph
    rw [h2] at h; cases h
  | failed cause =>
    have h2 := flush_failed s cause hph
    rw [h2] at h; cases h

/-- A close before the greeting closes at once: there is no `CONNECT` to wait
for and nothing is sent. -/
theorem close_awaiting (s : State) (hphase : s.phase = .awaitingInfo) :
    close s = .ok { state := { s with phase := .closed }, effects := [.closed none] } := by
  simp [close, hphase] <;> rfl

/-- A close with no flush outstanding closes at once. -/
theorem close_idle (s : State) (hphase : s.phase = .connected)
    (hempty : s.pendingFlushes.isEmpty = true) :
    close s = .ok { state := { s with phase := .closed }, effects := [.closed none] } := by
  simp [close, hphase, hempty] <;> rfl

/-- A close with flushes outstanding drains first: no effect yet, and the
`PONG`s still owed are what will close it. -/
theorem close_draining (s : State) (hphase : s.phase = .connected)
    (hne : s.pendingFlushes.isEmpty = false) :
    close s = .ok { state := { s with phase := .draining }, effects := [] } := by
  simp [close, hphase, hne] <;> rfl

/-- A close while draining is refused: the drain is already under way. -/
theorem close_already_draining (s : State) (hphase : s.phase = .draining) :
    close s = .error "close: the connection is already closing" := by
  simp [close, hphase] <;> rfl

/-- A close on a closed connection is refused. -/
theorem close_closed (s : State) (hphase : s.phase = .closed) :
    close s = .error "close: the connection is already closed" := by
  simp [close, hphase] <;> rfl

/-- A close on a failed connection is refused, carrying the cause. -/
theorem close_failed (s : State) (cause : String) (hphase : s.phase = .failed cause) :
    close s = .error s!"close: the connection failed: {cause}" := by
  simp [close, hphase] <;> rfl

/-- C19: an accepted close happens only before the greeting or in the connected
phase; while draining and in a terminal phase it is refused. -/
theorem close_ok_phase (s : State) (out : Outcome) (h : close s = .ok out) :
    s.phase = .awaitingInfo ∨ s.phase = .connected := by
  cases hph : s.phase with
  | awaitingInfo => exact Or.inl rfl
  | connected => exact Or.inr rfl
  | draining =>
    have h2 := close_already_draining s hph
    rw [h2] at h; cases h
  | closed =>
    have h2 := close_closed s hph
    rw [h2] at h; cases h
  | failed cause =>
    have h2 := close_failed s cause hph
    rw [h2] at h; cases h

/-- C19: a terminal connection answers a decoded frame with no effect and no
change: nothing follows the error that ended it. -/
theorem step_terminal (s : State) (frame : ServerMessage) (hterm : Terminal s) :
    step s frame = { state := s, effects := [] } := by
  obtain hph | ⟨cause, hph⟩ := hterm
  · simp [step, hph]
  · simp [step, hph]

/-- C19: a terminal connection refuses to be fed at all; a closed one names
closing and a failed one names its cause. -/
theorem feed_terminal (s : State) (bytes : Bytes) (hterm : Terminal s) :
    (∃ message, feed s bytes = .error message) := by
  obtain hph | ⟨cause, hph⟩ := hterm
  · refine ⟨"feed: the connection is closed", ?_⟩
    unfold feed
    rw [hph]
    rfl
  · refine ⟨s!"feed: the connection failed: {cause}", ?_⟩
    unfold feed
    rw [hph]
    rfl

/-! ## Reducing a refused `feed`

`feed` checks its phase before it consults the splitter, so a refused phase is a
`throw` inside a bind.  The lemma below lets a proof that some `feed` returned
`ok` discard that branch without unfolding the splitter, which is private. -/

/-- A `throw` short-circuits its bind, so a refused operation is never an `ok`
result. -/
theorem bind_throw_not_ok {β : Type} {msg : String} (k : Unit → Except String β) (out : β) :
    ((throw msg : Except String Unit) >>= k) = .ok out → False := by
  intro h
  cases h

/-! ## The flush queue

The machine keeps the flushes it still owes an acknowledgement as a list, oldest
first, together with the number the next flush will take.  `FlushQueueOk` says
the list can be trusted: its ids are distinct, and each was issued by a flush
that has already happened, because it is below the counter. -/

/-- A purpose list with no flush ids has no flush entry either: used to discharge
the draining condition's semantic form. -/
theorem flushIdsOf_eq_nil_imp (purposes : List PingPurpose) (h : flushIdsOf purposes = []) :
    ∀ purpose ∈ purposes,
      (match purpose with | .flush id => some id | .heartbeat => none) = none := by
  intro purpose hmem
  cases purpose with
  | heartbeat => rfl
  | flush id =>
    exfalso
    have hfound : id ∈ flushIdsOf purposes := by
      simp only [flushIdsOf, List.mem_filterMap]
      exact ⟨.flush id, hmem, rfl⟩
    rw [h] at hfound
    simp at hfound

/-- A purpose list with at least one flush id contains a flush entry. -/
theorem flushIdsOf_ne_nil_imp (purposes : List PingPurpose) (h : flushIdsOf purposes ≠ []) :
    ∃ purpose ∈ purposes,
      (match purpose with | .flush id => some id | .heartbeat => none) ≠ none := by
  induction purposes with
  | nil => simp [flushIdsOf] at h
  | cons purpose rest ih =>
    cases purpose with
    | flush id => exact ⟨.flush id, List.mem_cons_self, by simp⟩
    | heartbeat =>
      by_cases hrest : flushIdsOf rest = []
      · exfalso
        have hnone := flushIdsOf_eq_nil_imp rest hrest
        simp [flushIdsOf, hrest] at h
        obtain ⟨x, hx, hf⟩ := h
        exact absurd (hnone x hx) hf
      · obtain ⟨found, hmem, hne⟩ := ih hrest
        exact ⟨found, List.mem_cons_of_mem _ hmem, hne⟩

/-- The queue of flushes still owed an acknowledgement is well formed: its ids are
distinct and each is below the counter the next flush takes, so an id can never
be issued twice.  Heartbeat entries are not flush ids and place no constraint on
the counter. -/
def FlushQueueOk (s : State) : Prop :=
  s.pendingFlushes.Nodup ∧ ∀ id ∈ s.pendingFlushes, id < s.nextFlush

/-- A state that keeps the purpose queue and the counter of a well-formed state
is well formed. -/
theorem FlushQueueOk.of_state_eq {s t : State} (h : FlushQueueOk s)
    (hp : t.pendingPings = s.pendingPings) (hn : t.nextFlush = s.nextFlush) :
    FlushQueueOk t := by
  obtain ⟨hnodup, hlt⟩ := h
  have hproj : t.pendingFlushes = s.pendingFlushes := by
    simp [State.pendingFlushes, hp]
  exact ⟨by simpa [hproj] using hnodup,
    by intro id hid; rw [hproj] at hid; rw [hn]; exact hlt id hid⟩

/-! ## C18 — each flush is settled once, in issue order, by its own `PONG` -/

/-- A `PONG` with no flush outstanding emits no flush acknowledgement and
consumes no purpose: the server answers a `PING` it received rather than sending
one on its own. -/
theorem acknowledged_empty (s : State) (hp : s.pendingPings = []) :
    (acknowledged s).state.pendingPings = [] ∧
    (acknowledged s).effects = [] := by
  simp [acknowledged, hp]

/-- A `PONG` leaves exactly one purpose entry less: the head is consumed and the
tail is the result's queue, or an empty queue stays empty. -/
theorem acknowledged_pendingPings (s : State) :
    (acknowledged s).state.pendingPings =
      (match s.pendingPings with
       | [] => []
       | _ :: rest => rest) := by
  unfold acknowledged
  cases hp : s.pendingPings with
  | nil => simp [hp]
  | cons purpose rest =>
    simp only [hp]
    cases hph : s.phase with
    | draining =>
      by_cases he : flushIdsOf rest = []
      · simp [hph, he]
      · simp [hph, he]
    | connected => rfl
    | awaitingInfo => rfl
    | closed => rfl
    | failed c => rfl

/-- A `PONG` does not move the flush counter. -/
theorem acknowledged_nextFlush (s : State) :
    (acknowledged s).state.nextFlush = s.nextFlush := by
  unfold acknowledged
  cases hp : s.pendingPings with
  | nil => simp [hp]
  | cons purpose rest =>
    simp only [hp]
    cases hph : s.phase with
    | draining =>
      by_cases he : flushIdsOf rest = []
      · simp [hph, he]
      · simp [hph, he]
    | connected => rfl
    | awaitingInfo => rfl
    | closed => rfl
    | failed c => rfl

/-- A `PONG` whose head is a heartbeat emits no flush acknowledgement. -/
theorem acknowledged_heartbeat (s : State) (rest : List PingPurpose)
    (hp : s.pendingPings = .heartbeat :: rest) (hphase : s.phase ≠ .draining) :
    (acknowledged s).effects = [] := by
  unfold acknowledged
  rw [hp]
  cases hph : s.phase with
  | draining => exact absurd hph hphase
  | connected => rfl
  | awaitingInfo => rfl
  | closed => rfl
  | failed c => rfl

/-- A `PONG` outside the draining phase emits exactly the acknowledgement of the
flush at the head. -/
theorem acknowledged_cons (s : State) (id : Nat) (rest : List PingPurpose)
    (hp : s.pendingPings = .flush id :: rest) (hphase : s.phase ≠ .draining) :
    (acknowledged s).effects = [.flushAcked id] := by
  unfold acknowledged
  rw [hp]
  cases hph : s.phase with
  | draining => exact absurd hph hphase
  | connected => rfl
  | awaitingInfo => rfl
  | closed => rfl
  | failed c => rfl

/-- A `PONG` that settles the last flush of a draining connection acknowledges it
and closes the connection. -/
theorem acknowledged_draining_last (s : State) (id : Nat) (rest : List PingPurpose)
    (hp : s.pendingPings = .flush id :: rest) (hphase : s.phase = .draining)
    (hempty : flushIdsOf rest = []) :
    (acknowledged s).state.phase = .closed ∧
    (acknowledged s).effects = [.flushAcked id, .closed none] := by
  unfold acknowledged
  rw [hp]
  simp [hphase, hempty]

/-- A `PONG` that settles one of several outstanding flushes of a draining
connection emits exactly its acknowledgement. -/
theorem acknowledged_draining_more (s : State) (id : Nat) (rest : List PingPurpose)
    (hp : s.pendingPings = .flush id :: rest) (hphase : s.phase = .draining)
    (hne : flushIdsOf rest ≠ []) :
    (acknowledged s).effects = [.flushAcked id] := by
  unfold acknowledged
  rw [hp]
  simp [hphase, hne]

/-- A `PONG` settles exactly the oldest outstanding flush: the acknowledged id was
the head of the queue, no other id is acknowledged, and the flush ids that remain
are the tail's. -/
theorem pong_settles_head (s : State) (id : Nat) (rest : List PingPurpose)
    (hp : s.pendingPings = .flush id :: rest) :
    (acknowledged s).state.pendingFlushes = flushIdsOf rest ∧
    .flushAcked id ∈ (acknowledged s).effects ∧
    (∀ other ∈ (acknowledged s).effects, ∀ otherId,
      other = .flushAcked otherId → otherId = id) := by
  have hres : (acknowledged s).state.pendingPings = rest := by
    rw [acknowledged_pendingPings]
    simp [hp]
  have hflush : (acknowledged s).state.pendingFlushes = flushIdsOf rest := by
    simp [State.pendingFlushes, hres]
  refine ⟨hflush, ?_, ?_⟩
  · by_cases hd : s.phase = .draining
    · by_cases he : flushIdsOf rest = []
      · rw [(acknowledged_draining_last s id rest hp hd he).2]
        simp
      · rw [acknowledged_draining_more s id rest hp hd he]
        simp
    · rw [acknowledged_cons s id rest hp hd]
      simp
  · intro other hother otherId heq
    rw [heq] at hother
    by_cases hd : s.phase = .draining
    · by_cases he : flushIdsOf rest = []
      · rw [(acknowledged_draining_last s id rest hp hd he).2] at hother
        simpa using hother
      · rw [acknowledged_draining_more s id rest hp hd he] at hother
        simpa using hother
    · rw [acknowledged_cons s id rest hp hd] at hother
      simpa using hother

/-- An acknowledgement names the flush at the head of the queue: nothing but the
oldest outstanding flush can be settled, so two `PONG`s cannot acknowledge the
same flush. -/
theorem acknowledged_ack_is_head (s : State) (id : Nat)
    (h : .flushAcked id ∈ (acknowledged s).effects) : s.pendingFlushes.head? = some id := by
  cases hp : s.pendingPings with
  | nil =>
    have hempty := (acknowledged_empty s hp).2
    rw [hempty] at h
    simp at h
  | cons purpose rest =>
    cases purpose with
    | heartbeat =>
      cases hph : s.phase <;>
        (simp [acknowledged, hp, hph] at h; try (split at h <;> simp at h))
    | flush id0 =>
      cases hph : s.phase with
      | draining =>
        by_cases he : flushIdsOf rest = []
        · rw [(acknowledged_draining_last s id0 rest hp hph he).2] at h
          simp at h
          subst h
          simp [State.pendingFlushes, flushIdsOf, hp]
        · rw [acknowledged_draining_more s id0 rest hp hph he] at h
          simp at h
          subst h
          simp [State.pendingFlushes, flushIdsOf, hp]
      | connected =>
        have hne : s.phase ≠ .draining := by rw [hph]; simp
        rw [acknowledged_cons s id0 rest hp hne] at h
        simp at h
        subst h
        simp [State.pendingFlushes, flushIdsOf, hp]
      | awaitingInfo =>
        have hne : s.phase ≠ .draining := by rw [hph]; simp
        rw [acknowledged_cons s id0 rest hp hne] at h
        simp at h
        subst h
        simp [State.pendingFlushes, flushIdsOf, hp]
      | closed =>
        have hne : s.phase ≠ .draining := by rw [hph]; simp
        rw [acknowledged_cons s id0 rest hp hne] at h
        simp at h
        subst h
        simp [State.pendingFlushes, flushIdsOf, hp]
      | failed c =>
        have hne : s.phase ≠ .draining := by rw [hph]; simp
        rw [acknowledged_cons s id0 rest hp hne] at h
        simp at h
        subst h
        simp [State.pendingFlushes, flushIdsOf, hp]

/-- The `PONG` frame is the only frame that settles a flush: it is the only one
`applyFrame` routes to `acknowledged`, so a server `PING` acknowledges nothing. -/
theorem applyFrame_pong (s : State) : applyFrame s .pong = acknowledged s := by
  simp [applyFrame]

/-- A `PONG` removes exactly the head of the queue and keeps the queue well
formed, so acknowledging reduces the queue without duplicating an id. -/
theorem acknowledged_queue (s : State) (h : FlushQueueOk s) :
    FlushQueueOk (acknowledged s).state := by
  obtain ⟨hnodup, hlt⟩ := h
  cases hp : s.pendingPings with
  | nil =>
    have hpings : (acknowledged s).state.pendingPings = [] :=
      (acknowledged_empty s hp).1
    have hpf : (acknowledged s).state.pendingFlushes = [] := by
      simp [State.pendingFlushes, hpings, flushIdsOf]
    refine ⟨?_, ?_⟩
    · simp [hpf]
    · intro id hid
      simp [hpf] at hid
  | cons purpose rest =>
    have hres : (acknowledged s).state.pendingPings = rest := by
      rw [acknowledged_pendingPings]
      simp [hp]
    have hnext : (acknowledged s).state.nextFlush = s.nextFlush :=
      acknowledged_nextFlush s
    have hflush : (acknowledged s).state.pendingFlushes = flushIdsOf rest := by
      simp [State.pendingFlushes, hres]
    cases purpose with
    | heartbeat =>
      have hproj : s.pendingFlushes = flushIdsOf rest := by
        simp [State.pendingFlushes, flushIdsOf, hp]
      have hrest : (flushIdsOf rest).Nodup := by simpa [hproj] using hnodup
      have hlt' : ∀ x ∈ flushIdsOf rest, x < s.nextFlush := by
        intro x hx
        exact hlt x (by rw [hproj]; exact hx)
      unfold FlushQueueOk
      rw [hflush, hnext]
      exact ⟨hrest, hlt'⟩
    | flush id =>
      have hproj : s.pendingFlushes = id :: flushIdsOf rest := by
        simp [State.pendingFlushes, flushIdsOf, hp]
      have hrest : (flushIdsOf rest).Nodup :=
        (List.nodup_cons.mp (by simpa [hproj] using hnodup)).2
      have hlt' : ∀ x ∈ flushIdsOf rest, x < s.nextFlush := by
        intro x hx
        exact hlt x (by rw [hproj]; exact List.mem_cons_of_mem _ hx)
      unfold FlushQueueOk
      rw [hflush, hnext]
      exact ⟨hrest, hlt'⟩

/-! ## Preserving the flush queue across operations -/

/-- `failure` keeps the queue and the counter: ending the connection does not
forget the flushes already issued. -/
theorem failure_queue (s : State) (cause : String) (h : FlushQueueOk s) :
    FlushQueueOk (failure s cause).state := by
  unfold Nats.Connection.failure
  cases s.phase <;> exact h

/-- A later `INFO` keeps the queue and the counter. -/
theorem update_queue (s : State) (json : String) (h : FlushQueueOk s) :
    FlushQueueOk (update s json).state := by
  unfold update
  split
  · exact failure_queue s _ h
  · exact FlushQueueOk.of_state_eq h rfl rfl

/-- A delivery keeps the queue and the counter. -/
theorem deliver_queue (s : State) (subject sid : View) (replyTo : Option View)
    (header : Option View) (payload : View) (h : FlushQueueOk s) :
    FlushQueueOk (deliver s subject sid replyTo header payload).state := by
  unfold deliver
  split
  · exact failure_queue s _ h
  · exact FlushQueueOk.of_state_eq h rfl rfl

/-- A complaint keeps the queue and the counter, whether it is reported, an
authorization failure, or fatal. -/
theorem complaint_queue (s : State) (message : String) (h : FlushQueueOk s) :
    FlushQueueOk (complaint s message).state := by
  unfold complaint
  split
  · exact h
  · split
    · exact h
    · exact failure_queue s message h

/-- A successful handshake keeps the queue and the counter: it changes the phase
and the policy, nothing else. -/
theorem handshake_state {s : State} {info : Nats.Info.Info} {out : Outcome}
    (h : handshake s info = .ok out) :
    out.state.pendingPings = s.pendingPings ∧ out.state.nextFlush = s.nextFlush := by
  have hmet : tlsDemandUnmet s info = false := handshake_tls_demand_met h
  unfold handshake at h
  simp [hmet] at h
  by_cases hauth : info.authRequired = true ∧ s.credential = none
  · simp [hauth] at h
    cases h
  · simp [hauth] at h
    cases hcred : s.credential with
    | none => simp [hcred] at h; cases h; exact ⟨rfl, rfl⟩
    | some credential =>
      simp [hcred] at h
      cases hf : credential.fields info.nonce s.signer with
      | error e => rw [hf] at h; cases h
      | ok fields => rw [hf] at h; cases h; exact ⟨rfl, rfl⟩

/-- A successful handshake keeps the flush queue well formed. -/
theorem handshake_queue {s : State} {info : Nats.Info.Info} {out : Outcome}
    (h : handshake s info = .ok out) (hq : FlushQueueOk s) : FlushQueueOk out.state := by
  obtain ⟨hp, hn⟩ := handshake_state h
  exact FlushQueueOk.of_state_eq hq hp hn

/-- Applying a greeting keeps the flush queue well formed. -/
theorem greet_queue (s : State) (json : String) (h : FlushQueueOk s) :
    FlushQueueOk (greet s json).state := by
  unfold greet
  split
  · exact failure_queue s _ h
  · split
    · exact failure_queue s _ h
    · exact handshake_queue (by assumption) h

/-- Applying one decoded frame keeps the flush queue well formed: only a `PONG`
changes it, by removing the flush it settles. -/
theorem step_frame_queue (s : State) (frame : ServerMessage) (h : FlushQueueOk s) :
    FlushQueueOk (step s frame).state := by
  cases hph : s.phase with
  | closed => simpa [step, hph] using h
  | failed cause => simpa [step, hph] using h
  | awaitingInfo =>
    cases frame with
    | info json => simpa [step, hph] using greet_queue s json h
    | msg m => simpa [step, hph] using failure_queue s _ h
    | hmsg m => simpa [step, hph] using failure_queue s _ h
    | ping => simpa [step, hph] using failure_queue s _ h
    | pong => simpa [step, hph] using failure_queue s _ h
    | ok => simpa [step, hph] using h
    | err e => simpa [step, hph] using complaint_queue s e h
  | connected =>
    cases frame with
    | info json => simpa [step, hph, applyFrame] using update_queue s json h
    | msg m => simpa [step, hph, applyFrame] using deliver_queue s _ _ _ _ _ h
    | hmsg m => simpa [step, hph, applyFrame] using deliver_queue s _ _ _ _ _ h
    | ping => simpa [step, hph, applyFrame] using h
    | pong => simpa [step, hph, applyFrame] using acknowledged_queue s h
    | ok => simpa [step, hph, applyFrame] using h
    | err e => simpa [step, hph, applyFrame] using complaint_queue s e h
  | draining =>
    cases frame with
    | info json => simpa [step, hph, applyFrame] using update_queue s json h
    | msg m => simpa [step, hph, applyFrame] using deliver_queue s _ _ _ _ _ h
    | hmsg m => simpa [step, hph, applyFrame] using deliver_queue s _ _ _ _ _ h
    | ping => simpa [step, hph, applyFrame] using h
    | pong => simpa [step, hph, applyFrame] using acknowledged_queue s h
    | ok => simpa [step, hph, applyFrame] using h
    | err e => simpa [step, hph, applyFrame] using complaint_queue s e h

/-- Applying a batch of decoded frames keeps the flush queue well formed: every
frame either leaves it alone or settles one flush. -/
theorem stepAll_queue (frames : List ServerMessage) (out : Outcome)
    (h : FlushQueueOk out.state) : FlushQueueOk (stepAll frames out).state := by
  induction frames generalizing out with
  | nil => simpa [stepAll] using h
  | cons frame rest ih =>
    have hstep : FlushQueueOk (step out.state frame).state := step_frame_queue out.state frame h
    have hrec := ih { state := (step out.state frame).state,
                      effects := out.effects ++ (step out.state frame).effects } hstep
    simpa [stepAll, List.foldl] using hrec

/-- Whatever the splitter makes of a read, `feed` keeps the flush queue well
formed: the frames it applies either leave it alone or settle flushes, and the
close it adds for a malformed frame leaves the queue as it was. -/
theorem feed_queue (s : State) (bytes : Bytes) (out : Outcome)
    (hfeed : feed s bytes = .ok out) (h : FlushQueueOk s) : FlushQueueOk out.state := by
  unfold feed at hfeed
  split at hfeed
  rename_i frames rest heq
  cases hph : s.phase with
  | closed =>
    simp only [hph] at hfeed
    exfalso
    exact bind_throw_not_ok _ out (by simpa using hfeed)
  | failed cause =>
    simp only [hph] at hfeed
    exfalso
    exact bind_throw_not_ok _ out (by simpa using hfeed)
  | awaitingInfo | connected | draining =>
    simp only [hph] at hfeed
    cases rest with
    | error message =>
      dsimp only [] at hfeed
      cases hfeed
      refine failure_queue _ _ ?_
      apply stepAll_queue
      exact FlushQueueOk.of_state_eq h rfl rfl

    | ok leftover =>
      dsimp only [] at hfeed
      cases hfeed
      refine FlushQueueOk.of_state_eq ?_ rfl rfl
      apply stepAll_queue
      exact FlushQueueOk.of_state_eq h rfl rfl


/-- A publish keeps the queue and the counter. -/
theorem publish_state_eq {s : State} {subject : String} {replyTo : Option String}
    {payload : Bytes} {out : Outcome}
    (h : publish s subject replyTo payload = .ok out) :
    out.state.pendingPings = s.pendingPings ∧ out.state.nextFlush = s.nextFlush := by
  have hphase := publish_ok_phase s subject replyTo payload out h
  cases hlimit : s.policy.maxPayload with
  | none =>
    rw [publish_connected_unlimited s subject replyTo payload hphase hlimit] at h
    cases h
    exact ⟨rfl, rfl⟩
  | some limit =>
    rcases Nat.lt_or_ge limit payload.size with hgt | hle
    · rw [publish_connected_oversize s subject replyTo payload limit hphase hlimit hgt] at h
      exact nomatch h
    · rw [publish_connected_within_limit s subject replyTo payload limit hphase hlimit hle] at h
      cases h
      exact ⟨rfl, rfl⟩

/-- A publish keeps the flush queue well formed. -/
theorem publish_queue {s : State} {subject : String} {replyTo : Option String}
    {payload : Bytes} {out : Outcome}
    (h : publish s subject replyTo payload = .ok out) (hq : FlushQueueOk s) :
    FlushQueueOk out.state := by
  obtain ⟨hp, hn⟩ := publish_state_eq h
  exact FlushQueueOk.of_state_eq hq hp hn

/-- A subscribe keeps the queue and the counter: it changes the sid table only. -/
theorem subscribe_state_eq {s : State} {subject : String} {queueGroup : Option String}
    {sid : String} {out : Outcome}
    (h : subscribe s subject queueGroup sid = .ok out) :
    out.state.pendingPings = s.pendingPings ∧ out.state.nextFlush = s.nextFlush := by
  cases hph : s.phase with
  | awaitingInfo =>
    rw [subscribe_awaiting s subject queueGroup sid hph] at h
    exact nomatch h
  | connected =>
    cases hsid : sid.isEmpty
    · cases hf : findSub s.subscriptions sid with
      | some existing =>
        rw [subscribe_duplicate s subject queueGroup sid existing hph hsid hf] at h
        exact nomatch h
      | none =>
        rw [subscribe_ok s subject queueGroup sid hph hsid hf] at h
        cases h
        exact ⟨rfl, rfl⟩
    · rw [subscribe_empty_sid s subject queueGroup sid hph hsid] at h
      exact nomatch h
  | draining =>
    rw [subscribe_draining s subject queueGroup sid hph] at h
    exact nomatch h
  | closed =>
    rw [subscribe_closed s subject queueGroup sid hph] at h
    exact nomatch h
  | failed cause =>
    rw [subscribe_failed s subject queueGroup sid cause hph] at h
    exact nomatch h

/-- A subscribe keeps the flush queue well formed. -/
theorem subscribe_queue {s : State} {subject : String} {queueGroup : Option String}
    {sid : String} {out : Outcome}
    (h : subscribe s subject queueGroup sid = .ok out) (hq : FlushQueueOk s) :
    FlushQueueOk out.state := by
  obtain ⟨hp, hn⟩ := subscribe_state_eq h
  exact FlushQueueOk.of_state_eq hq hp hn

/-- An unsubscribe keeps the queue and the counter: it changes the sid table only. -/
theorem unsubscribe_state_eq {s : State} {sid : String} {maxMsgs : Option Nat}
    {out : Outcome} (h : unsubscribe s sid maxMsgs = .ok out) :
    out.state.pendingPings = s.pendingPings ∧ out.state.nextFlush = s.nextFlush := by
  cases hph : s.phase with
  | awaitingInfo =>
    rw [unsubscribe_awaiting s sid maxMsgs hph] at h
    exact nomatch h
  | connected =>
    cases hf : findSub s.subscriptions sid with
    | some subscription =>
      cases hm : maxMsgs with
      | none =>
        rw [hm] at h
        rw [unsubscribe_none_ok s sid subscription hph hf] at h
        cases h
        exact ⟨rfl, rfl⟩
      | some limit =>
        rw [hm] at h
        rcases Nat.lt_or_ge subscription.delivered limit with hlt | hge
        · rw [unsubscribe_limit_pending s sid subscription limit hph hf hlt] at h
          cases h
          exact ⟨rfl, rfl⟩
        · rw [unsubscribe_limit_reached s sid subscription limit hph hf hge] at h
          cases h
          exact ⟨rfl, rfl⟩
    | none =>
      rw [unsubscribe_missing s sid maxMsgs hph hf] at h
      exact nomatch h
  | draining =>
    rw [unsubscribe_draining s sid maxMsgs hph] at h
    exact nomatch h
  | closed =>
    rw [unsubscribe_closed s sid maxMsgs hph] at h
    exact nomatch h
  | failed cause =>
    rw [unsubscribe_failed s sid maxMsgs cause hph] at h
    exact nomatch h

/-- An unsubscribe keeps the flush queue well formed. -/
theorem unsubscribe_queue {s : State} {sid : String} {maxMsgs : Option Nat}
    {out : Outcome} (h : unsubscribe s sid maxMsgs = .ok out) (hq : FlushQueueOk s) :
    FlushQueueOk out.state := by
  obtain ⟨hp, hn⟩ := unsubscribe_state_eq h
  exact FlushQueueOk.of_state_eq hq hp hn

/-- A close keeps the queue and the counter: it changes the phase only. -/
theorem close_state_eq {s : State} {out : Outcome} (h : close s = .ok out) :
    out.state.pendingPings = s.pendingPings ∧ out.state.nextFlush = s.nextFlush := by
  obtain hph | hph := close_ok_phase s out h
  · rw [close_awaiting s hph] at h
    cases h
    exact ⟨rfl, rfl⟩
  · cases he : s.pendingFlushes.isEmpty
    · rw [close_draining s hph he] at h
      cases h
      exact ⟨rfl, rfl⟩
    · rw [close_idle s hph he] at h
      cases h
      exact ⟨rfl, rfl⟩

/-- A close keeps the flush queue well formed. -/
theorem close_queue {s : State} {out : Outcome} (h : close s = .ok out) (hq : FlushQueueOk s) :
    FlushQueueOk out.state := by
  obtain ⟨hp, hn⟩ := close_state_eq h
  exact FlushQueueOk.of_state_eq hq hp hn

/-- A flush issues one new id: it appends the counter to the queue and increments
it, so the ids the machine issues are strictly increasing and each is distinct. -/
theorem flush_queue {s : State} {out : Outcome} (h : flush s = .ok out)
    (hq : FlushQueueOk s) : FlushQueueOk out.state := by
  have hphase := flush_ok_phase s out h
  rw [flush_ok s hphase] at h
  cases h
  obtain ⟨hnodup, hlt⟩ := hq
  have hproj :
      flushIdsOf (s.pendingPings ++ [.flush s.nextFlush])
        = s.pendingFlushes ++ [s.nextFlush] := by
    simp [State.pendingFlushes, flushIdsOf, List.filterMap_append]
  simp only [FlushQueueOk, State.pendingFlushes]
  rw [hproj]
  constructor
  · rw [List.nodup_append]
    refine ⟨hnodup, by simp, ?_⟩
    intro a ha b hb
    simp only [List.mem_singleton] at hb
    subst hb
    have := hlt a ha
    omega
  · intro id hid
    rw [List.mem_append] at hid
    rcases hid with hid | hid
    · have := hlt id hid
      omega
    · simp at hid
      omega

/-- C18: in every reachable state the flush queue is well formed — ids are
distinct and already issued — so an acknowledgement can settle each flush at most
once, and always in the order the flushes were issued. -/
theorem flush_queue_ok {s : State} (hs : Reachable s) : FlushQueueOk s := by
  induction hs with
  | start credential signer =>
    simp [Nats.Connection.start, FlushQueueOk, State.pendingFlushes, flushIdsOf]
  | step hreach hstep ih =>
    cases hstep with
    | publish subject replyTo payload out hp => exact publish_queue hp ih
    | publishWithHeaders subject replyTo payload headers out hp =>
      rw [publish_with_headers_state_eq hp]
      exact ih
    | subscribe subject queueGroup sid out hs => exact subscribe_queue hs ih
    | unsubscribe sid maxMsgs out hu => exact unsubscribe_queue hu ih
    | flush out hf => exact flush_queue hf ih
    | close out hc => exact close_queue hc ih
    | frame frame => exact step_frame_queue _ frame ih
    | feed bytes out hf => exact feed_queue _ bytes out hf ih

/-! ## C17 — a delivery names a live subscription -/

/-- No effect in the list is a `Deliver`. -/
def NoDeliver (effects : List Effect) : Prop := ∀ message, .deliver message ∉ effects

/-- `failure` emits no `Deliver`: ending the connection delivers nothing. -/
theorem failure_noDeliver (s : State) (cause : String) :
    NoDeliver (failure s cause).effects := by
  unfold Nats.Connection.failure NoDeliver
  cases hph : s.phase <;> simp [hph]

/-- A later `INFO` emits no `Deliver`. -/
theorem update_noDeliver (s : State) (json : String) : NoDeliver (update s json).effects := by
  unfold update NoDeliver
  split
  · exact failure_noDeliver s _
  · simp

/-- A complaint emits no `Deliver`. -/
theorem complaint_noDeliver (s : State) (message : String) :
    NoDeliver (complaint s message).effects := by
  unfold complaint NoDeliver
  split
  · simp
  · split
    · simp
    · exact failure_noDeliver s message

/-- Acknowledging a flush emits no `Deliver`. -/
theorem acknowledged_noDeliver (s : State) : NoDeliver (acknowledged s).effects := by
  unfold acknowledged
  split
  · simp [NoDeliver]
  · rename_i purpose rest _
    cases hph : s.phase <;> cases purpose <;>
      (simp [hph, NoDeliver]; try (split <;> simp [NoDeliver]))

/-- A successful handshake emits no `Deliver`: its only effect is `CONNECT`. -/
theorem handshake_noDeliver {s : State} {info : Nats.Info.Info} {out : Outcome}
    (h : handshake s info = .ok out) : NoDeliver out.effects := by
  have hmet : tlsDemandUnmet s info = false := handshake_tls_demand_met h
  unfold handshake at h
  simp [hmet] at h
  by_cases hauth : info.authRequired = true ∧ s.credential = none
  · simp [hauth] at h
    cases h
  · simp [hauth] at h
    cases hcred : s.credential with
    | none => simp [hcred] at h; cases h; simp [NoDeliver]
    | some credential =>
      simp [hcred] at h
      cases hf : credential.fields info.nonce s.signer with
      | error e => rw [hf] at h; cases h
      | ok fields => rw [hf] at h; cases h; simp [NoDeliver]

/-- Applying a greeting emits no `Deliver`. -/
theorem greet_noDeliver (s : State) (json : String) : NoDeliver (greet s json).effects := by
  unfold greet
  split
  · exact failure_noDeliver s _
  · split
    · exact failure_noDeliver s _
    · exact handshake_noDeliver (by assumption)

/-- C17: a delivered message names a subscription that is live in the state the
delivery is made from.  A delivery for an unknown sid ends the connection instead
of producing a `Deliver`, so every `Deliver` names a live sid. -/
theorem deliver_names_live_sid (s : State) (subject sid : View) (replyTo : Option View)
    (header : Option View) (payload : View) (message : Delivery)
    (h : .deliver message ∈ (deliver s subject sid replyTo header payload).effects) :
    ∃ subscription, findSubView s.subscriptions message.sid = some subscription := by
  unfold deliver at h
  split at h
  · exact absurd h (failure_noDeliver s _ message)
  · rename_i subscription hsome
    simp at h
    subst h
    exact ⟨subscription, hsome⟩

/-- C17 for a decoded frame: a delivery it emits names a sid live in the state the
frame is applied to. -/
theorem applyFrame_deliver_live (s : State) (frame : ServerMessage) (message : Delivery)
    (h : .deliver message ∈ (applyFrame s frame).effects) :
    ∃ subscription, findSubView s.subscriptions message.sid = some subscription := by
  cases frame with
  | info json =>
    simp [applyFrame] at h
    exact absurd h (update_noDeliver s json message)
  | msg m => simp [applyFrame] at h; exact deliver_names_live_sid s _ _ _ _ _ message h
  | hmsg m => simp [applyFrame] at h; exact deliver_names_live_sid s _ _ _ _ _ message h
  | ping => simp [applyFrame] at h
  | pong =>
    simp [applyFrame] at h
    exact absurd h (acknowledged_noDeliver s message)
  | ok => simp [applyFrame] at h
  | err e =>
    simp [applyFrame] at h
    exact absurd h (complaint_noDeliver s e message)

/-- C17 for a single step: a `Deliver` it emits names a sid live in the state it
starts from. -/
theorem step_deliver_live (s : State) (frame : ServerMessage) (message : Delivery)
    (h : .deliver message ∈ (step s frame).effects) :
    ∃ subscription, findSubView s.subscriptions message.sid = some subscription := by
  cases hph : s.phase with
  | closed => simp [step, hph] at h
  | failed c => simp [step, hph] at h
  | connected =>
    have h' : .deliver message ∈ (applyFrame s frame).effects := by simpa [step, hph] using h
    exact applyFrame_deliver_live s frame message h'
  | draining =>
    have h' : .deliver message ∈ (applyFrame s frame).effects := by simpa [step, hph] using h
    exact applyFrame_deliver_live s frame message h'
  | awaitingInfo =>
    cases frame with
    | info json =>
      simp [step, hph] at h
      exact absurd h (greet_noDeliver s json message)
    | msg m => simp [step, hph, Nats.Connection.failure] at h
    | hmsg m => simp [step, hph, Nats.Connection.failure] at h
    | ping => simp [step, hph, Nats.Connection.failure] at h
    | pong => simp [step, hph, Nats.Connection.failure] at h
    | ok => simp [step, hph, NoDeliver] at h
    | err e =>
      simp [step, hph] at h
      exact absurd h (complaint_noDeliver s e message)

/-- C17 over the transition relation: a frame transition's `Deliver` names a sid
live in the source state. -/
theorem frame_step_deliver_live {s : State} {e : List Effect} {t : State}
    {frame : ServerMessage} (h : Step s (.frame frame) e t) {message : Delivery}
    (hm : .deliver message ∈ e) :
    ∃ subscription, findSubView s.subscriptions message.sid = some subscription := by
  cases h with
  | frame => exact step_deliver_live s frame message hm

/-! ### Concretely instantiated witnesses for C17 -/

/-- C17 witness: a delivery to the live sid `"7"` names a subscription that is
live in the state the delivery is made from. -/
example : ∃ subscription,
    findSubView ({ subscriptions := [{ subject := "events", sid := "7" }] } : State).subscriptions
      (viewOfString "7") = some subscription :=
  deliver_names_live_sid { subscriptions := [{ subject := "events", sid := "7" }] }
    (viewOfString "events") (viewOfString "7") none none (viewOfString "A")
    { subject := viewOfString "events", sid := viewOfString "7", payload := viewOfString "A" }
    (by simp [deliver, findSubView,
      (by decide : viewEqString (viewOfString "7") "7" = true)])

/-- C17 witness over a decoded frame: applying that `MSG` emits a delivery whose
sid is live in the source state. -/
example : ∃ subscription,
    findSubView ({ phase := .connected, subscriptions := [{ subject := "events", sid := "7" }] } : State).subscriptions
      (viewOfString "7") = some subscription :=
  frame_step_deliver_live
    (Step.frame { phase := .connected, subscriptions := [{ subject := "events", sid := "7" }] }
      (.msg { subject := viewOfString "events", sid := viewOfString "7", payload := viewOfString "A" }))
    (message := { subject := viewOfString "events", sid := viewOfString "7", payload := viewOfString "A" })
    (by simp [step, applyFrame, deliver, findSubView,
      (by decide : viewEqString (viewOfString "7") "7" = true)])

/-! ## C29 — a `MSG` or `HMSG` delivery names the frame's own sid

A delivered message carries the subject, sid, reply subject and body of the frame
it came from, with the frame's header block kept apart for `HMSG`.  The liveness
premise names the same sid the frame carries, so the delivery's sid and the
subscription that received it cannot disagree. -/

/-- Applying a `MSG` in the connected phase emits exactly one delivery, and that
delivery carries the frame's own sid, subject, reply subject and payload. -/
theorem msg_step_delivery_names_frame_sid
    (state : State) (message : Msg) (subscription : Subscription)
    (hphase : state.phase = .connected)
    (hlive : findSubView state.subscriptions message.sid = some subscription) :
    (step state (.msg message)).effects =
      [.deliver { subject := message.subject, sid := message.sid,
                  replyTo := message.replyTo, header := none,
                  payload := message.payload }] := by
  simp [step, hphase, applyFrame, deliver, hlive]

/-- Applying an `HMSG` in the connected phase emits exactly one delivery, and
that delivery carries the frame's own sid with its header block kept apart from
its payload. -/
theorem hmsg_step_delivery_names_frame_sid
    (state : State) (message : HMsg) (subscription : Subscription)
    (hphase : state.phase = .connected)
    (hlive : findSubView state.subscriptions message.sid = some subscription) :
    (step state (.hmsg message)).effects =
      [.deliver { subject := message.subject, sid := message.sid,
                  replyTo := message.replyTo, header := some message.header,
                  payload := message.payload }] := by
  simp [step, hphase, applyFrame, deliver, hlive]

/-! ### Concretely instantiated witnesses for C29 -/

/-- C29 witness: a `MSG` for the live sid `"7"` emits one delivery carrying that
frame's sid. -/
example :
    (step { phase := .connected, subscriptions := [{ subject := "events", sid := "7" }] }
      (.msg { subject := viewOfString "events", sid := viewOfString "7", payload := viewOfString "A" })).effects
      = [.deliver { subject := viewOfString "events", sid := viewOfString "7", payload := viewOfString "A" }] :=
  msg_step_delivery_names_frame_sid _ _ { subject := "events", sid := "7" }
    rfl (by simp [findSubView,
      (by decide : viewEqString (viewOfString "7") "7" = true)])

/-- C29 witness: an `HMSG` for the live sid `"7"` emits one delivery carrying
that frame's sid and header block. -/
example :
    (step { phase := .connected, subscriptions := [{ subject := "events", sid := "7" }] }
      (.hmsg { subject := viewOfString "events", sid := viewOfString "7", header := viewOfString "H:1\r\n", payload := viewOfString "A" })).effects
      = [.deliver { subject := viewOfString "events", sid := viewOfString "7", header := some (viewOfString "H:1\r\n"), payload := viewOfString "A" }] :=
  hmsg_step_delivery_names_frame_sid _ _ { subject := "events", sid := "7" }
    rfl (by simp [findSubView,
      (by decide : viewEqString (viewOfString "7") "7" = true)])

/-! ## C18 over steps -/

/-- C18: only a `PONG` frame settles a flush; no other frame emits a
`flushAcked`, so a server `PING` acknowledges nothing. -/
theorem step_ack_only_pong (s : State) (frame : ServerMessage) (id : Nat)
    (h : .flushAcked id ∈ (step s frame).effects) : frame = .pong := by
  by_cases hpong : frame = .pong
  · exact hpong
  · exact absurd rfl (step_noAck_of_not_pong s frame hpong (.flushAcked id) h id)

/-- C18: an acknowledgement the machine emits names the flush at the head of the
queue, so acknowledgements arrive in the order the flushes were issued. -/
theorem step_ack_is_head (s : State) (frame : ServerMessage) (id : Nat)
    (h : .flushAcked id ∈ (step s frame).effects) : s.pendingFlushes.head? = some id := by
  have hpong := step_ack_only_pong s frame id h
  subst hpong
  cases hph : s.phase with
  | closed => simp [step, hph] at h
  | failed c => simp [step, hph] at h
  | awaitingInfo => simp [step, hph, Nats.Connection.failure] at h
  | connected =>
    have h' : .flushAcked id ∈ (acknowledged s).effects := by simpa [step, hph, applyFrame] using h
    exact acknowledged_ack_is_head s id h'
  | draining =>
    have h' : .flushAcked id ∈ (acknowledged s).effects := by simpa [step, hph, applyFrame] using h
    exact acknowledged_ack_is_head s id h'

/-- C18 over the transition relation: a frame transition that acknowledges a
flush does so for the `PONG` frame and names the oldest outstanding flush. -/
theorem frame_step_ack {s : State} {e : List Effect} {t : State} {frame : ServerMessage}
    (h : Step s (.frame frame) e t) {id : Nat} (hid : .flushAcked id ∈ e) :
    frame = .pong ∧ s.pendingFlushes.head? = some id := by
  cases h with
  | frame => exact ⟨step_ack_only_pong s frame id hid, step_ack_is_head s frame id hid⟩

/-! ### Concretely instantiated witnesses for C18 -/

/-- C18 witness: the machine's starting state has a well-formed flush queue:
no flushes are outstanding and the next id is one. -/
example : FlushQueueOk (start none noSigner) :=
  flush_queue_ok (Reachable.start none noSigner)

/-- C18 witness: a flush from the empty queue with the next id at four issues
that id and one `PING`. -/
example : flush { phase := .connected, pendingPings := [], nextFlush := 4 }
    = .ok { state := { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 }
            effects := [.send (encode .ping)] } :=
  flush_ok _ rfl

/-- C18 witness: a `PONG` with flushes four and five outstanding settles four,
leaves five, and acknowledges nothing else. -/
example : ((acknowledged { phase := .connected, pendingPings := [.flush 4, .flush 5],
                            nextFlush := 6 }).state).pendingFlushes = [5] ∧
      .flushAcked 4 ∈ (acknowledged { phase := .connected, pendingPings := [.flush 4, .flush 5],
                                      nextFlush := 6 }).effects ∧
      (∀ other ∈ (acknowledged { phase := .connected, pendingPings := [.flush 4, .flush 5],
                                 nextFlush := 6 }).effects,
        ∀ otherId, other = .flushAcked otherId → otherId = 4) :=
  pong_settles_head { phase := .connected, pendingPings := [.flush 4, .flush 5], nextFlush := 6 }
    4 [.flush 5] rfl

/-- C18 witness: an acknowledgement out of that queue names its head, four. -/
example : ({ phase := .connected, pendingPings := [.flush 4, .flush 5], nextFlush := 6 } : State).pendingFlushes.head?
    = some 4 :=
  acknowledged_ack_is_head { phase := .connected, pendingPings := [.flush 4, .flush 5], nextFlush := 6 } 4
    (by simp [acknowledged])

/-- C18 witness: the `PONG` frame is the only one that can carry an
acknowledgement, and an acknowledgement of four names the head of its queue. -/
example : (ServerMessage.pong : ServerMessage) = .pong :=
  step_ack_only_pong { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 } .pong 4
    (by simp [step, applyFrame, acknowledged])

/-- C18 witness: a `PONG` step that acknowledges four names the head of the
source queue. -/
example :
    ({ phase := .connected, pendingPings := [.flush 4], nextFlush := 5 } : State).pendingFlushes.head?
      = some 4 :=
  step_ack_is_head _ .pong 4 (by simp [step, applyFrame, acknowledged])

/-- C18 witness over the transition relation: the frame transition that
acknowledges four is the `PONG` frame and names the head of the source queue. -/
example :
    (ServerMessage.pong : ServerMessage) = .pong ∧
      ({ phase := .connected, pendingPings := [.flush 4], nextFlush := 5 } : State).pendingFlushes.head?
        = some 4 :=
  frame_step_ack
    (Step.frame { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 } .pong)
    (by simp [step, applyFrame, acknowledged])

/-- C18 witness: the `PONG` step from a one-flush queue leaves a well-formed
queue. -/
example : FlushQueueOk
    (step { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 } .pong).state :=
  step_frame_queue _ .pong ⟨by decide, by decide⟩

/-- C18 witness: applying a batch of two frames to a one-flush queue leaves a
well-formed queue. -/
example : FlushQueueOk
    (stepAll [.ping, .pong]
      { state := { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 },
        effects := [] }).state := by
  let s : State := { phase := .connected, pendingPings := [.flush 4], nextFlush := 5 }
  have hq : FlushQueueOk s := ⟨by decide, by decide⟩
  exact stepAll_queue _ _ hq

/-! ## C16 — no `Send` after a fatal error -/

/-- A non-recoverable `-ERR` ends the connection: `complaint` fails it, and a
failure leaves a terminal phase. -/
theorem complaint_fatal_terminal (s : State) (message : String)
    (h : isRecoverable message = false)
    (hauth : isAuthorizationViolation message = false) :
    Terminal (complaint s message).state := by
  unfold complaint
  simp only [h, hauth]
  exact failure_terminal s message

/-- C16: processing a non-recoverable `-ERR` in any phase leaves a terminal
connection and emits no `Send`.  Authorization violations are excluded by the
second premise: they are reported for one retry instead. -/
theorem err_step_noSend (s : State) (message : String) (h : isRecoverable message = false)
    (hauth : isAuthorizationViolation message = false) :
    NoSend (step s (.err message)).effects ∧ Terminal (step s (.err message)).state := by
  constructor
  · cases hph : s.phase with
    | closed => simp [step, hph, NoSend]
    | failed c => simp [step, hph, NoSend]
    | connected => simpa [step, hph, applyFrame] using complaint_noSend s message
    | draining => simpa [step, hph, applyFrame] using complaint_noSend s message
    | awaitingInfo => simpa [step, hph] using complaint_noSend s message
  · cases hph : s.phase with
    | closed => simp [step, hph, Terminal]
    | failed c => simp [step, hph, Terminal]
    | connected =>
      simpa [step, hph, applyFrame] using complaint_fatal_terminal s message h hauth
    | draining =>
      simpa [step, hph, applyFrame] using complaint_fatal_terminal s message h hauth
    | awaitingInfo =>
      simpa [step, hph] using complaint_fatal_terminal s message h hauth

/-! ## C28 — a recoverable `-ERR` is reported with its own text

The protocol's error table separates the errors a client may continue past from
the ones that end the connection.  For the recoverable class `complaint` emits
one `Report` carrying the server's text and leaves the state alone, so the
connection is still usable and the caller sees exactly the wording the server
sent. -/

/-- In the connected phase, a `-ERR` whose text the protocol classes as
recoverable is reported once with that exact text and changes nothing else. -/
theorem recoverable_err_step_reports_exact_text
    (state : State) (text : String)
    (hphase : state.phase = .connected)
    (hrecoverable : isRecoverable text = true) :
    step state (.err text) = { state := state, effects := [.report text] } := by
  simp [step, hphase, applyFrame, complaint, hrecoverable]

/-! ### Concretely instantiated witnesses for C28 -/

/-- C28 witness: the recoverable `Invalid Subject` error is reported with its
exact text and leaves a connected state as it was. -/
example :
    step { phase := .connected } (.err "Invalid Subject")
      = { state := { phase := .connected }, effects := [.report "Invalid Subject"] } :=
  recoverable_err_step_reports_exact_text _ "Invalid Subject" rfl (by decide)

/-- C28 witness: a publish permission violation is likewise reported verbatim
and does not end the connection. -/
example :
    step { phase := .connected } (.err "Permissions Violation for Publish to \"news\"")
      = { state := { phase := .connected },
          effects := [.report "Permissions Violation for Publish to \"news\""] } :=
  recoverable_err_step_reports_exact_text _ _ rfl (by decide)

/-- C19: a terminal connection has no operation that changes it or emits an
effect — caller commands are refused, decoded frames are ignored, and `feed`
refuses to run. -/
theorem terminal_step {s : State} {op : Operation} {e : List Effect} {t : State}
    (h : Step s op e t) (ht : Terminal s) : t = s ∧ e = [] := by
  obtain hclosed | ⟨cause, hfailed⟩ := ht
  · cases h with
    | publish subject replyTo payload out hp =>
      rw [publish_closed s subject replyTo payload hclosed] at hp
      exact nomatch hp
    | publishWithHeaders subject replyTo payload headers out hp =>
      have hbad : publish s subject replyTo payload (some headers)
          = .error "publish: the connection is closed" := by
        simp [publish, requireConnected, hclosed] <;> rfl
      rw [hbad] at hp
      exact nomatch hp
    | subscribe subject queueGroup sid out hs =>
      rw [subscribe_closed s subject queueGroup sid hclosed] at hs
      exact nomatch hs
    | unsubscribe sid maxMsgs out hu =>
      rw [unsubscribe_closed s sid maxMsgs hclosed] at hu
      exact nomatch hu
    | flush out hf =>
      rw [flush_closed s hclosed] at hf
      exact nomatch hf
    | close out hc =>
      rw [close_closed s hclosed] at hc
      exact nomatch hc
    | frame frame =>
      have hs := step_terminal s frame (Or.inl hclosed)
      exact ⟨by rw [hs], by rw [hs]⟩
    | feed bytes out hf =>
      obtain ⟨msg, hmsg⟩ := feed_terminal s bytes (Or.inl hclosed)
      rw [hmsg] at hf
      exact nomatch hf
  · cases h with
    | publish subject replyTo payload out hp =>
      rw [publish_failed s subject replyTo payload cause hfailed] at hp
      exact nomatch hp
    | publishWithHeaders subject replyTo payload headers out hp =>
      have hbad : publish s subject replyTo payload (some headers)
          = .error s!"publish: the connection failed: {cause}" := by
        simp [publish, requireConnected, hfailed] <;> rfl
      rw [hbad] at hp
      exact nomatch hp
    | subscribe subject queueGroup sid out hs =>
      rw [subscribe_failed s subject queueGroup sid cause hfailed] at hs
      exact nomatch hs
    | unsubscribe sid maxMsgs out hu =>
      rw [unsubscribe_failed s sid maxMsgs cause hfailed] at hu
      exact nomatch hu
    | flush out hf =>
      rw [flush_failed s cause hfailed] at hf
      exact nomatch hf
    | close out hc =>
      rw [close_failed s cause hfailed] at hc
      exact nomatch hc
    | frame frame =>
      have hs := step_terminal s frame (Or.inr ⟨cause, hfailed⟩)
      exact ⟨by rw [hs], by rw [hs]⟩
    | feed bytes out hf =>
      obtain ⟨msg, hmsg⟩ := feed_terminal s bytes (Or.inr ⟨cause, hfailed⟩)
      rw [hmsg] at hf
      exact nomatch hf

/-- A transition out of a terminal state reaches a terminal state: only a decoded
frame is a transition there, and it leaves the state unchanged. -/
theorem terminal_step_terminal {s : State} {op : Operation} {e : List Effect} {t : State}
    (h : Step s op e t) (ht : Terminal s) : Terminal t := by
  obtain ⟨hts, -⟩ := terminal_step h ht
  rw [hts]
  exact ht

/-- C16: no operation from a terminal connection emits a `Send`. -/
theorem terminal_no_send {s : State} {op : Operation} {e : List Effect} {t : State}
    (h : Step s op e t) (ht : Terminal s) : NoSend e := by
  obtain ⟨-, he⟩ := terminal_step h ht
  subst he
  simp [NoSend]

/-- A terminal connection stays terminal: every later state a sequence of
transitions reaches is terminal. -/
theorem terminal_of_reaches {s t : State} (h : Reaches s t) :
    Terminal s → Terminal t := by
  induction h with
  | refl => intro ht; exact ht
  | step hstep _ ih => intro ht; exact ih (terminal_step_terminal hstep ht)

/-- C16: once a non-recoverable `-ERR` has been processed, no later operation
emits a `Send`. -/
theorem fatal_err_no_later_send (s : State) (message : String)
    (h : isRecoverable message = false)
    (hauth : isAuthorizationViolation message = false) :
    ∀ {t : State}, Reaches (step s (.err message)).state t →
      ∀ {op : Operation} {e : List Effect} {u : State},
        Step t op e u → NoSend e := by
  intro t hreach op e u hstep
  exact terminal_no_send hstep
    (terminal_of_reaches hreach (err_step_noSend s message h hauth).2)

/-- C16 for a malformed frame: `feed`'s effects are the effects of the frames it
decoded, or those effects followed by exactly one close effect from `failure`; the
malformed frame itself adds no `Send`, and when the close is added the connection
is terminal.  The close is the machine's answer to the splitter's report; which
inputs the private splitter rejects is covered by the byte-level checks, not by
this theorem. -/
theorem feed_outcome_accounted (s : State) (bytes : Bytes) (out : Outcome)
    (hfeed : feed s bytes = .ok out) :
    ∃ frames : List ServerMessage,
      (out.effects = (stepBatch s frames).effects ∧
        out.state.phase = (stepBatch s frames).state.phase) ∨
      (∃ cause : String,
        out.effects = (stepBatch s frames).effects ++ [.closed (some cause)] ∧
        Terminal out.state) := by
  unfold feed at hfeed
  split at hfeed
  rename_i frames rest heq
  cases hph : s.phase with
  | closed =>
    simp only [hph] at hfeed
    exfalso
    exact bind_throw_not_ok _ out (by simpa using hfeed)
  | failed cause =>
    simp only [hph] at hfeed
    exfalso
    exact bind_throw_not_ok _ out (by simpa using hfeed)
  | awaitingInfo | connected | draining =>
    simp only [hph] at hfeed
    cases rest with
    | ok leftover =>
      dsimp only [] at hfeed
      cases hfeed
      exact ⟨frames, Or.inl ⟨by simp [stepBatch, hph], by simp [stepBatch, hph]⟩⟩
    | error message =>
      dsimp only [] at hfeed
      cases hfeed
      cases hpt : (stepBatch s frames).state.phase
      · simp only [stepBatch] at hpt
        simp only [hph] at hpt
        exact ⟨frames, Or.inr ⟨s!"malformed server frame: {message}",
          by simp [Nats.Connection.failure, stepBatch, hpt, hph],
          by simp [Terminal, Nats.Connection.failure, stepBatch, hpt, hph]⟩⟩
      · simp only [stepBatch] at hpt
        simp only [hph] at hpt
        exact ⟨frames, Or.inr ⟨s!"malformed server frame: {message}",
          by simp [Nats.Connection.failure, stepBatch, hpt, hph],
          by simp [Terminal, Nats.Connection.failure, stepBatch, hpt, hph]⟩⟩
      · simp only [stepBatch] at hpt
        simp only [hph] at hpt
        exact ⟨frames, Or.inr ⟨s!"malformed server frame: {message}",
          by simp [Nats.Connection.failure, stepBatch, hpt, hph],
          by simp [Terminal, Nats.Connection.failure, stepBatch, hpt, hph]⟩⟩
      · simp only [stepBatch] at hpt
        simp only [hph] at hpt
        exact ⟨frames, Or.inl ⟨by simp [Nats.Connection.failure, stepBatch, hpt, hph],
          by simp [Nats.Connection.failure, stepBatch, hpt, hph]⟩⟩
      · simp only [stepBatch] at hpt
        simp only [hph] at hpt
        exact ⟨frames, Or.inl ⟨by simp [Nats.Connection.failure, stepBatch, hpt, hph],
          by simp [Nats.Connection.failure, stepBatch, hpt, hph]⟩⟩

/-! ### Concretely instantiated witnesses for C16 -/

/-- C16 witness: a non-recoverable `Unknown Protocol Operation` applied to the
starting machine leaves a terminal state, and a following `PING` frame emits no
`Send`. -/
example :
    NoSend (step ((step (start none noSigner) (.err "Unknown Protocol Operation")).state)
      .ping).effects :=
  fatal_err_no_later_send (start none noSigner) "Unknown Protocol Operation"
    (by decide) (by decide) (Reaches.refl _) (Step.frame _ .ping)

/-- C16 witness over a terminal transition: from that same failed state, an
operation the machine still answers emits no `Send`. -/
example :
    NoSend (step ((step (start none noSigner) (.err "Unknown Protocol Operation")).state)
      .ping).effects :=
  terminal_no_send (Step.frame _ .ping)
    (err_step_noSend (start none noSigner) "Unknown Protocol Operation"
      (by decide) (by decide)).2

/-- C16 witness over a malformed read: a connected machine fed `PING\r\nBOGUS\r\n`
answers the ping and then ends the connection with the decoder's reason, so the
outcome's effects are the frames' effects followed by exactly one close. -/
example :
    let out : Outcome :=
      { state :=
          { phase :=
              .failed s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}" },
        effects :=
          [.send (encode .pong),
           .closed
             (some s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}")] }
    ∃ frames : List ServerMessage,
      (out.effects = (stepBatch ({ phase := .connected } : State) frames).effects ∧
        out.state.phase = (stepBatch ({ phase := .connected } : State) frames).state.phase) ∨
      (∃ cause : String,
        out.effects =
            (stepBatch ({ phase := .connected } : State) frames).effects ++
              [.closed (some cause)] ∧
        Terminal out.state) := by
  -- The decoder's answer for the line after the ping, and for the whole read.
  have hbogus : decodeSlice (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) =
      .error s!"unknown or malformed frame: {repr "BOGUS"}" := by
    have hline : lineEndView? (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) = some 5 := by decide
    have hvalid : validUTF8View (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) = true := by decide
    have htext : viewText? (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) = some "BOGUS" := by decide
    have hping : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "PING" = false := by decide
    have hpong : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "PONG" = false := by decide
    have hok : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "+OK" = false := by decide
    have herr : viewPrefixString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "-ERR" = false := by decide
    have hinfo : viewPrefixString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "INFO " = false := by decide
    have hlen : (viewFields (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
        (viewOfString "PING\r\nBOGUS\r\n").size) 0 5)).length = 1 := by decide
    unfold decodeSlice
    split
    · rename_i hnone
      rw [hline] at hnone
      cases hnone
    · rename_i e heol
      rw [hline] at heol
      injection heol with heq
      subst heq
      simp only [hvalid, Bool.not_true]
      simp only [hping, hpong, hok, herr, hinfo, Bool.false_eq_true, ite_false]
      split
      · rename_i hf
        rw [hf] at hlen
        simp at hlen
      · rename_i hf
        rw [hf] at hlen
        simp at hlen
      · rename_i hf
        rw [hf] at hlen
        simp at hlen
      · simp [htext]
        rfl
  have hping : decodeSlice (viewOfString "PING\r\nBOGUS\r\n") =
      .ok (some (.ping, ⟨viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
          (viewOfString "PING\r\nBOGUS\r\n").size, by
        have hb := lineEndView?_read_bound
          (by decide : lineEndView? (viewOfString "PING\r\nBOGUS\r\n") = some 4)
        rw [viewRange_size]
        simp only [Nat.min_self, Nat.min_eq_left (by omega : 6 ≤
          (viewOfString "PING\r\nBOGUS\r\n").size)]
        omega⟩)) := by
    have hline : lineEndView? (viewOfString "PING\r\nBOGUS\r\n") = some 4 := by decide
    have hvalid : validUTF8View (viewRange (viewOfString "PING\r\nBOGUS\r\n") 0 4) = true := by
      decide
    have heq : viewEqString (viewRange (viewOfString "PING\r\nBOGUS\r\n") 0 4) "PING" = true := by
      decide
    unfold decodeSlice
    split
    · rename_i hnone
      rw [hline] at hnone
      cases hnone
    · rename_i e heol
      rw [hline] at heol
      injection heol with heq'
      subst heq'
      simp only [hvalid, Bool.not_true]
      rw [heq]
      rfl
  -- The refinement's trace of the read is forced by those two decoder answers.
  obtain ⟨traced, result, htrace, hmatch⟩ :=
    feed_refines_decoded_frames (state := ({ phase := .connected } : State))
      (bytes := "PING\r\nBOGUS\r\n".toUTF8) (by intro h; cases h)
      (by intro cause h; cases h)
  have hshape : traced = [.ping] ∧
      result = .error s!"unknown or malformed frame: {repr "BOGUS"}" := by
    have htrace' : DecodeTrace (viewOfString "PING\r\nBOGUS\r\n") traced result := htrace
    cases htrace' with
    | incomplete h => rw [hping] at h; cases h
    | malformed h => rw [hping] at h; cases h
    | frame hdec htail =>
      rename_i head _tailFrames rest
      rw [hping] at hdec
      simp only [Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at hdec
      obtain ⟨rfl, hrest⟩ := hdec
      have hval : rest.1 = viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
          (viewOfString "PING\r\nBOGUS\r\n").size :=
        (congrArg Subtype.val hrest).symm
      rw [hval] at htail
      cases htail with
      | incomplete h => rw [hbogus] at h; cases h
      | malformed h =>
        rw [hbogus] at h
        injection h with hmsg
        subst hmsg
        exact ⟨rfl, rfl⟩
      | frame hdec2 _ => rw [hbogus] at hdec2; cases hdec2
  obtain ⟨rfl, rfl⟩ := hshape
  simp only [stepAll, step, applyFrame, Nats.Connection.failure] at hmatch
  exact feed_outcome_accounted ({ phase := .connected } : State)
    "PING\r\nBOGUS\r\n".toUTF8 _ hmatch.1

/-! ## C19 over transitions -/

/-- Whether an operation is a caller command that puts bytes on the wire.  `close`
sends nothing and a server frame is not a caller command, so neither is one. -/
def IsCommand : Operation → Prop
  | .publish _ _ _ => True
  | .publishWithHeaders _ _ _ _ => True
  | .subscribe _ _ _ => True
  | .unsubscribe _ _ => True
  | .flush => True
  | .close => False
  | .frame _ => False
  | .feed _ => False

/-- C19 over the transition relation: a caller command that emits bytes is a
transition only in the connected phase.  Nothing is a transition before
`CONNECT`, while draining, or in a terminal phase. -/
theorem command_step_connected {s : State} {op : Operation} {e : List Effect} {t : State}
    (h : Step s op e t) (hcmd : IsCommand op) : s.phase = .connected := by
  cases h with
  | publish subject replyTo payload out hp =>
    exact publish_ok_phase s subject replyTo payload out hp
  | publishWithHeaders subject replyTo payload headers out hp =>
    exact publish_hpub_ok_phase s subject replyTo payload headers out hp
  | subscribe subject queueGroup sid out hs =>
    exact subscribe_ok_phase s subject queueGroup sid out hs
  | unsubscribe sid maxMsgs out hu =>
    exact unsubscribe_ok_phase s sid maxMsgs out hu
  | flush out hf => exact flush_ok_phase s out hf
  | close out hc => exact absurd hcmd (by simp [IsCommand])
  | frame frame => exact absurd hcmd (by simp [IsCommand])
  | feed bytes out hf => exact absurd hcmd (by simp [IsCommand])

/-! ### Concretely instantiated witnesses for C19 -/

/-- C19 witness: an accepted one-byte publish is in the connected phase. -/
example : ({ phase := .connected } : State).phase = .connected :=
  publish_ok_phase { phase := .connected } "events" none "A".toUTF8 _
    (publish_connected_unlimited _ _ _ _ rfl rfl)

/-- C19 witness: an accepted subscribe is in the connected phase. -/
example : ({ phase := .connected } : State).phase = .connected :=
  subscribe_ok_phase { phase := .connected } "events" none "7" _
    (subscribe_ok _ _ _ _ rfl (by decide) rfl)

/-- C19 witness: an accepted unsubscribe under a live sid is in the connected
phase. -/
example : ({ phase := .connected, subscriptions := [{ subject := "events", sid := "7" }] } : State).phase
    = .connected :=
  unsubscribe_ok_phase _ "7" none _
    (unsubscribe_none_ok _ _ _ rfl rfl)

/-- C19 witness: an accepted flush is in the connected phase. -/
example : ({ phase := .connected } : State).phase = .connected :=
  flush_ok_phase _ _ (flush_ok _ rfl)

/-- C19 witness: an accepted close is one of the two phases that may close. -/
example : ({ phase := .awaitingInfo } : State).phase = .awaitingInfo ∨
    ({ phase := .awaitingInfo } : State).phase = .connected :=
  close_ok_phase _ _ (close_awaiting _ rfl)

/-- C19 witness: a one-byte publish transition is a caller command, and it
starts from the connected phase. -/
example : ({ phase := .connected } : State).phase = .connected :=
  command_step_connected
    (Step.publish { phase := .connected } "events" none "A".toUTF8
      { state := { phase := .connected },
        effects := [.send (encode (.pub "events" none "A".toUTF8))] }
      (publish_connected_unlimited _ _ _ _ rfl rfl))
    trivial

/-- C19 witness: a terminal connection answers a frame with no effect and no
change. -/
example : step { phase := .failed "fatal" } .ping
    = { state := { phase := .failed "fatal" }, effects := [] } :=
  step_terminal _ .ping (Or.inr ⟨"fatal", rfl⟩)

/-- C19 witness: a terminal connection refuses to be fed. -/
example : ∃ message, feed { phase := .failed "fatal" } ByteArray.empty = .error message :=
  feed_terminal _ _ (Or.inr ⟨"fatal", rfl⟩)

/-- C19 witness: from a terminal state the only transition leaves the state
unchanged and emits nothing. -/
example : (step { phase := .failed "fatal" } .ping).state = { phase := .failed "fatal" } ∧
    (step { phase := .failed "fatal" } .ping).effects = [] :=
  terminal_step (Step.frame { phase := .failed "fatal" } .ping)
    (Or.inr ⟨"fatal", rfl⟩)

/-- C19 witness: a publish before the greeting is refused. -/
example : publish { phase := .awaitingInfo } "events" none "A".toUTF8
    = .error "publish: the server's INFO has not arrived, so no command is legal yet" :=
  publish_awaiting _ _ _ _ rfl

/-- C19 witness: a publish while draining is refused. -/
example : publish { phase := .draining } "events" none "A".toUTF8
    = .error "publish: the connection is closing" :=
  publish_draining _ _ _ _ rfl

/-- C19 witness: a publish on a closed connection is refused. -/
example : publish { phase := .closed } "events" none "A".toUTF8
    = .error "publish: the connection is closed" :=
  publish_closed _ _ _ _ rfl

/-- C19 witness: a publish on a failed connection is refused, carrying the
cause. -/
example : publish { phase := .failed "fatal" } "events" none "A".toUTF8
    = .error "publish: the connection failed: fatal" :=
  publish_failed _ _ _ _ "fatal" rfl

/-- C19 witness: a subscribe before the greeting is refused. -/
example : subscribe { phase := .awaitingInfo } "events" none "7"
    = .error "subscribe: the server's INFO has not arrived, so no command is legal yet" :=
  subscribe_awaiting _ _ _ _ rfl

/-- C19 witness: a subscribe while draining is refused. -/
example : subscribe { phase := .draining } "events" none "7"
    = .error "subscribe: the connection is closing" :=
  subscribe_draining _ _ _ _ rfl

/-- C19 witness: a subscribe on a closed connection is refused. -/
example : subscribe { phase := .closed } "events" none "7"
    = .error "subscribe: the connection is closed" :=
  subscribe_closed _ _ _ _ rfl

/-- C19 witness: a subscribe on a failed connection is refused, carrying the
cause. -/
example : subscribe { phase := .failed "fatal" } "events" none "7"
    = .error "subscribe: the connection failed: fatal" :=
  subscribe_failed _ _ _ _ "fatal" rfl

/-- C19 witness: an unsubscribe before the greeting is refused. -/
example : unsubscribe { phase := .awaitingInfo } "7" none
    = .error "unsubscribe: the server's INFO has not arrived, so no command is legal yet" :=
  unsubscribe_awaiting _ _ _ rfl

/-- C19 witness: an unsubscribe while draining is refused. -/
example : unsubscribe { phase := .draining } "7" none
    = .error "unsubscribe: the connection is closing" :=
  unsubscribe_draining _ _ _ rfl

/-- C19 witness: an unsubscribe on a closed connection is refused. -/
example : unsubscribe { phase := .closed } "7" none
    = .error "unsubscribe: the connection is closed" :=
  unsubscribe_closed _ _ _ rfl

/-- C19 witness: an unsubscribe on a failed connection is refused, carrying the
cause. -/
example : unsubscribe { phase := .failed "fatal" } "7" none
    = .error "unsubscribe: the connection failed: fatal" :=
  unsubscribe_failed _ _ _ "fatal" rfl

/-- C19 witness: a flush before the greeting is refused. -/
example : flush { phase := .awaitingInfo }
    = .error "flush: the server's INFO has not arrived, so no command is legal yet" :=
  flush_awaiting _ rfl

/-- C19 witness: a flush while draining is refused. -/
example : flush { phase := .draining } = .error "flush: the connection is closing" :=
  flush_draining _ rfl

/-- C19 witness: a flush on a closed connection is refused. -/
example : flush { phase := .closed } = .error "flush: the connection is closed" :=
  flush_closed _ rfl

/-- C19 witness: a flush on a failed connection is refused, carrying the cause. -/
example : flush { phase := .failed "fatal" } = .error "flush: the connection failed: fatal" :=
  flush_failed _ "fatal" rfl

/-- C19 witness: a close while draining is refused. -/
example : close { phase := .draining } = .error "close: the connection is already closing" :=
  close_already_draining _ rfl

/-- C19 witness: a close on a closed connection is refused. -/
example : close { phase := .closed } = .error "close: the connection is already closed" :=
  close_closed _ rfl

/-- C19 witness: a close on a failed connection is refused, carrying the cause. -/
example : close { phase := .failed "fatal" } = .error "close: the connection failed: fatal" :=
  close_failed _ "fatal" rfl

end Machine
end Invariants
end Connection
end Nats
