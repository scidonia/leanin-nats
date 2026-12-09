/-
  The session's failure channels and lifecycle statements.

  Each statement is about a transition of `Nats.Client.Session`, not about a
  byte sequence: a body of literal frame bytes is decoded by the connection
  layer, and the checks in `NatsTest.Client.Session` drive both.  The statements
  say which channel a failure takes (`failure_channel_exclusive`), that a trace
  accounts for every close, drop and pending request (`transition_failure_complete`,
  `report_and_drop_preserve_phase`, `request_failure_is_local`), that a refused
  command carries out nothing (`invalid_command_has_no_effect`), that a handshake
  refusal is typed (`connect_refusal_is_typed`), and how drain and close end
  (`drain_rejects_new_interest`, `drain_emits_queued_messages_and_closes_once`,
  `caller_close_is_clean`, `terminal_no_delivery_or_send_after_close`).

  The literal witnesses after the statements drive one connected session and one
  draining session with literal frames, commands, queues and request instances,
  and apply each statement to them.
-/
import Nats.Client.Session
import Nats.Connection.Invariants.Machine
import Nats.Client.Invariants.Queue

namespace Nats
namespace Client
namespace Invariants
namespace Session

open Nats
open Nats.Wire
open Nats.Client.Session

/-! ## What the statements talk about -/

/-- Every message a subscription has accounted for is delivered, dropped,
queued or blocked: the model's accounting equation, whose preservation lemmas
these statements apply. -/
abbrev InterestsAccounted (interests : List Interest) : Prop :=
  Nats.Client.Session.InterestsAccounted interests

/-- No subscription retains a queued or blocked message. -/
def InterestsEmpty (interests : List Interest) : Prop :=
  ∀ interest ∈ interests,
    interest.subscription.queue = [] ∧ interest.subscription.blocked = none

/-- The accounting equation for a session's subscriptions. -/
def Accounted (state : State) : Prop := InterestsAccounted state.interests

/-- No subscription of a session retains a queued or blocked message. -/
def QueuesEmpty (state : State) : Prop := InterestsEmpty state.interests

/-- Every message every subscription still holds, in subscription order and
then FIFO order, with the subscription's sid. -/
def queuedMessages (state : State) : List (String × Msg) :=
  state.interests.flatMap (fun interest =>
    interest.subscription.queue.map (fun msg => (interest.subscription.sid, msg)))

/-- What each subscription delivered, in subscription order. -/
def deliveredCounts (state : State) : List Nat :=
  state.interests.map (fun interest => interest.subscription.delivered)

/-- What each subscription dropped, in subscription order. -/
def droppedCounts (state : State) : List Nat :=
  state.interests.map (fun interest => interest.subscription.dropped)

/-! ## Reading effect lists -/

private theorem deliveriesOf_append (as bs : List Effect) :
    deliveriesOf (as ++ bs) = deliveriesOf as ++ deliveriesOf bs := by
  simp [deliveriesOf, List.filterMap_append]

private theorem eventsOf_append (as bs : List Effect) :
    eventsOf (as ++ bs) = eventsOf as ++ eventsOf bs := by
  simp [eventsOf, List.filterMap_append]

private theorem closesOf_append (as bs : List Effect) :
    closesOf (as ++ bs) = closesOf as ++ closesOf bs := by
  simp [closesOf, List.filterMap_append]

/-- A list of deliveries projects to exactly its messages. -/
private theorem deliveriesOf_delivers (sid : String) (msgs : List Msg) :
    deliveriesOf (msgs.map (fun msg => Effect.deliver sid msg)) =
      msgs.map (fun msg => (sid, msg)) := by
  induction msgs with
  | nil => rfl
  | cons msg rest ih =>
    simp only [List.map_cons]
    change (sid, msg) :: deliveriesOf (rest.map (fun m => Effect.deliver sid m))
      = (sid, msg) :: rest.map (fun m => (sid, m))
    rw [ih]

/-- A list of deliveries closes no session. -/
private theorem closesOf_delivers (sid : String) (msgs : List Msg) :
    closesOf (msgs.map (fun msg => Effect.deliver sid msg)) = [] := by
  induction msgs with
  | nil => rfl
  | cons msg rest ih =>
    simp only [List.map_cons]
    change closesOf (rest.map (fun m => Effect.deliver sid m)) = []
    rw [ih]

/-- A list of deliveries reports no event. -/
private theorem eventsOf_delivers (sid : String) (msgs : List Msg) :
    eventsOf (msgs.map (fun msg => Effect.deliver sid msg)) = [] := by
  induction msgs with
  | nil => rfl
  | cons msg rest ih =>
    simp only [List.map_cons]
    change eventsOf (rest.map (fun m => Effect.deliver sid m)) = []
    rw [ih]

private theorem settlementsOf_append (as bs : List Effect) :
    settlementsOf (as ++ bs) = settlementsOf as ++ settlementsOf bs := by
  simp [settlementsOf, List.filterMap_append]

/-- A list of deliveries settles no request. -/
private theorem settlementsOf_delivers (sid : String) (msgs : List Msg) :
    settlementsOf (msgs.map (fun msg => Effect.deliver sid msg)) = [] := by
  induction msgs with
  | nil => rfl
  | cons msg rest ih =>
    simp only [List.map_cons]
    change settlementsOf (rest.map (fun m => Effect.deliver sid m)) = []
    rw [ih]

/-- An effect list with no delivery projects to no delivery. -/
private theorem deliveriesOf_none (effects : List Effect)
    (h : ∀ effect ∈ effects, ∀ sid msg, effect ≠ Effect.deliver sid msg) :
    deliveriesOf effects = [] := by
  induction effects with
  | nil => rfl
  | cons effect rest ih =>
    have hhead := h effect (List.mem_cons_self ..)
    have hrest := ih (fun e he => h e (List.mem_cons_of_mem _ he))
    cases effect with
    | send bytes => exact hrest
    | buffer bytes => exact hrest
    | deliver sid msg => exact absurd rfl (hhead sid msg)
    | event event => exact hrest
    | settle settlement => exact hrest
    | flushClosed id => exact hrest
    | reconnect cause => exact hrest
    | closed cause => exact hrest

/-- An effect list with no event projects to no event. -/
private theorem eventsOf_none (effects : List Effect)
    (h : ∀ effect ∈ effects, ∀ event, effect ≠ Effect.event event) :
    eventsOf effects = [] := by
  induction effects with
  | nil => rfl
  | cons effect rest ih =>
    have hhead := h effect (List.mem_cons_self ..)
    have hrest := ih (fun e he => h e (List.mem_cons_of_mem _ he))
    cases effect with
    | send bytes => exact hrest
    | buffer bytes => exact hrest
    | deliver sid msg => exact hrest
    | event event => exact absurd rfl (hhead event)
    | settle settlement => exact hrest
    | flushClosed id => exact hrest
    | reconnect cause => exact hrest
    | closed cause => exact hrest

/-- An effect list with no close projects to no close. -/
private theorem closesOf_none (effects : List Effect)
    (h : ∀ effect ∈ effects, ∀ cause, effect ≠ Effect.closed cause) :
    closesOf effects = [] := by
  induction effects with
  | nil => rfl
  | cons effect rest ih =>
    have hhead := h effect (List.mem_cons_self ..)
    have hrest := ih (fun e he => h e (List.mem_cons_of_mem _ he))
    cases effect with
    | send bytes => exact hrest
    | buffer bytes => exact hrest
    | deliver sid msg => exact hrest
    | event event => exact hrest
    | settle settlement => exact hrest
    | flushClosed id => exact hrest
    | reconnect cause => exact hrest
    | closed cause => exact absurd rfl (hhead cause)

/-- An event at the head of an effect list is one of the list's events. -/
private theorem mem_eventsOf_event (event : Event) (rest : List Effect) :
    event ∈ eventsOf (Effect.event event :: rest) := by
  change event ∈ event :: eventsOf rest
  exact List.mem_cons_self ..

/-- An event of the tail is an event of a cons, whatever the head is. -/
private theorem mem_eventsOf_tail {effect : Effect} (rest : List Effect) (event : Event)
    (h : event ∈ eventsOf rest) : event ∈ eventsOf (effect :: rest) := by
  cases effect with
  | send bytes => exact h
  | buffer bytes => exact h
  | deliver sid msg => exact h
  | event other => exact List.mem_cons_of_mem _ h
  | settle settlement => exact h
  | flushClosed id => exact h
  | reconnect cause => exact h
  | closed cause => exact h

/-- An event carried by an effect list is one of the list's events. -/
private theorem mem_eventsOf {effects : List Effect} {event : Event}
    (h : Effect.event event ∈ effects) : event ∈ eventsOf effects := by
  induction effects with
  | nil => simp at h
  | cons effect rest ih =>
    rcases List.mem_cons.mp h with rfl | h
    · exact mem_eventsOf_event event rest
    · exact mem_eventsOf_tail rest event (ih h)

/-! ## Retiring a subscription -/

private theorem retire_queue (cause : Option String) (interest : Interest) :
    (retire cause interest).1.subscription.queue = [] := by
  cases cause <;> simp [retire]

private theorem retire_blocked (cause : Option String) (interest : Interest) :
    (retire cause interest).1.subscription.blocked = none := by
  cases cause <;> simp [retire]

private theorem retire_received (cause : Option String) (interest : Interest) :
    (retire cause interest).1.subscription.received = interest.subscription.received := by
  cases cause <;> simp [retire]

private theorem retire_effects_clean (interest : Interest) :
    (retire none interest).2 =
      interest.subscription.queue.map
        (fun msg => Effect.deliver interest.subscription.sid msg) := by
  simp [retire]

private theorem retire_effects_fatal (cause : String) (interest : Interest) :
    (retire (some cause) interest).2 = [] := by
  simp [retire]

private theorem retire_closes (cause : Option String) (interest : Interest) :
    closesOf (retire cause interest).2 = [] := by
  cases cause with
  | none => simp [retire_effects_clean, closesOf_delivers]
  | some cause => simp [retire_effects_fatal, closesOf]

private theorem retire_events (cause : Option String) (interest : Interest) :
    eventsOf (retire cause interest).2 = [] := by
  cases cause with
  | none => simp [retire_effects_clean, eventsOf_delivers]
  | some cause => simp [retire_effects_fatal, eventsOf]

private theorem retire_deliveries (cause : Option String) (interest : Interest) :
    deliveriesOf (retire cause interest).2 =
      match cause with
      | none => interest.subscription.queue.map
          (fun msg => (interest.subscription.sid, msg))
      | some _ => [] := by
  cases cause with
  | none => simp [retire_effects_clean, deliveriesOf_delivers]
  | some cause => simp [retire_effects_fatal, deliveriesOf]

private theorem retire_delivered (cause : Option String) (interest : Interest) :
    (retire cause interest).1.subscription.delivered =
      match cause with
      | none => interest.subscription.delivered + interest.subscription.queue.length
      | some _ => interest.subscription.delivered := by
  cases cause <;> simp [retire]

private theorem retire_dropped (cause : Option String) (interest : Interest) :
    (retire cause interest).1.subscription.dropped =
      match cause with
      | none => interest.subscription.dropped + interest.subscription.blockedCount
      | some _ => interest.subscription.dropped + interest.subscription.queue.length
          + interest.subscription.blockedCount := by
  cases cause <;> simp [retire]

/-! ## Retiring every subscription -/

private theorem retireAll_empty (cause : Option String) :
    ∀ interests : List Interest, InterestsEmpty (retireAll cause interests).1
  | [] => by
    intro interest hmem
    simp [retireAll] at hmem
  | other :: rest => by
    intro interest hmem
    simp only [retireAll] at hmem
    rcases List.mem_cons.mp hmem with rfl | hmem
    · exact ⟨retire_queue cause other, retire_blocked cause other⟩
    · exact retireAll_empty cause rest interest hmem

private theorem retireAll_closes (cause : Option String) (interests : List Interest) :
    closesOf (retireAll cause interests).2 = [] := by
  induction interests with
  | nil => rfl
  | cons interest rest ih =>
    simp [retireAll, closesOf_append, retire_closes, ih]

private theorem retireAll_events (cause : Option String) (interests : List Interest) :
    eventsOf (retireAll cause interests).2 = [] := by
  induction interests with
  | nil => rfl
  | cons interest rest ih =>
    simp [retireAll, eventsOf_append, retire_events, ih]

private theorem retire_settlements (cause : Option String) (interest : Interest) :
    settlementsOf (retire cause interest).2 = [] := by
  cases cause with
  | none => rw [retire_effects_clean, settlementsOf_delivers]
  | some cause => rw [retire_effects_fatal]; rfl

private theorem retireAll_settlements (cause : Option String) (interests : List Interest) :
    settlementsOf (retireAll cause interests).2 = [] := by
  induction interests with
  | nil => rfl
  | cons interest rest ih =>
    simp only [retireAll]
    rw [settlementsOf_append, retire_settlements, ih]
    rfl

private theorem retireAll_deliveries_clean (interests : List Interest) :
    deliveriesOf (retireAll none interests).2 =
      interests.flatMap (fun interest =>
        interest.subscription.queue.map
          (fun msg => (interest.subscription.sid, msg))) := by
  induction interests with
  | nil => rfl
  | cons interest rest ih =>
    simp only [retireAll]
    rw [deliveriesOf_append, retire_deliveries, ih]
    simp [List.flatMap_cons]

private theorem retireAll_deliveries_fatal (cause : String) (interests : List Interest) :
    deliveriesOf (retireAll (some cause) interests).2 = [] := by
  induction interests with
  | nil => rfl
  | cons interest rest ih =>
    simp [retireAll, deliveriesOf_append, retire_deliveries, ih]

private theorem retireAll_delivered_clean (interests : List Interest) :
    (retireAll none interests).1.map (fun interest => interest.subscription.delivered) =
      interests.map (fun interest =>
        interest.subscription.delivered + interest.subscription.queue.length) := by
  induction interests with
  | nil => rfl
  | cons interest rest ih => simp [retireAll, retire_delivered, ih]

private theorem retireAll_dropped_clean (interests : List Interest) :
    (retireAll none interests).1.map (fun interest => interest.subscription.dropped) =
      interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.blockedCount) := by
  induction interests with
  | nil => rfl
  | cons interest rest ih => simp [retireAll, retire_dropped, ih]

private theorem retireAll_dropped_fatal (cause : String) (interests : List Interest) :
    (retireAll (some cause) interests).1.map (fun interest => interest.subscription.dropped) =
      interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.queue.length
          + interest.subscription.blockedCount) := by
  induction interests with
  | nil => rfl
  | cons interest rest ih => simp [retireAll, retire_dropped, ih]

/-! ## Settling requests at a close -/

/-- Every effect a close's request settlement carries is a settlement or a send. -/
private theorem settleForClose_kind (state : State) (cause : Option String) :
    ∀ effect ∈ (settleForClose state cause).2,
      (∃ settlement, effect = Effect.settle settlement) ∨
      (∃ bytes, effect = Effect.send bytes) := by
  intro effect hmem
  simp only [settleForClose] at hmem
  rcases List.mem_filterMap.mp hmem with ⟨inner, _hinner, hmap⟩
  cases inner with
  | settle settlement => exact Or.inl ⟨settlement, by simpa using hmap.symm⟩
  | unsubscribe sid =>
    cases cause with
    | some cause => simp at hmap
    | none => exact Or.inr ⟨_, by simpa using hmap.symm⟩
  | subscribe subject sid => simp at hmap
  | publish subject reply payload headers => simp at hmap

private theorem settleForClose_deliveries (state : State) (cause : Option String) :
    deliveriesOf (settleForClose state cause).2 = [] :=
  deliveriesOf_none _ (fun effect hmem sid msg heq => by
    rcases settleForClose_kind state cause effect hmem with ⟨settlement, rfl⟩ | ⟨bytes, rfl⟩ <;>
      simp at heq)

private theorem settleForClose_events (state : State) (cause : Option String) :
    eventsOf (settleForClose state cause).2 = [] :=
  eventsOf_none _ (fun effect hmem event heq => by
    rcases settleForClose_kind state cause effect hmem with ⟨settlement, rfl⟩ | ⟨bytes, rfl⟩ <;>
      simp at heq)

private theorem settleForClose_closes (state : State) (cause : Option String) :
    closesOf (settleForClose state cause).2 = [] :=
  closesOf_none _ (fun effect hmem cause' heq => by
    rcases settleForClose_kind state cause effect hmem with ⟨settlement, rfl⟩ | ⟨bytes, rfl⟩ <;>
      simp at heq)

private theorem settleForClose_pending (state : State) (cause : Option String) :
    (settleForClose state cause).1.pending = [] := by
  simp [settleForClose, Request.close]

/-- A clean close's tracker effects, after the session's translation, are one
settlement and one `UNSUB` per pending instance, in order. -/
private theorem settleForClose_none_filterMap (pending : List Request.Pending) :
    (pending.flatMap (fun pending =>
        [Request.Effect.settle
            { handle := pending.handle, sid := pending.sid,
              result := .error (.closed none) },
         Request.Effect.unsubscribe pending.sid])).filterMap (fun effect =>
        match effect with
        | .settle settlement => some (Effect.settle settlement)
        | .unsubscribe sid => some (Effect.send (encode (.unsub sid none)))
        | _ => none) =
      pending.flatMap (fun pending =>
        [Effect.settle
            { handle := pending.handle, sid := pending.sid,
              result := .error (.closed none) },
         Effect.send (encode (.unsub pending.sid none))]) := by
  induction pending with
  | nil => rfl
  | cons first rest ih =>
    rw [List.flatMap_cons, List.filterMap_append, List.flatMap_cons, ih]
    rfl

private theorem settleForClose_none_effects (state : State) :
    (settleForClose state none).2 =
      state.requests.pending.flatMap (fun pending =>
        [Effect.settle
            { handle := pending.handle, sid := pending.sid,
              result := .error (.closed none) },
         Effect.send (encode (.unsub pending.sid none))]) := by
  have hclose : (Request.close state.requests none).2 =
      state.requests.pending.flatMap (fun pending =>
        [Request.Effect.settle
            { handle := pending.handle, sid := pending.sid,
              result := .error (.closed none) },
         Request.Effect.unsubscribe pending.sid]) := by
    simp [Request.close]
  dsimp only [settleForClose]
  rw [hclose]
  exact settleForClose_none_filterMap state.requests.pending

/-- A clean close settles every pending instance, in order, with
`.error (.closed none)`. -/
private theorem settlementsOf_clean_flatMap (pending : List Request.Pending) :
    settlementsOf (pending.flatMap (fun pending =>
        [Effect.settle
            { handle := pending.handle, sid := pending.sid,
              result := .error (.closed none) },
         Effect.send (encode (.unsub pending.sid none))])) =
      pending.map (fun pending =>
        { handle := pending.handle, sid := pending.sid,
          result := .error (.closed none) }) := by
  induction pending with
  | nil => rfl
  | cons first rest ih =>
    rw [List.flatMap_cons, settlementsOf_append, List.map_cons, ih]
    rfl

private theorem settleForClose_none_settlements (state : State) :
    settlementsOf (settleForClose state none).2 =
      state.requests.pending.map (fun pending =>
        { handle := pending.handle, sid := pending.sid,
          result := .error (.closed none) }) := by
  rw [settleForClose_none_effects]
  exact settlementsOf_clean_flatMap state.requests.pending

/-! ## Closing -/

private theorem closeReconcile_phase (state : State) (cause : Option String) :
    (closeReconcile state cause).state.phase = .closed cause := by
  simp [closeReconcile]

private theorem closeReconcile_effects (state : State) (cause : Option String) :
    (closeReconcile state cause).effects =
      (settleForClose state cause).2 ++ (retireAll cause state.interests).2
        ++ [Effect.closed cause] := by
  simp [closeReconcile]

private theorem closeReconcile_last (state : State) (cause : Option String) :
    ∃ pre, (closeReconcile state cause).effects = pre ++ [Effect.closed cause] := by
  refine ⟨(settleForClose state cause).2 ++ (retireAll cause state.interests).2, ?_⟩
  rw [closeReconcile_effects, List.append_assoc]

private theorem closeReconcile_closes (state : State) (cause : Option String) :
    closesOf (closeReconcile state cause).effects = [cause] := by
  rw [closeReconcile_effects, closesOf_append, closesOf_append,
    settleForClose_closes, retireAll_closes]
  rfl

private theorem closeReconcile_events (state : State) (cause : Option String) :
    eventsOf (closeReconcile state cause).effects = [] := by
  rw [closeReconcile_effects, eventsOf_append, eventsOf_append,
    settleForClose_events, retireAll_events]
  rfl

private theorem closeReconcile_empty (state : State) (cause : Option String) :
    InterestsEmpty (closeReconcile state cause).state.interests := by
  simp only [closeReconcile]
  exact retireAll_empty cause state.interests

private theorem closeReconcile_pending (state : State) (cause : Option String) :
    (closeReconcile state cause).state.requests.pending = [] := by
  simp [closeReconcile, settleForClose_pending]

private theorem closeReconcile_deliveries (state : State) (cause : Option String) :
    deliveriesOf (closeReconcile state cause).effects =
      match cause with
      | none => queuedMessages state
      | some _ => [] := by
  cases cause with
  | none =>
    rw [closeReconcile_effects, deliveriesOf_append, deliveriesOf_append,
      settleForClose_deliveries, retireAll_deliveries_clean]
    simp [deliveriesOf, queuedMessages]
  | some cause =>
    rw [closeReconcile_effects, deliveriesOf_append, deliveriesOf_append,
      settleForClose_deliveries, retireAll_deliveries_fatal]
    simp [deliveriesOf]

private theorem closeReconcile_settlements (state : State) :
    settlementsOf (closeReconcile state none).effects =
      settlementsOf (settleForClose state none).2 := by
  rw [closeReconcile_effects, settlementsOf_append, settlementsOf_append,
    retireAll_settlements]
  simp [settlementsOf]

private theorem closeReconcile_delivered_clean (state : State) :
    (closeReconcile state none).state.interests.map
        (fun interest => interest.subscription.delivered) =
      state.interests.map (fun interest =>
        interest.subscription.delivered + interest.subscription.queue.length) := by
  simp [closeReconcile, retireAll_delivered_clean]

private theorem closeReconcile_dropped_clean (state : State) :
    (closeReconcile state none).state.interests.map
        (fun interest => interest.subscription.dropped) =
      state.interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.blockedCount) := by
  simp [closeReconcile, retireAll_dropped_clean]

private theorem closeReconcile_dropped_fatal (state : State) (cause : String) :
    (closeReconcile state (some cause)).state.interests.map
        (fun interest => interest.subscription.dropped) =
      state.interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.queue.length
          + interest.subscription.blockedCount) := by
  simp [closeReconcile, retireAll_dropped_fatal]

private theorem closeReconcile_fatal_balanced (state : State) (cause : String)
    (h : InterestsAccounted state.interests) :
    ∀ interest ∈ (closeReconcile state (some cause)).state.interests,
      interest.subscription.received =
        interest.subscription.delivered + interest.subscription.dropped := by
  intro interest hmem
  have hacc := closeReconcile_accounted state (some cause) h interest hmem
  have hempty := closeReconcile_empty state (some cause) interest hmem
  simp [hempty.1, hempty.2, Subscription.blockedCount] at hacc ⊢
  omega

/-! ## Refusals

A refusal is a `do` block whose first failing statement carries the whole
result, so each helper below reduces the guard that failed and then reports the
error it threw. -/

private theorem publish_refused_subject (state : State) (subject : String)
    (reply : Option String) (payload : Bytes) (h : isPublishSubject subject = false) :
    ∃ error, publish state subject reply payload = .error error :=
  ⟨_, by simp only [publish, h]; rfl⟩

private theorem subscribe_refused_subject (state : State) (subject : String)
    (queueGroup : Option String) (options : Options)
    (h : isSubscribeSubject subject = false) :
    ∃ error, subscribe state subject queueGroup options = .error error :=
  ⟨_, by simp only [subscribe, h]; rfl⟩

private theorem subscribe_refused_queue (state : State) (subject : String)
    (queue : String) (options : Options) (h : isQueueGroup queue = false) :
    ∃ error, subscribe state subject (some queue) options = .error error := by
  cases hsubject : isSubscribeSubject subject with
  | false => exact subscribe_refused_subject state subject (some queue) options hsubject
  | true => exact ⟨_, by simp only [subscribe, hsubject, h]; rfl⟩

private theorem subscribe_refused_options (state : State) (subject : String)
    (queueGroup : Option String) (options : Options) (h : options.valid = false) :
    ∃ error, subscribe state subject queueGroup options = .error error := by
  cases hsubject : isSubscribeSubject subject with
  | false => exact subscribe_refused_subject state subject queueGroup options hsubject
  | true =>
    cases queueGroup with
    | none => exact ⟨_, by simp only [subscribe, hsubject, h]; rfl⟩
    | some queue =>
      cases hqueue : isQueueGroup queue with
      | false => exact subscribe_refused_queue state subject queue options hqueue
      | true => exact ⟨_, by simp only [subscribe, hsubject, hqueue, h]; rfl⟩

private theorem request_refused_inbox (state : State) (inboxId : String)
    (subject : String) (payload : Bytes) (h : isToken inboxId = false) :
    ∃ error, request state inboxId subject payload = .error error := by
  cases hsubject : isPublishSubject subject with
  | false => exact ⟨_, by simp only [request, hsubject]; rfl⟩
  | true => exact ⟨_, by simp only [request, hsubject, h]; rfl⟩

private theorem unsubscribe_refused_missing (state : State) (sid : String)
    (h : state.findInterest sid = none) :
    ∃ error, unsubscribe state sid = .error error :=
  ⟨_, by simp only [unsubscribe, h]; rfl⟩

private theorem request_refused_subject (state : State) (inboxId : String)
    (subject : String) (payload : Bytes) (h : isPublishSubject subject = false) :
    ∃ error, request state inboxId subject payload = .error error :=
  ⟨_, by simp only [request, h]; rfl⟩

private theorem subscribe_refused_draining (state : State) (subject : String)
    (queueGroup : Option String) (options : Options) (h : state.phase = .draining) :
    ∃ error, subscribe state subject queueGroup options = .error error := by
  cases hsubject : isSubscribeSubject subject with
  | false => exact subscribe_refused_subject state subject queueGroup options hsubject
  | true =>
    cases queueGroup with
    | none =>
      cases hoptions : options.valid with
      | false => exact subscribe_refused_options state subject none options hoptions
      | true => exact ⟨_, by simp only [subscribe, hsubject, hoptions, h]; rfl⟩
    | some queue =>
      cases hqueue : isQueueGroup queue with
      | false => exact subscribe_refused_queue state subject queue options hqueue
      | true =>
        cases hoptions : options.valid with
        | false => exact subscribe_refused_options state subject (some queue) options hoptions
        | true => exact ⟨_, by simp only [subscribe, hsubject, hqueue, hoptions, h]; rfl⟩

private theorem request_refused_draining (state : State) (inboxId : String)
    (subject : String) (payload : Bytes) (h : state.phase = .draining) :
    ∃ error, request state inboxId subject payload = .error error := by
  cases hsubject : isPublishSubject subject with
  | false => exact request_refused_subject state inboxId subject payload hsubject
  | true =>
    cases hinbox : isToken inboxId with
    | false => exact request_refused_inbox state inboxId subject payload hinbox
    | true => exact ⟨_, by simp only [request, hsubject, hinbox, h]; rfl⟩

/-! ## One frame's failure channel

The connection machine answers a single frame with one of a few shapes, and
these are the facts the session's exclusivity statement rests on: a frame that
closes has at most one close and it is the last effect, a close and a delivery
never travel together, a clean close reports nothing, and a report never closes.
-/

/-- The close causes a connection effect list names, in order. -/
private def connectionCloses (effects : List Connection.Effect) : List (Option String) :=
  effects.filterMap (fun effect =>
    match effect with
    | .closed cause => some cause
    | _ => none)

/-- The deliveries a connection effect list carries, in order. -/
private def connectionDeliveries (effects : List Connection.Effect) :
    List Connection.Delivery :=
  effects.filterMap (fun effect =>
    match effect with
    | .deliver delivery => some delivery
    | _ => none)

/-- The report texts a connection effect list carries, in order. -/
private def connectionReports (effects : List Connection.Effect) : List String :=
  effects.filterMap (fun effect =>
    match effect with
    | .report text => some text
    | _ => none)

/-- A successful handshake's only effect is its `CONNECT`. -/
private theorem handshake_ok_send (state : Connection.State) (info : Info.Info)
    (outcome : Connection.Outcome)
    (h : Connection.handshake state info = .ok outcome) :
    ∃ bytes, outcome.effects = [Connection.Effect.send bytes] := by
  have hmet : Connection.tlsDemandUnmet state info = false :=
    Connection.Invariants.Machine.handshake_tls_demand_met h
  unfold Connection.handshake at h
  simp [hmet] at h
  by_cases hauth : info.authRequired = true ∧ state.credential = none
  · simp [hauth] at h
    cases h
  · simp [hauth] at h
    cases hcred : state.credential with
    | none => simp [hcred] at h; cases h; exact ⟨_, rfl⟩
    | some credential =>
      simp [hcred] at h
      cases hf : credential.fields info.nonce state.signer with
      | error e => rw [hf] at h; cases h
      | ok fields => rw [hf] at h; cases h; exact ⟨_, rfl⟩

/-- A greeting's effects are a `CONNECT`, a close, or none. -/
private theorem greet_shape (state : Connection.State) (json : String) :
    (Connection.greet state json).effects = [] ∨
    (∃ bytes, (Connection.greet state json).effects = [Connection.Effect.send bytes]) ∨
    (∃ cause, (Connection.greet state json).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Connection.greet
  split
  · cases hphase : state.phase <;> simp [hphase, Connection.failure]
  · split
    · cases hphase : state.phase <;> simp [hphase, Connection.failure]
    · exact Or.inr (Or.inl (handshake_ok_send state _ _ (by assumption)))

/-- A complaint's effects are a report, an authorization-failure report, a
close, or none. -/
private theorem complaint_shape (state : Connection.State) (message : String) :
    (Connection.complaint state message).effects = [] ∨
    (∃ text, (Connection.complaint state message).effects =
      [Connection.Effect.report text]) ∨
    (∃ text, (Connection.complaint state message).effects =
      [Connection.Effect.authFailure text]) ∨
    (∃ cause, (Connection.complaint state message).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Connection.complaint
  split
  · exact Or.inr (Or.inl ⟨_, rfl⟩)
  · split
    · exact Or.inr (Or.inr (Or.inl ⟨_, rfl⟩))
    · cases hphase : state.phase <;> simp [hphase, Connection.failure]

/-- A later `INFO`'s effects are a close or none. -/
private theorem update_shape (state : Connection.State) (json : String) :
    (Connection.update state json).effects = [] ∨
    (∃ cause, (Connection.update state json).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Connection.update
  split
  · cases hphase : state.phase <;> simp [hphase, Connection.failure]
  · exact Or.inl rfl

/-- A flush acknowledgement's effects are the acknowledgement and, when the drain
completes, one clean close; a heartbeat-purpose PONG in a draining connection
with no flush purpose left is the clean close alone. -/
private theorem acknowledged_shape (state : Connection.State) :
    (Connection.acknowledged state).effects = [] ∨
    (∃ id, (Connection.acknowledged state).effects =
      [Connection.Effect.flushAcked id]) ∨
    (∃ id, (Connection.acknowledged state).effects =
      [Connection.Effect.flushAcked id, Connection.Effect.closed none]) ∨
    (Connection.acknowledged state).effects = [Connection.Effect.closed none] := by
  unfold Connection.acknowledged
  split
  · exact Or.inl rfl
  · rename_i purpose rest _
    cases purpose with
    | heartbeat =>
      by_cases hd : state.phase = .draining
      · by_cases he : Connection.flushIdsOf rest = []
        · exact Or.inr (Or.inr (Or.inr (by simp [hd, he])))
        · exact Or.inl (by simp [hd, he])
      · exact Or.inl (by simp [hd])
    | flush id =>
      by_cases hd : state.phase = .draining
      · by_cases he : Connection.flushIdsOf rest = []
        · exact Or.inr (Or.inr (Or.inl ⟨id, by simp [hd, he]⟩))
        · exact Or.inr (Or.inl ⟨id, by simp [hd, he]⟩)
      · exact Or.inr (Or.inl ⟨id, by simp [hd]⟩)

/-- A delivery's effects are the delivery, a close, or none. -/
private theorem deliver_shape (state : Connection.State) (subject sid : View)
    (replyTo : Option View) (header : Option View) (payload : View) :
    (Connection.deliver state subject sid replyTo header payload).effects = [] ∨
    (∃ delivery, (Connection.deliver state subject sid replyTo header payload).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ cause, (Connection.deliver state subject sid replyTo header payload).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Connection.deliver
  split
  · cases hphase : state.phase <;> simp [hphase, Connection.failure]
  · exact Or.inr (Or.inl ⟨_, rfl⟩)

/-- A frame's step for a plain message is a delivery, a close, or none. -/
private theorem step_msg_shape (state : Connection.State) (m : Wire.Msg) :
    (Connection.step state (.msg m)).effects = [] ∨
    (∃ delivery, (Connection.step state (.msg m)).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ cause, (Connection.step state (.msg m)).effects =
      [Connection.Effect.closed (some cause)]) := by
  cases hphase : state.phase
  · exact Or.inr (Or.inr ⟨"the server delivered a message before the handshake",
      by simp [Connection.step, hphase, Connection.failure]⟩)
  · simp only [Connection.step, hphase, Connection.applyFrame]
    rcases deliver_shape state m.subject m.sid m.replyTo none m.payload with
      h | ⟨d, hd⟩ | ⟨c, hc⟩
    · exact Or.inl h
    · exact Or.inr (Or.inl ⟨d, hd⟩)
    · exact Or.inr (Or.inr ⟨c, hc⟩)
  · simp only [Connection.step, hphase, Connection.applyFrame]
    rcases deliver_shape state m.subject m.sid m.replyTo none m.payload with
      h | ⟨d, hd⟩ | ⟨c, hc⟩
    · exact Or.inl h
    · exact Or.inr (Or.inl ⟨d, hd⟩)
    · exact Or.inr (Or.inr ⟨c, hc⟩)
  · simp [Connection.step, hphase]
  · simp [Connection.step, hphase]

/-- A frame's step for a header message is a delivery, a close, or none. -/
private theorem step_hmsg_shape (state : Connection.State) (m : Wire.HMsg) :
    (Connection.step state (.hmsg m)).effects = [] ∨
    (∃ delivery, (Connection.step state (.hmsg m)).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ cause, (Connection.step state (.hmsg m)).effects =
      [Connection.Effect.closed (some cause)]) := by
  cases hphase : state.phase
  · exact Or.inr (Or.inr ⟨"the server delivered a message before the handshake",
      by simp [Connection.step, hphase, Connection.failure]⟩)
  · simp only [Connection.step, hphase, Connection.applyFrame]
    rcases deliver_shape state m.subject m.sid m.replyTo (some m.header) m.payload with
      h | ⟨d, hd⟩ | ⟨c, hc⟩
    · exact Or.inl h
    · exact Or.inr (Or.inl ⟨d, hd⟩)
    · exact Or.inr (Or.inr ⟨c, hc⟩)
  · simp only [Connection.step, hphase, Connection.applyFrame]
    rcases deliver_shape state m.subject m.sid m.replyTo (some m.header) m.payload with
      h | ⟨d, hd⟩ | ⟨c, hc⟩
    · exact Or.inl h
    · exact Or.inr (Or.inl ⟨d, hd⟩)
    · exact Or.inr (Or.inr ⟨c, hc⟩)
  · simp [Connection.step, hphase]
  · simp [Connection.step, hphase]

/-- A guarded plain message's effects are a delivery, a close, or none. -/
private theorem guarded_msg_shape (state : Connection.State) (m : Wire.Msg) :
    (Inbound.guarded state (.msg m) m.payload).effects = [] ∨
    (∃ delivery, (Inbound.guarded state (.msg m) m.payload).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ cause, (Inbound.guarded state (.msg m) m.payload).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Inbound.guarded
  split
  · exact step_msg_shape state m
  · split
    · exact step_msg_shape state m
    · cases hphase : state.phase <;> simp [hphase, Connection.failure]

/-- A guarded header message's effects are a delivery, a close, or none. -/
private theorem guarded_hmsg_shape (state : Connection.State) (m : Wire.HMsg) :
    (Inbound.guarded state (.hmsg m) m.payload).effects = [] ∨
    (∃ delivery, (Inbound.guarded state (.hmsg m) m.payload).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ cause, (Inbound.guarded state (.hmsg m) m.payload).effects =
      [Connection.Effect.closed (some cause)]) := by
  unfold Inbound.guarded
  split
  · exact step_hmsg_shape state m
  · split
    · exact step_hmsg_shape state m
    · cases hphase : state.phase <;> simp [hphase, Connection.failure]

/-- One frame's effects are one of the shapes the session's channels come from. -/
private theorem inbound_step_shape (state : Connection.State) (frame : ServerMessage) :
    (Inbound.step state frame).effects = [] ∨
    (∃ bytes, (Inbound.step state frame).effects = [Connection.Effect.send bytes]) ∨
    (∃ delivery, (Inbound.step state frame).effects =
      [Connection.Effect.deliver delivery]) ∨
    (∃ text, (Inbound.step state frame).effects =
      [Connection.Effect.report text]) ∨
    (∃ text, (Inbound.step state frame).effects =
      [Connection.Effect.authFailure text]) ∨
    (∃ cause, (Inbound.step state frame).effects =
      [Connection.Effect.closed (some cause)]) ∨
    (∃ id, (Inbound.step state frame).effects = [Connection.Effect.flushAcked id]) ∨
    (∃ id, (Inbound.step state frame).effects =
      [Connection.Effect.flushAcked id, Connection.Effect.closed none]) ∨
    (Inbound.step state frame).effects = [Connection.Effect.closed none] := by
  cases hphase : state.phase
  · cases frame with
    | info json =>
      rcases greet_shape state json with h | ⟨b, hb⟩ | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step, h])
      · exact Or.inr (Or.inl ⟨b, by simp [Inbound.step, hphase, Connection.step, hb]⟩)
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, hc]⟩)))))
    | msg m =>
      simp only [Inbound.step, Inbound.guarded, hphase, Connection.step, Connection.failure]
      split <;> (try split) <;>
        exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨_, rfl⟩)))))
    | hmsg m =>
      simp only [Inbound.step, Inbound.guarded, hphase, Connection.step, Connection.failure]
      split <;> (try split) <;>
        exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨_, rfl⟩)))))
    | ok => exact Or.inl (by simp [Inbound.step, hphase, Connection.step])
    | err message =>
      rcases complaint_shape state message with h | ⟨t, ht⟩ | ⟨a, ha⟩ | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inl ⟨t, by
          simp [Inbound.step, hphase, Connection.step, ht]⟩)))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨a, by
          simp [Inbound.step, hphase, Connection.step, ha]⟩))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, hc]⟩)))))
    | ping =>
      exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl
        ⟨"the server sent PING before the handshake, when only INFO may arrive", by
          simp [Inbound.step, hphase, Connection.step, Connection.failure]⟩)))))
    | pong =>
      exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl
        ⟨"the server sent PONG before the handshake, when only INFO may arrive", by
          simp [Inbound.step, hphase, Connection.step, Connection.failure]⟩)))))
  · -- connected
    cases frame with
    | info json =>
      rcases update_shape state json with h | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hc]⟩)))))
    | msg m =>
      rcases guarded_msg_shape state m with h | ⟨d, hd⟩ | ⟨c, hc⟩
      · exact Or.inl (by simpa [Inbound.step, hphase] using h)
      · exact Or.inr (Or.inr (Or.inl ⟨d, by simpa [Inbound.step, hphase] using hd⟩))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simpa [Inbound.step, hphase] using hc⟩)))))
    | hmsg m =>
      rcases guarded_hmsg_shape state m with h | ⟨d, hd⟩ | ⟨c, hc⟩
      · exact Or.inl (by simpa [Inbound.step, hphase] using h)
      · exact Or.inr (Or.inr (Or.inl ⟨d, by simpa [Inbound.step, hphase] using hd⟩))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simpa [Inbound.step, hphase] using hc⟩)))))
    | ok => exact Or.inl (by simp [Inbound.step, hphase, Connection.step, Connection.applyFrame])
    | err message =>
      rcases complaint_shape state message with h | ⟨t, ht⟩ | ⟨a, ha⟩ | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inl ⟨t, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, ht]⟩)))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨a, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, ha]⟩))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hc]⟩)))))
    | ping =>
      exact Or.inr (Or.inl ⟨encode .pong, by simp [Inbound.step, hphase, Connection.step,
        Connection.applyFrame]⟩)
    | pong =>
      rcases acknowledged_shape state with h | ⟨id, hid⟩ | ⟨id, hid⟩ | hclean
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨id, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hid]⟩))))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨id, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hid]⟩)))))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (by
          simpa [Inbound.step, hphase, Connection.step, Connection.applyFrame] using hclean))))))))
  · -- draining
    cases frame with
    | info json =>
      rcases update_shape state json with h | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hc]⟩)))))
    | msg m =>
      rcases guarded_msg_shape state m with h | ⟨d, hd⟩ | ⟨c, hc⟩
      · exact Or.inl (by simpa [Inbound.step, hphase] using h)
      · exact Or.inr (Or.inr (Or.inl ⟨d, by simpa [Inbound.step, hphase] using hd⟩))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simpa [Inbound.step, hphase] using hc⟩)))))
    | hmsg m =>
      rcases guarded_hmsg_shape state m with h | ⟨d, hd⟩ | ⟨c, hc⟩
      · exact Or.inl (by simpa [Inbound.step, hphase] using h)
      · exact Or.inr (Or.inr (Or.inl ⟨d, by simpa [Inbound.step, hphase] using hd⟩))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simpa [Inbound.step, hphase] using hc⟩)))))
    | ok => exact Or.inl (by simp [Inbound.step, hphase, Connection.step, Connection.applyFrame])
    | err message =>
      rcases complaint_shape state message with h | ⟨t, ht⟩ | ⟨a, ha⟩ | ⟨c, hc⟩
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inl ⟨t, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, ht]⟩)))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨a, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, ha]⟩))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨c, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hc]⟩)))))
    | ping =>
      exact Or.inr (Or.inl ⟨encode .pong, by simp [Inbound.step, hphase, Connection.step,
        Connection.applyFrame]⟩)
    | pong =>
      rcases acknowledged_shape state with h | ⟨id, hid⟩ | ⟨id, hid⟩ | hclean
      · exact Or.inl (by simp [Inbound.step, hphase, Connection.step,
          Connection.applyFrame, h])
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨id, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hid]⟩))))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨id, by
          simp [Inbound.step, hphase, Connection.step, Connection.applyFrame, hid]⟩)))))))
      · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (by
          simpa [Inbound.step, hphase, Connection.step, Connection.applyFrame] using hclean))))))))
  · -- closed
    cases frame <;> exact Or.inl (by simp [Inbound.step, hphase])
  · -- failed
    cases frame <;> exact Or.inl (by simp [Inbound.step, hphase])

/-- One frame's effects carry at most one close, and it is the last effect. -/
private theorem inbound_step_close_last (state : Connection.State) (frame : ServerMessage) :
    (connectionCloses (Inbound.step state frame).effects).length ≤ 1 ∧
    (∀ cause, Connection.Effect.closed cause ∈ (Inbound.step state frame).effects →
      ∃ pre, (Inbound.step state frame).effects =
        pre ++ [Connection.Effect.closed cause]) := by
  rcases inbound_step_shape state frame with
    h | ⟨b, h⟩ | ⟨d, h⟩ | ⟨t, h⟩ | ⟨a, h⟩ | ⟨c, h⟩ | ⟨id, h⟩ | ⟨id, h⟩ | hclean
  · rw [h]; simp [connectionCloses]
  · rw [h]; simp [connectionCloses]
  · rw [h]; simp [connectionCloses]
  · rw [h]; simp [connectionCloses]
  · rw [h]; simp [connectionCloses]
  · rw [h]
    constructor
    · simp [connectionCloses]
    · intro cause hmem
      simp only [List.mem_singleton] at hmem
      cases hmem
      exact ⟨[], rfl⟩
  · rw [h]; simp [connectionCloses]
  · rw [h]
    constructor
    · simp [connectionCloses]
    · intro cause hmem
      simp at hmem
      subst hmem
      exact ⟨[Connection.Effect.flushAcked id], by simp⟩
  · rw [hclean]
    constructor
    · simp [connectionCloses]
    · intro cause hmem
      simp only [List.mem_singleton] at hmem
      cases hmem
      exact ⟨[], rfl⟩

/-- A frame that closes delivers nothing. -/
private theorem inbound_step_close_no_delivery (state : Connection.State)
    (frame : ServerMessage) (cause : Option String)
    (h : Connection.Effect.closed cause ∈ (Inbound.step state frame).effects) :
    connectionDeliveries (Inbound.step state frame).effects = [] := by
  rcases inbound_step_shape state frame with
    hshape | ⟨b, hshape⟩ | ⟨d, hshape⟩ | ⟨t, hshape⟩ | ⟨a, hshape⟩ | ⟨c, hshape⟩ | ⟨id, hshape⟩ | ⟨id, hshape⟩ | hclean
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape]; simp [connectionDeliveries]
  · rw [hshape] at h; simp at h
  · rw [hshape]; simp [connectionDeliveries]
  · rw [hclean]; simp [connectionDeliveries]

/-- A clean close reports nothing. -/
private theorem inbound_step_clean_close_no_report (state : Connection.State)
    (frame : ServerMessage)
    (h : Connection.Effect.closed (none : Option String) ∈
      (Inbound.step state frame).effects) :
    connectionReports (Inbound.step state frame).effects = [] := by
  rcases inbound_step_shape state frame with
    hshape | ⟨b, hshape⟩ | ⟨d, hshape⟩ | ⟨t, hshape⟩ | ⟨a, hshape⟩ | ⟨c, hshape⟩ | ⟨id, hshape⟩ | ⟨id, hshape⟩ | hclean
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape]; simp [connectionReports]
  · rw [hclean]; simp [connectionReports]

/-- A frame that reports does not close. -/
private theorem inbound_step_report_no_close (state : Connection.State)
    (frame : ServerMessage) (text : String)
    (h : Connection.Effect.report text ∈ (Inbound.step state frame).effects) :
    connectionCloses (Inbound.step state frame).effects = [] := by
  rcases inbound_step_shape state frame with
    hshape | ⟨b, hshape⟩ | ⟨d, hshape⟩ | ⟨t, hshape⟩ | ⟨a, hshape⟩ | ⟨c, hshape⟩ | ⟨id, hshape⟩ | ⟨id, hshape⟩ | hclean
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape]; simp [connectionCloses]
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hshape] at h; simp at h
  · rw [hclean] at h; simp at h

/-! ## Absorbing a connection outcome

A delivery routed to a request instance or a subscription queue touches only
requests and interests, so it leaves both phases where they were; absorbing a
connection outcome that closes nowhere therefore leaves the session's phase and
connection untouched. -/

private theorem deliverTo_phases (state : State) (headers : Option Headers.HeaderBlock)
    (delivery : Connection.Delivery) :
    (deliverTo state headers delivery).1.phase = state.phase ∧
    (deliverTo state headers delivery).1.connection = state.connection := by
  unfold deliverTo
  unfold receiveInto
  unfold Request.respondBySid
  constructor
  · repeat' split
    all_goals rfl
  · repeat' split
    all_goals rfl

private theorem absorbEffects_closed_state {state : State}
    {headers : Option Headers.HeaderBlock} {effects : List Connection.Effect}
    {cause : Option String} (h : state.phase = .closed cause) :
    absorbEffects state headers effects = (state, []) := by
  cases effects with
  | nil => rfl
  | cons effect rest => simp [absorbEffects, h]

/-- A close absorbed before the session is terminal leaves it terminal with that
cause, whatever follows the close in the connection's effect list. -/
private theorem closesOf_unsub_head (sid : String) (rest : List Effect) :
    closesOf (Effect.send (encode (ClientCommand.unsub sid none)) :: rest) = closesOf rest :=
  rfl

/-- A settlement effect names no close. -/
private theorem closesOf_settle_head (settlement : Request.Settlement) (rest : List Effect) :
    closesOf (Effect.settle settlement :: rest) = closesOf rest := rfl

/-- An event names no close. -/
private theorem closesOf_event_head (event : Event) (rest : List Effect) :
    closesOf (Effect.event event :: rest) = closesOf rest := rfl

/-- A request tracker's routed effects name no close. -/
private theorem closesOf_translate (effects : List Request.Effect) :
    closesOf (translateRequestEffects effects) = [] := by
  induction effects with
  | nil => rfl
  | cons effect rest ih =>
    cases effect with
    | publish subject reply payload headers =>
      change closesOf (translateRequestEffects rest) = []
      exact ih
    | subscribe subject sid =>
      change closesOf (translateRequestEffects rest) = []
      exact ih
    | unsubscribe sid =>
      change closesOf
        (Effect.send (encode (ClientCommand.unsub sid none)) :: translateRequestEffects rest) = []
      rw [closesOf_unsub_head, ih]
    | settle settlement =>
      change closesOf (Effect.settle settlement :: translateRequestEffects rest) = []
      rw [closesOf_settle_head, ih]

/-- A list of events names no close. -/
private theorem closesOf_eventMap {α : Type} (f : α → Event) (xs : List α) :
    closesOf (xs.map (fun x => Effect.event (f x))) = [] := by
  induction xs with
  | nil => rfl
  | cons x rest ih =>
    change closesOf (Effect.event (f x) :: rest.map (fun y => Effect.event (f y))) = []
    rw [closesOf_event_head, ih]

/-- A delivery's routed effects name no close. -/
private theorem deliverTo_closes (state : State) (headers : Option Headers.HeaderBlock)
    (delivery : Connection.Delivery) :
    closesOf (deliverTo state headers delivery).2 = [] := by
  unfold deliverTo
  unfold receiveInto
  unfold Request.respondBySid
  repeat' split
  all_goals first
    | exact closesOf_translate _
    | exact closesOf_eventMap _ _
    | rfl

/-- A close the session starts itself is its only close, last, and terminal. -/
private theorem closeWith_closed_shape (state : State) (message : String)
    (hlive : ∀ c, state.phase ≠ .closed c) :
    closesOf (closeWith state message).effects = [some message] ∧
      (closeWith state message).state.phase = .closed (some message) ∧
      ∃ pre, (closeWith state message).effects = pre ++ [Effect.closed (some message)] := by
  cases hphase : state.phase with
  | closed c => exact absurd hphase (hlive c)
  | «open» =>
    simp only [closeWith, hphase]
    exact ⟨closeReconcile_closes state (some message),
      closeReconcile_phase state (some message),
      closeReconcile_last state (some message)⟩
  | draining =>
    simp only [closeWith, hphase]
    exact ⟨closeReconcile_closes state (some message),
      closeReconcile_phase state (some message),
      closeReconcile_last state (some message)⟩

/-- Absorbing one frame yields at most one session close. -/
private theorem absorb_step_close_count (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    (closesOf (absorb state (Inbound.step state.connection frame) headers).effects).length
      ≤ 1 := by
  rcases inbound_step_shape state.connection frame with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨authText, h⟩ | ⟨cause, h⟩ | ⟨id, h⟩
    | ⟨id, h⟩ | hclean
  · cases hphase : state.phase <;>
      simp [absorb, h, absorbEffects, hphase, closesOf]
  · cases hphase : state.phase <;>
      simp [absorb, h, absorbEffects, hphase, closesOf]
  · cases hphase : state.phase with
    | closed c => simp [absorb, h, absorbEffects, hphase, closesOf]
    | «open» =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [deliverTo_closes]
      simp
    | draining =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [deliverTo_closes]
      simp
  · cases hphase : state.phase <;>
      simp [absorb, h, absorbEffects, hphase, closesOf]
  · by_cases hlast : state.authRetried = true
    · cases hphase : state.phase with
      | closed c => simp [absorb, h, absorbEffects, hphase, hlast, closesOf]
      | «open» =>
        simp only [absorb, h, absorbEffects, hphase, hlast, List.append_nil]
        split
        · dsimp only
          rw [closeReconcile_closes]
          simp
        · simp [closesOf]
      | draining =>
        simp only [absorb, h, absorbEffects, hphase, hlast, List.append_nil]
        split
        · dsimp only
          rw [closeReconcile_closes]
          simp
        · simp [closesOf]
    · have hfalse : state.authRetried = false := by
        cases hb : state.authRetried <;> simp_all
      cases hphase : state.phase <;>
        simp [absorb, h, absorbEffects, hphase, hfalse, closesOf]
  · cases hphase : state.phase with
    | closed c => simp [absorb, h, absorbEffects, hphase, closesOf]
    | «open» =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp
    | draining =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp
  · cases hphase : state.phase <;>
      simp [absorb, h, absorbEffects, hphase, closesOf]
  · cases hphase : state.phase with
    | closed c => simp [absorb, h, absorbEffects, hphase, closesOf]
    | «open» =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp
    | draining =>
      simp only [absorb, h, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp
  · cases hphase : state.phase with
    | closed c => simp [absorb, hclean, absorbEffects, hphase, closesOf]
    | «open» =>
      simp only [absorb, hclean, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp
    | draining =>
      simp only [absorb, hclean, absorbEffects, hphase, List.append_nil]
      rw [closeReconcile_closes]
      simp

/-- A close carried by an effect list is one of the list's closes. -/
private theorem mem_closesOf {effects : List Effect} {cause : Option String}
    (h : Effect.closed cause ∈ effects) : cause ∈ closesOf effects := by
  induction effects with
  | nil => simp at h
  | cons effect rest ih =>
    cases effect with
    | send bytes =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | buffer bytes =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | deliver sid msg =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | event event =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | settle settlement =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | flushClosed id =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | reconnect cause =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
      · exact ih h
    | closed other =>
      rcases List.mem_cons.mp h with heq | h
      · cases heq
        simp [closesOf]
      · exact List.mem_cons_of_mem _ (ih h)

/-- The five failure channels one frame's effects can carry: at most one close,
that close last, no delivery or report beside a fatal close, no report beside a
clean one, and no close beside a report. -/
private def Exclusive (effects : List Effect) : Prop :=
  (closesOf effects).length ≤ 1 ∧
  (∀ cause, Effect.closed cause ∈ effects →
    ∃ pre, effects = pre ++ [Effect.closed cause]) ∧
  (∀ cause, Effect.closed (some cause) ∈ effects →
    deliveriesOf effects = [] ∧ eventsOf effects = []) ∧
  (Effect.closed (none : Option String) ∈ effects → eventsOf effects = []) ∧
  (∀ text, Effect.event (.report text) ∈ effects → closesOf effects = [])

private theorem exclusive_nil : Exclusive [] := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> simp [closesOf, deliveriesOf, eventsOf]

private theorem exclusive_send (bytes : Bytes) : Exclusive [Effect.send bytes] := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> simp [closesOf, deliveriesOf, eventsOf]

private theorem exclusive_report (text : String) :
    Exclusive [Effect.event (.report text)] := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> simp [closesOf, deliveriesOf, eventsOf]

private theorem exclusive_closeReconcile (state : State) (cause : Option String) :
    Exclusive (closeReconcile state cause).effects := by
  have hcloses := closeReconcile_closes state cause
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · simp [hcloses]
  · intro c hmem
    have hc : c ∈ closesOf (closeReconcile state cause).effects := mem_closesOf hmem
    rw [hcloses, List.mem_singleton] at hc
    rw [hc]
    exact closeReconcile_last state cause
  · intro c hmem
    have hc : some c ∈ closesOf (closeReconcile state cause).effects := mem_closesOf hmem
    rw [hcloses, List.mem_singleton] at hc
    rw [← hc]
    refine ⟨?_, closeReconcile_events state (some c)⟩
    rw [closeReconcile_deliveries]
  · intro _
    exact closeReconcile_events state cause
  · intro text hmem
    have hev : Event.report text ∈ eventsOf (closeReconcile state cause).effects :=
      mem_eventsOf hmem
    rw [closeReconcile_events] at hev
    simp at hev

/-- The session effects of absorbing one frame are one of six shapes. -/
private theorem absorb_step_shape (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    (absorb state (Inbound.step state.connection frame) headers).effects = [] ∨
    (∃ bytes, (absorb state (Inbound.step state.connection frame) headers).effects
      = [Effect.send bytes]) ∨
    (∃ delivery, (absorb state (Inbound.step state.connection frame) headers).effects =
      (deliverTo
        { state with connection := (Inbound.step state.connection frame).state }
        headers delivery).2) ∨
    (∃ text, (absorb state (Inbound.step state.connection frame) headers).effects
      = [Effect.event (.report text)]) ∨
    (∃ cause, (absorb state (Inbound.step state.connection frame) headers).effects
      = [Effect.reconnect cause]) ∨
    (∃ cause, (absorb state (Inbound.step state.connection frame) headers).effects =
      (closeReconcile
        { state with connection := (Inbound.step state.connection frame).state }
        cause).effects) := by
  rcases inbound_step_shape state.connection frame with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨authText, h⟩ | ⟨cause, h⟩ | ⟨id, h⟩
    | ⟨id, h⟩ | hclean
  · exact Or.inl (by
      dsimp only [absorb]
      rw [h]
      rfl)
  · exact Or.inr (Or.inl ⟨bytes, by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» => simp only [absorbEffects]
      | draining => simp only [absorbEffects]⟩)
  · exact Or.inr (Or.inr (Or.inl ⟨delivery, by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» =>
        simp only [absorbEffects]
        rw [List.append_nil]
      | draining =>
        simp only [absorbEffects]
        rw [List.append_nil]⟩))
  · exact Or.inr (Or.inr (Or.inr (Or.inl ⟨text, by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» => simp only [absorbEffects]
      | draining => simp only [absorbEffects]⟩)))
  · by_cases hlast : state.authRetried = true
    · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr ⟨some authText, by
        dsimp only [absorb]
        rw [h]
        cases hphase : state.phase with
        | closed c => exact absurd hphase (hopen c)
        | «open» => simp [absorbEffects, hlast]
        | draining => simp [absorbEffects, hlast]⟩))))
    · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inl ⟨authText, by
        dsimp only [absorb]
        rw [h]
        cases hphase : state.phase with
        | closed c => exact absurd hphase (hopen c)
        | «open» => simp [absorbEffects, hlast]
        | draining => simp [absorbEffects, hlast]⟩))))
  · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr ⟨some cause, by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» =>
        simp only [absorbEffects]
        rw [List.append_nil]
      | draining =>
        simp only [absorbEffects]
        rw [List.append_nil]⟩))))
  · exact Or.inl (by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» => simp only [absorbEffects]
      | draining => simp only [absorbEffects])
  · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr ⟨none, by
      dsimp only [absorb]
      rw [h]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» =>
        simp only [absorbEffects]
        rw [List.append_nil]
      | draining =>
        simp only [absorbEffects]
        rw [List.append_nil]⟩))))
  · exact Or.inr (Or.inr (Or.inr (Or.inr (Or.inr ⟨none, by
      dsimp only [absorb]
      rw [hclean]
      cases hphase : state.phase with
      | closed c => exact absurd hphase (hopen c)
      | «open» =>
        simp only [absorbEffects]
        rw [List.append_nil]
      | draining =>
        simp only [absorbEffects]
        rw [List.append_nil]⟩))))

/-- A frame's close, when it has one, is its last effect. -/
private theorem absorb_step_close_last (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    ∀ cause, Effect.closed cause ∈
        (absorb state (Inbound.step state.connection frame) headers).effects →
      ∃ pre, (absorb state (Inbound.step state.connection frame) headers).effects =
        pre ++ [Effect.closed cause] := by
  intro cause hmem
  rcases absorb_step_shape state frame headers hopen with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨reconnectCause, h⟩ | ⟨closeCause, h⟩
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hcl := mem_closesOf hmem
    rw [deliverTo_closes] at hcl
    simp at hcl
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hc := mem_closesOf hmem
    rw [closeReconcile_closes] at hc
    simp only [List.mem_singleton] at hc
    rw [h, hc]
    exact closeReconcile_last _ closeCause
/-- A fatal close carries no delivery and no report. -/
private theorem absorb_step_fatal (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    ∀ cause, Effect.closed (some cause) ∈
        (absorb state (Inbound.step state.connection frame) headers).effects →
      deliveriesOf (absorb state (Inbound.step state.connection frame) headers).effects = [] ∧
      eventsOf (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
  intro cause hmem
  rcases absorb_step_shape state frame headers hopen with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨reconnectCause, h⟩ | ⟨closeCause, h⟩
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hcl := mem_closesOf hmem
    rw [deliverTo_closes] at hcl
    simp at hcl
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hc := mem_closesOf hmem
    rw [closeReconcile_closes] at hc
    simp only [List.mem_singleton] at hc
    rw [h, ← hc]
    exact ⟨closeReconcile_deliveries _ (some cause), closeReconcile_events _ _⟩
/-- A clean close carries no report. -/
private theorem absorb_step_clean (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    Effect.closed (none : Option String) ∈
        (absorb state (Inbound.step state.connection frame) headers).effects →
      eventsOf (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
  intro hmem
  rcases absorb_step_shape state frame headers hopen with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨reconnectCause, h⟩ | ⟨closeCause, h⟩
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hcl := mem_closesOf hmem
    rw [deliverTo_closes] at hcl
    simp at hcl
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h]
    exact closeReconcile_events _ _
/-- A report never travels with a close. -/
private theorem absorb_step_report_no_close (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    ∀ text, Effect.event (.report text) ∈
        (absorb state (Inbound.step state.connection frame) headers).effects →
      closesOf (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
  intro text hmem
  rcases absorb_step_shape state frame headers hopen with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨reportText, h⟩ | ⟨reconnectCause, h⟩ | ⟨closeCause, h⟩
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    simp at hmem
  · rw [h]
    exact deliverTo_closes _ _ _
  · rw [h]
    rfl
  · rw [h] at hmem
    simp at hmem
  · rw [h] at hmem
    have hev : Event.report text ∈ eventsOf (closeReconcile _ closeCause).effects :=
      mem_eventsOf hmem
    rw [closeReconcile_events] at hev
    simp at hev
/-- A frame that does not end the session keeps every failure channel bound. -/
private theorem absorb_step_exclusive (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    Exclusive (absorb state (Inbound.step state.connection frame) headers).effects := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · exact absorb_step_close_count state frame headers hopen
  · exact absorb_step_close_last state frame headers hopen
  · exact absorb_step_fatal state frame headers hopen
  · exact absorb_step_clean state frame headers hopen
  · exact absorb_step_report_no_close state frame headers hopen

/-! ## One frame's outcome

A session that is not terminal answers a frame with one of these shapes: nothing,
a carried send, a routed delivery, a report, or a reconciled close.  Each keeps
the failure channels bound, which is what the exclusivity statement reads off. -/

/-- A handshake that succeeds absorbs as its one `CONNECT`. -/
private theorem absorb_single_send (state : State) (outcome : Connection.Outcome)
    (headers : Option Headers.HeaderBlock) (bytes : Bytes)
    (hopen : ∀ cause, state.phase ≠ .closed cause)
    (h : outcome.effects = [Connection.Effect.send bytes]) :
    (absorb state outcome headers).effects = [Effect.send bytes] := by
  dsimp only [absorb]
  rw [h]
  cases hphase : state.phase with
  | closed c => exact absurd hphase (hopen c)
  | «open» => simp only [absorbEffects]
  | draining => simp only [absorbEffects]

/-- A refused handshake carries no effect at all. -/
private theorem connect_ok_send (state : State) (info : Info.Info) (outcome : Outcome)
    (h : connect state info = .ok outcome) :
    ∃ (handshakeOutcome : Connection.Outcome) (bytes : Bytes),
      Connection.handshake state.connection info = .ok handshakeOutcome ∧
      handshakeOutcome.effects = [Connection.Effect.send bytes] ∧
      outcome = absorb state handshakeOutcome none := by
  unfold connect at h
  by_cases htls : Connection.tlsDemandUnmet state.connection info = true
  · simp [htls] at h
    change Except.error ConnectError.tlsRequired = Except.ok outcome at h
    cases h
  · have htls' : Connection.tlsDemandUnmet state.connection info = false := by
      cases hb : Connection.tlsDemandUnmet state.connection info with
      | false => rfl
      | true => exact absurd hb htls
    by_cases hauth : (info.authRequired && state.connection.credential.isNone) = true
    · simp [htls', hauth] at h
      change Except.error ConnectError.authRequired = Except.ok outcome at h
      cases h
    · have hauth' : (info.authRequired && state.connection.credential.isNone) = false := by
        cases hb : (info.authRequired && state.connection.credential.isNone) with
        | false => rfl
        | true => exact absurd hb hauth
      simp [htls', hauth'] at h
      cases hhandshake : Connection.handshake state.connection info with
      | error reason =>
        rw [hhandshake] at h
        change Except.error (ConnectError.credential reason) = Except.ok outcome at h
        cases h
      | ok handshakeOutcome =>
        rw [hhandshake] at h
        have hout : outcome = absorb state handshakeOutcome none := by
          have hsym : Except.ok outcome =
              pure (absorb state handshakeOutcome none) := h.symm
          change Except.ok outcome = Except.ok (absorb state handshakeOutcome none) at hsym
          exact (Except.ok.injEq _ _).mp hsym
        obtain ⟨bytes, heffects⟩ := handshake_ok_send state.connection info
          handshakeOutcome hhandshake
        exact ⟨handshakeOutcome, bytes, rfl, heffects, hout⟩

/-- A completed handshake keeps every failure channel bound. -/
private theorem exclusive_connect (state : State) (info : Info.Info) (outcome : Outcome)
    (hopen : ∀ cause, state.phase ≠ .closed cause)
    (h : connect state info = .ok outcome) : Exclusive outcome.effects := by
  obtain ⟨handshakeOutcome, bytes, _hhandshake, heffects, rfl⟩ :=
    connect_ok_send state info outcome h
  rw [absorb_single_send state handshakeOutcome none bytes hopen heffects]
  exact exclusive_send bytes

/-- A close initiated by the session keeps every failure channel bound. -/
private theorem exclusive_closeWith (state : State) (message : String)
    (hopen : ∀ cause, state.phase ≠ .closed cause) :
    Exclusive (closeWith state message).effects := by
  cases hphase : state.phase with
  | closed c => exact absurd hphase (hopen c)
  | «open» =>
    simp only [closeWith, hphase]
    exact exclusive_closeReconcile state (some message)
  | draining =>
    simp only [closeWith, hphase]
    exact exclusive_closeReconcile state (some message)

/-- A frame from a session that is not terminal keeps every failure channel
bound. -/
private theorem stepFrame_exclusive (state : State) (frame : ServerMessage)
    (outcome : Outcome) (h : stepFrame state frame = .ok outcome) :
    Exclusive outcome.effects := by
  unfold stepFrame at h
  split at h
  · rename_i hclosed
    obtain rfl : { state := state, effects := [] } = outcome := by
      simpa only [Except.ok.injEq] using h
    exact exclusive_nil
  · rename_i hopen
    cases frame with
    | info json =>
      cases hconn : state.connection.phase with
      | awaitingInfo =>
        simp only [hconn] at h
        cases hparse : Info.parse json.toUTF8 with
        | error message =>
          simp only [hparse] at h
          obtain ⟨text, hout⟩ : ∃ text, outcome = closeWith state text :=
            ⟨_, by simpa only [Except.ok.injEq] using h.symm⟩
          rw [hout]
          exact exclusive_closeWith state text hopen
        | ok info =>
          simp only [hparse] at h
          cases hconnect : connect state info with
          | error error =>
            simp only [hconnect] at h
            cases h
          | ok connected =>
            simp only [hconnect] at h
            obtain rfl : connected = outcome := by
              simpa only [Except.ok.injEq] using h
            exact exclusive_connect state info connected hopen hconnect
      | connected =>
        simp only [hconn] at h
        obtain rfl : absorb state (Inbound.step state.connection (.info json)) none = outcome := by
          simpa only [Except.ok.injEq] using h
        exact absorb_step_exclusive state (.info json) none hopen
      | draining =>
        simp only [hconn] at h
        obtain rfl : absorb state (Inbound.step state.connection (.info json)) none = outcome := by
          simpa only [Except.ok.injEq] using h
        exact absorb_step_exclusive state (.info json) none hopen
      | closed =>
        simp only [hconn] at h
        obtain rfl : absorb state (Inbound.step state.connection (.info json)) none = outcome := by
          simpa only [Except.ok.injEq] using h
        exact absorb_step_exclusive state (.info json) none hopen
      | failed reason =>
        simp only [hconn] at h
        obtain rfl : absorb state (Inbound.step state.connection (.info json)) none = outcome := by
          simpa only [Except.ok.injEq] using h
        exact absorb_step_exclusive state (.info json) none hopen
    | hmsg message =>
      by_cases hlim : withinLimit state message.payload = true
      · simp [hlim] at h
        cases hparse : Headers.parseHeaders message.header with
        | error error =>
          simp only [hparse] at h
          obtain ⟨text, hout⟩ : ∃ text, outcome = closeWith state text :=
            ⟨_, by simpa only [Except.ok.injEq] using h.symm⟩
          rw [hout]
          exact exclusive_closeWith state text hopen
        | ok block =>
          simp only [hparse] at h
          obtain rfl : absorb state (Inbound.step state.connection (.hmsg message))
              (some block) = outcome := by
            simpa only [Except.ok.injEq] using h
          exact absorb_step_exclusive state (.hmsg message) (some block) hopen
      · simp [hlim] at h
        obtain rfl : absorb state (Inbound.step state.connection (.hmsg message)) none = outcome := by
          simpa only [Except.ok.injEq] using h
        exact absorb_step_exclusive state (.hmsg message) none hopen
    | msg message =>
      dsimp only at h
      obtain rfl : absorb state (Inbound.step state.connection (.msg message)) none = outcome := by
        simpa only [Except.ok.injEq] using h
      exact absorb_step_exclusive state (.msg message) none hopen
    | ok =>
      dsimp only at h
      obtain rfl : absorb state (Inbound.step state.connection .ok) none = outcome := by
        simpa only [Except.ok.injEq] using h
      exact absorb_step_exclusive state .ok none hopen
    | err message =>
      dsimp only at h
      obtain rfl : absorb state (Inbound.step state.connection (.err message)) none = outcome := by
        simpa only [Except.ok.injEq] using h
      exact absorb_step_exclusive state (.err message) none hopen
    | ping =>
      dsimp only at h
      obtain rfl : absorb state (Inbound.step state.connection .ping) none = outcome := by
        simpa only [Except.ok.injEq] using h
      exact absorb_step_exclusive state .ping none hopen
    | pong =>
      dsimp only at h
      obtain rfl : absorb state (Inbound.step state.connection .pong) none = outcome := by
        simpa only [Except.ok.injEq] using h
      exact absorb_step_exclusive state .pong none hopen

/-- Completing a drain keeps every subscription's accounting. -/
private theorem finishDrain_accounted (outcome : Outcome)
    (h : InterestsAccounted outcome.state.interests) :
    InterestsAccounted (finishDrain outcome).state.interests := by
  unfold finishDrain
  split
  · exact closeReconcile_accounted outcome.state none h
  · exact h

/-- A caller's close keeps every subscription's accounting. -/
private theorem close_accounted (state : State) (outcome : Outcome)
    (h : InterestsAccounted state.interests) (hclose : close state = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  unfold close at hclose
  split at hclose
  · cases hclose
    exact closeReconcile_accounted state none h
  · cases hclose

/-- The drain deadline keeps every subscription's accounting. -/
private theorem onDrainDeadline_accounted (state : State)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (onDrainDeadline state).state.interests := by
  unfold onDrainDeadline
  split
  · exact closeReconcile_accounted state none h
  · exact h

/-- Ending a session with a cause keeps every subscription's accounting. -/
private theorem closeWith_accounted (state : State) (cause : String)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (closeWith state cause).state.interests := by
  unfold closeWith
  split
  · exact h
  · exact closeReconcile_accounted state (some cause) h

/-- A request's opening commands keep every subscription's accounting: each
connection success is absorbed, and the rest leave the interests alone. -/
private theorem startEffects_accounted (state : State) :
    ∀ (effects : List Request.Effect), InterestsAccounted state.interests →
      ∀ (final : State) (out : List Effect),
        startEffects state effects = .ok (final, out) →
          InterestsAccounted final.interests
  | [], h, final, out, heq => by
    simp only [startEffects] at heq
    cases heq
    exact h
  | effect :: rest, h, final, out, heq => by
    cases effect with
    | subscribe subject sid =>
      simp only [startEffects] at heq
      cases hsub : Connection.subscribe state.connection subject none sid with
      | error reason => rw [hsub] at heq; dsimp only at heq; cases heq
      | ok subscribed =>
        rw [hsub] at heq; dsimp only at heq
        cases hrec : startEffects (absorb state subscribed none).state rest with
        | error reason => rw [hrec] at heq; dsimp only at heq; cases heq
        | ok pair =>
          rw [hrec] at heq; dsimp only at heq
          cases heq
          exact startEffects_accounted (absorb state subscribed none).state rest
            (absorb_accounted state subscribed none h) pair.1 pair.2 hrec
    | publish subject reply payload headers =>
      simp only [startEffects] at heq
      cases hpub : Connection.publish state.connection subject (some reply) payload headers with
      | error reason => rw [hpub] at heq; dsimp only at heq; cases heq
      | ok published =>
        rw [hpub] at heq; dsimp only at heq
        cases hrec : startEffects (absorb state published none).state rest with
        | error reason => rw [hrec] at heq; dsimp only at heq; cases heq
        | ok pair =>
          rw [hrec] at heq; dsimp only at heq
          cases heq
          exact startEffects_accounted (absorb state published none).state rest
            (absorb_accounted state published none h) pair.1 pair.2 hrec
    | unsubscribe sid =>
      simp only [startEffects] at heq
      exact startEffects_accounted state rest h final out heq
    | settle settlement =>
      simp only [startEffects] at heq
      exact startEffects_accounted state rest h final out heq

/-- A request command keeps every subscription's accounting: its opening
commands leave the interests alone. -/
private theorem request_accounted (state : State) (inboxId subject : String) (payload : Bytes)
    (handle : Nat) (outcome : Outcome) (h : InterestsAccounted state.interests)
    (hrequest : request state inboxId subject payload = .ok (handle, outcome)) :
    InterestsAccounted outcome.state.interests := by
  rw [request_interests state inboxId subject payload handle outcome hrequest]
  exact h

/-- A greeting that succeeds keeps every subscription's accounting. -/
private theorem connect_accounted (state : State) (info : Nats.Info.Info)
    (outcome : Outcome) (h : InterestsAccounted state.interests)
    (hconnect : connect state info = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  unfold connect at hconnect
  cases htls : Connection.tlsDemandUnmet state.connection info with
  | true =>
    rw [htls] at hconnect; dsimp only at hconnect; cases hconnect
  | false =>
    cases hauth : (info.authRequired && state.connection.credential.isNone) with
    | true =>
      rw [htls, hauth] at hconnect; dsimp only at hconnect; cases hconnect
    | false =>
      rw [htls, hauth] at hconnect; dsimp only at hconnect
      cases hhand : Connection.handshake state.connection info with
      | error reason =>
        rw [hhand] at hconnect; dsimp only at hconnect; cases hconnect
      | ok hand =>
        rw [hhand] at hconnect; dsimp only at hconnect
        injection hconnect with hsub
        subst hsub
        exact absorb_accounted state hand none h

/-- A server frame keeps every subscription's accounting. -/
private theorem stepFrame_accounted (state : State) (frame : ServerMessage)
    (outcome : Outcome) (h : InterestsAccounted state.interests)
    (hstep : stepFrame state frame = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  unfold stepFrame at hstep
  cases hphase : state.phase with
  | closed cause =>
    rw [hphase] at hstep; try dsimp only at hstep; cases hstep
    exact h
  | «open» =>
    rw [hphase] at hstep; try dsimp only at hstep
    cases frame with
    | info json =>
      try dsimp only at hstep
      cases hconn : state.connection.phase with
      | awaitingInfo =>
        rw [hconn] at hstep; try dsimp only at hstep
        cases hparse : Info.parse json.toUTF8 with
        | error message =>
          rw [hparse] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
          exact closeWith_accounted state _ h
        | ok info =>
          rw [hparse] at hstep; try dsimp only at hstep
          cases hconnect : connect state info with
          | error error => rw [hconnect] at hstep; try dsimp only at hstep; cases hstep
          | ok connected =>
            rw [hconnect] at hstep; try dsimp only at hstep
            injection hstep with hsub; subst hsub
            exact connect_accounted state info connected h hconnect
      | connected =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | draining =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | closed =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | failed cause =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
    | msg m =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection (.msg m)) none h
    | hmsg m =>
      try dsimp only at hstep
      cases hwithin : withinLimit state m.payload with
      | true =>
        cases hparse : Headers.parseHeaders m.header with
        | error error =>
          rw [hwithin, hparse] at hstep; try dsimp only at hstep; cases hstep
          exact closeWith_accounted state _ h
        | ok block =>
          rw [hwithin, hparse] at hstep
          dsimp only at hstep
          have hout : outcome =
              { state := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).state,
                effects := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).effects } := by
            injection hstep with h
            exact h.symm
          rw [hout]
          exact absorb_accounted state (Inbound.step state.connection (.hmsg m)) (some block) h
      | false =>
        rw [hwithin] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.hmsg m)) none).state,
              effects := (absorb state (Inbound.step state.connection (.hmsg m)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout]
        exact absorb_accounted state (Inbound.step state.connection (.hmsg m)) none h
    | ok =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .ok) none h
    | err message =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection (.err message)) none h
    | ping =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .ping) none h
    | pong =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .pong) none h
  | draining =>
    rw [hphase] at hstep; try dsimp only at hstep
    cases frame with
    | info json =>
      try dsimp only at hstep
      cases hconn : state.connection.phase with
      | awaitingInfo =>
        rw [hconn] at hstep; try dsimp only at hstep
        cases hparse : Info.parse json.toUTF8 with
        | error message =>
          rw [hparse] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
          exact closeWith_accounted state _ h
        | ok info =>
          rw [hparse] at hstep; try dsimp only at hstep
          cases hconnect : connect state info with
          | error error => rw [hconnect] at hstep; try dsimp only at hstep; cases hstep
          | ok connected =>
            rw [hconnect] at hstep; try dsimp only at hstep
            injection hstep with hsub; subst hsub
            exact connect_accounted state info connected h hconnect
      | connected =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | draining =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | closed =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
      | failed cause =>
        rw [hconn] at hstep; try dsimp only at hstep; injection hstep with hsub; subst hsub
        exact absorb_accounted state (Inbound.step state.connection (.info json)) none h
    | msg m =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection (.msg m)) none h
    | hmsg m =>
      try dsimp only at hstep
      cases hwithin : withinLimit state m.payload with
      | true =>
        cases hparse : Headers.parseHeaders m.header with
        | error error =>
          rw [hwithin, hparse] at hstep; try dsimp only at hstep; cases hstep
          exact closeWith_accounted state _ h
        | ok block =>
          rw [hwithin, hparse] at hstep
          dsimp only at hstep
          have hout : outcome =
              { state := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).state,
                effects := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).effects } := by
            injection hstep with h
            exact h.symm
          rw [hout]
          exact absorb_accounted state (Inbound.step state.connection (.hmsg m)) (some block) h
      | false =>
        rw [hwithin] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.hmsg m)) none).state,
              effects := (absorb state (Inbound.step state.connection (.hmsg m)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout]
        exact absorb_accounted state (Inbound.step state.connection (.hmsg m)) none h
    | ok =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .ok) none h
    | err message =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection (.err message)) none h
    | ping =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .ping) none h
    | pong =>
      try dsimp only at hstep; cases hstep
      exact absorb_accounted state (Inbound.step state.connection .pong) none h

/-- A walk of decoded frames keeps every subscription's accounting. -/
private theorem feedFrames_accounted (state : State) :
    ∀ (frames : List ServerMessage), InterestsAccounted state.interests →
      ∀ (final : State) (effects : List Effect),
        feedFrames state frames = .ok { state := final, effects } →
          InterestsAccounted final.interests
  | [], h, final, effects, heq => by
    simp only [feedFrames] at heq
    cases heq
    exact h
  | frame :: rest, h, final, effects, heq => by
    simp only [feedFrames] at heq
    cases hstep : stepFrame state frame with
    | error error => rw [hstep] at heq; dsimp only at heq; cases heq
    | ok first =>
      rw [hstep] at heq; try dsimp only at heq
      cases hrec : feedFrames (finishDrain first).state rest with
      | error error => rw [hrec] at heq; dsimp only at heq; cases heq
      | ok later =>
        rw [hrec] at heq; try dsimp only at heq; cases heq
        exact feedFrames_accounted (finishDrain first).state rest
          (finishDrain_accounted first (stepFrame_accounted state frame first h hstep))
          later.1 later.2 hrec

/-- A read from the server keeps every subscription's accounting. -/
private theorem feed_accounted (state : State) (bytes : Bytes) (outcome : Outcome)
    (h : InterestsAccounted state.interests) (hfeed : feed state bytes = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  unfold feed at hfeed
  cases hphase : state.phase with
  | closed cause =>
    rw [hphase] at hfeed; dsimp only at hfeed; cases hfeed
    exact h
  | «open» =>
    rw [hphase] at hfeed; try dsimp only at hfeed
    unfold feedLive at hfeed
    cases hpair : Inbound.takeFrames (state.connection.buffer.append bytes).view [] with
    | mk frames rest =>
      rw [hpair] at hfeed; try dsimp only at hfeed
      cases hff : feedFrames { state with connection := { state.connection with buffer := Buffer.empty } } frames with
      | error e => rw [hff] at hfeed; try dsimp only at hfeed; cases hfeed
      | ok fo =>
        rw [hff] at hfeed; try dsimp only at hfeed
        cases rest with
        | error message =>
          have hacc :=
            feedFrames_accounted
              { state with connection := { state.connection with buffer := Buffer.empty } }
              frames h fo.1 fo.2 hff
          cases hfophase : fo.state.phase with
          | closed cause =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            exact hacc
          | «open» =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            simp only [onLoss, hfophase]
            exact absorb_accounted fo.state (Connection.disconnect fo.state.connection) none hacc
          | draining =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            simp only [onLoss, hfophase]
            exact absorb_accounted fo.state (Connection.disconnect fo.state.connection) none hacc
        | ok leftover =>
          injection hfeed with hout
          rw [← hout]
          exact feedFrames_accounted
            { state with connection := { state.connection with buffer := Buffer.empty } }
            frames h fo.1 fo.2 hff
  | draining =>
    rw [hphase] at hfeed; try dsimp only at hfeed
    unfold feedLive at hfeed
    cases hpair : Inbound.takeFrames (state.connection.buffer.append bytes).view [] with
    | mk frames rest =>
      rw [hpair] at hfeed; try dsimp only at hfeed
      cases hff : feedFrames { state with connection := { state.connection with buffer := Buffer.empty } } frames with
      | error e => rw [hff] at hfeed; try dsimp only at hfeed; cases hfeed
      | ok fo =>
        rw [hff] at hfeed; try dsimp only at hfeed
        cases rest with
        | error message =>
          have hacc :=
            feedFrames_accounted
              { state with connection := { state.connection with buffer := Buffer.empty } }
              frames h fo.1 fo.2 hff
          cases hfophase : fo.state.phase with
          | closed cause =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            exact hacc
          | «open» =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            simp only [onLoss, hfophase]
            exact absorb_accounted fo.state (Connection.disconnect fo.state.connection) none hacc
          | draining =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout]
            simp only [onLoss, hfophase]
            exact absorb_accounted fo.state (Connection.disconnect fo.state.connection) none hacc
        | ok leftover =>
          injection hfeed with hout
          rw [← hout]
          exact feedFrames_accounted
            { state with connection := { state.connection with buffer := Buffer.empty } }
            frames h fo.1 fo.2 hff

/-- Draining keeps every subscription's accounting. -/
private theorem drain_accounted (state : State) (outcome : Outcome)
    (h : InterestsAccounted state.interests) (hdrain : drain state = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  unfold drain at hdrain
  cases hphase : state.phase with
  | closed cause => rw [hphase] at hdrain; dsimp only at hdrain; cases hdrain
  | draining => rw [hphase] at hdrain; dsimp only at hdrain; cases hdrain
  | «open» =>
    rw [hphase] at hdrain; dsimp only at hdrain
    cases hflush : Connection.flush state.connection with
    | error reason => rw [hflush] at hdrain; dsimp only at hdrain; cases hdrain
    | ok flushed =>
      rw [hflush] at hdrain; dsimp only at hdrain
      injection hdrain with hout
      rw [← hout]
      exact absorb_accounted state flushed none h

/-- A request deadline keeps every subscription's accounting. -/
private theorem onTimeout_accounted (state : State) (handle : Nat)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (onTimeout state handle).state.interests := by
  unfold onTimeout
  cases hphase : state.phase with
  | closed cause => exact h
  | «open» =>
    dsimp only
    cases hconn : state.connection.phase <;> simp only [hconn]
    all_goals
      apply finishDrain_accounted
      simpa using h
  | draining =>
    dsimp only
    cases hconn : state.connection.phase <;> simp only [hconn]
    all_goals
      apply finishDrain_accounted
      simpa using h

/-- A publish keeps every subscription's accounting. -/
private theorem publish_accounted (state : State) (subject : String) (reply : Option String)
    (payload : Bytes) (outcome : Outcome) (h : InterestsAccounted state.interests)
    (hpublish : publish state subject reply payload = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  by_cases hsub : isPublishSubject subject = false
  · obtain ⟨error, hrefused⟩ := publish_refused_subject state subject reply payload hsub
    rw [hrefused] at hpublish
    cases hpublish
  · have hsub' : isPublishSubject subject = true := by
      cases hval : isPublishSubject subject <;> simp_all
    cases hrep : reply with
    | none =>
      rw [hrep] at hpublish
      simp only [publish, hsub'] at hpublish
      cases hphase : state.phase with
      | closed cause => rw [hphase] at hpublish; dsimp only at hpublish; cases hpublish
      | draining => rw [hphase] at hpublish; dsimp only at hpublish; cases hpublish
      | «open» =>
        rw [hphase] at hpublish; simp at hpublish
        cases hconn : Connection.publish state.connection subject none payload with
        | error reason => rw [hconn] at hpublish; dsimp only at hpublish; cases hpublish
        | ok published =>
          rw [hconn] at hpublish; simp at hpublish
          injection hpublish with hout
          rw [← hout]
          exact absorb_accounted state published none h
    | some target =>
      rw [hrep] at hpublish
      by_cases htarget : isPublishSubject target = false
      · have htarget' : isPublishSubject target = false := htarget
        simp only [publish, hsub', htarget'] at hpublish
        cases hpublish
      · have htarget' : isPublishSubject target = true := by
          cases hval : isPublishSubject target <;> simp_all
        simp only [publish, hsub', htarget'] at hpublish
        cases hphase : state.phase with
        | closed cause => rw [hphase] at hpublish; dsimp only at hpublish; cases hpublish
        | draining => rw [hphase] at hpublish; dsimp only at hpublish; cases hpublish
        | «open» =>
          rw [hphase] at hpublish; simp at hpublish
          cases hconn : Connection.publish state.connection subject (some target) payload with
          | error reason => rw [hconn] at hpublish; dsimp only at hpublish; cases hpublish
          | ok published =>
            rw [hconn] at hpublish; simp at hpublish
            injection hpublish with hout
            rw [← hout]
            exact absorb_accounted state published none h

/-- Withdrawing a subscription keeps every remaining subscription's accounting. -/
private theorem unsubscribe_accounted (state : State) (sid : String) (outcome : Outcome)
    (h : InterestsAccounted state.interests)
    (hunsub : unsubscribe state sid = .ok outcome) :
    InterestsAccounted outcome.state.interests := by
  by_cases hfind : state.findInterest sid = none
  · obtain ⟨error, hrefused⟩ := unsubscribe_refused_missing state sid hfind
    rw [hrefused] at hunsub
    cases hunsub
  · have hfind' : ∃ interest, state.findInterest sid = some interest := by
      cases hval : state.findInterest sid with
      | none => simp_all
      | some interest => exact ⟨interest, rfl⟩
    obtain ⟨interest, hfind'⟩ := hfind'
    simp only [unsubscribe, hfind'] at hunsub
    cases hphase : state.phase with
    | closed cause => rw [hphase] at hunsub; dsimp only at hunsub; cases hunsub
    | «open» =>
      rw [hphase] at hunsub; simp at hunsub
      cases hconn : Connection.unsubscribe state.connection sid none with
      | error reason => rw [hconn] at hunsub; dsimp only at hunsub; cases hunsub
      | ok unsubscribed =>
        rw [hconn] at hunsub; simp at hunsub
        injection hunsub with hout
        rw [← hout]
        intro i hi
        exact absorb_accounted state unsubscribed none h i (List.mem_filter.mp hi).1
    | draining =>
      rw [hphase] at hunsub; simp at hunsub
      cases hconn : Connection.unsubscribe state.connection sid none with
      | error reason => rw [hconn] at hunsub; dsimp only at hunsub; cases hunsub
      | ok unsubscribed =>
        rw [hconn] at hunsub; simp at hunsub
        injection hunsub with hout
        rw [← hout]
        intro i hi
        exact absorb_accounted state unsubscribed none h i (List.mem_filter.mp hi).1

/-- A new subscription keeps every older subscription's accounting. -/
private theorem subscribe_accounted (state : State) (subject : String)
    (queueGroup : Option String) (options : Options) (sid : String) (outcome : Outcome)
    (h : InterestsAccounted state.interests)
    (hsubscribe : subscribe state subject queueGroup options = .ok (sid, outcome)) :
    InterestsAccounted outcome.state.interests := by
  by_cases hsub : isSubscribeSubject subject = false
  · obtain ⟨error, hrefused⟩ := subscribe_refused_subject state subject queueGroup options hsub
    rw [hrefused] at hsubscribe
    cases hsubscribe
  · have hsub' : isSubscribeSubject subject = true := by
      cases hval : isSubscribeSubject subject <;> simp_all
    cases hq : queueGroup with
    | none =>
      rw [hq] at hsubscribe
      by_cases hopt : options.valid = false
      · obtain ⟨error, hrefused⟩ := subscribe_refused_options state subject none options hopt
        rw [hrefused] at hsubscribe
        cases hsubscribe
      · have hopt' : options.valid = true := by
          cases hval : options.valid <;> simp_all
        simp only [subscribe, hsub', hopt'] at hsubscribe
        cases hphase : state.phase with
        | closed cause => rw [hphase] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
        | draining => rw [hphase] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
        | «open» =>
          rw [hphase] at hsubscribe; simp at hsubscribe
          cases hconn : Connection.subscribe state.connection subject none (toString "s" ++ state.nextSid.repr) with
          | error reason => rw [hconn] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
          | ok subscribed =>
            rw [hconn] at hsubscribe; simp at hsubscribe
            injection hsubscribe with hout
            injection hout with hsid hstate
            rw [← hstate]
            intro i hi
            rcases List.mem_append.mp hi with hi | hi
            · exact absorb_accounted state subscribed none h i hi
            · simp only [List.mem_singleton] at hi
              subst hi
              simp [Subscription.blockedCount]
    | some queue =>
      rw [hq] at hsubscribe
      by_cases hqueue : isQueueGroup queue = false
      · obtain ⟨error, hrefused⟩ := subscribe_refused_queue state subject queue options hqueue
        rw [hrefused] at hsubscribe
        cases hsubscribe
      · have hqueue' : isQueueGroup queue = true := by
          cases hval : isQueueGroup queue <;> simp_all
        by_cases hopt : options.valid = false
        · obtain ⟨error, hrefused⟩ := subscribe_refused_options state subject (some queue) options hopt
          rw [hrefused] at hsubscribe
          cases hsubscribe
        · have hopt' : options.valid = true := by
            cases hval : options.valid <;> simp_all
          simp only [subscribe, hsub', hqueue', hopt'] at hsubscribe
          cases hphase : state.phase with
          | closed cause => rw [hphase] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
          | draining => rw [hphase] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
          | «open» =>
            rw [hphase] at hsubscribe; simp at hsubscribe
            cases hconn : Connection.subscribe state.connection subject (some queue) (toString "s" ++ state.nextSid.repr) with
            | error reason => rw [hconn] at hsubscribe; dsimp only at hsubscribe; cases hsubscribe
            | ok subscribed =>
              rw [hconn] at hsubscribe; simp at hsubscribe
              injection hsubscribe with hout
              injection hout with hsid hstate
              rw [← hstate]
              intro i hi
              rcases List.mem_append.mp hi with hi | hi
              · exact absorb_accounted state subscribed none h i hi
              · simp only [List.mem_singleton] at hi
                subst hi
                simp [Subscription.blockedCount]

/-- Taking a queued head keeps every subscription's accounting: the dequeued
queue's equation is the queue model's one-step conservation, and every other
subscription is untouched. -/
private theorem dequeueInto_accounted (state : State) (sid : String)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (dequeueInto state sid).1.interests := by
  unfold dequeueInto
  split
  · split
    · exact h
    · rename_i interest hfind
      dsimp only
      split
      · exact h
      · intro other hmem
        simp only [List.mem_map] at hmem
        obtain ⟨j, hj, rfl⟩ := hmem
        by_cases hsid : (j.subscription.sid == sid) = true
        · simp only [hsid, if_true]
          have hmemInterest : interest ∈ state.interests :=
            List.mem_of_find?_eq_some hfind
          have hcons := Nats.Client.Queue.queue_accounting_conserved interest.options
            interest.subscription [Nats.Client.Queue.Step.deliver] (h interest hmemInterest)
          simpa [Nats.Client.Queue.run, Nats.Client.Queue.runAux,
            Nats.Client.Queue.runAuxRev, Nats.Client.Queue.step] using hcons
        · simp only [hsid, if_false]
          exact h j hj
  · exact h

/-- One input keeps every subscription's accounting. -/
private theorem stepInput_accounted (state : State) (input : Input)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (stepInput state input).1.interests := by
  cases input with
  | publish subject reply payload =>
    cases hok : publish state subject reply payload with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      exact publish_accounted state subject reply payload outcome h hok
  | publishWithHeaders subject reply payload headers =>
    cases hok : publish state subject reply payload (some headers) with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      by_cases hsub : isPublishSubject subject = false
      · simp only [publish, hsub] at hok
        cases hok
      · have hsub' : isPublishSubject subject = true := by
          cases hval : isPublishSubject subject <;> simp_all
        cases hrep : reply with
        | none =>
          rw [hrep] at hok
          simp only [publish, hsub'] at hok
          cases hphase : state.phase with
          | closed cause => rw [hphase] at hok; dsimp only at hok; cases hok
          | draining => rw [hphase] at hok; dsimp only at hok; cases hok
          | «open» =>
            rw [hphase] at hok; simp at hok
            cases hconn : Connection.publish state.connection subject none payload
                (some headers) with
            | error reason => rw [hconn] at hok; dsimp only at hok; cases hok
            | ok published =>
              rw [hconn] at hok; simp at hok
              injection hok with hout
              rw [← hout]
              exact absorb_accounted state published none h
        | some target =>
          rw [hrep] at hok
          by_cases htarget : isPublishSubject target = false
          · simp only [publish, hsub', htarget] at hok
            cases hok
          · have htarget' : isPublishSubject target = true := by
              cases hval : isPublishSubject target <;> simp_all
            simp only [publish, hsub', htarget'] at hok
            cases hphase : state.phase with
            | closed cause => rw [hphase] at hok; dsimp only at hok; cases hok
            | draining => rw [hphase] at hok; dsimp only at hok; cases hok
            | «open» =>
              rw [hphase] at hok; simp at hok
              cases hconn : Connection.publish state.connection subject (some target) payload
                  (some headers) with
              | error reason => rw [hconn] at hok; dsimp only at hok; cases hok
              | ok published =>
                rw [hconn] at hok; simp at hok
                injection hok with hout
                rw [← hout]
                exact absorb_accounted state published none h
  | subscribe subject queueGroup options =>
    cases hok : subscribe state subject queueGroup options with
    | error e => simp only [stepInput, hok]; exact h
    | ok pair =>
      simp only [stepInput, hok]
      exact subscribe_accounted state subject queueGroup options pair.1 pair.2 h hok
  | unsubscribe sid =>
    cases hok : unsubscribe state sid with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      exact unsubscribe_accounted state sid outcome h hok
  | dequeue sid =>
    simp only [stepInput]
    exact dequeueInto_accounted state sid h
  | request inboxId subject payload =>
    cases hok : request state inboxId subject payload with
    | error e => simp only [stepInput, hok]; exact h
    | ok pair =>
      simp only [stepInput, hok]
      exact request_accounted state inboxId subject payload pair.1 pair.2 h hok
  | requestWithHeaders inboxId subject payload headers =>
    cases hok : request state inboxId subject payload (some headers) with
    | error e => simp only [stepInput, hok]; exact h
    | ok pair =>
      simp only [stepInput, hok]
      unfold request at hok
      cases hcond1 : (!isPublishSubject subject) with
      | true => rw [hcond1] at hok; dsimp only at hok; cases hok
      | false =>
        cases hcond2 : (!isToken inboxId) with
        | true => rw [hcond1, hcond2] at hok; dsimp only at hok; cases hok
        | false =>
          rw [hcond1, hcond2] at hok; dsimp only at hok
          cases hphase : state.phase with
          | closed cause => rw [hphase] at hok; dsimp only at hok; cases hok
          | draining => rw [hphase] at hok; dsimp only at hok; cases hok
          | «open» =>
            rw [hphase] at hok; dsimp only at hok
            cases hstep : startEffects
              { connection := state.connection, interests := state.interests,
                requests :=
                  (Request.request state.requests inboxId subject payload
                    (some headers)).state,
                phase := Phase.open, nextSid := state.nextSid,
                  authRetried := state.authRetried }
              (Request.request state.requests inboxId subject payload
                (some headers)).effects with
            | error reason => rw [hstep] at hok; dsimp only at hok; cases hok
            | ok done =>
              rw [hstep] at hok; dsimp only at hok; cases hok
              exact startEffects_accounted
                { connection := state.connection, interests := state.interests,
                  requests :=
                    (Request.request state.requests inboxId subject payload
                      (some headers)).state,
                  phase := Phase.open, nextSid := state.nextSid,
                  authRetried := state.authRetried }
                _ h done.1 done.2 hstep
  | drain =>
    cases hok : drain state with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      exact drain_accounted state outcome h hok
  | close =>
    cases hok : close state with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      exact close_accounted state outcome h hok
  | feed bytes =>
    cases hok : feed state bytes with
    | error e => simp only [stepInput, hok]; exact h
    | ok outcome =>
      simp only [stepInput, hok]
      exact feed_accounted state bytes outcome h hok
  | timeout handle =>
    simp only [stepInput]
    exact onTimeout_accounted state handle h
  | drainDeadline =>
    simp only [stepInput]
    exact onDrainDeadline_accounted state h

/-- A trace keeps every subscription's accounting. -/
private theorem run_accounted (state : State) (trace : List Input)
    (h : InterestsAccounted state.interests) :
    InterestsAccounted (run state trace).1.interests := by
  induction trace generalizing state with
  | nil => exact h
  | cons input rest ih =>
    simp only [run]
    exact ih (stepInput state input).1 (stepInput_accounted state input h)

/-! ## The statements -/

/-- The drain deadline hands over the queued prefix and closes exactly once.

On the deadline a draining session delivers every queued message in
subscription and FIFO order, counts each delivered, counts any pending blocked
message once as dropped, and ends with one clean `closed none`.  No delivery
follows the close, no `slowConsumer` is reported, and nothing is left queued or
blocked. -/
theorem drain_emits_queued_messages_and_closes_once (state : State)
    (outcome : Outcome) (hdraining : state.phase = .draining)
    (hdeadline : onDrainDeadline state = outcome) :
    (∃ pre, outcome.effects = pre ++ [Effect.closed none] ∧
      deliveriesOf pre = queuedMessages state) ∧
    closesOf outcome.effects = [none] ∧
    outcome.state.phase = .closed none ∧
    QueuesEmpty outcome.state ∧
    deliveredCounts outcome.state =
      state.interests.map (fun interest =>
        interest.subscription.delivered + interest.subscription.queue.length) ∧
    droppedCounts outcome.state =
      state.interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.blockedCount) ∧
    (∀ sid, Effect.event (.slowConsumer sid) ∉ outcome.effects) := by
  subst hdeadline
  simp only [onDrainDeadline, hdraining]
  refine ⟨⟨(settleForClose state none).2 ++ (retireAll none state.interests).2, ?_, ?_⟩,
    ?_, ?_, ?_, ?_, ?_, ?_⟩
  · rw [closeReconcile_effects, List.append_assoc]
  · rw [deliveriesOf_append, settleForClose_deliveries, retireAll_deliveries_clean]
    simp [queuedMessages]
  · exact closeReconcile_closes state none
  · exact closeReconcile_phase state none
  · exact closeReconcile_empty state none
  · exact closeReconcile_delivered_clean state
  · exact closeReconcile_dropped_clean state
  · intro sid hmem
    have hmem' : Event.slowConsumer sid ∈ eventsOf (closeReconcile state none).effects :=
      mem_eventsOf hmem
    rw [closeReconcile_events] at hmem'
    simp at hmem'

/-- A caller's close is clean.

Closing hands over every queued message in subscription and FIFO order before
the terminal effect, counts any pending blocked message once as dropped, ends
with exactly one `closed none`, reports no `slowConsumer`, and leaves nothing
queued or blocked. -/
theorem caller_close_is_clean (state : State) (outcome : Outcome)
    (hclose : close state = .ok outcome) :
    (∃ pre, outcome.effects = pre ++ [Effect.closed none] ∧
      deliveriesOf pre = queuedMessages state) ∧
    closesOf outcome.effects = [none] ∧
    outcome.state.phase = .closed none ∧
    QueuesEmpty outcome.state ∧
    deliveredCounts outcome.state =
      state.interests.map (fun interest =>
        interest.subscription.delivered + interest.subscription.queue.length) ∧
    droppedCounts outcome.state =
      state.interests.map (fun interest =>
        interest.subscription.dropped + interest.subscription.blockedCount) ∧
    (settlementsOf outcome.effects).map Nats.Client.Request.Settlement.handle =
      state.requests.pending.map Nats.Client.Request.Pending.handle ∧
    (settlementsOf outcome.effects).map (fun settlement => settlement.result) =
      state.requests.pending.map (fun _ => .error (.closed (none : Option String))) ∧
    (settlementsOf outcome.effects).map Nats.Client.Request.Settlement.sid =
      state.requests.pending.map Nats.Client.Request.Pending.sid ∧
    (∀ sid, Effect.event (.slowConsumer sid) ∉ outcome.effects) := by
  unfold close at hclose
  cases hphase : state.phase with
  | «open» =>
    rw [hphase] at hclose
    change Except.ok (closeReconcile state none) = Except.ok outcome at hclose
    have hout : outcome = closeReconcile state none :=
      (Except.ok.injEq _ _).mp hclose |>.symm
    rw [hout]
    refine ⟨⟨(settleForClose state none).2 ++ (retireAll none state.interests).2, ?_, ?_⟩,
      closeReconcile_closes state none,
      closeReconcile_phase state none,
      closeReconcile_empty state none,
      closeReconcile_delivered_clean state,
      closeReconcile_dropped_clean state,
      ?_, ?_, ?_, ?_⟩
    · rw [closeReconcile_effects, List.append_assoc]
    · rw [deliveriesOf_append, settleForClose_deliveries, retireAll_deliveries_clean]
      simp [queuedMessages]
    · rw [closeReconcile_settlements, settleForClose_none_settlements, List.map_map]
      rfl
    · rw [closeReconcile_settlements, settleForClose_none_settlements, List.map_map]
      rfl
    · rw [closeReconcile_settlements, settleForClose_none_settlements, List.map_map]
      rfl
    · intro sid hmem
      have hmem' : Event.slowConsumer sid ∈ eventsOf (closeReconcile state none).effects :=
        mem_eventsOf hmem
      rw [closeReconcile_events] at hmem'
      simp at hmem'
  | draining =>
    rw [hphase] at hclose
    change Except.error (CommandError.phase .draining) = Except.ok outcome at hclose
    cases hclose
  | closed cause =>
    rw [hphase] at hclose
    change Except.error (CommandError.phase (.closed cause)) = Except.ok outcome at hclose
    cases hclose

/-- A refused command carries out nothing. -/
theorem invalid_command_has_no_effect :
    (∀ (state : State) (subject : String) (reply : Option String) (payload : Bytes),
      isPublishSubject subject = false →
        ∃ error, publish state subject reply payload = .error error) ∧
    (∀ (state : State) (subject : String) (queueGroup : Option String) (options : Options),
      isSubscribeSubject subject = false →
        ∃ error, subscribe state subject queueGroup options = .error error) ∧
    (∀ (state : State) (subject : String) (queue : String) (options : Options),
      isQueueGroup queue = false →
        ∃ error, subscribe state subject (some queue) options = .error error) ∧
    (∀ (state : State) (subject : String) (queueGroup : Option String) (options : Options),
      options.valid = false →
        ∃ error, subscribe state subject queueGroup options = .error error) ∧
    (∀ (state : State) (inboxId : String) (subject : String) (payload : Bytes),
      isPublishSubject subject = false →
        ∃ error, request state inboxId subject payload = .error error) ∧
    (∀ (state : State) (inboxId : String) (subject : String) (payload : Bytes),
      isToken inboxId = false →
        ∃ error, request state inboxId subject payload = .error error) ∧
    (∀ (state : State) (sid : String),
      state.findInterest sid = none →
        ∃ error, unsubscribe state sid = .error error) :=
  ⟨publish_refused_subject, subscribe_refused_subject, subscribe_refused_queue,
    subscribe_refused_options, request_refused_subject, request_refused_inbox,
    unsubscribe_refused_missing⟩

/-- A handshake this client cannot complete is a typed refusal: a server that
demands TLS over a plaintext carrier gets its own typed value rather than a
credential-shaped one, and a required credential with none supplied gets the
credential's. -/
theorem connect_refusal_is_typed (state : State) (info : Info.Info) :
    (info.tlsRequired = true → state.connection.carrierTlsEstablished = false →
      connect state info = .error .tlsRequired) ∧
    (info.tlsRequired = false → info.authRequired = true →
      state.connection.credential = none →
      connect state info = .error .authRequired) := by
  constructor
  · intro htls hcarrier
    have hcond : Connection.tlsDemandUnmet state.connection info = true := by
      simp [Connection.tlsDemandUnmet, htls, hcarrier]
    simp [connect, hcond]
    rfl
  · intro htls hauth hcred
    have hcond : Connection.tlsDemandUnmet state.connection info = false := by
      simp [Connection.tlsDemandUnmet, htls]
    simp [connect, hcond, hauth, hcred]
    rfl

/-- A handshake this client can complete is accepted: once the carrier has
established verified TLS, the same TLS demand the plaintext carrier refuses is
answered, provided no credential is needed.

This is the other side of `connect_refusal_is_typed`, and the concrete witness
below applies it to the exact `CONNECT` it puts on the wire. -/
theorem connect_accepts_verified_carrier (state : State) (info : Info.Info) :
    state.connection.credential = none →
    info.tlsRequired = true → info.authRequired = false →
    state.connection.carrierTlsEstablished = true →
    ∃ outcome, connect state info = .ok outcome := by
  intro hcred htls hauth hcarrier
  have hcond : Connection.tlsDemandUnmet state.connection info = false := by
    simp [Connection.tlsDemandUnmet, hcarrier]
  obtain ⟨handshakeOutcome, hok⟩ :
      ∃ o, Connection.handshake state.connection info = .ok o := by
    unfold Connection.handshake
    simp [hcond, hauth, hcred]
    exact ⟨_, rfl⟩
  refine ⟨absorb state handshakeOutcome none, ?_⟩
  unfold connect
  simp only [hcond, Bool.false_eq_true, ite_false, hauth, Bool.false_and]
  rw [hok]
  rfl

/-- A request failure settles only the instance it names. -/
theorem request_failure_is_local (state : State) (handle : Nat)
    (pending : Request.Pending) (hopen : state.phase = .open)
    (hfind : state.requests.findByHandle handle = some pending) :
    let outcome := onTimeout state handle
    outcome.state.phase = state.phase ∧
    (settlementsOf outcome.effects).map Request.Settlement.handle = [pending.handle] ∧
    (∀ settlement ∈ settlementsOf outcome.effects,
      settlement.result = .error .timeout) ∧
    outcome.state.requests.pending =
      state.requests.pending.filter (fun other => other.handle != pending.handle) := by
  simp only [onTimeout, hopen]
  have hdrain : (Phase.open == Phase.draining) = false := by decide
  cases hconn : state.connection.phase <;>
    simp [hconn, finishDrain, hdrain, Request.timeout, hfind, translateRequestEffects,
      settlementsOf, Request.Settlement.handle]

/-- A drain accepts no new interest and promotes nothing. -/
theorem drain_rejects_new_interest (state : State) (outcome : Outcome)
    (hdrain : drain state = .ok outcome) :
    outcome.state.phase = .draining ∧
    outcome.state.interests = state.interests ∧
    (∀ subject queueGroup options,
      ∃ error, subscribe outcome.state subject queueGroup options = .error error) ∧
    (∀ inboxId subject payload,
      ∃ error, request outcome.state inboxId subject payload = .error error) := by
  cases hphase : state.phase with
  | closed cause =>
    simp [drain, hphase] at hdrain
    cases hdrain
  | draining =>
    simp [drain, hphase] at hdrain
    cases hdrain
  | «open» =>
    cases hflush : Connection.flush state.connection with
    | error reason => simp [drain, hphase, hflush] at hdrain
    | ok flushed =>
      simp [drain, hphase, hflush] at hdrain
      cases hdrain
      have hconn : state.connection.phase = .connected :=
        Connection.Invariants.Machine.flush_ok_phase state.connection flushed hflush
      have hsends : flushed.effects =
          [Connection.Effect.send (encode .ping)] := by
        rw [Connection.Invariants.Machine.flush_ok state.connection hconn] at hflush
        exact (Except.ok.inj hflush).symm ▸ rfl
      have hinterest : (absorb state flushed none).state.interests = state.interests := by
        simp [absorb, absorbEffects, hsends, hphase]
      refine ⟨rfl, ?_, ?_, ?_⟩
      · simp [hinterest]
      · intro subject queueGroup options
        exact subscribe_refused_draining
          { (absorb state flushed none).state with phase := .draining }
          subject queueGroup options rfl
      · intro inboxId subject payload
        exact request_refused_draining
          { (absorb state flushed none).state with phase := .draining }
          inboxId subject payload rfl

/-- A closed session neither sends nor delivers. -/
theorem terminal_no_delivery_or_send_after_close (state : State) (cause : Option String)
    (hclosed : state.phase = .closed cause) :
    (∀ bytes, feed state bytes = .ok { state, effects := [] }) ∧
    (∀ frame, stepFrame state frame = .ok { state, effects := [] }) ∧
    (∀ subject reply payload, ∃ error, publish state subject reply payload = .error error) ∧
    (∀ subject queueGroup options,
      ∃ error, subscribe state subject queueGroup options = .error error) ∧
    (∀ sid, ∃ error, unsubscribe state sid = .error error) ∧
    (∀ inboxId subject payload, ∃ error, request state inboxId subject payload = .error error) ∧
    (∃ error, drain state = .error error) ∧
    (∃ error, close state = .error error) ∧
    (∀ handle, onTimeout state handle = { state, effects := [] }) ∧
    onDrainDeadline state = { state, effects := [] } := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro bytes
    simp [feed, hclosed]
  · intro frame
    simp [stepFrame, hclosed]
  · intro subject reply payload
    cases hsubject : isPublishSubject subject with
    | false => exact publish_refused_subject state subject reply payload hsubject
    | true =>
      cases reply with
      | none => exact ⟨_, by simp only [publish, hsubject, hclosed]; rfl⟩
      | some target =>
        cases htarget : isPublishSubject target with
        | false => exact ⟨_, by simp only [publish, hsubject, htarget]; rfl⟩
        | true => exact ⟨_, by simp only [publish, hsubject, htarget, hclosed]; rfl⟩
  · intro subject queueGroup options
    cases hsubject : isSubscribeSubject subject with
    | false => exact subscribe_refused_subject state subject queueGroup options hsubject
    | true =>
      cases queueGroup with
      | none =>
        cases hoptions : options.valid with
        | false => exact subscribe_refused_options state subject none options hoptions
        | true => exact ⟨_, by simp only [subscribe, hsubject, hoptions, hclosed]; rfl⟩
      | some queue =>
        cases hqueue : isQueueGroup queue with
        | false => exact subscribe_refused_queue state subject queue options hqueue
        | true =>
          cases hoptions : options.valid with
          | false => exact subscribe_refused_options state subject (some queue) options hoptions
          | true => exact ⟨_, by simp only [subscribe, hsubject, hqueue, hoptions, hclosed]; rfl⟩
  · intro sid
    cases hfind : state.findInterest sid with
    | none => exact unsubscribe_refused_missing state sid hfind
    | some interest => exact ⟨_, by simp only [unsubscribe, hfind, hclosed]; rfl⟩
  · intro inboxId subject payload
    cases hsubject : isPublishSubject subject with
    | false => exact request_refused_subject state inboxId subject payload hsubject
    | true =>
      cases hinbox : isToken inboxId with
      | false => exact request_refused_inbox state inboxId subject payload hinbox
      | true => exact ⟨_, by simp only [request, hsubject, hinbox, hclosed]; rfl⟩
  · exact ⟨_, by simp only [drain, hclosed]; rfl⟩
  · exact ⟨_, by simp only [close, hclosed]; rfl⟩
  · intro handle
    simp [onTimeout, hclosed]
  · simp [onDrainDeadline, hclosed]

/-! ## Remaining statements -/

/-- One failing input takes one failure channel.

For a single frame, a close is the last effect and there is at most one; a fatal
close delivers nothing and reports nothing; a clean close reports nothing; and a
recoverable report never travels with a close.  A refused command or a refused
handshake has no outcome at all, so it cannot carry an effect:
`invalid_command_has_no_effect` and `connect_refusal_is_typed` state those two
channels. -/
theorem failure_channel_exclusive (state : State) (frame : ServerMessage)
    (outcome : Outcome) (h : stepFrame state frame = .ok outcome) :
    (closesOf outcome.effects).length ≤ 1 ∧
    (∀ cause, Effect.closed cause ∈ outcome.effects →
      ∃ pre, outcome.effects = pre ++ [Effect.closed cause]) ∧
    (∀ cause, Effect.closed (some cause) ∈ outcome.effects →
      deliveriesOf outcome.effects = [] ∧ eventsOf outcome.effects = []) ∧
    (Effect.closed (none : Option String) ∈ outcome.effects →
      eventsOf outcome.effects = []) ∧
    (∀ text, Effect.event (.report text) ∈ outcome.effects →
      closesOf outcome.effects = []) := by
  exact stepFrame_exclusive state frame outcome h

/-! ## Completing a terminal path

A close effect names the phase the session ends in and what it leaves behind:
queues empty, no request pending, and every subscription's received count
balanced against its delivered and dropped counts.  These facts hold once the
close is absorbed, and every later input carries out nothing, so they hold at
the end of any trace that emitted a close. -/

/-- What a session that closed with this cause leaves behind. -/
private def Terminated (state : State) (cause : Option String) : Prop :=
  state.phase = .closed cause ∧
  (∀ c, cause = some c →
    QueuesEmpty state ∧ state.requests.pending = [] ∧
      (∀ interest ∈ state.interests,
        interest.subscription.received =
          interest.subscription.delivered + interest.subscription.dropped)) ∧
  (cause = none → QueuesEmpty state)

/-- A reconciled close leaves the terminal session the close describes. -/
private theorem closeReconcile_terminated (state : State) (cause : Option String)
    (hacc : Accounted state) : Terminated (closeReconcile state cause).state cause := by
  refine ⟨closeReconcile_phase state cause, ?_, ?_⟩
  · intro c hcause
    subst hcause
    exact ⟨closeReconcile_empty state (some c), closeReconcile_pending state (some c),
      closeReconcile_fatal_balanced state c hacc⟩
  · intro hcause
    rw [hcause]
    exact closeReconcile_empty state none

/-- A close the session starts leaves the terminal session that close describes,
when the session is not already terminal. -/
private theorem closeWith_terminated (state : State) (message : String)
    (hacc : Accounted state) (hlive : ∀ c, state.phase ≠ .closed c) :
    Terminated (closeWith state message).state (some message) := by
  cases hphase : state.phase with
  | closed c => exact absurd hphase (hlive c)
  | «open» =>
    simp only [closeWith, hphase]
    exact closeReconcile_terminated state (some message) hacc
  | draining =>
    simp only [closeWith, hphase]
    exact closeReconcile_terminated state (some message) hacc

/-- An absorption of an effect list that closes nowhere closes nowhere. -/
private theorem absorbEffects_closes_none (state : State) (headers : Option Headers.HeaderBlock)
    (effects : List Connection.Effect)
    (hno : ∀ cause, Connection.Effect.closed cause ∉ effects)
    (hnoAuth : ∀ text, Connection.Effect.authFailure text ∉ effects) :
    closesOf (absorbEffects state headers effects).2 = [] := by
  induction effects generalizing state with
  | nil => rfl
  | cons effect rest ih =>
    have hhead : ∀ c, effect ≠ Connection.Effect.closed c := by
      intro c heq
      subst heq
      exact hno c (List.mem_cons_self ..)
    have htail : ∀ c, Connection.Effect.closed c ∉ rest :=
      fun c hc => hno c (List.mem_cons_of_mem effect hc)
    have hheadAuth : ∀ t, effect ≠ Connection.Effect.authFailure t := by
      intro t heq
      subst heq
      exact hnoAuth t (List.mem_cons_self ..)
    have htailAuth : ∀ t, Connection.Effect.authFailure t ∉ rest :=
      fun t ht => hnoAuth t (List.mem_cons_of_mem effect ht)
    cases hphase : state.phase with
    | closed c => simp [absorbEffects, hphase, closesOf]
    | «open» =>
      cases effect with
      | closed c => exact absurd rfl (hhead c)
      | send bytes =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | deliver message =>
        simp only [absorbEffects, hphase]
        rw [closesOf_append, deliverTo_closes]
        exact ih (deliverTo state headers message).1 htail htailAuth
      | flushAcked id =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | flushClosed id =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | stale =>
        simp only [absorbEffects, hphase]
        rw [closesOf_append]
        have hrec : closesOf [Effect.reconnect Connection.staleCause] = [] := by simp [closesOf]
        rw [hrec, List.append_nil]
        exact ih state htail htailAuth
      | authFailure text => exact absurd rfl (hheadAuth text)
      | report message =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
    | draining =>
      cases effect with
      | closed c => exact absurd rfl (hhead c)
      | send bytes =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | deliver message =>
        simp only [absorbEffects, hphase]
        rw [closesOf_append, deliverTo_closes]
        exact ih (deliverTo state headers message).1 htail htailAuth
      | flushAcked id =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | flushClosed id =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth
      | stale =>
        simp only [absorbEffects, hphase]
        rw [closesOf_append]
        have hrec : closesOf [Effect.reconnect Connection.staleCause] = [] := by simp [closesOf]
        rw [hrec, List.append_nil]
        exact ih state htail htailAuth
      | authFailure text => exact absurd rfl (hheadAuth text)
      | report message =>
        simp only [absorbEffects, hphase]
        exact ih state htail htailAuth

/-- A connection outcome that closes nowhere and carries no authorization
failure absorbs as an effect list that closes nowhere. -/
private theorem absorb_closes_none (state : State) (outcome : Connection.Outcome)
    (headers : Option Headers.HeaderBlock)
    (hno : (∀ cause, Connection.Effect.closed cause ∉ outcome.effects) ∧
      (∀ text, Connection.Effect.authFailure text ∉ outcome.effects)) :
    closesOf (absorb state outcome headers).effects = [] :=
  absorbEffects_closes_none { state with connection := outcome.state } headers
    outcome.effects hno.1 hno.2

/-- A close at the head of a connection effect list absorbs as exactly that
close's reconciliation, state and effects together. -/
private theorem absorbEffects_close_head (state : State) (headers : Option Headers.HeaderBlock)
    (cause : Option String) (rest : List Connection.Effect)
    (hlive : ∀ c, state.phase ≠ .closed c) :
    absorbEffects state headers (Connection.Effect.closed cause :: rest)
      = ((closeReconcile state cause).state, (closeReconcile state cause).effects) := by
  dsimp only [absorbEffects]
  split
  · rename_i hclosed
    exact absurd hclosed (hlive _)
  · rw [absorbEffects_closed_state (closeReconcile_phase state cause)]
    simp

/-- A skipped flush acknowledgement before a close absorbs as exactly that
close's reconciliation. -/
private theorem absorbEffects_flush_close_head (state : State)
    (headers : Option Headers.HeaderBlock) (id : Nat)
    (rest : List Connection.Effect) (hlive : ∀ c, state.phase ≠ .closed c) :
    absorbEffects state headers
        (Connection.Effect.flushAcked id :: Connection.Effect.closed none :: rest)
      = ((closeReconcile state none).state, (closeReconcile state none).effects) := by
  dsimp only [absorbEffects]
  split
  · rename_i hclosed
    exact absurd hclosed (hlive _)
  · exact absorbEffects_close_head state headers none rest hlive

/-- Absorbing one frame that closes leaves the terminal session the close
describes, while the session is not terminal. -/
private theorem absorb_step_terminated_live (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock) (hacc : Accounted state)
    (hlive : ∀ c, state.phase ≠ .closed c) (cause : Option String)
    (hmem : Effect.closed cause ∈
      (absorb state (Inbound.step state.connection frame) headers).effects) :
    Terminated (absorb state (Inbound.step state.connection frame) headers).state cause := by
  have hlive' : ∀ c,
      ({ state with connection := (Inbound.step state.connection frame).state } : State).phase
        ≠ .closed c := fun c hc => hlive c hc
  rcases inbound_step_shape state.connection frame with
    h | ⟨bytes, h⟩ | ⟨delivery, h⟩ | ⟨text, h⟩ | ⟨authText, h⟩ | ⟨closeCause, h⟩ | ⟨id, h⟩
    | ⟨id, h⟩ | hclean
  · have hnil : (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
      dsimp only [absorb]
      rw [h]
      rfl
    rw [hnil] at hmem
    simp at hmem
  · rw [absorb_single_send state (Inbound.step state.connection frame) headers bytes hlive h]
      at hmem
    simp at hmem
  · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
        = (deliverTo { state with connection := (Inbound.step state.connection frame).state }
            headers delivery).2 := by
      dsimp only [absorb]
      rw [h]
      dsimp only [absorbEffects]
      split
      · rename_i hclosed
        exact absurd hclosed (hlive _)
      · simp only [List.append_nil]
    rw [heffects] at hmem
    have hcl := mem_closesOf hmem
    rw [deliverTo_closes] at hcl
    simp at hcl
  · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
        = [Effect.event (.report text)] := by
      dsimp only [absorb]
      rw [h]
      dsimp only [absorbEffects]
      split
      · rename_i hclosed
        exact absurd hclosed (hlive _)
      · rfl
    rw [heffects] at hmem
    simp at hmem
  · by_cases hlast : state.authRetried = true
    · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
          = (closeReconcile
              { state with connection := (Inbound.step state.connection frame).state }
              (some authText)).effects := by
        dsimp only [absorb]
        rw [h]
        cases hphase : state.phase with
        | closed c => exact absurd hphase (hlive c)
        | «open» => simp [absorbEffects, hlast]
        | draining => simp [absorbEffects, hlast]
      have hstate : (absorb state (Inbound.step state.connection frame) headers).state
          = (closeReconcile
              { state with connection := (Inbound.step state.connection frame).state }
              (some authText)).state := by
        dsimp only [absorb]
        rw [h]
        cases hphase : state.phase with
        | closed c => exact absurd hphase (hlive c)
        | «open» => simp [absorbEffects, hlast]
        | draining => simp [absorbEffects, hlast]
      have hcause : cause = some authText := by
        have hc := mem_closesOf hmem
        rw [heffects, closeReconcile_closes] at hc
        simpa using hc
      rw [hstate, hcause]
      exact closeReconcile_terminated _ (some authText) hacc
    · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
          = [Effect.reconnect authText] := by
        dsimp only [absorb]
        rw [h]
        cases hphase : state.phase with
        | closed c => exact absurd hphase (hlive c)
        | «open» => simp [absorbEffects, hlast]
        | draining => simp [absorbEffects, hlast]
      rw [heffects] at hmem
      simp at hmem
  · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            (some closeCause)).effects := by
      dsimp only [absorb]
      rw [h, absorbEffects_close_head _ headers (some closeCause) [] hlive']
    have hstate : (absorb state (Inbound.step state.connection frame) headers).state
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            (some closeCause)).state := by
      dsimp only [absorb]
      rw [h, absorbEffects_close_head _ headers (some closeCause) [] hlive']
    have hcause : cause = some closeCause := by
      have hc := mem_closesOf hmem
      rw [heffects, closeReconcile_closes] at hc
      simpa using hc
    rw [hstate, hcause]
    exact closeReconcile_terminated _ (some closeCause) hacc
  · have hnil : (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
      dsimp only [absorb]
      rw [h]
      dsimp only [absorbEffects]
      split
      · rename_i hclosed
        exact absurd hclosed (hlive _)
      · rfl
    rw [hnil] at hmem
    simp at hmem
  · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            none).effects := by
      dsimp only [absorb]
      rw [h, absorbEffects_flush_close_head _ headers id [] hlive']
    have hstate : (absorb state (Inbound.step state.connection frame) headers).state
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            none).state := by
      dsimp only [absorb]
      rw [h, absorbEffects_flush_close_head _ headers id [] hlive']
    have hcause : cause = none := by
      have hc := mem_closesOf hmem
      rw [heffects, closeReconcile_closes] at hc
      simpa using hc
    rw [hstate, hcause]
    exact closeReconcile_terminated _ none hacc
  · have heffects : (absorb state (Inbound.step state.connection frame) headers).effects
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            none).effects := by
      dsimp only [absorb]
      rw [hclean, absorbEffects_close_head _ headers none [] hlive']
    have hstate : (absorb state (Inbound.step state.connection frame) headers).state
        = (closeReconcile
            { state with connection := (Inbound.step state.connection frame).state }
            none).state := by
      dsimp only [absorb]
      rw [hclean, absorbEffects_close_head _ headers none [] hlive']
    have hcause : cause = none := by
      have hc := mem_closesOf hmem
      rw [heffects, closeReconcile_closes] at hc
      simpa using hc
    rw [hstate, hcause]
    exact closeReconcile_terminated _ none hacc

/-- Absorbing one frame that closes leaves the terminal session the close
describes. -/
private theorem absorb_step_terminated (state : State) (frame : ServerMessage)
    (headers : Option Headers.HeaderBlock) (hacc : Accounted state) (cause : Option String)
    (hmem : Effect.closed cause ∈
      (absorb state (Inbound.step state.connection frame) headers).effects) :
    Terminated (absorb state (Inbound.step state.connection frame) headers).state cause := by
  cases hphase : state.phase with
  | closed c =>
    exfalso
    have hclosed' : ({ state with connection := (Inbound.step state.connection frame).state }
        : State).phase = .closed c := hphase
    have hnil : (absorb state (Inbound.step state.connection frame) headers).effects = [] := by
      dsimp only [absorb]
      rw [absorbEffects_closed_state hclosed']
    rw [hnil] at hmem
    simp at hmem
  | «open» =>
    exact absorb_step_terminated_live state frame headers hacc
      (fun c hc => by rw [hphase] at hc; cases hc) cause hmem
  | draining =>
    exact absorb_step_terminated_live state frame headers hacc
      (fun c hc => by rw [hphase] at hc; cases hc) cause hmem

/-- One server frame that closes leaves the terminal session the close
describes. -/
private theorem stepFrame_terminated (state : State) (frame : ServerMessage)
    (outcome : Outcome) (hacc : Accounted state)
    (hstep : stepFrame state frame = .ok outcome) (cause : Option String)
    (hmem : Effect.closed cause ∈ outcome.effects) :
    Terminated outcome.state cause := by
  unfold stepFrame at hstep
  split at hstep
  · rename_i hclosed
    have hout : outcome = { state := state, effects := [] } := by
      injection hstep with h
      exact h.symm
    rw [hout] at hmem
    simp at hmem
  · rename_i hlive
    cases frame with
    | info json =>
      cases hconn : state.connection.phase with
      | awaitingInfo =>
        rw [hconn] at hstep
        try dsimp only at hstep
        cases hparse : Info.parse json.toUTF8 with
        | error message =>
          rw [hparse] at hstep
          try dsimp only at hstep
          obtain ⟨text, hout⟩ : ∃ text, outcome = closeWith state text :=
            ⟨_, by injection hstep with h; exact h.symm⟩
          rw [hout] at hmem ⊢
          have hcause : cause = some text := by
            have hc := mem_closesOf hmem
            rw [(closeWith_closed_shape state text hlive).1] at hc
            simpa using hc
          rw [hcause]
          exact closeWith_terminated state text hacc hlive
        | ok info =>
          rw [hparse] at hstep
          try dsimp only at hstep
          cases hconnect : connect state info with
          | error error =>
            rw [hconnect] at hstep
            try dsimp only at hstep
            cases hstep
          | ok connected =>
            rw [hconnect] at hstep
            try dsimp only at hstep
            obtain ⟨handshakeOutcome, bytes, _hhandshake, heffects, houtc⟩ :=
              connect_ok_send state info connected hconnect
            have hout : outcome = absorb state handshakeOutcome none := by
              injection hstep with h
              exact h.symm.trans houtc
            exfalso
            rw [hout, absorb_single_send state handshakeOutcome none bytes hlive heffects]
              at hmem
            simp at hmem
      | connected =>
        rw [hconn] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.info json)) none).state,
              effects := (absorb state (Inbound.step state.connection (.info json)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout] at hmem ⊢
        exact absorb_step_terminated state (.info json) none hacc cause hmem
      | draining =>
        rw [hconn] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.info json)) none).state,
              effects := (absorb state (Inbound.step state.connection (.info json)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout] at hmem ⊢
        exact absorb_step_terminated state (.info json) none hacc cause hmem
      | closed =>
        rw [hconn] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.info json)) none).state,
              effects := (absorb state (Inbound.step state.connection (.info json)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout] at hmem ⊢
        exact absorb_step_terminated state (.info json) none hacc cause hmem
      | failed reason =>
        rw [hconn] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.info json)) none).state,
              effects := (absorb state (Inbound.step state.connection (.info json)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout] at hmem ⊢
        exact absorb_step_terminated state (.info json) none hacc cause hmem
    | hmsg m =>
      try dsimp only at hstep
      cases hwithin : withinLimit state m.payload with
      | true =>
        cases hparse : Headers.parseHeaders m.header with
        | error error =>
          rw [hwithin, hparse] at hstep
          try dsimp only at hstep
          obtain ⟨text, hout⟩ : ∃ text, outcome = closeWith state text :=
            ⟨_, by injection hstep with h; exact h.symm⟩
          rw [hout] at hmem ⊢
          have hcause : cause = some text := by
            have hc := mem_closesOf hmem
            rw [(closeWith_closed_shape state text hlive).1] at hc
            simpa using hc
          rw [hcause]
          exact closeWith_terminated state text hacc hlive
        | ok block =>
          rw [hwithin, hparse] at hstep
          dsimp only at hstep
          have hout : outcome =
              { state := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).state,
                effects := (absorb state (Inbound.step state.connection (.hmsg m)) (some block)).effects } := by
            injection hstep with h
            exact h.symm
          rw [hout] at hmem ⊢
          exact absorb_step_terminated state (.hmsg m) (some block) hacc cause hmem
      | false =>
        rw [hwithin] at hstep
        try dsimp only at hstep
        have hout : outcome =
            { state := (absorb state (Inbound.step state.connection (.hmsg m)) none).state,
              effects := (absorb state (Inbound.step state.connection (.hmsg m)) none).effects } := by
          injection hstep with h
          exact h.symm
        rw [hout] at hmem ⊢
        exact absorb_step_terminated state (.hmsg m) none hacc cause hmem
    | msg m =>
      try dsimp only at hstep
      cases hstep
      exact absorb_step_terminated state (.msg m) none hacc cause hmem
    | ok =>
      try dsimp only at hstep
      cases hstep
      exact absorb_step_terminated state .ok none hacc cause hmem
    | err message =>
      try dsimp only at hstep
      cases hstep
      exact absorb_step_terminated state (.err message) none hacc cause hmem
    | ping =>
      try dsimp only at hstep
      cases hstep
      exact absorb_step_terminated state .ping none hacc cause hmem
    | pong =>
      try dsimp only at hstep
      cases hstep
      exact absorb_step_terminated state .pong none hacc cause hmem

/-- A drain completion that closes leaves the terminal session the close
describes. -/
private theorem finishDrain_terminated (outcome : Outcome) (hacc : Accounted outcome.state)
    (hpre : ∀ cause, Effect.closed cause ∈ outcome.effects → Terminated outcome.state cause)
    (cause : Option String) (hmem : Effect.closed cause ∈ (finishDrain outcome).effects) :
    Terminated (finishDrain outcome).state cause := by
  unfold finishDrain at hmem ⊢
  by_cases hcond : (outcome.state.phase == .draining
      && outcome.state.connection.pendingFlushes.isEmpty
      && outcome.state.requests.pending.isEmpty) = true
  · rw [ite_eq_left hcond] at hmem ⊢
    rcases List.mem_append.mp hmem with hmem | hmem
    · exfalso
      have ht := hpre cause hmem
      have hdrain : (outcome.state.phase == Phase.draining) = true := by
        have h := hcond
        simp only [Bool.and_eq_true] at h
        exact h.1.1
      rw [ht.1] at hdrain
      exact absurd hdrain (by intro hbeq; cases hbeq)
    · have hcause : cause = none := by
        have hc := mem_closesOf hmem
        rw [closeReconcile_closes] at hc
        simpa using hc
      rw [hcause]
      exact closeReconcile_terminated outcome.state none hacc
  · rw [ite_eq_right hcond] at hmem ⊢
    exact hpre cause hmem

/-- Dropping recovery requests keeps every other effect, so a close an earlier
frame of the read carried is still in the read's effect list. -/
private theorem mem_dropReconnects {effect : Effect} {effects : List Effect}
    (h : effect ∈ dropReconnects effects) : effect ∈ effects := by
  induction effects with
  | nil => simp [dropReconnects] at h
  | cons head rest ih =>
    cases head with
    | reconnect cause =>
      simp only [dropReconnects] at h
      exact List.mem_cons_of_mem _ (ih h)
    | send bytes =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | buffer bytes =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | deliver sid msg =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | event event =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | settle settlement =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | flushClosed id =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)
    | closed closedCause =>
      simp only [dropReconnects] at h
      rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem _ (ih h)

/-- A terminal session's frame walk carries out nothing. -/
private theorem feedFrames_closed (state : State) (cause : Option String) :
    ∀ (frames : List ServerMessage), state.phase = .closed cause →
      feedFrames state frames = .ok { state := state, effects := [] }
  | [], _ => rfl
  | frame :: rest, hclosed => by
    have hstep := (terminal_no_delivery_or_send_after_close state cause hclosed).2.1 frame
    have hnot : ¬ (((state.phase == Phase.draining)
        && state.connection.pendingFlushes.isEmpty
        && state.requests.pending.isEmpty) = true) := by
      intro hcond
      have h1 := hcond
      simp only [Bool.and_eq_true] at h1
      have hp : (state.phase == Phase.draining) = true := h1.1.1
      rw [hclosed] at hp
      exact absurd hp (by intro hbeq; cases hbeq)
    have hfin : finishDrain { state := state, effects := [] }
        = { state := state, effects := [] } := by
      unfold finishDrain
      rw [ite_eq_right hnot]
    simp only [feedFrames, hstep, hfin]
    rw [feedFrames_closed state cause rest hclosed]
    dsimp only
    rw [hclosed]
    rfl

/-- A frame walk that emits a close leaves the terminal session the close
describes. -/
private theorem feedFrames_terminated (state : State) :
    ∀ (frames : List ServerMessage), Accounted state →
      ∀ (outcome : Outcome),
        feedFrames state frames = .ok outcome →
          (∀ cause, Effect.closed cause ∈ outcome.effects → Terminated outcome.state cause)
  | [], _, outcome, heq => by
    simp only [feedFrames] at heq
    cases heq
    intro cause hmem
    simp at hmem
  | frame :: rest, hacc, outcome, heq => by
    simp only [feedFrames] at heq
    cases hstep : stepFrame state frame with
    | error error => rw [hstep] at heq; dsimp only at heq; cases heq
    | ok first =>
      rw [hstep] at heq
      try dsimp only at heq
      cases hrec : feedFrames (finishDrain first).state rest with
      | error error => rw [hrec] at heq; dsimp only at heq; cases heq
      | ok later =>
        rw [hrec] at heq
        try dsimp only at heq
        injection heq with hout
        have hfirst : ∀ {c : Option String},
            Effect.closed c ∈ (finishDrain first).effects →
              Terminated later.state c := by
          intro c hmem
          have ht := finishDrain_terminated first
            (stepFrame_accounted state frame first hacc hstep)
            (stepFrame_terminated state frame first hacc hstep) c hmem
          have hclosedFF := feedFrames_closed (finishDrain first).state c rest ht.1
          have hrecClosed := hrec
          rw [hclosedFF] at hrecClosed
          injection hrecClosed with hlater
          rw [← hlater]
          exact ht
        have hrest : ∀ {c : Option String}, Effect.closed c ∈ later.effects →
            Terminated later.state c := by
          intro c hmem
          exact feedFrames_terminated (finishDrain first).state rest
            (finishDrain_accounted first (stepFrame_accounted state frame first hacc hstep))
            later hrec c hmem
        intro cause hmem
        rw [← hout] at hmem ⊢
        cases hph : later.state.phase with
        | closed c =>
          simp only [hph] at hmem
          rcases List.mem_append.mp (mem_dropReconnects hmem) with hmem | hmem
          · exact hfirst hmem
          · exact hrest hmem
        | «open» =>
          simp only [hph] at hmem
          rcases List.mem_append.mp hmem with hmem | hmem
          · exact hfirst hmem
          · exact hrest hmem
        | draining =>
          simp only [hph] at hmem
          rcases List.mem_append.mp hmem with hmem | hmem
          · exact hfirst hmem
          · exact hrest hmem

/-- A nonterminal session's loss effects contain no close. -/
private theorem onLoss_closes (state : State) (cause : String)
    (hlive : ∀ c, state.phase ≠ .closed c) :
    closesOf (onLoss state cause).effects = [] := by
  unfold onLoss
  cases hphase : state.phase with
  | closed c => exact absurd hphase (hlive c)
  | «open» =>
    simp only [onLoss, hphase]
    have hno : ∀ c, Connection.Effect.closed c ∉ (Connection.disconnect state.connection).effects := by
      intro c hc
      unfold Connection.disconnect at hc
      cases hconn : state.connection.phase <;> simp [hconn] at hc
    have hnoAuth : ∀ t,
        Connection.Effect.authFailure t ∉ (Connection.disconnect state.connection).effects := by
      intro t ht
      unfold Connection.disconnect at ht
      cases hconn : state.connection.phase <;> simp [hconn] at ht
    have hrec : closesOf [Effect.reconnect cause] = [] := by simp [closesOf]
    rw [closesOf_append, hrec, List.append_nil]
    dsimp only [absorb]
    exact absorbEffects_closes_none
      { state with connection := (Connection.disconnect state.connection).state }
      none (Connection.disconnect state.connection).effects hno hnoAuth
  | draining =>
    simp only [onLoss, hphase]
    have hno : ∀ c, Connection.Effect.closed c ∉ (Connection.disconnect state.connection).effects := by
      intro c hc
      unfold Connection.disconnect at hc
      cases hconn : state.connection.phase <;> simp [hconn] at hc
    have hnoAuth : ∀ t,
        Connection.Effect.authFailure t ∉ (Connection.disconnect state.connection).effects := by
      intro t ht
      unfold Connection.disconnect at ht
      cases hconn : state.connection.phase <;> simp [hconn] at ht
    have hrec : closesOf [Effect.reconnect cause] = [] := by simp [closesOf]
    rw [closesOf_append, hrec, List.append_nil]
    dsimp only [absorb]
    exact absorbEffects_closes_none
      { state with connection := (Connection.disconnect state.connection).state }
      none (Connection.disconnect state.connection).effects hno hnoAuth

/-- A read that emits a close leaves the terminal session the close describes. -/
private theorem feed_terminated (state : State) (bytes : Bytes) (outcome : Outcome)
    (hacc : Accounted state) (hfeed : feed state bytes = .ok outcome)
    (cause : Option String) (hmem : Effect.closed cause ∈ outcome.effects) :
    Terminated outcome.state cause := by
  unfold feed at hfeed
  split at hfeed
  · rename_i hclosed
    have hout : outcome = { state := state, effects := [] } := by
      injection hfeed with h
      exact h.symm
    rw [hout] at hmem
    simp at hmem
  · unfold feedLive at hfeed
    cases htake : Inbound.takeFrames (state.connection.buffer.append bytes).view [] with
    | mk frames rest =>
      rw [htake] at hfeed
      try dsimp only at hfeed
      cases hff : feedFrames
          { state with connection := { state.connection with buffer := Buffer.empty } }
          frames with
      | error e =>
        rw [hff] at hfeed
        try dsimp only at hfeed
        cases hfeed
      | ok fo =>
        rw [hff] at hfeed
        try dsimp only at hfeed
        have haccFo : Accounted fo.state :=
          feedFrames_accounted
            { state with connection := { state.connection with buffer := Buffer.empty } }
            frames hacc fo.1 fo.2 hff
        have hFo : ∀ cause, Effect.closed cause ∈ fo.effects →
            Terminated fo.state cause :=
          feedFrames_terminated
            { state with connection := { state.connection with buffer := Buffer.empty } }
            frames hacc fo hff
        cases rest with
        | error message =>
          cases hfophase : fo.state.phase with
          | closed closedCause =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout] at hmem ⊢
            exact hFo cause hmem
          | «open» =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout] at hmem ⊢
            rcases List.mem_append.mp hmem with hmem | hmem
            · have ht := hFo cause hmem
              unfold Terminated at ht
              have hph := ht.1
              rw [hfophase] at hph
              exact absurd hph (by simp)
            · exfalso
              have hno := onLoss_closes fo.state (s!"malformed server frame: {message}")
                (by intro c hc; rw [hfophase] at hc; simp at hc)
              have hc := mem_closesOf hmem
              rw [hno] at hc
              simp at hc
          | draining =>
            rw [hfophase] at hfeed
            injection hfeed with hout
            rw [← hout] at hmem ⊢
            rcases List.mem_append.mp hmem with hmem | hmem
            · have ht := hFo cause hmem
              unfold Terminated at ht
              have hph := ht.1
              rw [hfophase] at hph
              exact absurd hph (by simp)
            · exfalso
              have hno := onLoss_closes fo.state (s!"malformed server frame: {message}")
                (by intro c hc; rw [hfophase] at hc; simp at hc)
              have hc := mem_closesOf hmem
              rw [hno] at hc
              simp at hc
        | ok leftover =>
          injection hfeed with hout
          rw [← hout] at hmem ⊢
          exact hFo cause hmem

/-- A successful connection publish emits no close, whether it is a `PUB` or
an `HPUB`. -/
private theorem connection_publish_sends (s : Connection.State) (subject : String)
    (replyTo : Option String) (payload : Bytes) (headers : Option Headers.HeaderBlock)
    (out : Connection.Outcome)
    (h : Connection.publish s subject replyTo payload headers = .ok out) :
    (∀ c, Connection.Effect.closed c ∉ out.effects) ∧
      (∀ text, Connection.Effect.authFailure text ∉ out.effects) := by
  cases headers with
  | none =>
    have hphase := Connection.Invariants.Machine.publish_ok_phase s subject replyTo payload
      out h
    cases hlimit : s.policy.maxPayload with
    | none =>
      rw [Connection.Invariants.Machine.publish_connected_unlimited s subject replyTo payload
        hphase hlimit] at h
      injection h with hout
      rw [← hout]
      simp
    | some limit =>
      have hfits := Connection.Invariants.Machine.publish_body_within_limit s subject replyTo
        payload limit out hlimit h
      rw [Connection.Invariants.Machine.publish_connected_within_limit s subject replyTo payload
        limit hphase hlimit hfits] at h
      injection h with hout
      rw [← hout]
      simp
  | some block =>
    have hphase := Connection.Invariants.Machine.publish_hpub_ok_phase s subject replyTo
      payload block out h
    cases hsupp : s.policy.headers with
    | false =>
      rw [Connection.Invariants.Machine.publish_hpub_unadvertised_headers s subject replyTo
        payload block hphase hsupp] at h
      cases h
    | true =>
      cases hmax : s.policy.maxPayload with
      | none =>
        cases henc : Headers.HeaderBlock.encode block with
        | ok headerBytes =>
          rw [Connection.Invariants.Machine.publish_hpub_connected_unlimited s subject replyTo
            payload block headerBytes hphase hsupp hmax henc] at h
          injection h with hout
          rw [← hout]
          simp
        | error error =>
          rw [Connection.Invariants.Machine.publish_hpub_invalid_header s subject replyTo
            payload block error hphase hsupp (Or.inl hmax) henc] at h
          cases h
      | some limit =>
        rcases Nat.lt_or_ge limit (block.encodedSize + payload.size) with hbig | hfit
        · rw [Connection.Invariants.Machine.publish_hpub_oversize s subject replyTo payload
            block limit hphase hsupp hmax hbig] at h
          cases h
        · cases henc : Headers.HeaderBlock.encode block with
          | ok headerBytes =>
            rw [Connection.Invariants.Machine.publish_hpub_connected_within_limit s subject
              replyTo payload block headerBytes limit hphase hsupp hmax hfit henc] at h
            injection h with hout
            rw [← hout]
            simp
          | error error =>
            rw [Connection.Invariants.Machine.publish_hpub_invalid_header s subject replyTo
              payload block error hphase hsupp (Or.inr ⟨limit, hmax, hfit⟩) henc] at h
            cases h

/-- A successful connection subscribe emits only its `SUB`. -/
private theorem connection_subscribe_sends (s : Connection.State) (subject : String)
    (queueGroup : Option String) (sid : String) (out : Connection.Outcome)
    (h : Connection.subscribe s subject queueGroup sid = .ok out) :
    (∀ c, Connection.Effect.closed c ∉ out.effects) ∧
      (∀ text, Connection.Effect.authFailure text ∉ out.effects) := by
  have hphase := Connection.Invariants.Machine.subscribe_ok_phase s subject queueGroup sid out h
  cases hsid : sid.isEmpty with
  | true =>
    rw [Connection.Invariants.Machine.subscribe_empty_sid s subject queueGroup sid hphase hsid]
      at h
    cases h
  | false =>
    cases hfind : Connection.findSub s.subscriptions sid with
    | some existing =>
      rw [Connection.Invariants.Machine.subscribe_duplicate s subject queueGroup sid existing
        hphase hsid hfind] at h
      cases h
    | none =>
      rw [Connection.Invariants.Machine.subscribe_ok s subject queueGroup sid hphase hsid
        hfind] at h
      injection h with hout
      rw [← hout]
      simp

/-- A successful connection unsubscribe emits only its `UNSUB`. -/
private theorem connection_unsubscribe_sends (s : Connection.State) (sid : String)
    (out : Connection.Outcome) (h : Connection.unsubscribe s sid none = .ok out) :
    (∀ c, Connection.Effect.closed c ∉ out.effects) ∧
      (∀ text, Connection.Effect.authFailure text ∉ out.effects) := by
  have hphase := Connection.Invariants.Machine.unsubscribe_ok_phase s sid none out h
  cases hfind : Connection.findSub s.subscriptions sid with
  | none =>
    rw [Connection.Invariants.Machine.unsubscribe_missing s sid none hphase hfind] at h
    cases h
  | some subscription =>
    rw [Connection.Invariants.Machine.unsubscribe_none_ok s sid subscription hphase hfind] at h
    injection h with hout
    rw [← hout]
    simp

/-- A successful flush emits only its `PING`. -/
private theorem connection_flush_sends (s : Connection.State) (out : Connection.Outcome)
    (h : Connection.flush s = .ok out) :
    (∀ c, Connection.Effect.closed c ∉ out.effects) ∧
      (∀ text, Connection.Effect.authFailure text ∉ out.effects) := by
  have hphase := Connection.Invariants.Machine.flush_ok_phase s out h
  rw [Connection.Invariants.Machine.flush_ok s hphase] at h
  injection h with hout
  rw [← hout]
  simp

/-- A publish that succeeds closes nowhere, with or without a header block. -/
private theorem publish_no_close (state : State) (subject : String) (reply : Option String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock) (outcome : Outcome)
    (h : publish state subject reply payload headers = .ok outcome) :
    closesOf outcome.effects = [] := by
  by_cases hsub : isPublishSubject subject = false
  · simp only [publish, hsub] at h
    cases h
  · have hsub' : isPublishSubject subject = true := by
      cases hval : isPublishSubject subject <;> simp_all
    cases hrep : reply with
    | none =>
      rw [hrep] at h
      simp only [publish, hsub'] at h
      cases hphase : state.phase with
      | closed c => rw [hphase] at h; dsimp only at h; cases h
      | draining => rw [hphase] at h; dsimp only at h; cases h
      | «open» =>
        rw [hphase] at h; simp at h
        cases hconn : Connection.publish state.connection subject none payload headers with
        | error reason => rw [hconn] at h; dsimp only at h; cases h
        | ok published =>
          rw [hconn] at h; simp at h
          injection h with hout
          rw [← hout]
          exact absorb_closes_none state published none
            (connection_publish_sends state.connection subject none payload headers
              published hconn)
    | some target =>
      rw [hrep] at h
      by_cases htarget : isPublishSubject target = false
      · simp only [publish, hsub', htarget] at h
        cases h
      · have htarget' : isPublishSubject target = true := by
          cases hval : isPublishSubject target <;> simp_all
        simp only [publish, hsub', htarget'] at h
        cases hphase : state.phase with
        | closed c => rw [hphase] at h; dsimp only at h; cases h
        | draining => rw [hphase] at h; dsimp only at h; cases h
        | «open» =>
          rw [hphase] at h; simp at h
          cases hconn : Connection.publish state.connection subject (some target) payload
              headers with
          | error reason => rw [hconn] at h; dsimp only at h; cases h
          | ok published =>
            rw [hconn] at h; simp at h
            injection h with hout
            rw [← hout]
            exact absorb_closes_none state published none
              (connection_publish_sends state.connection subject (some target) payload headers
                published hconn)

/-- A subscribe that succeeds closes nowhere. -/
private theorem subscribe_no_close (state : State) (subject : String)
    (queueGroup : Option String) (options : Options) (sid : String) (outcome : Outcome)
    (h : subscribe state subject queueGroup options = .ok (sid, outcome)) :
    closesOf outcome.effects = [] := by
  by_cases hsub : isSubscribeSubject subject = false
  · obtain ⟨error, hrefused⟩ := subscribe_refused_subject state subject queueGroup options hsub
    rw [hrefused] at h
    cases h
  · have hsub' : isSubscribeSubject subject = true := by
      cases hval : isSubscribeSubject subject <;> simp_all
    cases hq : queueGroup with
    | none =>
      rw [hq] at h
      by_cases hopt : options.valid = false
      · obtain ⟨error, hrefused⟩ := subscribe_refused_options state subject none options hopt
        rw [hrefused] at h
        cases h
      · have hopt' : options.valid = true := by
          cases hval : options.valid <;> simp_all
        simp only [subscribe, hsub', hopt'] at h
        cases hphase : state.phase with
        | closed c => rw [hphase] at h; dsimp only at h; cases h
        | draining => rw [hphase] at h; dsimp only at h; cases h
        | «open» =>
          rw [hphase] at h; simp at h
          cases hconn : Connection.subscribe state.connection subject none
              (toString "s" ++ state.nextSid.repr) with
          | error reason => rw [hconn] at h; dsimp only at h; cases h
          | ok subscribed =>
            rw [hconn] at h; simp at h
            injection h with hout
            injection hout with hsid hstate
            rw [← hstate]
            exact absorb_closes_none state subscribed none
              (connection_subscribe_sends state.connection subject none _ subscribed hconn)
    | some queue =>
      rw [hq] at h
      by_cases hqueue : isQueueGroup queue = false
      · obtain ⟨error, hrefused⟩ := subscribe_refused_queue state subject queue options hqueue
        rw [hrefused] at h
        cases h
      · have hqueue' : isQueueGroup queue = true := by
          cases hval : isQueueGroup queue <;> simp_all
        by_cases hopt : options.valid = false
        · obtain ⟨error, hrefused⟩ := subscribe_refused_options state subject (some queue)
            options hopt
          rw [hrefused] at h
          cases h
        · have hopt' : options.valid = true := by
            cases hval : options.valid <;> simp_all
          simp only [subscribe, hsub', hqueue', hopt'] at h
          cases hphase : state.phase with
          | closed c => rw [hphase] at h; dsimp only at h; cases h
          | draining => rw [hphase] at h; dsimp only at h; cases h
          | «open» =>
            rw [hphase] at h; simp at h
            cases hconn : Connection.subscribe state.connection subject (some queue)
                (toString "s" ++ state.nextSid.repr) with
            | error reason => rw [hconn] at h; dsimp only at h; cases h
            | ok subscribed =>
              rw [hconn] at h; simp at h
              injection h with hout
              injection hout with hsid hstate
              rw [← hstate]
              exact absorb_closes_none state subscribed none
                (connection_subscribe_sends state.connection subject (some queue) _
                  subscribed hconn)

/-- An unsubscribe that succeeds closes nowhere. -/
private theorem unsubscribe_no_close (state : State) (sid : String) (outcome : Outcome)
    (h : unsubscribe state sid = .ok outcome) :
    closesOf outcome.effects = [] := by
  by_cases hfind : state.findInterest sid = none
  · obtain ⟨error, hrefused⟩ := unsubscribe_refused_missing state sid hfind
    rw [hrefused] at h
    cases h
  · have hfind' : ∃ interest, state.findInterest sid = some interest := by
      cases hval : state.findInterest sid with
      | none => simp_all
      | some interest => exact ⟨interest, rfl⟩
    obtain ⟨interest, hfind'⟩ := hfind'
    simp only [unsubscribe, hfind'] at h
    cases hphase : state.phase with
    | closed cause => rw [hphase] at h; dsimp only at h; cases h
    | «open» =>
      rw [hphase] at h; simp at h
      cases hconn : Connection.unsubscribe state.connection sid none with
      | error reason => rw [hconn] at h; dsimp only at h; cases h
      | ok unsubscribed =>
        rw [hconn] at h; simp at h
        injection h with hout
        rw [← hout]
        exact absorb_closes_none state unsubscribed none
          (connection_unsubscribe_sends state.connection sid unsubscribed hconn)
    | draining =>
      rw [hphase] at h; simp at h
      cases hconn : Connection.unsubscribe state.connection sid none with
      | error reason => rw [hconn] at h; dsimp only at h; cases h
      | ok unsubscribed =>
        rw [hconn] at h; simp at h
        injection h with hout
        rw [← hout]
        exact absorb_closes_none state unsubscribed none
          (connection_unsubscribe_sends state.connection sid unsubscribed hconn)

/-- A request's opening commands close nowhere. -/
private theorem startEffects_no_close (state : State) :
    ∀ (effects : List Request.Effect), ∀ (final : State) (out : List Effect),
      startEffects state effects = .ok (final, out) → closesOf out = []
  | [], final, out, heq => by
    simp only [startEffects] at heq
    cases heq
    rfl
  | effect :: rest, final, out, heq => by
    cases effect with
    | subscribe subject sid =>
      simp only [startEffects] at heq
      cases hconn : Connection.subscribe state.connection subject none sid with
      | error reason => rw [hconn] at heq; cases heq
      | ok published =>
        rw [hconn] at heq
        try dsimp only at heq
        cases hrec : startEffects (absorb state published none).state rest with
        | error reason => rw [hrec] at heq; cases heq
        | ok pair =>
          rw [hrec] at heq
          try dsimp only at heq
          injection heq with hout
          injection hout with hfinal hout'
          rw [← hout']
          rw [closesOf_append, absorb_closes_none state published none
            (connection_subscribe_sends state.connection subject none sid published hconn)]
          exact startEffects_no_close (absorb state published none).state rest
            pair.1 pair.2 hrec
    | publish subject reply payload headers =>
      simp only [startEffects] at heq
      cases hconn : Connection.publish state.connection subject (some reply) payload headers with
      | error reason => rw [hconn] at heq; cases heq
      | ok published =>
        rw [hconn] at heq
        try dsimp only at heq
        cases hrec : startEffects (absorb state published none).state rest with
        | error reason => rw [hrec] at heq; cases heq
        | ok pair =>
          rw [hrec] at heq
          try dsimp only at heq
          injection heq with hout
          injection hout with hfinal hout'
          rw [← hout']
          rw [closesOf_append, absorb_closes_none state published none
            (connection_publish_sends state.connection subject (some reply) payload headers
              published hconn)]
          exact startEffects_no_close (absorb state published none).state rest
            pair.1 pair.2 hrec
    | unsubscribe sid =>
      simp only [startEffects] at heq
      exact startEffects_no_close state rest final out heq
    | settle settlement =>
      simp only [startEffects] at heq
      exact startEffects_no_close state rest final out heq

/-- A request that succeeds closes nowhere, with or without a header block. -/
private theorem request_no_close (state : State) (inboxId subject : String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock) (handle : Nat)
    (outcome : Outcome)
    (h : request state inboxId subject payload headers = .ok (handle, outcome)) :
    closesOf outcome.effects = [] := by
  unfold request at h
  cases hcond1 : (!isPublishSubject subject) with
  | true => rw [hcond1] at h; dsimp only at h; cases h
  | false =>
    cases hcond2 : (!isToken inboxId) with
    | true => rw [hcond1, hcond2] at h; dsimp only at h; cases h
    | false =>
      rw [hcond1, hcond2] at h; dsimp only at h
      cases hphase : state.phase with
      | closed cause => rw [hphase] at h; dsimp only at h; cases h
      | draining => rw [hphase] at h; dsimp only at h; cases h
      | «open» =>
        rw [hphase] at h; dsimp only at h
        cases hstep : startEffects
          { connection := state.connection, interests := state.interests,
            requests := (Request.request state.requests inboxId subject payload headers).state,
            phase := Phase.open, nextSid := state.nextSid,
                  authRetried := state.authRetried }
          (Request.request state.requests inboxId subject payload headers).effects with
        | error reason => rw [hstep] at h; dsimp only at h; cases h
        | ok pair =>
          rw [hstep] at h; dsimp only at h; cases h
          exact startEffects_no_close
            { connection := state.connection, interests := state.interests,
              requests := (Request.request state.requests inboxId subject payload headers).state,
              phase := Phase.open, nextSid := state.nextSid,
                  authRetried := state.authRetried }
            (Request.request state.requests inboxId subject payload headers).effects
            pair.1 pair.2 hstep

/-- A drain that succeeds closes nowhere. -/
private theorem drain_no_close (state : State) (outcome : Outcome)
    (h : drain state = .ok outcome) :
    closesOf outcome.effects = [] := by
  unfold drain at h
  cases hphase : state.phase with
  | closed c => rw [hphase] at h; dsimp only at h; cases h
  | draining => rw [hphase] at h; dsimp only at h; cases h
  | «open» =>
    rw [hphase] at h; dsimp only at h
    cases hflush : Connection.flush state.connection with
    | error reason => rw [hflush] at h; dsimp only at h; cases h
    | ok flushed =>
      rw [hflush] at h; dsimp only at h
      injection h with hout
      rw [← hout]
      exact absorb_closes_none state flushed none
        (connection_flush_sends state.connection flushed hflush)

/-- The timeout replay fold emits settlements only and never a close. -/
private theorem timeoutFold_closes (acc : Connection.State × List Effect)
    (effects : List Request.Effect) :
    closesOf
      (effects.foldl
        (fun (acc : Connection.State × List Effect) effect =>
          match effect with
          | .settle settlement => (acc.1, acc.2 ++ [Effect.settle settlement])
          | .unsubscribe sid =>
            ({ acc.1 with
                 subscriptions := acc.1.subscriptions.filter (fun other => other.sid != sid) },
             acc.2)
          | _ => acc)
        acc).2 = closesOf acc.2 := by
  induction effects generalizing acc with
  | nil => rfl
  | cons effect rest ih =>
    simp only [List.foldl_cons]
    cases effect with
    | settle settlement =>
      rw [ih (acc.1, acc.2 ++ [Effect.settle settlement]), closesOf_append]
      have hsingle : closesOf [Effect.settle settlement] = [] := by simp [closesOf]
      rw [hsingle, List.append_nil]
    | unsubscribe sid => exact ih _
    | publish subject reply payload headers => exact ih _
    | subscribe subject sid => exact ih _

/-- A deadline that closes leaves the terminal session the close describes. -/
private theorem onTimeout_terminated (state : State) (handle : Nat)
    (hacc : Accounted state) (cause : Option String)
    (hmem : Effect.closed cause ∈ (onTimeout state handle).effects) :
    Terminated (onTimeout state handle).state cause := by
  cases hphase : state.phase with
  | closed c =>
    simp only [onTimeout, hphase] at hmem
    simp at hmem
  | «open» =>
    simp only [onTimeout, hphase] at hmem ⊢
    cases hconn : state.connection.phase with
    | awaitingInfo =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      let fold : Connection.State × List Effect :=
        (Request.timeout state.requests handle).2.foldl
          (fun (acc : Connection.State × List Effect) effect =>
            match effect with
            | .settle settlement => (acc.1, acc.2 ++ [Effect.settle settlement])
            | .unsubscribe sid =>
              ({ acc.1 with
                   subscriptions := acc.1.subscriptions.filter (fun other => other.sid != sid) },
               acc.2)
            | _ => acc)
          (state.connection, [])
      have hfold : closesOf fold.2 = [] := by
        simpa [fold, closesOf] using
          timeoutFold_closes (state.connection, []) (Request.timeout state.requests handle).2
      have hc := mem_closesOf hmem'
      change cause' ∈ closesOf fold.2 at hc
      rw [hfold] at hc
      simp at hc
    | connected =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | draining =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | closed =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | failed c =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
  | draining =>
    simp only [onTimeout, hphase] at hmem ⊢
    cases hconn : state.connection.phase with
    | awaitingInfo =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      let fold : Connection.State × List Effect :=
        (Request.timeout state.requests handle).2.foldl
          (fun (acc : Connection.State × List Effect) effect =>
            match effect with
            | .settle settlement => (acc.1, acc.2 ++ [Effect.settle settlement])
            | .unsubscribe sid =>
              ({ acc.1 with
                   subscriptions := acc.1.subscriptions.filter (fun other => other.sid != sid) },
               acc.2)
            | _ => acc)
          (state.connection, [])
      have hfold : closesOf fold.2 = [] := by
        simpa [fold, closesOf] using
          timeoutFold_closes (state.connection, []) (Request.timeout state.requests handle).2
      have hc := mem_closesOf hmem'
      change cause' ∈ closesOf fold.2 at hc
      rw [hfold] at hc
      simp at hc
    | connected =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | draining =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | closed =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc
    | failed c =>
      simp only [hconn] at hmem ⊢
      refine finishDrain_terminated _
        (by simpa only [Accounted, InterestsAccounted] using hacc) ?_ cause hmem
      intro cause' hmem'
      have hc := mem_closesOf hmem'
      rw [closesOf_translate] at hc
      simp at hc

/-- The drain deadline that closes leaves the terminal session the close
describes. -/
private theorem onDrainDeadline_terminated (state : State) (hacc : Accounted state)
    (cause : Option String)
    (hmem : Effect.closed cause ∈ (onDrainDeadline state).effects) :
    Terminated (onDrainDeadline state).state cause := by
  cases hphase : state.phase with
  | draining =>
    simp only [onDrainDeadline, hphase] at hmem ⊢
    have hcause : cause = none := by
      have hc := mem_closesOf hmem
      rw [closeReconcile_closes] at hc
      simpa using hc
    rw [hcause]
    exact closeReconcile_terminated state none hacc
  | «open» =>
    simp only [onDrainDeadline, hphase] at hmem
    simp at hmem
  | closed c =>
    simp only [onDrainDeadline, hphase] at hmem
    simp at hmem

/-- One input that closes leaves the terminal session the close describes. -/
private theorem stepInput_terminated (state : State) (input : Input)
    (hacc : Accounted state) (cause : Option String)
    (hmem : Effect.closed cause ∈ (stepInput state input).2) :
    Terminated (stepInput state input).1 cause := by
  cases input with
  | publish subject reply payload =>
    cases h : publish state subject reply payload with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [publish_no_close state subject reply payload none outcome h] at hc
      simp at hc
  | publishWithHeaders subject reply payload headers =>
    cases h : publish state subject reply payload (some headers) with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [publish_no_close state subject reply payload (some headers) outcome h] at hc
      simp at hc
  | subscribe subject queueGroup options =>
    cases h : subscribe state subject queueGroup options with
    | error e => simp [stepInput, h] at hmem
    | ok pair =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [subscribe_no_close state subject queueGroup options pair.1 pair.2 h] at hc
      simp at hc
  | unsubscribe sid =>
    cases h : unsubscribe state sid with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [unsubscribe_no_close state sid outcome h] at hc
      simp at hc
  | dequeue sid =>
    simp only [stepInput] at hmem ⊢
    have hcloses : closesOf (dequeueInto state sid).2 = [] := by
      unfold dequeueInto
      split
      · split
        · rfl
        · dsimp only
          split
          · rfl
          · rfl
      · rfl
    have hc := mem_closesOf hmem
    rw [hcloses] at hc
    simp at hc
  | request inboxId subject payload =>
    cases h : request state inboxId subject payload with
    | error e => simp [stepInput, h] at hmem
    | ok pair =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [request_no_close state inboxId subject payload none pair.1 pair.2 h] at hc
      simp at hc
  | requestWithHeaders inboxId subject payload headers =>
    cases h : request state inboxId subject payload (some headers) with
    | error e => simp [stepInput, h] at hmem
    | ok pair =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [request_no_close state inboxId subject payload (some headers) pair.1 pair.2 h] at hc
      simp at hc
  | drain =>
    cases h : drain state with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      have hc := mem_closesOf hmem
      rw [drain_no_close state outcome h] at hc
      simp at hc
  | close =>
    cases h : close state with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      unfold close at h
      split at h
      · cases h
        have hcause : cause = none := by
          have hc := mem_closesOf hmem
          rw [closeReconcile_closes] at hc
          simpa using hc
        rw [hcause]
        exact closeReconcile_terminated state none hacc
      · cases h
  | feed bytes =>
    cases h : feed state bytes with
    | error e => simp [stepInput, h] at hmem
    | ok outcome =>
      simp only [stepInput, h] at hmem ⊢
      exact feed_terminated state bytes outcome hacc h cause hmem
  | timeout handle =>
    simp only [stepInput]
    exact onTimeout_terminated state handle hacc cause hmem
  | drainDeadline =>
    simp only [stepInput]
    exact onDrainDeadline_terminated state hacc cause hmem

/-- A terminal session's input carries out nothing. -/
private theorem stepInput_closed (state : State) (input : Input) (cause : Option String)
    (hclosed : state.phase = .closed cause) :
    stepInput state input = (state, []) := by
  have h := terminal_no_delivery_or_send_after_close state cause hclosed
  cases input with
  | publish subject reply payload =>
    obtain ⟨error, herr⟩ := h.2.2.1 subject reply payload
    simp only [stepInput, herr]
  | publishWithHeaders subject reply payload headers =>
    have hclosedRefusal : ∃ error, publish state subject reply payload
        (some headers) = .error error := by
      cases hsubject : isPublishSubject subject with
      | false => exact ⟨_, by simp only [publish, hsubject]; rfl⟩
      | true =>
        cases reply with
        | none => exact ⟨_, by simp only [publish, hsubject, hclosed]; rfl⟩
        | some target =>
          cases htarget : isPublishSubject target with
          | false => exact ⟨_, by simp only [publish, hsubject, htarget]; rfl⟩
          | true => exact ⟨_, by simp only [publish, hsubject, htarget, hclosed]; rfl⟩
    obtain ⟨error, herr⟩ := hclosedRefusal
    simp only [stepInput, herr]
  | subscribe subject queueGroup options =>
    obtain ⟨error, herr⟩ := h.2.2.2.1 subject queueGroup options
    simp only [stepInput, herr]
  | unsubscribe sid =>
    obtain ⟨error, herr⟩ := h.2.2.2.2.1 sid
    simp only [stepInput, herr]
  | dequeue sid =>
    simp only [stepInput, dequeueInto, hclosed]
  | request inboxId subject payload =>
    obtain ⟨error, herr⟩ := h.2.2.2.2.2.1 inboxId subject payload
    simp only [stepInput, herr]
  | requestWithHeaders inboxId subject payload headers =>
    have hclosedRefusal : ∃ error, request state inboxId subject payload
        (some headers) = .error error := by
      cases hsubject : isPublishSubject subject with
      | false => exact ⟨_, by simp only [request, hsubject]; rfl⟩
      | true =>
        cases hinbox : isToken inboxId with
        | false => exact ⟨_, by simp only [request, hsubject, hinbox]; rfl⟩
        | true => exact ⟨_, by simp only [request, hsubject, hinbox, hclosed]; rfl⟩
    obtain ⟨error, herr⟩ := hclosedRefusal
    simp only [stepInput, herr]
  | drain =>
    obtain ⟨error, herr⟩ := h.2.2.2.2.2.2.1
    simp only [stepInput, herr]
  | close =>
    obtain ⟨error, herr⟩ := h.2.2.2.2.2.2.2.1
    simp only [stepInput, herr]
  | feed bytes =>
    simp only [stepInput, h.1 bytes]
  | timeout handle =>
    simp only [stepInput, h.2.2.2.2.2.2.2.2.1 handle]
  | drainDeadline =>
    simp only [stepInput, h.2.2.2.2.2.2.2.2.2]

/-- A trace from a terminal session carries out nothing. -/
private theorem run_closed (state : State) (trace : List Input) (cause : Option String)
    (hclosed : state.phase = .closed cause) :
    run state trace = (state, []) := by
  induction trace generalizing state with
  | nil => rfl
  | cons input rest ih =>
    simp only [run]
    rw [stepInput_closed state input cause hclosed]
    exact ih state hclosed

/-- A trace that emits a close leaves the terminal session the close describes. -/
private theorem run_terminated (state : State) (trace : List Input) :
    Accounted state →
      (∀ cause, Effect.closed cause ∈ (run state trace).2 →
        (run state trace).1.phase = .closed cause) ∧
      (∀ cause, Effect.closed (some cause) ∈ (run state trace).2 →
        QueuesEmpty (run state trace).1 ∧
        (run state trace).1.requests.pending = [] ∧
        (∀ interest ∈ (run state trace).1.interests,
          interest.subscription.received =
            interest.subscription.delivered + interest.subscription.dropped)) ∧
      (Effect.closed none ∈ (run state trace).2 →
        QueuesEmpty (run state trace).1) := by
  induction trace generalizing state with
  | nil =>
    intro hacc
    refine ⟨?_, ?_, ?_⟩
    · intro cause hmem
      simp [run] at hmem
    · intro cause hmem
      simp [run] at hmem
    · intro hmem
      simp [run] at hmem
  | cons input rest ih =>
    intro hacc
    obtain ⟨ih1, ih2, ih3⟩ :=
      ih (stepInput state input).1 (stepInput_accounted state input hacc)
    refine ⟨?_, ?_, ?_⟩
    · intro cause hmem
      simp only [run] at hmem ⊢
      rcases List.mem_append.mp hmem with hmem | hmem
      · have ht := stepInput_terminated state input hacc cause hmem
        rw [run_closed (stepInput state input).1 rest cause ht.1]
        exact ht.1
      · exact ih1 cause hmem
    · intro cause hmem
      simp only [run] at hmem ⊢
      rcases List.mem_append.mp hmem with hmem | hmem
      · have ht := stepInput_terminated state input hacc (some cause) hmem
        rw [run_closed (stepInput state input).1 rest (some cause) ht.1]
        exact ht.2.1 cause rfl
      · exact ih2 cause hmem
    · intro hmem
      simp only [run] at hmem ⊢
      rcases List.mem_append.mp hmem with hmem | hmem
      · have ht := stepInput_terminated state input hacc none hmem
        rw [run_closed (stepInput state input).1 rest none ht.1]
        exact ht.2.2 rfl
      · exact ih3 hmem

/-- A finite trace keeps every account and completes every terminal path.

From a session whose subscriptions account for every message, any trace leaves
the accounting intact: every arrival is delivered, dropped, queued or blocked,
so no drop is silent.  A close effect names the phase the session ends in, its
cause or the clean `none`.  A fatal close leaves no queued or blocked message,
no pending request, and each subscription's received count equal to its
delivered plus dropped counts.  A clean close leaves nothing queued or blocked
either. -/
theorem transition_failure_complete (state : State) (trace : List Input)
    (haccounted : Accounted state) :
    let final := run state trace
    Accounted final.1 ∧
    (∀ cause, Effect.closed cause ∈ final.2 → final.1.phase = .closed cause) ∧
    (∀ cause, Effect.closed (some cause) ∈ final.2 →
      QueuesEmpty final.1 ∧
      final.1.requests.pending = [] ∧
      (∀ interest ∈ final.1.interests,
        interest.subscription.received =
          interest.subscription.delivered + interest.subscription.dropped)) ∧
    (Effect.closed none ∈ final.2 → QueuesEmpty final.1) := by
  have h := run_terminated state trace haccounted
  exact ⟨run_accounted state trace haccounted, h.1, h.2.1, h.2.2⟩

/-- A recoverable report and a drop leave the session's phase where it was.

A recoverable server `-ERR` is reported in the server's own words: the
complaint is the report alone, absorbing it reports that text, and both the
session's phase and the connection's stay as they were.  A message received into
a subscription's queue — the only path a `slowConsumer` or `suspended` event is
reported from — changes the subscription's queue and nothing about either
phase. -/
theorem report_and_drop_preserve_phase (state : State) (text : String)
    (hrec : Connection.isRecoverable text = true) (hphase : state.phase = .open) :
    (Connection.complaint state.connection text =
      { state := state.connection, effects := [Connection.Effect.report text] }) ∧
    (absorb state (Connection.complaint state.connection text) none =
      { state, effects := [Effect.event (.report text)] }) ∧
    (∀ (sid : View) (msg : Msg) (event : Event),
      Effect.event event ∈ (receiveInto state sid msg).2 →
        (receiveInto state sid msg).1.phase = state.phase ∧
        (receiveInto state sid msg).1.connection = state.connection) := by
  refine ⟨?_, ?_, ?_⟩
  · simp [Connection.complaint, hrec]
  · obtain ⟨connection, interests, requests, phase, nextSid⟩ := state
    simp_all [Connection.complaint, hrec, absorb, absorbEffects]
  · intro sid msg event hevent
    cases hfind : state.findInterestView sid with
    | none => simp [receiveInto, hfind] at hevent
    | some interest =>
      by_cases hret : interest.retired
      · simp [receiveInto, hfind, hret] at hevent
      · simp [receiveInto, hfind, hret]

/-- A dequeue keeps the subscription's sid. -/
private theorem deliver_sid (options : Options) (subscription : Subscription) :
    (Queue.deliver options subscription).subscription.sid = subscription.sid := by
  unfold Queue.deliver
  split
  · rfl
  · split
    · rfl
    · split
      · split <;> rfl
      · rfl

/-- A replace-matching map keeps a sid's lookup at the replaced interest. -/
private theorem findInterest_replace (interests : List Interest) (sid : String)
    (found replacement : Interest)
    (h : interests.find? (fun i => i.subscription.sid == sid) = some found)
    (hsid : replacement.subscription.sid = found.subscription.sid) :
    (interests.map (fun other =>
        if other.subscription.sid == sid then replacement else other)).find?
      (fun i => i.subscription.sid == sid) = some replacement := by
  have hsome := List.find?_some (p := fun (i : Interest) => i.subscription.sid == sid) h
  have hfound : (found.subscription.sid == sid) = true := hsome
  have hfoundEq : found.subscription.sid = sid := beq_iff_eq.mp hfound
  have hfun : (fun (i : Interest) => i.subscription.sid == sid) ∘
        (fun other => if other.subscription.sid == sid then replacement else other)
      = (fun (i : Interest) => i.subscription.sid == sid) := by
    funext i
    simp only [Function.comp_apply]
    by_cases hi : (i.subscription.sid == sid) = true
    · have hiEq : i.subscription.sid = sid := beq_iff_eq.mp hi
      have hreplEq : replacement.subscription.sid = sid := by
        rw [hsid, hfoundEq]
      rw [ite_eq_left hi, hreplEq, hiEq]
    · rw [ite_eq_right hi]
  rw [List.find?_map, hfun, h]
  simp only [Option.map_some]
  rw [ite_eq_left hfound]

/-- A replace-matching map leaves every other sid's lookup where it was. -/
private theorem findInterest_replace_other (interests : List Interest) (sid otherSid : String)
    (replacement : Interest) (hne : otherSid ≠ sid)
    (hsid : replacement.subscription.sid = sid) :
    (interests.map (fun other =>
        if other.subscription.sid == sid then replacement else other)).find?
      (fun i => i.subscription.sid == otherSid) =
        interests.find? (fun i => i.subscription.sid == otherSid) := by
  have hne' : sid ≠ otherSid := fun heq => hne heq.symm
  have hfun : (fun (i : Interest) => i.subscription.sid == otherSid) ∘
        (fun other => if other.subscription.sid == sid then replacement else other)
      = (fun (i : Interest) => i.subscription.sid == otherSid) := by
    funext i
    simp only [Function.comp_apply]
    by_cases hi : (i.subscription.sid == sid) = true
    · have hiEq : i.subscription.sid = sid := beq_iff_eq.mp hi
      rw [ite_eq_left hi, hsid, hiEq]
    · rw [ite_eq_right hi]
  rw [List.find?_map, hfun]
  cases hq : interests.find? (fun i => i.subscription.sid == otherSid) with
  | none => simp only [Option.map_none]
  | some found =>
    have hsome := List.find?_some
      (p := fun (i : Interest) => i.subscription.sid == otherSid) hq
    have hfound : (found.subscription.sid == otherSid) = true := hsome
    have hone : ¬ ((found.subscription.sid == sid) = true) := by
      have hfe : found.subscription.sid = otherSid := beq_iff_eq.mp hfound
      rw [hfe]
      exact fun hc => hne' (beq_iff_eq.mp hc).symm
    simp only [Option.map_some]
    rw [ite_eq_right hone]

/-- A caller's dequeue while the session is open delivers the subscription's
head, keeps the phase open, and leaves that subscription advanced through the
queue's own dequeue. -/
theorem stepInput_dequeue_delivers_head (state : State) (sid : String)
    (interest : Interest) (head : Msg) (tail : List Msg)
    (hOpen : state.phase = .open)
    (hInterest : state.findInterest sid = some interest)
    (hActive : interest.subscription.closed = false)
    (hQueue : interest.subscription.queue = head :: tail) :
    let result := stepInput state (.dequeue sid)
    result.2 = [Effect.deliver sid head] ∧
    result.1.phase = .open ∧
    result.1.findInterest sid =
      some { interest with
        subscription := (Queue.deliver interest.options interest.subscription).subscription } := by
  have hclosed' : ¬ (interest.subscription.closed = true) := by simp [hActive]
  have hsome := List.find?_some (p := fun (i : Interest) => i.subscription.sid == sid) hInterest
  have hsidI : interest.subscription.sid = sid := by simpa using hsome
  have hdelivered : (Queue.deliver interest.options interest.subscription).delivered
      = some head := by
    simp only [Queue.deliver]
    rw [ite_eq_right hclosed', hQueue]
    cases hb : interest.subscription.blocked with
    | none => rfl
    | some pending =>
      by_cases hroom : interest.options.hasRoomIn tail pending = true <;> simp [hroom]
  dsimp only
  refine ⟨?_, ?_, ?_⟩
  · simp only [stepInput]
    unfold dequeueInto
    simp only [hOpen, hInterest, hdelivered]
  · simp only [stepInput]
    unfold dequeueInto
    simp only [hOpen, hInterest, hdelivered]
  · simp only [stepInput]
    unfold dequeueInto
    simp only [hOpen, hInterest, hdelivered]
    exact findInterest_replace state.interests sid interest _ hInterest
      (by rw [deliver_sid, hsidI])

/-- A caller's dequeue keeps every subscription's accounting. -/
theorem stepInput_dequeue_preserves_accounting (state : State) (sid : String)
    (hAccounted : InterestsAccounted state.interests) :
    InterestsAccounted (stepInput state (.dequeue sid)).1.interests := by
  simp only [stepInput]
  exact dequeueInto_accounted state sid hAccounted

/-- A dequeue is inert wherever it is not available: while the session is not
open, for a sid with no subscription, for a closed subscription and for an empty
queue, the session is unchanged and carries no effect; and any delivery it does
emit names its own sid while the session is open. -/
theorem stepInput_dequeue_is_inert_when_unavailable (state : State) (sid : String) :
    (state.phase ≠ .open →
      stepInput state (.dequeue sid) = (state, [])) ∧
    (state.findInterest sid = none →
      stepInput state (.dequeue sid) = (state, [])) ∧
    (∀ interest, state.findInterest sid = some interest →
      interest.subscription.closed = true →
      stepInput state (.dequeue sid) = (state, [])) ∧
    (∀ interest, state.findInterest sid = some interest →
      interest.subscription.queue = [] →
      stepInput state (.dequeue sid) = (state, [])) ∧
    (∀ target (msg : Msg), Effect.deliver target msg ∈
      (stepInput state (.dequeue sid)).2 →
      state.phase = .open ∧ target = sid) := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro hnotopen
    simp only [stepInput]
    unfold dequeueInto
    cases hphase : state.phase with
    | «open» => exact absurd hphase hnotopen
    | draining => simp only [hphase]
    | closed c => simp only [hphase]
  · intro hfind
    simp only [stepInput]
    unfold dequeueInto
    cases hphase : state.phase with
    | «open» => simp only [hphase, hfind]
    | draining => simp only [hphase]
    | closed c => simp only [hphase]
  · intro interest hfind hclosed
    have hdelivered : (Queue.deliver interest.options interest.subscription).delivered
        = none := by
      simp only [Queue.deliver]
      rw [ite_eq_left hclosed]
    simp only [stepInput]
    unfold dequeueInto
    cases hphase : state.phase with
    | «open» => simp only [hphase, hfind, hdelivered]
    | draining => simp only [hphase]
    | closed c => simp only [hphase]
  · intro interest hfind hqueue
    have hdelivered : (Queue.deliver interest.options interest.subscription).delivered
        = none := by
      simp only [Queue.deliver]
      by_cases hclosed : interest.subscription.closed = true
      · rw [ite_eq_left hclosed]
      · rw [ite_eq_right hclosed, hqueue]
    simp only [stepInput]
    unfold dequeueInto
    cases hphase : state.phase with
    | «open» => simp only [hphase, hfind, hdelivered]
    | draining => simp only [hphase]
    | closed c => simp only [hphase]
  · intro target msg hmem
    simp only [stepInput] at hmem
    unfold dequeueInto at hmem
    cases hphase : state.phase with
    | «open» =>
      cases hfind : state.findInterest sid with
      | none =>
        simp only [hphase, hfind] at hmem
        simp at hmem
      | some interest =>
        simp only [hphase, hfind] at hmem
        split at hmem
        · simp at hmem
        · simp only [List.mem_singleton] at hmem
          injection hmem with htarget _
          exact ⟨rfl, htarget⟩
    | draining =>
      simp only [hphase] at hmem
      simp at hmem
    | closed c =>
      simp only [hphase] at hmem
      simp at hmem

/-- A dequeue changes no frame: it leaves the phase, the connection, the request
tracker and the sid counter where they were, sends nothing, settles nothing, and
leaves every other sid's lookup alone. -/
theorem stepInput_dequeue_preserves_frame (state : State) (sid : String) :
    let result := stepInput state (.dequeue sid)
    result.1.phase = state.phase ∧
    result.1.connection = state.connection ∧
    result.1.requests = state.requests ∧
    result.1.nextSid = state.nextSid ∧
    sendsOf result.2 = [] ∧
    settlementsOf result.2 = [] ∧
    (∀ otherSid, otherSid ≠ sid →
      result.1.findInterest otherSid = state.findInterest otherSid) := by
  dsimp only
  simp only [stepInput]
  unfold dequeueInto
  cases hphase : state.phase with
  | «open» =>
    cases hfind : state.findInterest sid with
    | none =>
      simp only [hphase, hfind]
      refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
      all_goals first
        | rfl
        | trivial
        | (intro otherSid hne; trivial)
    | some interest =>
      simp only [hphase, hfind]
      have hsome := List.find?_some (p := fun (i : Interest) => i.subscription.sid == sid) hfind
      have hsidI : interest.subscription.sid = sid := by simpa using hsome
      split
      · refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
        all_goals first
          | rfl
          | trivial
          | (intro otherSid hne; trivial)
      · refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
        all_goals first
          | rfl
          | trivial
          | (exact fun otherSid hne => findInterest_replace_other state.interests sid otherSid
              { interest with
                  subscription :=
                    (Queue.deliver interest.options interest.subscription).subscription }
              hne (by rw [deliver_sid, hsidI]))
  | draining =>
    simp only [hphase]
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals first
      | rfl
      | trivial
      | (intro otherSid hne; trivial)
  | closed c =>
    simp only [hphase]
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals first
      | rfl
      | trivial
      | (intro otherSid hne; trivial)

/-- A dequeue followed by the caller's clean close hands over the dequeued head
and then the rest of the queue, in FIFO order. -/
theorem run_dequeue_then_clean_close_preserves_fifo
    (state : State) (sid : String) (interest : Interest)
    (head : Msg) (tail : List Msg)
    (hOpen : state.phase = .open)
    (hInterests : state.interests = [interest])
    (hSid : interest.subscription.sid = sid)
    (hActive : interest.subscription.closed = false)
    (hQueue : interest.subscription.queue = head :: tail)
    (hBlocked : interest.subscription.blocked = none) :
    deliveriesOf (run state [.dequeue sid, .close]).2 =
      (head :: tail).map (fun msg => (sid, msg)) := by
  have hclosed' : ¬ (interest.subscription.closed = true) := by simp [hActive]
  have hdelivered : (Queue.deliver interest.options interest.subscription).delivered
      = some head := by
    simp only [Queue.deliver]
    rw [ite_eq_right hclosed', hQueue, hBlocked]
  have hpost : (Queue.deliver interest.options interest.subscription).subscription.queue
      = tail := by
    simp only [Queue.deliver]
    rw [ite_eq_right hclosed', hQueue, hBlocked]
  have hfind : state.findInterest sid = some interest := by
    simp [State.findInterest, hInterests, hSid]
  have hhead := (stepInput_dequeue_delivers_head state sid interest head tail
    hOpen hfind hActive hQueue)
  have hstep : stepInput state (.dequeue sid) =
      ((dequeueInto state sid).fst, [Effect.deliver sid head]) :=
    Prod.ext rfl hhead.1
  have hshape : (dequeueInto state sid).fst.interests =
      [{ interest with subscription :=
          (Queue.deliver interest.options interest.subscription).subscription }] := by
    simp only [dequeueInto]
    simp only [hOpen, hfind, hdelivered, hInterests]
    simp [hSid]
  have hphase : (dequeueInto state sid).fst.phase = .open := hhead.2.1
  have hclose : close (dequeueInto state sid).fst =
      .ok (closeReconcile (dequeueInto state sid).fst none) := by
    unfold close
    rw [hphase]
    rfl
  have hrunClose : run (dequeueInto state sid).fst [Input.close] =
      ((closeReconcile (dequeueInto state sid).fst none).state,
        (closeReconcile (dequeueInto state sid).fst none).effects) := by
    rw [run_cons]
    have hstepClose : stepInput (dequeueInto state sid).fst .close =
        ((closeReconcile (dequeueInto state sid).fst none).state,
          (closeReconcile (dequeueInto state sid).fst none).effects) := by
      simp only [stepInput]
      rw [hclose]
    rw [hstepClose]
    rw [show run (closeReconcile (dequeueInto state sid).fst none).state [] =
        ((closeReconcile (dequeueInto state sid).fst none).state, []) from rfl]
    simp only [List.append_nil]
  have hrun : run state [.dequeue sid, .close]
      = ((closeReconcile (dequeueInto state sid).fst none).state,
          [Effect.deliver sid head] ++
            (closeReconcile (dequeueInto state sid).fst none).effects) := by
    rw [run_cons, hstep, hrunClose]
  have hqueued : queuedMessages (dequeueInto state sid).fst =
      tail.map (fun msg => (sid, msg)) := by
    simp only [queuedMessages]
    rw [hshape]
    simp [hpost, deliver_sid, hSid]
  rw [hrun, deliveriesOf_append, closeReconcile_deliveries, hqueued]
  simp [deliveriesOf]

/-! ## Literal witnesses

One connected session, one with a queued message, one with a queued message and a
blocked one, one draining, and one with request handle `7` pending.  Each
witness applies its statement to those values, so the statement is instantiated
rather than merely claimed. -/

/-- A connected session with no subscription and no request. -/
private def witnessConnected : State := { connection := { phase := .connected } }

/-- A connected session whose subscription holds one queued message. -/
private def witnessQueued : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
            received := 1 }
         options := { queueCapacity := 1 } }] }

/-- A connected session whose subscription holds one queued message and one
blocked one. -/
private def witnessBlocked : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
            blocked := some { subject := viewOfString "orders.created", payload := viewOfString "b" }
            received := 2 }
         options := { queueCapacity := 1, queuePolicy := .block } }] }

/-- The same session in the draining phase. -/
private def witnessDraining : State := { witnessQueued with phase := .draining }

/-- The pending instance handle `7` names, on `INBOX.session42.0`. -/
private def witnessPending : Request.Pending :=
  { handle := 7, inbox := "INBOX.session42.0", sid := "1" }

/-- A connected session whose `s1` subscription queues one message, whose `s2`
subscription queues another, and that holds the pending instance. -/
private def witnessRequested : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
            received := 1 }
         options := { queueCapacity := 1 } },
       { subscription :=
          { subject := "orders.other", sid := "s2"
            queue := [{ subject := viewOfString "orders.other", payload := viewOfString "b" }]
            received := 1 }
         options := { queueCapacity := 1 } }]
    requests := { pending := [witnessPending], nextHandle := 7 } }

/-- The literal message the queued and blocked slots hold first. -/
private abbrev msgA : Msg := { subject := viewOfString "orders.created", payload := viewOfString "a" }

/-- The literal message behind it. -/
private abbrev msgB : Msg := { subject := viewOfString "orders.created", payload := viewOfString "b" }

/-- The queued session after an actual clean close. -/
private def witnessClosed : State :=
  match close witnessQueued with
  | .ok outcome => outcome.state
  | .error _ => witnessQueued

/-- The queued session with an active subscription whose queue is empty. -/
private def witnessActiveEmpty : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription := { subject := "orders.created", sid := "s1", received := 0 }
         options := { queueCapacity := 1 } }] }

/-- The queued session whose subscription is closed while its queue still holds
a message. -/
private def witnessClosedSubscription : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
            received := 1, closed := true }
         options := { queueCapacity := 1 } }] }

/-- The queued session with two messages queued and room for both. -/
private def witnessQueuedTwo : State :=
  { connection := { phase := .connected }
    interests :=
      [{ subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [msgA, msgB], received := 2 }
         options := { queueCapacity := 2 } }] }

/-- A wildcard publish is refused, and no outcome exists to carry an effect. -/
example : ∃ error, publish witnessConnected "orders.*" none "work".toUTF8 = .error error :=
  invalid_command_has_no_effect.1 witnessConnected "orders.*" none "work".toUTF8 rfl

/-- A request on a wildcard subject is refused before an instance is made. -/
example : ∃ error, request witnessConnected "session42" "orders.*" "work".toUTF8 = .error error :=
  invalid_command_has_no_effect.2.2.2.2.1 witnessConnected "session42" "orders.*"
    "work".toUTF8 rfl

/-- A request with an empty inbox id is refused under a valid subject. -/
example : ∃ error, request witnessConnected "" "orders.created" "work".toUTF8 = .error error :=
  invalid_command_has_no_effect.2.2.2.2.2.1 witnessConnected "" "orders.created"
    "work".toUTF8 rfl

/-- A greeting that requires TLS is refused with its own typed value over a
plaintext carrier. -/
example : connect witnessConnected { tlsRequired := true } = .error .tlsRequired :=
  (connect_refusal_is_typed witnessConnected { tlsRequired := true }).1 rfl rfl

/-- The same greeting is accepted once the carrier has established verified TLS,
and the `CONNECT` the session puts on the wire declares it. -/
example :
    connect
        { connection := { carrierTlsEstablished := true } }
        { tlsRequired := true } =
      .ok
        { state :=
            { connection := { carrierTlsEstablished := true, phase := .connected } }
          effects :=
            [.send (encode (.connect
              "{\"verbose\":false,\"pedantic\":false,\"tls_required\":true,\"name\":\"\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1}"))] } := by
  rfl

/-- A recoverable complaint is the report alone, and absorbing it reports that
text and keeps both phases. -/
example :
    Connection.complaint witnessConnected.connection "Invalid Subject" =
        { state := witnessConnected.connection,
          effects := [Connection.Effect.report "Invalid Subject"] } ∧
    (∀ (sid : View) (msg : Msg) (event : Event),
      Effect.event event ∈ (receiveInto witnessConnected sid msg).2 →
        (receiveInto witnessConnected sid msg).1.phase = witnessConnected.phase) := by
  have h := report_and_drop_preserve_phase witnessConnected "Invalid Subject" (by decide) rfl
  exact ⟨h.1, fun sid msg event hevent => (h.2.2 sid msg event hevent).1⟩

/-- A deadline for handle `7` settles that handle as a timeout and leaves the
session live. -/
example :
    (settlementsOf (onTimeout witnessRequested 7).effects).map
        Request.Settlement.handle = [7] ∧
    (onTimeout witnessRequested 7).state.phase = witnessRequested.phase := by
  have h := request_failure_is_local witnessRequested 7 witnessPending rfl (by decide)
  exact ⟨h.2.1, h.1⟩

/-- Asking the session to drain leaves its subscription alone and refuses new
interest afterwards. -/
example :
    (∀ subject queueGroup options,
      ∃ error, subscribe (match Nats.Client.Session.drain witnessConnected with
        | .ok outcome => outcome.state
        | .error _ => witnessConnected) subject queueGroup options = .error error) := by
  intro subject queueGroup options
  have h := drain_rejects_new_interest witnessConnected _ (by rfl)
  exact h.2.2.1 subject queueGroup options

/-- The drain deadline hands over the queued message and closes once. -/
example :
    deliveriesOf (onDrainDeadline witnessDraining).effects =
      [("s1", { subject := viewOfString "orders.created", payload := viewOfString "a" })] ∧
    closesOf (onDrainDeadline witnessDraining).effects = [none] := by
  have h := drain_emits_queued_messages_and_closes_once witnessDraining
    (onDrainDeadline witnessDraining) rfl rfl
  obtain ⟨pre, hpre⟩ := h.1
  refine ⟨?_, h.2.1⟩
  rw [hpre.1, deliveriesOf_append, hpre.2]
  rfl

/-- A caller's close hands over the queued message, counts the blocked one and
closes cleanly once. -/
example :
    deliveriesOf (closeReconcile witnessBlocked none).effects =
        [("s1", { subject := viewOfString "orders.created", payload := viewOfString "a" })] ∧
    closesOf (closeReconcile witnessBlocked none).effects = [none] ∧
    (closeReconcile witnessBlocked none).state.phase = .closed none := by
  have h := caller_close_is_clean witnessBlocked (closeReconcile witnessBlocked none) (by rfl)
  obtain ⟨pre, hpre⟩ := h.1
  refine ⟨?_, h.2.1, h.2.2.1⟩
  rw [hpre.1, deliveriesOf_append, hpre.2]
  rfl

/-- A caller's close settles the pending instance with `none`, and its handle,
result and sid travel in that order. -/
example :
    (settlementsOf (closeReconcile witnessRequested none).effects).map
        Request.Settlement.handle = [7] ∧
    (settlementsOf (closeReconcile witnessRequested none).effects).map
        (fun settlement => settlement.result) =
      [.error (.closed (none : Option String))] ∧
    (settlementsOf (closeReconcile witnessRequested none).effects).map
        Request.Settlement.sid = [witnessPending.sid] := by
  have h := caller_close_is_clean witnessRequested (closeReconcile witnessRequested none) (by rfl)
  exact ⟨h.2.2.2.2.2.2.1, h.2.2.2.2.2.2.2.1, h.2.2.2.2.2.2.2.2.1⟩

/-- A caller's close is the trace's one close: the clean close effect is present
in the run's effects, and the session it leaves retains nothing. -/
example :
    Effect.closed none ∈ (run witnessBlocked [Input.close]).2 ∧
    QueuesEmpty (run witnessBlocked [Input.close]).1 := by
  have hacc : Accounted witnessBlocked := by
    intro interest hmem
    simp only [witnessBlocked, List.mem_singleton] at hmem
    subst hmem
    simp [Subscription.blockedCount]
  have h := transition_failure_complete witnessBlocked [Input.close] hacc
  have hclose : close witnessBlocked = .ok (closeReconcile witnessBlocked none) := by
    unfold close
    rfl
  have hrun : run witnessBlocked [Input.close] =
      ((closeReconcile witnessBlocked none).state,
       (closeReconcile witnessBlocked none).effects) := by
    simp only [run, stepInput, hclose, List.append_nil]
  rw [hrun] at h ⊢
  refine ⟨?_, h.2.2.2 ?_⟩
  · rw [closeReconcile_effects, List.append_assoc]
    exact List.mem_append_right _ (List.mem_append_right _ (List.mem_singleton_self _))
  · rw [closeReconcile_effects, List.append_assoc]
    exact List.mem_append_right _ (List.mem_append_right _ (List.mem_singleton_self _))

/-- The closed session a clean close leaves ignores a frame and a read. -/
example :
    (∀ frame, stepFrame (closeReconcile witnessQueued none).state frame =
        .ok { state := (closeReconcile witnessQueued none).state, effects := [] }) ∧
    (∀ (bytes : Bytes), feed (closeReconcile witnessQueued none).state bytes =
        .ok { state := (closeReconcile witnessQueued none).state, effects := [] }) := by
  have h := terminal_no_delivery_or_send_after_close
    (closeReconcile witnessQueued none).state none (closeReconcile_phase witnessQueued none)
  exact ⟨h.2.1, h.1⟩

/-- A recoverable complaint is its frame's one channel: it reports, and closes
nowhere. -/
example :
    Effect.event (.report "Invalid Subject") ∈
        (absorb witnessConnected
          (Inbound.step witnessConnected.connection (.err "Invalid Subject")) none).effects ∧
    closesOf (absorb witnessConnected
        (Inbound.step witnessConnected.connection (.err "Invalid Subject")) none).effects = [] := by
  have hstep : stepFrame witnessConnected (.err "Invalid Subject") =
      .ok (absorb witnessConnected
        (Inbound.step witnessConnected.connection (.err "Invalid Subject")) none) := rfl
  have hexclusive := failure_channel_exclusive witnessConnected (.err "Invalid Subject") _
    hstep
  have habsorb : (absorb witnessConnected
      (Inbound.step witnessConnected.connection (.err "Invalid Subject")) none).effects =
      [Effect.event (.report "Invalid Subject")] := by
    have h := report_and_drop_preserve_phase witnessConnected "Invalid Subject"
      (by decide) rfl
    rw [show Inbound.step witnessConnected.connection (.err "Invalid Subject") =
        Connection.complaint witnessConnected.connection "Invalid Subject" from rfl]
    rw [h.2.1]
  have hmem : Effect.event (.report "Invalid Subject") ∈
      (absorb witnessConnected
        (Inbound.step witnessConnected.connection (.err "Invalid Subject")) none).effects := by
    rw [habsorb]
    exact List.mem_cons_self ..
  exact ⟨hmem, hexclusive.2.2.2.2 "Invalid Subject" hmem⟩

/-- The blocked-witness dequeue hands over its queued head and promotes the
blocked message into the freed slot. -/
theorem dequeue_live_head_example :
    deliveriesOf (stepInput witnessBlocked (.dequeue "s1")).2 = [("s1", msgA)] ∧
    Option.map (fun interest => interest.subscription.queue)
      ((stepInput witnessBlocked (.dequeue "s1")).1.findInterest "s1") = some [msgB] ∧
    Option.map (fun interest => interest.subscription.blocked)
      ((stepInput witnessBlocked (.dequeue "s1")).1.findInterest "s1") = some none := by
  have h := stepInput_dequeue_delivers_head witnessBlocked "s1"
    { subscription :=
        { subject := "orders.created", sid := "s1"
          queue := [msgA], blocked := some msgB, received := 2 }
      options := { queueCapacity := 1, queuePolicy := .block } }
    msgA [] rfl (by simp [State.findInterest, witnessBlocked]) rfl rfl
  refine ⟨?_, ?_, ?_⟩
  · rw [h.1]
    rfl
  · rw [h.2.2]
    rfl
  · rw [h.2.2]
    rfl

/-- The dequeue over the blocked witness preserves the accounting equation. -/
theorem dequeue_accounting_example :
    InterestsAccounted (stepInput witnessBlocked (.dequeue "s1")).1.interests := by
  apply stepInput_dequeue_preserves_accounting witnessBlocked "s1"
  intro interest hmem
  simp [witnessBlocked] at hmem
  subst hmem
  simp [Subscription.blockedCount]

/-- The queued witness is the positive control; a closed, a draining, an
unknown-sid and an active-empty-queue input each leave the session and its
effects unchanged. -/
theorem dequeue_unavailable_example :
    deliveriesOf (stepInput witnessQueued (.dequeue "s1")).2 = [("s1", msgA)] ∧
    stepInput witnessClosed (.dequeue "s1") = (witnessClosed, []) ∧
    stepInput witnessDraining (.dequeue "s1") = (witnessDraining, []) ∧
    stepInput witnessConnected (.dequeue "missing") = (witnessConnected, []) ∧
    stepInput witnessActiveEmpty (.dequeue "s1") = (witnessActiveEmpty, []) ∧
    stepInput witnessClosedSubscription (.dequeue "s1") =
      (witnessClosedSubscription, []) := by
  have hcontrol := stepInput_dequeue_delivers_head witnessQueued "s1"
    { subscription :=
        { subject := "orders.created", sid := "s1", queue := [msgA], received := 1 }
      options := { queueCapacity := 1 } }
    msgA [] rfl (by simp [State.findInterest, witnessQueued]) rfl rfl
  have hclosed := (stepInput_dequeue_is_inert_when_unavailable witnessClosed "s1").1
    (by decide)
  have hdraining := (stepInput_dequeue_is_inert_when_unavailable witnessDraining "s1").1
    (by decide)
  have hunknown := (stepInput_dequeue_is_inert_when_unavailable
    witnessConnected "missing").2.1 (by simp [State.findInterest, witnessConnected])
  have hempty := (stepInput_dequeue_is_inert_when_unavailable witnessActiveEmpty "s1").2.2.2.1
    { subscription := { subject := "orders.created", sid := "s1", received := 0 }
      options := { queueCapacity := 1 } }
    (by simp [State.findInterest, witnessActiveEmpty]) rfl
  have hclosedSubscription :=
    (stepInput_dequeue_is_inert_when_unavailable witnessClosedSubscription "s1").2.2.1
      { subscription :=
          { subject := "orders.created", sid := "s1"
            queue := [msgA], received := 1, closed := true }
        options := { queueCapacity := 1 } }
      (by simp [State.findInterest, witnessClosedSubscription]) rfl
  refine ⟨?_, hclosed, hdraining, hunknown, hempty, hclosedSubscription⟩
  rw [hcontrol.1]
  rfl

/-- The live queued interest with request handle `7` pending: the dequeue
preserves the request tracker and the connection and emits no send or
settlement. -/
theorem dequeue_frame_example :
    deliveriesOf (stepInput witnessRequested (.dequeue "s1")).2 = [("s1", msgA)] ∧
    (stepInput witnessRequested (.dequeue "s1")).1.requests = witnessRequested.requests ∧
    (stepInput witnessRequested (.dequeue "s1")).1.connection = witnessRequested.connection ∧
    (stepInput witnessRequested (.dequeue "s1")).1.findInterest "s2" =
      witnessRequested.findInterest "s2" ∧
    sendsOf (stepInput witnessRequested (.dequeue "s1")).2 = [] ∧
    settlementsOf (stepInput witnessRequested (.dequeue "s1")).2 = [] := by
  have hdeliver := stepInput_dequeue_delivers_head witnessRequested "s1"
    { subscription :=
        { subject := "orders.created", sid := "s1", queue := [msgA], received := 1 }
      options := { queueCapacity := 1 } }
    msgA [] rfl (by simp [State.findInterest, witnessRequested]) rfl rfl
  have h := stepInput_dequeue_preserves_frame witnessRequested "s1"
  refine ⟨?_, h.2.2.1, h.2.1, h.2.2.2.2.2.2 "s2" (by decide),
    h.2.2.2.2.1, h.2.2.2.2.2.1⟩
  rw [hdeliver.1]
  rfl

/-- A live `s1` interest with the two queued messages `a, b` and no blocked
message: the dequeue then the clean close projects exactly both messages. -/
theorem dequeue_close_fifo_example :
    deliveriesOf (run witnessQueuedTwo [.dequeue "s1", .close]).2 =
      [("s1", msgA), ("s1", msgB)] := by
  have h := run_dequeue_then_clean_close_preserves_fifo witnessQueuedTwo "s1"
    { subscription :=
        { subject := "orders.created", sid := "s1", queue := [msgA, msgB], received := 2 }
      options := { queueCapacity := 2 } }
    msgA [msgB] rfl rfl rfl rfl rfl rfl
  rw [h]
  rfl


end Session
end Invariants
end Client
end Nats
