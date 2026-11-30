/-
  The request tracker's invariant statements.

  `request_settles_at_most_once` says each allocated instance handle occurs at
  most once among the settlements of a trace.  A reachable tracker satisfies
  its premises: the pending instances have distinct handles and each is below
  the next handle the tracker will allocate, which is what makes a fresh handle
  fresh.  `late_response_is_discarded` and `late_timeout_is_noop` say a settled
  or absent instance settles nothing more — the removal of the pending instance
  is the fence.  `status503_settles_noResponders` says a status-503 answer
  settles exactly its own instance as `noResponders`.  `close_settles_every_
  pending_request` says closing settles every pending instance with the closing
  cause.  `settlement_unsubscribes_inbox_once` says each settlement carries
  exactly one unsubscribe of its inbox, in the same order.

  The statements are about the transitions in `Nats.Client.Request`, so a proof
  talks about the state a caller receives.  The literal witnesses after the
  statements exercise them on inboxes `INBOX.session42.0` and `.1`, handles
  `7` and `8`, a literal answer, the exact status-503 header block, a timeout,
  and a close with both instances pending.
-/
import Nats.Client.Request

namespace Nats
namespace Client
namespace Invariants
namespace Request

open Nats
open Nats.Wire
open Nats.Client.Request

/-! ## Lists of allocated handles -/

/-- Settlements add over effect-list concatenation. -/
private theorem settlementsOf_append (as bs : List Effect) :
    settlementsOf (as ++ bs) = settlementsOf as ++ settlementsOf bs := by
  simp [settlementsOf, List.filterMap_append]

/-- Unsubscribes add over effect-list concatenation. -/
private theorem unsubscribesOf_append (as bs : List Effect) :
    unsubscribesOf (as ++ bs) = unsubscribesOf as ++ unsubscribesOf bs := by
  simp [unsubscribesOf, List.filterMap_append]

/-- A pending instance found by its inbox view is pending. -/
private theorem mem_of_findByInboxView {state : State} {inbox : View} {pending : Pending}
    (h : state.findByInboxView inbox = some pending) : pending ∈ state.pending :=
  List.mem_of_find?_eq_some (by simpa [State.findByInboxView] using h)

/-- A pending instance found by its handle is pending. -/
private theorem mem_of_findByHandle {state : State} {handle : Nat} {pending : Pending}
    (h : state.findByHandle handle = some pending) : pending ∈ state.pending :=
  List.mem_of_find?_eq_some (by simpa [State.findByHandle] using h)

/-- Removing one instance from a pending list with distinct handles keeps the
remaining handles distinct. -/
private theorem filtered_map_nodup (pending : List Pending) (handle : Nat)
    (h : (pending.map Pending.handle).Nodup) :
    ((pending.filter (fun other => other.handle != handle)).map Pending.handle).Nodup :=
  List.Sublist.nodup (List.Sublist.map Pending.handle List.filter_sublist) h

/-- The remaining handles are among the original handles. -/
private theorem filtered_map_subset (pending : List Pending) (handle : Nat) :
    ((pending.filter (fun other => other.handle != handle)).map Pending.handle)
      ⊆ pending.map Pending.handle := by
  intro x hx
  rcases List.mem_map.mp hx with ⟨q, hq, rfl⟩
  exact List.mem_map_of_mem (List.mem_filter.mp hq).1

/-- Removing one instance leaves every remaining instance's handle below the
same bound. -/
private theorem filtered_bounds (pending : List Pending) (handle bound : Nat)
    (h : ∀ q ∈ pending, q.handle < bound) :
    ∀ q ∈ pending.filter (fun other => other.handle != handle), q.handle < bound :=
  fun q hq => h q (List.mem_filter.mp hq).1

/-- The removed instance's handle is not among the remaining handles. -/
private theorem handle_not_mem_filtered (pending : List Pending) (target : Pending) :
    target.handle ∉
      (pending.filter (fun other => other.handle != target.handle)).map Pending.handle := by
  intro h
  rcases List.mem_map.mp h with ⟨q, hq, hqe⟩
  exact (bne_iff_ne.mp (List.mem_filter.mp hq).2) hqe

/-- A close settles every pending instance, so the handles its settlements
carry are exactly the pending handles in request order. -/
private theorem close_settlement_handles (pending : List Pending) (cause : Option String) :
    (settlementsOf (pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed cause) },
         .unsubscribe pending.sid]))).map Settlement.handle =
      pending.map Pending.handle := by
  induction pending with
  | nil => rfl
  | cons pending rest ih =>
    rw [List.flatMap_cons, settlementsOf, List.filterMap_append, List.map_append,
      List.map_cons]
    simp only [List.filterMap_cons, List.filterMap_nil, List.map_cons, List.map_nil]
    simpa only [settlementsOf, List.cons_append, List.nil_append] using
      congrArg (List.cons pending.handle) ih

/-! ## One event against the pending handles -/

/-- The facts one event preserves for the already-settled handles `prior`.

After the event, the settled handles and the new state's pending handles are
distinct; every settled handle is below the next handle to allocate and is not
pending; and the pending handles are distinct and each below the next handle.
These are exactly what the trace induction needs to keep the next event's fresh
handle fresh. -/
private theorem step_union (state : State) (event : Event) (prior : List Nat)
    (hprior_nodup : prior.Nodup)
    (hprior_bound : ∀ c ∈ prior, c < state.nextHandle)
    (hprior_pending : ∀ c ∈ prior, c ∉ state.pending.map Pending.handle)
    (hpending_nodup : (state.pending.map Pending.handle).Nodup)
    (hpending_bound : ∀ pending ∈ state.pending, pending.handle < state.nextHandle) :
    ((prior ++ (settlementsOf (step state event).2).map Settlement.handle) ++
        (step state event).1.pending.map Pending.handle).Nodup ∧
    (∀ c ∈ prior ++ (settlementsOf (step state event).2).map Settlement.handle,
        c < (step state event).1.nextHandle) ∧
    (∀ c ∈ prior ++ (settlementsOf (step state event).2).map Settlement.handle,
        c ∉ (step state event).1.pending.map Pending.handle) ∧
    ((step state event).1.pending.map Pending.handle).Nodup ∧
    (∀ pending ∈ (step state event).1.pending,
        pending.handle < (step state event).1.nextHandle) := by
  cases event with
  | request inboxId subject payload =>
    simp only [step, request]
    have hsettle : (settlementsOf
        [.subscribe (inbox defaultInboxPrefix inboxId state.nextInbox) (toString state.nextSid),
         .publish subject (inbox defaultInboxPrefix inboxId state.nextInbox) payload none]).map
          Settlement.handle = [] := rfl
    rw [hsettle]
    simp only [List.map_append, List.map_nil, List.append_nil, List.map_cons]
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · rw [List.nodup_append]
      refine ⟨hprior_nodup, ?_, ?_⟩
      · rw [List.nodup_append]
        refine ⟨hpending_nodup, by simp, ?_⟩
        intro a ha b hb
        simp only [List.mem_singleton] at hb
        subst hb
        rcases List.mem_map.mp ha with ⟨q, hq, rfl⟩
        exact Nat.ne_of_lt (hpending_bound q hq)
      · intro a ha b hb
        rcases List.mem_append.mp hb with hb | hb
        · exact fun heq => hprior_pending a ha (by rw [heq]; exact hb)
        · simp only [List.mem_singleton] at hb
          subst hb
          exact Nat.ne_of_lt (hprior_bound a ha)
    · intro c hc
      exact Nat.lt_succ_of_lt (hprior_bound c hc)
    · intro c hc hcon
      rcases List.mem_append.mp hcon with hcon | hcon
      · exact hprior_pending c hc hcon
      · simp only [List.mem_singleton] at hcon
        subst hcon
        exact absurd (hprior_bound state.nextHandle hc) (by omega)
    · rw [List.nodup_append]
      refine ⟨hpending_nodup, by simp, ?_⟩
      intro a ha b hb
      simp only [List.mem_singleton] at hb
      subst hb
      rcases List.mem_map.mp ha with ⟨q, hq, rfl⟩
      exact Nat.ne_of_lt (hpending_bound q hq)
    · intro p hp
      rcases List.mem_append.mp hp with hp | hp
      · exact Nat.lt_succ_of_lt (hpending_bound p hp)
      · simp only [List.mem_singleton] at hp
        subst hp
        simp
  | requestWithHeaders inboxId subject payload headers =>
    simp only [step, request]
    have hsettle : (settlementsOf
        [.subscribe (inbox defaultInboxPrefix inboxId state.nextInbox) (toString state.nextSid),
         .publish subject (inbox defaultInboxPrefix inboxId state.nextInbox) payload (some headers)]).map
          Settlement.handle = [] := rfl
    rw [hsettle]
    simp only [List.map_append, List.map_nil, List.append_nil, List.map_cons]
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · rw [List.nodup_append]
      refine ⟨hprior_nodup, ?_, ?_⟩
      · rw [List.nodup_append]
        refine ⟨hpending_nodup, by simp, ?_⟩
        intro a ha b hb
        simp only [List.mem_singleton] at hb
        subst hb
        rcases List.mem_map.mp ha with ⟨q, hq, rfl⟩
        exact Nat.ne_of_lt (hpending_bound q hq)
      · intro a ha b hb
        rcases List.mem_append.mp hb with hb | hb
        · exact fun heq => hprior_pending a ha (by rw [heq]; exact hb)
        · simp only [List.mem_singleton] at hb
          subst hb
          exact Nat.ne_of_lt (hprior_bound a ha)
    · intro c hc
      exact Nat.lt_succ_of_lt (hprior_bound c hc)
    · intro c hc hcon
      rcases List.mem_append.mp hcon with hcon | hcon
      · exact hprior_pending c hc hcon
      · simp only [List.mem_singleton] at hcon
        subst hcon
        exact absurd (hprior_bound state.nextHandle hc) (by omega)
    · rw [List.nodup_append]
      refine ⟨hpending_nodup, by simp, ?_⟩
      intro a ha b hb
      simp only [List.mem_singleton] at hb
      subst hb
      rcases List.mem_map.mp ha with ⟨q, hq, rfl⟩
      exact Nat.ne_of_lt (hpending_bound q hq)
    · intro p hp
      rcases List.mem_append.mp hp with hp | hp
      · exact Nat.lt_succ_of_lt (hpending_bound p hp)
      · simp only [List.mem_singleton] at hp
        subst hp
        simp
  | respond msg =>
    simp only [step]
    cases h : state.findByInboxView msg.subject with
    | none =>
      simp only [respond, h, settlementsOf, List.filterMap_nil, List.map_nil,
        List.append_nil]
      refine ⟨?_, ?_, ?_, ?_, ?_⟩
      · rw [List.nodup_append]
        exact ⟨hprior_nodup, hpending_nodup, fun a ha b hb heq =>
          hprior_pending a ha (by rw [heq]; exact hb)⟩
      · intro c hc; exact hprior_bound c hc
      · intro c hc; exact hprior_pending c hc
      · exact hpending_nodup
      · exact hpending_bound
    | some pending =>
      simp only [respond, h]
      have hp : pending ∈ state.pending := mem_of_findByInboxView h
      have hsettle : (settlementsOf
          [.settle { handle := pending.handle, sid := pending.sid,
                     result := settledResult msg },
           .unsubscribe pending.sid]).map Settlement.handle = [pending.handle] := rfl
      rw [hsettle]
      refine ⟨?_, ?_, ?_, ?_, ?_⟩
      · rw [List.nodup_append]
        refine ⟨?_, filtered_map_nodup state.pending pending.handle hpending_nodup, ?_⟩
        · rw [List.nodup_append]
          refine ⟨hprior_nodup, by simp, ?_⟩
          intro a ha b hb
          simp only [List.mem_singleton] at hb
          subst hb
          exact fun heq => hprior_pending a ha (by rw [heq]; exact List.mem_map_of_mem hp)
        · intro a ha b hb heq
          rcases List.mem_append.mp ha with ha | ha
          · exact hprior_pending a ha
              (by rw [heq]; exact filtered_map_subset state.pending pending.handle hb)
          · simp only [List.mem_singleton] at ha
            subst ha
            exact handle_not_mem_filtered state.pending pending (heq.symm ▸ hb)
      · intro c hc
        rcases List.mem_append.mp hc with hc | hc
        · exact hprior_bound c hc
        · simp only [List.mem_singleton] at hc
          subst hc
          exact hpending_bound pending hp
      · intro c hc hcon
        rcases List.mem_append.mp hc with hc | hc
        · exact hprior_pending c hc (filtered_map_subset state.pending pending.handle hcon)
        · simp only [List.mem_singleton] at hc
          subst hc
          exact handle_not_mem_filtered state.pending pending hcon
      · exact filtered_map_nodup state.pending pending.handle hpending_nodup
      · exact filtered_bounds state.pending pending.handle state.nextHandle hpending_bound
  | timeout handle =>
    simp only [step]
    cases h : state.findByHandle handle with
    | none =>
      simp only [timeout, h, settlementsOf, List.filterMap_nil, List.map_nil,
        List.append_nil]
      refine ⟨?_, ?_, ?_, ?_, ?_⟩
      · rw [List.nodup_append]
        exact ⟨hprior_nodup, hpending_nodup, fun a ha b hb heq =>
          hprior_pending a ha (by rw [heq]; exact hb)⟩
      · intro c hc; exact hprior_bound c hc
      · intro c hc; exact hprior_pending c hc
      · exact hpending_nodup
      · exact hpending_bound
    | some pending =>
      simp only [timeout, h]
      have hp : pending ∈ state.pending := mem_of_findByHandle h
      have hsettle : (settlementsOf
          [.settle { handle := pending.handle, sid := pending.sid,
                     result := .error .timeout },
           .unsubscribe pending.sid]).map Settlement.handle = [pending.handle] := rfl
      rw [hsettle]
      refine ⟨?_, ?_, ?_, ?_, ?_⟩
      · rw [List.nodup_append]
        refine ⟨?_, filtered_map_nodup state.pending pending.handle hpending_nodup, ?_⟩
        · rw [List.nodup_append]
          refine ⟨hprior_nodup, by simp, ?_⟩
          intro a ha b hb
          simp only [List.mem_singleton] at hb
          subst hb
          exact fun heq => hprior_pending a ha (by rw [heq]; exact List.mem_map_of_mem hp)
        · intro a ha b hb heq
          rcases List.mem_append.mp ha with ha | ha
          · exact hprior_pending a ha
              (by rw [heq]; exact filtered_map_subset state.pending pending.handle hb)
          · simp only [List.mem_singleton] at ha
            subst ha
            exact handle_not_mem_filtered state.pending pending (heq.symm ▸ hb)
      · intro c hc
        rcases List.mem_append.mp hc with hc | hc
        · exact hprior_bound c hc
        · simp only [List.mem_singleton] at hc
          subst hc
          exact hpending_bound pending hp
      · intro c hc hcon
        rcases List.mem_append.mp hc with hc | hc
        · exact hprior_pending c hc (filtered_map_subset state.pending pending.handle hcon)
        · simp only [List.mem_singleton] at hc
          subst hc
          exact handle_not_mem_filtered state.pending pending hcon
      · exact filtered_map_nodup state.pending pending.handle hpending_nodup
      · exact filtered_bounds state.pending pending.handle state.nextHandle hpending_bound
  | close cause =>
    simp only [step, close]
    rw [close_settlement_handles]
    simp only [List.map_nil, List.append_nil]
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · rw [List.nodup_append]
      exact ⟨hprior_nodup, hpending_nodup, fun a ha b hb heq =>
        hprior_pending a ha (by rw [heq]; exact hb)⟩
    · intro c hc
      rcases List.mem_append.mp hc with hc | hc
      · exact hprior_bound c hc
      · rcases List.mem_map.mp hc with ⟨q, hq, rfl⟩
        exact hpending_bound q hq
    · intro c hc hcon
      exact List.not_mem_nil hcon
    · simp
    · intro p hp; simp at hp

/-- A whole trace keeps the settled and pending handles distinct, with every
settled handle below the next allocation and absent from the pending list. -/
private theorem run_union (state : State) (trace : List Event) (prior : List Nat)
    (hprior_nodup : prior.Nodup)
    (hprior_bound : ∀ c ∈ prior, c < state.nextHandle)
    (hprior_pending : ∀ c ∈ prior, c ∉ state.pending.map Pending.handle)
    (hpending_nodup : (state.pending.map Pending.handle).Nodup)
    (hpending_bound : ∀ pending ∈ state.pending, pending.handle < state.nextHandle) :
    ((prior ++ (settlementsOf (run state trace).2).map Settlement.handle) ++
      (run state trace).1.pending.map Pending.handle).Nodup := by
  induction trace generalizing state prior with
  | nil =>
    simp only [run, settlementsOf, List.filterMap_nil, List.map_nil, List.append_nil]
    exact List.nodup_append.mpr ⟨hprior_nodup, hpending_nodup, fun a ha b hb heq =>
      hprior_pending a ha (by rw [heq]; exact hb)⟩
  | cons event rest ih =>
    rcases step_union state event prior hprior_nodup hprior_bound hprior_pending
      hpending_nodup hpending_bound with ⟨h1, h2, h3, h4, h5⟩
    have hprior' : (prior ++ (settlementsOf (step state event).2).map Settlement.handle).Nodup :=
      (List.nodup_append.mp h1).1
    have hgoal := ih (step state event).1
      (prior ++ (settlementsOf (step state event).2).map Settlement.handle)
      hprior' h2 h3 h4 h5
    simpa only [run, settlementsOf_append, List.map_append, List.append_assoc] using hgoal

/-! ## The statements -/

/-- Each allocated handle occurs at most once among a trace's settlements.

A tracker whose pending instances have distinct handles, each below the next
handle it will allocate, can never settle the same instance twice: a settlement
removes the instance, a new instance's handle is fresh, and the counters only
move forward.  A tracker with no pending instance — the initial one — satisfies
both premises. -/
theorem request_settles_at_most_once (state : State) (trace : List Event)
    (hpending : (state.pending.map Pending.handle).Nodup)
    (hbound : ∀ pending ∈ state.pending, pending.handle < state.nextHandle) :
    ((settlementsOf (run state trace).2).map Settlement.handle).Nodup := by
  have h := run_union state trace [] (by simp) (by simp) (by simp) hpending hbound
  simp only [List.nil_append] at h
  exact (List.nodup_append.mp h).1

/-- An answer on an inbox with no pending instance settles nothing and leaves
the state as it was. -/
theorem late_response_is_discarded (state : State) (msg : Msg)
    (hlate : state.findByInboxView msg.subject = none) :
    respond state msg = (state, []) := by
  simp [respond, hlate]

/-- A deadline for a handle with no pending instance settles nothing and leaves
the state as it was. -/
theorem late_timeout_is_noop (state : State) (handle : Nat)
    (hlate : state.findByHandle handle = none) :
    timeout state handle = (state, []) := by
  simp [timeout, hlate]

/-- A status-503 answer settles exactly the matching instance, as
`noResponders`, and withdraws its inbox once. -/
theorem status503_settles_noResponders (state : State) (msg : Msg)
    (block : Headers.HeaderBlock)
    (hstatus : msg.headers = some block)
    (h503 : Headers.isNoResponders block = true)
    (pending : Pending) (hfind : state.findByInboxView msg.subject = some pending) :
    respond state msg =
      ({ state with pending := state.pending.filter (fun other => other.handle != pending.handle) },
       [.settle { handle := pending.handle, sid := pending.sid, result := .error .noResponders },
        .unsubscribe pending.sid]) := by
  simp [respond, hfind, settledResult, hstatus, h503]

/-- Closing settles every pending instance with the closing cause: one
settlement and one unsubscribe per instance, in request order, and no pending
instance remains. -/
theorem close_settles_every_pending_request (state : State) (cause : Option String) :
    (close state cause).1.pending = [] ∧
    (close state cause).2 =
      state.pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed cause) },
         .unsubscribe pending.sid]) := by
  simp [close]

/-- Each settlement carries exactly one unsubscribe of its own inbox: the
ordered unsubscribe list is the settlement list's subscription ids. -/
private theorem close_effects_pair (pending : List Pending) (cause : Option String) :
    unsubscribesOf (pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed cause) },
         .unsubscribe pending.sid])) =
      (settlementsOf (pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed cause) },
         .unsubscribe pending.sid]))).map Settlement.sid := by
  induction pending with
  | nil => rfl
  | cons pending rest ih =>
    rw [List.flatMap_cons, unsubscribesOf_append, settlementsOf_append, List.map_append]
    have hhead :
        unsubscribesOf
            [.settle { handle := pending.handle, sid := pending.sid,
                       result := .error (.closed cause) },
             .unsubscribe pending.sid] =
          (settlementsOf
            [.settle { handle := pending.handle, sid := pending.sid,
                       result := .error (.closed cause) },
             .unsubscribe pending.sid]).map Settlement.sid := by
      rfl
    rw [hhead, ih]

/-- One event's unsubscribes are exactly its settlements' sids. -/
private theorem step_unsubscribes (state : State) (event : Event) :
    unsubscribesOf (step state event).2 =
      (settlementsOf (step state event).2).map Settlement.sid := by
  cases event with
  | request inboxId subject payload =>
    simp [step, request, settlementsOf, unsubscribesOf]
  | requestWithHeaders inboxId subject payload headers =>
    simp [step, request, settlementsOf, unsubscribesOf]
  | respond msg =>
    cases h : state.findByInboxView msg.subject with
    | none => simp [step, respond, h, settlementsOf, unsubscribesOf]
    | some pending => simp [step, respond, h, settlementsOf, unsubscribesOf]
  | timeout handle =>
    cases h : state.findByHandle handle with
    | none => simp [step, timeout, h, settlementsOf, unsubscribesOf]
    | some pending => simp [step, timeout, h, settlementsOf, unsubscribesOf]
  | close cause => simp [step, close, close_effects_pair]

theorem settlement_unsubscribes_inbox_once (state : State) (trace : List Event) :
    unsubscribesOf (run state trace).2 =
      (settlementsOf (run state trace).2).map Settlement.sid := by
  induction trace generalizing state with
  | nil => rfl
  | cons event rest ih =>
    rw [run, unsubscribesOf_append, settlementsOf_append, List.map_append,
      step_unsubscribes state event, ih (step state event).1]

/-! ## Literal witnesses -/

/-- A tracker that has already allocated seven handles, so the two request
calls below return `7` and `8`; its inbox counter still starts at `0`. -/
private def witnessStart : State := { nextHandle := 7 }

/-- The tracker after beginning requests `7` and `8` on `jobs.run`. -/
private def twoPending : State :=
  (run witnessStart
    [.request "session42" "jobs.run" "work".toUTF8,
     .request "session42" "jobs.run" "work".toUTF8]).1

/-- The tracker after request `7` is answered on `INBOX.session42.0`. -/
private def settled7 : State :=
  (run witnessStart
    [.request "session42" "jobs.run" "work".toUTF8,
     .respond { subject := viewOfString "INBOX.session42.0",
                payload := viewOfString "done" }]).1

/-- The exact status-503 header block a no-responders answer carries. -/
private def noRespondersBlock : Headers.HeaderBlock :=
  { status := some { code := 503, description := viewOfString "No Responders" } }

/-- The exact bytes of that block parse to it. -/
example : (Headers.parseHeaders
      (viewOfString "NATS/1.0 503 No Responders\r\n\r\n")).toOption ==
    some noRespondersBlock := rfl

/-- The literal no-responders answer on request `7`'s inbox. -/
private def status503Msg : Msg :=
  { subject := viewOfString "INBOX.session42.0", headers := some noRespondersBlock }

/-- A trace that settles both instances has each handle at most once: the
answer for `7` and the deadline for `8`. -/
example :
    ((settlementsOf (run witnessStart
      [.request "session42" "jobs.run" "work".toUTF8,
       .request "session42" "jobs.run" "work".toUTF8,
       .respond { subject := viewOfString "INBOX.session42.0",
                  payload := viewOfString "done" },
       .timeout 8]).2).map Settlement.handle).Nodup :=
  request_settles_at_most_once witnessStart _ (by simp [witnessStart])
    (by simp [witnessStart])

/-- A second answer on request `7`'s settled inbox settles nothing. -/
example :
    respond settled7 { subject := viewOfString "INBOX.session42.0",
                       payload := viewOfString "late" } =
      (settled7, []) :=
  late_response_is_discarded settled7 _ (by decide)

/-- A second deadline for request `7`'s settled handle is a no-op. -/
example : timeout settled7 7 = (settled7, []) :=
  late_timeout_is_noop settled7 7 (by decide)

/-- The status-503 answer settles request `7` as `noResponders` and leaves
request `8` pending. -/
example :
    respond twoPending status503Msg =
      ({ twoPending with
         pending := twoPending.pending.filter (fun other => other.handle != 7) },
       [.settle { handle := 7, sid := "1", result := .error .noResponders },
        .unsubscribe "1"]) :=
  status503_settles_noResponders twoPending status503Msg noRespondersBlock rfl rfl
    { handle := 7, inbox := "INBOX.session42.0", sid := "1" } (by decide)

/-- Closing with both instances pending settles each with the closing cause. -/
example :
    (close twoPending (some "server EOF")).1.pending = [] ∧
    (close twoPending (some "server EOF")).2 =
      twoPending.pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed (some "server EOF")) },
         .unsubscribe pending.sid]) :=
  close_settles_every_pending_request twoPending (some "server EOF")

/-- A clean close settles each pending instance with `none`, which is what a
drain completion reports too. -/
example :
    (close twoPending none).1.pending = [] ∧
    (close twoPending none).2 =
      twoPending.pending.flatMap (fun pending =>
        [.settle { handle := pending.handle, sid := pending.sid,
                   result := .error (.closed none) },
         .unsubscribe pending.sid]) :=
  close_settles_every_pending_request twoPending none

/-- The timeout that settles `7` carries exactly one unsubscribe of its
inbox. -/
example :
    unsubscribesOf (run twoPending [.timeout 7, .close (some "server EOF")]).2 =
      (settlementsOf (run twoPending [.timeout 7, .close (some "server EOF")]).2).map
        Settlement.sid :=
  settlement_unsubscribes_inbox_once twoPending [.timeout 7, .close (some "server EOF")]

end Request
end Invariants
end Client
end Nats
