/-
  The service-side responder session.

  A `Service` routes an exact subject key to its handler.  `handlerFor` is the
  lookup, and `handlerFor_is_keyed` says a handler returned for a key owns that
  key, so routing cannot answer a subject with a handler that carries a
  different one.  Exact key lookup is the whole of the service's discovery
  story here: there is no wildcard matching and no server-side subscription.

  A `Request` is one inbound request: its caller-chosen id, the subject it
  arrived on, the reply subject when the caller asked for an answer, and its
  payload.  A `Pending` is an accepted request the session is holding.  It binds
  the request id, the reply subject, the payload, the handler that took it, and
  the proof that the handler's contract accepted that payload; a pending entry
  therefore cannot exist for a payload the handler would have refused.

  `State` is the session's own data: the lifecycle phase, the ids already
  accepted, and the accepted requests still waiting for completion.  The seen
  ids are what makes an id fresh at most once; the pending list is what a
  completion consumes.  The state also carries the invariant that pending ids
  are unique and already among the seen ids, so a fresh request id cannot name a
  duplicate outstanding request and a completion by id consumes exactly one
  entry.

  `Session.Input` is the linearized event the session reacts to: a request
  arriving, a completion naming one id, a drain, or an explicit close.  A
  completion is a pure scheduling event: the handler's response is already
  determined, and the event says when that response is emitted.  `Effect` is
  what the session asks of the world, in order: one publish to a stored reply
  subject, with the request id as local correlation metadata rather than an
  extra wire field, or the terminal close.  A refusal is returned in `Outcome`,
  not as an effect, so a refused input emits nothing.

  The request case of the transition is stated by
  `Session.request_adds_one_pending`.
-/
import Nats.Service.Handler

namespace Nats.Service

/-- A service: the handler each subject key routes to.

`handlerFor` is the lookup; `handlerFor_is_keyed` says the handler it returns
for a key carries that same key. -/
structure Service where
  /-- The handler a subject key routes to, when the service has one. -/
  handlerFor : String → Option Handler
  /-- A handler returned for a key owns that key. -/
  handlerFor_is_keyed : ∀ subject handler,
    handlerFor subject = some handler → handler.subject = subject

/-- One inbound request.

`reply` is the subject to answer on, present only when the caller asked for an
answer; a request without one cannot be answered. -/
structure Request where
  /-- The caller's request id. -/
  id : Nat
  /-- The subject the request arrived on. -/
  subject : String
  /-- The reply subject, when the caller asked for an answer. -/
  reply : Option String
  /-- The request payload. -/
  payload : Wire.Bytes

/-- An accepted request the session is holding until completion.

The record binds the request id, the reply subject, the payload, and the handler
that took it, together with the proof that the handler's contract accepted that
payload.  A completion emits the handler's response to this reply subject for
this id, so the correlation is carried by the record rather than recovered by a
lookup at completion time. -/
structure Pending where
  /-- The request id this entry answers. -/
  id : Nat
  /-- The subject the response is published to. -/
  reply : String
  /-- The request payload the response is computed from. -/
  payload : Wire.Bytes
  /-- The handler that accepted the request. -/
  handler : Handler
  /-- The handler's contract accepted this payload. -/
  accepted : handler.contract.accepts payload = true

namespace Session

/-- Where the session is in its life.

`open` accepts requests.  `draining` accepts none and keeps the accepted
requests until they complete.  `closed` is terminal. -/
inductive Phase where
  /-- Accepting requests. -/
  | open
  /-- Accepting none; waiting for the pending requests to complete. -/
  | draining
  /-- Terminal. -/
  | closed
  deriving Repr, DecidableEq

end Session

/-- Everything the session knows, as data.

`phase` is the lifecycle position; `seenIds` are the request ids already
accepted, so an id is accepted at most once; `pending` are the accepted requests
still waiting for completion, in acceptance order.

The state carries its own well-formedness.  Pending ids are unique, and every
pending id is already recorded as accepted.  Together those say a pending entry
is never one whose id could be accepted again, so freshness of an id is enough
to exclude a duplicate outstanding request, and filtering by id removes exactly
the selected pending entry.  Every transition preserves the invariant. -/
structure State where
  /-- Where the session is in its life. -/
  phase : Session.Phase := .open
  /-- The request ids already accepted. -/
  seenIds : List Nat := []
  /-- The accepted requests still waiting for completion, in acceptance order. -/
  pending : List Pending := []
  /-- Pending request ids are unique. -/
  pending_ids_nodup : (pending.map Pending.id).Nodup := by simp
  /-- Every pending request id is already recorded as accepted. -/
  pending_ids_seen : ∀ entry, entry ∈ pending → entry.id ∈ seenIds := by simp

namespace Session

/-- Why an input could not be carried out.

A refusal is returned in `Outcome`, so a refused input's effect list is empty.
The constructors name the condition that failed rather than restating a
message, so a caller can branch on the kind without matching text. -/
inductive Refusal where
  /-- The session's phase does not accept a new request. -/
  | phase
  /-- The request id was already accepted. -/
  | stale
  /-- The request has no reply subject. -/
  | noReply
  /-- No handler is registered at the request's subject. -/
  | unknownSubject
  /-- The handler's contract does not accept the request payload. -/
  | rejected
  /-- The session has accepted requests that have not completed. -/
  | outstanding
  deriving Repr, DecidableEq

/-- One linearized event the session reacts to.

`request` is a request arriving; `complete` names the request id whose response
is ready to emit, with the handler's response already determined; `drain` stops
acceptance and waits for the pending requests; `close` ends the session. -/
inductive Input where
  /-- A request arrived. -/
  | request (request : Request)
  /-- The response for this request id is ready to emit. -/
  | complete (id : Nat)
  /-- Stop accepting new requests and wait for the pending ones. -/
  | drain
  /-- End the session. -/
  | close

/-- What the session asks of the world after one input, in order.

`publish` sends one response to the reply subject stored with the request id;
`closed` reports that the session ended.  A refusal is not an effect: it is
returned in `Outcome` instead, so nothing is emitted for an input that could not
be carried out. -/
inductive Effect where
  /-- One response to a request's reply subject. -/
  | publish (requestId : Nat) (reply : String) (response : Wire.Bytes)
  /-- The session ended. -/
  | closed

/-- What one input produced: the state to keep, the effects to carry out, and
the refusal when the input could not be carried out. -/
structure Outcome where
  /-- The state to hand to the next input. -/
  state : State
  /-- The effects to carry out, in order. -/
  effects : List Effect := []
  /-- Why the input was refused, when it was. -/
  refusal : Option Refusal := none

/-- The session transition: one input against the service and the current
state.

A request is accepted only while the phase is `open`, with an id not already
accepted, a subject the service routes to a handler, a payload that handler's
contract accepts, and a reply subject.  Those conditions are checked in that
order, so a request that fails several of them is refused with the first one
reached: `phase`, `stale`, `unknownSubject`, `noReply`, then `rejected`.

A completion emits one response to the reply subject stored with that request
id and removes that id's pending entry; an id that is not pending is refused as
`stale` and emits nothing.  Removal filters by id, and `State` guarantees pending
ids are unique, so exactly the selected entry is removed and the state's
invariant is preserved.  In the `draining` phase the completion
that removes the last pending entry also ends the session, with `closed` after
the response in the effect list.  `closed` is terminal, so a completion there is
refused with `phase`.

A drain from `open` stops acceptance: with pending entries it moves to
`draining` and emits nothing, and with none it completes cleanly with `closed`.
A drain while already `draining` changes nothing when entries are still
pending, and closes cleanly with one `closed` effect when none are; one in
`closed` is refused with `phase`.

A close is refused as `outstanding` while any accepted request is still
pending, and otherwise ends the session with one `closed` effect.  A close in
`closed` is refused with `phase`: a terminal session carries out nothing. -/
def step (service : Service) (state : State) : Input → Outcome
  | .request request =>
    match state.phase with
    | .open =>
      if hseenAlready : request.id ∈ state.seenIds then
        { state, refusal := some .stale }
      else
        match service.handlerFor request.subject with
        | none => { state, refusal := some .unknownSubject }
        | some handler =>
          match request.reply with
          | none => { state, refusal := some .noReply }
          | some reply =>
            if haccepted : handler.contract.accepts request.payload = true then
              by
                have hnotPending : request.id ∉ state.pending.map Pending.id := by
                  intro hmem
                  obtain ⟨entry, hentry, hid⟩ := List.mem_map.1 hmem
                  exact hseenAlready (hid ▸ state.pending_ids_seen entry hentry)
                have hnodup : (state.pending.map Pending.id ++ [request.id]).Nodup := by
                  rw [List.nodup_append]
                  refine ⟨state.pending_ids_nodup, by simp, ?_⟩
                  intro a ha b hb
                  have hb' : b = request.id := List.mem_singleton.1 hb
                  subst hb'
                  intro hab
                  exact hnotPending (hab ▸ ha)
                have hseen : ∀ entry, entry ∈ state.pending ++
                    [{ id := request.id
                       reply := reply
                       payload := request.payload
                       handler := handler
                       accepted := haccepted }] →
                    entry.id ∈ state.seenIds ++ [request.id] := by
                  intro entry hentry
                  rcases List.mem_append.1 hentry with hentry | hentry
                  · exact List.mem_append_left _ (state.pending_ids_seen entry hentry)
                  · rw [List.mem_singleton.1 hentry]
                    exact List.mem_append_right _ (List.mem_singleton_self _)
                exact
                  { state :=
                      { state with
                          seenIds := state.seenIds ++ [request.id]
                          pending := state.pending ++
                            [{ id := request.id
                               reply := reply
                               payload := request.payload
                               handler := handler
                               accepted := haccepted }]
                          pending_ids_nodup := by
                            simpa [List.map_append] using hnodup
                          pending_ids_seen := hseen }
                    effects := []
                    refusal := none }
            else
              { state, refusal := some .rejected }
    | .draining => { state, refusal := some .phase }
    | .closed => { state, refusal := some .phase }
  | .complete id =>
    if state.phase = .closed then
      { state, refusal := some .phase }
    else
      match state.pending.find? (fun current => current.id == id) with
      | none => { state, refusal := some .stale }
      | some pending =>
        let remaining := state.pending.filter (fun current => current.id != id)
        have hnodup : (remaining.map Pending.id).Nodup := by
          have hfilter : (remaining.map Pending.id) =
              (state.pending.map Pending.id).filter (fun current => current != id) := by
            simp only [remaining]
            rw [List.filter_map]
            rfl
          rw [hfilter]
          exact List.Pairwise.filter (fun current => current != id)
            state.pending_ids_nodup
        have hseen : ∀ entry, entry ∈ remaining → entry.id ∈ state.seenIds := by
          intro entry hentry
          exact state.pending_ids_seen entry (List.mem_filter.1 hentry).1
        let response := Effect.publish pending.id pending.reply
          (pending.handler.respond pending.payload)
        if decide (state.phase = .draining) && remaining.isEmpty then
          { state := { state with
                        pending := remaining
                        phase := .closed
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := [response, .closed] }
        else
          { state := { state with
                        pending := remaining
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := [response] }
  | .drain =>
    match state.phase with
    | .open =>
      if state.pending.isEmpty then
        { state := { state with phase := .closed }, effects := [.closed] }
      else
        { state := { state with phase := .draining } }
    | .draining =>
      if state.pending.isEmpty then
        { state := { state with phase := .closed }, effects := [.closed] }
      else
        { state, effects := [], refusal := none }
    | .closed => { state, refusal := some .phase }
  | .close =>
    match state.phase with
    | .closed => { state, refusal := some .phase }
    | _ =>
      if state.pending.isEmpty then
        { state := { state with phase := .closed }, effects := [.closed] }
      else
        { state, refusal := some .outstanding }

end Session

/-- An accepted, reply-bearing request is retained as one pending entry, its id
is recorded so it cannot be accepted again, and nothing is emitted before the
completion that emits the response. -/
theorem Session.request_adds_one_pending
    (service : Service) (state : State) (request : Request)
    (handler : Handler) (reply : String)
    (hopen : state.phase = .open)
    (hfresh : request.id ∉ state.seenIds)
    (hlookup : service.handlerFor request.subject = some handler)
    (hreply : request.reply = some reply)
    (haccepted : handler.contract.accepts request.payload = true) :
    let outcome := Session.step service state (.request request)
    outcome.state.pending = state.pending ++
      [{ id := request.id, reply := reply, payload := request.payload,
         handler := handler, accepted := haccepted }] ∧
    outcome.state.seenIds = state.seenIds ++ [request.id] ∧
    outcome.effects = [] ∧
    outcome.refusal = none := by
  simp [Session.step, hopen, hfresh, hlookup, hreply, haccepted]

/-- The echo service: the exact subject key `"echo"` routes to `echoHandler`,
and no other subject has a handler. -/
def echoService : Service where
  handlerFor := fun subject =>
    if subject = "echo" then some echoHandler else none
  handlerFor_is_keyed := by
    intro subject handler hlookup
    by_cases hsubject : subject = "echo"
    · rw [hsubject] at hlookup ⊢
      rw [ite_eq_left rfl] at hlookup
      simp only [Option.some.injEq] at hlookup
      rw [← hlookup]
      rfl
    · rw [ite_eq_right hsubject] at hlookup
      cases hlookup

/-- One accepted request through the echo service.

A literal reply-bearing request to the keyed subject `"echo"` is retained as
exactly one pending entry binding its id, reply subject, payload and handler;
the id is recorded as seen, so it cannot be accepted again, and the request
itself emits no response and is not refused. -/
example :
    let service : Service := echoService
    let state : State := {}
    let request : Request :=
      { id := 7
        subject := "echo"
        reply := some "_INBOX.7"
        payload := "ping".toUTF8 }
    let outcome := Session.step service state (.request request)
    outcome.state.pending =
        [{ id := 7
           reply := "_INBOX.7"
           payload := "ping".toUTF8
           handler := echoHandler
           accepted := rfl }] ∧
      outcome.state.seenIds = [7] ∧
      outcome.effects = [] ∧
      outcome.refusal = none := by
  exact Session.request_adds_one_pending echoService {} _ echoHandler "_INBOX.7"
    rfl (by simp) (by simp [echoService]) rfl rfl

/-- The publishes among the session's effects, in order.

Each `publish` is retained as `(request id, reply subject, response)`; the
terminal `closed` marker carries no response and is dropped.  This is the
projection a caller reads the answers from: how many responses an input emitted,
and which ones, is a question about this list rather than about the shape of the
effect list. -/
def Session.publishes (effects : List Session.Effect) :
    List (Nat × String × Wire.Bytes) :=
  match effects with
  | [] => []
  | .publish requestId reply response :: rest =>
    (requestId, reply, response) :: Session.publishes rest
  | .closed :: rest => Session.publishes rest

/-- Completing one pending request emits exactly one response, to the reply
subject stored with that request and computed from its own payload, and
repeating the completion emits none. -/
theorem Session.complete_emits_exactly_once
    (service : Service) (state : State) (pending : Pending)
    (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending) :
    let completed := Session.step service state (.complete pending.id)
    Session.publishes completed.effects =
      [(pending.id, pending.reply,
        pending.handler.respond pending.payload)] ∧
    Session.publishes
      (Session.step service completed.state (.complete pending.id)).effects = [] := by
  have hnone : (state.pending.filter (fun current => current.id != pending.id)).find?
      (fun current => current.id == pending.id) = none := by
    rw [List.find?_filter, List.find?_eq_none]
    rintro current _ hcurrent
    simp only [beq_iff_eq, bne_iff_ne, decide_eq_true_eq] at hcurrent
    exact hcurrent.1 hcurrent.2
  have hclosed : ∀ (s : State) (id : Nat), s.phase = .closed →
      (Session.step service s (.complete id)).effects = [] := by
    intro s id hs
    simp [Session.step, hs]
  have hstale : ∀ (s : State) (id : Nat), s.phase ≠ .closed →
      s.pending.find? (fun current => current.id == id) = none →
      (Session.step service s (.complete id)).effects = [] := by
    intro s id hs hf
    simp [Session.step, hs, hf]
  constructor
  · simp only [Session.step, ite_eq_right hactive, hfind]
    split <;> rfl
  · have hkeptPending :
        (Session.step service state (.complete pending.id)).state.pending =
        state.pending.filter (fun current => current.id != pending.id) := by
      simp only [Session.step, ite_eq_right hactive, hfind]
      split <;> rfl
    have hkeptPhase :
        (Session.step service state (.complete pending.id)).state.phase = .closed ∨
        (Session.step service state (.complete pending.id)).state.phase = state.phase := by
      simp only [Session.step, ite_eq_right hactive, hfind]
      split
      · exact Or.inl rfl
      · exact Or.inr rfl
    rcases hkeptPhase with hclosedPhase | hunchanged
    · rw [hclosed _ _ hclosedPhase]
      rfl
    · rw [hstale _ _ (by rw [hunchanged]; exact hactive)
        (by rw [hkeptPending]; exact hnone)]
      rfl

/-- Two completions of one accepted request.

The state holds the pending entry for the accepted echo request at id 7, its
id recorded as seen; the pending id is unique and already among the seen ids,
so the state is well formed.  The first completion publishes exactly that
entry's response to its own reply subject, and repeating the completion
publishes nothing. -/
example :
    let state : State :=
      { seenIds := [7]
        pending :=
          [{ id := 7
             reply := "_INBOX.7"
             payload := "ping".toUTF8
             handler := echoHandler
             accepted := rfl }]
        pending_ids_nodup := by simp
        pending_ids_seen := by
          intro entry hentry
          simp only [List.mem_singleton] at hentry
          rw [hentry]
          simp }
    let completed := Session.step echoService state (.complete 7)
    Session.publishes completed.effects =
        [(7, "_INBOX.7", "ping".toUTF8)] ∧
      Session.publishes
        (Session.step echoService completed.state (.complete 7)).effects = [] := by
  dsimp only
  exact Session.complete_emits_exactly_once echoService _
    { id := 7
      reply := "_INBOX.7"
      payload := "ping".toUTF8
      handler := echoHandler
      accepted := rfl }
    (by simp) (by simp)

/-- A pending accepted request's computed response stands in its handler's
contract relation to that same request payload.

The pending record carries the handler that accepted the request and the proof
that the handler's contract accepts this payload, so the answer the completion
emits is the handler's answer to this request rather than a response token that
could have come from another request. -/
theorem Session.pending_response_satisfies_contract
    (pending : Pending) :
    pending.handler.contract.relates pending.payload
      (pending.handler.respond pending.payload) :=
  pending.handler.fulfills pending.payload pending.accepted

/-- An accepted echo pending record.

A `Pending` bound to the echo handler and the literal payload `"ping"`, with its
stored acceptance proved by `rfl` because the echo contract takes every payload.
The contract's relation for this stored payload is byte equality: the handler's
response to those bytes is those same bytes, so the record's response stands in
the relation to the payload it stored. -/
example :
    let pending : Pending :=
      { id := 7
        reply := "_INBOX.7"
        payload := "ping".toUTF8
        handler := echoHandler
        accepted := rfl }
    pending.handler.contract.relates pending.payload
        (pending.handler.respond pending.payload) ∧
      pending.handler.respond pending.payload = pending.payload := by
  refine ⟨Session.pending_response_satisfies_contract _, ?_⟩
  rfl

/-- A request with no reply subject produces no response.

Accepting a request requires a reply subject, so a reply-absent request never
reaches the accepted-pending branch and its input emits nothing: reading the
publishes out of its effects gives the empty list.  A responder must not invent
a destination. -/
theorem Session.request_without_reply_has_no_response
    (service : Service) (state : State) (request : Request)
    (hreply : request.reply = none) :
    Session.publishes
      (Session.step service state (.request request)).effects = [] := by
  have hnone : (Session.step service state (.request request)).effects = [] := by
    simp only [Session.step]
    split
    · split
      · rfl
      · split
        · rfl
        · rw [hreply]
    · rfl
    · rfl
  rw [hnone]
  rfl

/-- The same detector on a request that names no destination and on a control
that does.

A reply-absent echo request from the open empty state is refused and publishes
nothing.  A reply-bearing echo request accepted from that same open empty state
is not refused; completing its id publishes exactly its own
`(id, reply, response)` tuple.  The empty list above is therefore the absence of
a response for a request that named no destination, not a detector that never
fires. -/
example :
    let service : Service := echoService
    let state : State := {}
    let unanswered : Request :=
      { id := 11
        subject := "echo"
        reply := none
        payload := "ping".toUTF8 }
    let answered : Request :=
      { id := 12
        subject := "echo"
        reply := some "_INBOX.12"
        payload := "ping".toUTF8 }
    Session.publishes
        (Session.step service state (.request unanswered)).effects = [] ∧
      let accepted := Session.step service state (.request answered)
      accepted.refusal = none ∧
        Session.publishes
            (Session.step service accepted.state (.complete answered.id)).effects =
          [(answered.id, "_INBOX.12",
            echoHandler.respond answered.payload)] := by
  dsimp only
  refine ⟨?_, ?_, ?_⟩
  · exact Session.request_without_reply_has_no_response echoService _ _ rfl
  · simp [Session.step, echoService, echoHandler, echoContract]
  · simp [Session.step, Session.publishes, echoService, echoHandler, echoContract]

/-- A `find?` search is unchanged by filtering on a predicate the found element
satisfies.

The filter drops exactly the elements the predicate rejects, and the search
passes over an element only when that element fails its own predicate, so an
element that survives the filter stays the first match.  This is what lets a
completion select the same pending entry before and after another entry's id is
filtered out. -/
private theorem find?_filter_eq {α : Type} {l : List α} {p q : α → Bool} {a : α}
    (h : l.find? q = some a) (hp : p a = true) :
    (l.filter p).find? q = some a := by
  induction l with
  | nil => simp at h
  | cons x xs ih =>
    by_cases hqx : q x = true
    · have hx : (x :: xs).find? q = some x :=
        List.find?_cons_of_pos (p := q) (l := xs) (a := x) hqx
      rw [hx] at h
      cases h
      rw [List.filter_cons_of_pos hp, List.find?_cons_of_pos hqx]
    · have htail : xs.find? q = some a := by
        have hx : (x :: xs).find? q = xs.find? q :=
          List.find?_cons_of_neg (p := q) (l := xs) (a := x) hqx
        rw [hx] at h
        exact h
      have ih' := ih htail
      by_cases hpx : p x = true
      · rw [List.filter_cons_of_pos hpx, List.find?_cons_of_neg hqx]
        exact ih'
      · rw [List.filter_cons_of_neg hpx]
        exact ih'

/-- Two distinct pending requests completed one after the other each publish
their own stored response.

The first completion publishes exactly the first entry's
`(id, reply, response)` tuple, and completing the second entry from the
resulting state publishes exactly the second entry's tuple.  The selected id,
stored reply subject and stored handler and payload stay bound to their own
entry across the interleaving, so neither response can be attributed to the
other request. -/
theorem Session.interleaved_completions_do_not_cross_talk
    (service : Service) (state : State) (first second : Pending)
    (hactive : state.phase ≠ .closed)
    (hfirst : state.pending.find? (fun current => current.id == first.id) =
      some first)
    (hsecond : state.pending.find? (fun current => current.id == second.id) =
      some second)
    (hdistinct : first.id ≠ second.id) :
    Session.publishes
      (Session.step service state (.complete first.id)).effects =
        [(first.id, first.reply, first.handler.respond first.payload)] ∧
    Session.publishes
      (Session.step service
        (Session.step service state (.complete first.id)).state
        (.complete second.id)).effects =
        [(second.id, second.reply,
          second.handler.respond second.payload)] := by
  have hsecondMem : second ∈ state.pending := List.mem_of_find?_eq_some hsecond
  have hsurvives : (second.id != first.id) = true := by
    rw [bne_iff_ne]
    exact fun hid => hdistinct hid.symm
  have hsecondKept :
      second ∈ state.pending.filter (fun current => current.id != first.id) :=
    List.mem_filter.2 ⟨hsecondMem, hsurvives⟩
  have hkeptNonempty :
      (state.pending.filter (fun current => current.id != first.id)).isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact List.ne_nil_of_mem hsecondKept
  have hphaseAfterFirst :
      (Session.step service state (.complete first.id)).state.phase = state.phase := by
    simp [Session.step, hactive, hfirst, hkeptNonempty]
  have hpendingAfterFirst :
      (Session.step service state (.complete first.id)).state.pending =
        state.pending.filter (fun current => current.id != first.id) := by
    simp [Session.step, hactive, hfirst, hkeptNonempty]
  have hsecondKeptFind :
      (state.pending.filter (fun current => current.id != first.id)).find?
          (fun current => current.id == second.id) = some second :=
    find?_filter_eq hsecond hsurvives
  have hactiveAfterFirst :
      (Session.step service state (.complete first.id)).state.phase ≠ .closed := by
    rw [hphaseAfterFirst]
    exact hactive
  have hfindSecondAfterFirst :
      (Session.step service state (.complete first.id)).state.pending.find?
          (fun current => current.id == second.id) = some second := by
    rw [hpendingAfterFirst]
    exact hsecondKeptFind
  have completes_one :
      ∀ (s : State) (entry : Pending), s.phase ≠ .closed →
        s.pending.find? (fun current => current.id == entry.id) = some entry →
        Session.publishes (Session.step service s (.complete entry.id)).effects =
          [(entry.id, entry.reply, entry.handler.respond entry.payload)] := by
    intro s entry hs hfind
    simp only [Session.step, ite_eq_right hs, hfind]
    split <;> rfl
  exact ⟨completes_one state first hactive hfirst,
    completes_one _ second hactiveAfterFirst hfindSecondAfterFirst⟩

/-- Two accepted echo requests completed in the opposite order from acceptance.

The pending list holds the id-`9` request first and the id-`7` request second,
while the completions arrive `7` then `9`.  Both ids are among the seen ids and
the pending ids are unique, so the state is well formed.  Completing `7` first
publishes exactly that entry's own reply subject and response, and completing
`9` from the resulting state publishes exactly its own; the acceptance order
does not decide which answer a completion emits. -/
example :
    let state : State :=
      { seenIds := [9, 7]
        pending :=
          [{ id := 9
             reply := "_INBOX.9"
             payload := "pong".toUTF8
             handler := echoHandler
             accepted := rfl },
           { id := 7
             reply := "_INBOX.7"
             payload := "ping".toUTF8
             handler := echoHandler
             accepted := rfl }]
        pending_ids_nodup := by simp
        pending_ids_seen := by
          intro entry hentry
          simp at hentry
          rcases hentry with rfl | rfl <;> simp }
    let first : Pending :=
      { id := 7
        reply := "_INBOX.7"
        payload := "ping".toUTF8
        handler := echoHandler
        accepted := rfl }
    let second : Pending :=
      { id := 9
        reply := "_INBOX.9"
        payload := "pong".toUTF8
        handler := echoHandler
        accepted := rfl }
    Session.publishes
        (Session.step echoService state (.complete first.id)).effects =
          [(first.id, first.reply, first.handler.respond first.payload)] ∧
      Session.publishes
        (Session.step echoService
          (Session.step echoService state (.complete first.id)).state
          (.complete second.id)).effects =
          [(second.id, second.reply,
            second.handler.respond second.payload)] := by
  dsimp only
  exact Session.interleaved_completions_do_not_cross_talk echoService _
    { id := 7
      reply := "_INBOX.7"
      payload := "ping".toUTF8
      handler := echoHandler
      accepted := rfl }
    { id := 9
      reply := "_INBOX.9"
      payload := "pong".toUTF8
      handler := echoHandler
      accepted := rfl }
    (by decide) (by simp) (by simp) (by decide)

/-- Draining with accepted work outstanding stops acceptance and keeps that
work pending.

A drain from the open phase with at least one pending entry moves the session to
`draining`, leaves the pending list untouched, and emits no effect: the session
reports neither a response nor a close while accepted requests remain
outstanding. -/
theorem Session.drain_waits_for_outstanding
    (service : Service) (state : State)
    (hopen : state.phase = .open)
    (hpending : state.pending ≠ []) :
    let outcome := Session.step service state .drain
    outcome.state.phase = .draining ∧
    outcome.state.pending = state.pending ∧
    outcome.effects = [] := by
  have hempty : state.pending.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact hpending
  simp [Session.step, hopen, hempty]

/-- Draining an open session with one accepted echo request outstanding.

The state holds the pending entry for the echo request at id 7, with `7` among
the seen ids; the pending id is unique and already seen, so the state is well
formed.  A drain from the open phase moves the session to `draining`, leaves the
pending list holding that same entry, and emits no effect: no response and no
close while the accepted request is still outstanding. -/
example :
    let state : State :=
      { seenIds := [7]
        pending :=
          [{ id := 7
             reply := "_INBOX.7"
             payload := "ping".toUTF8
             handler := echoHandler
             accepted := rfl }]
        pending_ids_nodup := by simp
        pending_ids_seen := by
          intro entry hentry
          simp only [List.mem_singleton] at hentry
          rw [hentry]
          simp }
    let outcome := Session.step echoService state .drain
    outcome.state.phase = .draining ∧
      outcome.state.pending = state.pending ∧
      outcome.effects = [] := by
  dsimp only
  exact Session.drain_waits_for_outstanding echoService _ rfl (by simp)

/-- Completing the last pending request during a drain publishes its response
and then closes the session.

With exactly one accepted request still outstanding in the draining phase, the
completion emits the publish built from that entry's stored id, reply subject,
handler and payload, followed by the terminal `closed`, and the state moves to
`closed`: the final response is ordered before the close rather than after it. -/
theorem Session.drain_closes_after_last_completion
    (service : Service) (state : State) (pending : Pending)
    (hdraining : state.phase = .draining)
    (hone : state.pending = [pending]) :
    let outcome := Session.step service state (.complete pending.id)
    outcome.state.phase = .closed ∧
    outcome.effects =
      [.publish pending.id pending.reply
        (pending.handler.respond pending.payload), .closed] := by
  have hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending := by
    rw [hone]
    simp
  have hfilter : state.pending.filter (fun current => current.id != pending.id) = [] := by
    rw [hone]
    simp
  simp only [Session.step, hfind, hfilter, hdraining]
  exact ⟨rfl, rfl⟩

/-- Completing the last accepted echo request while draining.

The state is literally in the `draining` phase, holding exactly the pending echo
entry at id 7, with `7` among the seen ids; the pending id is unique and already
seen, so the state is well formed.  Completing that id emits its own publish
first and the terminal `closed` second, and the session ends `closed`: the last
response is reported before the close. -/
example :
    let state : State :=
      { phase := .draining
        seenIds := [7]
        pending :=
          [{ id := 7
             reply := "_INBOX.7"
             payload := "ping".toUTF8
             handler := echoHandler
             accepted := rfl }]
        pending_ids_nodup := by simp
        pending_ids_seen := by
          intro entry hentry
          simp only [List.mem_singleton] at hentry
          rw [hentry]
          simp }
    let outcome := Session.step echoService state (.complete 7)
    outcome.state.phase = .closed ∧
      outcome.effects =
        [.publish 7 "_INBOX.7" "ping".toUTF8, .closed] := by
  dsimp only
  exact Session.drain_closes_after_last_completion echoService _
    { id := 7
      reply := "_INBOX.7"
      payload := "ping".toUTF8
      handler := echoHandler
      accepted := rfl }
    rfl (by simp)

/-- An explicit close with accepted work outstanding is refused.

While the session is not already `closed` and at least one accepted request is
still pending, a close leaves the state untouched, emits no effect, and returns
the `outstanding` refusal: the pending entry stays available for completion
rather than being discarded or answered by the close. -/
theorem Session.close_refuses_while_pending
    (service : Service) (state : State)
    (hactive : state.phase ≠ .closed)
    (hpending : state.pending ≠ []) :
    let outcome := Session.step service state .close
    outcome.state = state ∧ outcome.effects = [] ∧
    outcome.refusal = some .outstanding := by
  have hempty : state.pending.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact hpending
  cases hphase : state.phase with
  | closed => exact absurd hphase hactive
  | «open» => simp [Session.step, hphase, hempty]
  | draining => simp [Session.step, hphase, hempty]

/-- An explicit close with one accepted echo request outstanding.

The open state holds the pending entry for the echo request at id 7, with `7`
among the seen ids; the pending id is unique and already seen, so the state is
well formed.  Closing it is refused with the typed `outstanding` refusal, emits
no effect, and leaves the state literally unchanged: the close neither discards
the accepted entry nor answers it. -/
example :
    let state : State :=
      { seenIds := [7]
        pending :=
          [{ id := 7
             reply := "_INBOX.7"
             payload := "ping".toUTF8
             handler := echoHandler
             accepted := rfl }]
        pending_ids_nodup := by simp
        pending_ids_seen := by
          intro entry hentry
          simp only [List.mem_singleton] at hentry
          rw [hentry]
          simp }
    let outcome := Session.step echoService state .close
    outcome.state = state ∧ outcome.effects = [] ∧
      outcome.refusal = some .outstanding := by
  dsimp only
  exact Session.close_refuses_while_pending echoService _ (by simp) (by simp)

/-- An explicit close with no accepted work outstanding completes cleanly.

While the session is `open` and no accepted request is pending, a close moves
the session to `closed` and emits exactly the single terminal `closed` effect,
with no refusal: the lifecycle's terminal case is reachable once nothing
remains to be answered. -/
theorem Session.close_completes_when_empty
    (service : Service) (state : State)
    (hopen : state.phase = .open)
    (hempty : state.pending = []) :
    let outcome := Session.step service state .close
    outcome.state.phase = .closed ∧
    outcome.effects = [.closed] ∧ outcome.refusal = none := by
  simp [Session.step, hopen, hempty]

/-- An explicit close of the default, empty, open session.

The state is the literal default `State := {}`, whose phase is `open` and whose
pending list is empty.  Closing it moves the phase to `closed`, emits exactly
the one terminal `closed` effect, and reports no refusal: all three outcomes
hold for the state a session starts in. -/
example :
    let service : Service := echoService
    let state : State := {}
    let outcome := Session.step service state .close
    outcome.state.phase = .closed ∧
      outcome.effects = [.closed] ∧ outcome.refusal = none := by
  dsimp only
  exact Session.close_completes_when_empty echoService {} rfl rfl

/-- A session that is not open refuses a new request.

In the `draining` and `closed` phases a request is refused with the typed
`phase` refusal and publishes nothing: the drain and close fences hold at the
request boundary, not merely in the phase name, so a request cannot slip a
response past a session that has stopped accepting them. -/
theorem Session.nonopen_refuses_new_request
    (service : Service) (state : State) (request : Request)
    (hphase : state.phase ≠ .open) :
    let outcome := Session.step service state (.request request)
    Session.publishes outcome.effects = [] ∧
    outcome.refusal = some .phase := by
  cases hstate : state.phase with
  | «open» => exact absurd hstate hphase
  | draining => simp [Session.step, hstate, Session.publishes]
  | closed => simp [Session.step, hstate, Session.publishes]

/-- The same literal echo request against a draining session, a closed one, and
an open control.

The request asks the keyed subject `"echo"` for an answer on `"_INBOX.7"`.  In
the `draining` phase and again in the `closed` phase the session publishes
nothing and returns the typed `phase` refusal.  The control sends that same
request to an `open` session: it is accepted with no refusal, and completing it
publishes exactly its own `(id, reply, response)` tuple, so the empty publish
lists above are the phase fence rather than a request the service could never
answer. -/
example :
    let service : Service := echoService
    let request : Request :=
      { id := 7
        subject := "echo"
        reply := some "_INBOX.7"
        payload := "ping".toUTF8 }
    let draining : State := { phase := .draining }
    let closed : State := { phase := .closed }
    let accepting : State := {}
    Session.publishes (Session.step service draining (.request request)).effects = [] ∧
      (Session.step service draining (.request request)).refusal = some .phase ∧
      Session.publishes (Session.step service closed (.request request)).effects = [] ∧
      (Session.step service closed (.request request)).refusal = some .phase ∧
      (Session.step service accepting (.request request)).refusal = none ∧
      Session.publishes
          (Session.step service
            (Session.step service accepting (.request request)).state
            (.complete request.id)).effects =
        [(request.id, "_INBOX.7", echoHandler.respond request.payload)] := by
  dsimp only
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [Session.step, Session.publishes]
  · simp [Session.step]
  · simp [Session.step, Session.publishes]
  · simp [Session.step]
  · simp [Session.step, echoService, echoHandler, echoContract]
  · simp [Session.step, Session.publishes, echoService, echoHandler, echoContract]

end Nats.Service
