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
  arriving, a completion naming one id together with the answer bytes the
  handler returned, a drain, or an explicit close.  A completion is a pure
  scheduling event: the handler's work has already run, and the event says which
  request is being answered and what bytes to publish for it.  A completion
  carrying `none` says the handler produced no answer, so the entry is released
  without a publish.  `Effect` is what the session asks of the world, in order:
  one publish to a stored reply subject, with the request id as local
  correlation metadata rather than an extra wire field, or the terminal close.
  A refusal is returned in `Outcome`, not as an effect, so a refused input emits
  nothing.

  The request case of the transition is stated by
  `Session.request_adds_one_pending`, which also names the exact pending entry
  the accepted input scheduled, and the completion case by
  `Session.completionPublishes`.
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
payload.  A completion names this id and supplies the bytes the handler returned
for this payload, so the correlation is carried by the record rather than
recovered by a lookup at completion time. -/
structure Pending where
  /-- The request id this entry answers. -/
  id : Nat
  /-- The subject the response is published to. -/
  reply : String
  /-- The request payload the handler's answer is computed for. -/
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

`request` is a request arriving; `complete` names the request id whose handler
work has finished and the bytes that answer it, with `none` when the handler
produced no answer and the entry is only released; `drain` stops acceptance and
waits for the pending requests; `close` ends the session. -/
inductive Input where
  /-- A request arrived. -/
  | request (request : Request)
  /-- The handler's work for this request id finished; these bytes answer it,
  or `none` releases it without an answer. -/
  | complete (id : Nat) (response : Option Wire.Bytes)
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
  /-- The pending entry this input scheduled, when it accepted a request: the
  exact entry the eventual completion consumes. -/
  scheduled : Option Pending := none
  /-- Why the input was refused, when it was. -/
  refusal : Option Refusal := none

/-- The session transition: one input against the service and the current
state.

A request is accepted only while the phase is `open`, with an id not already
accepted, a subject the service routes to a handler, a payload that handler's
contract accepts, and a reply subject.  Those conditions are checked in that
order, so a request that fails several of them is refused with the first one
reached: `phase`, `stale`, `unknownSubject`, `noReply`, then `rejected`.

A request that is accepted stores its pending entry and reports that exact
entry as `Outcome.scheduled`; a refused request schedules nothing.

A completion publishes the supplied response bytes to the reply subject stored
with that request id and removes that id's pending entry; a completion carrying
`none` removes that entry and publishes nothing.  An id that is not pending is
refused as `stale` and emits nothing.  Removal filters by id, and `State`
guarantees pending ids are unique, so exactly the selected entry is removed and
the state's invariant is preserved.  In the `draining` phase the completion that
removes the last pending entry also ends the session, with `closed` after any
response in the effect list.  `closed` is terminal, so a completion there is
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
              let entry : Pending :=
                { id := request.id
                  reply := reply
                  payload := request.payload
                  handler := handler
                  accepted := haccepted }
              have hnotPending : request.id ∉ state.pending.map Pending.id := by
                intro hmem
                obtain ⟨current, hcurrent, hid⟩ := List.mem_map.1 hmem
                exact hseenAlready (hid ▸ state.pending_ids_seen current hcurrent)
              have hnodup : ((state.pending ++ [entry]).map Pending.id).Nodup := by
                rw [List.map_append]
                rw [List.nodup_append]
                refine ⟨state.pending_ids_nodup, by simp [entry], ?_⟩
                intro a ha b hb
                have hb' : b = request.id := by simpa [entry] using hb
                subst hb'
                intro hab
                exact hnotPending (hab ▸ ha)
              have hseen : ∀ current, current ∈ state.pending ++ [entry] →
                  current.id ∈ state.seenIds ++ [request.id] := by
                intro current hcurrent
                rcases List.mem_append.1 hcurrent with hmem | hone
                · exact List.mem_append_left _ (state.pending_ids_seen current hmem)
                · rw [List.mem_singleton.1 hone]
                  exact List.mem_append_right _ (List.mem_singleton_self _)
              { state :=
                  { state with
                      seenIds := state.seenIds ++ [request.id]
                      pending := state.pending ++ [entry]
                      pending_ids_nodup := hnodup
                      pending_ids_seen := hseen }
                effects := []
                scheduled := some entry
                refusal := none }
            else
              { state, refusal := some .rejected }
    | .draining => { state, refusal := some .phase }
    | .closed => { state, refusal := some .phase }
  | .complete id response =>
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
        let published : List Effect :=
          match response with
          | some bytes => [.publish pending.id pending.reply bytes]
          | none => []
        if decide (state.phase = .draining) && remaining.isEmpty then
          { state := { state with
                        pending := remaining
                        phase := .closed
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := published ++ [.closed] }
        else
          { state := { state with
                        pending := remaining
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := published }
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
is recorded so it cannot be accepted again, the exact entry is reported as the
input's `scheduled` request, and nothing is emitted before the completion that
supplies the answer. -/
theorem Session.request_adds_one_pending
    (service : Service) (state : State) (request : Request)
    (handler : Handler) (reply : String)
    (hopen : state.phase = .open)
    (hfresh : request.id ∉ state.seenIds)
    (hlookup : service.handlerFor request.subject = some handler)
    (hreply : request.reply = some reply)
    (haccepted : handler.contract.accepts request.payload = true) :
    let entry : Pending :=
      { id := request.id, reply := reply, payload := request.payload,
        handler := handler, accepted := haccepted }
    let outcome := Session.step service state (.request request)
    outcome.state.pending = state.pending ++ [entry] ∧
    outcome.scheduled = some entry ∧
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
exactly one pending entry binding its id, reply subject, payload and handler,
and that same entry is reported as the input's `scheduled` request; the id is
recorded as seen, so it cannot be accepted again, and the request itself emits
no response and is not refused. -/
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
      outcome.scheduled =
        some { id := 7
               reply := "_INBOX.7"
               payload := "ping".toUTF8
               handler := echoHandler
               accepted := rfl } ∧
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

/-- What one completion publishes and which entry it consumes.

A completion of a pending request supplies the bytes that answer it: those bytes
are published once, to the reply subject stored with that request, and the
request's pending entry is removed.  A completion carrying `none` publishes
nothing and still removes the entry.  The reply subject and the published bytes
come from the same pending entry and the same input, so neither can be
attributed to a different request. -/
theorem Session.completionPublishes
    (service : Service) (state : State) (pending : Pending)
    (response : Option Wire.Bytes)
    (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending) :
    let completed := Session.step service state (.complete pending.id response)
    Session.publishes completed.effects =
        (match response with
         | some bytes => [(pending.id, pending.reply, bytes)]
         | none => []) ∧
      completed.state.pending =
        state.pending.filter (fun current => current.id != pending.id) := by
  simp only [Session.step, ite_eq_right hactive, hfind]
  cases response with
  | none => split <;> simp [Session.publishes]
  | some bytes => split <;> simp [Session.publishes]

/-- Completing one pending request publishes the supplied answer once, to the
reply subject stored with that request, and repeating the completion publishes
nothing.

The bytes are the ones the completion carries: a handler that produced no
answer supplies `none`, and the entry is released without a publish. -/
theorem Session.complete_emits_exactly_once
    (service : Service) (state : State) (pending : Pending)
    (response : Option Wire.Bytes)
    (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending) :
    let completed := Session.step service state (.complete pending.id response)
    Session.publishes completed.effects =
        (match response with
         | some bytes => [(pending.id, pending.reply, bytes)]
         | none => []) ∧
    Session.publishes
      (Session.step service completed.state (.complete pending.id response)).effects = [] := by
  have hnone : (state.pending.filter (fun current => current.id != pending.id)).find?
      (fun current => current.id == pending.id) = none := by
    rw [List.find?_filter, List.find?_eq_none]
    rintro current _ hcurrent
    simp only [beq_iff_eq, bne_iff_ne, decide_eq_true_eq] at hcurrent
    exact hcurrent.1 hcurrent.2
  have hclosed : ∀ (s : State) (id : Nat), s.phase = .closed →
      (Session.step service s (.complete id response)).effects = [] := by
    intro s id hs
    simp [Session.step, hs]
  have hstale : ∀ (s : State) (id : Nat), s.phase ≠ .closed →
      s.pending.find? (fun current => current.id == id) = none →
      (Session.step service s (.complete id response)).effects = [] := by
    intro s id hs hf
    simp [Session.step, hs, hf]
  obtain ⟨hpublished, hremaining⟩ :=
    Session.completionPublishes service state pending response hactive hfind
  refine ⟨hpublished, ?_⟩
  have hkeptPending :
      (Session.step service state (.complete pending.id response)).state.pending =
      state.pending.filter (fun current => current.id != pending.id) := hremaining
  have hkeptPhase :
      (Session.step service state (.complete pending.id response)).state.phase = .closed ∨
      (Session.step service state (.complete pending.id response)).state.phase = state.phase := by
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
so the state is well formed.  The first completion publishes the supplied
answer bytes to that entry's own reply subject, and repeating the completion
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
    let completed := Session.step echoService state (.complete 7 (some "ping".toUTF8))
    Session.publishes completed.effects =
        [(7, "_INBOX.7", "ping".toUTF8)] ∧
      Session.publishes
        (Session.step echoService completed.state
          (.complete 7 (some "ping".toUTF8))).effects = [] := by
  dsimp only
  exact Session.complete_emits_exactly_once echoService _
    { id := 7
      reply := "_INBOX.7"
      payload := "ping".toUTF8
      handler := echoHandler
      accepted := rfl }
    (some "ping".toUTF8) (by simp) (by simp)

/-- Complete the accepted request `pending` with the answer its handler returned
for it.

The answer's bytes are exactly what the session publishes for that entry, and
the answer's own proof is what ties them to that entry's contract; the session
runs no handler work itself. -/
def Session.completeWith (service : Service) (state : State) (pending : Pending)
    (answer : Answer pending.handler.contract pending.payload) : Outcome :=
  Session.step service state (.complete pending.id (some answer.bytes))

/-- Completing an accepted request with its handler's answer publishes exactly
that answer's bytes on that pending entry's reply subject, those bytes stand in
the contract of that same pending entry, and the entry is consumed.

The published bytes and the relation are the same `Answer`'s: the entry's own
handler, payload and acceptance proof are what the answer's type is built from,
so the bytes published for a request are the bytes its own contract relates to
its own payload. -/
theorem Session.completeWith_publishes
    (service : Service) (state : State) (pending : Pending)
    (answer : Answer pending.handler.contract pending.payload)
    (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending) :
    let completed := Session.completeWith service state pending answer
    Session.publishes completed.effects =
        [(pending.id, pending.reply, answer.bytes)] ∧
      pending.handler.contract.relates pending.payload answer.bytes ∧
      pending ∉ completed.state.pending := by
  have hcompleted :=
    Session.completionPublishes service state pending (some answer.bytes) hactive hfind
  refine ⟨hcompleted.1, answer.satisfies, ?_⟩
  have hremaining :
      (Session.completeWith service state pending answer).state.pending =
        state.pending.filter (fun current => current.id != pending.id) :=
    hcompleted.2
  intro hmem
  rw [hremaining] at hmem
  have hrejected := (List.mem_filter.1 hmem).2
  rw [bne_iff_ne] at hrejected
  exact hrejected rfl

/-- The end-to-end echo witness: the accepted echo request completed with the
echo handler's answer publishes exactly that answer's bytes for that same
pending entry.

The state holds literally the id-`7` pending entry with reply `_INBOX.7` and
payload `"ping"`, its id recorded as seen and the pending id unique, so the
entry is well formed.  The answer is the echo handler's for the stored payload:
its bytes are that payload.  All three parts of `completeWith_publishes` hold at
this entry: those bytes are published once to that entry's own reply subject,
they stand in that entry's own contract relation to its stored payload, and the
entry is removed. -/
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
    let pending : Pending :=
      { id := 7
        reply := "_INBOX.7"
        payload := "ping".toUTF8
        handler := echoHandler
        accepted := rfl }
    let answer : Answer pending.handler.contract pending.payload :=
      ⟨"ping".toUTF8, rfl⟩
    Session.publishes
        (Session.completeWith echoService state pending answer).effects =
        [(7, "_INBOX.7", "ping".toUTF8)] ∧
      pending.handler.contract.relates pending.payload answer.bytes ∧
      pending ∉
        (Session.completeWith echoService state pending answer).state.pending := by
  dsimp only
  exact Session.completeWith_publishes echoService _ _ _ (by simp) (by simp)

/-- A completion that carries no answer releases the pending entry without
publishing anything: the handler produced no bytes for it, so nothing reaches
the stored reply subject and the entry is not left behind. -/
theorem Session.no_answer_completion_publishes_nothing
    (service : Service) (state : State) (pending : Pending)
    (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending) :
    let completed := Session.step service state (.complete pending.id none)
    Session.publishes completed.effects = [] ∧
      pending ∉ completed.state.pending := by
  have hcompleted :=
    Session.completionPublishes service state pending none hactive hfind
  refine ⟨hcompleted.1, ?_⟩
  intro hmem
  rw [hcompleted.2] at hmem
  have hrejected := (List.mem_filter.1 hmem).2
  rw [bne_iff_ne] at hrejected
  exact hrejected rfl

/-- The no-answer witness: the accepted echo request completed with `none`
publishes nothing.

The same literal id-`7` pending entry as the supplied-answer witness above is
completed without an answer.  Both parts of
`no_answer_completion_publishes_nothing` hold at this entry: its publish list is
empty and the entry is removed.  The absence is the completion's own: the
witness above runs the same `Session.publishes` detector on the same entry with
an answer and reads a tuple out of it. -/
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
    let pending : Pending :=
      { id := 7
        reply := "_INBOX.7"
        payload := "ping".toUTF8
        handler := echoHandler
        accepted := rfl }
    Session.publishes
        (Session.step echoService state (.complete pending.id none)).effects = [] ∧
      pending ∉
        (Session.step echoService state (.complete pending.id none)).state.pending := by
  dsimp only
  exact Session.no_answer_completion_publishes_nothing echoService _
    { id := 7
      reply := "_INBOX.7"
      payload := "ping".toUTF8
      handler := echoHandler
      accepted := rfl }
    (by simp) (by simp)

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
is not refused; completing its id with answer bytes publishes exactly its own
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
            (Session.step service accepted.state
              (.complete answered.id (some answered.payload))).effects =
          [(answered.id, "_INBOX.12", answered.payload)] := by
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
their own supplied response.

The first completion publishes exactly the first entry's `(id, reply, bytes)`
tuple, and completing the second entry from the resulting state publishes
exactly the second entry's tuple.  The selected id, stored reply subject and
supplied bytes stay bound to their own entry across the interleaving, so
neither response can be attributed to the other request. -/
theorem Session.interleaved_completions_do_not_cross_talk
    (service : Service) (state : State) (first second : Pending)
    (firstResponse secondResponse : Wire.Bytes)
    (hactive : state.phase ≠ .closed)
    (hfirst : state.pending.find? (fun current => current.id == first.id) =
      some first)
    (hsecond : state.pending.find? (fun current => current.id == second.id) =
      some second)
    (hdistinct : first.id ≠ second.id) :
    Session.publishes
      (Session.step service state
        (.complete first.id (some firstResponse))).effects =
        [(first.id, first.reply, firstResponse)] ∧
    Session.publishes
      (Session.step service
        (Session.step service state (.complete first.id (some firstResponse))).state
        (.complete second.id (some secondResponse))).effects =
        [(second.id, second.reply, secondResponse)] := by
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
      (Session.step service state
        (.complete first.id (some firstResponse))).state.phase = state.phase := by
    simp [Session.step, hactive, hfirst, hkeptNonempty]
  have hpendingAfterFirst :
      (Session.step service state
        (.complete first.id (some firstResponse))).state.pending =
        state.pending.filter (fun current => current.id != first.id) := by
    simp [Session.step, hactive, hfirst, hkeptNonempty]
  have hsecondKeptFind :
      (state.pending.filter (fun current => current.id != first.id)).find?
          (fun current => current.id == second.id) = some second :=
    find?_filter_eq hsecond hsurvives
  have hactiveAfterFirst :
      (Session.step service state
        (.complete first.id (some firstResponse))).state.phase ≠ .closed := by
    rw [hphaseAfterFirst]
    exact hactive
  have hfindSecondAfterFirst :
      (Session.step service state
        (.complete first.id (some firstResponse))).state.pending.find?
          (fun current => current.id == second.id) = some second := by
    rw [hpendingAfterFirst]
    exact hsecondKeptFind
  have completes_one :
      ∀ (s : State) (entry : Pending) (response : Wire.Bytes), s.phase ≠ .closed →
        s.pending.find? (fun current => current.id == entry.id) = some entry →
        Session.publishes
          (Session.step service s (.complete entry.id (some response))).effects =
          [(entry.id, entry.reply, response)] := by
    intro s entry response hs hfind
    exact (Session.completionPublishes service s entry (some response) hs hfind).1
  exact ⟨completes_one state first firstResponse hactive hfirst,
    completes_one _ second secondResponse hactiveAfterFirst hfindSecondAfterFirst⟩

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
        (Session.step echoService state
          (.complete first.id (some "ping".toUTF8))).effects =
          [(first.id, first.reply, "ping".toUTF8)] ∧
      Session.publishes
        (Session.step echoService
          (Session.step echoService state
            (.complete first.id (some "ping".toUTF8))).state
          (.complete second.id (some "pong".toUTF8))).effects =
          [(second.id, second.reply, "pong".toUTF8)] := by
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
    "ping".toUTF8 "pong".toUTF8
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

/-- Completing the last pending request during a drain publishes its supplied
answer and then closes the session.

With exactly one accepted request still outstanding in the draining phase, the
completion emits the publish built from that entry's stored id and reply
subject and the supplied bytes, followed by the terminal `closed`, and the state
moves to `closed`: the final response is ordered before the close rather than
after it.  A completion carrying `none` emits only the close. -/
theorem Session.drain_closes_after_last_completion
    (service : Service) (state : State) (pending : Pending)
    (response : Option Wire.Bytes)
    (hdraining : state.phase = .draining)
    (hone : state.pending = [pending]) :
    let outcome := Session.step service state (.complete pending.id response)
    outcome.state.phase = .closed ∧
    outcome.effects =
      (match response with
       | some bytes => [.publish pending.id pending.reply bytes]
       | none => []) ++ [.closed] := by
  have hfind : state.pending.find? (fun current => current.id == pending.id) =
      some pending := by
    rw [hone]
    simp
  have hfilter : state.pending.filter (fun current => current.id != pending.id) = [] := by
    rw [hone]
    simp
  simp only [Session.step, hfind, hfilter, hdraining]
  cases response <;> exact ⟨rfl, rfl⟩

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
    let outcome := Session.step echoService state (.complete 7 (some "ping".toUTF8))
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
    (some "ping".toUTF8) rfl (by simp)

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
with answer bytes publishes exactly its own `(id, reply, bytes)` tuple, so the
empty publish lists above are the phase fence rather than a request the service
could never answer. -/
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
            (.complete request.id (some request.payload))).effects =
        [(request.id, "_INBOX.7", request.payload)] := by
  dsimp only
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [Session.step, Session.publishes]
  · simp [Session.step]
  · simp [Session.step, Session.publishes]
  · simp [Session.step]
  · simp [Session.step, echoService, echoHandler, echoContract]
  · simp [Session.step, Session.publishes, echoService, echoHandler, echoContract]

end Nats.Service

namespace Nats.Service.Wildcard

/-- One inbound request: its caller-chosen id, the subject it actually arrived
on, the optional reply subject the caller named, and its payload. -/
structure Request where
  id : Nat
  subject : String
  reply : Option String
  payload : Wire.Bytes

/-- An accepted request the handler is holding: the request's id, subject,
optional reply subject and payload, the handler that delivered it, and the
proofs that the handler's pattern matches the subject, that its reply policy
permits the reply, and that its contract accepts the actual subject and
payload. -/
structure Pending where
  id : Nat
  subject : String
  reply : Option String
  payload : Wire.Bytes
  handler : Handler
  subject_matches : subjectMatches handler.subject subject
  reply_policy_accepted : ReplyPolicy.permits handler.replyPolicy reply = true
  accepted : handler.contract.accepts subject payload = true

/-- The events the wildcard session reacts to, indexed by the service whose
handler list can deliver a request: a request carrying the handler that
delivered it and the proof that the handler is in that service's list, a
completion naming one id, a drain, or an explicit close. The non-request events
keep the session lifecycle shape. -/
inductive Input (service : Service) where
  | request (request : Request) (handler : Handler) (hmember : handler ∈ service.handlers)
  | complete (id : Nat)
  | drain
  | close

/-- The example request: id 7 on `orders.created`, with reply subject
`_INBOX.7`. -/
private def ordersCreatedRequest (payload : Wire.Bytes) : Request where
  id := 7
  subject := "orders.created"
  reply := some "_INBOX.7"
  payload := payload

/-- The example request event, delivered by the wildcard handler. -/
private def ordersCreatedInput (payload : Wire.Bytes) :
    Input (Service.ofHandlers [wildcardLike]) :=
  .request (ordersCreatedRequest payload) wildcardLike (by simp [Service.ofHandlers])

/-- A pending entry for the example request: the wildcard handler matched
`orders.created`, its reply-bearing-only policy permits `_INBOX.7`, and the
echo contract accepts that subject and the payload. -/
private def ordersCreatedPending (payload : Wire.Bytes) : Pending where
  id := 7
  subject := "orders.created"
  reply := some "_INBOX.7"
  payload := payload
  handler := wildcardLike
  subject_matches := ⟨rfl, rfl, rfl⟩
  reply_policy_accepted := rfl
  accepted := rfl

/-- A pending entry for the example `orders.paid` request: the wildcard handler
matched it, its reply-bearing-only policy permits `_INBOX.8`, and the echo
contract accepts the payload. -/
private def ordersPaidPending (q : Wire.Bytes) : Pending where
  id := 8
  subject := "orders.paid"
  reply := some "_INBOX.8"
  payload := q
  handler := wildcardLike
  subject_matches := ⟨rfl, rfl, rfl⟩
  reply_policy_accepted := rfl
  accepted := rfl

namespace Session

/-- Where the wildcard session is in its life: `open` accepts requests,
`draining` accepts none and keeps the accepted requests until they complete,
and `closed` is terminal. -/
inductive Phase where
  | open
  | draining
  | closed
  deriving Repr, DecidableEq

end Session

/-- The wildcard session's own data: its lifecycle phase, the request ids
already accepted, and the accepted requests still waiting for completion, in
acceptance order.

The state carries its own well-formedness: pending ids are unique, and every
pending id is already recorded as accepted, so a fresh id excludes a duplicate
outstanding request and filtering by id removes exactly the selected entry. -/
structure State where
  phase : Session.Phase := .open
  seenIds : List Nat := []
  pending : List Pending := []
  /-- Pending request ids are unique. -/
  pending_ids_nodup : (pending.map Pending.id).Nodup := by simp
  /-- Every pending request id is already recorded as accepted. -/
  pending_ids_seen : ∀ entry, entry ∈ pending → entry.id ∈ seenIds := by simp

namespace Session

/-- Why an input could not be carried out; the constructor names the condition
that failed, and a refused input emits nothing. -/
inductive Refusal where
  /-- The session's phase does not accept the input. -/
  | phase
  /-- The request id was already accepted. -/
  | stale
  /-- The handler's pattern does not match the arrival subject. -/
  | handlerUnavailable
  /-- The handler's reply policy does not permit the request's reply presence. -/
  | replyPolicy
  /-- The handler's contract does not accept the request subject and payload. -/
  | rejected
  /-- The session still holds accepted requests that have not completed. -/
  | outstanding
  deriving Repr, DecidableEq

/-- What the session asks of the world after one input, in order: one response
to a stored reply subject, the handled notification for an accepted replyless
request, or the session's end. -/
inductive Effect where
  /-- One response to a request's reply subject. -/
  | publish (requestId : Nat) (reply : String) (response : Wire.Bytes)
  /-- An accepted replyless request was handled. -/
  | handled (requestId : Nat) (subject : String)
  /-- The session ended. -/
  | closed
  deriving Repr, DecidableEq

/-- What one input produced: the state to keep, the effects to carry out, and
the refusal when the input could not be carried out. -/
structure Outcome where
  state : State
  effects : List Effect := []
  refusal : Option Refusal := none

/-- Completion's effects for one pending request: one `publish` per response
payload, in the handler's order, to the stored reply subject; or the single
`handled` notification for an accepted replyless request. -/
def completionEffects (pending : Pending) : List Effect :=
  match pending.reply with
  | none => [.handled pending.id pending.subject]
  | some reply =>
    (pending.handler.respond (some reply) pending.subject pending.payload).map
      (fun response => .publish pending.id reply response)

/-- The publishes among the session's effects, in order, as `(request id, reply
subject, response)`; `handled` and `closed` carry no response and are dropped. -/
def publishes (effects : List Effect) : List (Nat × String × Wire.Bytes) :=
  match effects with
  | [] => []
  | .publish requestId reply response :: rest =>
    (requestId, reply, response) :: publishes rest
  | .handled _ _ :: rest => publishes rest
  | .closed :: rest => publishes rest

/-- `subjectMatches` is a definition, so type-class search does not unfold it;
this file-local instance makes the proposition decidable without classical
choice, keeping the transition executable. -/
local instance (pattern subject : String) : Decidable (subjectMatches pattern subject) := by
  unfold subjectMatches
  infer_instance

/-- The wildcard session's transition: one input against the service and the
current state.

A request arrives with the handler that delivered it and the proof that the
handler is in the service's list; it is accepted only while the phase is `open`,
with an id not already accepted, that handler's pattern matching the arrival
subject, its reply policy permitting the request's reply presence, and its
contract accepting the request subject and payload. The checks run in that
order, so a request failing several is refused with the first reached: `phase`,
`stale`, `handlerUnavailable`, `replyPolicy`, then `rejected`. Acceptance
records the id and appends one pending entry carrying the actual subject, reply,
payload, handler and the matching, policy and acceptance evidence; it emits
nothing.

A completion emits the stored request's completion effects and removes exactly
its pending entry; an id that is not pending is refused as `stale`. In the
`draining` phase the completion that removes the last pending entry also ends
the session, with `closed` after the responses. A `closed` session refuses a
completion with `phase`.

A drain moves to `draining` while entries remain and closes with `closed` when
none do; a drain in `closed` is refused with `phase`. A close is refused as
`outstanding` while any accepted request is pending, and otherwise ends the
session with `closed`; a close in `closed` is refused with `phase`.

Every transition preserves the state's pending-id invariants: acceptance
extends them with the new id, completion rebuilds them for the filtered list,
and the phase-only transitions carry them unchanged. -/
def step (service : Service) (state : State) : Input service → Outcome
  | .request request handler _hmember =>
    match state.phase with
    | .open =>
      if hseenAlready : request.id ∈ state.seenIds then
        { state, refusal := some .stale }
      else if hmatch : subjectMatches handler.subject request.subject then
        if hpolicy : ReplyPolicy.permits handler.replyPolicy request.reply = true then
          if haccepted : handler.contract.accepts request.subject request.payload = true then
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
                     subject := request.subject
                     reply := request.reply
                     payload := request.payload
                     handler := handler
                     subject_matches := hmatch
                     reply_policy_accepted := hpolicy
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
                             subject := request.subject
                             reply := request.reply
                             payload := request.payload
                             handler := handler
                             subject_matches := hmatch
                             reply_policy_accepted := hpolicy
                             accepted := haccepted }]
                        pending_ids_nodup := by simpa [List.map_append] using hnodup
                        pending_ids_seen := hseen }
                  effects := []
                  refusal := none }
          else { state, refusal := some .rejected }
        else { state, refusal := some .replyPolicy }
      else { state, refusal := some .handlerUnavailable }
    | .draining => { state, refusal := some .phase }
    | .closed => { state, refusal := some .phase }
  | .complete id =>
    match state.phase with
    | .closed => { state, refusal := some .phase }
    | _ =>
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
        if decide (state.phase = .draining) && remaining.isEmpty then
          { state := { state with
                        pending := remaining
                        phase := .closed
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := completionEffects pending ++ [.closed] }
        else
          { state := { state with
                        pending := remaining
                        pending_ids_nodup := hnodup
                        pending_ids_seen := hseen }
            effects := completionEffects pending }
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

/-- A permitted fresh request accepted by a handler in the service's list stores
exactly one pending entry for that handler, records the request id, and emits
nothing before completion. -/
theorem Session.request_adds_one_pending (service : Service) (state : State)
    (request : Request) (handler : Handler) (hopen : state.phase = .open)
    (hfresh : request.id ∉ state.seenIds) (hmember : handler ∈ service.handlers)
    (hmatch : subjectMatches handler.subject request.subject)
    (hpolicy : ReplyPolicy.permits handler.replyPolicy request.reply = true)
    (haccepted : handler.contract.accepts request.subject request.payload = true) :
    let outcome := Session.step service state (.request request handler hmember)
    outcome.state.pending = state.pending ++
        [{ id := request.id
           subject := request.subject
           reply := request.reply
           payload := request.payload
           handler := handler
           subject_matches := hmatch
           reply_policy_accepted := hpolicy
           accepted := haccepted }] ∧
      outcome.state.seenIds = state.seenIds ++ [request.id] ∧
      outcome.effects = [] ∧
      outcome.refusal = none := by
  dsimp only [Session.step]
  simp only [hopen]
  rw [dite_eq_right hfresh, dite_eq_left hmatch, dite_eq_left hpolicy,
    dite_eq_left haccepted]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- The strengthened witness: the wildcard handler's pattern is `orders.*` and
the request arrives on `orders.created`; accepting it stores exactly the
matching pending entry for id 7, records that id, and emits nothing. -/
example (payload : Wire.Bytes) :
    wildcardLike.subject = "orders.*" ∧
      (ordersCreatedRequest payload).subject = "orders.created" ∧
      let outcome := Session.step (Service.ofHandlers [wildcardLike]) {}
          (.request (ordersCreatedRequest payload) wildcardLike
            (by simp [Service.ofHandlers]))
      outcome.state.pending = [ordersCreatedPending payload] ∧
        outcome.state.seenIds = [7] ∧
        outcome.effects = [] ∧
        outcome.refusal = none := by
  refine ⟨rfl, rfl, ?_⟩
  have hmatch : subjectMatches wildcardLike.subject (ordersCreatedRequest payload).subject := by
    simpa [ordersCreatedRequest, wildcardLike] using
      (show subjectMatches "orders.*" "orders.created" from ⟨rfl, rfl, rfl⟩)
  have h := Session.request_adds_one_pending (Service.ofHandlers [wildcardLike]) {}
    (ordersCreatedRequest payload) wildcardLike rfl (by simp)
    (by simp [Service.ofHandlers]) hmatch rfl rfl
  simpa [ordersCreatedPending, ordersCreatedRequest] using h

/-- Completion emits the stored request's completion effects, with the closing
effect appended exactly when the draining phase's last pending entry is
completed; repeating the completion emits nothing. -/
theorem Session.complete_emits_all_replies (service : Service) (state : State)
    (pending : Pending) (hactive : state.phase ≠ .closed)
    (hfind : state.pending.find? (fun current => current.id == pending.id) = some pending) :
    let completed := Session.step service state (.complete pending.id)
    completed.effects =
      Session.completionEffects pending ++
        (match state.phase with
         | .draining =>
           if (state.pending.filter (fun current => current.id != pending.id)).isEmpty
           then [.closed] else []
         | _ => []) ∧
    (Session.step service completed.state (.complete pending.id)).effects = [] := by
  rcases state with ⟨phase, seenIds, pend, hnodup, hseen⟩
  have hnone : (pend.filter (fun current => current.id != pending.id)).find?
      (fun current => current.id == pending.id) = none := by
    rw [List.find?_eq_none]
    intro x hx hpx
    obtain ⟨_, hxne⟩ := List.mem_filter.1 hx
    have hxid : x.id = pending.id := beq_iff_eq.1 hpx
    rw [hxid] at hxne
    simp at hxne
  dsimp only [Session.step]
  cases phase
  · simp only [hfind]
    refine ⟨?_, ?_⟩
    · simp
    · simp [hnone]
  · simp only [hfind]
    cases hempty : (pend.filter (fun current => current.id != pending.id)).isEmpty
    · refine ⟨?_, ?_⟩
      · simp
      · simp [hnone]
    · refine ⟨?_, ?_⟩
      · simp
      · simp
  · exact absurd rfl hactive

/-- The concrete completion witness: in a draining session holding exactly the
`orders.created` pending entry, completing it emits the echo publish to
`_INBOX.7` carrying the payload and then the closing effect, and repeating the
completion emits nothing. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .draining
        seenIds := [7]
        pending := [ordersCreatedPending p]
        pending_ids_nodup := by simp [ordersCreatedPending]
        pending_ids_seen := by simp [ordersCreatedPending] }
    let completed := Session.step (Service.ofHandlers [wildcardLike]) state
      (.complete (ordersCreatedPending p).id)
    completed.effects = Session.completionEffects (ordersCreatedPending p) ++ [.closed] ∧
      Session.publishes completed.effects = [(7, "_INBOX.7", p)] ∧
      (Session.step (Service.ofHandlers [wildcardLike]) completed.state
        (.complete (ordersCreatedPending p).id)).effects = [] := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_⟩
  · simp [Session.completionEffects, ordersCreatedPending, wildcardLike]
  · simp [Session.completionEffects, Session.publishes, ordersCreatedPending, wildcardLike,
      echoContract]
  · simp [Session.completionEffects, ordersCreatedPending, wildcardLike]

/-- A pending entry's response stands in its handler's contract relation for the
stored reply subject, subject and payload. -/
theorem Session.pending_response_satisfies_contract (pending : Pending) :
    pending.handler.contract.relates pending.reply pending.subject pending.payload
      (pending.handler.respond pending.reply pending.subject pending.payload) := by
  exact pending.handler.fulfills pending.reply pending.subject pending.payload
    pending.subject_matches pending.reply_policy_accepted pending.accepted

/-- The stored pending entry's response satisfies the echo contract: the echo
responder returns `[p]`, and the echo relation requires exactly the request
payload as the response. -/
example (p : Wire.Bytes) :
    (ordersCreatedPending p).handler.contract.relates (some "_INBOX.7") "orders.created" p [p] :=
  Session.pending_response_satisfies_contract (ordersCreatedPending p)

/-- A reply-less alert handler at the wildcard pattern `"alerts.*"`: it takes
every payload under the echo contract, belongs to no queue group, and answers
no request with a response. -/
private def alertHandler : Handler where
  subject := "alerts.*"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replylessOnly
  contract := echoContract
  respond := fun reply _ payload =>
    match reply with
    | some _ => [payload]
    | none => []
  fulfills := by
    intro reply requestSubject payload _ hpolicy _
    cases reply with
    | none => rfl
    | some _ => simp [ReplyPolicy.permits] at hpolicy
  silent_without_reply := by
    intro requestSubject payload _ _ _
    rfl

/-- The private alert handler as an `Alert` model: reply-less only, with no
responses. -/
private def alertModel : Nats.Service.Wildcard.Alert where
  handler := alertHandler
  replyless_only := rfl
  zero_responses := by
    intro requestSubject payload _ _
    rfl

/-- A policy-permitted reply-less request is accepted and completed as handled
without publishing: acceptance emits nothing, completion surfaces one handled
notification for the request's id and subject, and the publish projection stays
empty. -/
theorem Session.replyless_request_is_accepted_and_handled (service : Service)
    (state : State) (request : Request) (handler : Handler)
    (hopen : state.phase = .open) (hfresh : request.id ∉ state.seenIds)
    (hmember : handler ∈ service.handlers)
    (hmatch : subjectMatches handler.subject request.subject)
    (hpolicy : ReplyPolicy.permits handler.replyPolicy none = true)
    (haccepted : handler.contract.accepts request.subject request.payload = true)
    (hreply : request.reply = none) :
    let accepted := Session.step service state (.request request handler hmember)
    let completed := Session.step service accepted.state (.complete request.id)
    accepted.refusal = none ∧
      completed.effects = [.handled request.id request.subject] ∧
      Session.publishes completed.effects = [] := by
  dsimp only
  have hpolicy' : ReplyPolicy.permits handler.replyPolicy request.reply = true := by
    rw [hreply]
    exact hpolicy
  let entry : Pending :=
    { id := request.id, subject := request.subject, reply := request.reply,
      payload := request.payload, handler := handler, subject_matches := hmatch,
      reply_policy_accepted := hpolicy', accepted := haccepted }
  have h30 := Session.request_adds_one_pending service state request handler hopen hfresh
    hmember hmatch hpolicy' haccepted
  have hpend : (Session.step service state (.request request handler hmember)).state.pending
      = state.pending ++ [entry] := h30.1
  have href : (Session.step service state (.request request handler hmember)).refusal = none :=
    h30.2.2.2
  have hphase : (Session.step service state (.request request handler hmember)).state.phase = .open := by
    dsimp only [Session.step]
    simp only [hopen]
    rw [dite_eq_right hfresh, dite_eq_left hmatch, dite_eq_left hpolicy', dite_eq_left haccepted]
  have hfind : (state.pending ++ [entry]).find? (fun current => current.id == entry.id)
      = some entry := by
    rw [List.find?_append]
    have hnone : state.pending.find? (fun current => current.id == entry.id) = none := by
      rw [List.find?_eq_none]
      intro x hx hpx
      have hxid : x.id = request.id := beq_iff_eq.1 hpx
      exact hfresh (hxid ▸ state.pending_ids_seen x hx)
    rw [hnone]
    rw [List.find?_cons_of_pos (by simp)]
    rfl
  have hactive : (Session.step service state (.request request handler hmember)).state.phase
      ≠ .closed := by
    rw [hphase]
    decide
  have hfind31 : (Session.step service state (.request request handler hmember)).state.pending.find?
      (fun current => current.id == entry.id) = some entry := by
    rw [hpend]
    exact hfind
  have h31 := Session.complete_emits_all_replies service
    (Session.step service state (.request request handler hmember)).state entry hactive hfind31
  refine ⟨href, ?_, ?_⟩
  · have h : (Session.step service
        (Session.step service state (.request request handler hmember)).state
        (.complete entry.id)).effects = [.handled request.id request.subject] := by
      rw [h31.1, hphase]
      simp [hreply, Session.completionEffects, entry]
    simpa using h
  · have h : Session.publishes (Session.step service
        (Session.step service state (.request request handler hmember)).state
        (.complete entry.id)).effects = [] := by
      rw [h31.1, hphase]
      simp [hreply, Session.completionEffects, Session.publishes, entry]
    simpa using h

/-- The concrete reply-less witness: the alert request on `alerts.created` is
accepted without refusal and completed as one handled notification for id 8,
with no publishes. -/
example (p : Wire.Bytes) :
    let state : State := {}
    let request : Request :=
      { id := 8, subject := "alerts.created", reply := none, payload := p }
    let accepted := Session.step (Service.ofHandlers [alertHandler]) state
      (.request request alertHandler (by simp [Service.ofHandlers]))
    let completed := Session.step (Service.ofHandlers [alertHandler]) accepted.state
      (.complete request.id)
    completed.effects = [.handled 8 "alerts.created"] ∧
      Session.publishes completed.effects = [] := by
  dsimp only
  have hmatch : subjectMatches alertHandler.subject "alerts.created" := by
    simpa [alertHandler] using
      (show subjectMatches "alerts.*" "alerts.created" from ⟨rfl, rfl, rfl⟩)
  have h := Session.replyless_request_is_accepted_and_handled
    (Service.ofHandlers [alertHandler]) {}
    (⟨8, "alerts.created", none, p⟩ : Request) alertHandler rfl (by simp)
    (by simp [Service.ofHandlers]) hmatch rfl rfl rfl
  exact ⟨h.2.1, h.2.2⟩

/-- A `find?` survives filtering by a predicate the found element satisfies. -/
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

/-- Two distinct completions completed one after the other each emit their own
stored completion effects; the second appends the closing effect exactly when
it empties a draining session's pending list, and the publish tuples do not
cross talk. -/
theorem Session.interleaved_completions_do_not_cross_talk (service : Service)
    (state : State) (first second : Pending)
    (hactive : state.phase ≠ .closed)
    (hfirst : state.pending.find? (fun current => current.id == first.id) = some first)
    (hsecond : state.pending.find? (fun current => current.id == second.id) = some second)
    (hdistinct : first.id ≠ second.id) :
    let afterFirst := Session.step service state (.complete first.id);
    let afterSecond := Session.step service afterFirst.state (.complete second.id);
    afterFirst.effects = Session.completionEffects first ∧
      afterSecond.effects =
        Session.completionEffects second ++
          (match state.phase with
           | .draining =>
             if (state.pending.filter (fun current =>
                   current.id != first.id && current.id != second.id)).isEmpty
             then [.closed] else []
           | _ => []) := by
  have hsecondMem : second ∈ state.pending := List.mem_of_find?_eq_some hsecond
  have hsurvives : (second.id != first.id) = true := by
    rw [bne_iff_ne]
    exact fun hid => hdistinct hid.symm
  have hsecondKept : second ∈ state.pending.filter (fun current => current.id != first.id) :=
    List.mem_filter.2 ⟨hsecondMem, hsurvives⟩
  have hkeptNonempty :
      (state.pending.filter (fun current => current.id != first.id)).isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact List.ne_nil_of_mem hsecondKept
  have hsecondKeptFind :
      (state.pending.filter (fun current => current.id != first.id)).find?
          (fun current => current.id == second.id) = some second :=
    find?_filter_eq hsecond hsurvives
  have hfilter : ∀ (l : List Pending),
      (l.filter (fun current => current.id != first.id)).filter
          (fun current => current.id != second.id) =
        l.filter (fun current => current.id != first.id && current.id != second.id) := by
    intro l
    rw [List.filter_filter]
    congr 1
    funext a
    cases h1 : (a.id != first.id) <;> cases h2 : (a.id != second.id) <;> rfl
  have h31a := Session.complete_emits_all_replies service state first hactive hfirst
  cases hph : state.phase
  · have hphase' : (Session.step service state (.complete first.id)).state.phase = .open := by
      simp [Session.step, hph, hfirst]
    have hpend' : (Session.step service state (.complete first.id)).state.pending =
        state.pending.filter (fun current => current.id != first.id) := by
      simp [Session.step, hph, hfirst]
    have hactive' : (Session.step service state (.complete first.id)).state.phase ≠ .closed := by
      rw [hphase']
      decide
    have hfind' : (Session.step service state (.complete first.id)).state.pending.find?
        (fun current => current.id == second.id) = some second := by
      rw [hpend']
      exact hsecondKeptFind
    have h31b := Session.complete_emits_all_replies service
      (Session.step service state (.complete first.id)).state second hactive' hfind'
    refine ⟨?_, ?_⟩
    · rw [h31a.1]
      simp [hph]
    · rw [h31b.1, hphase']
  · have hphase' : (Session.step service state (.complete first.id)).state.phase = .draining := by
      simp [Session.step, hph, hfirst, hkeptNonempty]
    have hpend' : (Session.step service state (.complete first.id)).state.pending =
        state.pending.filter (fun current => current.id != first.id) := by
      simp [Session.step, hph, hfirst, hkeptNonempty]
    have hactive' : (Session.step service state (.complete first.id)).state.phase ≠ .closed := by
      rw [hphase']
      decide
    have hfind' : (Session.step service state (.complete first.id)).state.pending.find?
        (fun current => current.id == second.id) = some second := by
      rw [hpend']
      exact hsecondKeptFind
    have h31b := Session.complete_emits_all_replies service
      (Session.step service state (.complete first.id)).state second hactive' hfind'
    refine ⟨?_, ?_⟩
    · rw [h31a.1]
      simp [hph, hkeptNonempty]
    · rw [h31b.1, hphase', hpend', hfilter (state.pending)]
  · exact absurd hph hactive

/-- The concrete interleaving witness: completing the id-7 entry and then the
id-8 entry emits each entry's own echo publish, the second completion closes
the draining session, and the publish tuples do not cross talk. -/
example (p q : Wire.Bytes) :
    let state : State :=
      { phase := .draining
        seenIds := [7, 8]
        pending := [ordersPaidPending q, ordersCreatedPending p]
        pending_ids_nodup := by simp [ordersPaidPending, ordersCreatedPending]
        pending_ids_seen := by simp [ordersPaidPending, ordersCreatedPending] }
    let afterFirst := Session.step (Service.ofHandlers [wildcardLike]) state
      (.complete (ordersCreatedPending p).id)
    let afterSecond := Session.step (Service.ofHandlers [wildcardLike]) afterFirst.state
      (.complete (ordersPaidPending q).id)
    afterFirst.effects = Session.completionEffects (ordersCreatedPending p) ∧
      Session.publishes afterFirst.effects = [(7, "_INBOX.7", p)] ∧
      afterSecond.effects = Session.completionEffects (ordersPaidPending q) ++ [.closed] ∧
      Session.publishes afterSecond.effects = [(8, "_INBOX.8", q)] := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_, ?_⟩
  · simp [Session.completionEffects, ordersCreatedPending, ordersPaidPending, wildcardLike,
      echoContract]
  · simp [Session.completionEffects, Session.publishes, ordersCreatedPending,
      ordersPaidPending, wildcardLike, echoContract]
  · simp [Session.completionEffects, ordersCreatedPending, ordersPaidPending, wildcardLike,
      echoContract]
  · simp [Session.completionEffects, Session.publishes, ordersCreatedPending,
      ordersPaidPending, wildcardLike, echoContract]

/-- An open session with outstanding accepted requests drains to `.draining`,
keeps its pending list, and emits nothing. -/
theorem Session.drain_waits_for_outstanding (service : Service) (state : State) (hopen : state.phase = .open) (hpending : state.pending ≠ []) : let outcome := Session.step service state .drain; outcome.state.phase = .draining ∧ outcome.state.pending = state.pending ∧ outcome.effects = [] := by
  dsimp only
  dsimp only [Session.step]
  have hempty : state.pending.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact hpending
  simp [hopen, hempty]

/-- The concrete drain witness: an open session holding the id-7 entry drains to
`.draining`, keeps that entry, and emits nothing. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .open
        seenIds := [7]
        pending := [ordersCreatedPending p]
        pending_ids_nodup := by simp [ordersCreatedPending]
        pending_ids_seen := by simp [ordersCreatedPending] }
    let outcome := Session.step (Service.ofHandlers [wildcardLike]) state .drain
    outcome.state.phase = .draining ∧
      outcome.state.pending = [ordersCreatedPending p] ∧
      outcome.effects = [] := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_⟩
  · simp [ordersCreatedPending]
  · simp [ordersCreatedPending]
  · simp [ordersCreatedPending]

/-- Completing the only pending request of a draining session emits that
request's completion effects and then closes the session. -/
theorem Session.drain_closes_after_last_completion (service : Service) (state : State) (pending : Pending) (hdraining : state.phase = .draining) (hone : state.pending = [pending]) : let outcome := Session.step service state (.complete pending.id); outcome.state.phase = .closed ∧ outcome.effects = Session.completionEffects pending ++ [.closed] := by
  dsimp only
  dsimp only [Session.step]
  have hfind : [pending].find? (fun current => current.id == pending.id) = some pending := by
    rw [List.find?_cons_of_pos (by simp)]
  simp [hdraining, hone, hfind]

/-- The concrete last-completion witness: completing the draining session's only
pending request closes the session after emitting that request's echo publish. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .draining
        seenIds := [7]
        pending := [ordersCreatedPending p]
        pending_ids_nodup := by simp [ordersCreatedPending]
        pending_ids_seen := by simp [ordersCreatedPending] }
    let outcome := Session.step (Service.ofHandlers [wildcardLike]) state
      (.complete (ordersCreatedPending p).id)
    outcome.state.phase = .closed ∧
      outcome.effects = Session.completionEffects (ordersCreatedPending p) ++ [.closed] ∧
      Session.publishes outcome.effects = [(7, "_INBOX.7", p)] := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_⟩ <;>
    simp [Session.completionEffects, Session.publishes, ordersCreatedPending, wildcardLike,
      echoContract]

/-- An explicit close while an accepted request is still pending leaves the
state unchanged, emits nothing, and is refused as `outstanding`. -/
theorem Session.close_refuses_while_pending (service : Service) (state : State) (hactive : state.phase ≠ .closed) (hpending : state.pending ≠ []) : let outcome := Session.step service state .close; outcome.state = state ∧ outcome.effects = [] ∧ outcome.refusal = some .outstanding := by
  dsimp only
  dsimp only [Session.step]
  have hempty : state.pending.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    exact hpending
  cases hph : state.phase
  · simp [hempty]
  · simp [hempty]
  · exact absurd hph hactive

/-- The concrete close witness: closing an open session holding the id-7 entry
leaves the state unchanged, emits nothing, and refuses as `outstanding`. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .open
        seenIds := [7]
        pending := [ordersCreatedPending p]
        pending_ids_nodup := by simp [ordersCreatedPending]
        pending_ids_seen := by simp [ordersCreatedPending] }
    let outcome := Session.step (Service.ofHandlers [wildcardLike]) state .close
    outcome.state = state ∧
      outcome.effects = [] ∧
      outcome.refusal = some .outstanding := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_⟩ <;> simp [ordersCreatedPending]

/-- Closing an open session with nothing pending moves it to `.closed` with one
closing effect and no refusal. -/
theorem Session.close_completes_when_empty (service : Service) (state : State) (hopen : state.phase = .open) (hempty : state.pending = []) : let outcome := Session.step service state .close; outcome.state.phase = .closed ∧ outcome.effects = [.closed] ∧ outcome.refusal = none := by
  dsimp only
  dsimp only [Session.step]
  simp [hopen, hempty]

/-- The concrete empty-close witness: an empty open session closes with one
`.closed` effect and no refusal. -/
example :
    let state : State :=
      { phase := .open
        seenIds := []
        pending := []
        pending_ids_nodup := by simp
        pending_ids_seen := by simp }
    let outcome := Session.step (Service.ofHandlers []) state .close
    outcome.state.phase = .closed ∧
      outcome.effects = [.closed] ∧
      outcome.refusal = none := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_, ?_⟩ <;> simp

/-- A request arriving while the session is not `open` is refused with `phase`
and emits nothing. -/
theorem Session.nonopen_refuses_new_request (service : Service) (state : State) (request : Request) (handler : Handler) (hphase : state.phase ≠ .open) (hmember : handler ∈ service.handlers) : let outcome := Session.step service state (.request request handler hmember); outcome.effects = [] ∧ outcome.refusal = some .phase := by
  dsimp only
  dsimp only [Session.step]
  cases hph : state.phase
  · exact absurd hph hphase
  · exact ⟨rfl, rfl⟩
  · exact ⟨rfl, rfl⟩

/-- The concrete draining refusal: the valid wildcard request arriving while the
session drains is refused with `phase` and emits nothing. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .draining
        seenIds := []
        pending := []
        pending_ids_nodup := by simp
        pending_ids_seen := by simp }
    let outcome := Session.step (Service.ofHandlers [wildcardLike]) state
      (.request (ordersCreatedRequest p) wildcardLike (by simp [Service.ofHandlers]))
    outcome.effects = [] ∧
      outcome.refusal = some .phase := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_⟩ <;> simp

/-- The concrete closed refusal: the same valid wildcard request arriving in a
closed session is refused with `phase` and emits nothing. -/
example (p : Wire.Bytes) :
    let state : State :=
      { phase := .closed
        seenIds := []
        pending := []
        pending_ids_nodup := by simp
        pending_ids_seen := by simp }
    let outcome := Session.step (Service.ofHandlers [wildcardLike]) state
      (.request (ordersCreatedRequest p) wildcardLike (by simp [Service.ofHandlers]))
    outcome.effects = [] ∧
      outcome.refusal = some .phase := by
  dsimp only
  dsimp only [Session.step]
  refine ⟨?_, ?_⟩ <;> simp

/-- The concrete alert-model witness: the model's handler accepts the reply-less
request on `alerts.created` and completes as one handled notification, with no
publishes. -/
example (p : Wire.Bytes) :
    let state : State := {}
    let request : Request :=
      { id := 9, subject := "alerts.created", reply := none, payload := p }
    let accepted := Session.step (Service.ofHandlers [alertModel.handler]) state
      (.request request alertModel.handler (by simp [Service.ofHandlers]))
    let completed := Session.step (Service.ofHandlers [alertModel.handler]) accepted.state
      (.complete request.id)
    completed.effects = [.handled 9 "alerts.created"] ∧
      Session.publishes completed.effects = [] := by
  dsimp only
  have hmatch : subjectMatches alertModel.handler.subject "alerts.created" := by
    simpa [alertModel, alertHandler] using
      (show subjectMatches "alerts.*" "alerts.created" from ⟨rfl, rfl, rfl⟩)
  have h := Session.replyless_request_is_accepted_and_handled
    (Service.ofHandlers [alertModel.handler]) {}
    (⟨9, "alerts.created", none, p⟩ : Request) alertModel.handler rfl (by simp)
    (by simp [Service.ofHandlers]) hmatch rfl rfl rfl
  exact ⟨h.2.1, h.2.2⟩

end Nats.Service.Wildcard
