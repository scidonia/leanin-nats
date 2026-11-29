/-
  The service side of request/reply: a subject-keyed handler and the contract
  its responses uphold.

  A `Contract` is what a service subject promises about its answers.  `accepts`
  says whether a request payload is one the handler takes at all, and `relates`
  says which response payloads satisfy the contract for a given request payload.
  Keeping the two apart is deliberate: turning a request away and answering it
  wrongly are different failures, and the relation names the second one without
  folding it into the first.

  A `Handler` owns one exact subject key, its contract, and the effectful work
  that answers a request payload.  `respond` is concrete `IO`: a handler may do
  whatever work its answer needs, and it returns an `Answer` carrying the bytes
  to publish together with the proof that those bytes stand in the contract's
  relation to the request payload.  Carrying the proof in the returned value is
  what lets the responder session stay pure: the session never runs the
  handler's work, it publishes the bytes of the `Answer` it is given, and the
  `Answer`'s own proof is what ties those bytes to the pending entry's contract.
  The subject key is what routing matches on; it is held here so a handler
  carries the key it answers, rather than relying on a lookup table to agree
  with it.

  This module also states the relation-surfacing theorem and carries an echo
  handler as its concrete instance.  The responder session that accepts requests
  and emits response effects is a separate layer.
-/
import Nats.Subject
import Nats.Wire

namespace Nats.Service

/-- The request-to-response relation a service subject upholds, together with
the payloads it takes.

`accepts` decides a payload in `Bool`, so a handler can refuse without a
proof obligation; `relates` is a proposition, because a response either stands
in the contract's relation to its request or it does not. -/
structure Contract where
  /-- Whether this contract takes a request payload. -/
  accepts : Wire.Bytes → Bool
  /-- Which response payloads satisfy the contract for a request payload. -/
  relates : Wire.Bytes → Wire.Bytes → Prop

/-- A handler's answer to one accepted request payload.

`bytes` is what the responder session publishes, and `satisfies` is the proof
that those bytes stand in the contract's relation to the payload the answer was
computed for.  Because the proof travels in the value, the session can publish
`answer.bytes` for its pending entry without running any handler work itself. -/
structure Answer (contract : Contract) (payload : Wire.Bytes) where
  /-- The response bytes to publish. -/
  bytes : Wire.Bytes
  /-- The response stands in the contract's relation to the request payload. -/
  satisfies : contract.relates payload bytes

/-- A responder for one exact subject key.

`respond` is the effectful work that answers an accepted payload: it takes the
proof that the contract accepts the payload and returns the `Answer` to
publish. -/
structure Handler where
  /-- The exact subject key this handler answers. -/
  subject : String
  /-- The contract the handler's responses uphold. -/
  contract : Contract
  /-- The work that answers an accepted request payload. -/
  respond : (payload : Wire.Bytes) → contract.accepts payload = true →
    IO (Answer contract payload)

/-- An answer's bytes stand in the handler's contract relation to the payload
they answer: the `Answer`'s own proof, surfaced at the handler's contract. -/
theorem Handler.answer_satisfies_contract
    (handler : Handler) (payload : Wire.Bytes)
    (answer : Answer handler.contract payload) :
    handler.contract.relates payload answer.bytes :=
  answer.satisfies

/-- The echo contract: it takes every payload, and its response must be
byte-identical to the request. -/
def echoContract : Contract where
  accepts := fun _ => true
  relates := fun request response => request = response

/-- A handler at subject `"echo"` that answers every request with the request's
own payload and the equality proof the echo contract asks for. -/
def echoHandler : Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload _ => pure ⟨payload, rfl⟩

/-- The echo handler answers a payload with exactly that payload: its `bytes`
are the request bytes, and the proof is the equality the contract states. -/
example (payload : Wire.Bytes) :
    echoHandler.respond payload rfl = pure ⟨payload, rfl⟩ := rfl

/-- The surfacing theorem at the echo handler: any answer to a payload stands in
the echo contract's relation to it, which is byte equality. -/
example (payload : Wire.Bytes) :
    echoHandler.contract.relates payload payload :=
  Handler.answer_satisfies_contract echoHandler payload ⟨payload, rfl⟩

namespace Wildcard

inductive ReplyPolicy where
  | replyBearingOnly
  | replylessOnly
  | either
  deriving Repr, DecidableEq

def ReplyPolicy.permits (policy : ReplyPolicy) (reply : Option String) : Bool :=
  match policy, reply with
  | .replyBearingOnly, some _ => true
  | .replylessOnly, none => true
  | .either, _ => true
  | _, _ => false

structure Contract where
  accepts : String → Wire.Bytes → Bool
  relates : Option String → String → Wire.Bytes → List Wire.Bytes → Prop

structure Handler where
  subject : String
  subject_valid : isSubscribeSubject subject = true
  queueGroup : Option String
  queueGroup_valid : ∀ group, queueGroup = some group → isQueueGroup group = true
  replyPolicy : ReplyPolicy
  contract : Contract
  respond : Option String → String → Wire.Bytes → List Wire.Bytes
  fulfills : ∀ reply requestSubject payload,
    subjectMatches subject requestSubject →
    ReplyPolicy.permits replyPolicy reply = true →
    contract.accepts requestSubject payload = true →
    contract.relates reply requestSubject payload
      (respond reply requestSubject payload)
  silent_without_reply : ∀ requestSubject payload,
    subjectMatches subject requestSubject →
    ReplyPolicy.permits replyPolicy none = true →
    contract.accepts requestSubject payload = true →
    respond none requestSubject payload = []

/-- A handler's answer to an accepted, policy-permitted message on a subject its
pattern matches stands in its contract's relation: the `fulfills` field surfaced
as a theorem. -/
theorem Handler.responses_satisfy_contract (handler : Handler) (reply : Option String)
    (requestSubject : String) (payload : Wire.Bytes)
    (hmatch : subjectMatches handler.subject requestSubject)
    (hpolicy : ReplyPolicy.permits handler.replyPolicy reply = true)
    (haccepted : handler.contract.accepts requestSubject payload = true) :
    handler.contract.relates reply requestSubject payload
      (handler.respond reply requestSubject payload) :=
  handler.fulfills reply requestSubject payload hmatch hpolicy haccepted

/-- The echo contract: it takes every payload; a reply-bearing request is
related to exactly its own payload as the response, and a replyless request is
related to no response. -/
def echoContract : Contract where
  accepts := fun _ _ => true
  relates := fun reply _ payload responses =>
    match reply with
    | some _ => responses = [payload]
    | none => responses = []

/-- The echo handler at subject `"echo"`: it belongs to no queue group, answers
reply-bearing requests only, and responds to every accepted request with the
request's own payload. -/
def echoHandler : Handler where
  subject := "echo"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := echoContract
  respond := fun reply _ payload =>
    match reply with
    | some _ => [payload]
    | none => []
  fulfills := by
    intro reply requestSubject payload _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload _ hpolicy _
    simp [ReplyPolicy.permits] at hpolicy

/-- The contract-surfacing theorem at the echo handler: the reply-bearing
response is the request's own payload, and the handler's pattern matches the
exact subject by the exact-publish result. -/
theorem echoHandler_echoes (inbox : String) (payload : Wire.Bytes) :
    echoHandler.contract.relates (some inbox) "echo" payload
      (echoHandler.respond (some inbox) "echo" payload) :=
  Handler.responses_satisfy_contract echoHandler (some inbox) "echo" payload
    (Nats.subjectMatches_exact_of_publish "echo" (by decide)) rfl rfl

/-- A reply-bearing, exactly-one-response specialization of a handler: its reply
policy is `replyBearingOnly`, and every accepted request yields exactly one
response payload. -/
structure RequestResponse where
  handler : Handler
  reply_bearing_only : handler.replyPolicy = .replyBearingOnly
  exactly_one_reply : ∀ replySubject requestSubject payload,
    subjectMatches handler.subject requestSubject →
    handler.contract.accepts requestSubject payload = true →
    ∃ response : Wire.Bytes, handler.respond (some replySubject) requestSubject payload = [response]

/-- The echo handler as a request/response handler: it is reply-bearing only and
returns the request payload as its one response. -/
def echoRequestResponse : RequestResponse where
  handler := echoHandler
  reply_bearing_only := rfl
  exactly_one_reply := by
    intro inbox subject payload _ _
    exact ⟨payload, rfl⟩

/-- A reply-less, zero-response specialization of a handler: its reply policy is
`replylessOnly`, and every accepted request produces no response payload. -/
structure Alert where
  handler : Handler
  replyless_only : handler.replyPolicy = .replylessOnly
  zero_responses : ∀ requestSubject payload,
    subjectMatches handler.subject requestSubject →
    handler.contract.accepts requestSubject payload = true →
    handler.respond none requestSubject payload = []

/-- A service is its handler list. -/
structure Service where
  handlers : List Handler

/-- A service from a handler list. -/
def Service.ofHandlers (handlers : List Handler) : Service := ⟨handlers⟩

section

/-- `subjectMatches` is a definition, so type-class search does not unfold it;
this scoped instance makes the proposition decidable. -/
local instance (pattern subject : String) : Decidable (subjectMatches pattern subject) := by
  unfold subjectMatches
  infer_instance

/-- Every listed handler whose pattern matches `subject`, in source order. -/
def Service.handlersFor (service : Service) (subject : String) : List Handler :=
  service.handlers.filter (fun handler => decide (subjectMatches handler.subject subject))

/-- A handler is a match for the subject when the lookup predicate accepts
it. -/
private theorem subjectMatches_of_decide_eq_true {pattern subject : String}
    (h : decide (subjectMatches pattern subject) = true) :
    subjectMatches pattern subject :=
  of_decide_eq_true h

/-- The lookup predicate accepts a handler when the handler matches the
subject. -/
private theorem decide_eq_true_of_subjectMatches {pattern subject : String}
    (h : subjectMatches pattern subject) :
    decide (subjectMatches pattern subject) = true :=
  decide_eq_true h

end

/-- A reply-bearing echo handler at the wildcard pattern `"orders.*"`: it
answers every accepted request with the request's own payload and belongs to no
queue group. -/
def wildcardLike : Handler where
  subject := "orders.*"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := echoContract
  respond := fun reply _ payload =>
    match reply with
    | some _ => [payload]
    | none => []
  fulfills := by
    intro reply requestSubject payload _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload _ hpolicy _
    simp [ReplyPolicy.permits] at hpolicy

/-- A reply-bearing echo handler at the exact subject `"orders.created"`: it
answers every accepted request with the request's own payload and belongs to no
queue group. -/
def specificLike : Handler where
  subject := "orders.created"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := echoContract
  respond := fun reply _ payload =>
    match reply with
    | some _ => [payload]
    | none => []
  fulfills := by
    intro reply requestSubject payload _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload _ hpolicy _
    simp [ReplyPolicy.permits] at hpolicy

/-- The lookup returns both handlers that match `orders.created`, in source
order: the wildcard pattern and the exact subject are both kept, so the base
selects no winner. -/
example : (Service.ofHandlers [wildcardLike, specificLike]).handlersFor "orders.created"
    = [wildcardLike, specificLike] := rfl

/-- Every handler the lookup returns matches the subject. -/
theorem Service.handlersFor_sound (service : Service) (subject : String)
    (handler : Handler) (hfound : handler ∈ service.handlersFor subject) :
    subjectMatches handler.subject subject := by
  unfold Service.handlersFor at hfound
  obtain ⟨_, hpred⟩ := List.mem_filter.mp hfound
  exact subjectMatches_of_decide_eq_true hpred

/-- The soundness statement instantiated at the two members of the example
service: both `wildcardLike` and `specificLike` are matched by `orders.created`
when the lookup returns them. -/
example :
    subjectMatches wildcardLike.subject "orders.created" ∧
      subjectMatches specificLike.subject "orders.created" := by
  have h : (Service.ofHandlers [wildcardLike, specificLike]).handlersFor "orders.created"
      = [wildcardLike, specificLike] := rfl
  constructor
  · exact Service.handlersFor_sound (Service.ofHandlers [wildcardLike, specificLike])
      "orders.created" wildcardLike (by rw [h]; simp)
  · exact Service.handlersFor_sound (Service.ofHandlers [wildcardLike, specificLike])
      "orders.created" specificLike (by rw [h]; simp)

/-- Every listed handler whose pattern matches the subject appears in the
lookup. -/
theorem Service.handlersFor_complete (service : Service) (subject : String)
    (handler : Handler) (hlisted : handler ∈ service.handlers)
    (hmatch : subjectMatches handler.subject subject) :
    handler ∈ service.handlersFor subject := by
  unfold Service.handlersFor
  exact List.mem_filter.mpr ⟨hlisted, decide_eq_true_of_subjectMatches hmatch⟩

/-- The completeness statement instantiated at the two handlers of the example
service: each is listed and matches `orders.created`, so both appear in the
lookup's result. -/
example :
    wildcardLike ∈ (Service.ofHandlers [wildcardLike, specificLike]).handlersFor "orders.created" ∧
      specificLike ∈ (Service.ofHandlers [wildcardLike, specificLike]).handlersFor "orders.created" := by
  constructor
  · exact Service.handlersFor_complete (Service.ofHandlers [wildcardLike, specificLike])
      "orders.created" wildcardLike (by simp [Service.ofHandlers]) ⟨rfl, rfl, rfl⟩
  · exact Service.handlersFor_complete (Service.ofHandlers [wildcardLike, specificLike])
      "orders.created" specificLike (by simp [Service.ofHandlers])
      (Nats.subjectMatches_exact_of_publish "orders.created" rfl)

/-- A handler pool: a handler list whose every member joins the same queue
group. -/
structure Pool where
  handlers : List Handler
  group : String
  group_valid : isQueueGroup group = true
  members_share_group : ∀ handler ∈ handlers, handler.queueGroup = some group

/-- The service a pool delivers: exactly its handler list. -/
def Pool.service (pool : Pool) : Service := Service.ofHandlers pool.handlers

/-- The first echo handler in the `workers` pool: the `wildcardLike` shape joined
to the `workers` queue group. -/
private def workersEchoA : Handler where
  subject := wildcardLike.subject
  subject_valid := wildcardLike.subject_valid
  queueGroup := some "workers"
  queueGroup_valid := by
    intro group h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  replyPolicy := wildcardLike.replyPolicy
  contract := wildcardLike.contract
  respond := wildcardLike.respond
  fulfills := by
    intro reply requestSubject payload hmatch hpolicy haccepted
    exact wildcardLike.fulfills reply requestSubject payload hmatch hpolicy haccepted
  silent_without_reply := by
    intro requestSubject payload hmatch hpolicy haccepted
    exact wildcardLike.silent_without_reply requestSubject payload hmatch hpolicy haccepted

/-- The second echo handler in the `workers` pool: the same shape as the first,
joined to the same `workers` queue group. -/
private def workersEchoB : Handler where
  subject := workersEchoA.subject
  subject_valid := workersEchoA.subject_valid
  queueGroup := some "workers"
  queueGroup_valid := by
    intro group h
    simp only [Option.some.injEq] at h
    subst h
    rfl
  replyPolicy := workersEchoA.replyPolicy
  contract := workersEchoA.contract
  respond := workersEchoA.respond
  fulfills := by
    intro reply requestSubject payload hmatch hpolicy haccepted
    exact workersEchoA.fulfills reply requestSubject payload hmatch hpolicy haccepted
  silent_without_reply := by
    intro requestSubject payload hmatch hpolicy haccepted
    exact workersEchoA.silent_without_reply requestSubject payload hmatch hpolicy haccepted

/-- The `workers` pool: the two echo handlers on `orders.*`, both joining the
`workers` queue group. -/
private def workersPool : Pool where
  handlers := [workersEchoA, workersEchoB]
  group := "workers"
  group_valid := rfl
  members_share_group := by
    intro handler hmem
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
    rcases hmem with rfl | rfl <;> rfl

/-- The pool's service delivers exactly its two-member handler list, in order. -/
example : (workersPool.service).handlers = [workersEchoA, workersEchoB] := rfl

end Wildcard

end Nats.Service
