/-
  The service side of request/reply: a subject-keyed handler and the contract
  its responses uphold.

  A `Contract` is what a service subject promises about its answers.  `accepts`
  says whether a request payload is one the handler takes at all, and `relates`
  says which response headers and bytes satisfy the contract for a given request
  payload.  Keeping the two apart is deliberate: turning a request away and
  answering it wrongly are different failures, and the relation names the second
  one without folding it into the first.  The relation takes the response's
  optional header block together with its bytes, so a promised header field is
  part of what the contract relates rather than a decoration beside it.  The
  inbound request's header block is metadata the handler may read; it is not an
  operand of `accepts` or `relates`.

  A `Handler` owns one exact subject key, its contract, and the effectful work
  that answers a request payload.  `respond` is concrete `IO`: a handler may do
  whatever work its answer needs, and it returns an `Answer` carrying the
  `Response` — an optional header block together with the bytes — to publish,
  and the proof that response stands in the contract's relation to the request
  payload.  Carrying the proof in the returned value is what lets the responder
  session stay pure: the session never runs the handler's work, it publishes the
  response of the `Answer` it is given, and the `Answer`'s own proof is what ties
  that response to the pending entry's contract.  The subject key is what routing
  matches on; it is held here so a handler carries the key it answers, rather
  than relying on a lookup table to agree with it.

  `respondWithPublish` is that same work with a publisher beside it: a handler
  that needs to send messages of its own sends them through the supplied action
  instead of holding a client.  The action is the handler's only capability, the
  core sends nothing itself, and the field defaults to `respond`, so a handler
  that needs no publisher is written exactly as before.

  This module also declares the ADR-32 service error: `formatErrorHeaders`
  formats the two standard error headers, `serviceErrorResponse` pairs those
  headers with an empty payload, and `parseServiceError` reads the headers back
  into a typed `ServiceError` or a typed parse failure.  The micro service's
  endpoint wrapper emits a `serviceErrorResponse` when a handler raises.

  This module also states the relation-surfacing theorem and carries an echo
  handler as its concrete instance.  The responder session that accepts requests
  and emits response effects is a separate layer.
-/
import Nats.Subject
import Nats.Wire
import Nats.Headers

namespace Nats.Service

/-- The response a handler publishes: an optional header block together with the
payload bytes.

`headers` is `some` exactly when the response carries a header block; `none` is
a response without one, which is not the same as a present empty block
(`some { status := none, fields := [] }`).  The two follow different wire paths
(`PUB` and `HPUB`), so the distinction is a required field rather than a
default. -/
structure Response where
  /-- The response's header block, when it carries one. -/
  headers : Option Headers.HeaderBlock
  /-- The response's payload bytes. -/
  bytes : Wire.Bytes

/-- Formats the ADR-32 error headers for a service response.

ADR-32, [“Error Handling”](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-32.md#error-handling), says:
“Service API libraries must provide an error formatting function that users
can use to produce the properly formatted response headers.”

The block binds `Nats-Service-Error` to the error description and
`Nats-Service-Error-Code` to its signed decimal code, in that order. It contains
only those fields and has no status line. Negative codes keep their sign.
This helper formats headers only; `serviceErrorResponse` and `errorResponse`
pair its block with an empty payload, and the micro endpoint wrapper formats a
handler exception's error response through it. -/
def formatErrorHeaders (code : Int) (description : String) : Headers.HeaderBlock :=
  { status := none
    fields :=
      [ (Nats.Wire.viewOfString "Nats-Service-Error", Nats.Wire.viewOfString description)
      , (Nats.Wire.viewOfString "Nats-Service-Error-Code",
          Nats.Wire.viewOfString (toString code)) ] }

/-- An ADR-32 service error as a consumer reads it from response headers: the
signed decimal error code and its description decoded as UTF-8 text. -/
structure ServiceError where
  /-- The error code, an integer as ADR-32 permits negative, zero and positive
  codes. -/
  code : Int
  /-- The error description, decoded as UTF-8 text. -/
  description : String
  deriving Repr, DecidableEq

/-- Why a header block did not carry exactly one ADR-32 service error.

The constructors name the failure condition so a consumer can branch on it
without matching text: headers absent or unrelated to service errors, a missing
or duplicated field, a code that is not a strict signed decimal integer, and a
description that is not valid UTF-8. -/
inductive ServiceErrorParseError where
  /-- The headers were absent, or carried neither `Nats-Service-Error` nor
  `Nats-Service-Error-Code`. -/
  | notServiceError
  /-- The block has no `Nats-Service-Error-Code` field. -/
  | missingCode
  /-- The block has no `Nats-Service-Error` field. -/
  | missingDescription
  /-- The block binds `Nats-Service-Error-Code` more than once. -/
  | duplicateCode
  /-- The block binds `Nats-Service-Error` more than once. -/
  | duplicateDescription
  /-- The `Nats-Service-Error-Code` value is not a strict signed decimal
  integer. -/
  | invalidCode
  /-- The `Nats-Service-Error` value is not valid UTF-8 text. -/
  | invalidDescription
  deriving Repr, DecidableEq

/-- The values bound to `key` in a header block, in wire order. -/
private def errorHeaderValues (key : String) (block : Headers.HeaderBlock) :
    List Nats.Wire.View :=
  (block.fields.filter fun field => Nats.Wire.viewEqString field.1 key).map
    fun field => field.2

/-- Whether every character is an ASCII decimal digit. -/
private def allAsciiDigits (chars : List Char) : Bool :=
  chars.all fun char =>
    let code := char.toNat
    decide (48 ≤ code ∧ code ≤ 57)

/-- The natural value of an all-ASCII-digit character list. -/
private def digitsToNat (chars : List Char) : Nat :=
  chars.foldl (fun acc char => acc * 10 + (char.toNat - 48)) 0

/-- Parse a strict signed decimal integer: an optional `-` followed by one or
more ASCII digits.  A plus sign, whitespace, an empty value or any other
character is refused; leading zeros, negative values and zero are accepted as
decimal integers. -/
private def parseSignedDecimal? (text : String) : Option Int :=
  let chars := text.toList
  match chars with
  | '-' :: rest =>
    if rest.isEmpty || !allAsciiDigits rest then none
    else some (-(Int.ofNat (digitsToNat rest)))
  | _ =>
    if chars.isEmpty || !allAsciiDigits chars then none
    else some (Int.ofNat (digitsToNat chars))

/-- Parse the ADR-32 service-error headers from a response's optional header
block.

The block must carry exactly one `Nats-Service-Error` field, decoded as UTF-8
text, and exactly one `Nats-Service-Error-Code` field whose value is a strict
signed decimal integer; negative, zero and positive codes are preserved.  Other
header fields are ignored.  Absent or unrelated headers, missing fields,
duplicated either field, a non-decimal or malformed code and an invalid UTF-8
description each yield a distinct typed `ServiceErrorParseError`.  Duplicate
fields are reported before a missing field, and an invalid code before an
invalid description. -/
def parseServiceError : Option Headers.HeaderBlock →
    Except ServiceErrorParseError ServiceError
  | none => .error .notServiceError
  | some block =>
    let descriptions := errorHeaderValues "Nats-Service-Error" block
    let codes := errorHeaderValues "Nats-Service-Error-Code" block
    match descriptions, codes with
    | [], [] => .error .notServiceError
    | _ :: _ :: _, _ => .error .duplicateDescription
    | _, _ :: _ :: _ => .error .duplicateCode
    | [], [_] => .error .missingDescription
    | [_], [] => .error .missingCode
    | [descriptionView], [codeView] =>
      match Nats.Wire.viewText? codeView, Nats.Wire.viewText? descriptionView with
      | some codeText, some description =>
        match parseSignedDecimal? codeText with
        | some code => .ok { code, description }
        | none => .error .invalidCode
      | none, _ => .error .invalidCode
      | _, none => .error .invalidDescription

/-- An ADR-32 error response for `code` and `description`: the header block
`formatErrorHeaders` produces and an empty payload. -/
def serviceErrorResponse (code : Int) (description : String) : Response :=
  { headers := some (formatErrorHeaders code description)
    bytes := ByteArray.empty }

/-- An ADR-32 error response for a parsed `ServiceError`: its code and
description formatted by `formatErrorHeaders` with an empty payload. -/
def errorResponse (error : ServiceError) : Response :=
  serviceErrorResponse error.code error.description

/-- The request-to-response relation a service subject upholds, together with
the payloads it takes.

`accepts` decides a payload in `Bool`, so a handler can refuse without a
proof obligation; `relates` is a proposition over the request payload, the
response's optional header block and the response bytes, because a response
either stands in the contract's relation to its request or it does not. -/
structure Contract where
  /-- Whether this contract takes a request payload. -/
  accepts : Wire.Bytes → Bool
  /-- Which response header block and bytes satisfy the contract for a request
  payload. -/
  relates : Wire.Bytes → Option Headers.HeaderBlock → Wire.Bytes → Prop

/-- A handler's answer to one accepted request payload.

`response` is what the responder session publishes, and `satisfies` is the proof
that its header block and bytes stand in the contract's relation to the payload
the answer was computed for.  Because the proof travels in the value, the
session can publish `answer.response` for its pending entry without running any
handler work itself. -/
structure Answer (contract : Contract) (payload : Wire.Bytes) where
  /-- The response to publish. -/
  response : Response
  /-- The response stands in the contract's relation to the request payload. -/
  satisfies : contract.relates payload response.headers response.bytes

/-- A responder for one exact subject key.

`respond` is the effectful work that answers an accepted payload: it takes the
payload, the inbound request's optional header block, and the proof that the
contract accepts the payload, and returns the `Answer` to publish.  The inbound
header block is passed through for the handler to read; it is not one of the
contract's operands. -/
structure Handler where
  /-- The exact subject key this handler answers. -/
  subject : String
  /-- The contract the handler's responses uphold. -/
  contract : Contract
  /-- The work that answers an accepted request payload. -/
  respond : (payload : Wire.Bytes) →
    (requestHeaders : Option Headers.HeaderBlock) →
    contract.accepts payload = true → IO (Answer contract payload)
  /-- The same work with a publisher for messages of the handler's own.

  `publish` names a subject and payload; the transport that supplies it owns the
  send, so the core makes no claim about when it reaches the wire.  A handler
  that needs no publisher is the one its `respond` describes, which is this
  field's default. -/
  respondWithPublish : (publish : String → Wire.Bytes → IO Unit) →
    (payload : Wire.Bytes) →
    (requestHeaders : Option Headers.HeaderBlock) →
    contract.accepts payload = true → IO (Answer contract payload) :=
  fun _ => respond

/-- An answer's response stands in the handler's contract relation to the
payload it answers: the `Answer`'s own proof, surfaced at the handler's
contract. -/
theorem Handler.answer_satisfies_contract
    (handler : Handler) (payload : Wire.Bytes)
    (answer : Answer handler.contract payload) :
    handler.contract.relates payload answer.response.headers answer.response.bytes :=
  answer.satisfies

/-- The echo contract: it takes every payload, and its response must be
byte-identical to the request.  The response carries no required header block. -/
def echoContract : Contract where
  accepts := fun _ => true
  relates := fun request _ response => request = response

/-- A handler at subject `"echo"` that answers every request with the request's
own payload and the equality proof the echo contract asks for.  The answer
carries no header block. -/
def echoHandler : Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload _ _ => pure ⟨{ headers := none, bytes := payload }, rfl⟩

/-- The echo handler answers a payload with exactly that payload and no header
block: its bytes are the request bytes, and the proof is the equality the
contract states. -/
example (payload : Wire.Bytes) :
    echoHandler.respond payload none rfl =
      pure ⟨{ headers := none, bytes := payload }, rfl⟩ := rfl

/-- The surfacing theorem at the echo handler: any answer to a payload stands in
the echo contract's relation to it, which is byte equality. -/
example (payload : Wire.Bytes) :
    echoHandler.contract.relates payload none payload :=
  Handler.answer_satisfies_contract echoHandler payload
    ⟨{ headers := none, bytes := payload }, rfl⟩

/-- A nonempty response block carrying one required field. -/
private def relatedBlock : Headers.HeaderBlock :=
  { status := none, fields := [(Nats.Wire.viewOfString "X-Result", Nats.Wire.viewOfString "ok")] }

/-- A contract that accepts only a response carrying `relatedBlock` and the
`ack` body. -/
private def relatedContract : Contract where
  accepts := fun _ => true
  relates := fun _ headers bytes => headers = some relatedBlock ∧ bytes = "ack".toUTF8

/-- The answer `relatedContract` relates to any accepted request. -/
private def relatedAnswer : Answer relatedContract "ask".toUTF8 :=
  ⟨{ headers := some relatedBlock, bytes := "ack".toUTF8 }, ⟨rfl, rfl⟩⟩

/-- The relation-surfacing theorem at a contract that names a response block:
the typed answer's block and bytes are the related ones, while the same response
with its block removed is not related. -/
example :
    relatedContract.relates "ask".toUTF8 (some relatedBlock) "ack".toUTF8 ∧
      ¬ relatedContract.relates "ask".toUTF8 none "ack".toUTF8 := by
  refine ⟨?_, ?_⟩
  · exact Handler.answer_satisfies_contract
      { subject := "related", contract := relatedContract,
        respond := fun _ _ _ =>
          pure ⟨{ headers := some relatedBlock, bytes := "ack".toUTF8 }, ⟨rfl, rfl⟩⟩ }
      "ask".toUTF8 relatedAnswer
  · simp [relatedContract]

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
  relates : Option String → String → Wire.Bytes → List Response → Prop

structure Handler where
  subject : String
  subject_valid : isSubscribeSubject subject = true
  queueGroup : Option String
  queueGroup_valid : ∀ group, queueGroup = some group → isQueueGroup group = true
  replyPolicy : ReplyPolicy
  contract : Contract
  respond : Option String → String → Wire.Bytes →
    Option Headers.HeaderBlock → List Response
  fulfills : ∀ reply requestSubject payload requestHeaders,
    subjectMatches subject requestSubject →
    ReplyPolicy.permits replyPolicy reply = true →
    contract.accepts requestSubject payload = true →
    contract.relates reply requestSubject payload
      (respond reply requestSubject payload requestHeaders)
  silent_without_reply : ∀ requestSubject payload requestHeaders,
    subjectMatches subject requestSubject →
    ReplyPolicy.permits replyPolicy none = true →
    contract.accepts requestSubject payload = true →
    respond none requestSubject payload requestHeaders = []

/-- A handler's answer to one accepted, policy-permitted message: the typed
response list together with the proof that it stands in the contract's
relation.  `fulfill` packages the handler's `respond` and `fulfills` fields at
one request, so a caller never holds the list without its proof. -/
structure Answer (contract : Contract) (reply : Option String)
    (requestSubject : String) (payload : Wire.Bytes) where
  /-- The responses to publish. -/
  responses : List Response
  /-- The responses stand in the contract's relation to the request. -/
  satisfies : contract.relates reply requestSubject payload responses

/-- Package a handler's responses and their fulfillment proof at one request. -/
def Handler.fulfill (handler : Handler) (reply : Option String)
    (requestSubject : String) (payload : Wire.Bytes)
    (requestHeaders : Option Headers.HeaderBlock)
    (hmatch : subjectMatches handler.subject requestSubject)
    (hpolicy : ReplyPolicy.permits handler.replyPolicy reply = true)
    (haccepted : handler.contract.accepts requestSubject payload = true) :
    Answer handler.contract reply requestSubject payload :=
  { responses := handler.respond reply requestSubject payload requestHeaders
    satisfies := handler.fulfills reply requestSubject payload requestHeaders
      hmatch hpolicy haccepted }

/-- A handler's answer to an accepted, policy-permitted message on a subject its
pattern matches stands in its contract's relation: the `fulfills` field surfaced
as a theorem. -/
theorem Handler.responses_satisfy_contract (handler : Handler)
    (reply : Option String) (requestSubject : String) (payload : Wire.Bytes)
    (requestHeaders : Option Headers.HeaderBlock)
    (hmatch : subjectMatches handler.subject requestSubject)
    (hpolicy : ReplyPolicy.permits handler.replyPolicy reply = true)
    (haccepted : handler.contract.accepts requestSubject payload = true) :
    handler.contract.relates reply requestSubject payload
      (handler.fulfill reply requestSubject payload requestHeaders
        hmatch hpolicy haccepted).responses :=
  handler.fulfills reply requestSubject payload requestHeaders hmatch hpolicy haccepted

/-- A wildcard contract requiring one header-bearing response. -/
private def requiredContract : Contract where
  accepts := fun _ _ => true
  relates := fun reply _ _ responses =>
    match reply with
    | some _ => responses = [{ headers := some relatedBlock, bytes := "ack".toUTF8 }]
    | none => responses = []

/-- A wildcard handler that answers a reply-bearing request with the required
header-bearing response and a replyless one with nothing. -/
private def requiredHandler : Handler where
  subject := "required.*"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .either
  contract := requiredContract
  respond := fun reply _ _ _ =>
    match reply with
    | some _ => [{ headers := some relatedBlock, bytes := "ack".toUTF8 }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ _ _
    cases reply <;> rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ _ _
    rfl

/-- The wildcard relation-surfacing theorem at a handler that names a response
block: the fulfillment's response list is the related one, while the same
response with its block removed is not related. -/
example :
    requiredHandler.contract.relates (some "_INBOX.7") "required.created" "ask".toUTF8
        (requiredHandler.fulfill (some "_INBOX.7") "required.created" "ask".toUTF8 none
          ⟨rfl, rfl, rfl⟩ rfl rfl).responses ∧
      ¬ requiredHandler.contract.relates (some "_INBOX.7") "required.created" "ask".toUTF8
        [{ headers := none, bytes := "ack".toUTF8 }] := by
  refine ⟨?_, ?_⟩
  · exact Handler.responses_satisfy_contract requiredHandler (some "_INBOX.7")
      "required.created" "ask".toUTF8 none ⟨rfl, rfl, rfl⟩ rfl rfl
  · simp [requiredHandler, requiredContract]

/-- The echo contract: it takes every payload; a reply-bearing request is
related to exactly one headerless response carrying its own payload, and a
replyless request is related to no response. -/
def echoContract : Contract where
  accepts := fun _ _ => true
  relates := fun reply _ payload responses =>
    match reply with
    | some _ => responses = [{ headers := none, bytes := payload }]
    | none => responses = []

/-- The echo handler at subject `"echo"`: it belongs to no queue group, answers
reply-bearing requests only, and responds to every accepted request with the
request's own payload and no header block. -/
def echoHandler : Handler where
  subject := "echo"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := echoContract
  respond := fun reply _ payload _ =>
    match reply with
    | some _ => [{ headers := none, bytes := payload }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ hpolicy _
    simp [ReplyPolicy.permits] at hpolicy

/-- The contract-surfacing theorem at the echo handler: the reply-bearing
response is the request's own payload in a headerless response, and the
handler's pattern matches the exact subject by the exact-publish result. -/
theorem echoHandler_echoes (inbox : String) (payload : Wire.Bytes) :
    echoHandler.contract.relates (some inbox) "echo" payload
      (echoHandler.respond (some inbox) "echo" payload none) :=
  Handler.responses_satisfy_contract echoHandler (some inbox) "echo" payload none
    (Nats.subjectMatches_exact_of_publish "echo" (by decide)) rfl rfl

/-- The echo handler's reply-bearing answer is exactly one headerless response
carrying the request payload, and a replyless request still yields none. -/
example :
    echoHandler.contract.relates (some "_INBOX.7") "echo" "ping".toUTF8
        [{ headers := none, bytes := "ping".toUTF8 }] ∧
      echoHandler.respond none "echo" "ping".toUTF8 none = [] :=
  ⟨by simpa [echoHandler] using echoHandler_echoes "_INBOX.7" "ping".toUTF8, rfl⟩

/-- A reply-bearing, exactly-one-response specialization of a handler: its reply
policy is `replyBearingOnly`, and every accepted request yields exactly one
typed response. -/
structure RequestResponse where
  handler : Handler
  reply_bearing_only : handler.replyPolicy = .replyBearingOnly
  exactly_one_reply : ∀ replySubject requestSubject payload requestHeaders,
    subjectMatches handler.subject requestSubject →
    handler.contract.accepts requestSubject payload = true →
    ∃ response : Response,
      handler.respond (some replySubject) requestSubject payload requestHeaders = [response]

/-- The echo handler as a request/response handler: it is reply-bearing only and
returns the request payload in one headerless response. -/
def echoRequestResponse : RequestResponse where
  handler := echoHandler
  reply_bearing_only := rfl
  exactly_one_reply := by
    intro inbox subject payload requestHeaders _ _
    exact ⟨{ headers := none, bytes := payload }, rfl⟩

/-- A reply-less, zero-response specialization of a handler: its reply policy is
`replylessOnly`, and every accepted request produces no response. -/
structure Alert where
  handler : Handler
  replyless_only : handler.replyPolicy = .replylessOnly
  zero_responses : ∀ requestSubject payload requestHeaders,
    subjectMatches handler.subject requestSubject →
    handler.contract.accepts requestSubject payload = true →
    handler.respond none requestSubject payload requestHeaders = []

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
  respond := fun reply _ payload _ =>
    match reply with
    | some _ => [{ headers := none, bytes := payload }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ hpolicy _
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
  respond := fun reply _ payload _ =>
    match reply with
    | some _ => [{ headers := none, bytes := payload }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ hpolicy _
    cases reply with
    | none => simp [ReplyPolicy.permits] at hpolicy
    | some _ => rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ hpolicy _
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
    intro reply requestSubject payload requestHeaders hmatch hpolicy haccepted
    exact wildcardLike.fulfills reply requestSubject payload requestHeaders hmatch hpolicy haccepted
  silent_without_reply := by
    intro requestSubject payload requestHeaders hmatch hpolicy haccepted
    exact wildcardLike.silent_without_reply requestSubject payload requestHeaders hmatch hpolicy
      haccepted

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
    intro reply requestSubject payload requestHeaders hmatch hpolicy haccepted
    exact workersEchoA.fulfills reply requestSubject payload requestHeaders hmatch hpolicy haccepted
  silent_without_reply := by
    intro requestSubject payload requestHeaders hmatch hpolicy haccepted
    exact workersEchoA.silent_without_reply requestSubject payload requestHeaders hmatch hpolicy
      haccepted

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
