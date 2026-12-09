/-
  Focused checks for the header-aware service model in `Nats.Service`.

  The checks are pure: they drive the exact and wildcard request transitions,
  the handler callback, `completeWith`, a concrete response relation, the
  wildcard fulfillment/completion projection, and the service error header
  formatter with literal header blocks and payloads.  They need no broker and no
  transport; the on-the-wire header path is exercised by the transport packages'
  service header scenarios.
-/
import Nats.Service.Session
import NatsTest.Harness

namespace NatsTest.Service

open NatsTest
open Nats.Wire

/-- A nonempty inbound header block: one `X-Request` field carrying `marker`. -/
def requestBlock : Nats.Headers.HeaderBlock :=
  { status := none, fields := [(viewOfString "X-Request", viewOfString "marker")] }

/-- A present but empty header block.  It is a value in its own right, distinct
from an absent block (`none`). -/
def emptyBlock : Nats.Headers.HeaderBlock := { status := none, fields := [] }

/-- The present nonempty block. -/
def requestHeader : Option Nats.Headers.HeaderBlock := some requestBlock

/-- The present empty block. -/
def emptyHeader : Option Nats.Headers.HeaderBlock := some emptyBlock

/-- A block with the right key and a different value: well formed, but not the
block the example relation requires. -/
def wrongBlock : Nats.Headers.HeaderBlock :=
  { status := none, fields := [(viewOfString "X-Request", viewOfString "other")] }

/-- The payload every example request carries. -/
def pingPayload : ByteArray := "ping".toUTF8

/-- One publish tuple's response flattened to its optional header block and
bytes, so a check can compare it without a `BEq` instance on `Response`. -/
def viewResponse (entry : Nat × String × Nats.Service.Response) :
    Nat × String × Option Nats.Headers.HeaderBlock × ByteArray :=
  (entry.1, entry.2.1, entry.2.2.headers, entry.2.2.bytes)

/-- Flatten a publish projection to the fields a check compares. -/
def viewPublishes (published : List (Nat × String × Nats.Service.Response)) :
    List (Nat × String × Option Nats.Headers.HeaderBlock × ByteArray) :=
  published.map viewResponse

/-- The tag of one wildcard effect, so a check can read the effect order without
a `DecidableEq` instance on the header-bearing constructor. -/
def effectTag : Nats.Service.Wildcard.Session.Effect → String
  | .publish _ _ _ _ => "publish"
  | .handled _ _ => "handled"
  | .closed => "closed"

/-! ## Request transitions copy inbound headers into the pending entry -/

/-- An accepted exact request keeps the inbound header block in its `scheduled`
pending entry, an absent block stays absent, and `none` is not the same value as
a present empty block. -/
def copiesHeadersIntoPending : IO Result :=
  let service := Nats.Service.echoService
  let request : Nats.Service.Request :=
    { id := 1
      subject := "echo"
      reply := some "_INBOX.1"
      payload := pingPayload
      headers := requestHeader }
  let absent : Nats.Service.Request := { request with headers := none }
  let withHeaders := Nats.Service.Session.step service {} (.request request)
  let withAbsent := Nats.Service.Session.step service {} (.request absent)
  let scheduledHeaders := withHeaders.scheduled.map (fun entry => entry.headers)
  let absentHeaders := withAbsent.scheduled.map (fun entry => entry.headers)
  check
    "service: an accepted request copies its header block into the pending entry"
    (scheduledHeaders == some requestHeader &&
      absentHeaders == some none &&
      requestHeader != (none : Option Nats.Headers.HeaderBlock) &&
      emptyHeader != (none : Option Nats.Headers.HeaderBlock) &&
      requestHeader != emptyHeader)
    s!"scheduled headers {repr scheduledHeaders}, absent headers {repr absentHeaders}"

/-- An accepted wildcard request keeps the inbound header block in the pending
entry its transition stores. -/
def copiesHeadersIntoWildcardPending : IO Result :=
  let handler := Nats.Service.Wildcard.echoHandler
  let service := Nats.Service.Wildcard.Service.ofHandlers [handler]
  let request : Nats.Service.Wildcard.Request :=
    { id := 2
      subject := "echo"
      reply := some "_INBOX.2"
      payload := pingPayload
      headers := requestHeader }
  let outcome := Nats.Service.Wildcard.Session.step service {}
    (.request request handler (List.mem_singleton_self handler))
  let stored := outcome.state.pending.map (fun entry => entry.headers)
  check
    "service: an accepted wildcard request copies its header block into the pending entry"
    (stored == [requestHeader])
    s!"stored headers {repr stored}"

/-! ## The handler callback receives the stored headers -/

/-- A handler whose answer carries the stored header block and echoes the
request payload, so the check below observes the header argument rather than a
hardcoded block. `relates` constrains the bytes only; the block the answer
carries is whatever the caller passed in. -/
def headerEchoHandler : Nats.Service.Handler where
  subject := "echo.headers"
  contract :=
    { accepts := fun _ => true
      relates := fun payload _ bytes => bytes = payload }
  respond := fun payload headers _ =>
    pure ⟨{ headers := headers, bytes := payload }, rfl⟩

/-- A service routing `echo.headers` to `headerEchoHandler`. -/
def headerService : Nats.Service.Service where
  handlerFor := fun subject =>
    if subject = "echo.headers" then some headerEchoHandler else none
  handlerFor_is_keyed := by
    intro subject handler found
    by_cases hsubject : subject = "echo.headers"
    · rw [hsubject] at found ⊢
      rw [ite_eq_left rfl] at found
      simp only [Option.some.injEq] at found
      rw [← found]
      rfl
    · rw [ite_eq_right hsubject] at found
      cases found

/-- The handler is called with the stored pending entry's payload and header
block, and its typed answer carries exactly that block and the payload bytes:
a request whose stored block is present yields that block, and one whose stored
block is absent yields `none`, so the check fails if the pending header is
dropped or replaced with a hardcoded block. -/
def handlerReceivesStoredHeaders : IO Result :=
  let request : Nats.Service.Request :=
    { id := 3
      subject := "echo.headers"
      reply := some "_INBOX.3"
      payload := pingPayload
      headers := requestHeader }
  let absent : Nats.Service.Request := { request with id := 4, headers := none }
  match (Nats.Service.Session.step headerService {} (.request request)).scheduled,
      (Nats.Service.Session.step headerService {} (.request absent)).scheduled with
  | some pending, some pendingAbsent => do
    let answer ← pending.handler.respond pending.payload pending.headers pending.accepted
    let answerAbsent ←
      pendingAbsent.handler.respond pendingAbsent.payload pendingAbsent.headers
        pendingAbsent.accepted
    check
      "service: the handler answers with the stored pending headers, present or absent"
      (answer.response.headers == requestHeader &&
        answer.response.bytes == pending.payload &&
        answerAbsent.response.headers == (none : Option Nats.Headers.HeaderBlock) &&
        answerAbsent.response.bytes == pendingAbsent.payload)
      s!"with headers {repr answer.response.headers}, without {repr answerAbsent.response.headers}"
  | _, _ => check
      "service: the handler answers with the stored pending headers, present or absent" false
      "a request was not scheduled"

/-! ## The service error formatter binds exactly its two fields -/

/-- The values a block binds to `key`, in field order.  A missing key yields the
empty list and a duplicate key yields more than one value, so a check can tell
either apart from the single expected binding. -/
def valuesOfKey (block : Nats.Headers.HeaderBlock) (key : String) : List Nats.Wire.View :=
  (block.fields.filter (fun field => field.1 == viewOfString key)).map (fun field => field.2)

/-- The keys a block carries that are neither `Nats-Service-Error` nor
`Nats-Service-Error-Code`. -/
def unexpectedErrorKeys (block : Nats.Headers.HeaderBlock) : List Nats.Wire.View :=
  (block.fields.filter (fun field =>
      field.1 != viewOfString "Nats-Service-Error" &&
        field.1 != viewOfString "Nats-Service-Error-Code")).map (fun field => field.1)

/-- The formatter binds exactly the supplied description and the canonical signed
decimal text of the code: each key holds one value, a positive, negative and zero
code each render as their expected literal, and the block carries no status line
and no other field. -/
def formatErrorHeadersBindsFields : IO Result :=
  let positive := Nats.Service.formatErrorHeaders 400 "bad request"
  let negative := Nats.Service.formatErrorHeaders (-7) "no such endpoint"
  let zero := Nats.Service.formatErrorHeaders 0 "zero"
  let binds (block : Nats.Headers.HeaderBlock) (description code : String) : Bool :=
    block.status == (none : Option Nats.Headers.HeaderStatus) &&
      block.fields.length == 2 &&
      (unexpectedErrorKeys block).isEmpty &&
      valuesOfKey block "Nats-Service-Error" == [viewOfString description] &&
      valuesOfKey block "Nats-Service-Error-Code" == [viewOfString code]
  check
    "service: the error formatter binds the description and canonical signed decimal code with no other fields"
    (binds positive "bad request" "400" &&
      binds negative "no such endpoint" "-7" &&
      binds zero "zero" "0")
    s!"positive {repr positive.fields}, negative {repr negative.fields}, zero {repr zero.fields}"

/-! ## `completeWith` projects the answer's exact response -/

/-- The pending entry the completion checks consume: an echo request at id 3
carrying the nonempty block. -/
def exactPending : Nats.Service.Pending :=
  { id := 3
    reply := "_INBOX.3"
    payload := pingPayload
    headers := requestHeader
    handler := Nats.Service.echoHandler
    accepted := rfl }

/-- The well-formed state holding exactly that pending entry. -/
def exactState : Nats.Service.State :=
  { seenIds := [3]
    pending := [exactPending]
    pending_ids_nodup := by simp [exactPending]
    pending_ids_seen := by
      intro entry hentry
      simp only [List.mem_singleton] at hentry
      rw [hentry]
      simp [exactPending] }

/-- Completing the pending entry with an answer publishes exactly the answer's
header block and bytes for the stored id and reply. -/
def completeWithProjectsResponse : IO Result :=
  let answer : Nats.Service.Answer exactPending.handler.contract exactPending.payload :=
    ⟨{ headers := requestHeader, bytes := exactPending.payload }, rfl⟩
  let completed :=
    Nats.Service.Session.completeWith Nats.Service.echoService exactState exactPending answer
  let published := viewPublishes (Nats.Service.Session.publishes completed.effects)
  check
    "service: completeWith publishes the answer's exact headers and bytes for the stored reply"
    (published == [(3, "_INBOX.3", requestHeader, exactPending.payload)])
    s!"published {repr published}"

/-- A completion carrying no answer publishes nothing. -/
def noAnswerPublishesNothing : IO Result :=
  let completed :=
    Nats.Service.Session.step Nats.Service.echoService exactState (.complete 3 none)
  let published := Nats.Service.Session.publishes completed.effects
  check
    "service: a no-answer completion publishes nothing"
    (published.isEmpty)
    s!"published {published.length} responses"

/-! ## One relation accepts the required block and rejects every near miss -/

/-- The boolean detector the example contract runs: the required block and an
echoed body. -/
def requiredHolds (payload : ByteArray) (headers : Option Nats.Headers.HeaderBlock)
    (bytes : ByteArray) : Bool :=
  (headers == requestHeader) && (bytes == payload)

/-- The example contract: the response must carry the required block and echo
the request payload. -/
def requiredContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun payload headers bytes => requiredHolds payload headers bytes = true

/-- The relation holds for the required block and body, and fails for an absent
block, a present empty block, a wrong field value and a wrong body: the positive
control runs beside every rejection. -/
def relationAcceptsAndRejects : IO Result :=
  let payload := "ack".toUTF8
  let accepts (headers : Option Nats.Headers.HeaderBlock) (bytes : ByteArray) : Bool :=
    requiredHolds payload headers bytes
  check
    "service: the relation accepts the required block and rejects none, the empty block, a wrong field and a wrong body"
    (accepts requestHeader payload &&
      !accepts none payload &&
      !accepts emptyHeader payload &&
      !accepts (some wrongBlock) payload &&
      !accepts requestHeader "nack".toUTF8)
    s!"accepts required {accepts requestHeader payload}, none {accepts none payload}, empty {accepts emptyHeader payload}, wrong field {accepts (some wrongBlock) payload}, wrong body {accepts requestHeader "nack".toUTF8}"

/-! ## Wildcard fulfillment and completion -/

/-- A response with the nonempty block. -/
def headedResponse : Nats.Service.Response := { headers := requestHeader, bytes := "one".toUTF8 }

/-- A response with no header block: it remains a `PUB`-shaped response. -/
def headerlessResponse : Nats.Service.Response := { headers := none, bytes := "two".toUTF8 }

/-- A wildcard contract whose reply-bearing answer is exactly the two typed
responses and whose replyless answer is empty. -/
def multiContract : Nats.Service.Wildcard.Contract where
  accepts := fun _ _ => true
  relates := fun reply _ _ responses =>
    match reply with
    | some _ => responses = [headedResponse, headerlessResponse]
    | none => responses = []

/-- A wildcard handler that returns the two typed responses for a reply-bearing
request and nothing for a replyless one. -/
def multiHandler : Nats.Service.Wildcard.Handler where
  subject := "multi"
  subject_valid := rfl
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .either
  contract := multiContract
  respond := fun reply _ _ _ =>
    match reply with
    | some _ => [headedResponse, headerlessResponse]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ _ _
    cases reply <;> rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ _ _
    rfl

/-- The reply-bearing pending entry for `multiHandler`. -/
def multiPending : Nats.Service.Wildcard.Pending where
  id := 9
  subject := "multi"
  reply := some "_INBOX.9"
  payload := "ask".toUTF8
  headers := requestHeader
  handler := multiHandler
  subject_matches := Nats.subjectMatches_exact_of_publish "multi" (by decide)
  reply_policy_accepted := rfl
  accepted := rfl

/-- The replyless pending entry for the same handler. -/
def replylessPending : Nats.Service.Wildcard.Pending where
  id := 10
  subject := "multi"
  reply := none
  payload := "ask".toUTF8
  headers := requestHeader
  handler := multiHandler
  subject_matches := Nats.subjectMatches_exact_of_publish "multi" (by decide)
  reply_policy_accepted := rfl
  accepted := rfl

/-- Wildcard fulfillment preserves both typed responses and their proofs, and
completion projects both to the stored reply in handler order, including the
headerless response as a present `none` block. -/
def wildcardFulfillmentPreservesResponses : IO Result :=
  let answer :=
    multiHandler.fulfill (some "_INBOX.9") "multi" "ask".toUTF8 requestHeader
      (Nats.subjectMatches_exact_of_publish "multi" (by decide)) rfl rfl
  let published :=
    viewPublishes (Nats.Service.Wildcard.Session.publishes
      (Nats.Service.Wildcard.Session.completionEffects multiPending))
  let projected := answer.responses.map (fun response => (response.headers, response.bytes))
  check
    "service: wildcard fulfillment and completion preserve both typed responses"
    (published == [(9, "_INBOX.9", requestHeader, "one".toUTF8),
                   (9, "_INBOX.9", none, "two".toUTF8)] &&
      projected == [(requestHeader, "one".toUTF8), (none, "two".toUTF8)])
    s!"published {repr published}, projected {repr projected}"

/-- Wildcard completion of a replyless entry remains exactly one handled
notification and publishes nothing. -/
def wildcardReplylessStaysHandled : IO Result :=
  let effects := Nats.Service.Wildcard.Session.completionEffects replylessPending
  let published := Nats.Service.Wildcard.Session.publishes effects
  check
    "service: wildcard replyless completion stays one handled notification with no publications"
    (effects.map effectTag == ["handled"] && published.isEmpty)
    s!"tags {repr (effects.map effectTag)}, published {published.length}"

/-- Every check, in order. -/
def run : IO (List Result) := do
  let copiesExact ← copiesHeadersIntoPending
  let copiesWildcard ← copiesHeadersIntoWildcardPending
  let handlerHeaders ← handlerReceivesStoredHeaders
  let completeWith ← completeWithProjectsResponse
  let noAnswer ← noAnswerPublishesNothing
  let relation ← relationAcceptsAndRejects
  let wildcardFulfillment ← wildcardFulfillmentPreservesResponses
  let wildcardReplyless ← wildcardReplylessStaysHandled
  let formatter ← formatErrorHeadersBindsFields
  return [copiesExact, copiesWildcard, handlerHeaders, completeWith, noAnswer, relation,
    wildcardFulfillment, wildcardReplyless, formatter]

end NatsTest.Service
