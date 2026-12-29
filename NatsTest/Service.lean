/-
  Focused checks for the header-aware service model in `Nats.Service`.

  The checks are pure: they drive the exact and wildcard request transitions,
  the handler callback, `completeWith`, a concrete response relation, the
  wildcard fulfillment/completion projection, the service error header
  formatter and typed service-error parser with literal header blocks and
  payloads, the ADR-32 error-response helper, the micro definition's name,
  SemVer version, discovery prefix and queue-group validation and configuration
  encoding, and the instrumented endpoint handler's return-time counters and
  error answers.  They need no broker and no transport; the on-the-wire header
  path is exercised by the transport packages' service header scenarios.
-/
import Nats.Service.Session
import Nats.Service.Micro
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

/-! ## The typed service-error parser and error response helper -/

/-- A header block built from literal string field pairs. -/
def blockOf (fields : List (String × String)) : Nats.Headers.HeaderBlock :=
  { status := none
    fields := fields.map fun field => (viewOfString field.1, viewOfString field.2) }

/-- Whether parsing `headers` yields the expected service error. -/
def parseServiceErrorOk (headers : Option Nats.Headers.HeaderBlock)
    (expected : Nats.Service.ServiceError) : Bool :=
  match Nats.Service.parseServiceError headers with
  | .ok parsed => parsed == expected
  | .error _ => false

/-- Whether parsing `headers` yields exactly the expected typed error. -/
def parseServiceErrorRefused (headers : Option Nats.Headers.HeaderBlock)
    (expected : Nats.Service.ServiceErrorParseError) : Bool :=
  match Nats.Service.parseServiceError headers with
  | .error error => decide (error = expected)
  | .ok _ => false

/-- The parser recovers the formatted positive, negative and zero codes with
plain, JSON-bearing and UTF-8 descriptions, and ignores an unrelated field. -/
def parseServiceErrorBindsFields : IO Result :=
  let cases : List (Int × String) :=
    [ (400, "bad request")
    , (-7, "{\"kind\":\"invalid\",\"field\":\"name\"}")
    , (0, "invalid café — name")
    , (500, "handler failed") ]
  let formattedOk := cases.all fun entry =>
    parseServiceErrorOk (some (Nats.Service.formatErrorHeaders entry.1 entry.2))
      { code := entry.1, description := entry.2 }
  let extraField := blockOf
    [ ("X-Trace", "trace-1")
    , ("Nats-Service-Error", "handler failed")
    , ("Nats-Service-Error-Code", "500") ]
  let extraOk := parseServiceErrorOk (some extraField)
    { code := 500, description := "handler failed" }
  check
    "service: parseServiceError binds positive, negative and zero codes with JSON and UTF-8 descriptions"
    (formattedOk && extraOk)
    s!"formatted cases {repr cases}, formatted ok {formattedOk}, extra field ok {extraOk}"

/-- Absent, unrelated, partial, duplicated, non-decimal, plus-signed, empty,
spaced and non-UTF-8 headers each yield their distinct typed refusal. -/
def parseServiceErrorRefusesMalformed : IO Result :=
  let invalidDescription : Nats.Headers.HeaderBlock :=
    { status := none
      fields :=
        [ (viewOfString "Nats-Service-Error",
            viewOfBytes (ByteArray.mk #[0xFF]))
        , (viewOfString "Nats-Service-Error-Code", viewOfString "500") ] }
  let cases : List (Option Nats.Headers.HeaderBlock ×
      Nats.Service.ServiceErrorParseError) :=
    [ (none, .notServiceError)
    , (some requestBlock, .notServiceError)
    , (some (blockOf [("Nats-Service-Error", "boom")]), .missingCode)
    , (some (blockOf [("Nats-Service-Error-Code", "500")]), .missingDescription)
    , (some (blockOf
        [ ("Nats-Service-Error", "one")
        , ("Nats-Service-Error", "two")
        , ("Nats-Service-Error-Code", "500") ]), .duplicateDescription)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "500")
        , ("Nats-Service-Error-Code", "501") ]), .duplicateCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "abc") ]), .invalidCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "+400") ]), .invalidCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "") ]), .invalidCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", " 400") ]), .invalidCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "-") ]), .invalidCode)
    , (some (blockOf
        [ ("Nats-Service-Error", "boom")
        , ("Nats-Service-Error-Code", "1.5") ]), .invalidCode)
    , (some invalidDescription, .invalidDescription)
    ]
  let results := cases.map fun entry => parseServiceErrorRefused entry.1 entry.2
  check
    "service: parseServiceError refuses absent, partial, duplicate, malformed and non-UTF-8 headers with distinct typed errors"
    (results.all id)
    s!"results {repr results}, cases {repr (cases.map fun entry => entry.2)}"

/-- Both error-response helpers pair `formatErrorHeaders`'s block with an empty
payload, including a parsed service error's own code and description. -/
def errorResponseCarriesFormattedHeaders : IO Result :=
  let direct := Nats.Service.serviceErrorResponse 500 "handler failed"
  let parsed := Nats.Service.errorResponse
    { code := -7, description := "no such endpoint" }
  let directOk :=
    direct.headers == some (Nats.Service.formatErrorHeaders 500 "handler failed") &&
      direct.bytes == ByteArray.empty
  let parsedOk :=
    parsed.headers == some (Nats.Service.formatErrorHeaders (-7) "no such endpoint") &&
      parsed.bytes == ByteArray.empty
  check
    "service: serviceErrorResponse and errorResponse use formatErrorHeaders with an empty payload"
    (directOk && parsedOk)
    s!"direct {repr direct.headers}, parsed {repr parsed.headers}, empty {directOk && parsedOk}"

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

/-! ## Micro definition validation and configuration -/

/-- A handler at `subject` that echoes the request payload. -/
def handlerAt (subject : String) : Nats.Service.Handler where
  subject := subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => request = response }
  respond := fun payload _ _ => pure ⟨{ headers := none, bytes := payload }, rfl⟩

/-- An endpoint at `subject` answering with `handlerAt subject`. -/
def endpointAt (subject : String) : Nats.Service.Micro.Endpoint where
  name := subject
  metadata := []
  handler := handlerAt subject

/-- A fixed clock: `build` reads a deterministic start instant and no
monotonic readings. -/
def fixedClock : Nats.Service.Micro.Clock where
  wallNow := pure 1764892800
  monotonicNanos := pure 0

/-- A clock whose wall-clock reads are counted, so a check can observe whether a
refused definition reached the start-time read. -/
def countingClock : IO (Nats.Service.Micro.Clock × IO.Ref Nat) := do
  let reads ← IO.mkRef (0 : Nat)
  let clock : Nats.Service.Micro.Clock :=
    { wallNow := do
        let current ← reads.get
        reads.set (current + 1)
        pure 1764892800
      monotonicNanos := pure 0 }
  pure (clock, reads)

/-- A minimal valid definition with the default prefix and no queue group. -/
def baseDefinition : Nats.Service.Micro.Definition where
  name := "svc"
  version := "1.0.0"

/-- Whether `build` refuses `definition` with exactly `expected`. -/
def refusedAs (clock : Nats.Service.Micro.Clock)
    (definition : Nats.Service.Micro.Definition)
    (expected : Nats.Service.Micro.BuildError) : IO Bool := do
  match ← Nats.Service.Micro.build clock definition with
  | .error error => pure (decide (error = expected))
  | .ok _ => pure false

/-- Empty, overlong and out-of-charset names are refused with `invalidName`,
while 1–64-character names from the accepted set build. -/
def buildRefusesInvalidNames : IO Result := do
  let sixtyFour := String.ofList (List.replicate 64 'a')
  let sixtyFive := String.ofList (List.replicate 65 'a')
  let validNames := ["a", "Z", "0", "a_b-C9", sixtyFour]
  let invalidNames := ["", sixtyFive, "has space", "has.dot", "has/slash", "name$"]
  let mut invalidOk := true
  let mut wrongInvalid : List String := []
  for name in invalidNames do
    let refused ← refusedAs fixedClock { baseDefinition with name := name }
      (.invalidName name)
    if !refused then
      invalidOk := false
      wrongInvalid := wrongInvalid ++ [name]
  let mut validOk := true
  let mut wrongValid : List String := []
  for name in validNames do
    match ← Nats.Service.Micro.build fixedClock { baseDefinition with name := name } with
    | .ok _ => pure ()
    | .error error =>
      validOk := false
      wrongValid := wrongValid ++ [s!"{name}: {error.message}"]
  check
    "micro: build refuses invalid service names with invalidName and accepts 1–64 charset names"
    (invalidOk && validOk)
    s!"unexpectedly accepted {repr wrongInvalid}, unexpectedly refused {repr wrongValid}"

/-- Versions outside the SemVer 2.0 grammar are refused with `invalidVersion`,
including empty, missing/extra components, leading zeros, a leading `v`, and
malformed prerelease or build sections; valid forms with prerelease and build
metadata build. -/
def buildValidatesSemVer : IO Result := do
  let invalidVersions := [
    "", "1.2", "1.2.3.4", "01.2.3", "1.02.3", "1.2.03", "v1.2.3",
    "1.2.3-", "1.2.3+", "1.2.3-01", "1.2.3-alpha..1", "1.2.3+build..1",
    "1.2.3-alpha_1", " 1.2.3", "1.2.3 ", "1.2.3+meta+more", "1.2.3-alpha+"]
  let validVersions := [
    "0.0.0", "1.2.3", "10.20.30", "1.2.3-0", "1.2.3-alpha", "1.2.3-alpha.1",
    "1.2.3-0.3.7", "1.2.3-x.7.z.92", "1.2.3-01a", "1.2.3-alpha-beta",
    "1.2.3--", "1.2.3+build", "1.2.3+001", "1.2.3-alpha.1+build.1",
    "1.2.3-x-y.z+build-meta.1"]
  let mut invalidOk := true
  let mut wrongInvalid : List String := []
  for version in invalidVersions do
    let refused ← refusedAs fixedClock { baseDefinition with version := version }
      (.invalidVersion version)
    if !refused then
      invalidOk := false
      wrongInvalid := wrongInvalid ++ [version]
  let mut validOk := true
  let mut wrongValid : List String := []
  for version in validVersions do
    match ← Nats.Service.Micro.build fixedClock
        { baseDefinition with version := version } with
    | .ok _ => pure ()
    | .error error =>
      validOk := false
      wrongValid := wrongValid ++ [s!"{version}: {error.message}"]
  check
    "micro: build validates SemVer versions and accepts prerelease and build metadata"
    (invalidOk && validOk)
    s!"unexpectedly accepted {repr wrongInvalid}, unexpectedly refused {repr wrongValid}"

/-- Wildcards, empty tokens and spaces in the discovery prefix are refused with
`invalidDiscoveryPrefix`; empty, spaced, dotted and wildcard queue groups are
refused with `invalidQueueGroup`; a configured group and a mixed-case prefix
build and are carried on `Micro`. -/
def buildValidatesPrefixAndQueueGroup : IO Result := do
  let invalidPrefixes :=
    ["", "$SRV.*", "$SRV.>", "bad..prefix", ".bad", "bad.", "has space", "a.*.b"]
  let mut prefixOk := true
  let mut badPrefix : List String := []
  for candidate in invalidPrefixes do
    let refused ← refusedAs fixedClock
      { baseDefinition with discoveryPrefix := candidate }
      (.invalidDiscoveryPrefix candidate)
    if !refused then
      prefixOk := false
      badPrefix := badPrefix ++ [candidate]
  let invalidGroups : List String := ["", "has space", "a.b", "a*", "a>"]
  let mut queueOk := true
  let mut badQueue : List String := []
  for group in invalidGroups do
    let refused ← refusedAs fixedClock
      { baseDefinition with queueGroup := some group } (.invalidQueueGroup group)
    if !refused then
      queueOk := false
      badQueue := badQueue ++ [group]
  let configuredResult ← Nats.Service.Micro.build fixedClock
    { baseDefinition with discoveryPrefix := "Custom.SRV", queueGroup := some "workers" }
  let configuredOk := match configuredResult with
    | .ok micro =>
      decide (micro.queueGroup = some "workers") &&
        micro.subjects == [
          "Custom.SRV.PING", s!"Custom.SRV.PING.svc", s!"Custom.SRV.PING.svc.{micro.id}",
          "Custom.SRV.INFO", s!"Custom.SRV.INFO.svc", s!"Custom.SRV.INFO.svc.{micro.id}",
          "Custom.SRV.STATS", s!"Custom.SRV.STATS.svc", s!"Custom.SRV.STATS.svc.{micro.id}"]
    | .error _ => false
  let defaultResult ← Nats.Service.Micro.build fixedClock baseDefinition
  let defaultQueueOk := match defaultResult with
    | .ok micro => decide (micro.queueGroup = none)
    | .error _ => false
  check
    "micro: build refuses invalid discovery prefixes and queue groups and carries valid values on Micro"
    (prefixOk && queueOk && configuredOk && defaultQueueOk)
    s!"accepted prefixes {repr badPrefix}, accepted queue groups {repr badQueue}, configured {configuredOk}, default {defaultQueueOk}"

/-- Each validation refusal names the first failing check in order — name,
version, discovery prefix, queue group, reserved subject, duplicate subject —
and every refusal returns before the wall clock is read. -/
def buildValidationOrder : IO Result := do
  let (clock, reads) ← countingClock
  let cases : List (Nats.Service.Micro.Definition × Nats.Service.Micro.BuildError) :=
    [ ({ baseDefinition with name := "", version := "bad", discoveryPrefix := "", queueGroup := some "" }, .invalidName "")
    , ({ baseDefinition with version := "bad", discoveryPrefix := "", queueGroup := some "" }, .invalidVersion "bad")
    , ({ baseDefinition with discoveryPrefix := "", queueGroup := some "" },
        .invalidDiscoveryPrefix "")
    , ({ baseDefinition with queueGroup := some "", endpoints := [endpointAt "$SRV.INFO"] },
        .invalidQueueGroup "")
    , ({ baseDefinition with endpoints := [endpointAt "$SRV.INFO", endpointAt "$SRV.INFO"] },
        .reservedSubject "$SRV.INFO")
    , ({ baseDefinition with endpoints := [endpointAt "a.b", endpointAt "a.b"] },
        .duplicateSubject "a.b")
    ]
  let mut allOk := true
  let mut wrong := 0
  for entry in cases do
    let refused ← refusedAs clock entry.1 entry.2
    if !refused then
      allOk := false
      wrong := wrong + 1
  let readCount ← reads.get
  check
    "micro: validation order is name, version, prefix, queue group, reserved subject, duplicate subject before reading the clock"
    (allOk && readCount == 0)
    s!"wrong refusals {wrong}, wall clock reads {readCount}"

/-- The default definition keeps the nine `$SRV` discovery keys; a configured
prefix is used verbatim including case in every key and nowhere uses `$SRV`;
reserved-subject refusal follows the configured keys, and the default-prefix
subject is allowed as an endpoint under another prefix. -/
def configuredDiscoveryPrefix : IO Result := do
  match ← Nats.Service.Micro.build fixedClock baseDefinition with
  | .error error =>
    check
      "micro: discovery subjects use the configured prefix and reserved checks follow it"
      false s!"the default definition was refused: {error.message}"
  | .ok defaultMicro =>
    let expectedDefault :=
      [ "$SRV.PING", s!"$SRV.PING.svc", s!"$SRV.PING.svc.{defaultMicro.id}"
      , "$SRV.INFO", s!"$SRV.INFO.svc", s!"$SRV.INFO.svc.{defaultMicro.id}"
      , "$SRV.STATS", s!"$SRV.STATS.svc", s!"$SRV.STATS.svc.{defaultMicro.id}" ]
    let defaultOk := defaultMicro.subjects == expectedDefault
    match ← Nats.Service.Micro.build fixedClock
        { baseDefinition with discoveryPrefix := "Custom.SRV" } with
    | .error error =>
      check
        "micro: discovery subjects use the configured prefix and reserved checks follow it"
        false s!"the configured definition was refused: {error.message}"
    | .ok configuredMicro =>
      let expectedConfigured :=
        [ "Custom.SRV.PING", s!"Custom.SRV.PING.svc",
          s!"Custom.SRV.PING.svc.{configuredMicro.id}"
        , "Custom.SRV.INFO", s!"Custom.SRV.INFO.svc",
          s!"Custom.SRV.INFO.svc.{configuredMicro.id}"
        , "Custom.SRV.STATS", s!"Custom.SRV.STATS.svc",
          s!"Custom.SRV.STATS.svc.{configuredMicro.id}" ]
      let configuredOk := configuredMicro.subjects == expectedConfigured &&
        configuredMicro.subjects.all (fun subject => subject.startsWith "Custom.SRV.") &&
        !configuredMicro.subjects.any (fun subject => subject.startsWith "$SRV.")
      let reservedConfigured ← refusedAs fixedClock
        { baseDefinition with discoveryPrefix := "Custom.SRV", endpoints := [endpointAt "Custom.SRV.INFO"] }
        (.reservedSubject "Custom.SRV.INFO")
      let caseResult ← Nats.Service.Micro.build fixedClock
        { baseDefinition with discoveryPrefix := "Custom.SRV", endpoints := [endpointAt "custom.srv.INFO"] }
      let caseHonored := match caseResult with
        | .ok micro =>
          micro.subjects.contains "custom.srv.INFO" && micro.subjects.length == 10
        | .error _ => false
      let defaultEndpointResult ← Nats.Service.Micro.build fixedClock
        { baseDefinition with discoveryPrefix := "Custom.SRV", endpoints := [endpointAt "$SRV.INFO"] }
      let defaultEndpointAllowed := match defaultEndpointResult with
        | .ok micro =>
          micro.subjects.contains "$SRV.INFO" && micro.subjects.length == 10 &&
            !micro.subjects.contains "$SRV.STATS"
        | .error _ => false
      let reservedDefault ← refusedAs fixedClock
        { baseDefinition with endpoints := [endpointAt "$SRV.INFO"] }
        (.reservedSubject "$SRV.INFO")
      check
        "micro: discovery subjects use the configured prefix verbatim and reserved checks follow the configured keys"
        (defaultOk && configuredOk && reservedConfigured && caseHonored &&
          defaultEndpointAllowed && reservedDefault)
        s!"default {defaultOk}, configured {configuredOk}, reserved configured {reservedConfigured}, case {caseHonored}, default-prefix endpoint under configured {defaultEndpointAllowed}, default reserved {reservedDefault}"

/-- One echo endpoint used by the encoding checks. -/
def encodingEndpoint : Nats.Service.Micro.Endpoint where
  name := "echo"
  metadata := []
  handler := Nats.Service.echoHandler

/-- The definition the encoding checks render: defaults plus one echo endpoint. -/
def encodingDefinition : Nats.Service.Micro.Definition where
  name := "svc"
  version := "1.0.0"
  endpoints := [encodingEndpoint]

/-- A minimal stats entry, all counters and timings zero. -/
def zeroStats : Nats.Service.Micro.EndpointStats := {}

/-- With default definition fields, `PING`, `INFO` and `STATS` render the base
bytes, including `queue_group: ""`. -/
def defaultEncodingUnchanged : IO Result :=
  let ping := Nats.Service.Micro.encodePing encodingDefinition "id1"
  let info := Nats.Service.Micro.encodeInfo encodingDefinition "id1"
  let stats := Nats.Service.Micro.encodeStats encodingDefinition "id1"
    "2025-01-01T00:00:00Z" [zeroStats]
  let expectedPing :=
    "{\"type\":\"io.nats.micro.v1.ping_response\",\"name\":\"svc\",\"id\":\"id1\",\"version\":\"1.0.0\",\"metadata\":{}}"
  let expectedInfo :=
    "{\"type\":\"io.nats.micro.v1.info_response\",\"name\":\"svc\",\"id\":\"id1\",\"version\":\"1.0.0\",\"metadata\":{},\"description\":\"\",\"endpoints\":[{\"name\":\"echo\",\"subject\":\"echo\",\"queue_group\":\"\",\"metadata\":{}}]}"
  let expectedStats :=
    "{\"type\":\"io.nats.micro.v1.stats_response\",\"name\":\"svc\",\"id\":\"id1\",\"version\":\"1.0.0\",\"metadata\":{},\"endpoints\":[{\"name\":\"echo\",\"subject\":\"echo\",\"queue_group\":\"\",\"num_requests\":0,\"num_errors\":0,\"last_error\":\"\",\"data\":{\"in_flight\":0},\"processing_time\":0,\"average_processing_time\":0}],\"started\":\"2025-01-01T00:00:00Z\"}"
  check
    "micro: default INFO, STATS and PING responses are byte-identical to base with an empty queue_group"
    (ping == expectedPing && info == expectedInfo && stats == expectedStats)
    s!"ping {repr ping}, info {repr info}, stats {repr stats}"

/-- A configured queue group appears in every `INFO` and `STATS` endpoint entry
in place of the empty default. -/
def configuredQueueGroupEncoding : IO Result :=
  let definition := { encodingDefinition with queueGroup := some "workers" }
  let info := Nats.Service.Micro.encodeInfo definition "id1"
  let stats := Nats.Service.Micro.encodeStats definition "id1"
    "2025-01-01T00:00:00Z" [zeroStats]
  let expectedInfo :=
    "{\"type\":\"io.nats.micro.v1.info_response\",\"name\":\"svc\",\"id\":\"id1\",\"version\":\"1.0.0\",\"metadata\":{},\"description\":\"\",\"endpoints\":[{\"name\":\"echo\",\"subject\":\"echo\",\"queue_group\":\"workers\",\"metadata\":{}}]}"
  let expectedStats :=
    "{\"type\":\"io.nats.micro.v1.stats_response\",\"name\":\"svc\",\"id\":\"id1\",\"version\":\"1.0.0\",\"metadata\":{},\"endpoints\":[{\"name\":\"echo\",\"subject\":\"echo\",\"queue_group\":\"workers\",\"num_requests\":0,\"num_errors\":0,\"last_error\":\"\",\"data\":{\"in_flight\":0},\"processing_time\":0,\"average_processing_time\":0}],\"started\":\"2025-01-01T00:00:00Z\"}"
  check
    "micro: INFO and STATS report the configured queue group for endpoint entries"
    (info == expectedInfo && stats == expectedStats)
    s!"info {repr info}, stats {repr stats}"

/-- A clock yielding a fixed wall instant and the supplied monotonic readings in
order, so a check can pin a handler's measured duration. -/
def scriptedMonotonicClock (readings : List Nat) :
    IO (Nats.Service.Micro.Clock × IO.Ref (List Nat)) := do
  let remaining ← IO.mkRef readings
  let clock : Nats.Service.Micro.Clock :=
    { wallNow := pure 1764892800
      monotonicNanos := do
        let current ← remaining.get
        match current with
        | next :: rest =>
          remaining.set rest
          pure next
        | [] => pure 0 }
  pure (clock, remaining)

/-- Ask the built micro service's own `$SRV.STATS` handler for a fresh STATS
response through its exact-key session. -/
def serviceStatsBytes (service : Nats.Service.Service) : IO ByteArray := do
  let request : Nats.Service.Request :=
    { id := 9001
      subject := "$SRV.STATS"
      reply := some "_INBOX.stats"
      payload := ByteArray.empty
      headers := none }
  match (Nats.Service.Session.step service {} (.request request)).scheduled with
  | none => throw (IO.userError "the $SRV.STATS request was not scheduled")
  | some pending =>
    let answer ← pending.handler.respond pending.payload pending.headers pending.accepted
    pure answer.response.bytes

/-- The encoded STATS response bytes for one endpoint entry and a built micro
service. -/
def expectedStatsBytes (definition : Nats.Service.Micro.Definition)
    (micro : Nats.Service.Micro.Micro)
    (entry : Nats.Service.Micro.EndpointStats) : ByteArray :=
  (Nats.Service.Micro.encodeStats definition micro.id micro.started [entry]).toUTF8

/-- Schedule one exact endpoint request against a built micro service and give
back the pending entry carrying its acceptance proof. -/
def invokeEndpoint (service : Nats.Service.Service) (subject : String)
    (payload : ByteArray) : IO Nats.Service.Pending := do
  let request : Nats.Service.Request :=
    { id := 1
      subject := subject
      reply := some "_INBOX.endpoint"
      payload := payload
      headers := none }
  match (Nats.Service.Session.step service {} (.request request)).scheduled with
  | none => throw (IO.userError s!"the request on {subject} was not scheduled")
  | some pending => pure pending

/-- While an endpoint handler runs, only `in_flight` is raised; on its return
`num_requests`, `processing_time` and the in-flight decrement are recorded, and
the normal answer keeps the handler's response relation. -/
def instrumentedCountersAtHandlerReturn : IO Result := do
  let microRef ← IO.mkRef (none : Option Nats.Service.Micro.Micro)
  let heldStats ← IO.mkRef (none : Option ByteArray)
  let (clock, _) ← scriptedMonotonicClock [100, 125]
  let probeHandler : Nats.Service.Handler :=
    { subject := "probe"
      contract :=
        { accepts := fun _ => true
          relates := fun request _ response => request = response }
      respond := fun payload _ _ => do
        match ← microRef.get with
        | none => throw (IO.userError "the micro service was not published")
        | some micro =>
          let during ← serviceStatsBytes micro.service
          heldStats.set (some during)
          pure ⟨{ headers := none, bytes := payload }, rfl⟩ }
  let definition : Nats.Service.Micro.Definition :=
    { name := "svc"
      version := "1.0.0"
      endpoints := [{ name := "probe", handler := probeHandler }] }
  match ← Nats.Service.Micro.build clock definition with
  | .error error =>
    check
      "service: endpoint counters update at handler return and only in_flight is raised while it runs"
      false s!"the definition was refused: {error.message}"
  | .ok micro =>
    microRef.set (some micro)
    let pending ← invokeEndpoint micro.service "probe" pingPayload
    let answer ←
      pending.handler.respond pending.payload pending.headers pending.accepted
    let during ← heldStats.get
    let after ← serviceStatsBytes micro.service
    let duringOk :=
      during == some (expectedStatsBytes definition micro { inFlight := 1 })
    let afterOk :=
      after == expectedStatsBytes definition micro
        { numRequests := 1, processingNanos := 25, inFlight := 0 }
    check
      "service: endpoint counters update at handler return and only in_flight is raised while it runs"
      (duringOk && afterOk &&
        answer.response.headers == (none : Option Nats.Headers.HeaderBlock) &&
        answer.response.bytes == pingPayload)
      s!"during ok {duringOk}, after ok {afterOk}, answer headers {repr answer.response.headers}, answer bytes {repr answer.response.bytes}"

/-- A raising endpoint handler is counted once as a request and once as an
error with its message and measured duration at return, and its answer is the
formatted ADR-32 error response with code 500 and an empty payload. -/
def instrumentedErrorAnswerAndCounters : IO Result := do
  let (clock, _) ← scriptedMonotonicClock [100, 125]
  let failingHandler : Nats.Service.Handler :=
    { subject := "fail"
      contract :=
        { accepts := fun _ => true
          relates := fun _ _ response => response = "ok".toUTF8 }
      respond := fun _ _ _ => throw (IO.userError "contract boom") }
  let definition : Nats.Service.Micro.Definition :=
    { name := "svc"
      version := "1.0.0"
      endpoints := [{ name := "fail", handler := failingHandler }] }
  match ← Nats.Service.Micro.build clock definition with
  | .error error =>
    check
      "service: a raising endpoint answers with the formatted ADR-32 error and records error counters at return"
      false s!"the definition was refused: {error.message}"
  | .ok micro =>
    let pending ← invokeEndpoint micro.service "fail" pingPayload
    let answer ←
      pending.handler.respond pending.payload pending.headers pending.accepted
    let after ← serviceStatsBytes micro.service
    let expectedEntry : Nats.Service.Micro.EndpointStats :=
      { numRequests := 1
        numErrors := 1
        lastError := some "contract boom"
        processingNanos := 25
        inFlight := 0 }
    let countersOk := after == expectedStatsBytes definition micro expectedEntry
    check
      "service: a raising endpoint answers with the formatted ADR-32 error and records error counters at return"
      (answer.response.headers ==
          some (Nats.Service.formatErrorHeaders 500 "contract boom") &&
        answer.response.bytes == ByteArray.empty && countersOk)
      s!"headers {repr answer.response.headers}, bytes {answer.response.bytes.size}, counters ok {countersOk}"

/-- The transport calls `respondWithPublish`; the wrapper passes the caller's
publisher through, accounts the call at return, and converts an exception from
a handler overriding that path into the formatted error answer. -/
def instrumentedRespondWithPublishPath : IO Result := do
  let (clock, _) ← scriptedMonotonicClock [200, 240]
  let published ← IO.mkRef ([] : List (String × ByteArray))
  let publishingHandler : Nats.Service.Handler :=
    { subject := "publish"
      contract :=
        { accepts := fun _ => true
          relates := fun _ _ response => response = "published".toUTF8 }
      respond := fun _ _ _ =>
        pure ⟨{ headers := none, bytes := "published".toUTF8 }, rfl⟩
      respondWithPublish := fun publish _ _ _ => do
        publish "side.subject" "side".toUTF8
        throw (IO.userError "publish boom") }
  let definition : Nats.Service.Micro.Definition :=
    { name := "svc"
      version := "1.0.0"
      endpoints := [{ name := "publish", handler := publishingHandler }] }
  match ← Nats.Service.Micro.build clock definition with
  | .error error =>
    check
      "service: the respondWithPublish wrapper passes the publisher through and converts failures"
      false s!"the definition was refused: {error.message}"
  | .ok micro =>
    let pending ← invokeEndpoint micro.service "publish" pingPayload
    let answer ← pending.handler.respondWithPublish
      (fun subject payload => do
        let entries ← published.get
        published.set (entries ++ [(subject, payload)]))
      pending.payload pending.headers pending.accepted
    let recorded ← published.get
    let after ← serviceStatsBytes micro.service
    let expectedEntry : Nats.Service.Micro.EndpointStats :=
      { numRequests := 1
        numErrors := 1
        lastError := some "publish boom"
        processingNanos := 40
        inFlight := 0 }
    let countersOk := after == expectedStatsBytes definition micro expectedEntry
    check
      "service: the respondWithPublish wrapper passes the publisher through and converts failures"
      (recorded == [("side.subject", "side".toUTF8)] &&
        answer.response.headers ==
          some (Nats.Service.formatErrorHeaders 500 "publish boom") &&
        answer.response.bytes == ByteArray.empty && countersOk)
      s!"published {repr recorded}, headers {repr answer.response.headers}, counters ok {countersOk}"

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
  let parserBinds ← parseServiceErrorBindsFields
  let parserRefuses ← parseServiceErrorRefusesMalformed
  let errorResponse ← errorResponseCarriesFormattedHeaders
  let names ← buildRefusesInvalidNames
  let versions ← buildValidatesSemVer
  let prefixQueue ← buildValidatesPrefixAndQueueGroup
  let order ← buildValidationOrder
  let prefixes ← configuredDiscoveryPrefix
  let defaultEncoding ← defaultEncodingUnchanged
  let configuredEncoding ← configuredQueueGroupEncoding
  let countersAtReturn ← instrumentedCountersAtHandlerReturn
  let errorAnswer ← instrumentedErrorAnswerAndCounters
  let publishPath ← instrumentedRespondWithPublishPath
  return [copiesExact, copiesWildcard, handlerHeaders, completeWith, noAnswer, relation,
    wildcardFulfillment, wildcardReplyless, formatter, parserBinds, parserRefuses,
    errorResponse, names, versions, prefixQueue, order, prefixes, defaultEncoding,
    configuredEncoding, countersAtReturn, errorAnswer, publishPath]

end NatsTest.Service
