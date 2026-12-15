/-
  KV10: a bucket's lifecycle reports its settings and per-key subject counts,
  updates its history and age without changing storage, refuses a storage-type
  change as the server's own error, and deletes the bucket and its consumers so
  the consumer name can be reused.

  The live scenario runs on one connection through the example's public client
  and reads the stream's raw configuration through a separate direct LeanIn
  observer.  It creates `KV10B` with history 4, writes alpha twice and beta
  once, and binds the bucket info to: the requested stream name and settings;
  the config's `$KV.KV10B.>` filter; a message count of 3; the final put's
  sequence as `last_seq`; no consumer; and exactly the per-key subject counts
  alpha 2 and beta 1.  It then updates history to 2 and max_age to
  600000000000 nanoseconds with file storage, and asserts the same message,
  sequence and subject-count relations after the update.  The raw config
  before and after the update must differ in exactly `max_msgs_per_subject`,
  `max_age` and `storage`, with every other member retained and
  `allow_rollup_hdrs` still true.  Immediately before the storage request the
  driver captures the raw config, the bucket's `stream.config` and
  `stream.state`, its exact per-key subject counts, and alpha's and beta's
  latest stored messages.  A request for memory storage is the server's own
  `(500, 10052)` refusal with its exact description, and every one of those
  captured observations is then re-read and must be structurally equal to its
  before-image: the same raw config, stream config, stream state, per-key
  counts, and the same stored subject, sequence, payload bytes, headers and
  store time for both keys.  Purging a key after that refusal succeeds, so the
  rollup setting remains usable.  An active named watch raises
  `consumer_count` to 1, deleting the bucket returns `.ok ()`, the deleted
  bucket's info is the server's `(404, 10059)` error, and recreating the bucket
  lets a watch be created under the same consumer name and stopped.

  Deterministic `Client.Host String` fakes cover what the live broker cannot:
  a create and an update with history 0 make no exchange and return their own
  `.invalidRequest`; a successful update envelope that reports
  `max_msgs_per_subject` 4 for a requested history 3 returns
  `.settingsMismatch` with the expected and observed settings; three valid
  info envelopes whose `state.subjects` is absent, `null` and `{}` each yield
  an empty `BucketInfo.subjects`; and two info envelopes whose breakdown is
  not an object, or whose count is not a nonnegative integer, each return the
  typed malformed outcome; two filtered info pages — total 3, limit 2,
  offset 0 carrying two pairs and offset 2 carrying the third — accumulate
  into the full pair set; and one filtered info envelope that reports response
  offset 1 for a request at offset 0 — one nonempty pair, total 3, limit 2 —
  is the typed malformed outcome after exactly one exchange, so a response
  offset that differs from the requested offset is neither consumed nor paged.
  Every other fake exchange is an error, so a branch that should not exchange
  fails rather than passing.

  The driver parses the typed constructors and compares structured fields; it
  never searches printed text for tokens.  A failed relation prints one `FAIL`
  line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Lean
open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV10Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a bucket reports its settings and subject counts, updates history and age, refuses a storage change, and deletes its consumers"

/-- The bucket this scenario creates, updates and deletes. -/
private def bucketName : String := "KV10B"

/-- The bucket whose update reply reports settings other than the requested
ones. -/
private def mismatchBucket : String := "KV10MISMATCH"

/-- The bucket whose info reply omits `state.subjects`. -/
private def emptyAbsentBucket : String := "KV10EMPTYABSENT"

/-- The bucket whose info reply carries `state.subjects: null`. -/
private def emptyNullBucket : String := "KV10EMPTYNULL"

/-- The bucket whose info reply carries an empty `state.subjects` object. -/
private def emptyObjectBucket : String := "KV10EMPTYOBJECT"

/-- The bucket whose info reply carries a non-object `state.subjects`. -/
private def malformedObjectBucket : String := "KV10BADSUBJECTS"

/-- The bucket whose info reply carries a non-integer subject count. -/
private def malformedCountBucket : String := "KV10BADCOUNT"

/-- The bucket whose info the fake paginates into two subject-count pages. -/
private def paginationBucket : String := "KV10PAGED"

/-- The bucket whose first info page reports a response offset other than the
one requested. -/
private def offsetMismatchBucket : String := "KV10OFFSET"

/-- The key written twice. -/
private def alpha : String := "alpha"

/-- The key written once. -/
private def beta : String := "beta"

/-- The watch consumer whose name the bucket delete must release. -/
private def watchConsumer : String := "KV10WATCH"

/-- The watch's start sequence: the fresh stream's first message. -/
private def watchStart : Nat := 1

/-- The bytes of alpha's first put. -/
private def alphaFirstPayload : ByteArray := "KV10 alpha first bytes".toUTF8

/-- The bytes of alpha's second put. -/
private def alphaSecondPayload : ByteArray := "KV10 alpha second bytes".toUTF8

/-- The bytes of beta's put. -/
private def betaPayload : ByteArray := "KV10 beta bytes".toUTF8

/-- The bucket configuration the scenario creates: history 4, no maximum age
and file storage. -/
private def initialConfig : BucketConfig :=
  { name := bucketName, history := 4, maxAge := 0, storage := .file }

/-- The settings the successful update requests. -/
private def updatedSettings : Client.UpdateSettings :=
  { max_msgs_per_subject := 2, max_age := 600000000000, storage := .file }

/-- The bucket configuration the successful update requests. -/
private def updatedConfig : BucketConfig :=
  { name := bucketName, history := 2, maxAge := 600000000000, storage := .file }

/-- The bucket configuration the server must refuse: the same settings with
memory storage. -/
private def memoryConfig : BucketConfig :=
  { updatedConfig with storage := .memory }

/-- The bucket configuration the fake update resolves to a settings mismatch:
the reply reports 4 revisions per subject while 3 were requested. -/
private def mismatchConfig : BucketConfig :=
  { name := mismatchBucket, history := 3, maxAge := 0, storage := .file }

/-- The transport error type the live driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The stream a bucket is stored in, from the bucket's name alone. -/
private def streamOf (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- The per-key subject counts the live scenario expects: alpha written twice
and beta once. -/
private def expectedSubjectCounts : Array (String × Nat) :=
  #[(Key.subject bucketName alpha, 2), (Key.subject bucketName beta, 1)]

/-- Why a bucket-create produced no stream description, in words. -/
private def describeCreateError {τ : Type} [Repr τ] :
    Client.CreateError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a write produced no acknowledgement, in words. -/
private def describeMutationError {τ : Type} [Repr τ] :
    Client.MutationError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .conflict error => s!"conflict: {repr error}"

/-- Why a consumer administration exchange produced no typed result, in
words. -/
private def describeConsumerError {τ : Type} [Repr τ] :
    Client.ConsumerError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why a bucket-info exchange produced no stream description, in words. -/
private def describeBucketInfoError {τ : Type} [Repr τ] :
    Client.BucketInfoError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a bucket update produced no confirmed update, in words. -/
private def describeUpdateBucketError {τ : Type} [Repr τ] :
    Client.UpdateBucketError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .settingsMismatch expected observed =>
    s!"settings mismatch: expected {repr expected}, observed {repr observed}"

/-- Why a key read produced no stored value, in words. -/
private def describeGetError {τ : Type} [Repr τ] :
    Client.GetError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .streamNotFound error => s!"stream not found: {repr error}"
  | .badRequest error => s!"bad request: {repr error}"
  | .apiError error => s!"API error: {repr error}"
  | .missing (.noMessage error) => s!"no message: {repr error}"
  | .missing (.deleted message) =>
    s!"the key's last message is a delete or purge marker at sequence \
       {message.seq}"

/-- Why a bucket delete produced no confirmed deletion, in words. -/
private def describeDeleteBucketError {τ : Type} [Repr τ] :
    Client.DeleteBucketError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail with the expected and observed values already rendered. -/
private def checkWith (label expected observed : String) : ExceptT String IO Unit :=
  throw s!"{label}: expected {expected}, observed {observed}"

/-- The per-key subject counts as an unordered relation: the same number of
pairs, no expected pair absent, and no reported pair outside the expected set.
The order the stream reports is not constrained. -/
private def checkSubjectCounts (label : String) (expected observed : Array (String × Nat)) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the number of subject counts" expected.size observed.size
  let missing := expected.toList.filter (fun pair => !observed.toList.contains pair)
  if !missing.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             missing {repr missing}"
  let unexpected := observed.toList.filter (fun pair => !expected.toList.contains pair)
  if !unexpected.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             not expected {repr unexpected}"

/-- Fail unless the two observations are the same stored message: the same
subject, sequence, payload bytes, headers and server-side store time. -/
private def checkSameStored (label : String) (expected observed : Get.StoredMessage) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: subject" expected.subject observed.subject
  checkEq s!"{label}: sequence" expected.seq observed.seq
  checkEq s!"{label}: payload bytes" expected.data observed.data
  checkEq s!"{label}: headers" expected.hdrs observed.hdrs
  checkEq s!"{label}: store time" expected.time observed.time

/-- The message used for a fake request/reply answer. -/
private def replyMessage (subject : String) (payload : ByteArray) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString subject
    payload := Nats.Wire.viewOfBytes payload }

/-- A settled fake answer carrying `body` on `subject`. -/
private def reply (subject : String) (body : Json) : Nats.RequestResult :=
  .ok (replyMessage subject body.compress.toUTF8)

/-- A stream state object for a fake info reply.  `subjects` is included only
when the case supplies it, so an absent member, `null` and `{}` are distinct
wire shapes. -/
private def stateJson (subjects : Option Json) : Json :=
  let members : List (String × Json) :=
    [ ("messages", Lean.toJson (0 : Nat)),
      ("bytes", Lean.toJson (0 : Nat)),
      ("first_seq", Lean.toJson (0 : Nat)),
      ("last_seq", Lean.toJson (0 : Nat)),
      ("consumer_count", Lean.toJson (0 : Nat)),
      ("first_ts", Json.str "2026-01-01T00:00:00Z"),
      ("last_ts", Json.str "2026-01-01T00:00:00Z") ]
  match subjects with
  | none => Json.mkObj members
  | some value => Json.mkObj (members ++ [("subjects", value)])

/-- A `state.subjects` object from its pairs, for a fake info reply. -/
private def subjectsJson (pairs : Array (String × Nat)) : Json :=
  Json.mkObj (pairs.toList.map fun pair => (pair.1, Lean.toJson pair.2))

/-- A valid stream-info success envelope with the page's total, offset, limit
and optional subject-count breakdown. -/
private def infoEnvelope (streamName : String) (configJson : Json)
    (total offset limit : Int) (subjects : Option Json) : Json :=
  Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_info_response"),
      ("config", configJson),
      ("created", Json.str "2026-01-01T00:00:00Z"),
      ("state", stateJson subjects),
      ("ts", Json.str "2026-01-01T00:00:00Z"),
      ("total", Lean.toJson total),
      ("offset", Lean.toJson offset),
      ("limit", Lean.toJson limit) ]

/-- A valid stream-update success envelope with every required member. -/
private def updateEnvelope (streamName : String) (configJson : Json) : Json :=
  Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_update_response"),
      ("config", configJson),
      ("created", Json.str "2026-01-01T00:00:00Z"),
      ("state", stateJson none),
      ("ts", Json.str "2026-01-01T00:00:00Z") ]

/-- A stream configuration the fake replies use, carrying `maxPerSubject` as
`max_msgs_per_subject`, no maximum age and file storage. -/
private def mockConfigJson (streamName : String) (maxPerSubject : Int) : Json :=
  StreamConfig.toJson
    { name := streamName
      subjects := #[]
      retention := .limits
      storage := .file
      max_consumers := -1
      max_msgs := -1
      max_msgs_per_subject := maxPerSubject
      max_bytes := -1
      max_age := 0
      max_msg_size := -1
      discard := .new
      num_replicas := 1
      no_ack := false
      duplicate_window := StreamConfig.duplicateWindowDefault 0 }

/-! ## Fake hosts for the deterministic branches -/

/-- A host that counts every exchange and fails it deterministically.  A
request made through this host is an assertion failure: neither operation it
serves may exchange anything. -/
private def countingHost (requests : IO.Ref Nat) : Client.Host String :=
  { request := fun _ => do
      requests.modify (fun n => n + 1)
      return .error "unexpected request"
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- A create and an update with history 0 return their own `.invalidRequest`
and make no exchange. -/
private def checkZeroHistoryRefusals : ExceptT String IO Unit := do
  let requests ← IO.mkRef 0
  let client : Client String := { host := countingHost requests }
  let zeroConfig : BucketConfig := { name := "KV10ZERO", history := 0 }
  match ← Client.createBucket client zeroConfig with
  | .error (.invalidRequest _) => pure ()
  | .error other =>
    throw s!"the bucket create with history 0: expected \
             `.error (.invalidRequest _)`, observed {describeCreateError other}"
  | .ok _ =>
    throw s!"the bucket create with history 0: expected \
             `.error (.invalidRequest _)`, observed `.ok response`"
  let afterCreate ← requests.get
  if afterCreate != 0 then
    throw s!"the bucket create with history 0: expected 0 host exchanges, \
             observed {afterCreate}"
  match ← Client.updateBucket client zeroConfig with
  | .error (.invalidRequest _) => pure ()
  | .error other =>
    throw s!"the bucket update with history 0: expected \
             `.error (.invalidRequest _)`, observed \
             {describeUpdateBucketError other}"
  | .ok () =>
    throw s!"the bucket update with history 0: expected \
             `.error (.invalidRequest _)`, observed `.ok ()`"
  let afterUpdate ← requests.get
  if afterUpdate != 0 then
    throw s!"the bucket update with history 0: expected 0 host exchanges, \
             observed {afterUpdate}"

/-- A host for the subject-map cases: one valid info envelope per distinct
stream name, and an error for every other exchange. -/
private def subjectMapHost : IO (Client String) := do
  let cases : List (String × Option Json) :=
    [ (emptyAbsentBucket, none),
      (emptyNullBucket, some Json.null),
      (emptyObjectBucket, some (Json.mkObj [])),
      (malformedObjectBucket, some (Json.arr #[Json.str "not an object"])),
      (malformedCountBucket,
        some (Json.mkObj [(Key.subject malformedCountBucket "key", Json.str "two")])) ]
  let responses ← cases.mapM fun (bucket, subjects) => do
    let streamName := streamOf bucket
    let subject ←
      match Api.Stream.InfoRequest.make? streamName none with
      | .ok request => pure request.subject
      | .error message => throw (IO.userError message)
    pure (subject, infoEnvelope streamName (mockConfigJson streamName 1)
      0 0 1024 subjects)
  let host : Client.Host String :=
    { request := fun exchange => do
        match responses.find? (fun entry => entry.1 == exchange.subject) with
        | some (subject, body) => return .ok (reply subject body)
        | none => return .error s!"unexpected exchange: {exchange.subject}"
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure { host := host }

/-- Each of the absent, `null` and `{}` subject maps decodes to `.ok` with an
empty `BucketInfo.subjects`. -/
private def checkEmptySubjectRepresentations : ExceptT String IO Unit := do
  let client ← subjectMapHost
  for bucket in [emptyAbsentBucket, emptyNullBucket, emptyObjectBucket] do
    match ← Client.bucketInfo client bucket with
    | .error error =>
      throw s!"the bucket info for {bucket} with an empty subject map: \
               expected `.ok` with no subject counts, observed \
               {describeBucketInfoError error}"
    | .ok info =>
      checkSubjectCounts s!"the bucket info for {bucket}'s subject counts"
        (#[] : Array (String × Nat)) info.subjects

/-- A subject map that is not an object, or whose count is not a nonnegative
integer, is a typed malformed response rather than an empty or partial list. -/
private def checkMalformedSubjectRepresentations : ExceptT String IO Unit := do
  let client ← subjectMapHost
  for bucket in [malformedObjectBucket, malformedCountBucket] do
    match ← Client.bucketInfo client bucket with
    | .error (.malformed _) => pure ()
    | .error other =>
      throw s!"the bucket info for {bucket} with a malformed subject map: \
               expected `.error (.malformed _)`, observed \
               {describeBucketInfoError other}"
    | .ok info =>
      throw s!"the bucket info for {bucket} with a malformed subject map: \
               expected `.error (.malformed _)`, observed `.ok` with \
               {repr info.subjects}"

/-- A host that scripts one info reply and one update success envelope for
`KV_KV10MISMATCH`; the reply reports 4 revisions per subject while 3 were
requested.  Any other exchange is an error. -/
private def settingsMismatchHost : IO (Client String) := do
  let streamName := streamOf mismatchBucket
  let infoSubject ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request.subject
    | .error message => throw (IO.userError message)
  let updateSubject := "$JS.API.STREAM.UPDATE." ++ streamName
  let infoBody := infoEnvelope streamName (mockConfigJson streamName 3)
    0 0 1024 none
  let updateBody := updateEnvelope streamName (mockConfigJson streamName 4)
  let calls ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun exchange => do
        let index ← calls.get
        calls.set (index + 1)
        if index == 0 then
          if exchange.subject == infoSubject then
            return .ok (reply infoSubject infoBody)
          else
            return .error s!"unexpected exchange: {exchange.subject}"
        else if index == 1 then
          if exchange.subject == updateSubject then
            return .ok (reply updateSubject updateBody)
          else
            return .error s!"unexpected exchange: {exchange.subject}"
        else
          return .error s!"unexpected extra exchange: {exchange.subject}"
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure { host := host }

/-- A confirmed update that reports settings other than the requested ones is
`.settingsMismatch` carrying both. -/
private def checkSettingsMismatch : ExceptT String IO Unit := do
  let client ← settingsMismatchHost
  let expectedSettings : Client.UpdateSettings :=
    { max_msgs_per_subject := 3, max_age := 0, storage := .file }
  let reportedSettings : Client.UpdateSettings :=
    { max_msgs_per_subject := 4, max_age := 0, storage := .file }
  match ← Client.updateBucket client mismatchConfig with
  | .error (.settingsMismatch expected observed) => do
      checkEq "the settings the update requested" expectedSettings expected
      checkEq "the settings the update reply reported" reportedSettings observed
  | .error other =>
    throw s!"the update whose reply reports 4 revisions per subject: expected \
             `.error (.settingsMismatch {repr expectedSettings} \
             {repr reportedSettings})`, observed \
             {describeUpdateBucketError other}"
  | .ok () =>
    throw s!"the update whose reply reports 4 revisions per subject: expected \
             `.error (.settingsMismatch ...)`, observed `.ok ()`"

/-- The three subject-count pairs the two paginated fake pages accumulate. -/
private def paginationFirstPairs : Array (String × Nat) :=
  #[(Key.subject paginationBucket "page-a", 1),
    (Key.subject paginationBucket "page-b", 2)]

/-- The one subject-count pair on the second page. -/
private def paginationSecondPairs : Array (String × Nat) :=
  #[(Key.subject paginationBucket "page-c", 1)]

/-- All three subject-count pairs, as the unordered expected relation. -/
private def paginationPairs : Array (String × Nat) :=
  paginationFirstPairs ++ paginationSecondPairs

/-- A host that serves the two filtered info pages the bucket has to request:
offset 0 reports two subject-count pairs and offset 2 reports the third, both
reporting total 3.  Every request must name the bucket's subject filter at the
expected offset, and any other exchange is an error. -/
private def paginationHost : IO (Client String) := do
  let streamName := streamOf paginationBucket
  let filter := Key.subjectFilter paginationBucket
  let subject ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request.subject
    | .error message => throw (IO.userError message)
  let firstPage := infoEnvelope streamName (mockConfigJson streamName 1) 3 0 2
    (some (subjectsJson paginationFirstPairs))
  let secondPage := infoEnvelope streamName (mockConfigJson streamName 1) 3 2 2
    (some (subjectsJson paginationSecondPairs))
  let respond (index : Nat) (exchange : Client.Exchange) :
      Except String Nats.RequestResult := do
    if exchange.subject != subject then
      throw s!"unexpected exchange: {exchange.subject}"
    let text ←
      match String.fromUTF8? exchange.payload with
      | none => throw "the paginated info request is not UTF-8 text"
      | some text => pure text
    let body ←
      match Lean.Json.parse text with
      | .error message =>
        throw s!"the paginated info request did not parse: {message}"
      | .ok json => pure json
    let requestedFilter ←
      match body.getObjVal? "subjects_filter" with
      | .error _ =>
        throw "the paginated info request has no subjects_filter member"
      | .ok value =>
        match value.getStr? with
        | .error _ =>
          throw "the paginated info request subjects_filter is not a string"
        | .ok requested => pure requested
    if requestedFilter != filter then
      throw s!"the paginated info request filters {requestedFilter}, \
        expected {filter}"
    let offset ←
      match body.getObjVal? "offset" with
      | .error _ => pure (0 : Int)
      | .ok value =>
        match value.getInt? with
        | .ok offset => pure offset
        | .error _ =>
          throw "the paginated info request offset is not an integer"
    if index == 0 && offset == 0 then
      return reply subject firstPage
    else if index == 1 && offset == 2 then
      return reply subject secondPage
    else
      throw s!"unexpected paginated info exchange at offset {offset}"
  let calls ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun exchange => do
        let index ← calls.get
        calls.set (index + 1)
        return respond index exchange
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure { host := host }

/-- Two filtered info pages accumulate into all three subject-count pairs on
the returned `BucketInfo`. -/
private def checkPagination : ExceptT String IO Unit := do
  let client ← paginationHost
  match ← Client.bucketInfo client paginationBucket with
  | .error error =>
    throw s!"the paginated bucket info: expected `.ok` with \
             {repr paginationPairs}, observed {describeBucketInfoError error}"
  | .ok info =>
    checkSubjectCounts "the paginated bucket info's subject counts"
      paginationPairs info.subjects

/-- The one subject-count pair the mismatched-offset page carries. -/
private def offsetMismatchPairs : Array (String × Nat) :=
  #[(Key.subject offsetMismatchBucket "page-a", 1)]

/-- A host that answers exactly one filtered info request at offset 0 with an
envelope whose response offset is 1: one nonempty pair, total 3 and limit 2.
The request must name the bucket's subject filter at offset 0.  A second
request returns an error. -/
private def offsetMismatchHost : IO (Client String × IO.Ref Nat) := do
  let streamName := streamOf offsetMismatchBucket
  let filter := Key.subjectFilter offsetMismatchBucket
  let subject ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request.subject
    | .error message => throw (IO.userError message)
  let body := infoEnvelope streamName (mockConfigJson streamName 1) 3 1 2
    (some (subjectsJson offsetMismatchPairs))
  let calls ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun exchange => do
        let index ← calls.get
        calls.set (index + 1)
        if index != 0 then
          return .error "unexpected second request"
        if exchange.subject != subject then
          return .error s!"unexpected exchange: {exchange.subject}"
        let text ←
          match String.fromUTF8? exchange.payload with
          | none => return .error "the info request is not UTF-8 text"
          | some text => pure text
        let parsed ←
          match Lean.Json.parse text with
          | .error message =>
            return .error s!"the info request did not parse: {message}"
          | .ok json => pure json
        let requestedFilter ←
          match parsed.getObjVal? "subjects_filter" with
          | .error _ =>
            return .error "the info request has no subjects_filter member"
          | .ok value =>
            match value.getStr? with
            | .error _ =>
              return .error "the info request subjects_filter is not a string"
            | .ok requested => pure requested
        if requestedFilter != filter then
          return .error s!"the info request filters {requestedFilter}, \
            expected {filter}"
        let offset ←
          match parsed.getObjVal? "offset" with
          | .error _ => pure (0 : Int)
          | .ok value =>
            match value.getInt? with
            | .ok offset => pure offset
            | .error _ => return .error "the info request offset is not an integer"
        if offset != 0 then
          return .error s!"the info request asks for offset {offset}, expected 0"
        return .ok (reply subject body)
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure ({ host := host }, calls)

/-- A page whose response offset differs from the requested offset is the typed
malformed outcome after exactly one exchange: the counts on that page are not
consumed and no further page is requested. -/
private def checkOffsetMismatch : ExceptT String IO Unit := do
  let (client, calls) ← offsetMismatchHost
  match ← Client.bucketInfo client offsetMismatchBucket with
  | .error (.malformed _) => pure ()
  | .error other =>
    throw s!"the bucket info whose first page reports response offset 1 for a \
             request at offset 0: expected `.error (.malformed _)`, observed \
             {describeBucketInfoError other}"
  | .ok info =>
    throw s!"the bucket info whose first page reports response offset 1 for a \
             request at offset 0: expected `.error (.malformed _)`, observed \
             `.ok` with {repr info.subjects}"
  let exchanges ← calls.get
  if exchanges != 1 then
    throw s!"the bucket info whose first page reports response offset 1: \
             expected 1 host exchange, observed {exchanges}"

/-! ## The live bucket lifecycle -/

/-- Create `config` and fail unless the server described the stream. -/
private def createBucket (client : KvClient) (config : BucketConfig)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error =>
    throw s!"{label} failed: expected `.ok response`, observed \
             {describeCreateError error}"

/-- Put `payload` under `key` and return the publish acknowledgement. -/
private def putKey (client : KvClient) (key : String) (payload : ByteArray)
    (label : String) : ExceptT String IO Ack.PubAck := do
  match ← Client.put client bucketName key payload with
  | .ok ack => pure ack
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Purge `key` and fail unless the purge was acknowledged. -/
private def purgeKey (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Unit := do
  match ← Client.purge client bucketName key with
  | .ok _ => pure ()
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Read `bucket`'s stream info, failing with the typed reason. -/
private def readBucketInfo (client : KvClient) (bucket : String) (label : String) :
    ExceptT String IO BucketInfo := do
  match ← Client.bucketInfo client bucket with
  | .ok info => pure info
  | .error error =>
    throw s!"{label}: expected `.ok` with the bucket info, observed \
             {describeBucketInfoError error}"

/-- Read the latest stored value of `key` and fail with the typed reason. -/
private def getStoredValue (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Get.StoredMessage := do
  match ← Client.get client bucketName key with
  | .ok message => pure message
  | .error error =>
    throw s!"{label}: expected `.ok` with the stored message, observed \
             {describeGetError error}"

/-- Create a bucket-target watch under `consumer` at the first stream
sequence. -/
private def createWatch (client : KvClient) (consumer : String) (label : String) :
    ExceptT String IO Watch.Handle := do
  match ← Client.watch client bucketName consumer .bucket watchStart with
  | .ok handle => pure handle
  | .error error =>
    throw s!"{label}: expected `.ok handle`, observed \
             {describeConsumerError error}"

/-- Stop a watch and fail unless its consumer was deleted. -/
private def stopWatch (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"{label}: expected `.ok ()`, observed {describeConsumerError error}"

/-- Delete `bucketName` and fail unless the server confirmed the deletion. -/
private def deleteBucket (client : KvClient) : ExceptT String IO Unit := do
  match ← Client.deleteBucket client bucketName with
  | .ok () => pure ()
  | .error error =>
    throw s!"deleting {bucketName} failed: expected `.ok ()`, observed \
             {describeDeleteBucketError error}"

/-- Read the raw `config` object of `bucket`'s `STREAM.INFO` reply through a
direct LeanIn connection of its own, not through the KV client. -/
private def observeRawConfig (port : Nat) (bucket : String) :
    ExceptT String IO Json := do
  let streamName := streamOf bucket
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request
    | .error message =>
      throw s!"the raw STREAM.INFO request for {streamName}: {message}"
  let body := (Api.Stream.InfoRequest.body request).compress.toUTF8
  JetStreamKv.withClient port (fun tcp => do
      match ← TransportBridge.Client.request tcp request.subject body with
      | .error error =>
        return .error s!"the raw STREAM.INFO exchange for {streamName} failed: \
                         {repr error}"
      | .ok (.error error) =>
        return .error s!"the raw STREAM.INFO exchange for {streamName} settled \
                         without an answer: {repr error}"
      | .ok (.ok message) =>
        match String.fromUTF8? message.payload.toByteArray with
        | none =>
          return .error s!"the raw STREAM.INFO reply for {streamName} is not \
                           UTF-8 text: {message.payload.size} bytes"
        | some text =>
          match Lean.Json.parse text with
          | .error message =>
            return .error s!"the raw STREAM.INFO reply for {streamName} did not \
                             parse: {message}"
          | .ok json =>
            match json.getObjVal? "config" with
            | .error message =>
              return .error s!"the raw STREAM.INFO reply for {streamName} has \
                               no config: {message}"
            | .ok config => return .ok config)

/-- The raw config after the successful update is the raw config before it
with only `max_msgs_per_subject`, `max_age` and `storage` replaced by the
requested values; every other member, including `allow_rollup_hdrs`, is
retained. -/
private def checkRawConfigUpdate (label : String) (before after : Json)
    (settings : Client.UpdateSettings) : ExceptT String IO Unit := do
  match before.getObj? with
  | .error _ =>
    throw s!"{label}: the raw config before the update is not a JSON object: \
             {before.compress}"
  | .ok _ => pure ()
  let expected :=
    before
      |>.setObjVal! "max_msgs_per_subject"
            (Lean.toJson settings.max_msgs_per_subject)
      |>.setObjVal! "max_age" (Lean.toJson settings.max_age)
      |>.setObjVal! "storage" (Lean.toJson settings.storage)
  if expected != after then
    throw s!"{label}: the raw config with only the requested settings \
             replaced expected {expected.compress}, observed {after.compress}"
  match after.getObjVal? "allow_rollup_hdrs" with
  | .ok (Json.bool true) => pure ()
  | .ok value =>
    throw s!"{label}: expected allow_rollup_hdrs true, observed {value.compress}"
  | .error message =>
    throw s!"{label}: expected allow_rollup_hdrs true, observed no such \
             member ({message})"

/-- The created bucket's typed info: the requested stream name and settings,
the bucket's subject filter, three stored messages, the final put's sequence,
no consumer, and exactly the per-key subject counts alpha 2 and beta 1. -/
private def checkCreatedBucketInfo (client : KvClient) (finalAck : Ack.PubAck) :
    ExceptT String IO Unit := do
  let expectedCounts := expectedSubjectCounts
  match ← Client.bucketInfo client bucketName with
  | .error error =>
    throw s!"the created bucket's info and subject counts: expected `.ok` \
             with {repr expectedCounts}, observed \
             {describeBucketInfoError error}"
  | .ok info => do
    checkEq "the created bucket's stream name"
      (streamOf bucketName) info.stream.config.name
    checkEq "the created bucket's max_msgs_per_subject"
      (Int.ofNat 4) info.stream.config.max_msgs_per_subject
    checkEq "the created bucket's max_age"
      (0 : Nat) info.stream.config.max_age
    checkEq "the created bucket's storage" .file info.stream.config.storage
    checkEq "the created bucket's config subjects"
      #[Key.subjectFilter bucketName] info.stream.config.subjects
    checkEq "the created bucket's message count" 3 info.stream.state.messages
    checkEq "the created bucket's last sequence"
      finalAck.seq info.stream.state.last_seq
    checkEq "the created bucket's consumer count"
      0 info.stream.state.consumer_count
    checkSubjectCounts "the created bucket's subject counts"
      expectedCounts info.subjects

/-- The updated bucket's typed info: the requested settings, the same message
count, sequence and subject counts as before the update.  The info is returned
as the observation immediately before the refused storage change. -/
private def checkUpdatedBucketInfo (client : KvClient) (finalAck : Ack.PubAck) :
    ExceptT String IO BucketInfo := do
  let expectedCounts := expectedSubjectCounts
  match ← Client.bucketInfo client bucketName with
  | .error error =>
    throw s!"the updated bucket's info and subject counts: expected `.ok` \
             with {repr expectedCounts}, observed \
             {describeBucketInfoError error}"
  | .ok info => do
    checkEq "the updated bucket's max_msgs_per_subject"
      (Int.ofNat 2) info.stream.config.max_msgs_per_subject
    checkEq "the updated bucket's max_age"
      600000000000 info.stream.config.max_age
    checkEq "the updated bucket's storage" .file info.stream.config.storage
    checkEq "the updated bucket's config subjects"
      #[Key.subjectFilter bucketName] info.stream.config.subjects
    checkEq "the updated bucket's message count" 3 info.stream.state.messages
    checkEq "the updated bucket's last sequence"
      finalAck.seq info.stream.state.last_seq
    checkSubjectCounts "the updated bucket's subject counts"
      expectedCounts info.subjects
    pure info

/-- The live lifecycle: create, write, read, update, refuse a storage change,
purge, watch, delete and recreate the bucket under the same consumer name. -/
private def exercise (client : KvClient) (port : Nat) : ExceptT String IO Unit := do
  createBucket client initialConfig "creating the bucket"
  let _ ← putKey client alpha alphaFirstPayload "the first put of alpha"
  let _ ← putKey client alpha alphaSecondPayload "the second put of alpha"
  let finalAck ← putKey client beta betaPayload "the put of beta"
  checkCreatedBucketInfo client finalAck
  let rawBefore ← observeRawConfig port bucketName
  match ← Client.updateBucket client updatedConfig with
  | .ok () => pure ()
  | .error error =>
    throw s!"updating the bucket's history and age: expected `.ok ()`, \
             observed {describeUpdateBucketError error}"
  let infoBeforeRefusal ← checkUpdatedBucketInfo client finalAck
  let rawBeforeRefusal ← observeRawConfig port bucketName
  checkRawConfigUpdate "the raw config after the successful update"
    rawBefore rawBeforeRefusal updatedSettings
  let alphaBefore ←
    getStoredValue client alpha "reading alpha before the refused storage change"
  let betaBefore ←
    getStoredValue client beta "reading beta before the refused storage change"
  checkEq "alpha's value before the refused storage change"
    alphaSecondPayload alphaBefore.data
  checkEq "beta's value before the refused storage change"
    betaPayload betaBefore.data
  match ← Client.updateBucket client memoryConfig with
  | .ok () =>
    throw s!"the memory-storage update: expected the server's `.apiError` \
             refusal, observed `.ok ()`"
  | .error (.apiError error) => do
      checkEq "the memory-storage refusal's code" (500 : Int) error.code
      checkEq "the memory-storage refusal's err_code"
        (some (10052 : UInt16)) error.err_code
      checkEq "the memory-storage refusal's description"
        (some "stream configuration update can not change storage type")
        error.description
  | .error other =>
    throw s!"the memory-storage update: expected the server's `.apiError` \
             refusal, observed {describeUpdateBucketError other}"
  let rawAfterRefusal ← observeRawConfig port bucketName
  if rawBeforeRefusal != rawAfterRefusal then
    throw s!"the raw config after the refused storage change expected \
             {rawBeforeRefusal.compress}, observed {rawAfterRefusal.compress}"
  let infoAfterRefusal ← readBucketInfo client bucketName
    "the bucket's info after the refused storage change"
  checkEq "the bucket's stream config after the refused storage change"
    infoBeforeRefusal.stream.config infoAfterRefusal.stream.config
  checkEq "the bucket's stream state after the refused storage change"
    infoBeforeRefusal.stream.state infoAfterRefusal.stream.state
  checkSubjectCounts
    "the bucket's subject counts after the refused storage change"
    infoBeforeRefusal.subjects infoAfterRefusal.subjects
  let alphaAfter ←
    getStoredValue client alpha "reading alpha after the refused storage change"
  let betaAfter ←
    getStoredValue client beta "reading beta after the refused storage change"
  checkSameStored "alpha's stored message after the refused storage change"
    alphaBefore alphaAfter
  checkSameStored "beta's stored message after the refused storage change"
    betaBefore betaAfter
  purgeKey client alpha "the purge after the refused storage change"
  let _ ← createWatch client watchConsumer "creating the active watch"
  let info ← readBucketInfo client bucketName
    "the bucket's info with one active watch"
  checkEq "the bucket's consumer count with one active watch"
    1 info.stream.state.consumer_count
  deleteBucket client
  match ← Client.bucketInfo client bucketName with
  | .ok _ =>
    throw s!"the deleted bucket's info: expected `.error (.apiError ...)` with \
             code 404 and err_code 10059, observed `.ok info`"
  | .error (.apiError error) => do
      checkEq "the deleted bucket's info error code" (404 : Int) error.code
      checkEq "the deleted bucket's info err_code"
        (some (10059 : UInt16)) error.err_code
  | .error other =>
    throw s!"the deleted bucket's info: expected `.error (.apiError ...)` with \
             code 404 and err_code 10059, observed \
             {describeBucketInfoError other}"
  createBucket client initialConfig "recreating the bucket after the delete"
  let recreatedInfo ← readBucketInfo client bucketName
    "the recreated bucket's info"
  checkEq "the recreated bucket's message count"
    0 recreatedInfo.stream.state.messages
  checkSubjectCounts "the recreated bucket's subject counts"
    (#[] : Array (String × Nat)) recreatedInfo.subjects
  let recreatedWatch ←
    createWatch client watchConsumer
      "recreating the same watch consumer name after the bucket delete"
  stopWatch client recreatedWatch "stopping the recreated watch"

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_KV_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_KV_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_KV_PORT")

/-- Run the live lifecycle on the port's broker.  `withClient`'s result is the
`ExceptT` action itself, so the bind propagates its typed failure and yields
`Unit` on success. -/
private def runLive (port : Nat) : ExceptT String IO Unit := do
  let _ ← JetStreamKv.withClient port (fun tcp =>
    exercise (JetStreamKv.client tcp) port)

/-- The live lifecycle first, so the bucket-info relation is reached before any
fake-branch check; the remaining deterministic fakes follow it. -/
private def scenario (port : Nat) : ExceptT String IO Unit := do
  runLive port
  checkZeroHistoryRefusals
  checkSettingsMismatch
  checkEmptySubjectRepresentations
  checkPagination
  checkOffsetMismatch
  checkMalformedSubjectRepresentations

/-- Run the scenario once and return the process status.  `withClient` owns
the live connection: it closes it however the action ends, and a connection or
setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← ExceptT.run (scenario port) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV10Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV10Contract.run args)
