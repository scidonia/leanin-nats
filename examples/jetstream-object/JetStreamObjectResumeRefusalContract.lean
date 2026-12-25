/-
  JO12: a resumable upload refuses a missing or unexposed stored prefix.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `putFromSource`,
  `resumeUpload`, `ResumePoint`) with the `JetStreamObjectTcp` LeanIn adapter
  against the isolated broker, and with a caller-supplied
  `Nats.JetStream.Object.Broker` fake for the unsupported-response case.
  Boundary: for the real-broker cases, one real LeanIn transport to the
  isolated `nats-server` JetStream process the fixture harness starts, with raw
  `STREAM.INFO`, `STREAM.MSG.GET` and subject-filtered `STREAM.PURGE` requests
  on the same transport for the independent broker observations; for the
  fake-broker cases, the one caller-supplied broker record, which captures every
  request and publication and answers deterministically, so no second socket,
  network service, external file or process is involved.
  Given: on the real broker, an interrupted upload with a stored one-chunk
  prefix in bucket `jo12-missing` whose chunk subject is then purged with a raw
  subject-filtered `STREAM.PURGE`, an untouched one-chunk prefix in bucket
  `jo12-control`, and a stored one-chunk prefix in bucket `jo12-zero` resumed
  at `ResumePoint.index 0` with a source at offset 0 before a control resume of
  the same upload at `ResumePoint.index 1`; on the fake broker, an `Upload`
  recording one chunk of the same deterministic 300 KiB payload (byte `i % 251`,
  chunk sizes 131072, 131072 and 45056) with `ResumePoint.index 1`, where the
  fake's filtered `STREAM.INFO` reply either omits `state.subjects` or lists
  the stored chunk subject with count 1 and answers the chunk read with the
  stored first chunk.
  When: the caller invokes `resumeUpload` once in each case, plus the index-0
  refusal and index-1 control on the same `jo12-zero` upload.
  Then: the missing-prefix, stored-prefix-at-index-0 and unsupported-response
  cases return the typed `Error.resumeRefused` naming the stored chunk prefix,
  with no chunk or metadata publication after the refusal (observed as the
  stream's message count, absent metadata and filtered listing on the real
  broker, and as the captured fake effects); the untouched-prefix, index-1
  control and listed-prefix controls complete with metadata matching the
  submitted payload.
-/
import Lean.Data.Json
import Nats.Wire
import Nats.Msg
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectResumeRefusalContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev Broker := Nats.JetStream.Object.Broker
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev Upload := Nats.JetStream.Object.Upload
private abbrev ResumePoint := Nats.JetStream.Object.ResumePoint
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse
private abbrev InfoOptions := Nats.JetStream.Api.Stream.StreamInfoRequest
private abbrev StreamInfo := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a resumable upload refuses a missing or unexposed stored prefix with the typed refusal and publishes nothing, while an available stored prefix completes"

/-- The bucket whose stored one-chunk prefix is purged before the resume. -/
private def missingBucket : String := "jo12-missing"

/-- The object whose stored prefix is purged in the missing-prefix case. -/
private def missingObjectName : String := "jo12-missing-object"

/-- The bucket whose stored prefix is left untouched for the real control. -/
private def controlBucket : String := "jo12-control"

/-- The object resumed in the real control. -/
private def controlObjectName : String := "jo12-control-object"

/-- The bucket holding the stored prefix that is resumed at index 0. -/
private def zeroBucket : String := "jo12-zero"

/-- The object resumed at index 0 and then at index 1. -/
private def zeroObjectName : String := "jo12-zero-object"

/-- The bucket the fake broker addresses. -/
private def fakeBucket : String := "jo12-fake"

/-- The object the fake broker's upload names. -/
private def fakeObjectName : String := "jo12-fake-object"

/-- The chunk-group identifier the fake broker's upload carries. -/
private def fakeNuid : String := "jo12nuid0001"

/-- The fake broker's stream name. -/
private def fakeStream : String := Nats.JetStream.Object.Client.streamName fakeBucket

/-- The fake broker's chunk subject. -/
private def fakeChunkSubject : String :=
  Nats.JetStream.Object.chunkSubjectFor fakeBucket fakeNuid

/-- The fake broker's metadata subject. -/
private def fakeMetaSubject : String :=
  Nats.JetStream.Object.metaSubjectFor fakeBucket fakeObjectName

/-- The fake broker's stream-info request subject. -/
private def fakeStreamInfoSubject : String := s!"$JS.API.STREAM.INFO.{fakeStream}"

/-- The fake broker's message-get request subject. -/
private def fakeMsgGetSubject : String := s!"$JS.API.STREAM.MSG.GET.{fakeStream}"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The submitted payload: the byte at index `i` is `i % 251`. -/
private def submittedData : ByteArray :=
  ByteArray.mk <| ((List.range submittedSize).toArray.map fun index =>
    UInt8.ofNat (index % 251))

/-- The submitted payload's chunks in order. -/
private def submittedChunks : Array ByteArray :=
  (Nats.JetStream.Object.chunkify submittedData).toArray

/-- The per-chunk digests of the submitted payload's chunks in order. -/
private def submittedChunkDigests : Array String :=
  submittedChunks.map fun chunk => Nats.JetStream.Object.chunkDigest chunk

/-- The whole-content digest of the submitted payload. -/
private def submittedDigest : String :=
  Nats.JetStream.Object.digest submittedData

/-- The byte offset where a resumed upload continues: the end of chunk 0. -/
private def continuationStart : Nat := 131072

/-- The deterministic failure the first source reports after its chunk. -/
private def sourceFailureText : String :=
  "the source failed after the first stored chunk"

/-! ## Reporting -/

/-- Refuse with the assertion and what was observed. -/
private def fail {α : Type} (assertion observed : String) : IO α :=
  throw (IO.userError s!"{assertion}\n      observed: {observed}")

/-- Require two values to agree, reporting both when they do not. -/
private def assertEq {α : Type} [BEq α] [Repr α]
    (assertion : String) (expected observed : α) : IO Unit :=
  if expected == observed then
    pure ()
  else
    fail assertion s!"expected {repr expected}, observed {repr observed}"

/-- Require a boolean relation, reporting the observed value when it fails. -/
private def assertTrue (assertion observed : String) (holds : Bool) : IO Unit :=
  if holds then
    pure ()
  else
    fail assertion observed

/-- Require the text to contain `needle`. -/
private def assertContains (assertion needle haystack : String) : IO Unit :=
  if (haystack.splitOn needle).length > 1 then
    pure ()
  else
    fail assertion s!"expected {reprStr needle} in {reprStr haystack}"

/-- Require two byte arrays to agree byte for byte, reporting the first
difference or the differing lengths rather than a whole-array `repr`. -/
private def assertBytes (assertion : String) (expected observed : ByteArray) :
    IO Unit :=
  if expected == observed then
    pure ()
  else
    let shared := min expected.size observed.size
    let mismatch := (List.range shared).find? fun index =>
      expected.get! index != observed.get! index
    let difference :=
      match mismatch with
      | some index => s!"first differing index {index}"
      | none => "every shared byte agrees, but the lengths differ"
    fail assertion s!"expected {expected.size} bytes, observed {observed.size} bytes, \
      {difference}"

/-- A JetStream API error's status pair and description. -/
private def apiErrorText (error : Nats.JetStream.ApiError) : String :=
  let code :=
    match error.err_code with
    | some errCode => s!"{error.code}/{errCode}"
    | none => toString error.code
  match error.description with
  | some description => s!"{code}: {description}"
  | none => code

/-- A get response's observed outcome in words. -/
private def describeGet : GetResponse → String
  | .success message =>
    s!"a stored message of {message.data.size} bytes on {message.subject} \
      at sequence {message.seq}"
  | .noMessageFound error => s!"no message found ({apiErrorText error})"
  | .streamNotFound error => s!"the stream was not found ({apiErrorText error})"
  | .badRequest error => s!"the request was refused as malformed ({apiErrorText error})"
  | .apiError error => s!"the API refused the request ({apiErrorText error})"

/-- A put outcome in words for a failed refusal assertion. -/
private def describeOutcome : Nats.JetStream.Object.Client.PutOutcome → String
  | .complete objectMeta =>
    s!"a completed metadata of {objectMeta.size} bytes and {objectMeta.chunks} chunks"
  | .incomplete upload error =>
    s!"an incomplete upload after {upload.chunks.size} chunks: \
      {Nats.JetStream.Object.Client.Error.message error}"

/-- A member of a broker reply, named when it is absent. -/
private def member (assertion : String) (json : Json) (key : String) : IO Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => fail assertion s!"the broker reply has no member {key}"

/-- Send one request on `subject` and decode its reply as JSON. -/
private def rawRequest (transport : Transport) (subject : String) (body : Json) :
    IO Json := do
  match ← TransportBridge.Client.request transport subject body.compress.toUTF8 5000 with
  | .error error =>
    fail "the broker request is sent" s!"{subject} failed: {error}"
  | .ok (.error requestError) =>
    fail "the broker answers the request with a message"
      s!"{subject}: {repr requestError}"
  | .ok (.ok message) =>
    match Nats.Wire.viewText? message.payload with
    | none => fail "the broker reply is UTF-8 text" subject
    | some text =>
      match Json.parse text with
      | .ok json => pure json
      | .error message => fail "the broker reply is JSON" s!"{subject}: {message}"

/-- A `STREAM.INFO` exchange: the decoded description and the raw reply. -/
private def streamInfo (transport : Transport) (stream : String)
    (options : Option InfoOptions) : IO (Json × StreamInfo) := do
  let request ←
    match Nats.JetStream.Api.Stream.InfoRequest.make? stream options with
    | .ok request => pure request
    | .error message => fail "the stream info request is well formed" message
  let json ← rawRequest transport request.subject
    (Nats.JetStream.Api.Stream.InfoRequest.body request)
  match Nats.JetStream.Api.Stream.InfoResult.ofJson? json with
  | .ok (.ok info) => pure (json, info)
  | .ok (.error apiError) =>
    fail "the broker describes the bucket's stream" (apiErrorText apiError)
  | .error message => fail "the stream info reply decodes" message

/-- A `STREAM.MSG.GET` exchange decoded to its typed outcome. -/
private def messageGet (transport : Transport) (stream : String)
    (selector : GetSelector) : IO GetResponse := do
  let request ←
    match Nats.JetStream.Get.GetRequest.make? stream selector with
    | .ok request => pure request
    | .error message => fail "the stream message get request is well formed" message
  let body ←
    match request.body? with
    | .ok body => pure body
    | .error message => fail "the stream message get request encodes" message
  let json ← rawRequest transport request.subject body
  match Nats.JetStream.Get.GetResponse.ofJson? json with
  | .ok response => pure response
  | .error message => fail "the stream message get reply decodes" message

/-- The broker's filtered view of the chunk subject: the message count. -/
private def observeChunkCount (transport : Transport) (stream chunkSubject : String)
    (expected : Nat) : IO Unit := do
  let (infoJson, _info) ←
    streamInfo transport stream (some { subjects_filter := some chunkSubject })
  let state ← member "the filtered stream info carries the stream state" infoJson "state"
  let subjects ← member "the filtered stream info lists the chunk subject" state "subjects"
  match subjects.getObj? with
  | .error _ =>
    fail "the filtered stream info lists exactly the chunk subject"
      s!"state.subjects is not an object: {subjects.compress}"
  | .ok object =>
    assertEq "the filtered stream info lists exactly the chunk subject"
      #[chunkSubject] object.keys.toArray
  let countJson ← member "the filtered stream info counts the chunk subject's messages"
    subjects chunkSubject
  match countJson.getNat? with
  | .ok count =>
    assertEq "the broker holds the chunk count the upload records" expected count
  | .error _ =>
    fail "the broker holds the chunk count the upload records"
      s!"the count is {countJson.compress}"

/-- Observe that the stream holds no message at all and that the filtered view
does not list `chunkSubject`: the chunk prefix is absent and nothing was
published after it was purged. -/
private def observeNoStoredMessages (transport : Transport) (stream chunkSubject : String) :
    IO Unit := do
  let (infoJson, _info) ← streamInfo transport stream none
  let state ← member "the stream info carries the stream state" infoJson "state"
  let messagesJson ← member "the stream state carries the message count" state "messages"
  match messagesJson.getNat? with
  | .ok count =>
    assertEq "the stream holds no chunk or metadata message" 0 count
  | .error _ =>
    fail "the stream holds no chunk or metadata message"
      s!"state.messages is {messagesJson.compress}"
  let (filteredJson, _filtered) ←
    streamInfo transport stream (some { subjects_filter := some chunkSubject })
  let filteredState ←
    member "the filtered stream info carries the stream state" filteredJson "state"
  match filteredState.getObjVal? "subjects" with
  | .error _ => pure ()
  | .ok subjects =>
    match subjects.getObj? with
    | .error _ =>
      fail "the filtered stream info does not list the chunk subject"
        s!"state.subjects is not an object: {subjects.compress}"
    | .ok object =>
      assertTrue "the filtered stream info does not list the purged chunk subject"
        s!"observed subjects {repr object.keys.toArray}"
        (!object.keys.contains chunkSubject)

/-- Purge the stored chunk subject with a raw subject-filtered `STREAM.PURGE`,
requiring the response to report exactly one purged message. -/
private def purgeChunkSubject (transport : Transport) (bucket chunkSubject : String) :
    IO Unit := do
  let subject :=
    s!"$JS.API.STREAM.PURGE.{Nats.JetStream.Object.Client.streamName bucket}"
  let body : Json := Json.mkObj [("filter", Json.str chunkSubject)]
  let json ← rawRequest transport subject body
  let successJson ←
    match json.getObjVal? "success" with
    | .ok value => pure value
    | .error _ => fail "the purge response reports success" json.compress
  match successJson.getBool? with
  | .ok true => pure ()
  | .ok false => fail "the purge response reports success" json.compress
  | .error _ =>
    fail "the purge response reports success" s!"success is {successJson.compress}"
  let purgedJson ← member "the purge response counts the purged messages" json "purged"
  match purgedJson.getNat? with
  | .ok purged =>
    assertEq "the purge removes the stored one-chunk prefix" 1 purged
  | .error _ =>
    fail "the purge response counts the purged messages"
      s!"purged is {purgedJson.compress}"

/-! ## Deterministic sources -/

/-- The state of the source that supplies the first chunk and then fails. -/
private structure FailingSourceState where
  calls : IO.Ref Nat

/-- A fresh failing-source state with no call yet. -/
private def freshFailingSourceState : IO FailingSourceState := do
  let calls ← IO.mkRef (0 : Nat)
  pure { calls }

/-- The deterministic failing source: its first request yields the submitted
payload's first chunk, and every later request returns the fixed error. -/
private def makeFailingSource (state : FailingSourceState) :
    Nats.JetStream.Object.Source :=
  { read := fun requested => do
      let call ← state.calls.modifyGet fun count => (count, count + 1)
      if call != 0 then
        pure (.error sourceFailureText)
      else if requested < Nats.JetStream.Object.chunkSize then
        pure (.error s!"the source was asked for {requested} bytes before its first chunk")
      else
        pure (.ok (submittedData.extract 0 Nats.JetStream.Object.chunkSize)) }

/-- The state of the source that supplies the bytes after the stored prefix. -/
private structure ContinuationSourceState where
  offset : IO.Ref Nat
  maxRequested : IO.Ref Nat
  served : IO.Ref Nat

/-- A fresh continuation-source state starting at `start`. -/
private def freshContinuationSourceState (start : Nat) :
    IO ContinuationSourceState := do
  let offset ← IO.mkRef start
  let maxRequested ← IO.mkRef (0 : Nat)
  let served ← IO.mkRef (0 : Nat)
  pure { offset, maxRequested, served }

/-- The deterministic continuation source: it yields at most the requested
bytes from its offset up to the end of the submitted payload, recording the
largest request and the bytes served. -/
private def makeContinuationSource (state : ContinuationSourceState) :
    Nats.JetStream.Object.Source :=
  { read := fun requested => do
      state.maxRequested.modify fun current => max current requested
      let start ← state.offset.get
      let remaining := submittedSize - start
      if remaining == 0 then
        pure (.ok ByteArray.empty)
      else
        let size := min requested remaining
        if size == 0 then
          pure (.error s!"the continuation source was asked for {requested} bytes")
        else
          let piece := submittedData.extract start (start + size)
          state.offset.set (start + size)
          state.served.modify fun total => total + size
          pure (.ok piece) }

/-- An interrupted first upload in the real broker: publish the first chunk and
then fail the source, returning the recorded incomplete upload. -/
private def firstIncompleteUpload (client : ObjectClient) (bucket objectName : String) :
    IO Upload := do
  let failingState ← freshFailingSourceState
  let upload : Upload ←
    match ← Nats.JetStream.Object.Client.putFromSource client objectName
        (makeFailingSource failingState) with
    | .error error =>
      fail "the first putFromSource reports the source failure as an incomplete upload"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete _) =>
      fail "the first putFromSource stops after the first chunk"
        "the upload completed"
    | .ok (.incomplete upload error) =>
      match error with
      | .source message =>
        assertEq "the incomplete upload reports the source failure"
          sourceFailureText message
        pure upload
      | other =>
        fail "the incomplete upload reports the source failure"
          (Nats.JetStream.Object.Client.Error.message other)
  assertEq "the incomplete upload records the bucket" bucket upload.bucket
  assertEq "the incomplete upload records the object name" objectName upload.name
  assertEq "the incomplete upload records exactly one stored chunk" 1 upload.chunks.size
  assertEq "the incomplete upload records the stored byte count" 131072 upload.size
  let firstRecord := upload.chunks[0]!
  assertEq "the recorded chunk carries index 0" 0 firstRecord.index
  assertEq "the recorded chunk carries the first chunk's size" 131072 firstRecord.size
  assertEq "the recorded chunk carries the first chunk's per-chunk digest"
    submittedChunkDigests[0]! firstRecord.digest
  pure upload

/-! ## Fake broker for the unsupported-response cases -/

/-- How the fake broker answers the filtered `STREAM.INFO` request. -/
private inductive InfoReplyMode where
  /-- The reply carries `state` without a `subjects` member. -/
  | omitSubjects
  /-- The reply lists the stored chunk subject with count 1 and the chunk read
  returns the stored first chunk. -/
  | listSubject

/-- One captured effect at the fake broker boundary. -/
private inductive Effect where
  /-- A request: its subject and body. -/
  | request (subject : String) (body : ByteArray)
  /-- A plain publication: its subject and payload. -/
  | publish (subject : String) (payload : ByteArray)
  /-- An acknowledged publication: its subject and payload. -/
  | publishAck (subject : String) (payload : ByteArray)

/-- One effect in words, for a failure that has to show the capture. -/
private def Effect.summary : Effect → String
  | .request subject _ => s!"request {subject}"
  | .publish subject _ => s!"publish {subject}"
  | .publishAck subject _ => s!"ack-publish {subject}"

/-- The captured effects in words. -/
private def effectSummaries (effects : Array Effect) : String :=
  String.intercalate ", " (effects.toList.map Effect.summary)

/-- The bodies of the captured requests on `subject`, in capture order. -/
private def requestBodiesOn (effects : Array Effect) (subject : String) :
    Array ByteArray :=
  (effects.toList.filterMap fun effect =>
    match effect with
    | .request captured body => if captured == subject then some body else none
    | _ => none).toArray

/-- The payloads of the captured publications on `subject`, in capture order. -/
private def publicationBodiesOn (effects : Array Effect) (subject : String) :
    Array ByteArray :=
  (effects.toList.filterMap fun effect =>
    match effect with
    | .publish captured payload =>
      if captured == subject then some payload else none
    | .publishAck captured payload =>
      if captured == subject then some payload else none
    | _ => none).toArray

/-- How many publications the fake captured, whether plain or acknowledged. -/
private def publicationCount (effects : Array Effect) : Nat :=
  (effects.toList.filter fun effect =>
    match effect with
    | .publish _ _ => true
    | .publishAck _ _ => true
    | .request _ _ => false).length

/-- A fake broker's shared state: the captured effects and its info reply mode. -/
private structure Fake where
  effects : IO.Ref (Array Effect)
  infoMode : InfoReplyMode
  ackSeq : IO.Ref Nat

/-- A reply message carrying `text` as its payload. -/
private def messageOf (subject text : String) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString subject
    payload := Nats.Wire.viewOfString text }

/-- Encode bytes as standard base64 from the object store's padded base64url
alphabet. -/
private def standardBase64 (bytes : ByteArray) : String :=
  String.ofList <| ((Nats.JetStream.Object.base64UrlEncode bytes).toList.map fun char =>
    if char == '-' then '+' else if char == '_' then '/' else char)

/-- The fake's `STREAM.INFO` reply, either omitting `state.subjects` or listing
the stored chunk subject with count 1. -/
private def streamInfoReplyJson : InfoReplyMode → Json
  | .omitSubjects =>
    Json.mkObj
      [ ("type", Json.str "io.nats.jetstream.api.v1.stream_info_response")
      , ("state", Json.mkObj [("messages", Lean.toJson (1 : Nat))]) ]
  | .listSubject =>
    Json.mkObj
      [ ("type", Json.str "io.nats.jetstream.api.v1.stream_info_response")
      , ("state", Json.mkObj
          [ ("messages", Lean.toJson (1 : Nat))
          , ("subjects", Json.mkObj [(fakeChunkSubject, Lean.toJson (1 : Nat))])
          ]) ]

/-- The fake's `STREAM.MSG.GET` success envelope carrying the stored first
chunk on the fake's chunk subject at sequence 1. -/
private def chunkMessageReplyJson : Json :=
  Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_msg_get_response")
    , ("message", Json.mkObj
        [ ("subject", Json.str fakeChunkSubject)
        , ("seq", Lean.toJson (1 : Nat))
        , ("data", Json.str (standardBase64 submittedChunks[0]!))
        , ("time", Json.str "2026-11-30T00:00:00Z")
        ]) ]

/-- The fake's successful publish acknowledgement for sequence `seq`. -/
private def pubAckJson (seq : Nat) : Json :=
  Json.mkObj
    [ ("stream", Json.str fakeStream)
    , ("seq", Lean.toJson seq) ]

/-- The fake broker: records every request and publication, answers the
filtered stream info and chunk read according to its info mode, answers an
acknowledged publication with a success acknowledgement, and refuses an
unexpected request. -/
private def fakeBroker (fake : Fake) : Broker :=
  { request := fun subject body _timeout => do
      fake.effects.modify fun effects => effects.push (.request subject body)
      if subject == fakeStreamInfoSubject then
        pure (.ok (messageOf subject (streamInfoReplyJson fake.infoMode).compress))
      else if subject == fakeMsgGetSubject then
        match fake.infoMode with
        | .omitSubjects =>
          pure (.error "the fake broker has no stored chunk to return")
        | .listSubject =>
          pure (.ok (messageOf subject chunkMessageReplyJson.compress))
      else
        pure (.error s!"the fake broker received an unexpected request on {subject}")
    publish := fun subject payload _headers => do
      fake.effects.modify fun effects => effects.push (.publish subject payload)
      pure (.ok ())
    publishAck := fun subject payload _headers _timeout => do
      fake.effects.modify fun effects => effects.push (.publishAck subject payload)
      let seq ← fake.ackSeq.modifyGet fun next => (next, next + 1)
      pure (.ok (messageOf subject (pubAckJson seq).compress)) }

/-- The upload the fake cases resume: one recorded chunk carrying the submitted
payload's first chunk. -/
private def fakeUpload : Upload :=
  { bucket := fakeBucket
    name := fakeObjectName
    nuid := fakeNuid
    description := ""
    size := submittedChunks[0]!.size
    chunks := #[{ index := 0
                  size := submittedChunks[0]!.size
                  digest := submittedChunkDigests[0]! }] }

/-- Build a client over a fresh fake instance with the selected info reply. -/
private def fakeClientOver (mode : InfoReplyMode) : IO (Fake × ObjectClient) := do
  let effects ← IO.mkRef (#[] : Array Effect)
  let ackSeq ← IO.mkRef (1 : Nat)
  let fake : Fake := { effects, infoMode := mode, ackSeq }
  match ← Nats.JetStream.Object.Client.create (fakeBroker fake) fakeBucket with
  | .ok client => pure (fake, client)
  | .error error =>
    fail "the fake-client object client is created for the bucket" (toString error)

/-- Decode a JSON body from the bytes a captured request carried. -/
private def bodyJson? (body : ByteArray) : Option Json :=
  match String.fromUTF8? body with
  | none => none
  | some text =>
    match Json.parse text with
    | .ok json => some json
    | .error _ => none

/-- A string member of a JSON object, when it is present and a string. -/
private def stringMember? (json : Json) (key : String) : Option String :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getStr? with
    | .ok text => some text
    | .error _ => none
  | .error _ => none

/-- The `subjects_filter` a captured `STREAM.INFO` request carried. -/
private def subjectsFilterOf (body : ByteArray) : Option String :=
  (bodyJson? body).bind fun json => stringMember? json "subjects_filter"

/-- The `next_by_subj` a captured `STREAM.MSG.GET` request carried. -/
private def nextBySubjOf (body : ByteArray) : Option String :=
  (bodyJson? body).bind fun json => stringMember? json "next_by_subj"

/-! ## The cases -/

/-- The real-broker missing-prefix case: a stored one-chunk prefix is purged with
a raw subject-filtered `STREAM.PURGE`, and `resumeUpload` refuses with the typed
`resumeRefused` outcome naming the stored chunk subject without publishing
anything. -/
private def missingPrefixCase (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport missingBucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  let upload ← firstIncompleteUpload client missingBucket missingObjectName
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor missingBucket upload.nuid
  let metaSubject := Nats.JetStream.Object.metaSubjectFor missingBucket missingObjectName
  let stream := Nats.JetStream.Object.Client.streamName missingBucket

  -- Affirmative controls: the orphan prefix is stored and the metadata is absent
  -- before the purge.
  observeChunkCount transport stream chunkSubject 1
  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .noMessageFound _ => pure ()
  | other =>
    fail "the object metadata is absent before the purge" (describeGet other)

  purgeChunkSubject transport missingBucket chunkSubject
  observeNoStoredMessages transport stream chunkSubject

  let continuation ← freshContinuationSourceState continuationStart
  match ← Nats.JetStream.Object.Client.resumeUpload client upload
      (Nats.JetStream.Object.ResumePoint.index 1)
      (makeContinuationSource continuation) with
  | .error (.resumeRefused detail) =>
    assertContains "the refusal names the missing stored chunk subject"
      chunkSubject detail
    let message :=
      Nats.JetStream.Object.Client.Error.message (.resumeRefused detail)
    assertContains "the refusal message names the missing stored chunk subject"
      chunkSubject message
  | .error error =>
    fail "resumeUpload refuses a missing stored prefix with Error.resumeRefused"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok outcome =>
    fail "resumeUpload refuses a missing stored prefix"
      (describeOutcome outcome)

  let served ← continuation.served.get
  assertEq "the continuation source is not read after the refusal" 0 served
  observeNoStoredMessages transport stream chunkSubject
  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .noMessageFound _ => pure ()
  | other =>
    fail "the object metadata stays absent after the refusal" (describeGet other)

/-- The real-broker stored-prefix-at-index-0 case: the broker holds one stored
chunk while the resume point selects an empty prefix, so `resumeUpload` refuses
without restarting from chunk 0, and a following index-1 resume of the same
upload completes. -/
private def zeroIndexCase (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport zeroBucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  let upload ← firstIncompleteUpload client zeroBucket zeroObjectName
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor zeroBucket upload.nuid
  let metaSubject := Nats.JetStream.Object.metaSubjectFor zeroBucket zeroObjectName
  let stream := Nats.JetStream.Object.Client.streamName zeroBucket

  observeChunkCount transport stream chunkSubject 1
  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .noMessageFound _ => pure ()
  | other =>
    fail "the object metadata is absent before the index-0 resume" (describeGet other)

  let refusalSource ← freshContinuationSourceState 0
  match ← Nats.JetStream.Object.Client.resumeUpload client upload
      (Nats.JetStream.Object.ResumePoint.index 0)
      (makeContinuationSource refusalSource) with
  | .error (.resumeRefused detail) =>
    assertContains "the index-0 refusal names the stored chunk subject"
      chunkSubject detail
    let message :=
      Nats.JetStream.Object.Client.Error.message (.resumeRefused detail)
    assertContains "the index-0 refusal message names the stored chunk subject"
      chunkSubject message
  | .error error =>
    fail "resumeUpload refuses a stored prefix at index 0 with Error.resumeRefused"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok outcome =>
    fail "resumeUpload refuses a stored prefix at index 0" (describeOutcome outcome)

  let refusalServed ← refusalSource.served.get
  assertEq "the index-0 source serves no bytes before the refusal" 0 refusalServed
  observeChunkCount transport stream chunkSubject 1
  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .noMessageFound _ => pure ()
  | other =>
    fail "the object metadata stays absent after the index-0 refusal"
      (describeGet other)

  let continuation ← freshContinuationSourceState continuationStart
  let completed ←
    match ← Nats.JetStream.Object.Client.resumeUpload client upload
        (Nats.JetStream.Object.ResumePoint.index 1)
        (makeContinuationSource continuation) with
    | .error error =>
      fail "the index-1 control completes the stored prefix after the refusal"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete objectMeta) => pure objectMeta
    | .ok (.incomplete updated error) =>
      fail "the index-1 control completes the stored prefix after the refusal"
        s!"incomplete after {updated.chunks.size} chunks: \
          {Nats.JetStream.Object.Client.Error.message error}"

  assertEq "the index-1 control metadata carries the submitted name"
    zeroObjectName completed.name
  assertEq "the index-1 control metadata carries the submitted bucket"
    zeroBucket completed.bucket
  assertEq "the index-1 control metadata carries the incomplete upload's chunk-group identifier"
    upload.nuid completed.nuid
  assertEq "the index-1 control metadata carries the submitted byte count"
    submittedSize completed.size
  assertEq "the index-1 control metadata carries the submitted chunk count"
    3 completed.chunks
  assertEq "the index-1 control metadata carries the submitted whole-object digest"
    submittedDigest completed.digest
  let served ← continuation.served.get
  assertEq "the index-1 control's continuation source supplies the remaining bytes"
    (submittedSize - continuationStart) served
  observeChunkCount transport stream chunkSubject 3

/-- The real-broker success control: an untouched one-chunk stored prefix
resumes to a complete metadata matching the submitted payload. -/
private def untouchedPrefixCase (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport controlBucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  let upload ← firstIncompleteUpload client controlBucket controlObjectName
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor controlBucket upload.nuid
  let stream := Nats.JetStream.Object.Client.streamName controlBucket
  observeChunkCount transport stream chunkSubject 1

  let continuation ← freshContinuationSourceState continuationStart
  let completed ←
    match ← Nats.JetStream.Object.Client.resumeUpload client upload
        (Nats.JetStream.Object.ResumePoint.index 1)
        (makeContinuationSource continuation) with
    | .error error =>
      fail "resumeUpload completes an available stored prefix"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete objectMeta) => pure objectMeta
    | .ok (.incomplete updated error) =>
      fail "resumeUpload completes an available stored prefix"
        s!"incomplete after {updated.chunks.size} chunks: \
          {Nats.JetStream.Object.Client.Error.message error}"

  assertEq "the control metadata carries the submitted name"
    controlObjectName completed.name
  assertEq "the control metadata carries the submitted bucket"
    controlBucket completed.bucket
  assertEq "the control metadata carries the incomplete upload's chunk-group identifier"
    upload.nuid completed.nuid
  assertEq "the control metadata carries the submitted byte count"
    submittedSize completed.size
  assertEq "the control metadata carries the submitted chunk count"
    3 completed.chunks
  assertEq "the control metadata carries the submitted whole-object digest"
    submittedDigest completed.digest
  let served ← continuation.served.get
  assertEq "the control's continuation source supplies the remaining bytes"
    (submittedSize - continuationStart) served
  observeChunkCount transport stream chunkSubject 3

/-- The fake-broker unsupported-response case: filtered `STREAM.INFO` omits
`state.subjects`, so `resumeUpload` refuses and publishes nothing. -/
private def unsupportedResponseCase : IO Unit := do
  let upload := fakeUpload
  let (fake, client) ← fakeClientOver .omitSubjects
  let continuation ← freshContinuationSourceState continuationStart
  match ← Nats.JetStream.Object.Client.resumeUpload client upload
      (Nats.JetStream.Object.ResumePoint.index 1)
      (makeContinuationSource continuation) with
  | .error (.resumeRefused detail) =>
    assertContains "the unsupported-response refusal names the stored chunk subject"
      upload.chunkSubject detail
    let message :=
      Nats.JetStream.Object.Client.Error.message (.resumeRefused detail)
    assertContains "the unsupported-response refusal message names the stored chunk subject"
      upload.chunkSubject message
  | .error error =>
    fail "resumeUpload refuses an unsupported response with Error.resumeRefused"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok outcome =>
    fail "resumeUpload refuses an unsupported response"
      (describeOutcome outcome)

  let served ← continuation.served.get
  assertEq "the continuation source is not read after the refusal" 0 served
  let effects ← fake.effects.get
  assertEq "no chunk or metadata is published after the refusal"
    0 (publicationCount effects)
  let infoRequests := requestBodiesOn effects fakeStreamInfoSubject
  assertEq "the refusal queries the stored prefix once through filtered STREAM.INFO"
    1 infoRequests.size
  assertEq "the filtered STREAM.INFO query names the stored chunk subject"
    (some upload.chunkSubject) (subjectsFilterOf infoRequests[0]!)

/-- The fake-broker success control: filtered `STREAM.INFO` lists the stored
chunk subject and the chunk read returns chunk 0, so the resume publishes only
chunks 1 and 2 and the metadata. -/
private def listedPrefixCase : IO Unit := do
  let upload := fakeUpload
  let (fake, client) ← fakeClientOver .listSubject
  let continuation ← freshContinuationSourceState continuationStart
  let completed ←
    match ← Nats.JetStream.Object.Client.resumeUpload client upload
        (Nats.JetStream.Object.ResumePoint.index 1)
        (makeContinuationSource continuation) with
    | .error error =>
      fail "resumeUpload completes when the stored prefix is listed"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete objectMeta) => pure objectMeta
    | .ok (.incomplete updated error) =>
      fail "resumeUpload completes when the stored prefix is listed"
        s!"incomplete after {updated.chunks.size} chunks: \
          {Nats.JetStream.Object.Client.Error.message error}"

  assertEq "the listed-prefix control metadata carries the submitted name"
    fakeObjectName completed.name
  assertEq "the listed-prefix control metadata carries the submitted bucket"
    fakeBucket completed.bucket
  assertEq "the listed-prefix control metadata carries the upload's chunk-group identifier"
    fakeNuid completed.nuid
  assertEq "the listed-prefix control metadata carries the submitted byte count"
    submittedSize completed.size
  assertEq "the listed-prefix control metadata carries the submitted chunk count"
    3 completed.chunks
  assertEq "the listed-prefix control metadata carries the submitted whole-object digest"
    submittedDigest completed.digest
  let served ← continuation.served.get
  assertEq "the listed-prefix control's continuation source supplies the remaining bytes"
    (submittedSize - continuationStart) served

  let effects ← fake.effects.get
  let infoRequests := requestBodiesOn effects fakeStreamInfoSubject
  assertEq "the listed-prefix control queries the stored prefix through filtered STREAM.INFO"
    1 infoRequests.size
  assertEq "the filtered STREAM.INFO query names the stored chunk subject"
    (some upload.chunkSubject) (subjectsFilterOf infoRequests[0]!)
  let getRequests := requestBodiesOn effects fakeMsgGetSubject
  assertEq "the listed-prefix control reads the stored prefix through STREAM.MSG.GET"
    1 getRequests.size
  assertEq "the message-get query selects the stored chunk subject"
    (some upload.chunkSubject) (nextBySubjOf getRequests[0]!)

  let chunkPublications := publicationBodiesOn effects upload.chunkSubject
  assertEq "the listed-prefix control publishes only the remaining two chunks"
    2 chunkPublications.size
  assertBytes "the first published chunk is chunk 1, not a duplicated prefix"
    submittedChunks[1]! chunkPublications[0]!
  assertBytes "the second published chunk is chunk 2"
    submittedChunks[2]! chunkPublications[1]!

  let metaPublications := publicationBodiesOn effects fakeMetaSubject
  assertEq "the listed-prefix control publishes the metadata once" 1 metaPublications.size
  let text ←
    match String.fromUTF8? metaPublications[0]! with
    | some text => pure text
    | none =>
      fail "the captured metadata publication is UTF-8" "the payload is not UTF-8"
  match Nats.JetStream.Object.Meta.ofJsonString? text with
  | .error decodeError =>
    fail "the captured metadata publication decodes as object metadata" decodeError
  | .ok publishedMeta =>
    assertEq "the published metadata carries the submitted name"
      fakeObjectName publishedMeta.name
    assertEq "the published metadata carries the submitted bucket"
      fakeBucket publishedMeta.bucket
    assertEq "the published metadata carries the upload's chunk-group identifier"
      fakeNuid publishedMeta.nuid
    assertEq "the published metadata carries the submitted byte count"
      submittedSize publishedMeta.size
    assertEq "the published metadata carries the submitted chunk count"
      3 publishedMeta.chunks
    assertEq "the published metadata carries the submitted whole-object digest"
      submittedDigest publishedMeta.digest

/-! ## Entry point -/

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_OBJECT_PORT`. -/
private def portOf : Option String → Option UInt16
  | some text => text.toNat?.map fun value => value.toUInt16
  | none => none

private def brokerPort (args : List String) : IO UInt16 := do
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_OBJECT_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set \
          NATS_JETSTREAM_OBJECT_PORT")

/-- Start the one transport the driver uses for the real-broker cases. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port, inboxId := "contracts-jetstream-object" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    try
      let cases : List (String × IO Unit) :=
        [ ("missing stored prefix", missingPrefixCase transport)
        , ("stored prefix at index 0", zeroIndexCase transport)
        , ("untouched prefix control", untouchedPrefixCase transport)
        , ("unsupported server response", unsupportedResponseCase)
        , ("listed prefix control", listedPrefixCase) ]
      let failures ← IO.mkRef (#[] : Array String)
      for (label, action) in cases do
        try
          action
        catch error =>
          failures.modify fun accumulated => accumulated.push s!"{label}: {error}"
      let observed ← failures.get
      if observed.isEmpty then
        IO.println s!"PASS  {checkName}"
        return 0
      else
        IO.println s!"FAIL  {checkName}"
        for message in observed do
          IO.println s!"      {message}"
        return 1
    finally
      let _ ← TransportBridge.Client.close transport
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectResumeRefusalContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectResumeRefusalContract.run args)
