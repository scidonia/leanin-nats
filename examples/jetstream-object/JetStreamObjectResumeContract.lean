/-
  JO11: a resumable upload completes from stored chunks by index and by digest.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `putFromSource`,
  `resumeUpload`, `ResumePoint`, `get`) and the `JetStreamObjectTcp` LeanIn
  adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; caller-supplied deterministic sources
  supply the first chunk and then the remaining chunks, and raw `STREAM.INFO`
  and `STREAM.MSG.GET` requests travel the same transport for the independent
  broker observations.  No external network is reached and no fake broker
  stands in for the server.
  Given: an empty temporary store and two independent buckets,
  `jo11-index` and `jo11-digest`, each with its own object and its own
  deterministic 300 KiB payload whose byte at index `i` is `i % 251` and whose
  pinned chunk sizes are 131072, 131072 and 45056, so the three chunks have
  distinct per-chunk digests.  In each bucket the first `putFromSource` reads
  one 131072-byte chunk and is then given a source error, leaving one orphan
  chunk on the object's chunk subject and no metadata.
  When: case A resumes with `ResumePoint.index 1` and a continuation source
  yielding the bytes from offset 131072; case B resumes with
  `ResumePoint.digest` naming the actual per-chunk digest of the stored first
  chunk and the same continuation source.
  Then: both resumed uploads complete with metadata carrying the submitted
  size, chunk count and digest; the raw chunk subject holds exactly three
  chunks with the pinned sizes in sequence order and the first chunk keeps its
  stream sequence and bytes, so no prefix is duplicated; the raw metadata is
  absent before the resume and present after; and public `get` returns the
  submitted bytes and digest.

  Every relation is a structured value assertion over returned values, decoded
  broker replies and recorded source state.  No assertion reads printed output;
  the `PASS`/`FAIL` line reports the result and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectResumeContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev Upload := Nats.JetStream.Object.Upload
private abbrev ResumePoint := Nats.JetStream.Object.ResumePoint
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse
private abbrev StoredMessage := Nats.JetStream.Get.StoredMessage
private abbrev InfoOptions := Nats.JetStream.Api.Stream.StreamInfoRequest
private abbrev StreamInfo := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: an interrupted upload resumes from its stored chunk prefix by index and by per-chunk digest without duplicating the prefix"

/-- The bucket whose resumed upload selects its prefix by index. -/
private def indexBucket : String := "jo11-index"

/-- The object stored and resumed in the index bucket. -/
private def indexObjectName : String := "jo11-index-object"

/-- The bucket whose resumed upload selects its prefix by per-chunk digest. -/
private def digestBucket : String := "jo11-digest"

/-- The object stored and resumed in the digest bucket. -/
private def digestObjectName : String := "jo11-digest-object"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The submitted payload: the byte at index `i` is `i % 251`, so the three
chunks have distinct per-chunk digests. -/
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

/-- Read `expected` chunks of `chunkSubject` from the broker, in stream-sequence
order. -/
private partial def readChunksFrom (transport : Transport) (stream chunkSubject : String)
    (expected : Nat) (lastSeq : Option UInt64) (acc : Array StoredMessage) :
    IO (Array StoredMessage) := do
  if acc.size >= expected then
    return acc
  else
    let selector : GetSelector :=
      { next_by_subj := some chunkSubject
        seq := lastSeq.map fun seq => seq + 1 }
    match ← messageGet transport stream selector with
    | .success message =>
      if message.subject != chunkSubject then
        fail "every broker-read chunk carries the object's chunk subject"
          s!"expected {chunkSubject}, observed {message.subject}"
      else
        match lastSeq with
        | some previous =>
          if message.seq ≤ previous then
            fail "the broker-read chunks have strictly increasing stream sequences"
              s!"previous sequence {previous}, observed {message.seq}"
          else
            readChunksFrom transport stream chunkSubject expected (some message.seq)
              (acc.push message)
        | none =>
          readChunksFrom transport stream chunkSubject expected (some message.seq)
            (acc.push message)
    | other =>
      fail "the broker holds every chunk the metadata records"
        s!"after {acc.size} of {expected} chunks: {describeGet other}"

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
    assertEq "the broker holds the chunk count the metadata records" expected count
  | .error _ =>
    fail "the broker holds the chunk count the metadata records"
      s!"the count is {countJson.compress}"

/-! ## Deterministic sources -/

/-- The state of the source that supplies the first chunk and then fails: how
many times it was asked. -/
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

/-- The state of the source that supplies the bytes after the stored prefix:
its current offset, the largest request it saw and how many bytes it served. -/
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

/-! ## The scenario -/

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

/-- Start the one transport the driver uses for the public client and its own
broker observations. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port, inboxId := "contracts-jetstream-object" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

/-- Run one interrupted-then-resumed upload in `bucket` for `objectName`,
resuming at `point`. -/
private def exerciseCase (transport : Transport) (bucket objectName : String)
    (point : ResumePoint) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- The first upload stops after its first acknowledged chunk and records it.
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
  assertEq "the incomplete upload records exactly the stored chunk count" 1 upload.chunks.size
  assertEq "the incomplete upload records the stored byte count" 131072 upload.size
  let firstRecord := upload.chunks[0]!
  assertEq "the recorded chunk carries index 0" 0 firstRecord.index
  assertEq "the recorded chunk carries the first chunk's size" 131072 firstRecord.size
  assertEq "the recorded chunk carries the first chunk's per-chunk digest"
    submittedChunkDigests[0]! firstRecord.digest

  match point with
  | .index n =>
    assertEq "the index resume point selects the one stored chunk" 1 n
  | .digest selectedDigest =>
    assertEq "the digest resume point names the stored chunk's actual per-chunk digest"
      submittedChunkDigests[0]! selectedDigest
    assertTrue "the selected per-chunk digest is distinct from the other chunks' digests"
      s!"selected {selectedDigest}, other digests {repr submittedChunkDigests}"
      (submittedChunkDigests[1]! != selectedDigest &&
        submittedChunkDigests[2]! != selectedDigest)

  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor bucket upload.nuid
  let metaSubject := Nats.JetStream.Object.metaSubjectFor bucket objectName
  let stream := Nats.JetStream.Object.Client.streamName bucket

  -- Before the resume: one orphan chunk is stored, the metadata is absent, and
  -- the affirmative chunk selector reads the stored first chunk.
  observeChunkCount transport stream chunkSubject 1
  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .noMessageFound _ => pure ()
  | other =>
    fail "the object metadata is absent before the resume"
      (describeGet other)
  let firstSequence ←
    match ← messageGet transport stream { next_by_subj := some chunkSubject } with
    | .success message =>
      assertEq "the stored first chunk carries the object's chunk subject"
        chunkSubject message.subject
      assertEq "the stored first chunk carries the pinned first chunk size"
        131072 message.data.size
      assertBytes "the stored first chunk carries the submitted first chunk's bytes"
        submittedChunks[0]! message.data
      assertEq "the stored first chunk digests to the recorded per-chunk digest"
        firstRecord.digest (Nats.JetStream.Object.chunkDigest message.data)
      pure message.seq
    | other =>
      fail "the affirmative chunk selector finds the stored first chunk"
        (describeGet other)

  -- Resume at the selected point from a source positioned after the prefix.
  let continuation ← freshContinuationSourceState continuationStart
  let completed ←
    match ← Nats.JetStream.Object.Client.resumeUpload client upload point
        (makeContinuationSource continuation) with
    | .error error =>
      fail "resumeUpload completes the upload"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete objectMeta) => pure objectMeta
    | .ok (.incomplete updated error) =>
      fail "resumeUpload completes the upload"
        s!"incomplete after {updated.chunks.size} chunks: \
          {Nats.JetStream.Object.Client.Error.message error}"

  assertEq "the completed metadata carries the submitted name"
    objectName completed.name
  assertEq "the completed metadata carries the submitted bucket"
    bucket completed.bucket
  assertEq "the completed metadata carries the incomplete upload's chunk-group identifier"
    upload.nuid completed.nuid
  assertEq "the completed metadata carries the submitted byte count"
    submittedSize completed.size
  assertEq "the completed metadata carries the submitted chunk count"
    3 completed.chunks
  assertEq "the completed metadata carries the submitted whole-object digest"
    submittedDigest completed.digest
  let served ← continuation.served.get
  assertEq "the continuation source supplied exactly the bytes after the stored prefix"
    (submittedSize - continuationStart) served
  let maxRequested ← continuation.maxRequested.get
  assertTrue "the continuation source was never asked for more than the chunk size"
    s!"the continuation source was asked for {maxRequested} bytes, over \
      {Nats.JetStream.Object.chunkSize}"
    (maxRequested ≤ Nats.JetStream.Object.chunkSize)

  -- After the resume: exactly three chunks, no duplicated prefix, metadata
  -- present, and public get returns the submitted content.
  observeChunkCount transport stream chunkSubject 3
  let stored ← readChunksFrom transport stream chunkSubject 3 none #[]
  assertEq "the broker holds the resumed object's three chunks" 3 stored.size
  let storedSizes := stored.map fun message => message.data.size
  assertEq "the stored chunks have the pinned sizes in sequence order"
    pinnedChunkSizes storedSizes
  match stored.toList with
  | first :: _ =>
    assertEq "the stored first chunk keeps its stream sequence across the resume"
      firstSequence first.seq
    assertBytes "the stored first chunk keeps the submitted first chunk's bytes"
      submittedChunks[0]! first.data
  | [] =>
    fail "the broker holds the resumed object's chunks" "no chunk was read"
  let storedBytes :=
    Nats.JetStream.Object.assemble (stored.toList.map fun message => message.data)
  assertBytes "the stored chunks assemble to the submitted bytes"
    submittedData storedBytes
  assertEq "the stored chunks digest to the completed metadata's digest"
    completed.digest (Nats.JetStream.Object.digest storedBytes)

  match ← messageGet transport stream { last_by_subj := some metaSubject } with
  | .success message =>
    let text ←
      match String.fromUTF8? message.data with
      | some text => pure text
      | none => fail "the stored metadata is UTF-8" "the stored metadata is not UTF-8"
    match Nats.JetStream.Object.Meta.ofJsonString? text with
    | .error decodeError =>
      fail "the stored metadata decodes as object metadata" decodeError
    | .ok storedMeta =>
      assertEq "the raw metadata names the submitted object" objectName storedMeta.name
      assertEq "the raw metadata carries the submitted bucket" bucket storedMeta.bucket
      assertEq "the raw metadata carries the incomplete upload's chunk-group identifier"
        upload.nuid storedMeta.nuid
      assertEq "the raw metadata carries the submitted byte count"
        submittedSize storedMeta.size
      assertEq "the raw metadata carries the submitted chunk count"
        3 storedMeta.chunks
      assertEq "the raw metadata carries the submitted whole-object digest"
        submittedDigest storedMeta.digest
  | other =>
    fail "the raw metadata is present after the resume"
      (describeGet other)

  match ← Nats.JetStream.Object.Client.get client objectName with
  | .error error =>
    fail "get reads the resumed object"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok storedObject =>
    assertEq "get returns the completed metadata's name"
      completed.name storedObject.metadata.name
    assertEq "get returns the completed metadata's bucket"
      completed.bucket storedObject.metadata.bucket
    assertEq "get returns the completed metadata's chunk-group identifier"
      completed.nuid storedObject.metadata.nuid
    assertEq "get returns the completed metadata's byte count"
      completed.size storedObject.metadata.size
    assertEq "get returns the completed metadata's chunk count"
      completed.chunks storedObject.metadata.chunks
    assertEq "get returns the completed metadata's digest"
      completed.digest storedObject.metadata.digest
    assertBytes "get returns the submitted bytes" submittedData storedObject.data
    assertEq "get returns the submitted digest"
      submittedDigest storedObject.metadata.digest

/-- Run both resume cases against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  assertEq "the submitted payload has three chunks" 3 submittedChunks.size
  assertTrue "the submitted payload's three chunks have distinct per-chunk digests"
    s!"observed per-chunk digests {repr submittedChunkDigests}"
    (submittedChunkDigests[0]! != submittedChunkDigests[1]! &&
      submittedChunkDigests[1]! != submittedChunkDigests[2]! &&
      submittedChunkDigests[0]! != submittedChunkDigests[2]!)
  exerciseCase transport indexBucket indexObjectName
    (Nats.JetStream.Object.ResumePoint.index 1)
  exerciseCase transport digestBucket digestObjectName
    (Nats.JetStream.Object.ResumePoint.digest submittedChunkDigests[0]!)

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    try
      exercise transport
    finally
      let _ ← TransportBridge.Client.close transport
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectResumeContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectResumeContract.run args)
