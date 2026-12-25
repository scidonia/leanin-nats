/-
  JO13: a corrupted stored chunk is refused as a typed digest mismatch on
  streamed download.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`create`, `createBucket`, `putFromSource`,
  `getToSink`, `get`) and the `JetStreamObjectTcp` LeanIn adapter, with a
  deterministic wrapper around the real `Nats.JetStream.Object.Broker` that
  flips one byte of the second chunk payload before the broker stores it while
  the metadata digest stays the digest of the original payload.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; the corrupting wrapper sits at the
  caller-supplied `Broker` seam; raw `STREAM.INFO` and `STREAM.MSG.GET` travel
  the same transport for the independent broker observations.  No socket other
  than the isolated broker is used.
  Given: an empty temporary store, bucket `jo13`, the deterministic 300 KiB
  payload whose byte at index `i` is `(37 * i + 11) % 256` and whose pinned
  chunk sizes are 131072, 131072 and 45056; the control object stored without
  corruption; and the corrupted object stored through the wrapper with the
  byte at the start of its second chunk flipped, leaving the stored metadata
  digest equal to the original payload's digest.  A sink records the supplied
  blocks' sizes and digest.
  When: the caller calls `getToSink` on the corrupted object, `get` on the
  corrupted object, and `getToSink` and `get` on the control object.
  Then: the corrupted `getToSink` returns the typed
  `Error.digestMismatch expected actual` where `expected` equals the metadata
  digest of the original payload and `actual` equals the digest of the
  corrupted bytes assembled from the broker's stored chunks; the sink received
  the stored blocks before the mismatch, each at most 131072 bytes; the
  corrupted `get` returns the same typed mismatch; and the control object's
  `getToSink` and `get` succeed with the submitted bytes and digest.

  Every relation is a structured value assertion over returned values, decoded
  broker replies and recorded sink blocks.  No assertion reads printed output;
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

namespace JetStreamObjectDigestMismatchContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev Broker := Nats.JetStream.Object.Broker
private abbrev ObjectMeta := Nats.JetStream.Object.Meta
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse
private abbrev StoredMessage := Nats.JetStream.Get.StoredMessage
private abbrev InfoOptions := Nats.JetStream.Api.Stream.StreamInfoRequest
private abbrev StreamInfo := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a corrupted stored chunk is refused on download as the typed digest mismatch naming the original and observed digests, while an uncorrupted control succeeds"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo13"

/-- The corrupted object's caller-supplied name. -/
private def corruptedName : String := "jo13-corrupted"

/-- The uncorrupted control object's caller-supplied name. -/
private def controlName : String := "jo13-control"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The submitted payload: the byte at index `i` is `(37 * i + 11) % 256`. -/
private def submittedData : ByteArray :=
  ByteArray.mk <| ((List.range submittedSize).toArray.map fun index =>
    UInt8.ofNat ((37 * index + 11) % 256))

/-- The byte the corrupting wrapper flips: the start of the second 131072-byte
chunk. -/
private def corruptionOffset : Nat := 131072

/-- The corrupted payload the broker stores for the corrupted object: the
submitted payload with the single byte at `corruptionOffset` flipped. -/
private def corruptedData : ByteArray :=
  let changed := ByteArray.mk
    #[UInt8.ofNat ((submittedData.get! corruptionOffset).toNat ^^^ 1)]
  submittedData.extract 0 corruptionOffset ++ changed ++
    submittedData.extract (corruptionOffset + 1) submittedSize

/-- The digest of the original payload, which the metadata records. -/
private def originalDigest : String :=
  Nats.JetStream.Object.digest submittedData

/-- The digest of the corrupted payload stored by the broker. -/
private def corruptedDigest : String :=
  Nats.JetStream.Object.digest corruptedData

/-- The source's piece size: 4093 bytes does not align with the 128 KiB chunk
boundary. -/
private def sourcePieceSize : Nat := 4093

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
private def messageGet (transport : Transport) (selector : GetSelector) :
    IO GetResponse := do
  let request ←
    match Nats.JetStream.Get.GetRequest.make?
        (Nats.JetStream.Object.Client.streamName bucket) selector with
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
private partial def readChunksFrom (transport : Transport) (chunkSubject : String)
    (expected : Nat) (lastSeq : Option UInt64) (acc : Array StoredMessage) :
    IO (Array StoredMessage) := do
  if acc.size >= expected then
    return acc
  else
    let selector : GetSelector :=
      { next_by_subj := some chunkSubject
        seq := lastSeq.map fun seq => seq + 1 }
    match ← messageGet transport selector with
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
            readChunksFrom transport chunkSubject expected (some message.seq)
              (acc.push message)
        | none =>
          readChunksFrom transport chunkSubject expected (some message.seq)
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

/-! ## The corrupting broker wrapper and the caller's sink -/

/-- The chunk-subject prefix of this bucket. -/
private def chunkSubjectPrefix : String := s!"$O.{bucket}.C."

/-- Flip the first byte of a chunk payload, unchanged for an empty payload. -/
private def corruptFirstByte (payload : ByteArray) : ByteArray :=
  if payload.isEmpty then
    payload
  else
    let changed := ByteArray.mk #[UInt8.ofNat ((payload.get! 0).toNat ^^^ 1)]
    changed ++ payload.extract 1 payload.size

/-- A deterministic wrapper around the real broker that flips the first byte of
the second chunk payload published on the bucket's chunk subjects before the
broker stores it, and passes every other publication through unchanged. -/
private def corruptingBroker (inner : Broker) : IO Broker := do
  let chunkPublishes ← IO.mkRef (0 : Nat)
  let payloadFor (subject : String) (payload : ByteArray) : IO ByteArray := do
    if subject.startsWith chunkSubjectPrefix then
      let index ← chunkPublishes.modifyGet fun count => (count, count + 1)
      if index == 1 then
        pure (corruptFirstByte payload)
      else
        pure payload
    else
      pure payload
  pure
    { inner with
      publish := fun subject payload headers => do
        let payload ← payloadFor subject payload
        inner.publish subject payload headers
      publishAck := fun subject payload headers timeoutMs => do
        let payload ← payloadFor subject payload
        inner.publishAck subject payload headers timeoutMs }

/-- A deterministic source yielding `data` in 4093-byte pieces. -/
private def sourceFor (data : ByteArray) : IO Nats.JetStream.Object.Source := do
  let offset ← IO.mkRef (0 : Nat)
  let source : Nats.JetStream.Object.Source :=
    { read := fun requested => do
        let start ← offset.get
        let remaining := data.size - start
        if remaining == 0 then
          pure (.ok ByteArray.empty)
        else
          let available := min sourcePieceSize remaining
          let size := min available requested
          if size == 0 then
            pure (.error s!"the source was asked for {requested} bytes")
          else
            offset.set (start + size)
            pure (.ok (data.extract start (start + size))) }
  pure source

/-- The sink state: the blocks it received, the largest block, the running
hash and the accepted byte count. -/
private structure SinkState where
  blocks : IO.Ref (Array ByteArray)
  maxBlockSize : IO.Ref Nat
  total : IO.Ref Nat
  hash : IO.Ref Nats.JetStream.Object.Sha256.State

/-- A fresh sink state. -/
private def freshSinkState : IO SinkState := do
  let blocks ← IO.mkRef (#[] : Array ByteArray)
  let maxBlockSize ← IO.mkRef (0 : Nat)
  let total ← IO.mkRef (0 : Nat)
  let hash ← IO.mkRef Nats.JetStream.Object.Sha256.init
  pure { blocks, maxBlockSize, total, hash }

/-- The sink: it records every supplied block and its size, and feeds the
running hash and byte count. -/
private def makeSink (state : SinkState) : Nats.JetStream.Object.Sink :=
  { write := fun block => do
      state.blocks.modify fun blocks => blocks.push block
      state.maxBlockSize.modify fun current => max current block.size
      state.hash.modify fun hash => Nats.JetStream.Object.Sha256.update hash block
      state.total.modify fun total => total + block.size
      pure (.ok ()) }

/-- The incremental digest the sink computed over its blocks. -/
private def sinkDigest (state : SinkState) : IO String := do
  let hash ← state.hash.get
  pure <| "SHA-256=" ++
    Nats.JetStream.Object.base64UrlEncode
      (Nats.JetStream.Object.Sha256.finalize hash)

/-- Assert the sink received the stored blocks in order: their sizes, each at
most the chunk size, their byte total, their assembled bytes and their
incremental digest. -/
private def observeSink (state : SinkState) (expectedBytes : ByteArray)
    (assertion : String) : IO Unit := do
  let blocks ← state.blocks.get
  let blockSizes := blocks.map fun block => block.size
  assertEq s!"{assertion}: the sink received the stored chunk sizes"
    pinnedChunkSizes blockSizes
  assertTrue s!"{assertion}: every sink block is at most the chunk size"
    s!"observed block sizes {repr blockSizes}"
    (blocks.all fun block => block.size ≤ Nats.JetStream.Object.chunkSize)
  let maxBlockSize ← state.maxBlockSize.get
  assertTrue s!"{assertion}: the sink's largest block is at most the chunk size"
    s!"the largest supplied block was {maxBlockSize} bytes"
    (maxBlockSize ≤ Nats.JetStream.Object.chunkSize)
  let assembled := Nats.JetStream.Object.assemble blocks.toList
  assertBytes s!"{assertion}: the sink received the stored bytes in order"
    expectedBytes assembled
  let total ← state.total.get
  assertEq s!"{assertion}: the sink received the stored byte count"
    expectedBytes.size total
  assertEq s!"{assertion}: the sink's incremental digest equals the stored bytes' digest"
    (Nats.JetStream.Object.digest expectedBytes) (← sinkDigest state)

/-- Read the broker's stored chunks for `objectMeta` and return the assembled bytes
and their digest. -/
private def readStored (transport : Transport) (stream : String)
    (objectMeta : ObjectMeta) (assertion : String) :
    IO (ByteArray × String) := do
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor bucket objectMeta.nuid
  observeChunkCount transport stream chunkSubject objectMeta.chunks
  let stored ← readChunksFrom transport chunkSubject objectMeta.chunks none #[]
  assertEq s!"{assertion}: the broker holds every chunk the metadata records"
    objectMeta.chunks stored.size
  let sizes := stored.map fun message => message.data.size
  assertEq s!"{assertion}: the broker-read chunks have the pinned sizes"
    pinnedChunkSizes sizes
  let assembled :=
    Nats.JetStream.Object.assemble (stored.toList.map fun message => message.data)
  pure (assembled, Nats.JetStream.Object.digest assembled)

/-- The metadata document the broker stores for `name`. -/
private def observeStoredMetadata (transport : Transport) (name : String) :
    IO ObjectMeta := do
  let metaSubject := Nats.JetStream.Object.metaSubjectFor bucket name
  match ← messageGet transport { last_by_subj := some metaSubject } with
  | .success message =>
    match String.fromUTF8? message.data with
    | none => fail "the stored metadata is UTF-8 text" "the metadata message is not UTF-8"
    | some text =>
      match Nats.JetStream.Object.Meta.ofJsonString? text with
      | .error message => fail "the stored metadata decodes as object metadata" message
      | .ok objectMeta => pure objectMeta
  | other =>
    fail "the metadata subject's last message is the stored metadata"
      (describeGet other)

/-- Store `data` as object `name` through public `putFromSource`. -/
private def storeFromSource (client : ObjectClient) (name : String)
    (data : ByteArray) (assertion : String) : IO ObjectMeta := do
  let source ← sourceFor data
  match ← Nats.JetStream.Object.Client.putFromSource client name source with
  | .error error =>
    fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok (.complete objectMeta) => pure objectMeta
  | .ok (.incomplete upload error) =>
    fail assertion
      s!"incomplete after {upload.chunks.size} acknowledged chunks: \
        {Nats.JetStream.Object.Client.Error.message error}"

/-- Assert a typed digest mismatch names `originalDigest` as expected and
`corruptedDigest` as actual. -/
private def assertDigestMismatch (assertion expected actual : String) : IO Unit := do
  assertEq s!"{assertion}: the expected digest is the metadata digest of the original payload"
    originalDigest expected
  assertEq s!"{assertion}: the observed digest is the corrupted stored bytes' digest"
    corruptedDigest actual
  assertTrue s!"{assertion}: the expected and observed digests differ"
    s!"both are {repr expected}" (expected != actual)

/-! ## The scenario -/

/-- Run the corrupted and control downloads once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let controlClient ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  let wrapped ← corruptingBroker (JetStreamObjectTcp.brokerFor transport)
  let corruptedClient ←
    match ← Nats.JetStream.Object.Client.create wrapped bucket with
    | .ok client => pure client
    | .error error =>
      fail "the corrupting object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket controlClient with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- Store the corrupted object through the wrapper and the control object
  -- through the real broker unchanged.
  let corruptedMeta ← storeFromSource corruptedClient corruptedName submittedData
    "putFromSource stores the corrupted object"
  let controlMeta ← storeFromSource controlClient controlName submittedData
    "putFromSource stores the control object"

  assertEq "the corrupted object's returned metadata carries the original digest"
    originalDigest corruptedMeta.digest
  assertEq "the control object's returned metadata carries the original digest"
    originalDigest controlMeta.digest
  assertTrue "the corrupted stored bytes' digest differs from the original digest"
    s!"both are {repr originalDigest}" (corruptedDigest != originalDigest)

  -- Independent broker observation: the corrupted object's stored metadata
  -- still carries the original digest while its stored chunks assemble to the
  -- corrupted payload; the control object's chunks assemble to the submitted
  -- payload.
  let stream := Nats.JetStream.Object.Client.streamName bucket
  let storedMeta ← observeStoredMetadata transport corruptedName
  assertEq "the broker-stored metadata of the corrupted object carries the original digest"
    originalDigest storedMeta.digest
  let (corruptedStored, corruptedStoredDigest) ←
    readStored transport stream corruptedMeta "the corrupted object"
  assertBytes "the broker's stored chunks assemble to the corrupted payload"
    corruptedData corruptedStored
  assertEq "the broker's corrupted stored chunks digest to the corrupted digest"
    corruptedDigest corruptedStoredDigest
  let (controlStored, controlStoredDigest) ←
    readStored transport stream controlMeta "the control object"
  assertBytes "the broker's control chunks assemble to the submitted payload"
    submittedData controlStored
  assertEq "the broker's control stored chunks digest to the original digest"
    originalDigest controlStoredDigest

  -- Corrupted streamed download: the typed mismatch and the blocks the sink
  -- received before it.
  let corruptedSink ← freshSinkState
  match ← Nats.JetStream.Object.Client.getToSink corruptedClient corruptedName
      (makeSink corruptedSink) with
  | .error (.digestMismatch expected actual) =>
    assertDigestMismatch "getToSink on the corrupted object" expected actual
  | .error error =>
    fail "getToSink on the corrupted object reports a typed digest mismatch"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ =>
    fail "getToSink on the corrupted object reports a typed digest mismatch"
      "the download reported success"
  observeSink corruptedSink corruptedData "getToSink on the corrupted object"

  -- Corrupted whole-object read: the same typed mismatch.
  match ← Nats.JetStream.Object.Client.get corruptedClient corruptedName with
  | .error (.digestMismatch expected actual) =>
    assertDigestMismatch "get on the corrupted object" expected actual
  | .error error =>
    fail "get on the corrupted object reports a typed digest mismatch"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ =>
    fail "get on the corrupted object reports a typed digest mismatch"
      "the read reported success"

  -- Control streamed download: succeeds with the submitted bytes and metadata.
  let controlSink ← freshSinkState
  let deliveredMeta ←
    match ← Nats.JetStream.Object.Client.getToSink controlClient controlName
        (makeSink controlSink) with
    | .error error =>
      fail "getToSink on the control object succeeds"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok objectMeta => pure objectMeta
  assertEq "getToSink returns the control object's name"
    controlMeta.name deliveredMeta.name
  assertEq "getToSink returns the control object's bucket"
    controlMeta.bucket deliveredMeta.bucket
  assertEq "getToSink returns the control object's chunk-group identifier"
    controlMeta.nuid deliveredMeta.nuid
  assertEq "getToSink returns the control object's byte count"
    controlMeta.size deliveredMeta.size
  assertEq "getToSink returns the control object's chunk count"
    controlMeta.chunks deliveredMeta.chunks
  assertEq "getToSink returns the control object's digest"
    controlMeta.digest deliveredMeta.digest
  observeSink controlSink submittedData "getToSink on the control object"

  -- Control whole-object read: succeeds with the submitted bytes and metadata.
  match ← Nats.JetStream.Object.Client.get controlClient controlName with
  | .error error =>
    fail "get on the control object succeeds"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok stored =>
    assertBytes "get returns the control object's submitted bytes"
      submittedData stored.data
    assertEq "get returns the control object's name"
      controlMeta.name stored.metadata.name
    assertEq "get returns the control object's bucket"
      controlMeta.bucket stored.metadata.bucket
    assertEq "get returns the control object's chunk-group identifier"
      controlMeta.nuid stored.metadata.nuid
    assertEq "get returns the control object's byte count"
      controlMeta.size stored.metadata.size
    assertEq "get returns the control object's chunk count"
      controlMeta.chunks stored.metadata.chunks
    assertEq "get returns the control object's digest"
      controlMeta.digest stored.metadata.digest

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

/-- Start the one transport the driver uses for the public clients and its own
broker observations. -/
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
      exercise transport
    finally
      let _ ← TransportBridge.Client.close transport
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectDigestMismatchContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectDigestMismatchContract.run args)
