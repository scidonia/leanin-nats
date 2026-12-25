/-
  JO10: object info lists the stored chunks and the object digest.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `put`, `info`,
  `metadata`) and the `JetStreamObjectTcp` LeanIn adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; raw `STREAM.MSG.GET` requests travel the
  same transport for the independent broker observation.  No external network
  is reached.
  Given: an empty temporary store, bucket `jo10`, and the submitted object
  `jo10-object` whose deterministic 300 KiB payload has byte `i % 251` at
  index `i` and pinned chunk sizes 131072, 131072 and 45056, so the distinct
  per-chunk bytes make each chunk's digest bind its position.  A missing name
  `jo10-missing` is inspected as the control.
  When: the caller calls `info` on `jo10-object` and on `jo10-missing`.
  Then: `ObjectInfo.document` equals the public `metadata` document and carries
  the stored object's name, bucket, chunk-group identifier, size, chunk count
  and digest; the listing has one entry per metadata chunk, each with its
  zero-based index, the object's chunk subject, a strictly increasing stream
  sequence, the pinned chunk size and the per-chunk digest of the
  corresponding submitted chunk; raw `STREAM.MSG.GET` of the chunk subject
  agrees with the first entry; and the missing name returns the typed
  `Error.missingObject` naming it.

  Every relation is a structured value assertion over returned values and
  decoded broker replies.  No assertion reads printed output; the `PASS`/`FAIL`
  line reports the result and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import JetStreamObjectTcp

namespace JetStreamObjectInfoContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: object info lists the stored chunks and the object digest, and refuses a missing name"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo10"

/-- The submitted object's caller-supplied name. -/
private def submittedName : String := "jo10-object"

/-- The absent object name the missing-object control inspects. -/
private def missingName : String := "jo10-missing"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The submitted payload: the byte at index `i` is `i % 251`. -/
private def submittedData : ByteArray :=
  ByteArray.mk <| ((List.range submittedSize).toArray.map fun index =>
    UInt8.ofNat (index % 251))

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

/-! ## The scenario -/

/-- The chunk listing must agree with the stored metadata, the submitted
payload's chunking, and the broker's first stored chunk. -/
private def observeListing (transport : Transport) (chunkSubject : String)
    (chunks : Array Nats.JetStream.Object.ChunkInfo) : IO Unit := do
  let expectedChunks := (Nats.JetStream.Object.chunkify submittedData).toArray
  let expectedDigests := expectedChunks.map fun chunk =>
    Nats.JetStream.Object.digest chunk

  assertEq "the info listing has one entry per stored chunk"
    pinnedChunkSizes.size chunks.size
  let indices := chunks.map fun chunk => chunk.index
  assertEq "the info entries carry indices 0, 1 and 2" #[0, 1, 2] indices
  let subjects := chunks.map fun chunk => chunk.subject
  let expectedSubjects :=
    (List.range chunks.size).toArray.map fun _ => chunkSubject
  assertEq "every info entry carries the object's chunk subject"
    expectedSubjects subjects
  let sizes := chunks.map fun chunk => chunk.size
  assertEq "the info entries carry the pinned chunk sizes"
    pinnedChunkSizes sizes
  assertEq "the info entry sizes are the submitted bytes' chunking"
    (expectedChunks.map fun chunk => chunk.size) sizes
  let digests := chunks.map fun chunk => chunk.digest
  assertEq "the info entry digests are the per-chunk digests of the submitted chunks"
    expectedDigests digests

  let sequences := chunks.map fun chunk => chunk.seq
  assertTrue "the info entries carry strictly increasing stream sequences"
    s!"observed sequences {repr sequences}"
    (match sequences.toList with
      | [first, second, third] => first < second && second < third
      | _ => false)

  -- Affirmative control: the broker's own first stored chunk message agrees
  -- with the first entry's subject, converted sequence, size and digest.
  match ← messageGet transport { next_by_subj := some chunkSubject } with
  | .success message =>
    let first := chunks[0]!
    assertEq "the broker's first chunk carries the object's chunk subject"
      chunkSubject message.subject
    assertEq "the broker's first chunk matches the first entry's subject"
      first.subject message.subject
    assertEq "the broker's first chunk sequence matches the first entry's sequence"
      first.seq message.seq.toNat
    assertEq "the broker's first chunk size matches the first entry's size"
      first.size message.data.size
    assertEq "the broker's first chunk digest matches the first entry's digest"
      first.digest (Nats.JetStream.Object.digest message.data)
  | other =>
    fail "the broker holds the object's first chunk"
      (describeGet other)

/-- Run the object info inspection once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  let stored ←
    match ← Nats.JetStream.Object.Client.put client submittedName submittedData with
    | .error error =>
      fail "put stores the submitted object"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok objectMeta => pure objectMeta
  assertEq "put records the submitted byte count"
    submittedData.size stored.size
  assertEq "put records the submitted chunk count" 3 stored.chunks
  assertEq "put records the digest of the submitted bytes"
    (Nats.JetStream.Object.digest submittedData) stored.digest

  let metadataDocument ←
    match ← Nats.JetStream.Object.Client.metadata client submittedName with
    | .error error =>
      fail "metadata reads the submitted object's document"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok document => pure document

  let objectInfo : Nats.JetStream.Object.ObjectInfo ←
    match ← Nats.JetStream.Object.Client.info client submittedName with
    | .error error =>
      fail "info reads the submitted object"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok objectInfo => pure objectInfo

  assertEq "info returns the public metadata document"
    metadataDocument objectInfo.document
  let documentMeta := objectInfo.document.objectMeta
  assertEq "the info document carries the stored object's name"
    stored.name documentMeta.name
  assertEq "the info document carries the stored object's bucket"
    stored.bucket documentMeta.bucket
  assertEq "the info document carries the stored object's chunk-group identifier"
    stored.nuid documentMeta.nuid
  assertEq "the info document carries the stored object's byte count"
    stored.size documentMeta.size
  assertEq "the info document carries the stored object's chunk count"
    stored.chunks documentMeta.chunks
  assertEq "the info document carries the stored object's digest"
    stored.digest documentMeta.digest

  assertEq "the info listing's entry count equals the metadata chunk count"
    metadataDocument.objectMeta.chunks objectInfo.chunks.size
  assertEq "the info listing's entry count is three" 3 objectInfo.chunks.size

  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor bucket stored.nuid
  observeListing transport chunkSubject objectInfo.chunks

  -- Missing-name control: the typed missing-object outcome naming the name.
  match ← Nats.JetStream.Object.Client.info client missingName with
  | .error (.missingObject name) =>
    assertEq "info names the missing object" missingName name
  | .error error =>
    fail "info on a missing name reports a typed missing object"
      (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ =>
    fail "info on a missing name reports a typed missing object"
      "an object info was returned"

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

/-- Start the one transport the driver uses for the public client and its own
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

end JetStreamObjectInfoContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectInfoContract.run args)
