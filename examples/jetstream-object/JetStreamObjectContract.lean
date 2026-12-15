/-
  JO1: the object store's lifecycle against a real broker.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API and the `JetStreamObjectTcp` LeanIn adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; raw `STREAM.INFO` and `STREAM.MSG.GET`
  requests travel the same transport for the independent broker observations.
  Given: an empty temporary store, bucket `jo1`, and the submitted object
  `jo1-object` whose deterministic 300 KiB payload splits into chunks of
  131072, 131072 and 45056 bytes.
  When: the caller creates the bucket, stores the submitted object, reads it
  back, lists before deletion, reads the submitted object's chunk subject from
  the broker, deletes the submitted object, and inspects the post-delete broker
  and public-client state.
  Then: the broker's stream configuration, the returned metadata, the
  broker-persisted chunk layout, the bytes assembled from the broker's
  messages, the public `get` result and `list` are bound to the submitted input;
  the listing holds the stored object's record alone before deletion and is
  empty after, and delete removes the chunks and tombstones the metadata, with
  affirmative pre-delete controls for both absence detectors.

  Every relation is a structured value assertion over decoded replies and
  returned values.  No assertion reads printed output; the `PASS`/`FAIL` line
  reports the result and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse
private abbrev StoredMessage := Nats.JetStream.Get.StoredMessage
private abbrev ObjectMeta := Nats.JetStream.Object.Meta
private abbrev InfoOptions := Nats.JetStream.Api.Stream.StreamInfoRequest
private abbrev StreamInfo := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a multi-chunk object round-trips byte for byte through the broker's chunks, the listing holds its record alone, and delete removes the chunks and tombstones the metadata"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo1"

/-- The submitted object's caller-supplied name. -/
private def submittedName : String := "jo1-object"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The first chunk's pinned length. -/
private def firstChunkSize : Nat := 131072

/-- The submitted payload: the byte at index `i` is `(37 * i + 11) % 256`. -/
private def submittedData : ByteArray :=
  ByteArray.mk <| ((List.range submittedSize).toArray.map fun index =>
    UInt8.ofNat ((37 * index + 11) % 256))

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

/-- Require two byte arrays to agree byte for byte, reporting the first
difference or the differing lengths.  Comparing whole objects by their 300 KiB
`repr` would report nothing a reader could use. -/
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

/-- Reverse the order a sorted comparison needs. -/
private def sortedStrings (values : Array String) : Array String :=
  values.qsort fun left right => left < right

/-- A member of a broker reply, named when it is absent. -/
private def member (assertion : String) (json : Json) (key : String) : IO Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => fail assertion s!"the broker reply has no member {key}"

/-- Send one request on `subject` and decode its reply as JSON.

This is the driver's own observation channel: it uses the same started LeanIn
transport as the adapter, and it reads the broker's structured reply rather
than the object client's state. -/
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

/-- A `STREAM.INFO` exchange: the decoded description and the raw reply, whose
`config.allow_rollup_hdrs` member the shared configuration model does not
carry. -/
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
order.

The first read selects the subject's first message; every later read passes the
previous sequence plus one, because the server treats `seq` with `next_by_subj`
as at-or-after rather than strictly after.  Each message must carry the chunk
subject and a greater sequence than the one before it. -/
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

/-! ## The scenario -/

/-- The bucket creation's own stream description: names, filters and policies. -/
private def observeStream (transport : Transport) (stream : String) : IO Unit := do
  let (infoJson, info) ← streamInfo transport stream none
  assertEq "the bucket's stream is named OBJ_jo1" "OBJ_jo1" info.config.name
  assertEq "the bucket's stream stores exactly the chunk and metadata subject filters"
    (sortedStrings #["$O.jo1.C.>", "$O.jo1.M.>"])
    (sortedStrings info.config.subjects)
  assertEq "the bucket's stream retains messages under limits retention"
    Nats.JetStream.RetentionPolicy.limits info.config.retention
  assertEq "the bucket's stream is file-backed"
    Nats.JetStream.StoragePolicy.file info.config.storage
  assertEq "the bucket's stream discards new messages when it is full"
    Nats.JetStream.DiscardPolicy.new info.config.discard
  let config ← member "the bucket's stream accepts rollup headers" infoJson "config"
  let rollup ←
    match config.getObjVal? "allow_rollup_hdrs" with
    | .ok value => pure value
    | .error _ =>
      fail "the bucket's stream accepts rollup headers"
        s!"the config has no member allow_rollup_hdrs: {config.compress.take 400}"
  match rollup.getBool? with
  | .ok true => pure ()
  | .ok false =>
    fail "the bucket's stream accepts rollup headers" "allow_rollup_hdrs is false"
  | .error _ =>
    fail "the bucket's stream accepts rollup headers"
      s!"allow_rollup_hdrs is {rollup.compress}"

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

/-- The pre-delete listing: the bucket's only record, named `jo1-object`, whose
whole metadata is the `put` result, so the empty listing afterward has an
affirmative control. -/
private def observeListingBefore (client : ObjectClient) (stored : ObjectMeta) :
    IO Unit := do
  match ← Nats.JetStream.Object.Client.list client with
  | .error error => fail "list reads the bucket before deletion" (toString error)
  | .ok metas =>
    assertEq "the pre-delete listing returns exactly one record" 1 metas.size
    match metas.toList with
    | [listed] =>
      assertEq "the pre-delete listing names the submitted object"
        submittedName listed.name
      assertEq "the pre-delete listing returns the metadata put stored"
        stored listed
    | other =>
      fail "the pre-delete listing returns exactly one record"
        s!"{other.length} records"

/-- The post-delete listing: the bucket holds no record at all. -/
private def observeListingAfter (client : ObjectClient) : IO Unit := do
  match ← Nats.JetStream.Object.Client.list client with
  | .error error => fail "list reads the bucket after deletion" (toString error)
  | .ok metas =>
    assertEq "the post-delete listing is empty" 0 metas.size

/-- The stored metadata on the submitted object's subject, after deletion: a
tombstone with no bytes, chunks or digest. -/
private def observeTombstone (transport : Transport) : IO Unit := do
  let metaSubject := Nats.JetStream.Object.metaSubjectFor bucket submittedName
  match ← messageGet transport { last_by_subj := some metaSubject } with
  | .success message =>
    match String.fromUTF8? message.data with
    | none => fail "the stored tombstone is UTF-8 text" "the metadata message is not UTF-8"
    | some text =>
      match Nats.JetStream.Object.Meta.ofJsonString? text with
      | .error message => fail "the stored tombstone decodes as object metadata" message
      | .ok tombstone =>
        assertEq "the deleted object's metadata is a tombstone" true tombstone.deleted
        assertEq "the tombstone records no bytes" 0 tombstone.size
        assertEq "the tombstone records no chunks" 0 tombstone.chunks
        assertEq "the tombstone carries no digest" "" tombstone.digest
  | other =>
    fail "the metadata subject's last message is the tombstone"
      (describeGet other)

/-- The public `get` after deletion: the typed deleted-object outcome. -/
private def observeDeletedGet (client : ObjectClient) : IO Unit := do
  match ← Nats.JetStream.Object.Client.get client submittedName with
  | .error (.deletedObject name) =>
    assertEq "get reports the deleted object by the submitted name" submittedName name
  | .error error =>
    fail "get reports the deleted object as a typed deleted object" (toString error)
  | .ok _ =>
    fail "get reports the deleted object as a typed deleted object"
      "an object was returned"

/-- The post-delete absence detector: the same chunk-subject selector the
pre-delete control used, now reporting no message. -/
private def observeChunkAbsent (transport : Transport) (chunkSubject : String) :
    IO Unit := do
  match ← messageGet transport { next_by_subj := some chunkSubject } with
  | .noMessageFound apiError =>
    assertEq "the post-delete chunk selector reports JetStream 404"
      404 apiError.code
    assertEq "the post-delete chunk selector reports error code 10037"
      (some (10037 : UInt16)) apiError.err_code
  | other =>
    fail "the deleted object's chunk subject holds no stored message \
      (JetStream 404/10037)" (describeGet other)

/-- Run the lifecycle once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- 1. The broker's stream is the requested bucket configuration.
  let stream := Nats.JetStream.Object.Client.streamName bucket
  observeStream transport stream

  let pub ←
    match ← Nats.JetStream.Object.Client.put client submittedName submittedData with
    | .ok objectMeta => pure objectMeta
    | .error error => fail "put stores the submitted object" (toString error)

  -- 2. The returned metadata and the broker's persisted chunk layout bind to
  -- the submitted bytes.
  assertEq "put records the submitted byte count" submittedData.size pub.size
  assertEq "the submitted object spans three chunks" 3 pub.chunks
  assertEq "put records the chunk count of the submitted bytes"
    (Nats.JetStream.Object.chunkCount submittedData) pub.chunks
  assertEq "put records the digest of the submitted bytes"
    (Nats.JetStream.Object.digest submittedData) pub.digest
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor bucket pub.nuid
  observeChunkCount transport stream chunkSubject pub.chunks
  let chunks ← readChunksFrom transport chunkSubject pub.chunks none #[]
  assertEq "the broker read back every chunk the metadata records"
    pub.chunks chunks.size
  let observedSizes := chunks.map fun message => message.data.size
  assertEq "the broker-read chunks have the pinned sizes"
    pinnedChunkSizes observedSizes
  assertEq "the broker-read chunk sizes are the submitted bytes' chunking"
    ((Nats.JetStream.Object.chunkify submittedData).toArray.map fun chunk => chunk.size)
    observedSizes

  -- 3. The broker's own chunk payloads assemble to the submitted bytes whose
  -- digest the metadata records.
  let assembled :=
    Nats.JetStream.Object.assemble (chunks.toList.map fun message => message.data)
  assertBytes "the broker-read chunks assemble to the submitted bytes"
    submittedData assembled
  assertEq "the assembled bytes digest to the value put recorded"
    pub.digest (Nats.JetStream.Object.digest assembled)

  -- 4. Public get returns the same bytes and the fields put reported.
  match ← Nats.JetStream.Object.Client.get client submittedName with
  | .error error => fail "get reads the submitted object" (toString error)
  | .ok stored =>
    assertBytes "get returns the submitted bytes" submittedData stored.data
    assertEq "get returns the submitted object's name" pub.name stored.metadata.name
    assertEq "get returns the submitted object's bucket" pub.bucket stored.metadata.bucket
    assertEq "get returns the submitted object's chunk-group identifier"
      pub.nuid stored.metadata.nuid
    assertEq "get returns the submitted object's byte count"
      pub.size stored.metadata.size
    assertEq "get returns the submitted object's chunk count"
      pub.chunks stored.metadata.chunks
    assertEq "get returns the submitted object's digest"
      pub.digest stored.metadata.digest

  -- 5. Listing before deletion: the only record, carrying the put metadata.
  observeListingBefore client pub

  -- 6. Affirmative control for the absence detector: the chunk selector reads
  -- the first stored chunk before deletion.
  match ← messageGet transport { next_by_subj := some chunkSubject } with
  | .success first =>
    assertEq "the pre-delete chunk selector reads the object's chunk subject"
      chunkSubject first.subject
    assertEq "the pre-delete chunk selector reads the first chunk's size"
      firstChunkSize first.data.size
    assertBytes "the pre-delete chunk selector reads the submitted bytes' first chunk"
      (submittedData.extract 0 firstChunkSize) first.data
  | other =>
    fail "the pre-delete chunk selector finds the first chunk" (describeGet other)

  match ← Nats.JetStream.Object.Client.delete client submittedName with
  | .ok () => pure ()
  | .error error => fail "delete removes the submitted object" (toString error)

  -- 5. Listing after deletion: the bucket holds no record.
  observeListingAfter client

  -- 6. The tombstone, the typed public outcome, and the absence detector.
  observeTombstone transport
  observeDeletedGet client
  observeChunkAbsent transport chunkSubject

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

end JetStreamObjectContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectContract.run args)
