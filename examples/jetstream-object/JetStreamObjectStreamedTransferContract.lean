/-
  JO9: streamed put from a byte source and get to a byte sink.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `putFromSource`,
  `getToSink`) and the `JetStreamObjectTcp` LeanIn adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; caller-supplied `Source` and `Sink`
  callbacks receive the client's chunk-sized reads and writes, and raw
  `STREAM.INFO` and `STREAM.MSG.GET` requests travel the same transport for the
  independent broker observations.  No external network is reached.
  Given: an empty temporary store, bucket `jo9`, and the submitted object
  `jo9-object` whose deterministic 300 KiB payload has byte
  `(37 * i + 11) % 256` at index `i` and pinned chunk sizes 131072, 131072 and
  45056.  The source yields the payload in non-aligned 4093-byte pieces ending
  in a 225-byte piece, records the largest size it was asked for, and the sink
  compares each supplied block against the next expected slice and records the
  largest block it received.
  When: the caller runs `putFromSource` once and then `getToSink` once.
  Then: the returned metadata carries the submitted size, chunk count 3 and
  whole digest; the source was never asked for more than 131072 bytes; raw
  filtered `STREAM.INFO` and raw `STREAM.MSG.GET` show exactly three stored
  chunks on `$O.jo9.C.<nuid>` with sequence-increasing sizes 131072, 131072 and
  45056 whose assembled bytes equal the submitted payload and digest to the
  returned digest; `getToSink` returns the same metadata fields, the sink
  received in-order blocks each at most 131072 bytes matching the submitted
  payload's chunks, and its incremental digest and byte count equal the
  submitted payload; the sink's own slice and size controls reject a wrong
  slice and an oversized block.

  Every relation is a structured value assertion over returned values, decoded
  broker replies and recorded callback blocks.  No assertion reads printed
  output; the `PASS`/`FAIL` line reports the result and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectStreamedTransferContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev ObjectMeta := Nats.JetStream.Object.Meta
private abbrev GetSelector := Nats.JetStream.Get.GetSelector
private abbrev GetResponse := Nats.JetStream.Get.GetResponse
private abbrev StoredMessage := Nats.JetStream.Get.StoredMessage
private abbrev InfoOptions := Nats.JetStream.Api.Stream.StreamInfoRequest
private abbrev StreamInfo := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a streamed put from a byte source and get to a byte sink transfer a multi-chunk object chunk at a time with the submitted bytes and digest"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo9"

/-- The submitted object's caller-supplied name. -/
private def submittedName : String := "jo9-object"

/-- The submitted payload's byte count: 300 KiB, three chunks. -/
private def submittedSize : Nat := 300 * 1024

/-- The pinned chunk sizes of the submitted payload, in stream-sequence order. -/
private def pinnedChunkSizes : Array Nat := #[131072, 131072, 45056]

/-- The submitted payload: the byte at index `i` is `(37 * i + 11) % 256`. -/
private def submittedData : ByteArray :=
  ByteArray.mk <| ((List.range submittedSize).toArray.map fun index =>
    UInt8.ofNat ((37 * index + 11) % 256))

/-- The source's piece size: 4093 bytes does not align with the 128 KiB chunk
boundary, and the 300 KiB payload ends in a 225-byte piece. -/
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

/-! ## Caller-supplied source and sink -/

/-- The source state: how far it has delivered and the largest request it saw. -/
private structure SourceState where
  offset : IO.Ref Nat
  maxRequested : IO.Ref Nat

/-- A fresh source state at the start of the payload, with no request seen. -/
private def freshSourceState : IO SourceState := do
  let offset ← IO.mkRef (0 : Nat)
  let maxRequested ← IO.mkRef (0 : Nat)
  pure { offset, maxRequested }

/-- The deterministic source: it records every requested size and yields at
most `sourcePieceSize` bytes per call, capped by the request, and an empty
array at end of input. -/
private def makeSource (state : SourceState) : Nats.JetStream.Object.Source :=
  { read := fun requested => do
      state.maxRequested.modify fun current => max current requested
      let start ← state.offset.get
      let remaining := submittedSize - start
      if remaining == 0 then
        pure (.ok ByteArray.empty)
      else
        let available := min sourcePieceSize remaining
        let size := min available requested
        if size == 0 then
          pure (.error s!"the source was asked for {requested} bytes")
        else
          let piece := submittedData.extract start (start + size)
          state.offset.set (start + size)
          pure (.ok piece) }

/-- Whether `block` is a legal chunk-sized slice of the submitted payload at
`offset`: at most one chunk, inside the submitted bytes, and equal byte for
byte to the submitted slice. -/
private def sliceMatches (offset : Nat) (block : ByteArray) : Bool :=
  block.size ≤ Nats.JetStream.Object.chunkSize &&
    offset + block.size ≤ submittedSize &&
    block == submittedData.extract offset (offset + block.size)

/-- The sink state: the blocks it accepted, the largest block, the running
hash, the accepted byte count and any comparison failure. -/
private structure SinkState where
  offset : IO.Ref Nat
  blocks : IO.Ref (Array ByteArray)
  maxBlockSize : IO.Ref Nat
  total : IO.Ref Nat
  hash : IO.Ref Nats.JetStream.Object.Sha256.State
  mismatch : IO.Ref (Option String)

/-- A fresh sink state at the start of the submitted payload. -/
private def freshSinkState : IO SinkState := do
  let offset ← IO.mkRef (0 : Nat)
  let blocks ← IO.mkRef (#[] : Array ByteArray)
  let maxBlockSize ← IO.mkRef (0 : Nat)
  let total ← IO.mkRef (0 : Nat)
  let hash ← IO.mkRef Nats.JetStream.Object.Sha256.init
  let mismatch ← IO.mkRef (none : Option String)
  pure { offset, blocks, maxBlockSize, total, hash, mismatch }

/-- The sink: it records every supplied block and its size, checks the block
against the next expected slice and its size bound, and only then hashes and
counts it.  A block over the chunk size or unequal to the expected slice is
refused and recorded. -/
private def makeSink (state : SinkState) : Nats.JetStream.Object.Sink :=
  { write := fun block => do
      state.blocks.modify fun blocks => blocks.push block
      state.maxBlockSize.modify fun current => max current block.size
      let start ← state.offset.get
      if block.size > Nats.JetStream.Object.chunkSize then
        let reason :=
          s!"the sink received a {block.size}-byte block, over the chunk size \
            {Nats.JetStream.Object.chunkSize}"
        state.mismatch.set (some reason)
        pure (.error reason)
      else if !(sliceMatches start block) then
        let reason :=
          s!"the sink received a block at offset {start} that does not match \
            the submitted payload's slice of {block.size} bytes"
        state.mismatch.set (some reason)
        pure (.error reason)
      else
        state.hash.modify fun hash => Nats.JetStream.Object.Sha256.update hash block
        state.total.modify fun total => total + block.size
        state.offset.set (start + block.size)
        pure (.ok ()) }

/-- Flip one byte of `data` at `index`. -/
private def flipByteAt (data : ByteArray) (index : Nat) : ByteArray :=
  let changed := ByteArray.mk #[UInt8.ofNat ((data.get! index).toNat ^^^ 1)]
  data.extract 0 index ++ changed ++ data.extract (index + 1) data.size

/-- Require a sink to refuse `block` as its only supplied block. -/
private def assertSinkRejects (assertion : String) (block : ByteArray) :
    IO Unit := do
  let state ← freshSinkState
  match ← (makeSink state).write block with
  | .error _ => pure ()
  | .ok () => fail assertion "the sink accepted the block"

/-! ## The scenario -/

/-- Run the streamed transfer once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- The source yields non-aligned pieces; putFromSource frames them into the
  -- fixed chunks and publishes them with the metadata last.
  let sourceState ← freshSourceState
  let published ←
    match ← Nats.JetStream.Object.Client.putFromSource client submittedName
        (makeSource sourceState) with
    | .error error =>
      fail "putFromSource stores the submitted object"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok (.complete objectMeta) => pure objectMeta
    | .ok (.incomplete upload error) =>
      fail "putFromSource completes the upload"
        s!"incomplete after {upload.chunks.size} acknowledged chunks: \
          {Nats.JetStream.Object.Client.Error.message error}"

  assertEq "putFromSource records the submitted byte count"
    submittedData.size published.size
  assertEq "putFromSource records the submitted chunk count" 3 published.chunks
  assertEq "putFromSource records the chunk count of the submitted bytes"
    (Nats.JetStream.Object.chunkCount submittedData) published.chunks
  assertEq "putFromSource records the digest of the submitted bytes"
    (Nats.JetStream.Object.digest submittedData) published.digest

  let maxRequested ← sourceState.maxRequested.get
  assertTrue "the source was never asked for more than the chunk size"
    s!"the source was asked for {maxRequested} bytes, over the chunk size \
      {Nats.JetStream.Object.chunkSize}"
    (maxRequested ≤ Nats.JetStream.Object.chunkSize)

  -- Independent broker observation: the stored chunk layout, its count and the
  -- digest of the bytes assembled from the broker's own chunk messages.
  let stream := Nats.JetStream.Object.Client.streamName bucket
  let chunkSubject := Nats.JetStream.Object.chunkSubjectFor bucket published.nuid
  observeChunkCount transport stream chunkSubject published.chunks
  let stored ← readChunksFrom transport chunkSubject published.chunks none #[]
  assertEq "the broker read back every chunk the metadata records"
    published.chunks stored.size
  let storedSizes := stored.map fun message => message.data.size
  assertEq "the broker-read chunks have the pinned sizes"
    pinnedChunkSizes storedSizes
  assertEq "the broker-read chunk sizes are the submitted bytes' chunking"
    ((Nats.JetStream.Object.chunkify submittedData).toArray.map fun chunk => chunk.size)
    storedSizes
  let storedBytes :=
    Nats.JetStream.Object.assemble (stored.toList.map fun message => message.data)
  assertBytes "the broker-read chunks assemble to the submitted bytes"
    submittedData storedBytes
  assertEq "the assembled broker chunks digest to the returned digest"
    published.digest (Nats.JetStream.Object.digest storedBytes)

  -- Streamed download to the caller's sink.
  let sinkState ← freshSinkState
  let delivered ←
    match ← Nats.JetStream.Object.Client.getToSink client submittedName
        (makeSink sinkState) with
    | .error error =>
      fail "getToSink reads the submitted object"
        (Nats.JetStream.Object.Client.Error.message error)
    | .ok objectMeta => pure objectMeta

  assertEq "getToSink returns the submitted object's name"
    published.name delivered.name
  assertEq "getToSink returns the submitted object's bucket"
    published.bucket delivered.bucket
  assertEq "getToSink returns the submitted object's chunk-group identifier"
    published.nuid delivered.nuid
  assertEq "getToSink returns the submitted object's byte count"
    published.size delivered.size
  assertEq "getToSink returns the submitted object's chunk count"
    published.chunks delivered.chunks
  assertEq "getToSink returns the submitted object's digest"
    published.digest delivered.digest

  let mismatch ← sinkState.mismatch.get
  assertEq "the sink accepted every delivered block" (none : Option String) mismatch
  let blocks ← sinkState.blocks.get
  let blockSizes := blocks.map fun block => block.size
  assertEq "the sink received the submitted object's chunk sizes"
    pinnedChunkSizes blockSizes
  assertTrue "every sink block is at most the chunk size"
    s!"observed block sizes {repr blockSizes}"
    (blocks.all fun block => block.size ≤ Nats.JetStream.Object.chunkSize)
  let maxBlockSize ← sinkState.maxBlockSize.get
  assertTrue "the sink's largest block is at most the chunk size"
    s!"the largest supplied block was {maxBlockSize} bytes"
    (maxBlockSize ≤ Nats.JetStream.Object.chunkSize)
  let sinkBytes := Nats.JetStream.Object.assemble blocks.toList
  assertBytes "the sink received the submitted bytes in order"
    submittedData sinkBytes
  let sinkTotal ← sinkState.total.get
  assertEq "the sink received the submitted byte count"
    submittedData.size sinkTotal
  let hashState ← sinkState.hash.get
  let sinkDigest :=
    "SHA-256=" ++
      Nats.JetStream.Object.base64UrlEncode
        (Nats.JetStream.Object.Sha256.finalize hashState)
  assertEq "the sink's incremental digest equals the submitted payload's digest"
    (Nats.JetStream.Object.digest submittedData) sinkDigest

  -- The sink's own controls: the same sink accepts the correct first chunk and
  -- refuses a wrong slice and an oversized block.
  let firstChunk := submittedData.extract 0 131072
  let controlState ← freshSinkState
  match ← (makeSink controlState).write firstChunk with
  | .ok () => pure ()
  | .error message =>
    fail "the sink control accepts the correct first chunk" message
  assertSinkRejects "the sink control rejects a wrong slice"
    (flipByteAt (submittedData.extract 0 4096) 0)
  assertSinkRejects "the sink control rejects an oversized block"
    (submittedData.extract 0 131073)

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

end JetStreamObjectStreamedTransferContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectStreamedTransferContract.run args)
