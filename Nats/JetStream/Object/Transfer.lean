/-
  The values and pure rules of a streamed or resumable object transfer.

  A [`Source`] yields an object's bytes in pieces and a [`Sink`] consumes a
  downloaded object in pieces, so a transfer can buffer one chunk at a time
  instead of holding the whole object.  The seam is pure apart from the caller's
  callbacks: no transport, message type or broker lives here.

  An interrupted upload is recorded as an [`Upload`]: the object's identity and
  the acknowledged chunks, each with its index, size and per-chunk
  `SHA-256=` digest.  [`recordChunk`] appends an acknowledged chunk only in
  contiguous order and within the fixed 128 KiB chunk bound, and [`deriveMeta`]
  rolls the recorded chunks and the final whole-object digest into a
  [`Meta`] record once every chunk is stored.

  [`planResume`] verifies a stored chunk prefix against those records by size
  and per-chunk digest and returns the continuation index: a [`ResumePoint`]
  either names the count of stored chunks directly (`.index n`: chunks `[0, n)`
  are stored, continue at `n`) or names the digest of the last stored chunk
  (`.digest d`: locate that recorded chunk, verify through it, continue after
  it).  An unknown or ambiguous digest, a point beyond the records, or stored
  chunks that do not match the recorded prefix is refused.

  [`ObjectInfo`] pairs a metadata document with the ordered [`ChunkInfo`]
  entries read from the object's chunk subject.  [`validateChunkInfo`] checks
  that listing against the document's chunk count, subject, strictly increasing
  stream sequences and exact chunk-size layout.
-/
import Nats.JetStream.Object
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk

namespace Nats
namespace JetStream
namespace Object

/-- A caller-supplied byte source for a streamed upload.

`read n` returns at most `n` bytes, and an empty array means end of input.
The caller decides what backs the source; the core only bounds each request. -/
structure Source where
  /-- Read at most `n` bytes; an empty result signals end of input. -/
  read : Nat → IO (Except String ByteArray)

/-- A caller-supplied byte sink for a streamed download.

`write chunk` consumes one delivered block and reports either acceptance or
the caller's failure message. -/
structure Sink where
  /-- Consume one delivered block. -/
  write : ByteArray → IO (Except String Unit)

/-- One acknowledged chunk of an upload: its position in the chunk sequence,
its byte size and its per-chunk `SHA-256=` digest. -/
structure UploadedChunk where
  /-- The chunk's zero-based position in the object's chunk sequence. -/
  index : Nat
  /-- The chunk's byte count. -/
  size : Nat
  /-- The chunk's `SHA-256=` digest. -/
  digest : String
  deriving Repr, BEq, DecidableEq, Inhabited

/-- A partial object upload: the object's identity, the description, the
acknowledged bytes' total size and the acknowledged chunk records in order. -/
structure Upload where
  /-- The bucket the object is stored in. -/
  bucket : String
  /-- The object's name as the caller gave it. -/
  name : String
  /-- The identifier whose chunk subject carries the object's chunks. -/
  nuid : String
  /-- The object's description. -/
  description : String := ""
  /-- The total byte count of the recorded chunks. -/
  size : Nat := 0
  /-- The acknowledged chunk records in index order. -/
  chunks : Array UploadedChunk := #[]
  deriving Repr, BEq, DecidableEq

/-- The chunk subject of an upload: `$O.<bucket>.C.<nuid>`. -/
def Upload.chunkSubject (upload : Upload) : String :=
  chunkSubjectFor upload.bucket upload.nuid

/-- Where a resumable upload continues.

`.index n` means chunks `[0, n)` are stored and the continuation is chunk `n`;
`.digest d` means the stored chunk whose per-chunk digest is `d` is the last
stored chunk, so the continuation is the chunk after it. -/
inductive ResumePoint where
  /-- Chunks `[0, n)` are stored; continue at chunk `n`. -/
  | index (n : Nat)
  /-- The recorded chunk with digest `d` is the last stored chunk; continue
  after it. -/
  | digest (d : String)
  deriving Repr, BEq, DecidableEq

/-- One stored chunk as an object info listing reports it: its index, stream
sequence, chunk subject, byte size and per-chunk `SHA-256=` digest. -/
structure ChunkInfo where
  /-- The chunk's zero-based position in the object's chunk sequence. -/
  index : Nat
  /-- The chunk message's stream sequence. -/
  seq : Nat
  /-- The chunk subject `$O.<bucket>.C.<nuid>`. -/
  subject : String
  /-- The chunk's byte count. -/
  size : Nat
  /-- The chunk's `SHA-256=` digest. -/
  digest : String
  deriving Repr, BEq, DecidableEq, Inhabited

/-- An object's metadata document together with its ordered stored chunks. -/
structure ObjectInfo where
  /-- The object's metadata document; its `objectMeta.digest` is the
  whole-object digest. -/
  document : Meta.Document
  /-- The stored chunks in stream sequence order. -/
  chunks : Array ChunkInfo
  deriving Repr, BEq, DecidableEq

/-- Check that an upload's chunk records are contiguous, bounded and sum to
its recorded size.

Every record's index must equal its position, every chunk must be nonempty and
at most `chunkSize`, every chunk before the last must be exactly `chunkSize`,
and the recorded sizes must sum to `upload.size`. -/
def validateUploadRecords (upload : Upload) : Except String Unit :=
  let indexed := (List.range upload.chunks.size).map fun index =>
    (index, upload.chunks[index]!)
  match indexed.findSome? fun (index, chunk) =>
      if chunk.index != index then
        some s!"chunk record {index} carries index {chunk.index}"
      else if chunk.size == 0 then
        some s!"chunk record {index} is empty"
      else if chunk.size > chunkSize then
        some s!"chunk record {index} is {chunk.size} bytes, over {chunkSize}"
      else if index + 1 < upload.chunks.size && chunk.size != chunkSize then
        some s!"chunk record {index} is {chunk.size} bytes, not a full chunk \
          before the last"
      else
        none with
  | some message => .error message
  | none =>
    let total := upload.chunks.foldl (fun sum chunk => sum + chunk.size) 0
    if total != upload.size then
      .error s!"upload size {upload.size} does not equal its recorded chunks' \
        total {total}"
    else
      .ok ()

/-- Record one acknowledged chunk into an upload.

The chunk's index must be the next contiguous index (`upload.chunks.size`), its
size must be in `1..chunkSize`, and no chunk may follow a short chunk (a short
chunk is the final remainder).  The recorded chunk carries the chunk's byte
size and its per-chunk `SHA-256=` digest, and the upload's size grows by the
chunk's size.  Out-of-order, empty or oversized chunks are refused. -/
def recordChunk (upload : Upload) (index : Nat) (chunk : ByteArray) :
    Except String Upload :=
  if index != upload.chunks.size then
    .error s!"chunk index {index} is out of order; the next index is \
      {upload.chunks.size}"
  else if chunk.size > chunkSize then
    .error s!"chunk {index} is {chunk.size} bytes, over the chunk size \
      {chunkSize}"
  else if chunk.size == 0 then
    .error s!"chunk {index} is empty; an object has no empty chunks"
  else if upload.chunks.size > 0 &&
      (upload.chunks[upload.chunks.size - 1]!).size < chunkSize then
    .error s!"cannot record chunk {index} after a short chunk; the previous \
      chunk ended the content"
  else
    let recorded : UploadedChunk :=
      { index, size := chunk.size, digest := chunkDigest chunk }
    .ok { upload with
      chunks := upload.chunks.push recorded
      size := upload.size + chunk.size }

/-- Derive the metadata record a completed upload publishes from its recorded
chunks and the whole-object digest.

The metadata carries the upload's identity and description, the recorded byte
size and chunk count, and the supplied whole-object `SHA-256=` digest. -/
def deriveMeta (upload : Upload) (wholeDigest : String) : Meta :=
  { name := upload.name
    bucket := upload.bucket
    nuid := upload.nuid
    size := upload.size
    chunks := upload.chunks.size
    digest := wholeDigest
    description := upload.description }

/-- Select and verify the continuation of a resumable upload.

`upload` must have contiguous, bounded chunk records.  The point selects the
prefix to verify: `.index n` selects chunks `[0, n)` and continues at `n`;
`.digest d` selects the recorded chunk with digest `d` and continues after it.
The stored chunks must be exactly that prefix and must agree with the recorded
chunks at every position by index, size and per-chunk digest.  On success the
result is the continuation index, the first chunk to publish.  An unknown or
ambiguous digest, a point beyond the records, a stored prefix of the wrong
length, or any stored index/size/digest mismatch is refused with the reason. -/
def planResume (upload : Upload) (point : ResumePoint)
    (storedChunks : Array UploadedChunk) : Except String Nat := do
  match validateUploadRecords upload with
  | .error message => throw message
  | .ok () => pure ()
  let continuation ←
    match point with
    | .index n =>
      if n > upload.chunks.size then
        throw s!"resume index {n} is beyond the {upload.chunks.size} recorded \
          chunks"
      else
        pure n
    | .digest expectedDigest =>
      let matchingIndices := (List.range upload.chunks.size).filter fun index =>
        upload.chunks[index]!.digest == expectedDigest
      match matchingIndices with
      | [] => throw s!"no recorded chunk has digest {expectedDigest}"
      | [index] => pure (index + 1)
      | _ => throw s!"digest {expectedDigest} matches more than one recorded \
        chunk"
  if storedChunks.size != continuation then
    throw s!"the stored chunk count {storedChunks.size} does not match the \
      {continuation} chunks selected by the resume point"
  let check := (List.range continuation).findSome? fun index =>
    let expected := upload.chunks[index]!
    let stored := storedChunks[index]!
    if stored.index != index then
      some s!"stored chunk {index} reports index {stored.index}"
    else if stored.size != expected.size then
      some s!"stored chunk {index} is {stored.size} bytes, recorded as \
        {expected.size}"
    else if stored.digest != expected.digest then
      some s!"stored chunk {index} has digest {stored.digest}, recorded as \
        {expected.digest}"
    else
      none
  match check with
  | some message => throw message
  | none => return continuation

/-- Validate an object info listing against its metadata document.

The document's chunk count must match its byte size at the fixed chunk size,
the listing must contain that many entries, and each entry must carry
contiguous indices, the metadata's chunk subject, a strictly increasing stream
sequence, and the exact chunk layout: every non-final chunk is `chunkSize`
bytes and the final chunk is the remaining bytes (no entries for an empty
object).  The listing and document are checked without contacting a broker. -/
def validateChunkInfo (document : Meta.Document)
    (chunks : Array ChunkInfo) : Except String Unit :=
  let objectMeta := document.objectMeta
  let expectedSubject := chunkSubjectFor objectMeta.bucket objectMeta.nuid
  let expectedCount := (objectMeta.size + chunkSize - 1) / chunkSize
  if objectMeta.chunks != expectedCount then
    .error s!"metadata records {objectMeta.chunks} chunks for \
      {objectMeta.size} bytes, expected {expectedCount}"
  else if chunks.size != objectMeta.chunks then
    .error s!"chunk list has {chunks.size} entries, metadata records \
      {objectMeta.chunks}"
  else
    let check := (List.range chunks.size).findSome? fun position =>
      let chunk := chunks[position]!
      let isLast := position + 1 == chunks.size
      let expectedSize :=
        if isLast then objectMeta.size - position * chunkSize else chunkSize
      if chunk.index != position then
        some s!"chunk entry {position} has index {chunk.index}"
      else if chunk.subject != expectedSubject then
        some s!"chunk entry {position} has subject {chunk.subject}, expected \
          {expectedSubject}"
      else if position > 0 && chunk.seq <= chunks[position - 1]!.seq then
        some s!"chunk entry {position} has sequence {chunk.seq}, not after \
          {chunks[position - 1]!.seq}"
      else if chunk.size != expectedSize then
        some s!"chunk entry {position} is {chunk.size} bytes, expected \
          {expectedSize}"
      else
        none
    match check with
    | some message => .error message
    | none => .ok ()

end Object
end JetStream
end Nats
