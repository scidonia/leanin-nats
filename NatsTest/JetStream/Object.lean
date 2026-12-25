/-
  Checks for `Nats.JetStream.Object`: metadata JSON, the metadata and chunk
  subjects, the fixed chunk boundary, and the content digest.

  The metadata checks decode a literal document in the protocol's member
  spellings and compare each field with its intended value, then re-encode the
  record and compare the encoded members with the parsed document's members,
  so a field written under another member's name could not pass.  The
  modification-time check keeps a nonzero in-memory value beside the encoded
  placeholder: the wire must carry the zero time, and the document's own
  `mtime` must not become the record's read time.  Every refusal is paired with
  the minimal document accepted by the same decoder in the same run.

  The subject checks compare exact literal subjects for names whose encoded
  length exercises zero, one and two padding characters, including a non-ASCII
  name so the encoding is over the name's UTF-8 bytes rather than its
  characters.  The chunk checks cover the boundary from both sides and assert
  both the chunk sizes and that concatenation restores the bytes; their content
  follows the nonuniform `i % 251` pattern, so a reordered chunk or a
  substituted byte changes the assembled bytes.  The digest checks use NIST's
  vectors as independent literal expected values, and the assembled-content
  check hashes the concatenation of a two-chunk object over the same pattern,
  whose digest was established outside this implementation.

  The incremental-digest check feeds the same content through `Sha256.State`
  in several split shapes and compares with the one-shot digest, with literal
  vectors and negative controls for reordered bytes and a dropped byte.  The
  streaming-framing check compares the framer's chunk sizes and reconstructed
  bytes with pinned sizes for several input shapes, asserts the buffer bound,
  and includes a wrong-size expectation and a missing-`finish` control.  The
  upload-record check records acknowledged chunks, derives metadata and
  refuses out-of-order, oversized and empty chunks; the resume check selects
  continuations by index and by per-chunk digest and refuses unknown,
  mispositioned and mismatched prefixes; and the chunk-info check accepts a
  valid listing and an empty object while refusing wrong count, subject,
  non-increasing sequences, indices and sizes.
-/
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Object.Transfer
import NatsTest.Harness

namespace NatsTest.JetStream.Object

open NatsTest
open Lean
open Nats
open Nats.JetStream
open Nats.JetStream.Object

/-- A JSON object's member names, when `json` is an object.  The underlying
object is a sorted map, so the names come out in the map's order. -/
private def memberKeys (json : Json) : Option (List String) :=
  (json.getObj?).toOption.map fun members => members.keys

/-- A JSON object's member, when it is present. -/
private def member? (json : Json) (key : String) : Option Json :=
  (json.getObjVal? key).toOption

/-- A JSON value for a failure message; `Json` has no `Repr` this suite can
print, so it prints its compressed text. -/
private def renderJson : Option Json → String
  | none => "none"
  | some json => json.compress

/-- `n` bytes of the repeating pattern `i % 251`, one value per position.

A run of equal bytes cannot show that chunks were reassembled in order: any
permutation of equal chunks concatenates to the same content.  This pattern
changes across the 131072-byte boundary and is not periodic at the chunk size,
so a reordered chunk or a substituted byte changes both the assembled bytes and
the digest. -/
private def patterned (n : Nat) : ByteArray :=
  ByteArray.mk
    (((List.range n).map fun index => UInt8.ofNat (index % 251)).toArray)

/-- The metadata document used by the round-trip checks, with every member set
to a distinct value. -/
private def literalMeta : Meta :=
  { name := "café.txt"
    bucket := "objects"
    nuid := "2fZ9Qx7Kp3Lm8Nv1Rt5Wb6"
    size := 131073
    chunks := 2
    digest := "SHA-256=0oEgnMctR7CQF1siYhhA2euCZ9CcwF3BIr-qdZqCgw8="
    description := "daily report"
    deleted := false }

/-- The document `literalMeta` comes from: the protocol's member spellings,
with the zero-time placeholder for `mtime`. -/
private def literalJson : String :=
  "{\"name\":\"café.txt\",\"description\":\"daily report\"," ++
  "\"bucket\":\"objects\",\"nuid\":\"2fZ9Qx7Kp3Lm8Nv1Rt5Wb6\"," ++
  "\"size\":131073,\"mtime\":\"0001-01-01T00:00:00Z\",\"chunks\":2," ++
  "\"digest\":\"SHA-256=0oEgnMctR7CQF1siYhhA2euCZ9CcwF3BIr-qdZqCgw8=\"," ++
  "\"deleted\":false}"

/-- The smallest document the decoder accepts: only the required members. -/
private def minimalJson : String :=
  "{\"name\":\"a.txt\",\"bucket\":\"b\",\"nuid\":\"n1\",\"size\":1," ++
  "\"mtime\":\"0001-01-01T00:00:00Z\",\"chunks\":1,\"digest\":\"SHA-256=x\"}"

/-- A literal document decodes to every field and re-encodes the same members. -/
def metaRoundTrip : IO Result :=
  let name :=
    "a literal metadata document decodes to every field and re-encodes the same members"
  match Meta.ofJsonString? literalJson, (Json.parse literalJson).toOption with
  | .ok objectMeta, some parsed =>
    let encoded := objectMeta.toJson
    let keys := memberKeys encoded
    let expectedKeys :=
      ["bucket", "chunks", "deleted", "description", "digest", "mtime", "name",
        "nuid", "size"]
    let sameMembers := expectedKeys.all fun key =>
      member? encoded key == member? parsed key
    let decodesAgain := (Meta.ofJson? encoded).toOption == some literalMeta
    check name
      (objectMeta == literalMeta && keys == some expectedKeys && sameMembers &&
        decodesAgain)
      (s!"record {repr objectMeta}, keys {repr keys}, same members {sameMembers}, \
          decodes again {decodesAgain}; encoded " ++
        s!"{repr (expectedKeys.map fun key =>
          s!"{key}={renderJson (member? encoded key)}")}")
  | .error message, _ => check name false s!"decode failed: {message}"
  | _, none => check name false s!"the literal document does not parse: {literalJson}"

/-- The wire always carries the zero-time placeholder, while the document's own
`mtime` is not the record's read time. -/
def modifiedWire : IO Result :=
  let name :=
    "the encoded mtime is the zero-time placeholder and a document's mtime is not the read time"
  let inMemory := { literalMeta with modified := some 1700000000000000000 }
  let encodedMtime := member? inMemory.toJson "mtime"
  let decodedModified :=
    (Meta.ofJsonString? literalJson).toOption.map fun objectMeta => objectMeta.modified
  let readText := literalJson.replace "0001-01-01T00:00:00Z" "2024-05-01T12:00:00Z"
  let rereadMtime :=
    match Meta.ofJsonString? readText with
    | .ok objectMeta => some (member? objectMeta.toJson "mtime")
    | .error _ => none
  let rereadMtimeText := rereadMtime.map renderJson
  let rereadModified :=
    match Meta.ofJsonString? readText with
    | .ok objectMeta => some objectMeta.modified
    | .error _ => none
  check name
    (encodedMtime == some (Json.str zeroTime) && decodedModified == some none &&
      rereadMtime == some (some (Json.str zeroTime)) &&
      rereadModified == some none)
    s!"encoded mtime {renderJson encodedMtime}, \
      decoded modified {repr decodedModified}, \
      reread mtime {repr rereadMtimeText}, reread modified {repr rereadModified}"

/-- An absent `description` and `deleted` take their zero values, and the
encoder writes both. -/
def omittedOptionals : IO Result :=
  let name :=
    "absent description and deleted decode to their zero values and are written"
  match Meta.ofJsonString? minimalJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok objectMeta =>
    let encoded := objectMeta.toJson
    check name
      (objectMeta.description == "" && objectMeta.deleted == false &&
        objectMeta.modified == none &&
        member? encoded "description" == some (Json.str "") &&
        member? encoded "deleted" == some (Lean.toJson false))
      s!"description {repr objectMeta.description}, deleted {repr objectMeta.deleted}, \
        encoded description {renderJson (member? encoded "description")}, \
        encoded deleted {renderJson (member? encoded "deleted")}"

/-- Malformed documents are refused, each naming the member at fault, while
the minimal document is accepted by the same decoder in the same run. -/
def refusals : IO Result :=
  let name :=
    "malformed metadata is refused naming its member while the minimal document decodes"
  let cases : List (String × String) :=
    [ ("[]", "JSON object")
    , (minimalJson.replace "\"name\":\"a.txt\"," "", "name")
    , (minimalJson.replace "\"nuid\":\"n1\"," "", "nuid")
    , (minimalJson.replace "\"size\":1" "\"size\":\"1\"", "size")
    , (minimalJson.replace "\"size\":1" "\"size\":-1", "size")
    , (minimalJson.replace "\"mtime\":\"0001-01-01T00:00:00Z\"" "\"mtime\":0",
        "mtime")
    , (minimalJson.replace "\"chunks\":1" "\"chunks\":1,\"deleted\":\"no\"",
        "deleted")
    ]
  let refused := cases.all fun (text, fragment) =>
    match Meta.ofJsonString? text with
    | .error message => message.contains fragment
    | .ok _ => false
  let control := (Meta.ofJsonString? minimalJson).toOption.isSome
  let messages := cases.filterMap fun (text, _) =>
    match Meta.ofJsonString? text with
    | .error message => some s!"{text}: {message}"
    | .ok _ => none
  check name (refused && control)
    s!"refused {refused}, control {control}; {repr messages}"

/-- Metadata subjects are `$O.<bucket>.M.<padded base64url of the raw name>`. -/
def metaSubjects : IO Result :=
  let name :=
    "metadata subjects use the padded base64url of the raw name's bytes"
  let cases : List (String × String) :=
    [ ("café.txt", "Y2Fmw6kudHh0")
    , ("ab", "YWI=")
    , ("a", "YQ==")
    , ("abc", "YWJj")
    , ("orders/2024-01-01.json", "b3JkZXJzLzIwMjQtMDEtMDEuanNvbg==")
    ]
  let encoded := cases.all fun (raw, expected) => encodedName raw == expected
  let subjects := cases.all fun (raw, expected) =>
    metaSubjectFor "objects" raw == s!"$O.objects.M.{expected}"
  let fromRecord := literalMeta.metaSubject == "$O.objects.M.Y2Fmw6kudHh0"
  let mismatches := cases.filterMap fun (raw, expected) =>
    let actual := encodedName raw
    if actual == expected then none
    else some s!"{raw}: expected {expected}, got {actual}"
  check name (encoded && subjects && fromRecord)
    s!"encoded {encoded}, subjects {subjects}, record {fromRecord}; \
      {repr mismatches}"

/-- Chunk subjects are `$O.<bucket>.C.<nuid>`, taking the bucket and nuid from
the metadata record. -/
def chunkSubjects : IO Result :=
  let name :=
    "chunk subjects are $O.<bucket>.C.<nuid> from the metadata's bucket and nuid"
  let fromRecord := literalMeta.chunkSubject
  let direct := chunkSubjectFor "reports" "n2"
  check name
    (fromRecord == "$O.objects.C.2fZ9Qx7Kp3Lm8Nv1Rt5Wb6" &&
      direct == "$O.reports.C.n2" && fromRecord != direct)
    s!"record {fromRecord}, direct {direct}"

/-- Content splits at 131072 bytes, the count agrees, and concatenation
restores the content for the empty object, both sides of the boundary, an exact
multiple, and several chunks.

The content is the nonuniform `i % 251` pattern, so the multi-chunk case's
chunks differ from one another and concatenation does not restore the content
if the chunks come back in another order or a byte is substituted. -/
def chunkBoundaries : IO Result :=
  let name :=
    "chunks split at 131072 bytes and concatenation restores the content"
  let cases : List (Nat × List Nat) :=
    [ (0, [])
    , (chunkSize - 1, [chunkSize - 1])
    , (chunkSize, [chunkSize])
    , (chunkSize + 1, [chunkSize, 1])
    , (3 * chunkSize + 5, [chunkSize, chunkSize, chunkSize, 5])
    ]
  let failures := cases.filterMap fun (size, expected) =>
    let data := patterned size
    let chunks := chunkify data
    let sizes := chunks.map fun chunk => chunk.size
    let assembled := assemble chunks == data
    if sizes == expected && chunkCount data == expected.length && assembled then
      none
    else
      some s!"{size} bytes: sizes {repr sizes}, count {chunkCount data}, \
        assembled {assembled}, expected {repr expected}"
  check name failures.isEmpty s!"{repr failures}"

/-- The digest of a two-chunk object covers the concatenated content: 131073
bytes of the `i % 251` pattern split into 131072 and 1 byte.

The bytes are not uniform, so a digest of the first chunk, of a reordered
concatenation, or of a payload with one byte substituted differs from the
expected digest.  The expected value was established outside this
implementation: SHA-256 over those exact bytes, in the wire form. -/
def assembledDigest : IO Result :=
  let name :=
    "the digest covers the assembled content across the chunk boundary"
  let data := patterned (chunkSize + 1)
  let chunks := chunkify data
  let assembled := assemble chunks
  let expected :=
    "SHA-256=3YTblp9P8qu3nIwvvAbo2OAsRtZIHJWOBX9616JMWKc="
  let sizes := chunks.map fun chunk => chunk.size
  check name
    (sizes == [chunkSize, 1] && assembled == data &&
      digest assembled == expected && digest data == expected)
    s!"sizes {repr sizes}, assembled {assembled == data}, \
      assembled digest {digest assembled}, data digest {digest data}"

/-- NIST's SHA-256 vectors, and a longer multi-block vector, in the exact
`SHA-256=` padded base64url wire form. -/
def digestVectors : IO Result :=
  let name :=
    "SHA-256 vectors encode as SHA-256= followed by padded base64url"
  let vectors : List (String × String) :=
    [ ("", "SHA-256=47DEQpj8HBSa-_TImW-5JCeuQeRkm5NMpJWZG3hSuFU=")
    , ("abc", "SHA-256=ungWv48Bz-pBQUDeXa4iI7ADYaOWF3qctBD_YfIAFa0=")
    , ("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
        "SHA-256=JI1qYdIGOLjlwCaTDD5gOaM85Flk_yFn9uzt1BnbBsE=")
    , ("abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmno",
        "SHA-256=L_EAs2w4bGWhr8RirVPiVHm-yUmO0AqloE3lhLwlMBs=")
    ]
  let failures := vectors.filterMap fun (text, expected) =>
    let actual := digest text.toUTF8
    if actual == expected then none
    else some s!"{text.length} chars: expected {expected}, got {actual}"
  check name failures.isEmpty s!"{repr failures}"

/-- Whether an `Except` is a success. -/
private def isOk {α : Type} : Except String α → Bool
  | .ok _ => true
  | .error _ => false

/-- Whether an `Except` is a refusal. -/
private def isError {α : Type} : Except String α → Bool
  | .error _ => true
  | .ok _ => false

/-- Split `data` into pieces at the given sizes, appending the trailing
remainder when the boundaries do not consume every byte.

A zero boundary produces an empty piece, so the same helper feeds empty
updates as well as arbitrary split shapes. -/
private def splitAtSizes (data : ByteArray) (sizes : List Nat) : List ByteArray :=
  let (pieces, start) := sizes.foldl
    (fun (acc : List ByteArray × Nat) pieceSize =>
      let (pieces, start) := acc
      if start >= data.size then
        (pieces, start)
      else
        let stop := min data.size (start + pieceSize)
        (pieces ++ [data.extract start stop], stop))
    ([], 0)
  if start < data.size then pieces ++ [data.extract start data.size] else pieces

/-- Split `data` into pieces of at most `pieceSize` bytes. -/
private def uniformPieces (data : ByteArray) (pieceSize : Nat) : List ByteArray :=
  if pieceSize == 0 || data.size == 0 then
    []
  else
    let count := (data.size + pieceSize - 1) / pieceSize
    (List.range count).map fun index =>
      data.extract (index * pieceSize)
        (min data.size (index * pieceSize + pieceSize))

/-- The digest of the concatenation of `pieces`, hashed incrementally. -/
private def streamDigest (pieces : List ByteArray) : ByteArray :=
  Sha256.finalize (pieces.foldl
    (fun state piece => Sha256.update state piece)
    Sha256.init)

/-- Feed `pieces` through the chunk framer, returning its chunks and the
largest buffered byte count observed after any push. -/
private def streamFrame (pieces : List ByteArray) : List ByteArray × Nat :=
  let (reversed, state, peak) := pieces.foldl
    (fun (acc : List ByteArray × ChunkFramer.State × Nat) piece =>
      let (reversed, state, peak) := acc
      let (emitted, next) := ChunkFramer.push state piece
      (emitted.reverse ++ reversed, next, max peak next.buffered))
    ([], ChunkFramer.init, 0)
  (reversed.reverse ++ ChunkFramer.finish state, peak)

/-- Feed `pieces` through only the framer's pushes, leaving the final state
unfinished. -/
private def frameOnly (pieces : List ByteArray) : ChunkFramer.State :=
  pieces.foldl
    (fun state piece => (ChunkFramer.push state piece).2)
    ChunkFramer.init

/-- Record every chunk in order into an upload. -/
private def recordChunks (upload : Upload) (chunks : List ByteArray) :
    Except String Upload :=
  chunks.foldl
    (fun result chunk =>
      match result with
      | .error message => .error message
      | .ok current => recordChunk current current.chunks.size chunk)
    (.ok upload)

/-- A copy of `chunks` with the entry at `position` changed. -/
private def mapUploadedAt (chunks : Array UploadedChunk) (position : Nat)
    (change : UploadedChunk → UploadedChunk) : Array UploadedChunk :=
  ((List.range chunks.size).map fun index =>
    if index == position then change chunks[index]! else chunks[index]!).toArray

/-- A copy of `chunks` with the entry at `position` changed. -/
private def mapChunkInfoAt (chunks : Array ChunkInfo) (position : Nat)
    (change : ChunkInfo → ChunkInfo) : Array ChunkInfo :=
  ((List.range chunks.size).map fun index =>
    if index == position then change chunks[index]! else chunks[index]!).toArray

/-- Take the first `count` chunk records. -/
private def prefixChunks (chunks : Array UploadedChunk) (count : Nat) :
    Array UploadedChunk :=
  (chunks.toList.take count).toArray

/-- Whether `planResume` selects `expected` as the continuation. -/
private def resumeIs (upload : Upload) (point : ResumePoint)
    (stored : Array UploadedChunk) (expected : Nat) : Bool :=
  match planResume upload point stored with
  | .ok continuation => continuation == expected
  | .error _ => false

/-- Whether `planResume` refuses the selection. -/
private def resumeRefuses (upload : Upload) (point : ResumePoint)
    (stored : Array UploadedChunk) : Bool :=
  match planResume upload point stored with
  | .error _ => true
  | .ok _ => false

/-- Incremental SHA-256 over arbitrary split boundaries equals the one-shot
digest, and the NIST vectors hold across splits.

The split cases cover the empty message, the padding boundaries around 64
bytes (63, 64, 65), an exact chunk and a chunk plus one byte, and a multi-chunk
message, with an empty piece included.  The negative controls reorder a
two-piece split and drop one byte, and must differ from the whole digest. -/
def incrementalDigest : IO Result :=
  let name :=
    "incremental SHA-256 over arbitrary splits equals the whole digest and NIST vectors"
  let splitCases : List (Nat × List Nat) :=
    [ (0, [])
    , (63, [1, 62])
    , (64, [32, 0, 32])
    , (65, [63, 1, 1])
    , (chunkSize, [1, chunkSize - 1])
    , (chunkSize + 1, [1, 63, 64, chunkSize - 128, 1])
    , (2 * chunkSize + 3, [chunkSize, 64, chunkSize - 61])
    ]
  let failures := splitCases.filterMap fun (size, boundaries) =>
    let data := patterned size
    let pieces := splitAtSizes data boundaries
    let streamed := streamDigest pieces
    let whole := Sha256.digest data
    let wire := "SHA-256=" ++ base64UrlEncode streamed
    let wholeWire := digest data
    let piecesAssemble := assemble pieces == data
    if streamed == whole && wire == wholeWire && piecesAssemble then
      none
    else
      some s!"{size} bytes: matches {streamed == whole}, \
        wire matches {wire == wholeWire}, pieces assemble {piecesAssemble}"
  let vectors : List (String × String × List Nat) :=
    [ ("", "SHA-256=47DEQpj8HBSa-_TImW-5JCeuQeRkm5NMpJWZG3hSuFU=", [])
    , ("abc", "SHA-256=ungWv48Bz-pBQUDeXa4iI7ADYaOWF3qctBD_YfIAFa0=",
        [1, 1, 1])
    , ("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
        "SHA-256=JI1qYdIGOLjlwCaTDD5gOaM85Flk_yFn9uzt1BnbBsE=", [1, 7, 20])
    , ("abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmno",
        "SHA-256=L_EAs2w4bGWhr8RirVPiVHm-yUmO0AqloE3lhLwlMBs=",
        [1, 7, 63, 9])
    ]
  let vectorFailures := vectors.filterMap fun (text, expected, splits) =>
    let data := text.toUTF8
    let actual :=
      "SHA-256=" ++ base64UrlEncode (streamDigest (splitAtSizes data splits))
    if actual == expected then
      none
    else
      some s!"{text.length} chars: expected {expected}, got {actual}"
  let emptyPieces := streamDigest [ByteArray.empty, ByteArray.empty]
  let emptyUpdate :=
    emptyPieces == Sha256.digest ByteArray.empty && streamDigest [] == emptyPieces
  let boundaryData := patterned (chunkSize + 1)
  let boundaryWire :=
    "SHA-256=" ++ base64UrlEncode
      (streamDigest (splitAtSizes boundaryData [1, 63, 64, chunkSize - 128, 1]))
  let boundaryLiteral :=
    boundaryWire == "SHA-256=3YTblp9P8qu3nIwvvAbo2OAsRtZIHJWOBX9616JMWKc="
  let source := patterned 65
  let forward := streamDigest (splitAtSizes source [63, 2])
  let reversed := streamDigest [source.extract 63 65, source.extract 0 63]
  let dropped := streamDigest (splitAtSizes (source.extract 0 64) [63, 2])
  let whole := Sha256.digest source
  let controls :=
    forward == whole && reversed != whole && dropped != whole
  check name
    (failures.isEmpty && vectorFailures.isEmpty && emptyUpdate &&
      boundaryLiteral && controls)
    s!"split failures {repr failures}, vector failures {repr vectorFailures}, \
      empty update {emptyUpdate}, boundary literal {boundaryLiteral}, \
      controls {controls}"

/-- Streaming framing emits exactly 128 KiB chunks except the final remainder,
restores the input, keeps the buffer within one chunk, and never emits an empty
trailing chunk.

The cases cover empty input (also with empty pieces), one byte, both sides of
the chunk boundary, an exact chunk, chunk plus one byte split awkwardly, and
several chunks split uniformly in 4096-byte pieces.  The controls assert that a
deliberately wrong size list is rejected, that pushing without `finish` leaves
the final remainder pending while an exact multiple leaves none, and that each
chunk's per-chunk digest differs from the whole-object digest. -/
def streamedChunkFraming : IO Result :=
  let name :=
    "streaming chunk framing emits 128 KiB chunks and restores the input with a bounded buffer"
  let framingFailure (data : ByteArray) (pieces : List ByteArray)
      (expectedSizes : List Nat) : Option String :=
    let (chunks, peak) := streamFrame pieces
    let sizes := chunks.map fun chunk => chunk.size
    let assembled := assemble chunks == data
    let fullBeforeLast :=
      match sizes.reverse with
      | [] => true
      | last :: rest =>
        rest.all (fun size => size == chunkSize) && last > 0 &&
          last <= chunkSize
    let chunkDigests := chunks.all fun chunk =>
      chunkDigest chunk == digest chunk
    let wholeDiffers :=
      match chunks with
      | _ :: _ :: _ => chunkDigest chunks.head! != digest data
      | _ => true
    if sizes == expectedSizes && assembled && peak <= chunkSize &&
        fullBeforeLast && chunkDigests && wholeDiffers then
      none
    else
      some s!"{data.size} bytes: sizes {repr sizes}, expected \
        {repr expectedSizes}, assembled {assembled}, peak {peak}, \
        layout {fullBeforeLast}, chunk digests {chunkDigests}, \
        whole differs {wholeDiffers}"
  let data0 := patterned 0
  let data1 := patterned 1
  let dataBefore := patterned (chunkSize - 1)
  let dataExact := patterned chunkSize
  let dataAfter := patterned (chunkSize + 1)
  let dataMulti := patterned (3 * chunkSize + 5)
  let piecesExact := splitAtSizes dataExact [1, chunkSize - 2]
  let piecesAfter := splitAtSizes dataAfter [63, 7]
  let piecesMulti := uniformPieces dataMulti 4096
  let cases : List (ByteArray × List ByteArray × List Nat) :=
    [ (data0, [], [])
    , (data0, [ByteArray.empty, ByteArray.empty], [])
    , (data1, uniformPieces data1 1, [1])
    , (dataBefore, splitAtSizes dataBefore [100], [chunkSize - 1])
    , (dataExact, piecesExact, [chunkSize])
    , (dataAfter, piecesAfter, [chunkSize, 1])
    , (dataMulti, piecesMulti, [chunkSize, chunkSize, chunkSize, 5])
    ]
  let failures := cases.filterMap fun (data, pieces, expected) =>
    framingFailure data pieces expected
  let afterState := frameOnly piecesAfter
  let exactState := frameOnly piecesExact
  let remainderPending :=
    afterState.buffered == 1 &&
      ChunkFramer.finish afterState == [dataAfter.extract chunkSize (chunkSize + 1)]
  let exactNoTrailing :=
    exactState.buffered == 0 && ChunkFramer.finish exactState == []
  let (multiChunks, _) := streamFrame piecesMulti
  let multiSizes := multiChunks.map fun chunk => chunk.size
  let wrongExpectation :=
    multiSizes != [chunkSize, chunkSize, chunkSize, 6] &&
      ChunkFramer.frame piecesMulti == multiChunks
  check name
    (failures.isEmpty && remainderPending && exactNoTrailing &&
      wrongExpectation)
    s!"framing failures {repr failures}, remainder pending {remainderPending}, \
      exact no trailing {exactNoTrailing}, wrong expectation \
      {wrongExpectation}"

/-- Acknowledged chunks are recorded in contiguous order with their sizes and
per-chunk digests, metadata derives from the upload and the whole digest, and
out-of-order, oversized, empty or post-short records are refused.

The positive case records a 300 KiB object's three chunks and checks the
recorded indices, sizes, digests, total size and derived metadata.  The
controls call `recordChunk` with a stale index, a skip-ahead index, an
oversized chunk, an empty chunk and a chunk after a short chunk, and must
refuse each while the valid recording in the same run succeeds. -/
def uploadChunkRecords : IO Result :=
  let name :=
    "upload chunk records derive metadata and refuse out-of-order and oversized records"
  let data := patterned (300 * 1024)
  let chunks := chunkify data
  let chunkArray := chunks.toArray
  let start : Upload :=
    { bucket := "jo9"
      name := "payload.bin"
      nuid := "n9"
      description := "streamed" }
  match recordChunks start chunks with
  | .error message =>
    check name false s!"recording valid chunks failed: {message}"
  | .ok upload =>
    let expectedSizes := chunks.map fun chunk => chunk.size
    let expectedDigests := chunks.map digest
    let actualIndices :=
      (upload.chunks.map fun chunk => chunk.index).toList
    let actualSizes :=
      (upload.chunks.map fun chunk => chunk.size).toList
    let actualDigests :=
      (upload.chunks.map fun chunk => chunk.digest).toList
    let derived := deriveMeta upload (digest data)
    let expectedMeta : Meta :=
      { name := "payload.bin"
        bucket := "jo9"
        nuid := "n9"
        size := data.size
        chunks := 3
        digest := digest data
        description := "streamed" }
    let wrongDigestMeta := deriveMeta upload "SHA-256=wrong"
    let validRecords := isOk (validateUploadRecords upload)
    let firstRecorded :=
      match recordChunk start 0 chunkArray[0]! with
      | .ok one => some one
      | .error _ => none
    let duplicate :=
      match firstRecorded with
      | some one => isError (recordChunk one 0 chunkArray[1]!)
      | none => false
    let skipAhead :=
      match firstRecorded with
      | some one => isError (recordChunk one 2 chunkArray[1]!)
      | none => false
    let oversize :=
      match firstRecorded with
      | some one =>
        isError (recordChunk one 1 (patterned (chunkSize + 1)))
      | none => false
    let emptyChunk :=
      match firstRecorded with
      | some one => isError (recordChunk one 1 ByteArray.empty)
      | none => false
    let afterShort :=
      match firstRecorded with
      | some one =>
        match recordChunk one 1 (patterned 5) with
        | .ok short => isError (recordChunk short 2 (patterned 5))
        | .error _ => false
      | none => false
    let perChunkDigest :=
      chunkDigest chunkArray[1]! == digest chunkArray[1]! &&
        chunkDigest chunkArray[0]! != digest data
    let ok :=
      actualIndices == [0, 1, 2] &&
        actualSizes == [chunkSize, chunkSize, 45056] &&
        expectedSizes == [chunkSize, chunkSize, 45056] &&
        actualDigests == expectedDigests &&
        upload.size == data.size && upload.chunks.size == 3 &&
        derived == expectedMeta && wrongDigestMeta != derived &&
        validRecords && duplicate && skipAhead && oversize && emptyChunk &&
        afterShort && perChunkDigest
    check name ok
      s!"indices {repr actualIndices}, sizes {repr actualSizes}, expected sizes \
        {repr expectedSizes}, digests match {actualDigests == expectedDigests}, \
        upload size {upload.size}, derived {derived == expectedMeta}, \
        wrong digest differs {wrongDigestMeta != derived}, records valid \
        {validRecords}, duplicate {duplicate}, skip ahead {skipAhead}, \
        oversize {oversize}, empty {emptyChunk}, after short {afterShort}, \
        per-chunk digest {perChunkDigest}"

/-- Resume selection verifies the stored prefix and chooses the continuation
by chunk index or by per-chunk digest, refusing unknown digests, points beyond
the records, wrong prefix lengths and mismatched stored chunks.

The positive cases select index 0, 1 and 3 and the continuation after chunks
0, 1 and 2 by their digests.  The controls feed an unknown digest, an index
past the records, a digest whose chunk is not the last stored one, a missing
prefix, extra stored chunks, a stale digest with a longer prefix, and stored
chunks with a wrong digest, size or index. -/
def resumeSelection : IO Result :=
  let name :=
    "resume selects the continuation by index or chunk digest and refuses mismatches"
  let data := patterned (300 * 1024)
  let chunks := chunkify data
  let baseUpload : Upload :=
    { bucket := "jo11"
      name := "resume.bin"
      nuid := "n11"
      description := "resume" }
  match recordChunks baseUpload chunks with
  | .error message =>
    check name false s!"recording valid chunks failed: {message}"
  | .ok upload =>
    let stored0 := prefixChunks upload.chunks 0
    let stored1 := prefixChunks upload.chunks 1
    let stored2 := prefixChunks upload.chunks 2
    let stored3 := prefixChunks upload.chunks 3
    let digest0 := upload.chunks[0]!.digest
    let digest1 := upload.chunks[1]!.digest
    let digest2 := upload.chunks[2]!.digest
    let selections :=
      resumeIs upload (.index 0) stored0 0 &&
        resumeIs upload (.index 1) stored1 1 &&
        resumeIs upload (.index 3) stored3 3 &&
        resumeIs upload (.digest digest0) stored1 1 &&
        resumeIs upload (.digest digest1) stored2 2 &&
        resumeIs upload (.digest digest2) stored3 3
    let unknownDigest :=
      resumeRefuses upload (.digest "SHA-256=unknown") stored0
    let beyondRecords := resumeRefuses upload (.index 4) stored3
    let digestBeyondStored := resumeRefuses upload (.digest digest2) stored2
    let missingPrefix := resumeRefuses upload (.index 1) stored0
    let extraStored := resumeRefuses upload (.index 1) stored2
    let pointPastStored := resumeRefuses upload (.index 2) stored1
    let staleDigest := resumeRefuses upload (.digest digest0) stored2
    let wrongDigestStored :=
      resumeRefuses upload (.index 1)
        (prefixChunks
          (mapUploadedAt upload.chunks 0 fun chunk =>
            { chunk with digest := "SHA-256=x" }) 1)
    let wrongSizeStored :=
      resumeRefuses upload (.index 1)
        (prefixChunks
          (mapUploadedAt upload.chunks 0 fun chunk =>
            { chunk with size := chunk.size - 1 }) 1)
    let wrongIndexStored :=
      resumeRefuses upload (.index 1)
        (prefixChunks
          (mapUploadedAt upload.chunks 0 fun chunk => { chunk with index := 5 })
          1)
    let refusals :=
      unknownDigest && beyondRecords && digestBeyondStored && missingPrefix &&
        extraStored && pointPastStored && staleDigest && wrongDigestStored &&
        wrongSizeStored && wrongIndexStored
    check name (selections && refusals)
      s!"selections {selections}, refusals {refusals}: unknown digest \
        {unknownDigest}, beyond records {beyondRecords}, digest beyond stored \
        {digestBeyondStored}, missing prefix {missingPrefix}, extra stored \
        {extraStored}, point past stored {pointPastStored}, stale digest \
        {staleDigest}, wrong digest stored {wrongDigestStored}, wrong size \
        stored {wrongSizeStored}, wrong index stored {wrongIndexStored}"

/-- Chunk-info validation accepts a valid listing and an empty object while
refusing wrong counts, subjects, non-increasing sequences, indices and sizes.

The valid listing has three entries matching the 300 KiB layout and the
metadata's chunk subject and digest.  Each control changes one property of
that same listing (or the metadata's count) and must be refused. -/
def chunkInfoValidation : IO Result :=
  let name :=
    "chunk-info validation accepts a valid listing and refuses wrong count, subject, sequence and size"
  let data := patterned (300 * 1024)
  let chunks := chunkify data
  let chunkArray := chunks.toArray
  let subject := chunkSubjectFor "jo10" "n10"
  let validChunks : Array ChunkInfo :=
    ((List.range chunkArray.size).map fun index =>
      let chunk := chunkArray[index]!
      { index := index
        seq := 10 + 2 * index
        subject := subject
        size := chunk.size
        digest := chunkDigest chunk }).toArray
  let objectMeta : Meta :=
    { name := "info.bin"
      bucket := "jo10"
      nuid := "n10"
      size := 300 * 1024
      chunks := 3
      digest := digest data }
  let document : Meta.Document := { objectMeta := objectMeta }
  let emptyDocument : Meta.Document :=
    { objectMeta :=
      { name := "empty"
        bucket := "jo10"
        nuid := "n10"
        size := 0
        chunks := 0
        digest := digest ByteArray.empty } }
  let wrongCountDocument : Meta.Document :=
    { objectMeta := { objectMeta with chunks := 2 } }
  let accepted := isOk (validateChunkInfo document validChunks)
  let emptyAccepted := isOk (validateChunkInfo emptyDocument #[])
  let rejects : List (String × Bool) :=
    [ ("list count",
        isError (validateChunkInfo document
          (validChunks.toList.take 2).toArray))
    , ("metadata count",
        isError (validateChunkInfo wrongCountDocument validChunks))
    , ("subject",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 1 fun chunk =>
            { chunk with subject := "$O.other.C.n10" })))
    , ("sequence equal",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 1 fun chunk => { chunk with seq := 10 })))
    , ("sequence decreasing",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 1 fun chunk => { chunk with seq := 9 })))
    , ("index",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 1 fun chunk => { chunk with index := 2 })))
    , ("final size",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 2 fun chunk =>
            { chunk with size := chunk.size - 1 })))
    , ("non-final size",
        isError (validateChunkInfo document
          (mapChunkInfoAt validChunks 0 fun chunk =>
            { chunk with size := chunk.size - 1 })))
    ]
  let unexpected := rejects.filterMap fun (label, refused) =>
    if refused then none else some label
  let ok := accepted && emptyAccepted && unexpected.isEmpty
  check name ok
    s!"accepted {accepted}, empty accepted {emptyAccepted}, unexpected \
      acceptances {repr unexpected}"

/-- Every object check. -/
def run : IO (List Result) := do
  let roundTrip ← metaRoundTrip
  let modified ← modifiedWire
  let optionals ← omittedOptionals
  let refused ← refusals
  let subjects ← metaSubjects
  let chunks ← chunkSubjects
  let boundaries ← chunkBoundaries
  let assembled ← assembledDigest
  let vectors ← digestVectors
  let incremental ← incrementalDigest
  let streaming ← streamedChunkFraming
  let uploads ← uploadChunkRecords
  let resume ← resumeSelection
  let chunkInfo ← chunkInfoValidation
  return [roundTrip, modified, optionals, refused, subjects, chunks, boundaries,
    assembled, vectors, incremental, streaming, uploads, resume, chunkInfo]

end NatsTest.JetStream.Object
