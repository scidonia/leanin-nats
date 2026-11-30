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
-/
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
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
  return [roundTrip, modified, optionals, refused, subjects, chunks, boundaries,
    assembled, vectors]

end NatsTest.JetStream.Object
