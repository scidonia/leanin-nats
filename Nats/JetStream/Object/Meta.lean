/-
  An object metadata document's JSON surface and its metadata subject.

  The document has the reference client's member spellings: `name`,
  `description`, `bucket`, `nuid`, `size`, `mtime`, `chunks`, `digest` and
  `deleted`.  `mtime` is written as the zero-time placeholder rather than from
  the record's `modified` field (see `Nats.JetStream.Object.zeroTime`); every
  other member is written from its field, `description` and `deleted`
  included.  A document this module writes decodes back to the record it came
  from only in the fields the wire document carries: the decoder discards
  `mtime` and leaves `modified` as `none`, because the object's read time is
  the broker message's timestamp, so a record with `modified = some ...`
  decodes with `modified = none`.

  Decoding requires the members that identify an object and its content —
  `name`, `bucket`, `nuid`, `size`, `mtime`, `chunks` and `digest` — and
  refuses one that is missing or wrongly typed, naming the member.  An absent
  `description` is the empty string and an absent `deleted` is false, because
  the reference client omits those two when they hold their zero value.  The
  `mtime` member is read as a string for its type and then discarded: the
  document's time is not the object's read time, which comes from the broker
  message that carried the metadata.

  The metadata subject is `$O.<bucket>.M.<name>` with the name encoded as the
  padded base64url of the raw name's UTF-8 bytes, so a slash, whitespace or
  non-ASCII character in the name cannot change the subject's shape.

  The module also holds the pure shape of a metadata watch: a delivered
  metadata document is a [`Watch.Entry`], and its [`Watch.Kind`] is `delete`
  when the document is a tombstone and `put` otherwise, so the classification
  reads the decoded metadata's `deleted` member rather than a header or a
  subject.  A [`Watch.Handle`] names the pull consumer a watch owns.

  This is the leaf module that imports `Lean.Data.Json`; the object values stay
  in `Nats.JetStream.Object` and import no JSON library.
-/
import Lean.Data.Json
import Nats.JetStream.Object

namespace Nats
namespace JetStream
namespace Object

open Lean

/-- A required member of a metadata document. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"object metadata has no member {key}"

/-- A string member. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok text => pure text
  | .error _ =>
    throw s!"object metadata member {key} must be a string, got {value.compress}"

/-- A nonnegative integer member: a negative value or a non-integer number is
refused rather than wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"object metadata member {key} must be a nonnegative integer, \
      got {value.compress}"

/-- A boolean member. -/
private def asBool (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ =>
    throw s!"object metadata member {key} must be a boolean, got {value.compress}"

/-- A string member whose absence takes a default. -/
private def optionalString (json : Json) (key : String) (fallback : String) :
    Except String String :=
  match json.getObjVal? key with
  | .ok value => asString key value
  | .error _ => pure fallback

/-- A boolean member whose absence takes a default. -/
private def optionalBool (json : Json) (key : String) (fallback : Bool) :
    Except String Bool :=
  match json.getObjVal? key with
  | .ok value => asBool key value
  | .error _ => pure fallback

/-- Decode one object's metadata from a JSON value.

The identifying members are required and typed.  `description` and `deleted`
fall back to their zero values when absent, matching the reference client's
omission of them.  `mtime` must be a string, but its value is discarded: the
broker message timestamp is the object's read time, so the decode leaves
`modified` as `none` for the reading layer to replace.
-/
def Meta.ofJson? (json : Json) : Except String Meta := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"object metadata must be a JSON object; got {json.compress}"
  let name ← asString "name" (← member json "name")
  let bucket ← asString "bucket" (← member json "bucket")
  let nuid ← asString "nuid" (← member json "nuid")
  let size ← asNat "size" (← member json "size")
  let _mtime ← asString "mtime" (← member json "mtime")
  let chunks ← asNat "chunks" (← member json "chunks")
  let digest ← asString "digest" (← member json "digest")
  let description ← optionalString json "description" ""
  let deleted ← optionalBool json "deleted" false
  return { name, bucket, nuid, size, chunks, digest, description, deleted }

/-- Decode one object's metadata from a JSON document. -/
def Meta.ofJsonString? (text : String) : Except String Meta :=
  Json.parse text >>= Meta.ofJson?

/-- Encode one object's metadata as a JSON object.

Every member is written, so the document describes the same object to a
reader that requires a member this model treats as optional.  `mtime` is the
zero-time placeholder rather than the record's `modified` field, because the
modification time a reader reports is the metadata message's timestamp. -/
def Meta.toJson (objectMeta : Meta) : Json :=
  Json.mkObj
    [ ("name", Json.str objectMeta.name)
    , ("description", Json.str objectMeta.description)
    , ("bucket", Json.str objectMeta.bucket)
    , ("nuid", Json.str objectMeta.nuid)
    , ("size", Lean.toJson objectMeta.size)
    , ("mtime", Json.str zeroTime)
    , ("chunks", Lean.toJson objectMeta.chunks)
    , ("digest", Json.str objectMeta.digest)
    , ("deleted", Lean.toJson objectMeta.deleted)
    ]

instance : FromJson Meta := ⟨Meta.ofJson?⟩

/-- The object name as the metadata subject spells it: the padded base64url of
the name's UTF-8 bytes. -/
def encodedName (name : String) : String :=
  base64UrlEncode name.toUTF8

/-- The metadata subject of an object: `$O.<bucket>.M.<encoded name>`. -/
def metaSubjectFor (bucket name : String) : String :=
  s!"$O.{bucket}.M.{encodedName name}"

/-- The metadata subject of an object's record. -/
def Meta.metaSubject (objectMeta : Meta) : String :=
  metaSubjectFor objectMeta.bucket objectMeta.name

/-! ## Watch events -/

/- The pure shape of a metadata watch: what one metadata delivery reports and
the consumer the watch owns.

A watch reads `$O.<bucket>.M.>` through a pull consumer, so every delivery is a
metadata document for one object.  A tombstone is a deletion and every other
document is a put; the classification comes from the document's `deleted`
member, because the metadata subject is per object and the message itself does
not name the operation.  This module holds no IO and no client, so a client
classifies a delivery into these values and a caller reads them without a
socket.
-/
namespace Watch

/-- What one metadata delivery reports. -/
inductive Kind where
  /-- A live metadata record: the object was put. -/
  | put
  /-- A deletion tombstone: the object was deleted. -/
  | delete
  deriving Repr, DecidableEq, BEq

namespace Kind

/-- Classify a metadata record: a tombstone is a deletion, anything else a put. -/
def ofMeta (objectMeta : Meta) : Kind :=
  if objectMeta.deleted then .delete else .put

end Kind

/-- One metadata change a watch delivered. -/
structure Entry where
  /-- The metadata document the broker delivered. -/
  metadata : Meta
  /-- Whether the document is a put or a deletion tombstone. -/
  kind : Kind
  deriving Repr, DecidableEq, BEq

namespace Entry

/-- The object name the entry reports. -/
def name (entry : Entry) : String := entry.metadata.name

/-- Classify one decoded metadata record as a watch entry. -/
def ofMeta (objectMeta : Meta) : Entry :=
  { metadata := objectMeta, kind := Kind.ofMeta objectMeta }

end Entry

/-- The pull consumer a watch owns.

The handle names the consumer a caller's `stopWatch` deletes, so it carries the
stream and consumer names unchanged. -/
structure Handle where
  /-- The bucket's stream: `OBJ_<bucket>`. -/
  stream : String
  /-- The consumer's name. -/
  consumer : String
  deriving Repr, DecidableEq, BEq

end Watch

end Object
end JetStream
end Nats
