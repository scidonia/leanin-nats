/-
  A stream's configuration: the object `$JS.API.STREAM.CREATE.{stream}` carries
  and a `STREAM.INFO` response returns.

  The record holds the settings this module models and nothing else; the
  server's own `StreamConfig` (`nats-server` `server/stream.go`) adds members
  between releases, so a member this record does not name is skipped whole.  A
  modeled member with the wrong type, and a JSON text that is not a well-formed
  object, are errors: a wrong-typed member decoded as a default would hide what
  the server actually sent.  A present `null` is a wrong-typed member and is
  refused; only an absent key takes the default.

  Signed members keep the server's `-1` unlimited sentinel and durations are
  integer nanoseconds, so a decoded value is compared with the literal wire
  value rather than converted to a `Duration`.  `max_msgs_per_subject` and
  `num_replicas` keep the protocol's spelling: the replica key is not
  `replicas`.

  Only `name` is required.  A missing member decodes as the server's default:
  for an ordinary stream `subjects` as the stream name (`StreamConfig`: "If
  subjects is empty the name will be used", which also covers an explicitly
  empty array), but as the empty array for a mirror or source stream: the
  server refuses a mirror with nonempty subjects and omits `subjects` for
  mirror and source streams, so an absent or empty `subjects` decodes as the
  stream name only when `mirror` is `none` and `sources` is empty.  `retention`
  as `"limits"`, `storage` as `"file"`, the five `-1`-sentinelled limits as
  `-1`, `max_age` as `0`, `discard` as `"old"`, `num_replicas` as `1`,
  `no_ack` as `false`, and `duplicate_window` as two minutes
  (`StreamDefaultDuplicatesWindow`)
  clamped to a shorter nonzero `max_age`.  `allow_direct`, `mirror_direct` and
  `allow_msg_ttl` default to `false`; `mirror`, `republish`, `subject_transform`
  and `placement` to `none`; `sources` to empty; `metadata` to empty; and
  `compression` to `"none"`.  The server also normalizes a zero value where zero
  is not a configuration of its own — a zero limit is `-1`, zero replicas is
  `1`, a zero duplicate window is that same default — so the decoder applies
  the same normalization and a decoded record never carries a zero sentinel.
  An explicit `duplicate_window` above a nonzero `max_age` is refused, because
  the server refuses it; the clamp applies only to the default the server
  installs.

  `subject_transform` is the stream's input transform, a `SubjectTransform`
  with required `src` and `dest` strings; `republish` carries required `src`
  and `dest` with `headers_only` defaulting to `false`.  `mirror` and the
  `sources` entries are `StreamSource` records: `name` is required,
  `filter_subject`, `opt_start_seq` and `opt_start_time` are optional members
  whose absence is `none`, and `subject_transforms` is an array of
  `SubjectTransform` records defaulting to empty; the server's `external` and
  `consumer` source members are not modeled and are skipped whole.  `placement`
  carries an optional `cluster` and a `tags` array.  `metadata` is a JSON object
  of string values, decoded in the object's deterministic key order.  A caller
  that wants "the server default" omits the member or sends the zero the server
  accepts; the record it gets back holds the normalized value, and encoding
  writes the values the record holds: `subjects` is always written, including
  the empty array a mirror or source stream carries; `allow_direct`,
  `mirror_direct`, `allow_msg_ttl` and `compression` are always written, while
  `mirror`, `republish`, `subject_transform` and `placement` are omitted when
  `none`, `sources` and `metadata` when empty, and each source's
  `subject_transforms` when empty.  Members this module does not model — such
  as `description`, `sealed`, `deny_delete`, `deny_purge` and
  `allow_rollup_hdrs` — are skipped whole.
-/
import Lean.Data.Json
import Nats.JetStream.Types

namespace Nats
namespace JetStream

open Lean

/-! ## Nested configuration records -/

/-- One object member of a JSON object encoder, absent when the value is
`none`. -/
private def field (key : String) (value : Option Json) : List (String × Json) :=
  match value with
  | none => []
  | some json => [(key, json)]

/-- A required string member of a labeled JSON object. -/
private def reqStringMember (label key : String) (json : Json) : Except String String :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getStr? with
    | .ok string => pure string
    | .error _ =>
      throw s!"{label} member {key} must be a string, got {value.compress}"
  | .error _ => throw s!"{label} has no member {key}"

/-- An optional string member of a labeled JSON object; absent is `none`. -/
private def optStringMember (label key : String) (json : Json) :
    Except String (Option String) :=
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getStr? with
    | .ok string => pure (some string)
    | .error _ =>
      throw s!"{label} member {key} must be a string, got {value.compress}"

/-- An optional nonnegative integer member of a labeled JSON object; absent is
`none`, and a negative number is refused rather than wrapped to `Nat`. -/
private def optNatMember (label key : String) (json : Json) :
    Except String (Option Nat) :=
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getNat? with
    | .ok natural => pure (some natural)
    | .error _ =>
      throw s!"{label} member {key} must be a nonnegative integer, got {value.compress}"

/-- A boolean member of a labeled JSON object, decoding as `absent` when the
key is missing. -/
private def boolMemberOf (label key : String) (json : Json) (absent : Bool) :
    Except String Bool :=
  match json.getObjVal? key with
  | .error _ => pure absent
  | .ok value =>
    match value.getBool? with
    | .ok boolean => pure boolean
    | .error _ =>
      throw s!"{label} member {key} must be a boolean, got {value.compress}"

/-- An array-of-strings member of a labeled JSON object, decoding as `absent`
when the key is missing. -/
private def stringsMemberOf (label key : String) (json : Json) (absent : Array String) :
    Except String (Array String) :=
  match json.getObjVal? key with
  | .error _ => pure absent
  | .ok value =>
    match value.getArr? with
    | .error _ =>
      throw s!"{label} member {key} must be an array, got {value.compress}"
    | .ok elements =>
      elements.mapM fun element =>
        match element.getStr? with
        | .ok string => pure string
        | .error _ =>
          throw s!"{label} member {key} elements must be strings, got {element.compress}"

/-- An optional object-of-objects member of a labeled JSON object; absent is
empty.  A present `null`, a wrong-typed value or a wrong-typed element is
refused, and an element error is prefixed with the member key. -/
private def objectArrayMemberOf [FromJson α] (label key : String) (json : Json) :
    Except String (Array α) :=
  match json.getObjVal? key with
  | .error _ => pure #[]
  | .ok value =>
    match value.getArr? with
    | .error _ =>
      throw s!"{label} member {key} must be an array, got {value.compress}"
    | .ok elements =>
      elements.mapM fun element =>
        match fromJson? element with
        | .ok decoded => pure decoded
        | .error message => throw s!"{label} member {key}: {message}"

/-- A subject transform: one source subject pattern mapped to a destination
pattern.  Both `src` and `dest` are required strings. -/
structure SubjectTransform where
  /-- The source subject pattern. -/
  src : String
  /-- The destination subject pattern. -/
  dest : String
  deriving Repr, DecidableEq, BEq

namespace SubjectTransform

/-- Decode a subject transform from a JSON object.  `src` and `dest` are both
required and must be strings. -/
def ofJson? (json : Json) : Except String SubjectTransform := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"stream subject transform must be a JSON object; got {json.compress}"
  let src ← reqStringMember "stream subject transform" "src" json
  let dest ← reqStringMember "stream subject transform" "dest" json
  pure { src, dest }

/-- Encode a subject transform as a JSON object carrying `src` and `dest`. -/
def toJson (transform : SubjectTransform) : Json :=
  Json.mkObj [
    ("src", Lean.toJson transform.src),
    ("dest", Lean.toJson transform.dest)
  ]

end SubjectTransform

instance : ToJson SubjectTransform := ⟨SubjectTransform.toJson⟩

instance : FromJson SubjectTransform := ⟨SubjectTransform.ofJson?⟩

/-- A stream's mirror or one of its sources.

`name` is the source stream's name; `filter_subject`, `opt_start_seq` and
`opt_start_time` are optional source settings that are omitted from the wire
object when absent.  `subject_transforms` is the array of source subject
transforms, empty when absent and omitted when empty.  The server's `external`
and `consumer` source members are not modeled and are skipped whole. -/
structure StreamSource where
  /-- The source stream's name. -/
  name : String
  /-- The subject filter applied to the source stream, when filtered. -/
  filter_subject : Option String := none
  /-- The start sequence in the source stream, when started by sequence. -/
  opt_start_seq : Option Nat := none
  /-- The RFC 3339 start timestamp in the source stream, when started by time. -/
  opt_start_time : Option String := none
  /-- The subject transforms applied to the source stream; empty omits the
  key. -/
  subject_transforms : Array SubjectTransform := #[]
  deriving Repr, DecidableEq, BEq

namespace StreamSource

/-- Decode a stream source from a JSON object.  `name` is required; the other
modeled members are optional, `subject_transforms` defaults to empty and is
decoded strictly when present, and a member this module does not model is
skipped whole. -/
def ofJson? (json : Json) : Except String StreamSource := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stream source must be a JSON object; got {json.compress}"
  let name ← reqStringMember "stream source" "name" json
  let filterSubject ← optStringMember "stream source" "filter_subject" json
  let optStartSeq ← optNatMember "stream source" "opt_start_seq" json
  let optStartTime ← optStringMember "stream source" "opt_start_time" json
  let subjectTransforms ←
    objectArrayMemberOf "stream source" "subject_transforms" json
  pure
    { name := name
      filter_subject := filterSubject
      opt_start_seq := optStartSeq
      opt_start_time := optStartTime
      subject_transforms := subjectTransforms }

/-- Encode a stream source as a JSON object, writing `name`, each present
option and `subject_transforms` when nonempty. -/
def toJson (source : StreamSource) : Json :=
  Json.mkObj <|
    [("name", Lean.toJson source.name)] ++
    field "filter_subject" (source.filter_subject.map Lean.toJson) ++
    field "opt_start_seq" (source.opt_start_seq.map Lean.toJson) ++
    field "opt_start_time" (source.opt_start_time.map Lean.toJson) ++
    (if source.subject_transforms.isEmpty then [] else
      [("subject_transforms", Lean.toJson source.subject_transforms)])

end StreamSource

/-- A stream's republish configuration: the source and destination subject
patterns and whether only headers are republished. -/
structure Republish where
  /-- The subject pattern of the stored messages to republish. -/
  src : String
  /-- The subject pattern the republished messages are published on. -/
  dest : String
  /-- Whether only the message headers are republished. -/
  headers_only : Bool := false
  deriving Repr, DecidableEq, BEq

namespace Republish

/-- Decode a republish configuration from a JSON object.  `src` and `dest` are
required; an absent `headers_only` decodes as `false`. -/
def ofJson? (json : Json) : Except String Republish := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stream republish must be a JSON object; got {json.compress}"
  let src ← reqStringMember "stream republish" "src" json
  let dest ← reqStringMember "stream republish" "dest" json
  let headersOnly ← boolMemberOf "stream republish" "headers_only" json false
  pure
    { src := src
      dest := dest
      headers_only := headersOnly }

/-- Encode a republish configuration as a JSON object carrying `src`, `dest`
and `headers_only`. -/
def toJson (republish : Republish) : Json :=
  Json.mkObj [
    ("src", Lean.toJson republish.src),
    ("dest", Lean.toJson republish.dest),
    ("headers_only", Lean.toJson republish.headers_only)
  ]

end Republish

/-- Where a stream's replicas are placed: an optional cluster and optional
server tags. -/
structure Placement where
  /-- The cluster the stream's replicas are placed in, when pinned. -/
  cluster : Option String := none
  /-- The server tags the stream's replicas are placed on. -/
  tags : Array String := #[]
  deriving Repr, DecidableEq, BEq

namespace Placement

/-- Decode a placement from a JSON object.  An absent `cluster` decodes as
`none` and absent `tags` as empty. -/
def ofJson? (json : Json) : Except String Placement := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stream placement must be a JSON object; got {json.compress}"
  let cluster ← optStringMember "stream placement" "cluster" json
  let tags ← stringsMemberOf "stream placement" "tags" json #[]
  pure
    { cluster := cluster
      tags := tags }

/-- Encode a placement as a JSON object, writing `cluster` when present and
`tags` when nonempty. -/
def toJson (placement : Placement) : Json :=
  Json.mkObj <|
    field "cluster" (placement.cluster.map Lean.toJson) ++
    (if placement.tags.isEmpty then [] else [("tags", Lean.toJson placement.tags)])

end Placement

instance : ToJson StreamSource := ⟨StreamSource.toJson⟩

instance : FromJson StreamSource := ⟨StreamSource.ofJson?⟩

instance : ToJson Republish := ⟨Republish.toJson⟩

instance : FromJson Republish := ⟨Republish.ofJson?⟩

instance : ToJson Placement := ⟨Placement.toJson⟩

instance : FromJson Placement := ⟨Placement.ofJson?⟩

/-! ## Stream configuration -/

/-- A stream's settings.

Field order follows the wire object; the JSON keys are the field names. -/
structure StreamConfig where
  /-- The stream name.  `STREAM.CREATE` requires the subject's name to match. -/
  name : String
  /-- The subjects whose messages the stream stores. -/
  subjects : Array String
  /-- When the stream deletes messages. -/
  retention : RetentionPolicy
  /-- Whether messages are file- or memory-backed. -/
  storage : StoragePolicy
  /-- Maximum consumer count; `-1` is unlimited. -/
  max_consumers : Int
  /-- Maximum stored message count; `-1` is unlimited. -/
  max_msgs : Int
  /-- Maximum stored messages per subject; `-1` is unlimited. -/
  max_msgs_per_subject : Int
  /-- Maximum stored byte count; `-1` is unlimited. -/
  max_bytes : Int
  /-- Maximum message age in nanoseconds; `0` is unlimited. -/
  max_age : Nat
  /-- Maximum message size; `-1` is unlimited. -/
  max_msg_size : Int
  /-- Which message a full stream drops. -/
  discard : DiscardPolicy
  /-- Replica count; `0` asks for the server's default of `1`. -/
  num_replicas : Nat
  /-- Whether publishing requires no acknowledgement. -/
  no_ack : Bool
  /-- The duplicate-detection window in nanoseconds; `0` asks for the server's
  default, two minutes clamped to a shorter `max_age`. -/
  duplicate_window : Nat
  /-- Whether direct get is allowed on the stream. -/
  allow_direct : Bool := false
  /-- Whether direct get is allowed on the stream's mirror. -/
  mirror_direct : Bool := false
  /-- Whether messages may carry a per-message TTL. -/
  allow_msg_ttl : Bool := false
  /-- The stream this stream mirrors, when it is a mirror. -/
  mirror : Option StreamSource := none
  /-- The streams this stream sources from. -/
  sources : Array StreamSource := #[]
  /-- The stream's republish configuration, when it republishes. -/
  republish : Option Republish := none
  /-- The stream's input subject transform, when configured; `none` omits the
  key. -/
  subject_transform : Option SubjectTransform := none
  /-- The stream's metadata, as string key-value pairs. -/
  metadata : List (String × String) := []
  /-- Where the stream's replicas are placed, when placement is pinned. -/
  placement : Option Placement := none
  /-- How the stream compresses stored messages. -/
  compression : CompressionPolicy := .none
  deriving Repr, DecidableEq, BEq

/-! ## Policy JSON

Each stream policy is a JSON string carrying its protocol spelling.  The
`ToJson` and `FromJson` pair is written here rather than in
`Nats.JetStream.Types` so that the policy value module stays free of
`Lean.Data.Json`.
-/

/-- Read a policy from a JSON string of one of its protocol spellings. -/
private def policyFromJson (label : String) (accepted : List String)
    (ofWire : String → Option α) (json : Json) : Except String α := do
  let spelling ←
    match json.getStr? with
    | .ok spelling => pure spelling
    | .error _ => throw s!"{label} must be a JSON string, got {json.compress}"
  match ofWire spelling with
  | some policy => pure policy
  | none =>
    throw s!"not a known {label}: {reprStr spelling}; expected one of \
      {String.intercalate ", " accepted}"

/-- Write a policy as a JSON string of its protocol spelling. -/
private def policyToJson (toWire : α → String) (policy : α) : Json :=
  Json.str (toWire policy)

instance : ToJson RetentionPolicy :=
  ⟨policyToJson RetentionPolicy.toWire⟩

instance : FromJson RetentionPolicy :=
  ⟨policyFromJson "retention policy" RetentionPolicy.wireValues
    RetentionPolicy.ofWire⟩

instance : ToJson StoragePolicy :=
  ⟨policyToJson StoragePolicy.toWire⟩

instance : FromJson StoragePolicy :=
  ⟨policyFromJson "storage policy" StoragePolicy.wireValues
    StoragePolicy.ofWire⟩

instance : ToJson DiscardPolicy :=
  ⟨policyToJson DiscardPolicy.toWire⟩

instance : FromJson DiscardPolicy :=
  ⟨policyFromJson "discard policy" DiscardPolicy.wireValues
    DiscardPolicy.ofWire⟩

instance : ToJson CompressionPolicy :=
  ⟨policyToJson CompressionPolicy.toWire⟩

instance : FromJson CompressionPolicy :=
  ⟨policyFromJson "compression policy" CompressionPolicy.wireValues
    CompressionPolicy.ofWire⟩

/-! ## Decoding and encoding -/

namespace StreamConfig

/-- One member of the configuration object, by its wire key. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"stream config has no member {key}"

/-- A string member; the error names the key and prints the value it saw. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"stream config member {key} must be a string, got {value.compress}"

/-- An array-of-strings member. -/
private def asStrings (key : String) (value : Json) : Except String (Array String) :=
  match value.getArr? with
  | .ok elements => elements.mapM (asString key)
  | .error _ => throw s!"stream config member {key} must be an array, got {value.compress}"

/-- A signed integer member. -/
private def asInt (key : String) (value : Json) : Except String Int :=
  match value.getInt? with
  | .ok integer => pure integer
  | .error _ => throw s!"stream config member {key} must be an integer, got {value.compress}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"stream config member {key} must be a nonnegative integer, got {value.compress}"

/-- A boolean member. -/
private def asBool (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ => throw s!"stream config member {key} must be a boolean, got {value.compress}"

/-- The duplicate-detection window the server installs when a stream does not
request one: `StreamDefaultDuplicatesWindow`, two minutes in nanoseconds. -/
def defaultDuplicateWindow : Nat := 120000000000

/-- The window an absent or zero `duplicate_window` decodes as: the two-minute
default, clamped to `max_age` when the stream has a shorter maximum age.  The
server clamps only the default it installs; an explicit window above a nonzero
`max_age` is refused instead. -/
def duplicateWindowDefault (maxAge : Nat) : Nat :=
  if maxAge == 0 then defaultDuplicateWindow
  else if maxAge < defaultDuplicateWindow then maxAge
  else defaultDuplicateWindow

/-- A member decoded by its type's `FromJson` instance, with the key named in a
failure. -/
private def as [FromJson α] (key : String) (value : Json) : Except String α :=
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"stream config member {key}: {message}"

/-- A signed limit member: absent and zero both decode as the server's `-1`
unlimited sentinel, because the server normalizes a zero limit. -/
private def limitMember (json : Json) (key : String) : Except String Int :=
  match json.getObjVal? key with
  | .ok value => do
    let limit ← asInt key value
    pure (if limit == 0 then -1 else limit)
  | .error _ => pure (-1)

/-- A nonnegative member with the value an absent member takes and the value a
zero member takes. -/
private def natMember (json : Json) (key : String) (absent zeroValue : Nat) :
    Except String Nat :=
  match json.getObjVal? key with
  | .ok value => do
    let number ← asNat key value
    pure (if number == 0 then zeroValue else number)
  | .error _ => pure absent

/-- A policy member, decoding as `absent` when the key is missing. -/
private def policyMember (json : Json) (key : String) (absent : α) [FromJson α] :
    Except String α :=
  match json.getObjVal? key with
  | .ok value => as key value
  | .error _ => pure absent

/-- A boolean member, decoding as `absent` when the key is missing. -/
private def boolMember (json : Json) (key : String) (absent : Bool) :
    Except String Bool :=
  match json.getObjVal? key with
  | .ok value => asBool key value
  | .error _ => pure absent

/-- An optional object member decoded through its `FromJson` instance; absent
is `none` and a present `null` or wrong-typed value is refused. -/
private def optionalObject [FromJson α] (json : Json) (key : String) :
    Except String (Option α) :=
  match json.getObjVal? key with
  | .ok value => return some (← as key value)
  | .error _ => pure none

/-- An array-of-objects member decoded element by element; absent is empty. -/
private def objectArrayMember [FromJson α] (json : Json) (key : String) :
    Except String (Array α) :=
  match json.getObjVal? key with
  | .error _ => pure #[]
  | .ok value =>
    match value.getArr? with
    | .error _ =>
      throw s!"stream config member {key} must be an array, got {value.compress}"
    | .ok elements => elements.mapM fun element => as key element

/-- A metadata object: every value must be a string; absent is empty.  The
pairs come from the object's entries in deterministic key order. -/
private def metadataMember (json : Json) (key : String) :
    Except String (List (String × String)) :=
  match json.getObjVal? key with
  | .error _ => pure []
  | .ok value =>
    match value.getObj? with
    | .error _ =>
      throw s!"stream config member {key} must be a JSON object, got {value.compress}"
    | .ok object =>
      object.toList.mapM fun (name, entry) =>
        match entry.getStr? with
        | .ok text => pure (name, text)
        | .error _ =>
          throw s!"stream config member {key} value for {name} must be a string, \
            got {entry.compress}"

/-- Decode a configuration from a JSON value.

Only `name` is required; every other modeled member is optional and takes the
server's default when absent.  A member this module does not model is ignored,
and an explicit `duplicate_window` above a nonzero `max_age` is refused as the
server refuses it. -/
def ofJson? (json : Json) : Except String StreamConfig := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stream config must be a JSON object; got {json.compress}"
  let name ← asString "name" (← member json "name")
  let mirror : Option StreamSource ← optionalObject json "mirror"
  let sources : Array StreamSource ← objectArrayMember json "sources"
  let subjects ←
    match json.getObjVal? "subjects" with
    | .ok value =>
      let list ← asStrings "subjects" value
      if !list.isEmpty then
        pure list
      else if mirror.isNone && sources.isEmpty then
        pure #[name]
      else
        pure #[]
    | .error _ =>
      pure (if mirror.isNone && sources.isEmpty then #[name] else #[])
  let retention : RetentionPolicy ← policyMember json "retention" .limits
  let storage : StoragePolicy ← policyMember json "storage" .file
  let max_consumers ← limitMember json "max_consumers"
  let max_msgs ← limitMember json "max_msgs"
  let max_msgs_per_subject ← limitMember json "max_msgs_per_subject"
  let max_bytes ← limitMember json "max_bytes"
  let max_age ← natMember json "max_age" 0 0
  let max_msg_size ← limitMember json "max_msg_size"
  let discard : DiscardPolicy ← policyMember json "discard" .old
  let num_replicas ← natMember json "num_replicas" 1 1
  let no_ack ← boolMember json "no_ack" false
  let duplicate_window ←
    match json.getObjVal? "duplicate_window" with
    | .ok value => do
      let requested ← asNat "duplicate_window" value
      if requested == 0 then
        pure (duplicateWindowDefault max_age)
      else if max_age != 0 && requested > max_age then
        throw s!"stream config member duplicate_window {requested} exceeds a nonzero max_age {max_age}"
      else
        pure requested
    | .error _ => pure (duplicateWindowDefault max_age)
  let allow_direct ← boolMember json "allow_direct" false
  let mirror_direct ← boolMember json "mirror_direct" false
  let allow_msg_ttl ← boolMember json "allow_msg_ttl" false
  let republish : Option Republish ← optionalObject json "republish"
  let subject_transform : Option SubjectTransform ←
    optionalObject json "subject_transform"
  let metadata ← metadataMember json "metadata"
  let placement : Option Placement ← optionalObject json "placement"
  let compression : CompressionPolicy ← policyMember json "compression" .none
  return {
    name := name
    subjects := subjects
    retention := retention
    storage := storage
    max_consumers := max_consumers
    max_msgs := max_msgs
    max_msgs_per_subject := max_msgs_per_subject
    max_bytes := max_bytes
    max_age := max_age
    max_msg_size := max_msg_size
    discard := discard
    num_replicas := num_replicas
    no_ack := no_ack
    duplicate_window := duplicate_window
    allow_direct := allow_direct
    mirror_direct := mirror_direct
    allow_msg_ttl := allow_msg_ttl
    mirror := mirror
    sources := sources
    republish := republish
    subject_transform := subject_transform
    metadata := metadata
    placement := placement
    compression := compression
  }

/-- Decode a configuration from a JSON document. -/
def ofJsonString? (text : String) : Except String StreamConfig :=
  Json.parse text >>= ofJson?

/-- Encode a configuration as a JSON object.  `subjects`, `allow_direct`,
`mirror_direct`, `allow_msg_ttl` and `compression` are always written;
`mirror`, `republish`, `subject_transform` and `placement` are omitted when
`none`, and `sources` and `metadata` are omitted when empty.  Each source's
`subject_transforms` is omitted when empty. -/
def toJson (config : StreamConfig) : Json :=
  Json.mkObj <|
    [ ("name", Lean.toJson config.name),
      ("subjects", Lean.toJson config.subjects),
      ("retention", Lean.toJson config.retention),
      ("storage", Lean.toJson config.storage),
      ("max_consumers", Lean.toJson config.max_consumers),
      ("max_msgs", Lean.toJson config.max_msgs),
      ("max_msgs_per_subject", Lean.toJson config.max_msgs_per_subject),
      ("max_bytes", Lean.toJson config.max_bytes),
      ("max_age", Lean.toJson config.max_age),
      ("max_msg_size", Lean.toJson config.max_msg_size),
      ("discard", Lean.toJson config.discard),
      ("num_replicas", Lean.toJson config.num_replicas),
      ("no_ack", Lean.toJson config.no_ack),
      ("duplicate_window", Lean.toJson config.duplicate_window),
      ("allow_direct", Lean.toJson config.allow_direct),
      ("mirror_direct", Lean.toJson config.mirror_direct),
      ("allow_msg_ttl", Lean.toJson config.allow_msg_ttl),
      ("compression", Lean.toJson config.compression) ] ++
    field "mirror" (config.mirror.map Lean.toJson) ++
    (if config.sources.isEmpty then [] else [("sources", Lean.toJson config.sources)]) ++
    field "republish" (config.republish.map Lean.toJson) ++
    field "subject_transform" (config.subject_transform.map Lean.toJson) ++
    (if config.metadata.isEmpty then [] else
      [("metadata", Json.mkObj (config.metadata.map fun (name, value) =>
        (name, Json.str value)))]) ++
    field "placement" (config.placement.map Lean.toJson)

instance : ToJson StreamConfig := ⟨toJson⟩

instance : FromJson StreamConfig := ⟨ofJson?⟩

end StreamConfig

end JetStream
end Nats
