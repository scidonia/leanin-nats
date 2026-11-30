/-
  A stream's configuration: the object `$JS.API.STREAM.CREATE.{stream}` carries
  and a `STREAM.INFO` response returns.

  The record holds the settings this module models and nothing else; the
  server's own `StreamConfig` (`nats-server` `server/stream.go`) adds members
  between releases, so a member this record does not name is skipped whole.  A
  modeled member with the wrong type, and a JSON text that is not a well-formed
  object, are errors: a wrong-typed member decoded as a default would hide what
  the server actually sent.

  Signed members keep the server's `-1` unlimited sentinel and durations are
  integer nanoseconds, so a decoded value is compared with the literal wire
  value rather than converted to a `Duration`.  `max_msgs_per_subject` and
  `num_replicas` keep the protocol's spelling: the replica key is not
  `replicas`.

  Only `name` is required.  A missing member decodes as the server's default:
  `subjects` as the stream name (`StreamConfig`: "If subjects is empty the name
  will be used", which also covers an explicitly empty array), `retention` as
  `"limits"`, `storage` as `"file"`, the five `-1`-sentinelled limits as `-1`,
  `max_age` as `0`, `discard` as `"old"`, `num_replicas` as `1`, `no_ack` as
  `false`, and `duplicate_window` as two minutes (`StreamDefaultDuplicatesWindow`)
  clamped to a shorter nonzero `max_age`.  The server also normalizes a zero
  value where zero is not a configuration of its own — a zero limit is `-1`,
  zero replicas is `1`, a zero duplicate window is that same default — so the
  decoder applies the same normalization and a decoded record never carries a
  zero sentinel.  An explicit `duplicate_window` above a nonzero `max_age` is
  refused, because the server refuses it; the clamp applies only to the default
  the server installs.  A caller that wants "the server default" omits the member or
  sends the zero the server accepts; the record it gets back holds the
  normalized value, and encoding writes the values the record holds.
-/
import Lean.Data.Json
import Nats.JetStream.Types

namespace Nats
namespace JetStream

open Lean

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
  let subjects ←
    match json.getObjVal? "subjects" with
    | .ok value =>
      let list ← asStrings "subjects" value
      pure (if list.isEmpty then #[name] else list)
    | .error _ => pure #[name]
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
  }

/-- Decode a configuration from a JSON document. -/
def ofJsonString? (text : String) : Except String StreamConfig :=
  Json.parse text >>= ofJson?

/-- Encode a configuration as a JSON object carrying every modeled member. -/
def toJson (config : StreamConfig) : Json :=
  Json.mkObj [
    ("name", Lean.toJson config.name),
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
    ("duplicate_window", Lean.toJson config.duplicate_window)
  ]

instance : ToJson StreamConfig := ⟨toJson⟩

instance : FromJson StreamConfig := ⟨ofJson?⟩

end StreamConfig

end JetStream
end Nats
