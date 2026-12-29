/-
  The consumer administration exchanges: the consumer administration request
  subjects (by default `$JS.API.CONSUMER`, or the same routes under a
  configured `ApiPrefix`), their request bodies and the typed responses.

  A consumer operation addresses two names, the stream it belongs to and the
  consumer's own name, and both are tokens of the administration subject.  A
  name that is not a single subject token would change the subject's token
  count or inject a wildcard, so the subject constructors refuse it instead of
  building a subject the server would route elsewhere.  `CONSUMER.LIST` and
  `CONSUMER.NAMES` address only the stream: they list that stream's consumers
  and carry no consumer token.

  `CONSUMER.CREATE` names its stream twice: once as the subject's stream and
  once in the body's `stream_name` member.  The server requires the two to
  agree, so the request constructor refuses a body naming another stream.  A
  configuration that names its consumer through `name` or `durable_name` must
  name the same consumer as the subject; a configuration whose two name
  members disagree is already refused by the configuration decoder.
  `CONSUMER.INFO` and `CONSUMER.DELETE` carry an empty object.  `CONSUMER.LIST`
  and `CONSUMER.NAMES` carry the paging offset, omitted when absent; the
  server's consumer listing has no subject filter.

  `CONSUMER.PAUSE` pauses a consumer until an RFC 3339 timestamp and resumes
  one when that member is absent: the request carries `pause_until` only when
  it is present, so the absent case sends the empty object the server treats
  as a resume.  Its answer reports whether the consumer is paused, the
  timestamp the server stored (a zero time when resumed) and, when the
  consumer is paused, how many nanoseconds remain.

  Every response carries a `type` string.  On success the value must be the
  operation's own literal; on a present `error` the type is not compared,
  because a pre-dispatch server failure can answer with a generic
  `io.nats.jetstream.api.v1.system_response` type while still being a
  legitimate failure for this operation.  A missing or non-string `type`, a
  wrong success type, malformed JSON and a wrong-typed member are typed
  refusals; a member this layer does not model is ignored.

  `CONSUMER.CREATE` and `CONSUMER.INFO` answer with the same consumer
  description, and `CONSUMER.DELETE` with a success flag.  `CONSUMER.LIST`
  answers with an array of those consumer descriptions and `CONSUMER.NAMES`
  with an array of names; both carry the paging totals once at the top level,
  and each listed consumer description has no envelope `type` of its own.

  The consumer description models the server's `paused` flag and optional
  `pause_remaining` nanoseconds.  Both are optional on the wire and decode to
  `false` and `none` when absent, because the server omits them when the
  consumer is unpaused; a present member is still decoded strictly.  The
  configuration the description carries models its own `pause_until` and
  priority-group members.  The description also models its `priority_groups`
  array as typed `PriorityGroupState` entries: an absent member decodes to
  the empty array, while a present member must be an array of objects each
  carrying a required string `group` and optional string `pinned_client_id`
  and `pinned_ts`.  The clustered and push-only `push_bound` and `cluster`
  members remain unmodeled.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error
import Nats.JetStream.Config.Consumer

namespace Nats
namespace JetStream
namespace Api
namespace Consumer

open Lean

/-! ## Request subjects -/

namespace ConsumerSubject

/-- Build an administration subject under `apiPrefix` with the stream and
consumer names as its final two tokens.

Neither name may be anything but a single subject token: an empty name, a name
carrying a period or a space, and a wildcard would each change the token count
or what the subject means, and the server would route or refuse it rather than
address the consumer.  Both names are checked, so a valid stream cannot carry
an invalid consumer into the subject. -/
private def subject? (operation : String) (stream consumer : String)
    (apiPrefix : ApiPrefix := .default) : Except String String := do
  if !isToken stream then
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"
  if !isToken consumer then
    throw s!"{consumer} is not a consumer name: a consumer name is a single nonempty subject token"
  pure (apiPrefix.subject s!"CONSUMER.{operation}.{stream}.{consumer}")

/-- The `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` subject by default, or
the same route under `apiPrefix`. -/
def create? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "CREATE" stream consumer apiPrefix

/-- The `$JS.API.CONSUMER.INFO.{stream}.{consumer}` subject by default, or the
same route under `apiPrefix`. -/
def info? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "INFO" stream consumer apiPrefix

/-- The `$JS.API.CONSUMER.DELETE.{stream}.{consumer}` subject by default, or
the same route under `apiPrefix`. -/
def delete? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "DELETE" stream consumer apiPrefix

/-- The `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` subject by default, or
the same route under `apiPrefix`. -/
def pause? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "PAUSE" stream consumer apiPrefix

/-- Build a consumer-listing subject under `apiPrefix` whose final token is the
stream, not a consumer name.

The stream is checked exactly as it is for the consumer-addressed subjects; a
stream name that is not a single subject token would build a subject the
server would route elsewhere. -/
private def streamSubject? (operation stream : String)
    (apiPrefix : ApiPrefix := .default) : Except String String := do
  if !isToken stream then
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"
  pure (apiPrefix.subject s!"CONSUMER.{operation}.{stream}")

/-- The `$JS.API.CONSUMER.LIST.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def list? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  streamSubject? "LIST" stream apiPrefix

/-- The `$JS.API.CONSUMER.NAMES.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def names? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  streamSubject? "NAMES" stream apiPrefix

end ConsumerSubject

/-! ## Request bodies -/

/-- The empty request body: a JSON object with no members.  `CONSUMER.INFO`
and `CONSUMER.DELETE` always send it. -/
private def emptyBody : Json := Json.mkObj []

/-- A `CONSUMER.CREATE` exchange: the request subject, the stream the body
names and the configuration the server applies.

The body names its stream in a member of its own, and the server requires that
name to equal the subject's stream, so `make?` refuses a body naming another
stream.  A configuration that names its consumer must name the subject's
consumer; a configuration whose two name members disagree is already refused
by the configuration decoder, so it is not checked a second time here. -/
structure CreateRequest where
  /-- `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` by default, or under the
  configured API prefix. -/
  subject : String
  /-- The stream the body names; it equals the subject's stream. -/
  stream_name : String
  /-- The consumer configuration. -/
  config : ConsumerConfig
  deriving Repr, DecidableEq, BEq

namespace CreateRequest

/-- Refuse a configuration name that is present and differs from the
subject's consumer.  An absent name is the ephemeral case and is left for the
subject's name to supply. -/
private def checkConfigName (key : String) (value : Option String) (consumer : String) :
    Except String Unit :=
  match value with
  | some name =>
    if name == consumer then pure ()
    else
      throw s!"a create request for consumer {consumer} carries a configuration \
        {key} {reprStr name}"
  | none => pure ()

/-- Build a create request for `consumer` on `stream`, whose body names
`streamName`.

Refused: a stream or consumer name that is not a single subject token, a body
naming another stream than the subject's, and a configuration whose `name` or
`durable_name` names another consumer than the subject's.  Callers normally
pass the subject's stream as `streamName`; the parameter exists because the
body carries the name itself and the server checks it. -/
def make? (stream consumer streamName : String) (config : ConsumerConfig)
    (apiPrefix : ApiPrefix := .default) :
    Except String CreateRequest := do
  let subject ← ConsumerSubject.create? stream consumer apiPrefix
  if streamName != stream then
    throw s!"a create request for stream {stream} carries stream_name \
      {reprStr streamName}"
  checkConfigName "name" config.name consumer
  checkConfigName "durable_name" config.durable_name consumer
  pure { subject, stream_name := streamName, config }

/-- The request body: the body's stream name, the configuration and the
literal `create` action as a JSON object. -/
def body (request : CreateRequest) : Json :=
  Json.mkObj
    [("stream_name", Json.str request.stream_name),
     ("config", ConsumerConfig.toJson request.config),
     ("action", Json.str "create")]

end CreateRequest

/-- A `CONSUMER.INFO` exchange: the request subject and an empty body. -/
structure InfoRequest where
  /-- `$JS.API.CONSUMER.INFO.{stream}.{consumer}` by default, or under the
  configured API prefix. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace InfoRequest

/-- Build an info request for `consumer` on `stream` under `apiPrefix`,
refusing a name that is not a single subject token. -/
def make? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String InfoRequest := do
  let subject ← ConsumerSubject.info? stream consumer apiPrefix
  pure { subject }

/-- The request body: an empty object. -/
def body (_request : InfoRequest) : Json := emptyBody

end InfoRequest

/-- The body a `CONSUMER.LIST` or `CONSUMER.NAMES` request carries: the paging
offset, omitted when absent. -/
private def pageBody (offset : Option Int) : Json :=
  Json.mkObj <|
    (match offset with
     | some value => [("offset", Lean.toJson value)]
     | none => [])

/-- A `CONSUMER.LIST` exchange: the stream-addressed request subject and the
offset this page starts at.  Consumer listing has no subject filter. -/
structure ListRequest where
  /-- `$JS.API.CONSUMER.LIST.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- How many matching consumers to skip before this page. -/
  offset : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace ListRequest

/-- Build a consumer-list request for `stream` under `apiPrefix`, refusing a
stream name that is not a single subject token. -/
def make? (stream : String) (offset : Option Int)
    (apiPrefix : ApiPrefix := .default) : Except String ListRequest := do
  let subject ← ConsumerSubject.list? stream apiPrefix
  pure { subject, offset }

/-- The request body: the present paging offset. -/
def body (request : ListRequest) : Json :=
  pageBody request.offset

end ListRequest

/-- A `CONSUMER.NAMES` exchange: the stream-addressed request subject and the
offset this page starts at.  Consumer names have no subject filter. -/
structure NamesRequest where
  /-- `$JS.API.CONSUMER.NAMES.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- How many matching consumer names to skip before this page. -/
  offset : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace NamesRequest

/-- Build a consumer-names request for `stream` under `apiPrefix`, refusing a
stream name that is not a single subject token. -/
def make? (stream : String) (offset : Option Int)
    (apiPrefix : ApiPrefix := .default) : Except String NamesRequest := do
  let subject ← ConsumerSubject.names? stream apiPrefix
  pure { subject, offset }

/-- The request body: the present paging offset. -/
def body (request : NamesRequest) : Json :=
  pageBody request.offset

end NamesRequest

/-- A `CONSUMER.DELETE` exchange: the request subject and an empty body. -/
structure DeleteRequest where
  /-- `$JS.API.CONSUMER.DELETE.{stream}.{consumer}` by default, or under the
  configured API prefix. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace DeleteRequest

/-- Build a delete request for `consumer` on `stream` under `apiPrefix`,
refusing a name that is not a single subject token. -/
def make? (stream consumer : String) (apiPrefix : ApiPrefix := .default) :
    Except String DeleteRequest := do
  let subject ← ConsumerSubject.delete? stream consumer apiPrefix
  pure { subject }

/-- The request body: an empty object. -/
def body (_request : DeleteRequest) : Json := emptyBody

end DeleteRequest

/-- A `CONSUMER.PAUSE` exchange: the request subject and the optional
`pause_until` timestamp.

An absent `pause_until` is the resume request the server accepts as the empty
object; a present value is the RFC 3339 timestamp through which the consumer
should stay paused. -/
structure PauseRequest where
  /-- `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` by default, or under the
  configured API prefix. -/
  subject : String
  /-- The RFC 3339 timestamp to pause until; absent means resume. -/
  pause_until : Option String := none
  deriving Repr, DecidableEq, BEq

namespace PauseRequest

/-- Build a pause request for `consumer` on `stream` under `apiPrefix`,
refusing a name that is not a single subject token.  An absent `pauseUntil`
builds the resume request. -/
def make? (stream consumer : String) (pauseUntil : Option String := none)
    (apiPrefix : ApiPrefix := .default) :
    Except String PauseRequest := do
  let subject ← ConsumerSubject.pause? stream consumer apiPrefix
  pure { subject, pause_until := pauseUntil }

/-- The request body: `pause_until` as its JSON string when present, and the
empty object when absent. -/
def body (request : PauseRequest) : Json :=
  Json.mkObj <|
    (match request.pause_until with
     | some timestamp => [("pause_until", Json.str timestamp)]
     | none => [])

end PauseRequest

/-! ## Response decoding -/

/-- A member of a response object, by its wire key. -/
private def member (label : String) (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"{label} has no member {key}"

/-- A string member. -/
private def asString (label : String) (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"{label} member {key} must be a string, got {value.compress}"

/-- A signed integer member. -/
private def asInt (label : String) (key : String) (value : Json) : Except String Int :=
  match value.getInt? with
  | .ok integer => pure integer
  | .error _ => throw s!"{label} member {key} must be an integer, got {value.compress}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`. -/
private def asNat (label : String) (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"{label} member {key} must be a nonnegative integer, got {value.compress}"

/-- A boolean member. -/
private def asBool (label : String) (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ => throw s!"{label} member {key} must be a boolean, got {value.compress}"

/-- A member decoded by its type's `FromJson` instance, with the key named in
a failure. -/
private def asDecoded [FromJson α] (label : String) (key : String) (value : Json) :
    Except String α :=
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"{label} member {key}: {message}"

/-- A required string member. -/
private def stringMember (label : String) (key : String) (json : Json) : Except String String := do
  asString label key (← member label json key)

/-- A required signed integer member. -/
private def intMember (label : String) (key : String) (json : Json) : Except String Int := do
  asInt label key (← member label json key)

/-- A required nonnegative integer member. -/
private def natMember (label : String) (key : String) (json : Json) : Except String Nat := do
  asNat label key (← member label json key)

/-- A required boolean member. -/
private def boolMember (label : String) (key : String) (json : Json) : Except String Bool := do
  asBool label key (← member label json key)

/-- A required member decoded by its type's `FromJson` instance. -/
private def decodedMember [FromJson α] (label : String) (key : String) (json : Json) :
    Except String α := do
  asDecoded label key (← member label json key)

/-- A required array member, left as its elements for the caller to decode.

A JSON `null` is an empty array, the encoding a server can use for an
uninitialized list slice.  A non-null member that is not an array is still a
typed refusal. -/
private def arrayMember (label : String) (key : String) (json : Json) :
    Except String (Array Json) := do
  let value ← member label json key
  match value with
  | .null => pure #[]
  | _ =>
    match value.getArr? with
    | .ok elements => pure elements
    | .error _ => throw s!"{label} member {key} must be an array, got {value.compress}"

/-- An optional string member; an absent key is `none` and a present value
must be a string.  Only the key's absence means "not reported". -/
private def optionalStringMember (label : String) (key : String) (json : Json) :
    Except String (Option String) :=
  match json.getObjVal? key with
  | .ok value => do
    let string ← asString label key value
    pure (some string)
  | .error _ => pure none

/-- An optional boolean member; an absent key is `false` and a present value
must be a boolean.  The server omits a false flag, so its absence means false
while a present wrong-typed value is still refused. -/
private def optionalBoolMember (label : String) (key : String) (json : Json) :
    Except String Bool :=
  match json.getObjVal? key with
  | .ok value => asBool label key value
  | .error _ => pure false

/-- An optional nonnegative integer member; an absent key is `none` and a
present value must be a nonnegative integer.  Only the key's absence means
"not reported". -/
private def optionalNatMember (label : String) (key : String) (json : Json) :
    Except String (Option Nat) :=
  match json.getObjVal? key with
  | .ok value => do
    let natural ← asNat label key value
    pure (some natural)
  | .error _ => pure none

/-- An optional array member whose elements the caller decodes: an absent key
is empty, while a present value must be an array and a `null` or wrong-typed
value is refused. -/
private def optionalStrictArrayMember (label : String) (key : String) (json : Json) :
    Except String (Array Json) :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getArr? with
    | .ok elements => pure elements
    | .error _ => throw s!"{label} member {key} must be an array, got {value.compress}"
  | .error _ => pure #[]

/-- A consumer's delivery position: the consumer sequence, the stream sequence
it corresponds to, and when the consumer last delivered for it. -/
structure SequenceInfo where
  /-- The consumer's own delivery sequence. -/
  consumer_seq : Nat
  /-- The stream sequence that delivery corresponds to. -/
  stream_seq : Nat
  /-- When the consumer last delivered for this position, when the server
  reports it. -/
  last_active : Option String
  deriving Repr, DecidableEq, BEq

namespace SequenceInfo

/-- Decode a delivery position from a JSON object.  Members this layer does
not model are ignored. -/
def ofJson? (json : Json) : Except String SequenceInfo := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"sequence info must be a JSON object; got {json.compress}"
  let consumerSeq ← natMember "sequence info" "consumer_seq" json
  let streamSeq ← natMember "sequence info" "stream_seq" json
  let lastActive ← optionalStringMember "sequence info" "last_active" json
  pure { consumer_seq := consumerSeq, stream_seq := streamSeq, last_active := lastActive }

instance : FromJson SequenceInfo := ⟨ofJson?⟩

end SequenceInfo

/-- One entry of a consumer's priority-group state as the server reports it.

`group` is the group name; `pinned_client_id` is the client currently pinned
in that group when one is pinned, and `pinned_ts` is the pin timestamp the
server reports, including the zero time `"0001-01-01T00:00:00Z"` for an
unpinned group. -/
structure PriorityGroupState where
  /-- The priority group name. -/
  group : String
  /-- The client pinned in this group, when one is pinned. -/
  pinned_client_id : Option String := none
  /-- When the pin was taken, as the RFC 3339 string the server reports. -/
  pinned_ts : Option String := none
  deriving Repr, DecidableEq, BEq

namespace PriorityGroupState

/-- Decode a priority-group entry from a JSON object.  `group` is required and
must be a string; `pinned_client_id` and `pinned_ts` are optional strings and
are decoded strictly when present.  Members this layer does not model are
ignored. -/
def ofJson? (json : Json) : Except String PriorityGroupState := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"priority group state must be a JSON object; got {json.compress}"
  let group ← stringMember "priority group state" "group" json
  let pinnedClientId ←
    optionalStringMember "priority group state" "pinned_client_id" json
  let pinnedTs ← optionalStringMember "priority group state" "pinned_ts" json
  pure { group, pinned_client_id := pinnedClientId, pinned_ts := pinnedTs }

instance : FromJson PriorityGroupState := ⟨ofJson?⟩

end PriorityGroupState

/-- The consumer description a `CONSUMER.CREATE` and a `CONSUMER.INFO`
response both carry. -/
structure ConsumerInfo where
  /-- The stream the consumer belongs to. -/
  stream_name : String
  /-- The consumer's name. -/
  name : String
  /-- When the consumer was created. -/
  created : String
  /-- The configuration the server applied. -/
  config : ConsumerConfig
  /-- The consumer's delivery position. -/
  delivered : SequenceInfo
  /-- The position through which messages have been acknowledged. -/
  ack_floor : SequenceInfo
  /-- How many messages are delivered but unacknowledged. -/
  num_ack_pending : Int
  /-- How many messages have been redelivered. -/
  num_redelivered : Int
  /-- How many pull requests are waiting for a message. -/
  num_waiting : Int
  /-- How many messages the consumer has yet to deliver. -/
  num_pending : Nat
  /-- When the response was produced. -/
  ts : String
  /-- Whether the consumer is currently paused.  The server omits this member
  when the consumer is not paused, so an absent member decodes as `false`. -/
  paused : Bool := false
  /-- How many nanoseconds remain until a paused consumer resumes, when the
  server reports it.  The server omits this member when the consumer is not
  paused; a present wrong-typed or negative value is refused. -/
  pause_remaining : Option Nat := none
  /-- The consumer's priority-group pin states.  The server omits this member
  when no group state is reported, so an absent member decodes as empty; a
  present array is decoded strictly into `PriorityGroupState` entries. -/
  priority_groups : Array PriorityGroupState := #[]
  deriving Repr, DecidableEq, BEq

namespace ConsumerInfo

/-- Decode a consumer description from a JSON object.  Members this layer does
not model, such as a cluster description or a push-binding flag, are ignored.
The optional pause members decode to `false` and `none` when absent and are
decoded strictly when present.  `priority_groups` decodes to empty when absent
and strictly as an array of `PriorityGroupState` objects when present. -/
def ofJson? (json : Json) : Except String ConsumerInfo := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"consumer response must be a JSON object; got {json.compress}"
  let streamName ← stringMember "consumer response" "stream_name" json
  let name ← stringMember "consumer response" "name" json
  let created ← stringMember "consumer response" "created" json
  let config : ConsumerConfig ← decodedMember "consumer response" "config" json
  let delivered : SequenceInfo ← decodedMember "consumer response" "delivered" json
  let ackFloor : SequenceInfo ← decodedMember "consumer response" "ack_floor" json
  let numAckPending ← intMember "consumer response" "num_ack_pending" json
  let numRedelivered ← intMember "consumer response" "num_redelivered" json
  let numWaiting ← intMember "consumer response" "num_waiting" json
  let numPending ← natMember "consumer response" "num_pending" json
  let ts ← stringMember "consumer response" "ts" json
  let paused ← optionalBoolMember "consumer response" "paused" json
  let pauseRemaining ← optionalNatMember "consumer response" "pause_remaining" json
  let priorityGroupElements ←
    optionalStrictArrayMember "consumer response" "priority_groups" json
  let priorityGroups ← priorityGroupElements.mapM PriorityGroupState.ofJson?
  pure
    { stream_name := streamName
      name, created, config, delivered
      ack_floor := ackFloor
      num_ack_pending := numAckPending
      num_redelivered := numRedelivered
      num_waiting := numWaiting
      num_pending := numPending
      ts
      paused
      pause_remaining := pauseRemaining
      priority_groups := priorityGroups }

instance : FromJson ConsumerInfo := ⟨ofJson?⟩

end ConsumerInfo

/-- A `CONSUMER.LIST` success: one page of consumer descriptions and the
paging totals the server reported for them. -/
structure ConsumerListResponse where
  /-- The consumers this page lists. -/
  consumers : Array ConsumerInfo
  /-- How many matching consumers exist in total. -/
  total : Int
  /-- How many matching consumers this page skips. -/
  offset : Int
  /-- How many matching consumers this page may list. -/
  limit : Int
  deriving Repr, DecidableEq, BEq

/-- A `CONSUMER.NAMES` success: one page of consumer names and the paging
totals the server reported for them. -/
structure ConsumerNamesResponse where
  /-- The consumer names this page lists. -/
  consumers : Array String
  /-- How many matching consumer names exist in total. -/
  total : Int
  /-- How many matching consumer names this page skips. -/
  offset : Int
  /-- How many matching consumer names this page may list. -/
  limit : Int
  deriving Repr, DecidableEq, BEq

/-- The consumer-delete response. -/
structure ConsumerDeleteResponse where
  /-- Whether the server deleted the consumer. -/
  success : Bool
  deriving Repr, DecidableEq, BEq

/-- Read a response envelope: the `type` the server stamped on it and, when
the object carries an `error` member, the decoded failure.

The `type` must be a string on every response.  Its value is returned rather
than compared here, because a pre-dispatch failure can carry a generic
`io.nats.jetstream.api.v1.system_response` type that is still this operation's
legitimate failure. -/
private def envelope (label : String) (json : Json) :
    Except String (String × Option ApiError) := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"{label} must be a JSON object; got {json.compress}"
  let type ← stringMember label "type" json
  let error? ←
    match json.getObjVal? "error" with
    | .ok errorJson =>
      match (fromJson? errorJson : Except String ApiError) with
      | .ok decoded => pure (some decoded)
      | .error message => throw s!"{label} error: {message}"
    | .error _ => pure none
  pure (type, error?)

/-- A consumer-create response, or the API error the server reported. -/
inductive CreateResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : ConsumerInfo)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace CreateResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_create_response"

/-- Decode a consumer-create response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the consumer
description is decoded. -/
def ofJson? (json : Json) : Except String CreateResult := do
  let (type, error?) ← envelope "consumer create response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer create response has type {repr type}, expected \
        {repr responseType}"
    pure (.ok (← ConsumerInfo.ofJson? json))

/-- Decode a consumer-create response from a JSON document. -/
def ofJsonString? (text : String) : Except String CreateResult :=
  Json.parse text >>= ofJson?

end CreateResult

/-- A consumer-info response, or the API error the server reported. -/
inductive InfoResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : ConsumerInfo)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace InfoResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_info_response"

/-- Decode a consumer-info response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the consumer
description is decoded. -/
def ofJson? (json : Json) : Except String InfoResult := do
  let (type, error?) ← envelope "consumer info response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer info response has type {repr type}, expected {repr responseType}"
    pure (.ok (← ConsumerInfo.ofJson? json))

/-- Decode a consumer-info response from a JSON document. -/
def ofJsonString? (text : String) : Except String InfoResult :=
  Json.parse text >>= ofJson?

end InfoResult

/-- A consumer-list response, or the API error the server reported. -/
inductive ListResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : ConsumerListResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace ListResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_list_response"

/-- Decode a consumer-list response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and each `consumers`
entry is decoded as the same consumer description `CONSUMER.INFO` carries.
Members this layer does not model, such as the clustered `missing` and
`offline` lists, are ignored. -/
def ofJson? (json : Json) : Except String ListResult := do
  let (type, error?) ← envelope "consumer list response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer list response has type {repr type}, expected {repr responseType}"
    let elements ← arrayMember "consumer list response" "consumers" json
    let consumers ← elements.mapM ConsumerInfo.ofJson?
    let total ← intMember "consumer list response" "total" json
    let offset ← intMember "consumer list response" "offset" json
    let limit ← intMember "consumer list response" "limit" json
    pure (.ok { consumers, total, offset, limit })

/-- Decode a consumer-list response from a JSON document. -/
def ofJsonString? (text : String) : Except String ListResult :=
  Json.parse text >>= ofJson?

end ListResult

/-- A consumer-names response, or the API error the server reported. -/
inductive NamesResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : ConsumerNamesResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace NamesResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_names_response"

/-- Decode a consumer-names response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the `consumers`
member is decoded as an array of names. -/
def ofJson? (json : Json) : Except String NamesResult := do
  let (type, error?) ← envelope "consumer names response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer names response has type {repr type}, expected {repr responseType}"
    let elements ← arrayMember "consumer names response" "consumers" json
    let consumers ← elements.mapM (asString "consumer names response" "consumers")
    let total ← intMember "consumer names response" "total" json
    let offset ← intMember "consumer names response" "offset" json
    let limit ← intMember "consumer names response" "limit" json
    pure (.ok { consumers, total, offset, limit })

/-- Decode a consumer-names response from a JSON document. -/
def ofJsonString? (text : String) : Except String NamesResult :=
  Json.parse text >>= ofJson?

end NamesResult

/-- A consumer-delete response, or the API error the server reported. -/
inductive DeleteResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : ConsumerDeleteResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace DeleteResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_delete_response"

/-- Decode a consumer-delete response.

A present `error` decides the outcome whatever the `type` and `success` say, so
a failure carrying `success: false` is not read as a success.  Otherwise the
`type` must be exactly this operation's success literal and `success` is
decoded. -/
def ofJson? (json : Json) : Except String DeleteResult := do
  let (type, error?) ← envelope "consumer delete response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer delete response has type {repr type}, expected {repr responseType}"
    let success ← boolMember "consumer delete response" "success" json
    pure (.ok { success })

/-- Decode a consumer-delete response from a JSON document. -/
def ofJsonString? (text : String) : Except String DeleteResult :=
  Json.parse text >>= ofJson?

end DeleteResult

/-- The consumer-pause response: whether the consumer is paused, the timestamp
the server stored and, when paused, how many nanoseconds remain. -/
structure PauseResponse where
  /-- Whether the consumer is paused after this request. -/
  paused : Bool
  /-- The RFC 3339 timestamp the server stored; a zero time when resumed. -/
  pause_until : String
  /-- How many nanoseconds remain until the consumer resumes, when reported. -/
  pause_remaining : Option Nat := none
  deriving Repr, DecidableEq, BEq

/-- A consumer-pause response, or the API error the server reported. -/
inductive PauseResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : PauseResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace PauseResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.consumer_pause_response"

/-- Decode a consumer-pause response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal, `paused` must be a
boolean and `pause_until` a string; `pause_remaining` is decoded strictly when
present and absent as `none`.  Members this layer does not model are ignored. -/
def ofJson? (json : Json) : Except String PauseResult := do
  let (type, error?) ← envelope "consumer pause response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"consumer pause response has type {repr type}, expected {repr responseType}"
    let paused ← boolMember "consumer pause response" "paused" json
    let pauseUntil ← stringMember "consumer pause response" "pause_until" json
    let pauseRemaining ← optionalNatMember "consumer pause response" "pause_remaining" json
    pure (.ok { paused, pause_until := pauseUntil, pause_remaining := pauseRemaining })

/-- Decode a consumer-pause response from a JSON document. -/
def ofJsonString? (text : String) : Except String PauseResult :=
  Json.parse text >>= ofJson?

end PauseResult

end Consumer
end Api
end JetStream
end Nats
