/-
  The consumer administration exchanges: the `$JS.API.CONSUMER` request
  subjects, their request bodies and the typed responses.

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
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.Api.Error
import Nats.JetStream.Config.Consumer

namespace Nats
namespace JetStream
namespace Api
namespace Consumer

open Lean

/-! ## Request subjects -/

namespace ConsumerSubject

/-- The subject prefix every consumer administration operation shares. -/
private def subjectPrefix : String := "$JS.API.CONSUMER"

/-- Build an administration subject with the stream and consumer names as its
final two tokens.

Neither name may be anything but a single subject token: an empty name, a name
carrying a period or a space, and a wildcard would each change the token count
or what the subject means, and the server would route or refuse it rather than
address the consumer.  Both names are checked, so a valid stream cannot carry
an invalid consumer into the subject. -/
private def subject? (operation : String) (stream consumer : String) :
    Except String String := do
  if !isToken stream then
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"
  if !isToken consumer then
    throw s!"{consumer} is not a consumer name: a consumer name is a single nonempty subject token"
  pure s!"{subjectPrefix}.{operation}.{stream}.{consumer}"

/-- The `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` subject. -/
def create? (stream consumer : String) : Except String String :=
  subject? "CREATE" stream consumer

/-- The `$JS.API.CONSUMER.INFO.{stream}.{consumer}` subject. -/
def info? (stream consumer : String) : Except String String :=
  subject? "INFO" stream consumer

/-- The `$JS.API.CONSUMER.DELETE.{stream}.{consumer}` subject. -/
def delete? (stream consumer : String) : Except String String :=
  subject? "DELETE" stream consumer

/-- Build a consumer-listing subject whose final token is the stream, not a
consumer name.

The stream is checked exactly as it is for the consumer-addressed subjects; a
stream name that is not a single subject token would build a subject the
server would route elsewhere. -/
private def streamSubject? (operation stream : String) : Except String String := do
  if !isToken stream then
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"
  pure s!"{subjectPrefix}.{operation}.{stream}"

/-- The `$JS.API.CONSUMER.LIST.{stream}` subject. -/
def list? (stream : String) : Except String String :=
  streamSubject? "LIST" stream

/-- The `$JS.API.CONSUMER.NAMES.{stream}` subject. -/
def names? (stream : String) : Except String String :=
  streamSubject? "NAMES" stream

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
  /-- `$JS.API.CONSUMER.CREATE.{stream}.{consumer}`. -/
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
def make? (stream consumer streamName : String) (config : ConsumerConfig) :
    Except String CreateRequest := do
  let subject ← ConsumerSubject.create? stream consumer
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
  /-- `$JS.API.CONSUMER.INFO.{stream}.{consumer}`. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace InfoRequest

/-- Build an info request for `consumer` on `stream`, refusing a name that is
not a single subject token. -/
def make? (stream consumer : String) : Except String InfoRequest := do
  let subject ← ConsumerSubject.info? stream consumer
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
  /-- `$JS.API.CONSUMER.LIST.{stream}`. -/
  subject : String
  /-- How many matching consumers to skip before this page. -/
  offset : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace ListRequest

/-- Build a consumer-list request for `stream`, refusing a stream name that is
not a single subject token. -/
def make? (stream : String) (offset : Option Int) : Except String ListRequest := do
  let subject ← ConsumerSubject.list? stream
  pure { subject, offset }

/-- The request body: the present paging offset. -/
def body (request : ListRequest) : Json :=
  pageBody request.offset

end ListRequest

/-- A `CONSUMER.NAMES` exchange: the stream-addressed request subject and the
offset this page starts at.  Consumer names have no subject filter. -/
structure NamesRequest where
  /-- `$JS.API.CONSUMER.NAMES.{stream}`. -/
  subject : String
  /-- How many matching consumer names to skip before this page. -/
  offset : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace NamesRequest

/-- Build a consumer-names request for `stream`, refusing a stream name that is
not a single subject token. -/
def make? (stream : String) (offset : Option Int) : Except String NamesRequest := do
  let subject ← ConsumerSubject.names? stream
  pure { subject, offset }

/-- The request body: the present paging offset. -/
def body (request : NamesRequest) : Json :=
  pageBody request.offset

end NamesRequest

/-- A `CONSUMER.DELETE` exchange: the request subject and an empty body. -/
structure DeleteRequest where
  /-- `$JS.API.CONSUMER.DELETE.{stream}.{consumer}`. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace DeleteRequest

/-- Build a delete request for `consumer` on `stream`, refusing a name that is
not a single subject token. -/
def make? (stream consumer : String) : Except String DeleteRequest := do
  let subject ← ConsumerSubject.delete? stream consumer
  pure { subject }

/-- The request body: an empty object. -/
def body (_request : DeleteRequest) : Json := emptyBody

end DeleteRequest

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
  deriving Repr, DecidableEq, BEq

namespace ConsumerInfo

/-- Decode a consumer description from a JSON object.  Members this layer does
not model, such as a cluster description or a push-binding flag, are ignored. -/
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
  pure
    { stream_name := streamName
      name, created, config, delivered
      ack_floor := ackFloor
      num_ack_pending := numAckPending
      num_redelivered := numRedelivered
      num_waiting := numWaiting
      num_pending := numPending
      ts }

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

end Consumer
end Api
end JetStream
end Nats
