/-
  The stream administration exchanges: the `$JS.API.STREAM` request subjects,
  their request bodies and the typed responses.

  A stream name is the final token of every administration subject, and a name
  that is not a single subject token would change the subject's token count or
  inject a wildcard.  The subject constructors therefore refuse such a name
  instead of building a malformed subject; a caller gets an `Except` refusal
  rather than a subject the server would route differently.

  `STREAM.CREATE` carries the stream configuration itself, and the server
  refuses a configuration whose `name` does not match the subject's stream, so
  the request constructor refuses that mismatch too.  `STREAM.INFO` carries
  either an object of optional members — each omitted from the object when it
  is `none` — or no options, written as an empty object.  `STREAM.DELETE`
  carries an empty object.

  Every response carries a `type` string.  On success the value must be the
  operation's own literal; on a present `error` the type is not compared,
  because a pre-dispatch server failure can answer with a generic
  `io.nats.jetstream.api.v1.system_response` type while still being a
  legitimate failure for this operation.  A missing or non-string `type`, a
  wrong success type, malformed JSON and a wrong-typed member are typed
  refusals; a member this layer does not model is ignored.

  The success shapes model only the members this milestone supports: a stream's
  `config`, `created`, `state`, `ts`, an optional `did_create`, the paging
  members of `STREAM.INFO`, and the delete `success` flag.  `StreamState`
  carries the message counts and first/last timestamps.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.Api.Error
import Nats.JetStream.Config.Stream

namespace Nats
namespace JetStream
namespace Api
namespace Stream

open Lean

/-! ## Request subjects -/

namespace StreamSubject

/-- The subject prefix every stream administration operation shares. -/
private def subjectPrefix : String := "$JS.API.STREAM"

/-- Build an administration subject with the stream name as its final token.

A name that is not a single subject token is refused: an empty name, a name
carrying a period or a space, and a wildcard would each change what the subject
means, and the server would route or refuse it rather than address the stream. -/
private def subject? (operation : String) (stream : String) : Except String String :=
  if isToken stream then
    pure s!"{subjectPrefix}.{operation}.{stream}"
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

/-- The `$JS.API.STREAM.CREATE.{stream}` subject. -/
def create? (stream : String) : Except String String :=
  subject? "CREATE" stream

/-- The `$JS.API.STREAM.INFO.{stream}` subject. -/
def info? (stream : String) : Except String String :=
  subject? "INFO" stream

/-- The `$JS.API.STREAM.DELETE.{stream}` subject. -/
def delete? (stream : String) : Except String String :=
  subject? "DELETE" stream

end StreamSubject

/-! ## Request bodies -/

/-- The optional members a `STREAM.INFO` request carries.

A member that is `none` is omitted from the encoded object rather than written
as `null`, so an unset option sends the member's absence. -/
structure StreamInfoRequest where
  /-- Ask for the details of deleted messages. -/
  deleted_details : Option Bool := none
  /-- Restrict the returned subject list to subjects matching this filter. -/
  subjects_filter : Option String := none
  /-- Skip this many entries of the returned list. -/
  offset : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace StreamInfoRequest

/-- Encode the request object, writing only the members that are present. -/
def toJson (request : StreamInfoRequest) : Json :=
  Json.mkObj <|
    (match request.deleted_details with
     | some value => [("deleted_details", Lean.toJson value)]
     | none => []) ++
    (match request.subjects_filter with
     | some value => [("subjects_filter", Lean.toJson value)]
     | none => []) ++
    (match request.offset with
     | some value => [("offset", Lean.toJson value)]
     | none => [])

instance : ToJson StreamInfoRequest := ⟨toJson⟩

end StreamInfoRequest

/-- The empty request body: a JSON object with no members.  `STREAM.INFO`
sends it when it carries no options, and `STREAM.DELETE` always sends it. -/
private def emptyBody : Json := Json.mkObj []

/-- A `STREAM.CREATE` exchange: the request subject and the configuration the
server applies.

`make?` is the checked constructor: it refuses a stream name that is not a
single subject token and a configuration whose `name` names another stream. -/
structure CreateRequest where
  /-- `$JS.API.STREAM.CREATE.{stream}`. -/
  subject : String
  /-- The stream configuration; its `name` is the subject's stream. -/
  config : StreamConfig
  deriving Repr, DecidableEq, BEq

namespace CreateRequest

/-- Build a create request for `stream`, refusing a name that is not a single
subject token and a configuration naming another stream. -/
def make? (stream : String) (config : StreamConfig) : Except String CreateRequest := do
  let subject ← StreamSubject.create? stream
  if config.name != stream then
    throw s!"a create request for stream {stream} carries a configuration naming {config.name}"
  pure { subject, config }

/-- The request body: the stream configuration as a JSON object. -/
def body (request : CreateRequest) : Json :=
  StreamConfig.toJson request.config

end CreateRequest

/-- A `STREAM.INFO` exchange: the request subject and the optional request
members. -/
structure InfoRequest where
  /-- `$JS.API.STREAM.INFO.{stream}`. -/
  subject : String
  /-- The optional members, or none for a request that asks for the whole
  stream description. -/
  options : Option StreamInfoRequest
  deriving Repr, DecidableEq, BEq

namespace InfoRequest

/-- Build an info request for `stream`, refusing a name that is not a single
subject token. -/
def make? (stream : String) (options : Option StreamInfoRequest) : Except String InfoRequest := do
  let subject ← StreamSubject.info? stream
  pure { subject, options }

/-- The request body: the encoded options, or the empty object when the
request carries none. -/
def body (request : InfoRequest) : Json :=
  match request.options with
  | some options => StreamInfoRequest.toJson options
  | none => emptyBody

end InfoRequest

/-- A `STREAM.DELETE` exchange: the request subject and an empty body. -/
structure DeleteRequest where
  /-- `$JS.API.STREAM.DELETE.{stream}`. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace DeleteRequest

/-- Build a delete request for `stream`, refusing a name that is not a single
subject token. -/
def make? (stream : String) : Except String DeleteRequest := do
  let subject ← StreamSubject.delete? stream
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

/-- The message counts and first/last timestamps a stream's state reports. -/
structure StreamState where
  /-- How many messages the stream holds. -/
  messages : Nat
  /-- How many bytes those messages occupy. -/
  bytes : Nat
  /-- The stream sequence of the first stored message. -/
  first_seq : Nat
  /-- The stream sequence of the last stored message. -/
  last_seq : Nat
  /-- How many consumers are bound to the stream. -/
  consumer_count : Nat
  /-- The timestamp of the first stored message. -/
  first_ts : String
  /-- The timestamp of the last stored message. -/
  last_ts : String
  deriving Repr, DecidableEq, BEq

namespace StreamState

/-- Decode a stream state from a JSON object.  Members this layer does not
model, such as a subject breakdown or a deleted-message summary, are ignored. -/
def ofJson? (json : Json) : Except String StreamState := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stream state must be a JSON object; got {json.compress}"
  let messages ← natMember "stream state" "messages" json
  let bytes ← natMember "stream state" "bytes" json
  let first_seq ← natMember "stream state" "first_seq" json
  let last_seq ← natMember "stream state" "last_seq" json
  let consumer_count ← natMember "stream state" "consumer_count" json
  let first_ts ← stringMember "stream state" "first_ts" json
  let last_ts ← stringMember "stream state" "last_ts" json
  pure { messages, bytes, first_seq, last_seq, consumer_count, first_ts, last_ts }

/-- Decode a stream state from a JSON document. -/
def ofJsonString? (text : String) : Except String StreamState :=
  Json.parse text >>= ofJson?

instance : FromJson StreamState := ⟨ofJson?⟩

end StreamState

/-- The stream-create response: the configuration the server applied and the
stream it describes. -/
structure StreamCreateResponse where
  /-- The configuration the server applied. -/
  config : StreamConfig
  /-- When the stream was created. -/
  created : String
  /-- The stream's state at the time of the response. -/
  state : StreamState
  /-- When the response was produced. -/
  ts : String
  /-- Whether this request created the stream rather than finding it existing.
  The server omits the member when nothing was created, so an absent JSON
  member means `false`. -/
  did_create : Bool
  deriving Repr, DecidableEq, BEq

/-- The stream-info response: a stream description without `did_create`, plus
the paging members the server reports for a subject list. -/
structure StreamInfoResponse where
  /-- The stream's configuration. -/
  config : StreamConfig
  /-- When the stream was created. -/
  created : String
  /-- The stream's state at the time of the response. -/
  state : StreamState
  /-- When the response was produced. -/
  ts : String
  /-- How many subjects the stream matches in total. -/
  total : Int
  /-- How many matching subjects the returned list skips. -/
  offset : Int
  /-- How many matching subjects the response may list. -/
  limit : Int
  deriving Repr, DecidableEq, BEq

/-- The stream-delete response. -/
structure StreamDeleteResponse where
  /-- Whether the server deleted the stream. -/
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

/-- A stream-create response, or the API error the server reported. -/
inductive CreateResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamCreateResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace CreateResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_create_response"

/-- Decode a stream-create response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the success
members are decoded.  `did_create` is optional: an absent member means the
request did not create the stream, and a present member must be a boolean. -/
def ofJson? (json : Json) : Except String CreateResult := do
  let (type, error?) ← envelope "stream create response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream create response has type {repr type}, expected {repr responseType}"
    let config : StreamConfig ← decodedMember "stream create response" "config" json
    let created ← stringMember "stream create response" "created" json
    let state : StreamState ← decodedMember "stream create response" "state" json
    let ts ← stringMember "stream create response" "ts" json
    let did_create ←
      match json.getObjVal? "did_create" with
      | .ok value => asBool "stream create response" "did_create" value
      | .error _ => pure false
    pure (.ok { config, created, state, ts, did_create })

/-- Decode a stream-create response from a JSON document. -/
def ofJsonString? (text : String) : Except String CreateResult :=
  Json.parse text >>= ofJson?

end CreateResult

/-- A stream-info response, or the API error the server reported. -/
inductive InfoResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamInfoResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace InfoResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_info_response"

/-- Decode a stream-info response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the success
members are decoded. -/
def ofJson? (json : Json) : Except String InfoResult := do
  let (type, error?) ← envelope "stream info response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream info response has type {repr type}, expected {repr responseType}"
    let config : StreamConfig ← decodedMember "stream info response" "config" json
    let created ← stringMember "stream info response" "created" json
    let state : StreamState ← decodedMember "stream info response" "state" json
    let ts ← stringMember "stream info response" "ts" json
    let total ← intMember "stream info response" "total" json
    let offset ← intMember "stream info response" "offset" json
    let limit ← intMember "stream info response" "limit" json
    pure (.ok { config, created, state, ts, total, offset, limit })

/-- Decode a stream-info response from a JSON document. -/
def ofJsonString? (text : String) : Except String InfoResult :=
  Json.parse text >>= ofJson?

end InfoResult

/-- A stream-delete response, or the API error the server reported. -/
inductive DeleteResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamDeleteResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace DeleteResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_delete_response"

/-- Decode a stream-delete response.

A present `error` decides the outcome whatever the `type` and `success` say, so
a failure carrying `success: false` is not read as a success.  Otherwise the
`type` must be exactly this operation's success literal and `success` is
decoded. -/
def ofJson? (json : Json) : Except String DeleteResult := do
  let (type, error?) ← envelope "stream delete response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream delete response has type {repr type}, expected {repr responseType}"
    let success ← boolMember "stream delete response" "success" json
    pure (.ok { success })

/-- Decode a stream-delete response from a JSON document. -/
def ofJsonString? (text : String) : Except String DeleteResult :=
  Json.parse text >>= ofJson?

end DeleteResult

end Stream
end Api
end JetStream
end Nats
