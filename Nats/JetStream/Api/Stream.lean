/-
  The stream administration exchanges: the stream administration request
  subjects (by default `$JS.API.STREAM`, or the same routes under a configured
  `ApiPrefix`), their request bodies and the typed responses.

  A stream name is the final token of every administration subject that
  addresses one stream, and a name that is not a single subject token would
  change the subject's token count or inject a wildcard.  The subject
  constructors therefore refuse such a name instead of building a malformed
  subject; a caller gets an `Except` refusal rather than a subject the server
  would route differently.  The account-wide `STREAM.LIST` and `STREAM.NAMES`
  subjects address no stream and carry no name.

  `STREAM.CREATE` and `STREAM.UPDATE` carry the stream configuration itself,
  and the server refuses a configuration whose `name` does not match the
  subject's stream, so the request constructors refuse that mismatch too.  An
  update is a full configuration submission rather than a patch, so a setting
  outside this layer's `StreamConfig` is not preserved by an update built
  here.  `StreamConfig` models the stream's limits and policies alongside its
  mirror and sources, republish, subject transforms, direct-access flags,
  metadata, placement and compression; members it does not model are skipped on
  decode and not sent on update.  `STREAM.INFO` carries either an object of optional members — each
  omitted from the object when it is `none` — or no options, written as an
  empty object.  `STREAM.LIST` and `STREAM.NAMES` carry the paging offset and
  the optional subject filter, each omitted when absent.  `STREAM.DELETE`
  carries an empty object.  `STREAM.PURGE` carries the optional `seq`, `filter`
  and `keep` members, each omitted when absent, so an empty object is a full
  purge; `seq` and `keep` are mutually exclusive, and a request setting both is
  refused rather than sent to a server that rejects it.  `seq` bounds the purge
  strictly below that sequence, `keep` retains the newest matching messages and
  `filter` restricts both to matching subjects.

  Every response carries a `type` string.  On success the value must be the
  operation's own literal; on a present `error` the type is not compared,
  because a pre-dispatch server failure can answer with a generic
  `io.nats.jetstream.api.v1.system_response` type while still being a
  legitimate failure for this operation.  A missing or non-string `type`, a
  wrong success type, malformed JSON and a wrong-typed member are typed
  refusals; a member this layer does not model is ignored.

  The success shapes model only the members this milestone supports: a stream's
  `config`, `created`, `state`, `ts`, an optional `did_create`, the paging
  members of `STREAM.INFO`, `STREAM.LIST` and `STREAM.NAMES`, the delete
  `success` flag, and the purge `success` flag and `purged` message count.  The
  server reports a purged message count and has no bytes member on the purge
  response.  A `STREAM.LIST` entry is a stream description without an envelope
  `type`, without paging members and without `did_create`; the list response
  carries the paging totals once.  `StreamState` carries the message counts and
  first/last timestamps.

  `STREAM.SNAPSHOT` and `STREAM.RESTORE` address one stream each, derive
  their subject from `ApiPrefix`, and reuse the same response envelope: a
  present `error` decides the outcome whatever the `type` says, while a
  success requires the operation's own `type` literal.  A snapshot request
  carries the caller's delivery subject and optional chunking preferences; the
  server validates the delivery subject (including reserved destinations this
  layer leaves to the server), then answers the request with the stream's
  `config` and `state` before streaming chunks on the delivery subject.  A
  restore request carries `config` and `state`, requires the stream token to
  match `config.name`, and answers with the server-created restore
  `deliver_subject`.  `StreamState.toJson` encodes the seven modeled state
  members so a state can be submitted back in a restore request.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error
import Nats.JetStream.Config.Stream

namespace Nats
namespace JetStream
namespace Api
namespace Stream

open Lean

/-! ## Request subjects -/

namespace StreamSubject

/-- Build an administration subject under `apiPrefix` with the stream name as
its final token.

A name that is not a single subject token is refused: an empty name, a name
carrying a period or a space, and a wildcard would each change what the subject
means, and the server would route or refuse it rather than address the stream. -/
private def subject? (operation : String) (stream : String)
    (apiPrefix : ApiPrefix := .default) : Except String String :=
  if isToken stream then
    pure (apiPrefix.subject s!"STREAM.{operation}.{stream}")
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

/-- The `$JS.API.STREAM.CREATE.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def create? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "CREATE" stream apiPrefix

/-- The `$JS.API.STREAM.INFO.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def info? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "INFO" stream apiPrefix

/-- The `$JS.API.STREAM.DELETE.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def delete? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "DELETE" stream apiPrefix

/-- The `$JS.API.STREAM.UPDATE.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def update? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "UPDATE" stream apiPrefix

/-- The `$JS.API.STREAM.PURGE.{stream}` subject by default, or the same route
under `apiPrefix`. -/
def purge? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "PURGE" stream apiPrefix

/-- The `$JS.API.STREAM.SNAPSHOT.{stream}` subject by default, or the same
route under `apiPrefix`.  The server takes a snapshot of the stream and
streams its chunks to the delivery subject the request names. -/
def snapshot? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "SNAPSHOT" stream apiPrefix

/-- The `$JS.API.STREAM.RESTORE.{stream}` subject by default, or the same
route under `apiPrefix`.  The server creates the stream and accepts the
restore chunks on the delivery subject its response names. -/
def restore? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  subject? "RESTORE" stream apiPrefix

/-- The account-wide `$JS.API.STREAM.LIST` subject by default, or the same
route under `apiPrefix`.  It has no stream token and cannot fail, but returns
the same `Except` shape as the stream-addressed constructors so a caller builds
every subject the same way. -/
def list? (apiPrefix : ApiPrefix := .default) : Except String String :=
  pure (apiPrefix.subject "STREAM.LIST")

/-- The account-wide `$JS.API.STREAM.NAMES` subject by default, or the same
route under `apiPrefix`.  It has no stream token and cannot fail; it returns
the same `Except` shape as the other constructors. -/
def names? (apiPrefix : ApiPrefix := .default) : Except String String :=
  pure (apiPrefix.subject "STREAM.NAMES")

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
  /-- `$JS.API.STREAM.CREATE.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- The stream configuration; its `name` is the subject's stream. -/
  config : StreamConfig
  deriving Repr, DecidableEq, BEq

namespace CreateRequest

/-- Build a create request for `stream` under `apiPrefix`, refusing a name that
is not a single subject token and a configuration naming another stream. -/
def make? (stream : String) (config : StreamConfig)
    (apiPrefix : ApiPrefix := .default) : Except String CreateRequest := do
  let subject ← StreamSubject.create? stream apiPrefix
  if config.name != stream then
    throw s!"a create request for stream {stream} carries a configuration naming {config.name}"
  pure { subject, config }

/-- The request body: the stream configuration as a JSON object. -/
def body (request : CreateRequest) : Json :=
  StreamConfig.toJson request.config

end CreateRequest

/-- A `STREAM.UPDATE` exchange: the request subject and the full configuration
the server applies.

An update is a full configuration submission, not a patch.  The body is the
complete `StreamConfig` JSON, including the modeled mirror and sources,
republish, subject transforms, direct-access flags, metadata, placement and
compression members, so a server member this layer does not model — a
description, the seal and deny flags, alternates, and other members added by
newer servers — is not sent and is not preserved by an update built here.  The
server applies the submitted configuration as the stream's configuration. -/
structure UpdateRequest where
  /-- `$JS.API.STREAM.UPDATE.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- The complete stream configuration; its `name` is the subject's stream. -/
  config : StreamConfig
  deriving Repr, DecidableEq, BEq

namespace UpdateRequest

/-- Build an update request for `stream` under `apiPrefix`, refusing a name that
is not a single subject token and a configuration naming another stream. -/
def make? (stream : String) (config : StreamConfig)
    (apiPrefix : ApiPrefix := .default) : Except String UpdateRequest := do
  let subject ← StreamSubject.update? stream apiPrefix
  if config.name != stream then
    throw s!"an update request for stream {stream} carries a configuration naming {config.name}"
  pure { subject, config }

/-- The request body: the complete stream configuration as a JSON object. -/
def body (request : UpdateRequest) : Json :=
  StreamConfig.toJson request.config

end UpdateRequest

/-- A `STREAM.INFO` exchange: the request subject and the optional request
members. -/
structure InfoRequest where
  /-- `$JS.API.STREAM.INFO.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- The optional members, or none for a request that asks for the whole
  stream description. -/
  options : Option StreamInfoRequest
  deriving Repr, DecidableEq, BEq

namespace InfoRequest

/-- Build an info request for `stream` under `apiPrefix`, refusing a name that
is not a single subject token. -/
def make? (stream : String) (options : Option StreamInfoRequest)
    (apiPrefix : ApiPrefix := .default) : Except String InfoRequest := do
  let subject ← StreamSubject.info? stream apiPrefix
  pure { subject, options }

/-- The request body: the encoded options, or the empty object when the
request carries none. -/
def body (request : InfoRequest) : Json :=
  match request.options with
  | some options => StreamInfoRequest.toJson options
  | none => emptyBody

end InfoRequest

/-- The body a `STREAM.LIST` or `STREAM.NAMES` request carries: the paging
offset and the optional subject filter, each omitted when absent.

The filter is written under the protocol's `subject` key; the field is named
`subject_filter` so it is not confused with the request's own subject. -/
private def pageBody (offset : Option Int) (subject_filter : Option String) : Json :=
  Json.mkObj <|
    (match offset with
     | some value => [("offset", Lean.toJson value)]
     | none => []) ++
    (match subject_filter with
     | some value => [("subject", Lean.toJson value)]
     | none => [])

/-- A `STREAM.LIST` exchange: the account-wide request subject, the offset this
page starts at, and the optional subject filter. -/
structure ListRequest where
  /-- `$JS.API.STREAM.LIST` by default, or under the configured API prefix. -/
  subject : String
  /-- How many matching streams to skip before this page. -/
  offset : Option Int := none
  /-- Restrict the listing to streams whose subjects collide with this filter.
  It is sent under the protocol's `subject` member. -/
  subject_filter : Option String := none
  deriving Repr, DecidableEq, BEq

namespace ListRequest

/-- Build a stream-list request under `apiPrefix`.  The subject is
account-wide, so no stream name is checked. -/
def make? (offset : Option Int) (subject_filter : Option String)
    (apiPrefix : ApiPrefix := .default) :
    Except String ListRequest := do
  let subject ← StreamSubject.list? apiPrefix
  pure { subject, offset, subject_filter }

/-- The request body: the present paging and filter members. -/
def body (request : ListRequest) : Json :=
  pageBody request.offset request.subject_filter

end ListRequest

/-- A `STREAM.NAMES` exchange: the account-wide request subject, the offset
this page starts at, and the optional subject filter. -/
structure NamesRequest where
  /-- `$JS.API.STREAM.NAMES` by default, or under the configured API prefix. -/
  subject : String
  /-- How many matching stream names to skip before this page. -/
  offset : Option Int := none
  /-- Restrict the names to streams whose subjects collide with this filter.
  It is sent under the protocol's `subject` member. -/
  subject_filter : Option String := none
  deriving Repr, DecidableEq, BEq

namespace NamesRequest

/-- Build a stream-names request under `apiPrefix`.  The subject is
account-wide, so no stream name is checked. -/
def make? (offset : Option Int) (subject_filter : Option String)
    (apiPrefix : ApiPrefix := .default) :
    Except String NamesRequest := do
  let subject ← StreamSubject.names? apiPrefix
  pure { subject, offset, subject_filter }

/-- The request body: the present paging and filter members. -/
def body (request : NamesRequest) : Json :=
  pageBody request.offset request.subject_filter

end NamesRequest

/-- A `STREAM.DELETE` exchange: the request subject and an empty body. -/
structure DeleteRequest where
  /-- `$JS.API.STREAM.DELETE.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace DeleteRequest

/-- Build a delete request for `stream` under `apiPrefix`, refusing a name that
is not a single subject token. -/
def make? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String DeleteRequest := do
  let subject ← StreamSubject.delete? stream apiPrefix
  pure { subject }

/-- The request body: an empty object. -/
def body (_request : DeleteRequest) : Json := emptyBody

end DeleteRequest

/-- A `STREAM.PURGE` exchange: the request subject and the optional sequence
bound, subject filter and retention count.

The server treats `seq` and `keep` as mutually exclusive: a request setting
both would be refused with a bad-request error, so `make?` refuses it before a
subject or body is built.  Each optional member is omitted from the body when
it is `none`, so a request with no options is the empty object the server reads
as a full purge.  The server's `filter` restricts the removal, and the `seq`
and `keep` bounds, to messages whose subjects match it. -/
structure StreamPurgeRequest where
  /-- `$JS.API.STREAM.PURGE.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- Purge messages strictly below this stream sequence. -/
  seq : Option UInt64 := none
  /-- Restrict the purge to messages whose subject matches this filter. -/
  filter : Option String := none
  /-- Retain the newest this many matching messages. -/
  keep : Option UInt64 := none
  deriving Repr, DecidableEq, BEq

namespace StreamPurgeRequest

/-- Build a purge request for `stream` under `apiPrefix`, refusing a name that
is not a single subject token and a request that sets both `seq` and `keep`. -/
def make? (stream : String) (seq : Option UInt64 := none)
    (filter : Option String := none) (keep : Option UInt64 := none)
    (apiPrefix : ApiPrefix := .default) :
    Except String StreamPurgeRequest := do
  let subject ← StreamSubject.purge? stream apiPrefix
  if seq.isSome && keep.isSome then
    throw "a stream purge request cannot set both seq and keep: \
      the server refuses a request carrying both bounds"
  pure { subject, seq, filter, keep }

/-- The request body: the present `seq`, `filter` and `keep` members, with
`seq` and `keep` as unsigned decimal numbers.

An absent member is omitted rather than written as `null`; an empty object is
the server's full purge. -/
def body (request : StreamPurgeRequest) : Json :=
  Json.mkObj <|
    (match request.seq with
     | some value => [("seq", Lean.toJson value.toNat)]
     | none => []) ++
    (match request.filter with
     | some value => [("filter", Lean.toJson value)]
     | none => []) ++
    (match request.keep with
     | some value => [("keep", Lean.toJson value.toNat)]
     | none => [])

end StreamPurgeRequest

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

A JSON `null` is an empty array.  The server encodes an uninitialized Go slice
as `null`, which is how an empty `STREAM.NAMES` response can be written even
though an empty `STREAM.LIST` response is written as `[]`.  A non-null member
that is not an array is still a typed refusal. -/
private def arrayMember (label : String) (key : String) (json : Json) :
    Except String (Array Json) := do
  let value ← member label json key
  match value with
  | .null => pure #[]
  | _ =>
    match value.getArr? with
    | .ok elements => pure elements
    | .error _ => throw s!"{label} member {key} must be an array, got {value.compress}"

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

/-- The zero state the server reports for a stream with no stored messages.
The first and last timestamps are Go's zero `time.Time` in RFC 3339 form,
`0001-01-01T00:00:00Z`. -/
def empty : StreamState :=
  { messages := 0
    bytes := 0
    first_seq := 0
    last_seq := 0
    consumer_count := 0
    first_ts := "0001-01-01T00:00:00Z"
    last_ts := "0001-01-01T00:00:00Z" }

/-- Encode the seven modeled state members as a JSON object.  Members the
server sends but this layer does not model are not written; the output
decodes back through `ofJson?` to the same state. -/
def toJson (state : StreamState) : Json :=
  Json.mkObj
    [ ("messages", Lean.toJson state.messages),
      ("bytes", Lean.toJson state.bytes),
      ("first_seq", Lean.toJson state.first_seq),
      ("last_seq", Lean.toJson state.last_seq),
      ("consumer_count", Lean.toJson state.consumer_count),
      ("first_ts", Lean.toJson state.first_ts),
      ("last_ts", Lean.toJson state.last_ts) ]

instance : ToJson StreamState := ⟨toJson⟩

instance : FromJson StreamState := ⟨ofJson?⟩

end StreamState

/-! ## Snapshot and restore exchanges -/

/-- A `STREAM.SNAPSHOT` exchange: the request subject, the delivery subject
the stream's chunks are published to, and the server's optional snapshot
preferences.

The request mirrors the server's `JSApiStreamSnapshotRequest` (nats-server
v2.15.3): `deliver_subject` is required and must be a publish subject; the
server refuses an empty, wildcard or reserved delivery destination with an
API error, while `make?` refuses a non-publish subject and leaves reserved
destinations to the server.  `no_consumers` excludes the stream's consumers
from the snapshot.  `chunk_size` is a preference the server defaults to
128 KiB and clamps to 1 KiB..1 MiB; `window_size` is a preference the server
defaults to 8 MiB and clamps to 1 KiB..32 MiB.  `jsck` is the server's "check
all message's checksums prior to snapshot" flag: v2.15.3 accepts and forwards
it, and its v2 snapshot verifies each record's checksum while reading.  Each
optional member is omitted from the body when it is `false` or `none`,
matching the server's `omitempty` JSON tags. -/
structure SnapshotRequest where
  /-- `$JS.API.STREAM.SNAPSHOT.{stream}` by default, or under the configured
  API prefix. -/
  subject : String
  /-- The subject the server streams snapshot chunks to. -/
  deliver_subject : String
  /-- Exclude the stream's consumers from the snapshot. -/
  no_consumers : Bool := false
  /-- The preferred snapshot chunk size in bytes. -/
  chunk_size : Option Nat := none
  /-- The preferred in-flight snapshot window size in bytes. -/
  window_size : Option Nat := none
  /-- Ask the server to check message checksums before the snapshot. -/
  jsck : Bool := false
  deriving Repr, DecidableEq, BEq

namespace SnapshotRequest

/-- Build a snapshot request for `stream` under `apiPrefix`, refusing a name
that is not a single subject token and a delivery subject that is not a
publish subject.  A reserved delivery destination remains the server's
refusal. -/
def make? (stream : String) (deliver_subject : String)
    (no_consumers : Bool := false) (chunk_size : Option Nat := none)
    (window_size : Option Nat := none) (jsck : Bool := false)
    (apiPrefix : ApiPrefix := .default) : Except String SnapshotRequest := do
  let subject ← StreamSubject.snapshot? stream apiPrefix
  if !isPublishSubject deliver_subject then
    throw s!"{repr deliver_subject} is not a snapshot delivery subject: \
      a delivery subject must be a publish subject with no wildcards"
  pure { subject, deliver_subject, no_consumers, chunk_size, window_size, jsck }

/-- The request body: `deliver_subject` always, and `no_consumers`, `jsck`
only when true and `chunk_size`, `window_size` only when present. -/
def body (request : SnapshotRequest) : Json :=
  Json.mkObj <|
    [("deliver_subject", Lean.toJson request.deliver_subject)] ++
    (if request.no_consumers then [("no_consumers", Lean.toJson true)] else []) ++
    (match request.chunk_size with
     | some value => [("chunk_size", Lean.toJson value)]
     | none => []) ++
    (match request.window_size with
     | some value => [("window_size", Lean.toJson value)]
     | none => []) ++
    (if request.jsck then [("jsck", Lean.toJson true)] else [])

end SnapshotRequest

/-- A `STREAM.RESTORE` exchange: the request subject, the configuration the
restored stream is created with and the state it starts from.

The request mirrors the server's `JSApiStreamRestoreRequest` (nats-server
v2.15.3): the body carries `config` and `state`.  The server requires the
request subject's stream token to match `config.name` (it fills an empty
`config.name` from the token), refuses path separators in the name and an
already existing stream with an API error, and validates the configuration
before streaming.  `make?` refuses a non-token stream name and a
configuration whose `name` is not the stream token, including an empty name. -/
structure RestoreRequest where
  /-- `$JS.API.STREAM.RESTORE.{stream}` by default, or under the configured
  API prefix. -/
  subject : String
  /-- The configuration of the stream to restore; its `name` is the subject's
  stream. -/
  config : StreamConfig
  /-- The state the restored stream starts from. -/
  state : StreamState
  deriving Repr, DecidableEq, BEq

namespace RestoreRequest

/-- Build a restore request for `stream` under `apiPrefix`, refusing a name
that is not a single subject token and a configuration whose `name` is not
the stream. -/
def make? (stream : String) (config : StreamConfig) (state : StreamState)
    (apiPrefix : ApiPrefix := .default) : Except String RestoreRequest := do
  let subject ← StreamSubject.restore? stream apiPrefix
  if config.name != stream then
    throw s!"a restore request for stream {stream} carries a configuration naming {config.name}"
  pure { subject, config, state }

/-- The request body: the configuration and starting state as a JSON object. -/
def body (request : RestoreRequest) : Json :=
  Json.mkObj
    [ ("config", StreamConfig.toJson request.config),
      ("state", StreamState.toJson request.state) ]

end RestoreRequest

/-- A stream description: the configuration the server holds, when the stream
was created, its state, and when the description was produced.

A `STREAM.INFO` success, a `STREAM.UPDATE` success and each entry of a
`STREAM.LIST` success carry these members.  A list entry has no envelope
`type`, no paging members and no `did_create`, so this record models only the
description those shapes share. -/
structure StreamInfo where
  /-- The stream's configuration. -/
  config : StreamConfig
  /-- When the stream was created. -/
  created : String
  /-- The stream's state at the time of the response. -/
  state : StreamState
  /-- When the description was produced. -/
  ts : String
  deriving Repr, DecidableEq, BEq

/-- Decode a stream description under `label`, so a caller's failure names the
shape it was reading.  Members this layer does not model are ignored. -/
private def decodeStreamInfo (label : String) (json : Json) : Except String StreamInfo := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"{label} must be a JSON object; got {json.compress}"
  let config : StreamConfig ← decodedMember label "config" json
  let created ← stringMember label "created" json
  let state : StreamState ← decodedMember label "state" json
  let ts ← stringMember label "ts" json
  pure { config, created, state, ts }

namespace StreamInfo

/-- Decode a stream description from a JSON object. -/
def ofJson? (json : Json) : Except String StreamInfo :=
  decodeStreamInfo "stream info" json

/-- Decode a stream description from a JSON document. -/
def ofJsonString? (text : String) : Except String StreamInfo :=
  Json.parse text >>= ofJson?

instance : FromJson StreamInfo := ⟨ofJson?⟩

end StreamInfo

/-- The `STREAM.UPDATE` success shape: the stream description the server
applied.  It carries no `did_create` and no paging members. -/
abbrev StreamUpdateResponse := StreamInfo

/-- A `STREAM.LIST` success: one page of stream descriptions and the paging
totals the server reported for them. -/
structure StreamListResponse where
  /-- The streams this page lists. -/
  streams : Array StreamInfo
  /-- How many matching streams exist in total. -/
  total : Int
  /-- How many matching streams this page skips. -/
  offset : Int
  /-- How many matching streams this page may list. -/
  limit : Int
  deriving Repr, DecidableEq, BEq

/-- A `STREAM.NAMES` success: one page of stream names and the paging totals
the server reported for them. -/
structure StreamNamesResponse where
  /-- The stream names this page lists. -/
  streams : Array String
  /-- How many matching stream names exist in total. -/
  total : Int
  /-- How many matching stream names this page skips. -/
  offset : Int
  /-- How many matching stream names this page may list. -/
  limit : Int
  deriving Repr, DecidableEq, BEq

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
    let info ← decodeStreamInfo "stream create response" json
    let did_create ←
      match json.getObjVal? "did_create" with
      | .ok value => asBool "stream create response" "did_create" value
      | .error _ => pure false
    pure (.ok
      { config := info.config
        created := info.created
        state := info.state
        ts := info.ts
        did_create })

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
    let info ← decodeStreamInfo "stream info response" json
    let total ← intMember "stream info response" "total" json
    let offset ← intMember "stream info response" "offset" json
    let limit ← intMember "stream info response" "limit" json
    pure (.ok
      { config := info.config
        created := info.created
        state := info.state
        ts := info.ts
        total, offset, limit })

/-- Decode a stream-info response from a JSON document. -/
def ofJsonString? (text : String) : Except String InfoResult :=
  Json.parse text >>= ofJson?

end InfoResult

/-- A stream-update response, or the API error the server reported. -/
inductive UpdateResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamUpdateResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace UpdateResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_update_response"

/-- Decode a stream-update response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the stream
description is decoded.  The update success shape carries neither `did_create`
nor paging members. -/
def ofJson? (json : Json) : Except String UpdateResult := do
  let (type, error?) ← envelope "stream update response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream update response has type {repr type}, expected {repr responseType}"
    pure (.ok (← decodeStreamInfo "stream update response" json))

/-- Decode a stream-update response from a JSON document. -/
def ofJsonString? (text : String) : Except String UpdateResult :=
  Json.parse text >>= ofJson?

end UpdateResult

/-- A stream-list response, or the API error the server reported. -/
inductive ListResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamListResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace ListResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_list_response"

/-- Decode a stream-list response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and each entry is
decoded as a stream description without a per-entry `type` or paging members.
Members this layer does not model, such as the clustered `missing` and
`offline` lists, are ignored. -/
def ofJson? (json : Json) : Except String ListResult := do
  let (type, error?) ← envelope "stream list response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream list response has type {repr type}, expected {repr responseType}"
    let elements ← arrayMember "stream list response" "streams" json
    let streams ← elements.mapM (decodeStreamInfo "stream list response entry")
    let total ← intMember "stream list response" "total" json
    let offset ← intMember "stream list response" "offset" json
    let limit ← intMember "stream list response" "limit" json
    pure (.ok { streams, total, offset, limit })

/-- Decode a stream-list response from a JSON document. -/
def ofJsonString? (text : String) : Except String ListResult :=
  Json.parse text >>= ofJson?

end ListResult

/-- A stream-names response, or the API error the server reported. -/
inductive NamesResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamNamesResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace NamesResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_names_response"

/-- Decode a stream-names response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the `streams`
member is decoded as an array of names. -/
def ofJson? (json : Json) : Except String NamesResult := do
  let (type, error?) ← envelope "stream names response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream names response has type {repr type}, expected {repr responseType}"
    let elements ← arrayMember "stream names response" "streams" json
    let streams ← elements.mapM (asString "stream names response" "streams")
    let total ← intMember "stream names response" "total" json
    let offset ← intMember "stream names response" "offset" json
    let limit ← intMember "stream names response" "limit" json
    pure (.ok { streams, total, offset, limit })

/-- Decode a stream-names response from a JSON document. -/
def ofJsonString? (text : String) : Except String NamesResult :=
  Json.parse text >>= ofJson?

end NamesResult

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

/-- The stream-purge response: the server's success flag and the number of
messages it removed.

The server reports a message count only; its purge response has no bytes
member. -/
structure StreamPurgeResponse where
  /-- Whether the server reported the purge successful. -/
  success : Bool
  /-- How many messages the server removed. -/
  purged : Nat
  deriving Repr, DecidableEq, BEq

/-- A stream-purge response, or the API error the server reported. -/
inductive PurgeResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : StreamPurgeResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace PurgeResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_purge_response"

/-- Decode a stream-purge response.

A present `error` decides the outcome whatever the `type`, `success` and
`purged` say, and its whole `ApiError` is retained.  Otherwise the `type` must
be exactly this operation's success literal, `success` must be a boolean and
`purged` a nonnegative integer; a missing or wrong-typed member is a refusal
and a member this layer does not model is ignored. -/
def ofJson? (json : Json) : Except String PurgeResult := do
  let (type, error?) ← envelope "stream purge response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream purge response has type {repr type}, expected {repr responseType}"
    let success ← boolMember "stream purge response" "success" json
    let purged ← natMember "stream purge response" "purged" json
    pure (.ok { success, purged })

/-- Decode a stream-purge response from a JSON document. -/
def ofJsonString? (text : String) : Except String PurgeResult :=
  Json.parse text >>= ofJson?

end PurgeResult

/-- The direct `STREAM.SNAPSHOT` success: the stream's configuration and its
state when the snapshot was taken.  The chunks follow on the request's
delivery subject. -/
structure SnapshotResponse where
  /-- The configuration of the snapshotted stream. -/
  config : StreamConfig
  /-- The stream's state when the snapshot was taken. -/
  state : StreamState
  deriving Repr, DecidableEq, BEq

/-- A stream-snapshot direct response, or the API error the server reported. -/
inductive SnapshotResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : SnapshotResponse)
  /-- The server refused the request or could not take the snapshot. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace SnapshotResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_snapshot_response"

/-- Decode a stream-snapshot response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and the stream's
`config` and `state` are decoded through their `FromJson` instances.  A
snapshot creation failure — including a corrupt record the server detects
before streaming — arrives in this envelope as an `ApiError`. -/
def ofJson? (json : Json) : Except String SnapshotResult := do
  let (type, error?) ← envelope "stream snapshot response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream snapshot response has type {repr type}, expected {repr responseType}"
    let config : StreamConfig ← decodedMember "stream snapshot response" "config" json
    let state : StreamState ← decodedMember "stream snapshot response" "state" json
    pure (.ok { config, state })

/-- Decode a stream-snapshot response from a JSON document. -/
def ofJsonString? (text : String) : Except String SnapshotResult :=
  Json.parse text >>= ofJson?

end SnapshotResult

/-- The direct `STREAM.RESTORE` success: the server-created subject the client
streams restore chunks to.  The server generates
`$JS.SNAPSHOT.RESTORE.<stream>.<nuid>` and subscribes on it internally. -/
structure RestoreResponse where
  /-- The subject the server listens for restore chunks on. -/
  deliver_subject : String
  deriving Repr, DecidableEq, BEq

/-- A stream-restore direct response, or the API error the server reported. -/
inductive RestoreResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : RestoreResponse)
  /-- The server refused the request or could not start the restore. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace RestoreResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_restore_response"

/-- Decode a stream-restore response.

A present `error` decides the outcome whatever the `type` says.  Otherwise the
`type` must be exactly this operation's success literal and `deliver_subject`
must be a string.  The final response after the restore chunks instead
carries the stream-create envelope, decoded by `CreateResult`. -/
def ofJson? (json : Json) : Except String RestoreResult := do
  let (type, error?) ← envelope "stream restore response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream restore response has type {repr type}, expected {repr responseType}"
    let deliver_subject ← stringMember "stream restore response" "deliver_subject" json
    pure (.ok { deliver_subject })

/-- Decode a stream-restore response from a JSON document. -/
def ofJsonString? (text : String) : Except String RestoreResult :=
  Json.parse text >>= ofJson?

end RestoreResult

end Stream
end Api
end JetStream
end Nats
