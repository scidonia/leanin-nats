/-
  The account-info exchange: the account-info request subject (by default
  `$JS.API.INFO`, or the same route under a configured `ApiPrefix`), its empty
  request body and the typed account statistics response.

  `nats-server` v2.15.3 serves the account's JetStream statistics on
  `$JS.API.INFO` (`JSApiAccountInfo = "$JS.API.INFO"` and the account-info
  handler registration in `server/jetstream_api.go`).  It has no
  `$JS.API.ACCOUNT.INFO` and no `$JS.API.ACCOUNT.LIMITS` subject: the only
  `$JS.API.ACCOUNT.*` subjects are `ACCOUNT.PURGE.*`, `ACCOUNT.STREAM.MOVE.*`
  and `ACCOUNT.STREAM.CANCEL_MOVE.*`.  Account limits are therefore reported
  by this same response's `limits` object; there is no dedicated limits
  exchange.  The request handler does not read the body, so the request sends
  the empty object.

  The success `type` is `io.nats.jetstream.api.v1.account_info_response` and
  the response carries the account's usage (`memory`, `storage`,
  `reserved_memory`, `reserved_storage`, `streams`, `consumers`), its `limits`
  and its `api` statistics.  Limits are signed integers whose `-1` value means
  unlimited, so they are kept as `Int` rather than wrapped to `Nat`;
  `max_bytes_required` is a boolean.  `domain` is omitted when empty and
  decodes to `none`.  The `api` object carries `level`, `total` and `errors`,
  and an optional `inflight` that `$JS.API.INFO` omits (`JetStreamUsage` sets
  only the first three), so an absent `inflight` decodes to `none`.  The
  server's `tiers` map is not modeled and is ignored with every other unknown
  member.

  Every response carries a `type` string.  On success the value must be the
  operation's own literal; a present `error` decides failure first whatever
  the type says, because a pre-dispatch failure can answer with the generic
  `io.nats.jetstream.api.v1.system_response` type while still being a
  legitimate failure for this operation.  The whole `ApiError` is kept rather
  than split into per-code variants; the terminal codes for this operation are
  JetStream not enabled `(503, 10039)`, cluster not available `(503, 10008)`
  and required API level `(412, 10185)` (`nats-server server/jetstream_api.go`,
  `server/errors.json`).  A missing or non-string `type`, a wrong success
  type, a missing or wrongly typed modeled member, and malformed JSON are
  typed refusals.

  The module is pure: it models the JSON on both directions and imports no
  transport.
-/
import Lean.Data.Json
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error

namespace Nats
namespace JetStream
namespace Api
namespace Account

open Lean

/-! ## Request subject -/

/-- The account-info subject `nats-server` v2.15.3 serves.

Account statistics and limits are both reported by `$JS.API.INFO`; the server
has no `$JS.API.ACCOUNT.INFO` or `$JS.API.ACCOUNT.LIMITS` subject. -/
def accountSubject : String := "$JS.API.INFO"

namespace AccountSubject

/-- The `$JS.API.INFO` subject by default, or the same route under `apiPrefix`.

It addresses the account-wide statistics and takes no name, but returns the
same `Except` shape as the stream and consumer subject constructors so a caller
builds every subject the same way. -/
def info? (apiPrefix : ApiPrefix := .default) : Except String String :=
  pure (apiPrefix.subject "INFO")

end AccountSubject

/-! ## Response decoding helpers -/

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
  let value ← member label json key
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"{label} member {key}: {message}"

/-- An optional string member: absent is `none`, a present member must be a
string. -/
private def optionalStringMember (label : String) (key : String) (json : Json) :
    Except String (Option String) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let string ← asString label key value
    pure (some string)

/-- An optional nonnegative integer member: absent is `none`, a present member
must be a nonnegative integer. -/
private def optionalNatMember (label : String) (key : String) (json : Json) :
    Except String (Option Nat) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let natural ← asNat label key value
    pure (some natural)

/-! ## Account limits and API statistics -/

/-- The account's JetStream limits.

The numeric limits are signed integers because `-1` is the server's unlimited
value; the fields are not wrapped to `Nat`.  `max_bytes_required` reports
whether the server admits a publish beyond an account limit when its bytes are
already known. -/
structure AccountLimits where
  /-- Maximum account memory, or `-1` when unlimited. -/
  max_memory : Int
  /-- Maximum account storage, or `-1` when unlimited. -/
  max_storage : Int
  /-- Maximum number of streams, or `-1` when unlimited. -/
  max_streams : Int
  /-- Maximum number of consumers, or `-1` when unlimited. -/
  max_consumers : Int
  /-- Maximum pending acknowledgements per consumer, or `-1` when unlimited. -/
  max_ack_pending : Int
  /-- Maximum bytes per stream held in memory, or `-1` when unlimited. -/
  memory_max_stream_bytes : Int
  /-- Maximum bytes per stream held in storage, or `-1` when unlimited. -/
  storage_max_stream_bytes : Int
  /-- Whether the server admits a publish beyond a limit when its bytes are
  already known. -/
  max_bytes_required : Bool
  deriving Repr, DecidableEq, BEq

namespace AccountLimits

/-- Decode account limits from a JSON object.  Every modeled limit is required
and typed; members this layer does not model are ignored. -/
def ofJson? (json : Json) : Except String AccountLimits := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"account limits must be a JSON object; got {json.compress}"
  let max_memory ← intMember "account limits" "max_memory" json
  let max_storage ← intMember "account limits" "max_storage" json
  let max_streams ← intMember "account limits" "max_streams" json
  let max_consumers ← intMember "account limits" "max_consumers" json
  let max_ack_pending ← intMember "account limits" "max_ack_pending" json
  let memory_max_stream_bytes ←
    intMember "account limits" "memory_max_stream_bytes" json
  let storage_max_stream_bytes ←
    intMember "account limits" "storage_max_stream_bytes" json
  let max_bytes_required ←
    boolMember "account limits" "max_bytes_required" json
  let limits : AccountLimits := {
    max_memory := max_memory
    max_storage := max_storage
    max_streams := max_streams
    max_consumers := max_consumers
    max_ack_pending := max_ack_pending
    memory_max_stream_bytes := memory_max_stream_bytes
    storage_max_stream_bytes := storage_max_stream_bytes
    max_bytes_required := max_bytes_required }
  pure limits

/-- Decode account limits from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountLimits :=
  Json.parse text >>= ofJson?

instance : FromJson AccountLimits := ⟨ofJson?⟩

end AccountLimits

/-- The JetStream API statistics the server reports for the account. -/
structure APIStats where
  /-- The API maturity level the server implements. -/
  level : Int
  /-- How many API requests the server has handled. -/
  total : Nat
  /-- How many API requests failed. -/
  errors : Nat
  /-- How many API requests are in flight.  `$JS.API.INFO` omits the member,
  so an absent JSON member decodes to `none`. -/
  inflight : Option Nat := none
  deriving Repr, DecidableEq, BEq

namespace APIStats

/-- Decode API statistics from a JSON object.  `level`, `total` and `errors`
are required; `inflight` is optional and must be a nonnegative integer when
present.  Members this layer does not model are ignored. -/
def ofJson? (json : Json) : Except String APIStats := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"API statistics must be a JSON object; got {json.compress}"
  let level ← intMember "API statistics" "level" json
  let total ← natMember "API statistics" "total" json
  let errors ← natMember "API statistics" "errors" json
  let inflight ← optionalNatMember "API statistics" "inflight" json
  let stats : APIStats := {
    level := level
    total := total
    errors := errors
    inflight := inflight }
  pure stats

/-- Decode API statistics from a JSON document. -/
def ofJsonString? (text : String) : Except String APIStats :=
  Json.parse text >>= ofJson?

instance : FromJson APIStats := ⟨ofJson?⟩

end APIStats

/-! ## Account statistics -/

/-- The account's JetStream usage, limits and API statistics. -/
structure AccountInfo where
  /-- Bytes the account's streams hold in memory. -/
  memory : Nat
  /-- Bytes the account's streams hold in storage. -/
  storage : Nat
  /-- Bytes reserved in memory but not yet used. -/
  reserved_memory : Nat
  /-- Bytes reserved in storage but not yet used. -/
  reserved_storage : Nat
  /-- How many streams the account holds. -/
  streams : Int
  /-- How many consumers the account holds. -/
  consumers : Int
  /-- The account's JetStream limits. -/
  limits : AccountLimits
  /-- The server's domain, when it runs in one; absent decodes to `none`. -/
  domain : Option String := none
  /-- The server's API statistics. -/
  api : APIStats
  deriving Repr, DecidableEq, BEq

/-- Decode an account-info response body under `label`, so a caller's failure
names the shape it was reading.

Every modeled member except `domain` and `api.inflight` is required; a required
member with the wrong type is refused, and a present `domain` or `inflight`
with the wrong type is refused too.  The server's `tiers` map and every other
member this layer does not model are ignored. -/
private def decodeAccountInfo (label : String) (json : Json) : Except String AccountInfo := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"{label} must be a JSON object; got {json.compress}"
  let memory ← natMember label "memory" json
  let storage ← natMember label "storage" json
  let reserved_memory ← natMember label "reserved_memory" json
  let reserved_storage ← natMember label "reserved_storage" json
  let streams ← intMember label "streams" json
  let consumers ← intMember label "consumers" json
  let limits : AccountLimits ← decodedMember label "limits" json
  let domain ← optionalStringMember label "domain" json
  let api : APIStats ← decodedMember label "api" json
  let info : AccountInfo := {
    memory := memory
    storage := storage
    reserved_memory := reserved_memory
    reserved_storage := reserved_storage
    streams := streams
    consumers := consumers
    limits := limits
    domain := domain
    api := api }
  pure info

namespace AccountInfo

/-- Decode account statistics from a JSON object. -/
def ofJson? (json : Json) : Except String AccountInfo :=
  decodeAccountInfo "account info" json

/-- Decode account statistics from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountInfo :=
  Json.parse text >>= ofJson?

instance : FromJson AccountInfo := ⟨ofJson?⟩

end AccountInfo

/-! ## Request -/

/-- An account-info exchange: the request subject and its empty body.

The subject defaults to `$JS.API.INFO`; `make?` builds one for a configured
API prefix.  The server's account-info handler does not read the request body,
so the body is the empty JSON object. -/
structure InfoRequest where
  /-- `$JS.API.INFO` by default, or under the configured API prefix. -/
  subject : String := accountSubject
  deriving Repr, DecidableEq, BEq

namespace InfoRequest

/-- Build an info request under `apiPrefix`; the default prefix addresses
`$JS.API.INFO`. -/
def make? (apiPrefix : ApiPrefix := .default) : Except String InfoRequest := do
  let subject ← AccountSubject.info? apiPrefix
  pure { subject }

/-- The request body: the empty JSON object. -/
def body (_request : InfoRequest) : Json := Json.mkObj []

end InfoRequest

/-! ## Response decoding -/

/-- A response envelope: the `type` the server stamped on it and, when the
object carries an `error` member, the decoded failure.

The `type` must be a string on every response.  Its value is returned rather
than compared here, because a pre-dispatch failure can carry the generic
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

/-- An account-info response, or the API error the server reported. -/
inductive InfoResult where
  /-- The server answered with the account statistics. -/
  | ok (info : AccountInfo)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace InfoResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.account_info_response"

/-- Decode an account-info response.

A present `error` decides the outcome whatever the `type` and statistics say,
so a failure carrying a success-shaped body is not read as a success.
Otherwise the `type` must be exactly this operation's success literal and the
body is decoded with `AccountInfo.ofJson?`; members this layer does not model,
including the server's `tiers` map, are ignored. -/
def ofJson? (json : Json) : Except String InfoResult := do
  let (type, error?) ← envelope "account info response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"account info response has type {repr type}, expected {repr responseType}"
    let info ← decodeAccountInfo "account info response" json
    pure (.ok info)

/-- Decode an account-info response from a JSON document. -/
def ofJsonString? (text : String) : Except String InfoResult :=
  Json.parse text >>= ofJson?

end InfoResult

end Account
end Api
end JetStream
end Nats
