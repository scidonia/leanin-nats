/-
  The shared typed layer for nats-server v2.15.3's system-account request/reply
  family.

  The operator plane of a NATS server answers ordinary request/reply requests
  under `$SYS.REQ.*` in the system account (`server/events.go`,
  `server/accounts.go`).  Every endpoint answers with a JSON document, most of
  them in the `ServerAPIResponse` envelope `{"server": ServerInfo, "data": …,
  "error": ApiError}` (`server/events.go`), a few with bare objects, and the
  collector endpoints with raw payload text.  This module holds the pieces the
  endpoint modules share:

  * strict JSON decoding rules: a required modeled member must be present with
    its exact type, a present optional member must have its type too (an absent
    optional member is the only thing that means "not reported", unless the
    server's Go struct emits `null`), and a member this layer does not model is
    ignored whole — including nested objects of newer servers;
  * the server identity types (`ServerID`, `ServerInfo`), the common byte
    counters (`DataStats`, `MsgBytes`) and the error envelope's error object,
    which is the JetStream `ApiError` shape (`code`, optional `err_code`,
    optional `description`);
  * the error-first `ServerAPIResponse` decoder: a present `error` member
    decides failure whatever `data` or `server` carry, and a success requires
    both the `server` and the endpoint's `data`;
  * a transport-neutral `Host` supplying one bounded request and one bounded
    collection callback, and a `Client` over it that owns subject validation,
    payload encoding, request-error mapping, the context guard and broadcast
    collection.

  The client is pure and transport-neutral: it reads no socket, clock or
  file.  A transport adapter owns the connection and the deadline; `Host` hands
  back the core's `Nats.RequestResult` for a request and the delivered
  messages for a collection.

  The system-account context is declared, not cryptographically verified: a
  `Context.account` client is refused system-only operations with
  `permissionDenied` before any exchange, while an `unspecified` client sends
  the request and classifies the server's answer.  A broadcast publishes once
  and collects every reply for the client's bounded `collectionWindowMs`;
  partial responders are a normal success, zero replies are
  `collectionTimeout`, and a single status-503 reply is `noResponders`.
-/
import Lean.Data.Json
import Nats.Request
import Nats.Headers
import Nats.Subject
import Nats.JetStream.Api.Error

namespace Nats
namespace Sys

open Lean

/-- A server-side system API error.

`nats-server` serves its system-account endpoints with the same error object
shape as the JetStream API (`server/jetstream_errors.go`): `code` is required,
`err_code` and `description` are optional.  The JetStream `ApiError` and its
strict decoder are reused unchanged, so the error envelope is read one way
across both planes. -/
abbrev ServerError := Nats.JetStream.ApiError

/-! ## Strict JSON decode helpers -/

namespace Decode

/-- Require a JSON object, naming the shape being decoded on refusal. -/
def requireObject (label : String) (json : Json) : Except String Unit :=
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"{label} must be a JSON object; got {json.compress}"

/-- A required member by its wire key. -/
def member (label : String) (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"{label} has no member {key}"

/-- A string value. -/
def asString (label : String) (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"{label} member {key} must be a string, got {value.compress}"

/-- A signed integer value. -/
def asInt (label : String) (key : String) (value : Json) : Except String Int :=
  match value.getInt? with
  | .ok integer => pure integer
  | .error _ => throw s!"{label} member {key} must be an integer, got {value.compress}"

/-- A nonnegative integer value: a negative number is refused rather than
wrapped to `Nat`. -/
def asNat (label : String) (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ => throw s!"{label} member {key} must be a nonnegative integer, got {value.compress}"

/-- A boolean value. -/
def asBool (label : String) (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ => throw s!"{label} member {key} must be a boolean, got {value.compress}"

/-- An array value: a JSON `null` is not an array here, because the servers'
  modelled slices are omitted rather than emitted as `null`. -/
def asArray (label : String) (key : String) (value : Json) : Except String (Array Json) :=
  match value.getArr? with
  | .ok elements => pure elements
  | .error _ => throw s!"{label} member {key} must be an array, got {value.compress}"

/-- A value decoded by its type's `FromJson` instance. -/
def asDecoded [FromJson α] (label : String) (key : String) (value : Json) :
    Except String α :=
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"{label} member {key}: {message}"

/-- A required string member. -/
def stringMember (label : String) (key : String) (json : Json) : Except String String := do
  asString label key (← member label json key)

/-- A required signed integer member. -/
def intMember (label : String) (key : String) (json : Json) : Except String Int := do
  asInt label key (← member label json key)

/-- A required nonnegative integer member. -/
def natMember (label : String) (key : String) (json : Json) : Except String Nat := do
  asNat label key (← member label json key)

/-- A required boolean member. -/
def boolMember (label : String) (key : String) (json : Json) : Except String Bool := do
  asBool label key (← member label json key)

/-- A required array member, left as its elements for the caller to decode. -/
def arrayMember (label : String) (key : String) (json : Json) :
    Except String (Array Json) := do
  asArray label key (← member label json key)

/-- A required member decoded by its type's `FromJson` instance. -/
def decodedMember [FromJson α] (label : String) (key : String) (json : Json) :
    Except String α := do
  asDecoded label key (← member label json key)

/-- A required array member whose elements are decoded by their type's
`FromJson` instance. -/
def decodedArrayMember [FromJson α] (label : String) (key : String) (json : Json) :
    Except String (Array α) := do
  let elements ← arrayMember label key json
  elements.mapM fun element => asDecoded label key element

/-- An optional string member: an absent key is `none`, and a present value
must be a string. -/
def optionalStringMember (label : String) (key : String) (json : Json) :
    Except String (Option String) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let string ← asString label key value
    pure (some string)

/-- An optional signed integer member: an absent key is `none`, and a present
value must be an integer. -/
def optionalIntMember (label : String) (key : String) (json : Json) :
    Except String (Option Int) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let integer ← asInt label key value
    pure (some integer)

/-- An optional nonnegative integer member: an absent key is `none`, and a
present value must be a nonnegative integer. -/
def optionalNatMember (label : String) (key : String) (json : Json) :
    Except String (Option Nat) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let natural ← asNat label key value
    pure (some natural)

/-- An optional boolean member: an absent key is `none`, and a present value
must be a boolean. -/
def optionalBoolMember (label : String) (key : String) (json : Json) :
    Except String (Option Bool) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let boolean ← asBool label key value
    pure (some boolean)

/-- An optional member decoded by its type's `FromJson` instance: an absent key
is `none`, and a present value is decoded strictly (a present `null` is
refused). -/
def optionalDecodedMember [FromJson α] (label : String) (key : String) (json : Json) :
    Except String (Option α) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let decoded ← asDecoded label key value
    pure (some decoded)

/-- An optional array member: an absent key is `none`, and a present value must
be an array (a present `null` is refused). -/
def optionalArrayMember (label : String) (key : String) (json : Json) :
    Except String (Option (Array Json)) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let elements ← asArray label key value
    pure (some elements)

/-- An optional array member whose elements are decoded by their type's
`FromJson` instance. -/
def optionalDecodedArrayMember [FromJson α] (label : String) (key : String)
    (json : Json) : Except String (Option (Array α)) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let elements ← asArray label key value
    let decoded ← elements.mapM fun element => asDecoded label key element
    pure (some decoded)

/-- An optional array-of-strings member: absent is `none`, and a present value
must be an array of strings. -/
def optionalStringArrayMember (label : String) (key : String) (json : Json) :
    Except String (Option (Array String)) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    let elements ← asArray label key value
    let strings ← elements.mapM fun element =>
      match element.getStr? with
      | .ok string => pure string
      | .error _ =>
        throw s!"{label} member {key} elements must be strings, got {element.compress}"
    pure (some strings)

/-- An optional object member whose values are strings, in deterministic key
order: absent is `none`, and a present value must be a JSON object with string
values. -/
def optionalStringMapMember (label : String) (key : String) (json : Json) :
    Except String (Option (List (String × String))) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getObj? with
    | .error _ =>
      throw s!"{label} member {key} must be a JSON object, got {value.compress}"
    | .ok object =>
      let pairs ← object.toList.mapM fun (name, entry) =>
        match entry.getStr? with
        | .ok text => pure (name, text)
        | .error _ =>
          throw s!"{label} member {key} value for {name} must be a string, \
            got {entry.compress}"
      pure (some pairs)

/-- An optional object member whose values are booleans, in deterministic key
order: absent is `none`, and a present value must be a JSON object with boolean
values. -/
def optionalBoolMapMember (label : String) (key : String) (json : Json) :
    Except String (Option (List (String × Bool))) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getObj? with
    | .error _ =>
      throw s!"{label} member {key} must be a JSON object, got {value.compress}"
    | .ok object =>
      let pairs ← object.toList.mapM fun (name, entry) =>
        match entry.getBool? with
        | .ok flag => pure (name, flag)
        | .error _ =>
          throw s!"{label} member {key} value for {name} must be a boolean, \
            got {entry.compress}"
      pure (some pairs)

end Decode

open Decode

/-! ## Server identity and byte counters -/

/-- The bare `IDZ` reply: a server's name, host and id.

`$SYS.REQ.SERVER.<id>.IDZ` and the broadcast `IDZ` answer this object to any
request body, without a `ServerAPIResponse` envelope (`server/events.go`). -/
structure ServerID where
  /-- The server's configured name. -/
  name : String
  /-- The server's advertised host. -/
  host : String
  /-- The server's unique identity. -/
  id : String
  deriving Repr, DecidableEq, BEq

namespace ServerID

/-- Decode a `ServerID` from a JSON object.  `name`, `host` and `id` are all
required strings; members this layer does not model are ignored. -/
def ofJson? (json : Json) : Except String ServerID := do
  requireObject "server id" json
  let name ← stringMember "server id" "name" json
  let host ← stringMember "server id" "host" json
  let id ← stringMember "server id" "id" json
  pure { name := name, host := host, id := id }

/-- Decode a `ServerID` from a JSON document. -/
def ofJsonString? (text : String) : Except String ServerID :=
  Json.parse text >>= ofJson?

instance : FromJson ServerID := ⟨ofJson?⟩

end ServerID

/-- The `ServerInfo` object every server reply identifies its answering server
with (`server/events.go`).

The required members are `name`, `host`, `id`, `ver`, `jetstream`, `flags`,
`seq` and `time`; `cluster`, `domain`, `tags`, `metadata` and `feature_flags`
are omitted when unset and decode to `none` or empty.  `flags` is the server's
feature bitmask (`JetStreamEnabled=1`, `BinaryStreamSnapshot=2`, `AccountNRG=4`)
and `time` stays the RFC 3339 text the server sent.  Members this layer does not
model are ignored. -/
structure ServerInfo where
  /-- The server's configured name. -/
  name : String
  /-- The server's advertised host. -/
  host : String
  /-- The server's unique identity. -/
  id : String
  /-- The server's version string. -/
  ver : String
  /-- Whether JetStream is enabled on this server. -/
  jetstream : Bool
  /-- The server's feature flag bitmask. -/
  flags : Nat
  /-- The server's sequence number. -/
  seq : Nat
  /-- The server's time, as the RFC 3339 string it sent. -/
  time : String
  /-- The cluster the server belongs to, when it is clustered. -/
  cluster : Option String := none
  /-- The JetStream domain, when one is configured. -/
  domain : Option String := none
  /-- The server's tags. -/
  tags : Array String := #[]
  /-- The server's metadata, in deterministic key order. -/
  metadata : List (String × String) := []
  /-- The server's feature flags by name, in deterministic key order. -/
  feature_flags : List (String × Bool) := []
  deriving Repr, DecidableEq, BEq

namespace ServerInfo

/-- Decode a `ServerInfo` from a JSON object.

Every required member is required and typed; a present optional member is typed
too, while its absence is `none` or empty.  Unknown members are ignored. -/
def ofJson? (json : Json) : Except String ServerInfo := do
  requireObject "server info" json
  let name ← stringMember "server info" "name" json
  let host ← stringMember "server info" "host" json
  let id ← stringMember "server info" "id" json
  let ver ← stringMember "server info" "ver" json
  let jetstream ← boolMember "server info" "jetstream" json
  let flags ← natMember "server info" "flags" json
  let seq ← natMember "server info" "seq" json
  let time ← stringMember "server info" "time" json
  let cluster ← optionalStringMember "server info" "cluster" json
  let domain ← optionalStringMember "server info" "domain" json
  let tags? ← optionalStringArrayMember "server info" "tags" json
  let metadata? ← optionalStringMapMember "server info" "metadata" json
  let featureFlags? ← optionalBoolMapMember "server info" "feature_flags" json
  let tags := tags?.getD #[]
  let metadata := metadata?.getD []
  let feature_flags := featureFlags?.getD []
  pure
    { name := name
      host := host
      id := id
      ver := ver
      jetstream := jetstream
      flags := flags
      seq := seq
      time := time
      cluster := cluster
      domain := domain
      tags := tags
      metadata := metadata
      feature_flags := feature_flags }

/-- Decode a `ServerInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String ServerInfo :=
  Json.parse text >>= ofJson?

instance : FromJson ServerInfo := ⟨ofJson?⟩

end ServerInfo

/-- A message/byte counter pair, as the per-route, per-gateway and per-leaf
breakdowns of `DataStats` carry it (`server/events.go`). -/
structure MsgBytes where
  /-- The number of messages. -/
  msgs : Int
  /-- The number of payload bytes. -/
  bytes : Int
  deriving Repr, DecidableEq, BEq

namespace MsgBytes

/-- Decode `MsgBytes` from a JSON object; `msgs` and `bytes` are required
signed integers and unknown members are ignored. -/
def ofJson? (json : Json) : Except String MsgBytes := do
  requireObject "msg bytes" json
  let msgs ← intMember "msg bytes" "msgs" json
  let bytes ← intMember "msg bytes" "bytes" json
  pure { msgs := msgs, bytes := bytes }

/-- Decode `MsgBytes` from a JSON document. -/
def ofJsonString? (text : String) : Except String MsgBytes :=
  Json.parse text >>= ofJson?

instance : FromJson MsgBytes := ⟨ofJson?⟩

end MsgBytes

/-- Sent or received message and byte counts, with optional per-gateway,
per-route and per-leaf breakdowns (`server/events.go`).

The required `msgs` and `bytes` are signed integers.  `gateways`, `routes` and
`leafs` are omitted when absent and decode to `none`; a present one must be a
`MsgBytes` object. -/
structure DataStats where
  /-- The number of messages. -/
  msgs : Int
  /-- The number of payload bytes. -/
  bytes : Int
  /-- The gateway breakdown, when reported. -/
  gateways : Option MsgBytes := none
  /-- The route breakdown, when reported. -/
  routes : Option MsgBytes := none
  /-- The leaf-node breakdown, when reported. -/
  leafs : Option MsgBytes := none
  deriving Repr, DecidableEq, BEq

namespace DataStats

/-- Decode `DataStats` from a JSON object; `msgs` and `bytes` are required
signed integers, and a present breakdown must be a `MsgBytes` object.
Unknown members are ignored. -/
def ofJson? (json : Json) : Except String DataStats := do
  requireObject "data stats" json
  let msgs ← intMember "data stats" "msgs" json
  let bytes ← intMember "data stats" "bytes" json
  let gateways ← optionalDecodedMember "data stats" "gateways" json
  let routes ← optionalDecodedMember "data stats" "routes" json
  let leafs ← optionalDecodedMember "data stats" "leafs" json
  pure
    { msgs := msgs
      bytes := bytes
      gateways := gateways
      routes := routes
      leafs := leafs }

/-- Decode `DataStats` from a JSON document. -/
def ofJsonString? (text : String) : Except String DataStats :=
  Json.parse text >>= ofJson?

instance : FromJson DataStats := ⟨ofJson?⟩

end DataStats

/-! ## Errors, context, exchanges and the client -/

/-- Why a system-plane operation produced no result.

The cases stay distinct so a caller can tell a refused input from a refused
context, a transport failure, the core's settled request failures, a broadcast
that collected nothing, a server refusal and an undecodable reply.
`collectionTimeout` carries the bounded collection window the broadcast waited
for; `closed` keeps the close cause (`none` for a clean close). -/
inductive Error (transportError : Type) where
  /-- An input, subject component or subject could not be made into a checked
  request. -/
  | invalidRequest (message : String)
  /-- A system-only operation was refused by the declared client context. -/
  | permissionDenied (message : String)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- Status 503: no subscriber answered the request. -/
  | noResponders
  /-- The request's deadline elapsed without an answer. -/
  | timeout
  /-- A broadcast collected no reply within its bounded window. -/
  | collectionTimeout (windowMs : Nat)
  /-- The client closed before an answer arrived: `none` for a clean close,
  `some cause` when the end carried one. -/
  | closed (cause : Option String)
  /-- The server refused the request in its error envelope. -/
  | serverError (error : ServerError)
  /-- A reply was not, or did not decode as, the expected shape. -/
  | malformed (message : String)
  deriving Repr, BEq, DecidableEq

namespace Error

/-- The client error a core request failure maps to: a deadline stays
`timeout`, a status 503 stays `noResponders`, and a close keeps its cause. -/
def ofRequestError {transportError : Type} : Nats.RequestError → Error transportError
  | .timeout => .timeout
  | .noResponders => .noResponders
  | .closed cause => .closed cause

end Error

/-- What the host knows about the account its connection was configured for.

The host can assert the account name but cannot cryptographically verify the
server's classification of it, so the server's answer stays authoritative:
`systemAccount` proceeds on system-only operations, `account` is refused for
them before any exchange, and `unspecified` sends the request and classifies
whatever the server answers.  Account-imported subjects (`$SYS.REQ.USER.INFO`,
`$SYS.REQ.ACCOUNT.PING.*`) are allowed from every context. -/
inductive Context where
  /-- The connection was configured for the system account. -/
  | systemAccount (account : String)
  /-- The connection was configured for a non-system account. -/
  | account (account : String)
  /-- The host did not declare the connection's account. -/
  | unspecified
  deriving Repr, DecidableEq, BEq

namespace Context

/-- Whether the context may send a system-account-only operation.

An `account` context is refused; `systemAccount` and `unspecified` proceed.
The refusal message names the declared account. -/
def requireSystem (context : Context) : Except String Unit :=
  match context with
  | Context.account accountName =>
    .error s!"a system-account request is refused for account context {repr accountName}"
  | Context.systemAccount _ => .ok ()
  | Context.unspecified => .ok ()

end Context

/-- One bounded request/reply exchange a client hands to its transport host.

`subject` is the request subject, `payload` the request body bytes, and
`timeoutMs` the deadline the host applies to the whole exchange. -/
structure Exchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body bytes. -/
  payload : ByteArray
  /-- How long the host may wait for the answer, in milliseconds. -/
  timeoutMs : Nat := 5000

/-- One bounded broadcast collection a client hands to its transport host.

`subject` is published once with a reply inbox, and the host collects every
message delivered to the inbox up to `timeoutMs` — the collection window.  With
`stopOnEmpty := false` the host collects all delivered replies until the
deadline; with `stopOnEmpty := true` it stops at the first empty-payload
message, returning what it received including that terminator, or at the
deadline. -/
structure CollectExchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body bytes. -/
  payload : ByteArray
  /-- The collection window or deadline, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- Whether an empty-payload reply ends the collection. -/
  stopOnEmpty : Bool := false

/-- The transport a system-plane client runs over.

The two callbacks perform one bounded request/reply exchange and one bounded
broadcast collection, returning either the transport's own error or the core's
settled result.  Keeping the transport error a type parameter lets the client
report it unchanged in every outcome without importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)
  /-- Collect the replies to one broadcast request. -/
  collect : CollectExchange → IO (Except transportError (Array Nats.Msg))

/-- A system-plane client: the host it runs over, its request deadline, its
bounded broadcast collection window and its declared account context.

`timeoutMs` is the deadline every single request carries and
`collectionWindowMs` is both the collection window a broadcast passes to the
host and the value its `collectionTimeout` error reports.  `context` is
`.unspecified` by default; a host that knows the account its connection was
configured for sets it so system-only operations can refuse a non-system
context before any exchange. -/
structure Client (transportError : Type) where
  /-- The transport that performs exchanges and collections. -/
  host : Host transportError
  /-- The deadline every single request carries, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The bounded collection window broadcasts use, in milliseconds. -/
  collectionWindowMs : Nat := 1000
  /-- The account context the host declared. -/
  context : Context := .unspecified

/-- One decoded reply of a broadcast: the answering server's id and the
endpoint's decoded response. -/
structure Responder (α : Type) where
  /-- The answering server's `id` from its reply. -/
  serverId : String
  /-- The endpoint's decoded response. -/
  response : α
  deriving Repr, DecidableEq, BEq

/-! ## Server reply envelopes -/

/-- The decoded outcome of a `ServerAPIResponse` envelope: success carries the
answering server's info and the endpoint's decoded `data`; a server refusal
carries the error object. -/
inductive ServerEnvelope (α : Type) where
  /-- The server answered with its success shape. -/
  | ok (server : ServerInfo) (data : α)
  /-- The server refused the request or could not carry it out. -/
  | serverError (error : ServerError)
  deriving Repr, DecidableEq, BEq

/-- Classify a `ServerAPIResponse` error-first.

A present `error` member is decoded strictly as a `ServerError` and decides the
outcome whatever else the object carries: `server` and `data` are not read in
that case.  Without an `error` member the `server` member is required and
decoded as a `ServerInfo`, and the caller reads the success shape's own
members. -/
def decodeEnvelopeErrorFirst (label : String) (json : Json) :
    Except String (Except ServerError ServerInfo) := do
  requireObject label json
  match json.getObjVal? "error" with
  | .ok errorJson =>
    match Nats.JetStream.ApiError.ofJson? errorJson with
    | .ok error => pure (.error error)
    | .error message => throw s!"{label} member error: {message}"
  | .error _ => pure (.ok (← decodedMember label "server" json))

/-- Decode a `ServerAPIResponse` envelope with its required `data` member.

A present `error` decides failure first with the whole `ServerError`; a
success requires both `server` and `data`, and decodes `data` with `decodeData`.
A missing or wrongly typed `server` or `data`, a malformed error member and a
malformed JSON document are refused.  Unknown members are ignored. -/
def decodeEnvelope (label : String) (decodeData : Json → Except String α)
    (json : Json) : Except String (ServerEnvelope α) := do
  match ← decodeEnvelopeErrorFirst label json with
  | .error error => pure (.serverError error)
  | .ok server =>
    match json.getObjVal? "data" with
    | .error _ => throw s!"{label} has no member data"
    | .ok dataJson =>
      match decodeData dataJson with
      | .ok data => pure (.ok server data)
      | .error message => throw s!"{label} member data: {message}"

/-- Decode one enveloped broadcast reply into its responder: the envelope's
`server` names the responder and its required `data` is decoded by
`decodeData`.

`broadcastRaw` reads a reply's `error` member before calling a decoder, so a
valid enveloped success is the only document that reaches this decoder. -/
def decodeResponder? (label : String) (decodeData : Json → Except String α)
    (json : Json) : Except String (Responder α) := do
  match ← decodeEnvelope label decodeData json with
  | .ok server data => pure { serverId := server.id, response := data }
  | .serverError error =>
    throw s!"{label} carries a server error: code {error.code}"

/-! ## Subject and payload helpers -/

/-- Validate one subject component for a system request subject.

An empty value, a value carrying a period or whitespace, and either wildcard
would change the subject's token count or meaning, so it is refused with the
component named; a valid token is returned unchanged. -/
def requireToken (label value : String) : Except String String :=
  if Nats.isToken value then
    pure value
  else
    throw s!"{value} is not a {label}: a {label} is a single nonempty subject token"

/-- Encode a JSON document as request payload bytes, with the compressed form
the server-facing request builders use. -/
def encodeJson (json : Json) : ByteArray := json.compress.toUTF8

/-- Refuse a subject that cannot be published on: an empty subject, a subject
with an empty token, or a subject carrying a wildcard. -/
private def checkSubject (subject : String) : Except String Unit :=
  if Nats.isPublishSubject subject then
    pure ()
  else
    throw s!"{subject} is not a publish subject: \
      a subject is one or more '.'-separated nonempty tokens with no wildcards"

/-! ## Request and broadcast plumbing -/

namespace Client

/-- Refuse a system-only operation from a client whose declared context is a
non-system account, before any exchange. -/
def requireSystem (client : Client transportError) : Except (Error transportError) Unit :=
  match client.context.requireSystem with
  | .ok () => .ok ()
  | .error message => .error (.permissionDenied message)

/-- Perform one request through the client's host.

The subject must be publishable, checked before the host sees anything.  The
host's transport error and the core's request error stay distinct: a socket
failure is `.transport`, while a deadline, a no-responders answer and a close
keep their own `.timeout`, `.noResponders` and `.closed` cases.  This helper
does not apply the context guard, because account-imported subjects are
allowed from any account context; a system-only operation calls
`Client.requireSystem` first. -/
def requestRaw (client : Client transportError) (subject : String)
    (payload : ByteArray) : IO (Except (Error transportError) Nats.Msg) := do
  match checkSubject subject with
  | .error message => return .error (.invalidRequest message)
  | .ok () => pure ()
  match ← client.host.request
      { subject := subject, payload := payload, timeoutMs := client.timeoutMs } with
  | .error error => return .error (.transport error)
  | .ok (.error error) => return .error (Error.ofRequestError error)
  | .ok (.ok message) => return .ok message

/-- Perform one request whose body is a JSON document and parse its reply as
JSON.

The body is encoded with `encodeJson`.  The subject, transport and
request-error mapping are `requestRaw`'s; a reply that is not UTF-8 text or not
JSON is `.malformed`.  The reply's envelope is classified by `decodeEnvelope`
rather than here, because a bare reply has no envelope while an error reply
does. -/
def requestJson (client : Client transportError) (label subject : String)
    (body : Json) : IO (Except (Error transportError) Json) := do
  match ← requestRaw client subject (encodeJson body) with
  | .error error => return .error error
  | .ok message =>
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      return .error (.malformed
        s!"{label} is not UTF-8 text: {message.payload.size} bytes")
    | some text =>
      match Json.parse text with
      | .error message => return .error (.malformed message)
      | .ok json => return .ok json

/-- Whether a reply is the server's status-503 no-responders answer. -/
private def isNoRespondersMessage (message : Nats.Msg) : Bool :=
  match message.headers with
  | some block => Nats.Headers.isNoResponders block
  | none => false

/-- The responder id a reply document names, when it can be read without
decoding the whole reply: a `server.id` (an envelope or a server stats reply)
or a bare top-level `id` (`ServerID`). -/
private def replyServerId? (json : Json) : Option String :=
  match json.getObjVal? "server" with
  | .ok server =>
    match server.getObjVal? "id" with
    | .ok id => id.getStr?.toOption
    | .error _ => none
  | .error _ =>
    match json.getObjVal? "id" with
    | .ok id => id.getStr?.toOption
    | .error _ => none

/-- How a reply is named in a failure message: by its responder's server id
when the document carries one, otherwise by its position in the collection. -/
private def replyName (label : String) (index : Nat) (json? : Option Json) : String :=
  match json? with
  | some json =>
    match replyServerId? json with
    | some id => s!"{label} reply from server {id}"
    | none => s!"{label} reply {index}"
  | none => s!"{label} reply {index}"

/-- Decode one broadcast reply.

A reply that is not UTF-8 text or not a JSON object is `.malformed` naming its
position.  A present `error` member is decoded strictly and decides failure
before any data is read; a malformed error member is `.malformed`.  Otherwise
`decode` turns the document into the responder, and a decode refusal is
`.malformed` naming the responder. -/
private def decodeReply {transportError α : Type} (label : String) (index : Nat)
    (decode : Json → Except String (Responder α)) (message : Nats.Msg) :
    Except (Error transportError) (Responder α) :=
  match String.fromUTF8? message.payload.toByteArray with
  | none =>
    .error (.malformed
      s!"{label} reply {index} is not UTF-8 text: {message.payload.size} bytes")
  | some text =>
    match Json.parse text with
    | .error parseError =>
      .error (.malformed s!"{label} reply {index} is not JSON: {parseError}")
    | .ok json =>
      match json.getObj? with
      | .error _ =>
        .error (.malformed
          s!"{label} reply {index} must be a JSON object; got {json.compress}")
      | .ok _ =>
        match json.getObjVal? "error" with
        | .ok errorJson =>
          match Nats.JetStream.ApiError.ofJson? errorJson with
          | .error message =>
            .error (.malformed
              s!"{replyName label index (some json)} error: {message}")
          | .ok error => .error (.serverError error)
        | .error _ =>
          match decode json with
          | .error message =>
            .error (.malformed s!"{replyName label index (some json)}: {message}")
          | .ok responder => .ok responder

/-- Decode a list of replies in delivery order, failing on the first one that
does not decode. -/
private def decodeReplies {transportError α : Type} (label : String)
    (decode : Json → Except String (Responder α)) :
    List Nats.Msg → Nat → Except (Error transportError) (List (Responder α))
  | [], _ => .ok []
  | message :: rest, index =>
    match decodeReply label index decode message with
    | .error error => .error error
    | .ok responder =>
      match decodeReplies label decode rest (index + 1) with
      | .error error => .error error
      | .ok tail => .ok (responder :: tail)

/-- Collect one broadcast's replies and decode every reply through `decode`.

The client's declared account context is checked first (`.account` is
`permissionDenied` before the host sees anything), then the subject must be
publishable (`.invalidRequest`).  The host collects with the client's
`collectionWindowMs` and `stopOnEmpty := false`; a transport failure is
`.transport`, zero replies is `.collectionTimeout` carrying the window, and a
single status-503 no-responders reply is `.noResponders`.  Otherwise every
reply is decoded: a present `error` member is `.serverError`, and any
malformed reply is `.malformed` naming its responder or position.  Partial
responders are a normal success and arrive in delivery order. -/
def broadcastRaw (client : Client transportError) (label : String) (subject : String)
    (payload : ByteArray) (decode : Json → Except String (Responder α)) :
    IO (Except (Error transportError) (Array (Responder α))) := do
  match client.requireSystem with
  | .error error => return .error error
  | .ok () => pure ()
  match checkSubject subject with
  | .error message => return .error (.invalidRequest message)
  | .ok () => pure ()
  match ← client.host.collect
      { subject := subject, payload := payload,
        timeoutMs := client.collectionWindowMs, stopOnEmpty := false } with
  | .error error => return .error (.transport error)
  | .ok messages =>
    if messages.size == 0 then
      return .error (.collectionTimeout client.collectionWindowMs)
    else if messages.size == 1 && isNoRespondersMessage messages[0]! then
      return .error .noResponders
    else
      match decodeReplies label decode messages.toList 0 with
      | .error error => return .error error
      | .ok responders => return .ok responders.toArray

/-- Collect one broadcast whose body is a JSON document, encoded with
`encodeJson`, and decode every reply through `decode`.

The collection, context guard, subject check and failure classification are
`broadcastRaw`'s; this wrapper encodes the JSON body and passes it as the
request payload. -/
def broadcast (client : Client transportError) (label : String) (subject : String)
    (body : Json) (decode : Json → Except String (Responder α)) :
    IO (Except (Error transportError) (Array (Responder α))) :=
  broadcastRaw client label subject (encodeJson body) decode

end Client

end Sys
end Nats
