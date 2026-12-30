/-
  The account monitoring endpoints of nats-server v2.15.3's system-account
  request/reply family.

  Each account monitoring endpoint is registered by the server on the
  wildcard subject `$SYS.REQ.ACCOUNT.*.<ENDPOINT>` for `INFO`, `SUBSZ`,
  `CONNZ`, `LEAFZ`, `JSZ` and `STATZ` (`server/events.go`), and the handler
  extracts the account name from the subject's third token.  The account name
  is therefore one subject token: a value carrying a period, whitespace or a
  wildcard would address another subject or fail to route, so a subject builder
  refuses it before any exchange.

  Three account-wide subjects sit beside the direct endpoints:

  * `$SYS.REQ.ACCOUNT.PING.STATZ` returns every account with a local
    connection or leaf, or every account with `include_unused` set.  The
    system account has its own handler on this subject; every other account
    has a service import mapping it to `$SYS.REQ.ACCOUNT.<account>.STATZ`, so a
    non-system caller receives only its own account's statistics.
  * `$SYS.REQ.ACCOUNT.PING.CONNZ` is a service import in every non-system
    account mapping it to `$SYS.REQ.ACCOUNT.<account>.CONNZ`.  A system-account
    caller instead matches the direct wildcard handler with account `PING`,
    which looks up an account named `PING` and answers an empty `Connz` when
    there is none.
  * `$SYS.REQ.ACCOUNT.NSUBS` takes `{"acc":…,"subject":…}` and answers a bare
    JSON integer: the local subscription count for the account, subject and
    optional queue filter.  The handler replies only when the account exists
    and has local or leaf connections; otherwise a request gets no reply and
    settles as the client's typed timeout.

  Most direct endpoints reuse the server monitoring module's models: `INFO`
  answers an `AccountInfo`, `SUBSZ` a `Subsz`, `CONNZ` a `Connz`, `LEAFZ` a
  `Leafz`, and the endpoints' option bodies are `EventFilterOptions`,
  `SubszOptions`, `ConnzOptions`, `LeafzOptions` and `JSzOptions`.  The server
  handlers force `SubszOptions.Subscriptions := true` and
  `SubszOptions.Account := account`, `ConnzOptions.Account := account`,
  `LeafzOptions.Account := account` and `JSzOptions.Account := account` before
  answering.  `<account>.JSZ` answers an `AccountDetail` (the account's
  JetStream detail) rather than a `JSInfo`, and `<account>.STATZ` answers an
  `AccountStatz` whose `account_statz` array is empty when the account has no
  local connection or leaf and `include_unused` is false; the server then
  skips the reply and the request settles as `.timeout`.

  Every helper is a system-account operation except the two account-imported
  `PING` helpers: a client whose declared context is a non-system account is
  refused with `permissionDenied` before any exchange on the direct helpers and
  on `NSUBS`, while `accountPingStatz` and `accountPingConnz` are allowed from
  every context.  The `PING` helpers broadcast once and collect every reply
  for the client's bounded collection window; partial responders are a normal
  success, zero replies are `.collectionTimeout` and a single status-503 reply
  is `.noResponders`.
-/
import Lean.Data.Json
import Nats.JetStream.Api.Error
import Nats.Sys.Common
import Nats.Sys.Server.Monitor

namespace Nats
namespace Sys
namespace Account

open Lean
open Nats.Sys.Decode
open Nats.Sys.Server (EventFilterOptions SubszOptions ConnzOptions LeafzOptions
  JSzOptions Connz Subsz Leafz AccountInfo)

/-! ## Small JSON construction helpers -/

/-- The members of a JSON object, or none when it is not an object. -/
private def jsonPairs (json : Json) : List (String × Json) :=
  match json.getObj? with
  | .ok map => map.toList
  | .error _ => []

/-- Merge two JSON objects, the second's members following the first's. -/
private def mergeObjects (first second : Json) : Json :=
  Json.mkObj (jsonPairs first ++ jsonPairs second)

/-- A boolean member for a request body, written only when true. -/
private def boolField (key : String) (value : Bool) : List (String × Json) :=
  if value then [(key, Lean.toJson true)] else []

/-! ## Endpoint names and subjects -/

/-- The account monitoring endpoints `nats-server` v2.15.3 registers under
`$SYS.REQ.ACCOUNT.<account>.<name>` (`server/events.go`). -/
inductive AccountEndpoint where
  /-- `INFO`: the account's `AccountInfo`. -/
  | info
  /-- `SUBSZ`: the account's `Subsz` with the subscription list forced on. -/
  | subsz
  /-- `CONNZ`: the account's `Connz`. -/
  | connz
  /-- `LEAFZ`: the account's `Leafz`. -/
  | leafz
  /-- `JSZ`: the account's JetStream `AccountDetail`. -/
  | jsz
  /-- `STATZ`: the account's `AccountStatz`. -/
  | statz
  deriving Repr, DecidableEq, BEq

namespace AccountEndpoint

/-- The endpoint's wire-format name, as it appears in the subject. -/
def wire : AccountEndpoint → String
  | .info => "INFO"
  | .subsz => "SUBSZ"
  | .connz => "CONNZ"
  | .leafz => "LEAFZ"
  | .jsz => "JSZ"
  | .statz => "STATZ"

/-- The endpoint for a wire-format name, when it is one of the endpoints this
layer models. -/
def ofWire? : String → Option AccountEndpoint
  | "INFO" => some .info
  | "SUBSZ" => some .subsz
  | "CONNZ" => some .connz
  | "LEAFZ" => some .leafz
  | "JSZ" => some .jsz
  | "STATZ" => some .statz
  | _ => none

/-- Every account monitoring endpoint, in the server's table order. -/
def all : List AccountEndpoint :=
  [.info, .subsz, .connz, .leafz, .jsz, .statz]

end AccountEndpoint

/-- The direct subject `$SYS.REQ.ACCOUNT.<account>.<ENDPOINT>`.

The account name must be one subject token: the server's handlers subscribe on
`$SYS.REQ.ACCOUNT.*.<ENDPOINT>` and read the account from the subject, so an
empty value, a dotted value, whitespace or a wildcard would address another
account or fail to route and is refused before a subject is built.

The server's direct `STATZ` handler skips the account token `PING`, because
`$SYS.REQ.ACCOUNT.PING.STATZ` is the dedicated account-wide broadcast subject
answered by another handler. -/
def targetedSubject? (account : String) (endpoint : AccountEndpoint) :
    Except String String := do
  let token ← requireToken "account" account
  pure s!"$SYS.REQ.ACCOUNT.{token}.{endpoint.wire}"

/-- The account-wide `STATZ` subject `$SYS.REQ.ACCOUNT.PING.STATZ`.

In the system account it returns every account with a local connection or leaf
(or every account with `include_unused`); in every non-system account a service
import maps it to `$SYS.REQ.ACCOUNT.<account>.STATZ`, so a non-system caller
receives its own account's statistics.  With no matching account and
`include_unused` false the server sends no reply. -/
def accountPingStatzSubject : String := "$SYS.REQ.ACCOUNT.PING.STATZ"

/-- The account-wide `CONNZ` subject `$SYS.REQ.ACCOUNT.PING.CONNZ`.

In every non-system account a service import maps it to
`$SYS.REQ.ACCOUNT.<account>.CONNZ`; a system-account caller matches the direct
wildcard handler with account `PING`, which answers an empty `Connz` when no
account named `PING` exists. -/
def accountPingConnzSubject : String := "$SYS.REQ.ACCOUNT.PING.CONNZ"

/-- The local subscription count subject `$SYS.REQ.ACCOUNT.NSUBS`. -/
def accountNsubsSubject : String := "$SYS.REQ.ACCOUNT.NSUBS"

/-! ## Request options -/

/-- The `STATZ` request options (`AccountStatzOptions` plus the shared
`EventFilterOptions` in `server/events.go`, `server/monitor.go`).

`accounts` restricts the answer to the listed accounts (omitted when empty,
which means every account); `include_unused` includes accounts with no local
connection or leaf, which the server otherwise skips — and for a targeted
`<account>.STATZ` or `PING.STATZ` request the server sends no reply at all when
no account remains. -/
structure AccountStatzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Restrict to these accounts; empty means every account. -/
  accounts : Array String := #[]
  /-- Include accounts with no local connection or leaf. -/
  include_unused : Bool := false
  deriving Repr, DecidableEq, BEq

namespace AccountStatzOptions

/-- Encode the `STATZ` options body, omitting every unset member. -/
def toJson (options : AccountStatzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      (if options.accounts.isEmpty then []
        else [("accounts", Lean.toJson options.accounts)]) ++
      boolField "include_unused" options.include_unused

instance : ToJson AccountStatzOptions := ⟨toJson⟩

end AccountStatzOptions

/-- The `NSUBS` request body (`accNumSubsReq` in `server/events.go`).

Both `acc` and `subject` are required: `acc` is the account name the server
looks up, and `subject` is the subscription subject or wildcard pattern it
matches (`subjectIsLiteral` or `subjectIsSubsetMatch`).  The server's optional
`queue` member (a base64-encoded queue-group byte filter) is not modelled, so a
request carries no queue filter. -/
structure NsubsRequest where
  /-- The account name to count subscriptions for. -/
  acc : String
  /-- The subscription subject or pattern to count. -/
  subject : String
  deriving Repr, DecidableEq, BEq

namespace NsubsRequest

/-- Encode the `NSUBS` request body: `{"acc":…,"subject":…}`, with no `queue`
member. -/
def toJson (request : NsubsRequest) : Json :=
  Json.mkObj
    [("acc", Lean.toJson request.acc),
     ("subject", Lean.toJson request.subject)]

instance : ToJson NsubsRequest := ⟨toJson⟩

/-- Validate the request components: the account is one subject token and the
subject is a subscription subject (a literal subject or one carrying whole-token
wildcards). -/
def validate (request : NsubsRequest) : Except String Unit := do
  let _ ← requireToken "account" request.acc
  if Nats.isSubscribeSubject request.subject then
    pure ()
  else
    throw s!"{request.subject} is not a subscription subject: a subject is one \
      or more '.'-separated tokens with wildcards only as whole tokens"

end NsubsRequest

/-! ## Response models -/

/-- One account's connection and message statistics (`AccountStat` in
`server/events.go`, the element type of `AccountStatz.account_statz`). -/
structure AccountStat where
  /-- The account name. -/
  acc : String
  /-- The account's display name. -/
  name : String
  /-- Local client connections. -/
  conns : Int
  /-- Local leaf-node connections. -/
  leafnodes : Int
  /-- Total local connections. -/
  total_conns : Int
  /-- Active subscriptions. -/
  num_subscriptions : Nat
  /-- Sent message and byte counts. -/
  sent : DataStats
  /-- Received message and byte counts. -/
  received : DataStats
  /-- Slow consumers observed on the account. -/
  slow_consumers : Int
  deriving Repr, DecidableEq, BEq

namespace AccountStat

/-- Decode `AccountStat`; every modeled member is required and typed, and
unknown members are ignored. -/
def ofJson? (json : Json) : Except String AccountStat := do
  requireObject "account stat" json
  let acc ← stringMember "account stat" "acc" json
  let name ← stringMember "account stat" "name" json
  let conns ← intMember "account stat" "conns" json
  let leafnodes ← intMember "account stat" "leafnodes" json
  let total_conns ← intMember "account stat" "total_conns" json
  let num_subscriptions ←
    natMember "account stat" "num_subscriptions" json
  let sent ← decodedMember "account stat" "sent" json
  let received ← decodedMember "account stat" "received" json
  let slow_consumers ← intMember "account stat" "slow_consumers" json
  pure
    { acc := acc
      name := name
      conns := conns
      leafnodes := leafnodes
      total_conns := total_conns
      num_subscriptions := num_subscriptions
      sent := sent
      received := received
      slow_consumers := slow_consumers }

/-- Decode `AccountStat` from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountStat :=
  Json.parse text >>= ofJson?

instance : FromJson AccountStat := ⟨ofJson?⟩

end AccountStat

/-- The `STATZ` response (`AccountStatz` in `server/monitor.go`). -/
structure AccountStatz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The per-account statistics; an empty array when no account matched. -/
  account_statz : Array AccountStat
  deriving Repr, DecidableEq, BEq

namespace AccountStatz

/-- Decode `AccountStatz`; `server_id`, `now` and `account_statz` are
required and typed, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String AccountStatz := do
  requireObject "account statz" json
  let server_id ← stringMember "account statz" "server_id" json
  let now ← stringMember "account statz" "now" json
  let account_statz ←
    decodedArrayMember "account statz" "account_statz" json
  pure
    { server_id := server_id
      now := now
      account_statz := account_statz }

/-- Decode `AccountStatz` from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountStatz :=
  Json.parse text >>= ofJson?

instance : FromJson AccountStatz := ⟨ofJson?⟩

end AccountStatz

/-- The `<account>.JSZ` reply data (`AccountDetail` in `server/monitor.go`):
the shared server-monitoring account detail, not `JSInfo`.

The server's `JszAccount` replies the account's `AccountDetail` (`name`, `id`,
the embedded JetStream memory/storage totals and `api` counters) while the
unmodelled `accounts`/`ha_assets` members of the embedded `JetStreamStats` and
the optional `stream_detail` array are ignored. -/
abbrev AccountDetail := Nats.Sys.Server.AccountDetail

namespace AccountDetail

/-- Decode the `<account>.JSZ` account detail from a JSON object. -/
def ofJson? (json : Json) : Except String AccountDetail :=
  Nats.Sys.Server.AccountDetail.ofJson? json

/-- Decode the `<account>.JSZ` account detail from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountDetail :=
  Nats.Sys.Server.AccountDetail.ofJsonString? text

end AccountDetail

/-- The `NSUBS` reply: the server's local subscription count (`int32`), sent
as a bare JSON integer rather than an envelope. -/
abbrev NsubsResult := Nat

namespace NsubsResult

/-- Decode the bare `NSUBS` reply: a JSON nonnegative integer.  A negative
number, fraction, string, boolean, `null`, array, object or other JSON value is
refused. -/
def ofJson? (json : Json) : Except String NsubsResult :=
  match json.getNat? with
  | .ok count => pure count
  | .error _ =>
    throw s!"nsubs reply must be a nonnegative integer, got {json.compress}"

/-- Decode the bare `NSUBS` reply from a JSON document. -/
def ofJsonString? (text : String) : Except String NsubsResult :=
  Json.parse text >>= ofJson?

end NsubsResult

/-! ## Direct account endpoint helpers -/

/-- Send one targeted request to an enveloped account endpoint and decode its
`data`.

The declared system-account context is checked first, then the account name
must be a single subject token; the one request carries `timeoutMs` from the
client.  A server refusal envelope becomes `.serverError`, and a reply whose
envelope or `data` does not decode is `.malformed`. -/
private def targetAccountEnvelope {transportError α : Type}
    (client : Client transportError) (account : String)
    (endpoint : AccountEndpoint) (label : String) (body : Json)
    (decode : Json → Except String α) :
    IO (Except (Error transportError) α) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match targetedSubject? account endpoint with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestJson client label subject body with
    | .error error => return .error error
    | .ok json =>
      match decodeEnvelope label decode json with
      | .error message => return .error (.malformed message)
      | .ok (.serverError error) => return .error (.serverError error)
      | .ok (.ok _ data) => return .ok data

/-- Request one account's `INFO` (`$SYS.REQ.ACCOUNT.<account>.INFO`).

An unknown account answers a server error envelope with code 500. -/
def accountInfo {transportError : Type} (client : Client transportError)
    (account : String) (options : EventFilterOptions := {}) :
    IO (Except (Error transportError) AccountInfo) :=
  targetAccountEnvelope client account .info "account info response"
    options.toJson AccountInfo.ofJson?

/-- Request one account's `SUBSZ` (`$SYS.REQ.ACCOUNT.<account>.SUBSZ`).

The server handler forces `SubszOptions.Subscriptions := true` and
`SubszOptions.Account := account` before answering. -/
def accountSubsz {transportError : Type} (client : Client transportError)
    (account : String) (options : SubszOptions := {}) :
    IO (Except (Error transportError) Subsz) :=
  targetAccountEnvelope client account .subsz "account subsz response"
    options.toJson Subsz.ofJson?

/-- Request one account's `CONNZ` (`$SYS.REQ.ACCOUNT.<account>.CONNZ`).

The server handler forces `ConnzOptions.Account := account` before answering;
an unknown account yields an empty `Connz` rather than an error. -/
def accountConnz {transportError : Type} (client : Client transportError)
    (account : String) (options : ConnzOptions := {}) :
    IO (Except (Error transportError) Connz) :=
  targetAccountEnvelope client account .connz "account connz response"
    options.toJson Connz.ofJson?

/-- Request one account's `LEAFZ` (`$SYS.REQ.ACCOUNT.<account>.LEAFZ`).

The server handler forces `LeafzOptions.Account := account` before answering. -/
def accountLeafz {transportError : Type} (client : Client transportError)
    (account : String) (options : LeafzOptions := {}) :
    IO (Except (Error transportError) Leafz) :=
  targetAccountEnvelope client account .leafz "account leafz response"
    options.toJson Leafz.ofJson?

/-- Request one account's JetStream detail
(`$SYS.REQ.ACCOUNT.<account>.JSZ`).

The server handler forces `JSzOptions.Account := account` and calls
`JszAccount`; the reply's `data` is an `AccountDetail`, not a `JSInfo`.  A
server without JetStream enabled, an unknown account or an account without
JetStream enabled answers a server error envelope with code 500. -/
def accountJsz {transportError : Type} (client : Client transportError)
    (account : String) (options : JSzOptions := {}) :
    IO (Except (Error transportError) AccountDetail) :=
  targetAccountEnvelope client account .jsz "account detail response"
    options.toJson AccountDetail.ofJson?

/-- Request one account's `STATZ` (`$SYS.REQ.ACCOUNT.<account>.STATZ`).

The server handler forces `AccountStatzOptions.Accounts := [account]`.  When
the account has no local connection or leaf and `include_unused` is false, the
account array is empty and the server skips the reply entirely, so the
request settles as `.timeout`. -/
def accountStatz {transportError : Type} (client : Client transportError)
    (account : String) (options : AccountStatzOptions := {}) :
    IO (Except (Error transportError) AccountStatz) :=
  targetAccountEnvelope client account .statz "account statz response"
    options.toJson AccountStatz.ofJson?

/-! ## Account-wide `PING` broadcasts -/

/-- The account-imported `PING` subjects are allowed from every account
context, while `Client.broadcast` refuses a declared non-system account
context.  Sending the collection through a copy of the client whose declared
context is `.unspecified` therefore waives only the guard; the host, timeout
and bounded collection window are the client's unchanged. -/
private def accountImported {transportError : Type}
    (client : Client transportError) : Client transportError :=
  { client with context := .unspecified }

/-- Broadcast `STATZ` on `$SYS.REQ.ACCOUNT.PING.STATZ`.

In the system account every server answers its account statistics (all accounts
with a local connection or leaf, or all with `include_unused`); in a non-system
account the subject is service-imported to the caller's own
`$SYS.REQ.ACCOUNT.<account>.STATZ`.  The reply is collected over the client's
bounded collection window: partial responders are returned in delivery order
with the answering server's id, zero replies are `.collectionTimeout`, and a
single status-503 reply is `.noResponders`. -/
def accountPingStatz {transportError : Type} (client : Client transportError)
    (options : AccountStatzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder AccountStatz))) :=
  Client.broadcast (accountImported client) "account statz response"
    accountPingStatzSubject options.toJson
    (decodeResponder? "account statz response" AccountStatz.ofJson?)

/-- Broadcast `CONNZ` on `$SYS.REQ.ACCOUNT.PING.CONNZ`.

In a non-system account the subject is service-imported to the caller's own
`$SYS.REQ.ACCOUNT.<account>.CONNZ`; in the system account it matches the direct
wildcard handler with account `PING`.  The reply is collected over the client's
bounded collection window: partial responders are returned in delivery order
with the answering server's id, zero replies are `.collectionTimeout`, and a
single status-503 reply is `.noResponders`. -/
def accountPingConnz {transportError : Type} (client : Client transportError)
    (options : ConnzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Connz))) :=
  Client.broadcast (accountImported client) "account connz response"
    accountPingConnzSubject options.toJson
    (decodeResponder? "account connz response" Connz.ofJson?)

/-! ## Local subscription count (`NSUBS`) -/

/-- Request the local subscription count on `$SYS.REQ.ACCOUNT.NSUBS`.

The account context is checked first, then the request's account token and
subscription subject are validated before any exchange.  The body is
`{"acc":…,"subject":…}` and the reply is a bare nonnegative JSON integer; a
negative, fractional, non-numeric or malformed reply is `.malformed`, and a
server that sends no reply (account missing or without local/leaf connections)
settles as the client's typed `.timeout` or `.noResponders`. -/
def accountNsubs {transportError : Type} (client : Client transportError)
    (request : NsubsRequest) :
    IO (Except (Error transportError) NsubsResult) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match request.validate with
  | .error message => return .error (.invalidRequest message)
  | .ok () => pure ()
  match ← Client.requestJson client "nsubs response" accountNsubsSubject
      request.toJson with
  | .error error => return .error error
  | .ok json =>
    match NsubsResult.ofJson? json with
    | .error message => return .error (.malformed message)
    | .ok count => return .ok count

end Account
end Sys
end Nats
