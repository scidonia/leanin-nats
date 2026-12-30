/-
  The server monitoring endpoints of nats-server v2.15.3's system-account
  request/reply family.

  Every server registers one handler per endpoint under two subjects
  (`server/events.go`): the broadcast subject `$SYS.REQ.SERVER.PING.<ENDPOINT>`
  and the targeted `$SYS.REQ.SERVER.<server-id>.<ENDPOINT>`, for the endpoint
  names `IDZ`, `STATSZ`, `VARZ`, `SUBSZ`, `CONNZ`, `ROUTEZ`, `GATEWAYZ`,
  `LEAFZ`, `ACCOUNTZ`, `JSZ`, `HEALTHZ`, `EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and
  `PROFILEZ`.  The legacy broadcast subject `$SYS.REQ.SERVER.PING` is `STATSZ`.

  Most endpoints answer a `ServerAPIResponse` envelope `{"server":
  ServerInfo, "data": …, "error": ApiError}`; the answer's `data` is the
  endpoint's own struct (see `server/monitor.go` and `server/events.go`).
  `IDZ` answers a bare `ServerID {name, host, id}` and `STATSZ` answers a bare
  `ServerStatsMsg {server, statsz}`; a `STATSZ` request body that is not JSON
  answers an envelope carrying `error.code = 400` instead, so the `STATSZ`
  reader classifies a present `error` member before the bare shape.

  Each endpoint's options are the endpoint's own monitor options plus the
  shared `EventFilterOptions` (`server_name`, `cluster`, `host`, `exact_match`,
  `tags`, `domain`, `server/events.go`).  Request option records mirror the
  server's structs: an unset option is omitted from the JSON body, booleans are
  written only when true, and an empty filter writes `{}`.  `HEALTHZ` option
  keys are hyphenated exactly as the server declares them
  (`js-enabled`, `js-enabled-only`, `js-server-only`, `js-meta-only`,
  `leaf-remotes-connected`), `CONNZ` writes `state` as the numeric `ConnState`
  (0 open, 1 closed, 2 all) and `sort` as its sort string, and Go duration
  options (`ping_interval`, `write_deadline`, `duration`) are integer
  nanoseconds.

  Response decoding follows the shared strictness rules: a required modelled
  member must be present with its exact JSON type, a present optional member
  must have its type too (an absent optional member is the only thing that
  means "not reported"), and an unknown member is ignored whole.  A server
  refusal is classified from the `ServerAPIResponse` `error` member before any
  other member is read, and a reply that does not decode is `malformed`.

  The broadcast helpers publish once with a bounded collection window and
  return every responder in delivery order with the answering server's id;
  partial responders are a normal success.  The targeted helpers address one
  server id, which must be a single subject token, and return the endpoint's
  decoded response.  Every helper is a system-account operation except the
  account-imported ones in the account module, so a client whose declared
  context is a non-system account is refused with `permissionDenied` before any
  exchange.
-/
import Lean.Data.Json
import Nats.JetStream.Api.Error
import Nats.Sys.Common

namespace Nats
namespace Sys
namespace Server

open Lean
open Nats.Sys.Decode

/-! ## Small JSON construction and decode helpers -/

/-- The members of a JSON object, or none when it is not an object. -/
private def jsonPairs (json : Json) : List (String × Json) :=
  match json.getObj? with
  | .ok map => map.toList
  | .error _ => []

/-- Merge two JSON objects, the second's members following the first's. -/
private def mergeObjects (first second : Json) : Json :=
  Json.mkObj (jsonPairs first ++ jsonPairs second)

/-- A string member for a request body, omitted when empty. -/
private def stringField (key value : String) : List (String × Json) :=
  if value.isEmpty then [] else [(key, Lean.toJson value)]

/-- A boolean member for a request body, written only when true. -/
private def boolField (key : String) (value : Bool) : List (String × Json) :=
  if value then [(key, Lean.toJson true)] else []

/-- An optional member for a request body, omitted when unset. -/
private def optionField [ToJson α] (key : String) (value : Option α) :
    List (String × Json) :=
  match value with
  | some v => [(key, Lean.toJson v)]
  | none => []

/-- A required number member decoded as a floating-point value. -/
private def floatMember (label key : String) (json : Json) : Except String Float := do
  let value ← member label json key
  match value.getNum? with
  | .ok number => pure number.toFloat
  | .error _ => throw s!"{label} member {key} must be a number, got {value.compress}"

/-- A required member that must be a JSON object, kept as its raw value. -/
private def rawObjectMember (label key : String) (json : Json) : Except String Json := do
  let value ← member label json key
  match value.getObj? with
  | .ok _ => pure value
  | .error _ => throw s!"{label} member {key} must be a JSON object, got {value.compress}"

/-- A required member that must be a JSON array, kept as its raw value. -/
private def rawArrayMember (label key : String) (json : Json) : Except String Json := do
  let value ← member label json key
  match value.getArr? with
  | .ok _ => pure value
  | .error _ => throw s!"{label} member {key} must be a JSON array, got {value.compress}"

/-- An optional member that, when present, must be a JSON object; absent is
`none` and a present `null` or other type is refused. -/
private def optionalObjectJsonMember (label key : String) (json : Json) :
    Except String (Option Json) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getObj? with
    | .ok _ => pure (some value)
    | .error _ =>
      throw s!"{label} member {key} must be a JSON object, got {value.compress}"

/-- An optional member that, when present, must be a JSON array; absent is
`none` and a present `null` or other type is refused. -/
private def optionalArrayJsonMember (label key : String) (json : Json) :
    Except String (Option Json) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    match value.getArr? with
    | .ok _ => pure (some value)
    | .error _ =>
      throw s!"{label} member {key} must be a JSON array, got {value.compress}"

/-- An optional member that, when present, may be any JSON value except
`null`; absent is `none`. -/
private def optionalNonNullJsonMember (label key : String) (json : Json) :
    Except String (Option Json) := do
  match json.getObjVal? key with
  | .error _ => pure none
  | .ok value =>
    if value.isNull then
      throw s!"{label} member {key} must not be null"
    else
      pure (some value)

/-! ## Endpoint names and subjects -/

/-- The server monitoring endpoints `nats-server` v2.15.3 registers under
`$SYS.REQ.SERVER.<server-id>.<name>` and `$SYS.REQ.SERVER.PING.<name>`
(`server/events.go`, the `monSrvc` table). -/
inductive ServerEndpoint where
  /-- `IDZ`: bare `ServerID {name, host, id}`. -/
  | idz
  /-- `STATSZ`: bare `ServerStatsMsg {server, statsz}`, or an error envelope for
  a non-JSON request body. -/
  | statsz
  /-- `VARZ`: server variables. -/
  | varz
  /-- `SUBSZ`: subscription statistics. -/
  | subsz
  /-- `CONNZ`: client connection statistics. -/
  | connz
  /-- `ROUTEZ`: route connection statistics. -/
  | routez
  /-- `GATEWAYZ`: gateway connection statistics. -/
  | gatewayz
  /-- `LEAFZ`: leaf-node connection statistics. -/
  | leafz
  /-- `ACCOUNTZ`: account listing or one account's detail. -/
  | accountz
  /-- `JSZ`: JetStream statistics. -/
  | jsz
  /-- `HEALTHZ`: server health. -/
  | healthz
  /-- `EXPVARZ`: raw `memstats` and `cmdline` expvar values. -/
  | expvarz
  /-- `IPQUEUESZ`: internal IP queue lengths. -/
  | ipqueuesz
  /-- `RAFTZ`: Raft group state. -/
  | raftz
  /-- `PROFILEZ`: CPU/heap profile request. -/
  | profilez
  deriving Repr, DecidableEq, BEq

namespace ServerEndpoint

/-- The endpoint's wire-format name, as it appears in the subject. -/
def wire : ServerEndpoint → String
  | .idz => "IDZ"
  | .statsz => "STATSZ"
  | .varz => "VARZ"
  | .subsz => "SUBSZ"
  | .connz => "CONNZ"
  | .routez => "ROUTEZ"
  | .gatewayz => "GATEWAYZ"
  | .leafz => "LEAFZ"
  | .accountz => "ACCOUNTZ"
  | .jsz => "JSZ"
  | .healthz => "HEALTHZ"
  | .expvarz => "EXPVARZ"
  | .ipqueuesz => "IPQUEUESZ"
  | .raftz => "RAFTZ"
  | .profilez => "PROFILEZ"

/-- The endpoint for a wire-format name, when it is one of the endpoints this
layer models. -/
def ofWire? : String → Option ServerEndpoint
  | "IDZ" => some .idz
  | "STATSZ" => some .statsz
  | "VARZ" => some .varz
  | "SUBSZ" => some .subsz
  | "CONNZ" => some .connz
  | "ROUTEZ" => some .routez
  | "GATEWAYZ" => some .gatewayz
  | "LEAFZ" => some .leafz
  | "ACCOUNTZ" => some .accountz
  | "JSZ" => some .jsz
  | "HEALTHZ" => some .healthz
  | "EXPVARZ" => some .expvarz
  | "IPQUEUESZ" => some .ipqueuesz
  | "RAFTZ" => some .raftz
  | "PROFILEZ" => some .profilez
  | _ => none

/-- Every server monitoring endpoint, in the server's table order. -/
def all : List ServerEndpoint :=
  [.idz, .statsz, .varz, .subsz, .connz, .routez, .gatewayz, .leafz,
   .accountz, .jsz, .healthz, .expvarz, .ipqueuesz, .raftz, .profilez]

end ServerEndpoint

/-- The broadcast subject every server endpoint answers:
`$SYS.REQ.SERVER.PING.<ENDPOINT>` (`server/events.go`). -/
def broadcastSubject (endpoint : ServerEndpoint) : String :=
  s!"$SYS.REQ.SERVER.PING.{endpoint.wire}"

/-- The legacy broadcast subject `$SYS.REQ.SERVER.PING`, which addresses `STATSZ`
(`server/events.go`, `serverStatsPingReqSubj`). -/
def legacyStatszSubject : String := "$SYS.REQ.SERVER.PING"

/-- The targeted subject `$SYS.REQ.SERVER.<server-id>.<ENDPOINT>`.

The server id is one subject token: the server registers its own id in the
subject and a value carrying a period, whitespace or a wildcard would address
another server or fail to route, so it is refused as a single-token check
before a subject is built. -/
def targetedSubject? (serverId : String) (endpoint : ServerEndpoint) :
    Except String String := do
  let token ← requireToken "server id" serverId
  pure s!"$SYS.REQ.SERVER.{token}.{endpoint.wire}"

/-! ## Request options and their JSON bodies -/

/-- The shared `EventFilterOptions` body of every server monitoring request
(`server/events.go`).

Every member is optional and omitted when unset: `server_name`, `cluster` and
`host` filter by substring containment unless `exact_match` is set, `tags`
requires every listed tag and `domain` filters by JetStream domain.  A server
the filter excludes sends no reply at all, which a broadcast sees as a
responder that did not answer within its window. -/
structure EventFilterOptions where
  /-- Filter by server name. -/
  server_name : String := ""
  /-- Filter by cluster name. -/
  cluster : String := ""
  /-- Filter by host name. -/
  host : String := ""
  /-- Use exact matching for the name, host and cluster filters. -/
  exact_match : Bool := false
  /-- Filter by tags (every listed tag must match). -/
  tags : Array String := #[]
  /-- Filter by JetStream domain. -/
  domain : String := ""
  deriving Repr, DecidableEq, BEq

namespace EventFilterOptions

/-- Encode the filter body, omitting every unset member. -/
def toJson (options : EventFilterOptions) : Json :=
  Json.mkObj <|
    stringField "server_name" options.server_name ++
    stringField "cluster" options.cluster ++
    stringField "host" options.host ++
    boolField "exact_match" options.exact_match ++
    (if options.tags.isEmpty then [] else [("tags", Lean.toJson options.tags)]) ++
    stringField "domain" options.domain

instance : ToJson EventFilterOptions := ⟨toJson⟩

end EventFilterOptions

/-- The `STATSZ` event options (`StatszEventOptions` in `server/events.go`):
the shared filter and no endpoint-specific member. -/
structure StatszEventOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  deriving Repr, DecidableEq, BEq

namespace StatszEventOptions

/-- Encode the `STATSZ` options body. -/
def toJson (options : StatszEventOptions) : Json :=
  options.event_filter.toJson

instance : ToJson StatszEventOptions := ⟨toJson⟩

end StatszEventOptions

/-- The `CONNZ` sort order (`SortOpt` in `server/monitor_sort_opts.go`).

Each constructor's wire string is the value the server accepts in the `sort`
member of a `CONNZ` request; only `cid` and `start` sort ascending, and an
unknown string is refused by the server as an error. -/
inductive ConnSort where
  /-- By connection id (`cid`). -/
  | cid
  /-- By connection start time (`start`). -/
  | start
  /-- By number of subscriptions (`subs`). -/
  | subs
  /-- By pending bytes (`pending`). -/
  | pending
  /-- By messages sent (`msgs_to`). -/
  | msgs_to
  /-- By messages received (`msgs_from`). -/
  | msgs_from
  /-- By bytes sent (`bytes_to`). -/
  | bytes_to
  /-- By bytes received (`bytes_from`). -/
  | bytes_from
  /-- By last activity (`last`). -/
  | last
  /-- By idle time (`idle`). -/
  | idle
  /-- By uptime (`uptime`). -/
  | uptime
  /-- By stop time of a closed connection (`stop`). -/
  | stop
  /-- By close reason of a closed connection (`reason`). -/
  | reason
  /-- By round-trip time (`rtt`). -/
  | rtt
  deriving Repr, DecidableEq, BEq

namespace ConnSort

/-- The sort string the server accepts and reports. -/
def wire : ConnSort → String
  | .cid => "cid"
  | .start => "start"
  | .subs => "subs"
  | .pending => "pending"
  | .msgs_to => "msgs_to"
  | .msgs_from => "msgs_from"
  | .bytes_to => "bytes_to"
  | .bytes_from => "bytes_from"
  | .last => "last"
  | .idle => "idle"
  | .uptime => "uptime"
  | .stop => "stop"
  | .reason => "reason"
  | .rtt => "rtt"

instance : ToJson ConnSort := ⟨fun sort => Lean.toJson sort.wire⟩

end ConnSort

/-- The `CONNZ` connection state filter (`ConnState` in `server/monitor.go`),
encoded as the number the server expects: 0 open, 1 closed, 2 all. -/
inductive ConnState where
  /-- Open connections (0). -/
  | open
  /-- Closed connections (1). -/
  | closed
  /-- All connections (2). -/
  | all
  deriving Repr, DecidableEq, BEq

namespace ConnState

/-- The numeric value the server expects in `state`. -/
def code : ConnState → Nat
  | .open => 0
  | .closed => 1
  | .all => 2

instance : ToJson ConnState := ⟨fun state => Lean.toJson state.code⟩

end ConnState

/-- The `SUBSZ` request options (`SubszOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure SubszOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- The pagination offset. -/
  offset : Option Int := none
  /-- The maximum number of subscriptions to return. -/
  limit : Option Int := none
  /-- Include the subscription detail list. -/
  subscriptions : Bool := false
  /-- Restrict to one account's subscriptions. -/
  account : String := ""
  /-- Restrict to subscriptions matching this literal publish subject. -/
  test : String := ""
  deriving Repr, DecidableEq, BEq

namespace SubszOptions

/-- Encode the `SUBSZ` options body, omitting every unset member. -/
def toJson (options : SubszOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      optionField "offset" options.offset ++
      optionField "limit" options.limit ++
      boolField "subscriptions" options.subscriptions ++
      stringField "account" options.account ++
      stringField "test" options.test

instance : ToJson SubszOptions := ⟨toJson⟩

end SubszOptions

/-- The `CONNZ` request options (`ConnzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure ConnzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- The sort order; the server defaults to `cid` when unset. -/
  sort : Option ConnSort := none
  /-- Report user names. -/
  auth : Bool := false
  /-- Report each connection's subscriptions. -/
  subscriptions : Bool := false
  /-- Report each connection's subscription details. -/
  subscriptions_detail : Bool := false
  /-- The pagination offset. -/
  offset : Option Int := none
  /-- The maximum number of connections to return. -/
  limit : Option Int := none
  /-- Restrict to this client connection id. -/
  cid : Option Nat := none
  /-- Restrict to this MQTT client id. -/
  mqtt_client : String := ""
  /-- Filter by connection state; the server defaults to open. -/
  state : Option ConnState := none
  /-- Filter by user name. -/
  user : String := ""
  /-- Filter by account. -/
  acc : String := ""
  /-- Filter by subject interest (valid only with an account filter). -/
  filter_subject : String := ""
  deriving Repr, DecidableEq, BEq

namespace ConnzOptions

/-- Encode the `CONNZ` options body, omitting every unset member. -/
def toJson (options : ConnzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      optionField "sort" options.sort ++
      boolField "auth" options.auth ++
      boolField "subscriptions" options.subscriptions ++
      boolField "subscriptions_detail" options.subscriptions_detail ++
      optionField "offset" options.offset ++
      optionField "limit" options.limit ++
      optionField "cid" options.cid ++
      stringField "mqtt_client" options.mqtt_client ++
      optionField "state" options.state ++
      stringField "user" options.user ++
      stringField "acc" options.acc ++
      stringField "filter_subject" options.filter_subject

instance : ToJson ConnzOptions := ⟨toJson⟩

end ConnzOptions

/-- The `ROUTEZ` request options (`RoutezOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure RoutezOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Report each route's subscriptions. -/
  subscriptions : Bool := false
  /-- Report each route's subscription details. -/
  subscriptions_detail : Bool := false
  deriving Repr, DecidableEq, BEq

namespace RoutezOptions

/-- Encode the `ROUTEZ` options body, omitting every unset member. -/
def toJson (options : RoutezOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      boolField "subscriptions" options.subscriptions ++
      boolField "subscriptions_detail" options.subscriptions_detail

instance : ToJson RoutezOptions := ⟨toJson⟩

end RoutezOptions

/-- The `GATEWAYZ` request options (`GatewayzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure GatewayzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Restrict to remote gateways with this name. -/
  name : String := ""
  /-- Include account interest. -/
  accounts : Bool := false
  /-- Restrict the account list to this account name. -/
  account_name : String := ""
  /-- Include account subscriptions. -/
  subscriptions : Bool := false
  /-- Include account subscription details. -/
  subscriptions_detail : Bool := false
  deriving Repr, DecidableEq, BEq

namespace GatewayzOptions

/-- Encode the `GATEWAYZ` options body, omitting every unset member. -/
def toJson (options : GatewayzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      stringField "name" options.name ++
      boolField "accounts" options.accounts ++
      stringField "account_name" options.account_name ++
      boolField "subscriptions" options.subscriptions ++
      boolField "subscriptions_detail" options.subscriptions_detail

instance : ToJson GatewayzOptions := ⟨toJson⟩

end GatewayzOptions

/-- The `LEAFZ` request options (`LeafzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure LeafzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Report each leaf connection's subscriptions. -/
  subscriptions : Bool := false
  /-- Restrict to one account's leaf connections. -/
  account : String := ""
  deriving Repr, DecidableEq, BEq

namespace LeafzOptions

/-- Encode the `LEAFZ` options body, omitting every unset member. -/
def toJson (options : LeafzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      boolField "subscriptions" options.subscriptions ++
      stringField "account" options.account

instance : ToJson LeafzOptions := ⟨toJson⟩

end LeafzOptions

/-- The `ACCOUNTZ` request options (`AccountzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure AccountzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Return this account's detail instead of the account listing. -/
  account : String := ""
  deriving Repr, DecidableEq, BEq

namespace AccountzOptions

/-- Encode the `ACCOUNTZ` options body, omitting every unset member. -/
def toJson (options : AccountzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      stringField "account" options.account

instance : ToJson AccountzOptions := ⟨toJson⟩

end AccountzOptions

/-- The `JSZ` request options (`JSzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure JSzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Restrict to one account. -/
  account : String := ""
  /-- Include account details. -/
  accounts : Bool := false
  /-- Include stream details. -/
  streams : Bool := false
  /-- Include consumer details. -/
  consumer : Bool := false
  /-- Include direct consumer details. -/
  direct_consumer : Bool := false
  /-- Include stream configurations. -/
  config : Bool := false
  /-- Restrict to leader information. -/
  leader_only : Bool := false
  /-- The pagination offset. -/
  offset : Option Int := none
  /-- The maximum number of entries to return. -/
  limit : Option Int := none
  /-- Include Raft group details. -/
  raft : Bool := false
  /-- Restrict stream details to stream leaders. -/
  stream_leader_only : Bool := false
  deriving Repr, DecidableEq, BEq

namespace JSzOptions

/-- Encode the `JSZ` options body, omitting every unset member. -/
def toJson (options : JSzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      stringField "account" options.account ++
      boolField "accounts" options.accounts ++
      boolField "streams" options.streams ++
      boolField "consumer" options.consumer ++
      boolField "direct_consumer" options.direct_consumer ++
      boolField "config" options.config ++
      boolField "leader_only" options.leader_only ++
      optionField "offset" options.offset ++
      optionField "limit" options.limit ++
      boolField "raft" options.raft ++
      boolField "stream_leader_only" options.stream_leader_only

instance : ToJson JSzOptions := ⟨toJson⟩

end JSzOptions

/-- The `HEALTHZ` request options (`HealthzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`).

The endpoint's JSON member names are hyphenated exactly as the server declares
them: `js-enabled`, `js-enabled-only`, `js-server-only`, `js-meta-only` and
`leaf-remotes-connected`. -/
structure HealthzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- The deprecated `js-enabled` check. -/
  js_enabled : Bool := false
  /-- Require JetStream to be enabled. -/
  js_enabled_only : Bool := false
  /-- Require JetStream server mode. -/
  js_server_only : Bool := false
  /-- Require JetStream meta-leader mode. -/
  js_meta_only : Bool := false
  /-- Require all leaf remotes to be connected. -/
  leaf_remotes_connected : Bool := false
  /-- Check this account. -/
  account : String := ""
  /-- Check this stream. -/
  stream : String := ""
  /-- Check this consumer. -/
  consumer : String := ""
  /-- Include error details. -/
  details : Bool := false
  deriving Repr, DecidableEq, BEq

namespace HealthzOptions

/-- Encode the `HEALTHZ` options body with the server's hyphenated keys,
omitting every unset member. -/
def toJson (options : HealthzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      boolField "js-enabled" options.js_enabled ++
      boolField "js-enabled-only" options.js_enabled_only ++
      boolField "js-server-only" options.js_server_only ++
      boolField "js-meta-only" options.js_meta_only ++
      boolField "leaf-remotes-connected" options.leaf_remotes_connected ++
      stringField "account" options.account ++
      stringField "stream" options.stream ++
      stringField "consumer" options.consumer ++
      boolField "details" options.details

instance : ToJson HealthzOptions := ⟨toJson⟩

end HealthzOptions

/-- The `IPQUEUESZ` request options (`IpqueueszOptions` plus the shared filter
in `server/events.go`, `server/monitor.go`). -/
structure IpqueueszOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Include queues with no pending or in-progress work. -/
  all : Bool := false
  /-- Restrict to queue names containing this text. -/
  filter : String := ""
  deriving Repr, DecidableEq, BEq

namespace IpqueueszOptions

/-- Encode the `IPQUEUESZ` options body, omitting every unset member. -/
def toJson (options : IpqueueszOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      boolField "all" options.all ++
      stringField "filter" options.filter

instance : ToJson IpqueueszOptions := ⟨toJson⟩

end IpqueueszOptions

/-- The `RAFTZ` request options (`RaftzOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`). -/
structure RaftzOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- Restrict to this account. -/
  account : String := ""
  /-- Restrict to this Raft group. -/
  group : String := ""
  deriving Repr, DecidableEq, BEq

namespace RaftzOptions

/-- Encode the `RAFTZ` options body, omitting every unset member. -/
def toJson (options : RaftzOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      stringField "account" options.account ++
      stringField "group" options.group

instance : ToJson RaftzOptions := ⟨toJson⟩

end RaftzOptions

/-- The `PROFILEZ` request options (`ProfilezOptions` plus the shared filter in
`server/events.go`, `server/monitor.go`).

`duration` is a Go `time.Duration` written as integer nanoseconds; the CPU
profile sleeps for it, so the server bounds it to 15 seconds. -/
structure ProfilezOptions where
  /-- The shared filter options. -/
  event_filter : EventFilterOptions := {}
  /-- The profile name (`cpu`, `heap`, …); empty yields an error status. -/
  name : String := ""
  /-- The debug level for a heap profile. -/
  debug : Int := 0
  /-- The profile duration in nanoseconds. -/
  duration : Option Nat := none
  deriving Repr, DecidableEq, BEq

namespace ProfilezOptions

/-- Encode the `PROFILEZ` options body, omitting every unset member. -/
def toJson (options : ProfilezOptions) : Json :=
  mergeObjects options.event_filter.toJson <|
    Json.mkObj <|
      stringField "name" options.name ++
      (if options.debug == 0 then [] else [("debug", Lean.toJson options.debug)]) ++
      optionField "duration" options.duration

instance : ToJson ProfilezOptions := ⟨toJson⟩

end ProfilezOptions

/-! ## Shared response records -/

/-- The per-connection-category counters of `ServerStats`
(`SlowConsumersStats` and `StaleConnectionStats` in `server/events.go`). -/
structure SlowConsumersStats where
  /-- Client connections. -/
  clients : Nat
  /-- Route connections. -/
  routes : Nat
  /-- Gateway connections. -/
  gateways : Nat
  /-- Leaf-node connections. -/
  leafs : Nat
  deriving Repr, DecidableEq, BEq

namespace SlowConsumersStats

/-- Decode the category counters; all four are required nonnegative
integers. -/
def ofJson? (json : Json) : Except String SlowConsumersStats := do
  requireObject "slow consumer stats" json
  let clients ← natMember "slow consumer stats" "clients" json
  let routes ← natMember "slow consumer stats" "routes" json
  let gateways ← natMember "slow consumer stats" "gateways" json
  let leafs ← natMember "slow consumer stats" "leafs" json
  pure { clients := clients, routes := routes, gateways := gateways, leafs := leafs }

/-- Decode the category counters from a JSON document. -/
def ofJsonString? (text : String) : Except String SlowConsumersStats :=
  Json.parse text >>= ofJson?

instance : FromJson SlowConsumersStats := ⟨ofJson?⟩

end SlowConsumersStats

/-- One route's statistics inside `ServerStats.routes`
(`RouteStat` in `server/events.go`). -/
structure RouteStat where
  /-- The route id. -/
  rid : Nat
  /-- The route's name, when set. -/
  name : Option String := none
  /-- Sent message and byte counts. -/
  sent : DataStats
  /-- Received message and byte counts. -/
  received : DataStats
  /-- Pending bytes. -/
  pending : Int
  deriving Repr, DecidableEq, BEq

namespace RouteStat

/-- Decode one route statistic; `rid`, `sent`, `received` and `pending` are
required and `name` is optional. -/
def ofJson? (json : Json) : Except String RouteStat := do
  requireObject "route stat" json
  let rid ← natMember "route stat" "rid" json
  let name ← optionalStringMember "route stat" "name" json
  let sent ← decodedMember "route stat" "sent" json
  let received ← decodedMember "route stat" "received" json
  let pending ← intMember "route stat" "pending" json
  pure
    { rid := rid
      name := name
      sent := sent
      received := received
      pending := pending }

/-- Decode one route statistic from a JSON document. -/
def ofJsonString? (text : String) : Except String RouteStat :=
  Json.parse text >>= ofJson?

instance : FromJson RouteStat := ⟨ofJson?⟩

end RouteStat

/-- One gateway's statistics inside `ServerStats.gateways`
(`GatewayStat` in `server/events.go`). -/
structure GatewayStat where
  /-- The gateway id. -/
  gwid : Nat
  /-- The gateway's name, when set. -/
  name : Option String := none
  /-- Sent message and byte counts. -/
  sent : DataStats
  /-- Received message and byte counts. -/
  received : DataStats
  /-- Inbound connections. -/
  inbound_connections : Int
  deriving Repr, DecidableEq, BEq

namespace GatewayStat

/-- Decode one gateway statistic; `gwid`, `sent`, `received` and
`inbound_connections` are required and `name` is optional. -/
def ofJson? (json : Json) : Except String GatewayStat := do
  requireObject "gateway stat" json
  let gwid ← natMember "gateway stat" "gwid" json
  let name ← optionalStringMember "gateway stat" "name" json
  let sent ← decodedMember "gateway stat" "sent" json
  let received ← decodedMember "gateway stat" "received" json
  let inbound_connections ←
    intMember "gateway stat" "inbound_connections" json
  pure
    { gwid := gwid
      name := name
      sent := sent
      received := received
      inbound_connections := inbound_connections }

/-- Decode one gateway statistic from a JSON document. -/
def ofJsonString? (text : String) : Except String GatewayStat :=
  Json.parse text >>= ofJson?

instance : FromJson GatewayStat := ⟨ofJson?⟩

end GatewayStat

/-- The statistics a `STATSZ` reply carries under `statsz` (`ServerStats` in
`server/events.go`).

`start`, `mem`, `cores`, `cpu`, the connection/account/subscription counts, the
four `DataStats` totals and `slow_consumers` are required; every other member
is omitted by the server when unset and decodes to `none`. -/
structure ServerStats where
  /-- When the server started, as the RFC 3339 string sent. -/
  start : String
  /-- Resident memory in bytes. -/
  mem : Int
  /-- The number of cores. -/
  cores : Int
  /-- Current total CPU usage. -/
  cpu : Float
  /-- Current connections. -/
  connections : Int
  /-- Total connections ever handled. -/
  total_connections : Nat
  /-- Active accounts. -/
  active_accounts : Int
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- Sent message and byte counts. -/
  sent : DataStats
  /-- Sent counts to clients. -/
  sent_to_clients : DataStats
  /-- Received message and byte counts. -/
  received : DataStats
  /-- Received counts from clients. -/
  received_from_clients : DataStats
  /-- Slow consumers disconnected since start. -/
  slow_consumers : Int
  /-- Slow-consumer counts by connection kind. -/
  slow_consumer_stats : Option SlowConsumersStats := none
  /-- Stale connections detected. -/
  stale_connections : Option Int := none
  /-- Stale-connection counts by connection kind. -/
  stale_connection_stats : Option SlowConsumersStats := none
  /-- Stalled clients. -/
  stalled_clients : Option Int := none
  /-- Route statistics. -/
  routes : Option (Array RouteStat) := none
  /-- Gateway statistics. -/
  gateways : Option (Array GatewayStat) := none
  /-- Active servers. -/
  active_servers : Option Int := none
  /-- JetStream statistics object, kept as its raw JSON. -/
  jetstream : Option Json := none
  /-- Go memory limit. -/
  gomemlimit : Option Int := none
  /-- Go GOMAXPROCS value. -/
  gomaxprocs : Option Int := none
  deriving BEq

namespace ServerStats

/-- Decode `ServerStats`; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String ServerStats := do
  requireObject "server stats" json
  let start ← stringMember "server stats" "start" json
  let mem ← intMember "server stats" "mem" json
  let cores ← intMember "server stats" "cores" json
  let cpu ← floatMember "server stats" "cpu" json
  let connections ← intMember "server stats" "connections" json
  let total_connections ← natMember "server stats" "total_connections" json
  let active_accounts ← intMember "server stats" "active_accounts" json
  let subscriptions ← natMember "server stats" "subscriptions" json
  let sent ← decodedMember "server stats" "sent" json
  let sent_to_clients ← decodedMember "server stats" "sent_to_clients" json
  let received ← decodedMember "server stats" "received" json
  let received_from_clients ←
    decodedMember "server stats" "received_from_clients" json
  let slow_consumers ← intMember "server stats" "slow_consumers" json
  let slow_consumer_stats ←
    optionalDecodedMember "server stats" "slow_consumer_stats" json
  let stale_connections ←
    optionalIntMember "server stats" "stale_connections" json
  let stale_connection_stats ←
    optionalDecodedMember "server stats" "stale_connection_stats" json
  let stalled_clients ← optionalIntMember "server stats" "stalled_clients" json
  let routes ← optionalDecodedArrayMember "server stats" "routes" json
  let gateways ← optionalDecodedArrayMember "server stats" "gateways" json
  let active_servers ← optionalIntMember "server stats" "active_servers" json
  let jetstream ← optionalObjectJsonMember "server stats" "jetstream" json
  let gomemlimit ← optionalIntMember "server stats" "gomemlimit" json
  let gomaxprocs ← optionalIntMember "server stats" "gomaxprocs" json
  pure
    { start := start
      mem := mem
      cores := cores
      cpu := cpu
      connections := connections
      total_connections := total_connections
      active_accounts := active_accounts
      subscriptions := subscriptions
      sent := sent
      sent_to_clients := sent_to_clients
      received := received
      received_from_clients := received_from_clients
      slow_consumers := slow_consumers
      slow_consumer_stats := slow_consumer_stats
      stale_connections := stale_connections
      stale_connection_stats := stale_connection_stats
      stalled_clients := stalled_clients
      routes := routes
      gateways := gateways
      active_servers := active_servers
      jetstream := jetstream
      gomemlimit := gomemlimit
      gomaxprocs := gomaxprocs }

/-- Decode `ServerStats` from a JSON document. -/
def ofJsonString? (text : String) : Except String ServerStats :=
  Json.parse text >>= ofJson?

instance : FromJson ServerStats := ⟨ofJson?⟩

end ServerStats

/-- The bare `STATSZ` reply `{"server": ServerInfo, "statsz": ServerStats}`
(`ServerStatsMsg` in `server/events.go`). -/
structure ServerStatsMsg where
  /-- The answering server's info. -/
  server : ServerInfo
  /-- The server's statistics. -/
  statsz : ServerStats
  deriving BEq

namespace ServerStatsMsg

/-- Decode the bare `STATSZ` reply; both `server` and `statsz` are required and
unknown members are ignored. -/
def ofJson? (json : Json) : Except String ServerStatsMsg := do
  requireObject "server stats msg" json
  let server ← decodedMember "server stats msg" "server" json
  let statsz ← decodedMember "server stats msg" "statsz" json
  pure { server := server, statsz := statsz }

/-- Decode the bare `STATSZ` reply from a JSON document. -/
def ofJsonString? (text : String) : Except String ServerStatsMsg :=
  Json.parse text >>= ofJson?

instance : FromJson ServerStatsMsg := ⟨ofJson?⟩

end ServerStatsMsg

/-- The `VARZ` response (`Varz` in `server/monitor.go`).

The required members are the server's non-omitempty core; optional members
are omitted by the server when unset and decode to `none`.  The server's
nested `cluster`, `gateway`, `leaf`, `websocket`, `mqtt` and `http_req_stats`
objects are not modelled and are ignored. -/
structure Varz where
  /-- The server id. -/
  server_id : String
  /-- The server name. -/
  server_name : String
  /-- The server version. -/
  version : String
  /-- The client protocol version. -/
  proto : Int
  /-- The Go version the server was built with. -/
  go : String
  /-- The server host. -/
  host : String
  /-- The client listen port. -/
  port : Int
  /-- The maximum number of connections. -/
  max_connections : Int
  /-- The ping interval in nanoseconds. -/
  ping_interval : Int
  /-- The number of unanswered pings before a connection is stale. -/
  ping_max : Int
  /-- The monitoring HTTP host. -/
  http_host : String
  /-- The monitoring HTTP port. -/
  http_port : Int
  /-- The monitoring HTTP base path. -/
  http_base_path : String
  /-- The monitoring HTTPS port. -/
  https_port : Int
  /-- The authentication timeout in seconds. -/
  auth_timeout : Float
  /-- The maximum control line length. -/
  max_control_line : Int
  /-- The maximum payload size. -/
  max_payload : Int
  /-- The maximum pending bytes. -/
  max_pending : Int
  /-- The TLS timeout in seconds. -/
  tls_timeout : Float
  /-- The write deadline in nanoseconds. -/
  write_deadline : Int
  /-- When the server started, as the RFC 3339 string sent. -/
  start : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The server uptime. -/
  uptime : String
  /-- Resident memory in bytes. -/
  mem : Int
  /-- The number of cores. -/
  cores : Int
  /-- The configured GOMAXPROCS value. -/
  gomaxprocs : Int
  /-- Current total CPU usage. -/
  cpu : Float
  /-- Current connections. -/
  connections : Int
  /-- Total connections ever handled. -/
  total_connections : Nat
  /-- Connected route servers. -/
  routes : Int
  /-- Configured route remotes. -/
  remotes : Int
  /-- Connected leaf-node clients. -/
  leafnodes : Int
  /-- Received messages. -/
  in_msgs : Int
  /-- Received bytes. -/
  in_bytes : Int
  /-- Received messages from clients. -/
  in_client_msgs : Int
  /-- Received bytes from clients. -/
  in_client_bytes : Int
  /-- Sent messages. -/
  out_msgs : Int
  /-- Sent bytes. -/
  out_bytes : Int
  /-- Sent messages to clients. -/
  out_client_msgs : Int
  /-- Sent bytes to clients. -/
  out_client_bytes : Int
  /-- Slow consumers disconnected since start. -/
  slow_consumers : Int
  /-- Stale connections detected. -/
  stale_connections : Int
  /-- Stalled clients. -/
  stalled_clients : Int
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- When the configuration was loaded or reloaded. -/
  config_load_time : String
  /-- The configuration digest. -/
  config_digest : String
  /-- The git commit the server was built from. -/
  git_commit : Option String := none
  /-- The system account name. -/
  system_account : Option String := none
  /-- The server's tags. -/
  tags : Option (Array String) := none
  /-- The server's metadata, in deterministic key order. -/
  metadata : Option (List (String × String)) := none
  /-- The client connect URLs. -/
  connect_urls : Option (Array String) := none
  /-- The websocket connect URLs. -/
  ws_connect_urls : Option (Array String) := none
  /-- JetStream variables object, kept as its raw JSON. -/
  jetstream : Option Json := none
  deriving BEq

namespace Varz

/-- Decode `Varz`; required members are required and typed, optional members
are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String Varz := do
  requireObject "varz" json
  let server_id ← stringMember "varz" "server_id" json
  let server_name ← stringMember "varz" "server_name" json
  let version ← stringMember "varz" "version" json
  let proto ← intMember "varz" "proto" json
  let go ← stringMember "varz" "go" json
  let host ← stringMember "varz" "host" json
  let port ← intMember "varz" "port" json
  let max_connections ← intMember "varz" "max_connections" json
  let ping_interval ← intMember "varz" "ping_interval" json
  let ping_max ← intMember "varz" "ping_max" json
  let http_host ← stringMember "varz" "http_host" json
  let http_port ← intMember "varz" "http_port" json
  let http_base_path ← stringMember "varz" "http_base_path" json
  let https_port ← intMember "varz" "https_port" json
  let auth_timeout ← floatMember "varz" "auth_timeout" json
  let max_control_line ← intMember "varz" "max_control_line" json
  let max_payload ← intMember "varz" "max_payload" json
  let max_pending ← intMember "varz" "max_pending" json
  let tls_timeout ← floatMember "varz" "tls_timeout" json
  let write_deadline ← intMember "varz" "write_deadline" json
  let start ← stringMember "varz" "start" json
  let now ← stringMember "varz" "now" json
  let uptime ← stringMember "varz" "uptime" json
  let mem ← intMember "varz" "mem" json
  let cores ← intMember "varz" "cores" json
  let gomaxprocs ← intMember "varz" "gomaxprocs" json
  let cpu ← floatMember "varz" "cpu" json
  let connections ← intMember "varz" "connections" json
  let total_connections ← natMember "varz" "total_connections" json
  let routes ← intMember "varz" "routes" json
  let remotes ← intMember "varz" "remotes" json
  let leafnodes ← intMember "varz" "leafnodes" json
  let in_msgs ← intMember "varz" "in_msgs" json
  let in_bytes ← intMember "varz" "in_bytes" json
  let in_client_msgs ← intMember "varz" "in_client_msgs" json
  let in_client_bytes ← intMember "varz" "in_client_bytes" json
  let out_msgs ← intMember "varz" "out_msgs" json
  let out_bytes ← intMember "varz" "out_bytes" json
  let out_client_msgs ← intMember "varz" "out_client_msgs" json
  let out_client_bytes ← intMember "varz" "out_client_bytes" json
  let slow_consumers ← intMember "varz" "slow_consumers" json
  let stale_connections ← intMember "varz" "stale_connections" json
  let stalled_clients ← intMember "varz" "stalled_clients" json
  let subscriptions ← natMember "varz" "subscriptions" json
  let config_load_time ← stringMember "varz" "config_load_time" json
  let config_digest ← stringMember "varz" "config_digest" json
  let git_commit ← optionalStringMember "varz" "git_commit" json
  let system_account ← optionalStringMember "varz" "system_account" json
  let tags ← optionalStringArrayMember "varz" "tags" json
  let metadata ← optionalStringMapMember "varz" "metadata" json
  let connect_urls ← optionalStringArrayMember "varz" "connect_urls" json
  let ws_connect_urls ← optionalStringArrayMember "varz" "ws_connect_urls" json
  let jetstream ← optionalObjectJsonMember "varz" "jetstream" json
  pure
    { server_id := server_id
      server_name := server_name
      version := version
      proto := proto
      go := go
      host := host
      port := port
      max_connections := max_connections
      ping_interval := ping_interval
      ping_max := ping_max
      http_host := http_host
      http_port := http_port
      http_base_path := http_base_path
      https_port := https_port
      auth_timeout := auth_timeout
      max_control_line := max_control_line
      max_payload := max_payload
      max_pending := max_pending
      tls_timeout := tls_timeout
      write_deadline := write_deadline
      start := start
      now := now
      uptime := uptime
      mem := mem
      cores := cores
      gomaxprocs := gomaxprocs
      cpu := cpu
      connections := connections
      total_connections := total_connections
      routes := routes
      remotes := remotes
      leafnodes := leafnodes
      in_msgs := in_msgs
      in_bytes := in_bytes
      in_client_msgs := in_client_msgs
      in_client_bytes := in_client_bytes
      out_msgs := out_msgs
      out_bytes := out_bytes
      out_client_msgs := out_client_msgs
      out_client_bytes := out_client_bytes
      slow_consumers := slow_consumers
      stale_connections := stale_connections
      stalled_clients := stalled_clients
      subscriptions := subscriptions
      config_load_time := config_load_time
      config_digest := config_digest
      git_commit := git_commit
      system_account := system_account
      tags := tags
      metadata := metadata
      connect_urls := connect_urls
      ws_connect_urls := ws_connect_urls
      jetstream := jetstream }

/-- Decode `Varz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Varz :=
  Json.parse text >>= ofJson?

instance : FromJson Varz := ⟨ofJson?⟩

end Varz

/-- One subscription's detail (`SubDetail` in `server/monitor.go`). -/
structure SubDetail where
  /-- The account name, when reported. -/
  account : Option String := none
  /-- The account tag, when reported. -/
  account_tag : Option String := none
  /-- The subscribed subject. -/
  subject : String
  /-- The queue group, when present. -/
  qgroup : Option String := none
  /-- The subscription id. -/
  sid : String
  /-- Messages delivered on the subscription. -/
  msgs : Int
  /-- The subscription's maximum message count, when set. -/
  max : Option Int := none
  /-- The client connection id. -/
  cid : Nat
  deriving Repr, DecidableEq, BEq

namespace SubDetail

/-- Decode one subscription detail; `subject`, `sid`, `msgs` and `cid` are
required and the rest are optional. -/
def ofJson? (json : Json) : Except String SubDetail := do
  requireObject "sub detail" json
  let account ← optionalStringMember "sub detail" "account" json
  let account_tag ← optionalStringMember "sub detail" "account_tag" json
  let subject ← stringMember "sub detail" "subject" json
  let qgroup ← optionalStringMember "sub detail" "qgroup" json
  let sid ← stringMember "sub detail" "sid" json
  let msgs ← intMember "sub detail" "msgs" json
  let max ← optionalIntMember "sub detail" "max" json
  let cid ← natMember "sub detail" "cid" json
  pure
    { account := account
      account_tag := account_tag
      subject := subject
      qgroup := qgroup
      sid := sid
      msgs := msgs
      max := max
      cid := cid }

/-- Decode one subscription detail from a JSON document. -/
def ofJsonString? (text : String) : Except String SubDetail :=
  Json.parse text >>= ofJson?

instance : FromJson SubDetail := ⟨ofJson?⟩

end SubDetail

/-- The `SUBSZ` response (`Subsz` in `server/monitor.go`).

The embedded `SublistStats` contributes the required `num_subscriptions`; the
other sublist statistics are not modelled and are ignored. -/
structure Subsz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The total number of subscriptions. -/
  num_subscriptions : Nat
  /-- The total number of matching subscriptions. -/
  total : Int
  /-- The pagination offset. -/
  offset : Int
  /-- The page limit. -/
  limit : Int
  /-- The subscription detail page, when subscriptions were requested. -/
  subscriptions_list : Option (Array SubDetail) := none
  deriving Repr, DecidableEq, BEq

namespace Subsz

/-- Decode `Subsz`; required members are required and typed, the optional
subscription page is typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String Subsz := do
  requireObject "subsz" json
  let server_id ← stringMember "subsz" "server_id" json
  let now ← stringMember "subsz" "now" json
  let num_subscriptions ← natMember "subsz" "num_subscriptions" json
  let total ← intMember "subsz" "total" json
  let offset ← intMember "subsz" "offset" json
  let limit ← intMember "subsz" "limit" json
  let subscriptions_list ←
    optionalDecodedArrayMember "subsz" "subscriptions_list" json
  pure
    { server_id := server_id
      now := now
      num_subscriptions := num_subscriptions
      total := total
      offset := offset
      limit := limit
      subscriptions_list := subscriptions_list }

/-- Decode `Subsz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Subsz :=
  Json.parse text >>= ofJson?

instance : FromJson Subsz := ⟨ofJson?⟩

end Subsz

/-- The proxy description a client or leaf connection carries
(`ProxyInfo` in `server/monitor.go`). -/
structure ProxyInfo where
  /-- The proxy key. -/
  key : String
  deriving Repr, DecidableEq, BEq

namespace ProxyInfo

/-- Decode a proxy description; `key` is required. -/
def ofJson? (json : Json) : Except String ProxyInfo := do
  requireObject "proxy info" json
  let key ← stringMember "proxy info" "key" json
  pure { key := key }

/-- Decode a proxy description from a JSON document. -/
def ofJsonString? (text : String) : Except String ProxyInfo :=
  Json.parse text >>= ofJson?

instance : FromJson ProxyInfo := ⟨ofJson?⟩

end ProxyInfo

/-- One client connection's information (`ConnInfo` in `server/monitor.go`).

`cid`, `ip`, `port`, `start`, `last_activity`, `uptime`, `idle`,
`pending_bytes`, the message/byte counters and `subscriptions` are required;
every other modelled member is optional and omitted by the server when unset. -/
structure ConnInfo where
  /-- The connection id. -/
  cid : Nat
  /-- The connection kind (`Client`, `Leafnode`, …). -/
  kind : Option String := none
  /-- The client protocol type. -/
  client_type : Option String := none
  /-- The peer IP address. -/
  ip : String
  /-- The peer port. -/
  port : Int
  /-- When the connection started. -/
  start : String
  /-- The last activity time. -/
  last_activity : String
  /-- When the connection stopped, for a closed connection. -/
  stop : Option String := none
  /-- The close reason, for a closed connection. -/
  reason : Option String := none
  /-- The round-trip time. -/
  rtt : Option String := none
  /-- The connection uptime. -/
  uptime : String
  /-- The connection idle time. -/
  idle : String
  /-- Pending bytes. -/
  pending_bytes : Int
  /-- Received messages. -/
  in_msgs : Int
  /-- Sent messages. -/
  out_msgs : Int
  /-- Received bytes. -/
  in_bytes : Int
  /-- Sent bytes. -/
  out_bytes : Int
  /-- Stall count. -/
  stalls : Option Int := none
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- The client name. -/
  name : Option String := none
  /-- The client language. -/
  lang : Option String := none
  /-- The client version. -/
  version : Option String := none
  /-- The TLS version. -/
  tls_version : Option String := none
  /-- The TLS cipher suite. -/
  tls_cipher_suite : Option String := none
  /-- Whether TLS was negotiated first. -/
  tls_first : Option Bool := none
  /-- The authorized user. -/
  authorized_user : Option String := none
  /-- The account. -/
  account : Option String := none
  /-- The connection's subscription subjects. -/
  subscriptions_list : Option (Array String) := none
  /-- The connection's JWT. -/
  jwt : Option String := none
  /-- The JWT issuer key. -/
  issuer_key : Option String := none
  /-- The user's name tag. -/
  name_tag : Option String := none
  /-- The user's tags. -/
  tags : Option (Array String) := none
  /-- The MQTT client id. -/
  mqtt_client : Option String := none
  /-- The proxy description. -/
  proxy : Option ProxyInfo := none
  deriving Repr, DecidableEq, BEq

namespace ConnInfo

/-- Decode `ConnInfo`; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String ConnInfo := do
  requireObject "conn info" json
  let cid ← natMember "conn info" "cid" json
  let kind ← optionalStringMember "conn info" "kind" json
  let client_type ← optionalStringMember "conn info" "type" json
  let ip ← stringMember "conn info" "ip" json
  let port ← intMember "conn info" "port" json
  let start ← stringMember "conn info" "start" json
  let last_activity ← stringMember "conn info" "last_activity" json
  let stop ← optionalStringMember "conn info" "stop" json
  let reason ← optionalStringMember "conn info" "reason" json
  let rtt ← optionalStringMember "conn info" "rtt" json
  let uptime ← stringMember "conn info" "uptime" json
  let idle ← stringMember "conn info" "idle" json
  let pending_bytes ← intMember "conn info" "pending_bytes" json
  let in_msgs ← intMember "conn info" "in_msgs" json
  let out_msgs ← intMember "conn info" "out_msgs" json
  let in_bytes ← intMember "conn info" "in_bytes" json
  let out_bytes ← intMember "conn info" "out_bytes" json
  let stalls ← optionalIntMember "conn info" "stalls" json
  let subscriptions ← natMember "conn info" "subscriptions" json
  let name ← optionalStringMember "conn info" "name" json
  let lang ← optionalStringMember "conn info" "lang" json
  let version ← optionalStringMember "conn info" "version" json
  let tls_version ← optionalStringMember "conn info" "tls_version" json
  let tls_cipher_suite ←
    optionalStringMember "conn info" "tls_cipher_suite" json
  let tls_first ← optionalBoolMember "conn info" "tls_first" json
  let authorized_user ← optionalStringMember "conn info" "authorized_user" json
  let account ← optionalStringMember "conn info" "account" json
  let subscriptions_list ←
    optionalStringArrayMember "conn info" "subscriptions_list" json
  let jwt ← optionalStringMember "conn info" "jwt" json
  let issuer_key ← optionalStringMember "conn info" "issuer_key" json
  let name_tag ← optionalStringMember "conn info" "name_tag" json
  let tags ← optionalStringArrayMember "conn info" "tags" json
  let mqtt_client ← optionalStringMember "conn info" "mqtt_client" json
  let proxy ← optionalDecodedMember "conn info" "proxy" json
  pure
    { cid := cid
      kind := kind
      client_type := client_type
      ip := ip
      port := port
      start := start
      last_activity := last_activity
      stop := stop
      reason := reason
      rtt := rtt
      uptime := uptime
      idle := idle
      pending_bytes := pending_bytes
      in_msgs := in_msgs
      out_msgs := out_msgs
      in_bytes := in_bytes
      out_bytes := out_bytes
      stalls := stalls
      subscriptions := subscriptions
      name := name
      lang := lang
      version := version
      tls_version := tls_version
      tls_cipher_suite := tls_cipher_suite
      tls_first := tls_first
      authorized_user := authorized_user
      account := account
      subscriptions_list := subscriptions_list
      jwt := jwt
      issuer_key := issuer_key
      name_tag := name_tag
      tags := tags
      mqtt_client := mqtt_client
      proxy := proxy }

/-- Decode `ConnInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String ConnInfo :=
  Json.parse text >>= ofJson?

instance : FromJson ConnInfo := ⟨ofJson?⟩

end ConnInfo

/-- The `CONNZ` response (`Connz` in `server/monitor.go`). -/
structure Connz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The number of connections on this page. -/
  num_connections : Int
  /-- The total number of matching connections. -/
  total : Int
  /-- The pagination offset. -/
  offset : Int
  /-- The page limit. -/
  limit : Int
  /-- The connection list. -/
  connections : Array ConnInfo
  deriving Repr, DecidableEq, BEq

namespace Connz

/-- Decode `Connz`; the required members and the connection list are required
and typed, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String Connz := do
  requireObject "connz" json
  let server_id ← stringMember "connz" "server_id" json
  let now ← stringMember "connz" "now" json
  let num_connections ← intMember "connz" "num_connections" json
  let total ← intMember "connz" "total" json
  let offset ← intMember "connz" "offset" json
  let limit ← intMember "connz" "limit" json
  let connections ← decodedArrayMember "connz" "connections" json
  pure
    { server_id := server_id
      now := now
      num_connections := num_connections
      total := total
      offset := offset
      limit := limit
      connections := connections }

/-- Decode `Connz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Connz :=
  Json.parse text >>= ofJson?

instance : FromJson Connz := ⟨ofJson?⟩

end Connz

/-- An allow/deny subject permission list (`SubjectPermission` in
`server/auth.go`). -/
structure SubjectPermission where
  /-- Allowed subjects, when set. -/
  allow : Option (Array String) := none
  /-- Denied subjects, when set. -/
  deny : Option (Array String) := none
  deriving Repr, DecidableEq, BEq

namespace SubjectPermission

/-- Decode a subject permission object; both `allow` and `deny` are optional
string arrays. -/
def ofJson? (json : Json) : Except String SubjectPermission := do
  requireObject "subject permission" json
  let allow ← optionalStringArrayMember "subject permission" "allow" json
  let deny ← optionalStringArrayMember "subject permission" "deny" json
  pure { allow := allow, deny := deny }

/-- Decode a subject permission object from a JSON document. -/
def ofJsonString? (text : String) : Except String SubjectPermission :=
  Json.parse text >>= ofJson?

instance : FromJson SubjectPermission := ⟨ofJson?⟩

end SubjectPermission

/-- One route connection's information (`RouteInfo` in `server/monitor.go`). -/
structure RouteInfo where
  /-- The local route id. -/
  rid : Nat
  /-- The remote server id. -/
  remote_id : String
  /-- The remote server name. -/
  remote_name : String
  /-- Whether this server solicited the route. -/
  did_solicit : Bool
  /-- Whether the route is configured explicitly. -/
  is_configured : Bool
  /-- The remote IP address. -/
  ip : String
  /-- The remote port. -/
  port : Int
  /-- When the route started. -/
  start : String
  /-- The last activity time. -/
  last_activity : String
  /-- The round-trip time. -/
  rtt : Option String := none
  /-- The route uptime. -/
  uptime : String
  /-- The route idle time. -/
  idle : String
  /-- The route's import permissions. -/
  import_permissions : Option SubjectPermission := none
  /-- The route's export permissions. -/
  export_permissions : Option SubjectPermission := none
  /-- Pending bytes. -/
  pending_size : Int
  /-- Received messages. -/
  in_msgs : Int
  /-- Sent messages. -/
  out_msgs : Int
  /-- Received bytes. -/
  in_bytes : Int
  /-- Sent bytes. -/
  out_bytes : Int
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- The route's subscription subjects. -/
  subscriptions_list : Option (Array String) := none
  /-- The route's subscription details. -/
  subscriptions_list_detail : Option (Array SubDetail) := none
  /-- The account. -/
  account : Option String := none
  /-- The negotiated compression. -/
  compression : Option String := none
  deriving Repr, DecidableEq, BEq

namespace RouteInfo

/-- Decode `RouteInfo`; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String RouteInfo := do
  requireObject "route info" json
  let rid ← natMember "route info" "rid" json
  let remote_id ← stringMember "route info" "remote_id" json
  let remote_name ← stringMember "route info" "remote_name" json
  let did_solicit ← boolMember "route info" "did_solicit" json
  let is_configured ← boolMember "route info" "is_configured" json
  let ip ← stringMember "route info" "ip" json
  let port ← intMember "route info" "port" json
  let start ← stringMember "route info" "start" json
  let last_activity ← stringMember "route info" "last_activity" json
  let rtt ← optionalStringMember "route info" "rtt" json
  let uptime ← stringMember "route info" "uptime" json
  let idle ← stringMember "route info" "idle" json
  let import_permissions ←
    optionalDecodedMember "route info" "import" json
  let export_permissions ←
    optionalDecodedMember "route info" "export" json
  let pending_size ← intMember "route info" "pending_size" json
  let in_msgs ← intMember "route info" "in_msgs" json
  let out_msgs ← intMember "route info" "out_msgs" json
  let in_bytes ← intMember "route info" "in_bytes" json
  let out_bytes ← intMember "route info" "out_bytes" json
  let subscriptions ← natMember "route info" "subscriptions" json
  let subscriptions_list ←
    optionalStringArrayMember "route info" "subscriptions_list" json
  let subscriptions_list_detail ←
    optionalDecodedArrayMember "route info" "subscriptions_list_detail" json
  let account ← optionalStringMember "route info" "account" json
  let compression ← optionalStringMember "route info" "compression" json
  pure
    { rid := rid
      remote_id := remote_id
      remote_name := remote_name
      did_solicit := did_solicit
      is_configured := is_configured
      ip := ip
      port := port
      start := start
      last_activity := last_activity
      rtt := rtt
      uptime := uptime
      idle := idle
      import_permissions := import_permissions
      export_permissions := export_permissions
      pending_size := pending_size
      in_msgs := in_msgs
      out_msgs := out_msgs
      in_bytes := in_bytes
      out_bytes := out_bytes
      subscriptions := subscriptions
      subscriptions_list := subscriptions_list
      subscriptions_list_detail := subscriptions_list_detail
      account := account
      compression := compression }

/-- Decode `RouteInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String RouteInfo :=
  Json.parse text >>= ofJson?

instance : FromJson RouteInfo := ⟨ofJson?⟩

end RouteInfo

/-- The `ROUTEZ` response (`Routez` in `server/monitor.go`). -/
structure Routez where
  /-- The server id. -/
  server_id : String
  /-- The server name. -/
  server_name : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The number of routes. -/
  num_routes : Int
  /-- The route list. -/
  routes : Array RouteInfo
  /-- Cluster permissions imported by this server. -/
  import_permissions : Option SubjectPermission := none
  /-- Cluster permissions exported by this server. -/
  export_permissions : Option SubjectPermission := none
  deriving Repr, DecidableEq, BEq

namespace Routez

/-- Decode `Routez`; required members are required and typed, the optional
permission objects are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String Routez := do
  requireObject "routez" json
  let server_id ← stringMember "routez" "server_id" json
  let server_name ← stringMember "routez" "server_name" json
  let now ← stringMember "routez" "now" json
  let num_routes ← intMember "routez" "num_routes" json
  let routes ← decodedArrayMember "routez" "routes" json
  let import_permissions ← optionalDecodedMember "routez" "import" json
  let export_permissions ← optionalDecodedMember "routez" "export" json
  pure
    { server_id := server_id
      server_name := server_name
      now := now
      num_routes := num_routes
      routes := routes
      import_permissions := import_permissions
      export_permissions := export_permissions }

/-- Decode `Routez` from a JSON document. -/
def ofJsonString? (text : String) : Except String Routez :=
  Json.parse text >>= ofJson?

instance : FromJson Routez := ⟨ofJson?⟩

end Routez

/-- The `GATEWAYZ` response (`Gatewayz` in `server/monitor.go`).

The outbound and inbound gateway maps are required objects kept as raw JSON;
the typed top-level identity fields are the modelled surface. -/
structure Gatewayz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The server name, when reported. -/
  name : Option String := none
  /-- The server host, when reported. -/
  host : Option String := none
  /-- The server port, when reported. -/
  port : Option Int := none
  /-- Outbound gateway map, kept as its raw JSON object. -/
  outbound_gateways : Json
  /-- Inbound gateway map, kept as its raw JSON object. -/
  inbound_gateways : Json
  deriving BEq

namespace Gatewayz

/-- Decode `Gatewayz`; the outbound and inbound maps must be JSON objects and
unknown members are ignored. -/
def ofJson? (json : Json) : Except String Gatewayz := do
  requireObject "gatewayz" json
  let server_id ← stringMember "gatewayz" "server_id" json
  let now ← stringMember "gatewayz" "now" json
  let name ← optionalStringMember "gatewayz" "name" json
  let host ← optionalStringMember "gatewayz" "host" json
  let port ← optionalIntMember "gatewayz" "port" json
  let outbound_gateways ←
    rawObjectMember "gatewayz" "outbound_gateways" json
  let inbound_gateways ← rawObjectMember "gatewayz" "inbound_gateways" json
  pure
    { server_id := server_id
      now := now
      name := name
      host := host
      port := port
      outbound_gateways := outbound_gateways
      inbound_gateways := inbound_gateways }

/-- Decode `Gatewayz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Gatewayz :=
  Json.parse text >>= ofJson?

instance : FromJson Gatewayz := ⟨ofJson?⟩

end Gatewayz

/-- One leaf-node connection's information (`LeafInfo` in
`server/monitor.go`). -/
structure LeafInfo where
  /-- The connection id. -/
  id : Nat
  /-- The leaf remote name. -/
  name : String
  /-- Whether the leaf connection is a spoke. -/
  is_spoke : Bool
  /-- Whether the leaf connection is isolated. -/
  is_isolated : Option Bool := none
  /-- The account. -/
  account : String
  /-- The remote IP address. -/
  ip : String
  /-- The remote port. -/
  port : Int
  /-- The round-trip time, when reported. -/
  rtt : Option String := none
  /-- Received messages. -/
  in_msgs : Int
  /-- Sent messages. -/
  out_msgs : Int
  /-- Received bytes. -/
  in_bytes : Int
  /-- Sent bytes. -/
  out_bytes : Int
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- The leaf connection's subscription subjects. -/
  subscriptions_list : Option (Array String) := none
  /-- The negotiated compression. -/
  compression : Option String := none
  /-- Whether the leaf connection is a websocket connection. -/
  websocket : Option Bool := none
  /-- The proxy description. -/
  proxy : Option ProxyInfo := none
  deriving Repr, DecidableEq, BEq

namespace LeafInfo

/-- Decode `LeafInfo`; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String LeafInfo := do
  requireObject "leaf info" json
  let id ← natMember "leaf info" "id" json
  let name ← stringMember "leaf info" "name" json
  let is_spoke ← boolMember "leaf info" "is_spoke" json
  let is_isolated ← optionalBoolMember "leaf info" "is_isolated" json
  let account ← stringMember "leaf info" "account" json
  let ip ← stringMember "leaf info" "ip" json
  let port ← intMember "leaf info" "port" json
  let rtt ← optionalStringMember "leaf info" "rtt" json
  let in_msgs ← intMember "leaf info" "in_msgs" json
  let out_msgs ← intMember "leaf info" "out_msgs" json
  let in_bytes ← intMember "leaf info" "in_bytes" json
  let out_bytes ← intMember "leaf info" "out_bytes" json
  let subscriptions ← natMember "leaf info" "subscriptions" json
  let subscriptions_list ←
    optionalStringArrayMember "leaf info" "subscriptions_list" json
  let compression ← optionalStringMember "leaf info" "compression" json
  let websocket ← optionalBoolMember "leaf info" "websocket" json
  let proxy ← optionalDecodedMember "leaf info" "proxy" json
  pure
    { id := id
      name := name
      is_spoke := is_spoke
      is_isolated := is_isolated
      account := account
      ip := ip
      port := port
      rtt := rtt
      in_msgs := in_msgs
      out_msgs := out_msgs
      in_bytes := in_bytes
      out_bytes := out_bytes
      subscriptions := subscriptions
      subscriptions_list := subscriptions_list
      compression := compression
      websocket := websocket
      proxy := proxy }

/-- Decode `LeafInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String LeafInfo :=
  Json.parse text >>= ofJson?

instance : FromJson LeafInfo := ⟨ofJson?⟩

end LeafInfo

/-- The `LEAFZ` response (`Leafz` in `server/monitor.go`). -/
structure Leafz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The number of leaf connections. -/
  leafnodes : Int
  /-- The leaf connection list. -/
  leafs : Array LeafInfo
  deriving Repr, DecidableEq, BEq

namespace Leafz

/-- Decode `Leafz`; required members are required and typed and unknown
members are ignored. -/
def ofJson? (json : Json) : Except String Leafz := do
  requireObject "leafz" json
  let server_id ← stringMember "leafz" "server_id" json
  let now ← stringMember "leafz" "now" json
  let leafnodes ← intMember "leafz" "leafnodes" json
  let leafs ← decodedArrayMember "leafz" "leafs" json
  pure
    { server_id := server_id
      now := now
      leafnodes := leafnodes
      leafs := leafs }

/-- Decode `Leafz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Leafz :=
  Json.parse text >>= ofJson?

instance : FromJson Leafz := ⟨ofJson?⟩

end Leafz

/-- One account's information (`AccountInfo` in `server/monitor.go`). -/
structure AccountInfo where
  /-- The account name. -/
  account_name : String
  /-- When the account was last updated, when reported. -/
  update_time : Option String := none
  /-- Whether the account is the system account, when reported. -/
  is_system : Option Bool := none
  /-- Whether the account is expired. -/
  expired : Bool
  /-- Whether the account claims are complete. -/
  complete : Bool
  /-- Whether JetStream is enabled for the account. -/
  jetstream_enabled : Bool
  /-- Local leaf-node connections. -/
  leafnode_connections : Int
  /-- Local client connections. -/
  client_connections : Int
  /-- Active subscriptions. -/
  subscriptions : Nat
  /-- The account's subject mappings, kept as raw JSON. -/
  mappings : Option Json := none
  /-- The account's exports, kept as raw JSON. -/
  exports : Option Json := none
  /-- The account's imports, kept as raw JSON. -/
  imports : Option Json := none
  /-- The account's JWT, when present. -/
  jwt : Option String := none
  /-- The JWT issuer key, when present. -/
  issuer_key : Option String := none
  /-- The account's name tag, when present. -/
  name_tag : Option String := none
  /-- The account's tags, when present. -/
  tags : Option (Array String) := none
  /-- The account JWT validation results, kept as raw JSON. -/
  validation_result_jwt : Option Json := none
  /-- Revoked users, kept as raw JSON. -/
  revoked_user : Option Json := none
  /-- The account's sublist statistics, kept as raw JSON. -/
  sublist_stats : Option Json := none
  /-- The account's response permissions, kept as raw JSON. -/
  responses : Option Json := none
  /-- The decoded account JWT, kept as raw JSON. -/
  decoded_jwt : Option Json := none
  deriving BEq

namespace AccountInfo

/-- Decode `AccountInfo`; required members are required and typed, optional
members are typed when present (complex structures kept as raw JSON of their
reported JSON kind), and unknown members are ignored. -/
def ofJson? (json : Json) : Except String AccountInfo := do
  requireObject "account info" json
  let account_name ← stringMember "account info" "account_name" json
  let update_time ← optionalStringMember "account info" "update_time" json
  let is_system ← optionalBoolMember "account info" "is_system" json
  let expired ← boolMember "account info" "expired" json
  let complete ← boolMember "account info" "complete" json
  let jetstream_enabled ←
    boolMember "account info" "jetstream_enabled" json
  let leafnode_connections ←
    intMember "account info" "leafnode_connections" json
  let client_connections ←
    intMember "account info" "client_connections" json
  let subscriptions ← natMember "account info" "subscriptions" json
  let mappings ← optionalObjectJsonMember "account info" "mappings" json
  let exports ← optionalArrayJsonMember "account info" "exports" json
  let imports ← optionalArrayJsonMember "account info" "imports" json
  let jwt ← optionalStringMember "account info" "jwt" json
  let issuer_key ← optionalStringMember "account info" "issuer_key" json
  let name_tag ← optionalStringMember "account info" "name_tag" json
  let tags ← optionalStringArrayMember "account info" "tags" json
  let validation_result_jwt ←
    optionalArrayJsonMember "account info" "validation_result_jwt" json
  let revoked_user ←
    optionalObjectJsonMember "account info" "revoked_user" json
  let sublist_stats ←
    optionalObjectJsonMember "account info" "sublist_stats" json
  let responses ← optionalObjectJsonMember "account info" "responses" json
  let decoded_jwt ← optionalObjectJsonMember "account info" "decoded_jwt" json
  pure
    { account_name := account_name
      update_time := update_time
      is_system := is_system
      expired := expired
      complete := complete
      jetstream_enabled := jetstream_enabled
      leafnode_connections := leafnode_connections
      client_connections := client_connections
      subscriptions := subscriptions
      mappings := mappings
      exports := exports
      imports := imports
      jwt := jwt
      issuer_key := issuer_key
      name_tag := name_tag
      tags := tags
      validation_result_jwt := validation_result_jwt
      revoked_user := revoked_user
      sublist_stats := sublist_stats
      responses := responses
      decoded_jwt := decoded_jwt }

/-- Decode `AccountInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountInfo :=
  Json.parse text >>= ofJson?

instance : FromJson AccountInfo := ⟨ofJson?⟩

end AccountInfo

/-- The `ACCOUNTZ` response (`Accountz` in `server/monitor.go`). -/
structure Accountz where
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- The system account name, when reported. -/
  system_account : Option String := none
  /-- The account name listing, when reported. -/
  accounts : Option (Array String) := none
  /-- One account's detail, when requested. -/
  account_detail : Option AccountInfo := none
  deriving BEq

namespace Accountz

/-- Decode `Accountz`; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String Accountz := do
  requireObject "accountz" json
  let server_id ← stringMember "accountz" "server_id" json
  let now ← stringMember "accountz" "now" json
  let system_account ←
    optionalStringMember "accountz" "system_account" json
  let accounts ← optionalStringArrayMember "accountz" "accounts" json
  let account_detail ←
    optionalDecodedMember "accountz" "account_detail" json
  pure
    { server_id := server_id
      now := now
      system_account := system_account
      accounts := accounts
      account_detail := account_detail }

/-- Decode `Accountz` from a JSON document. -/
def ofJsonString? (text : String) : Except String Accountz :=
  Json.parse text >>= ofJson?

instance : FromJson Accountz := ⟨ofJson?⟩

end Accountz

/-- JetStream API counters (`JetStreamAPIStats` in `server/jetstream.go`). -/
structure JetStreamAPIStats where
  /-- The API maturity level. -/
  level : Int
  /-- Total API requests handled. -/
  total : Nat
  /-- Failed API requests. -/
  errors : Nat
  /-- In-flight API requests, omitted by some endpoints. -/
  inflight : Option Nat := none
  deriving Repr, DecidableEq, BEq

namespace JetStreamAPIStats

/-- Decode the API counters; `level`, `total` and `errors` are required and
`inflight` is optional. -/
def ofJson? (json : Json) : Except String JetStreamAPIStats := do
  requireObject "jetstream api stats" json
  let level ← intMember "jetstream api stats" "level" json
  let total ← natMember "jetstream api stats" "total" json
  let errors ← natMember "jetstream api stats" "errors" json
  let inflight ← optionalNatMember "jetstream api stats" "inflight" json
  pure { level := level, total := total, errors := errors, inflight := inflight }

/-- Decode the API counters from a JSON document. -/
def ofJsonString? (text : String) : Except String JetStreamAPIStats :=
  Json.parse text >>= ofJson?

instance : FromJson JetStreamAPIStats := ⟨ofJson?⟩

end JetStreamAPIStats

/-- JetStream usage statistics (`JetStreamStats` in `server/jetstream.go`).

The structure's members are flat on the wire where the Go struct embeds it
(`JSInfo` and `AccountDetail`); these decoders read them from the enclosing
object. -/
structure JetStreamStats where
  /-- Memory used in bytes. -/
  memory : Nat
  /-- File storage used in bytes. -/
  storage : Nat
  /-- Reserved memory in bytes. -/
  reserved_memory : Nat
  /-- Reserved storage in bytes. -/
  reserved_storage : Nat
  /-- Accounts with JetStream enabled. -/
  accounts : Int
  /-- High-availability assets. -/
  ha_assets : Int
  /-- API counters. -/
  api : JetStreamAPIStats
  deriving Repr, DecidableEq, BEq

namespace JetStreamStats

/-- Decode the JetStream statistics fields from an object that carries them at
top level. -/
private def decode (label : String) (json : Json) : Except String JetStreamStats := do
  let memory ← natMember label "memory" json
  let storage ← natMember label "storage" json
  let reserved_memory ← natMember label "reserved_memory" json
  let reserved_storage ← natMember label "reserved_storage" json
  let accounts ← intMember label "accounts" json
  let ha_assets ← intMember label "ha_assets" json
  let api ← decodedMember label "api" json
  pure
    { memory := memory
      storage := storage
      reserved_memory := reserved_memory
      reserved_storage := reserved_storage
      accounts := accounts
      ha_assets := ha_assets
      api := api }

/-- Decode `JetStreamStats` from a JSON object. -/
def ofJson? (json : Json) : Except String JetStreamStats := do
  requireObject "jetstream stats" json
  decode "jetstream stats" json

/-- Decode `JetStreamStats` from a JSON document. -/
def ofJsonString? (text : String) : Except String JetStreamStats :=
  Json.parse text >>= ofJson?

instance : FromJson JetStreamStats := ⟨ofJson?⟩

/-- Decode the JetStream statistics fields from the enclosing object under
another label, for records that embed them. -/
def ofEmbedded? (label : String) (json : Json) : Except String JetStreamStats :=
  decode label json

end JetStreamStats

/-- One account's JetStream detail (`AccountDetail` in `server/monitor.go`,
returned in `JSZ` `account_details` and as the `<account>.JSZ` reply).

The Go struct embeds `JetStreamStats`, whose `accounts` and `ha_assets`
members are ignored here; the modelled members are the account identity, its
memory/storage totals and its API counters. -/
structure AccountDetail where
  /-- The account name. -/
  name : String
  /-- The account id (the public key or tag). -/
  id : String
  /-- Memory used in bytes. -/
  memory : Nat
  /-- Storage used in bytes. -/
  storage : Nat
  /-- Reserved memory in bytes. -/
  reserved_memory : Nat
  /-- Reserved storage in bytes. -/
  reserved_storage : Nat
  /-- API counters. -/
  api : JetStreamAPIStats
  deriving Repr, DecidableEq, BEq

namespace AccountDetail

/-- Decode an account's JetStream detail; `name`, `id`, the memory/storage
totals and `api` are required and unknown members are ignored. -/
def ofJson? (json : Json) : Except String AccountDetail := do
  requireObject "account detail" json
  let name ← stringMember "account detail" "name" json
  let id ← stringMember "account detail" "id" json
  let memory ← natMember "account detail" "memory" json
  let storage ← natMember "account detail" "storage" json
  let reserved_memory ← natMember "account detail" "reserved_memory" json
  let reserved_storage ← natMember "account detail" "reserved_storage" json
  let api ← decodedMember "account detail" "api" json
  pure
    { name := name
      id := id
      memory := memory
      storage := storage
      reserved_memory := reserved_memory
      reserved_storage := reserved_storage
      api := api }

/-- Decode an account's JetStream detail from a JSON document. -/
def ofJsonString? (text : String) : Except String AccountDetail :=
  Json.parse text >>= ofJson?

instance : FromJson AccountDetail := ⟨ofJson?⟩

end AccountDetail

/-- The `JSZ` response (`JSInfo` in `server/monitor.go`), with the embedded
`JetStreamStats` fields flattened onto the record. -/
structure JSInfo where
  /-- Memory used in bytes. -/
  memory : Nat
  /-- File storage used in bytes. -/
  storage : Nat
  /-- Reserved memory in bytes. -/
  reserved_memory : Nat
  /-- Reserved storage in bytes. -/
  reserved_storage : Nat
  /-- Accounts with JetStream enabled. -/
  accounts : Int
  /-- High-availability assets. -/
  ha_assets : Int
  /-- API counters. -/
  api : JetStreamAPIStats
  /-- The server id. -/
  server_id : String
  /-- The current time, as the RFC 3339 string sent. -/
  now : String
  /-- Whether JetStream is disabled, when reported. -/
  disabled : Option Bool := none
  /-- JetStream configuration, kept as raw JSON. -/
  config : Option Json := none
  /-- JetStream limits, kept as raw JSON. -/
  limits : Option Json := none
  /-- The number of streams. -/
  streams : Int
  /-- Streams this server leads, when reported. -/
  streams_leader : Option Int := none
  /-- The number of consumers. -/
  consumers : Int
  /-- Consumers this server leads, when reported. -/
  consumers_leader : Option Int := none
  /-- Total messages. -/
  messages : Nat
  /-- Total payload bytes. -/
  bytes : Nat
  /-- Meta cluster information, kept as raw JSON. -/
  meta_cluster : Option Json := none
  /-- Per-account details, when requested. -/
  account_details : Option (Array AccountDetail) := none
  /-- Total accounts or entries. -/
  total : Int
  deriving BEq

namespace JSInfo

/-- Decode `JSInfo`; the JetStream statistics fields, `server_id`, `now`,
`streams`, `consumers`, `messages`, `bytes` and `total` are required, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String JSInfo := do
  requireObject "js info" json
  let stats ← JetStreamStats.ofEmbedded? "js info" json
  let server_id ← stringMember "js info" "server_id" json
  let now ← stringMember "js info" "now" json
  let disabled ← optionalBoolMember "js info" "disabled" json
  let config ← optionalObjectJsonMember "js info" "config" json
  let limits ← optionalObjectJsonMember "js info" "limits" json
  let streams ← intMember "js info" "streams" json
  let streams_leader ← optionalIntMember "js info" "streams_leader" json
  let consumers ← intMember "js info" "consumers" json
  let consumers_leader ← optionalIntMember "js info" "consumers_leader" json
  let messages ← natMember "js info" "messages" json
  let bytes ← natMember "js info" "bytes" json
  let meta_cluster ← optionalObjectJsonMember "js info" "meta_cluster" json
  let account_details ←
    optionalDecodedArrayMember "js info" "account_details" json
  let total ← intMember "js info" "total" json
  pure
    { memory := stats.memory
      storage := stats.storage
      reserved_memory := stats.reserved_memory
      reserved_storage := stats.reserved_storage
      accounts := stats.accounts
      ha_assets := stats.ha_assets
      api := stats.api
      server_id := server_id
      now := now
      disabled := disabled
      config := config
      limits := limits
      streams := streams
      streams_leader := streams_leader
      consumers := consumers
      consumers_leader := consumers_leader
      messages := messages
      bytes := bytes
      meta_cluster := meta_cluster
      account_details := account_details
      total := total }

/-- Decode `JSInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String JSInfo :=
  Json.parse text >>= ofJson?

instance : FromJson JSInfo := ⟨ofJson?⟩

end JSInfo

/-- One health-check error (`HealthzError` in `server/monitor.go`).

`type` arrives as the server's string name (`CONNECTION`, `BAD_REQUEST`,
`JETSTREAM`, `ACCOUNT`, `STREAM`, `CONSUMER`); it is kept as a string so a
newer server's kind is not refused. -/
structure HealthzError where
  /-- The error kind string. -/
  error_type : String
  /-- The account involved, when known. -/
  account : Option String := none
  /-- The stream involved, when known. -/
  stream : Option String := none
  /-- The consumer involved, when known. -/
  consumer : Option String := none
  /-- The error description, when present. -/
  error : Option String := none
  deriving Repr, DecidableEq, BEq

namespace HealthzError

/-- Decode one health-check error; `type` is required and the rest are
optional. -/
def ofJson? (json : Json) : Except String HealthzError := do
  requireObject "healthz error" json
  let error_type ← stringMember "healthz error" "type" json
  let account ← optionalStringMember "healthz error" "account" json
  let stream ← optionalStringMember "healthz error" "stream" json
  let consumer ← optionalStringMember "healthz error" "consumer" json
  let error ← optionalStringMember "healthz error" "error" json
  pure
    { error_type := error_type
      account := account
      stream := stream
      consumer := consumer
      error := error }

/-- Decode one health-check error from a JSON document. -/
def ofJsonString? (text : String) : Except String HealthzError :=
  Json.parse text >>= ofJson?

instance : FromJson HealthzError := ⟨ofJson?⟩

end HealthzError

/-- The `HEALTHZ` response (`HealthStatus` in `server/monitor.go`). -/
structure HealthStatus where
  /-- The overall status (`ok`, `error`, …). -/
  status : String
  /-- The HTTP-like status code, when reported. -/
  status_code : Option Int := none
  /-- The top-level error description, when present. -/
  error : Option String := none
  /-- Detailed errors, when requested and present. -/
  errors : Option (Array HealthzError) := none
  deriving Repr, DecidableEq, BEq

namespace HealthStatus

/-- Decode `HealthStatus`; `status` is required, optionals are typed when
present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String HealthStatus := do
  requireObject "health status" json
  let status ← stringMember "health status" "status" json
  let status_code ← optionalIntMember "health status" "status_code" json
  let error ← optionalStringMember "health status" "error" json
  let errors ← optionalDecodedArrayMember "health status" "errors" json
  pure
    { status := status
      status_code := status_code
      error := error
      errors := errors }

/-- Decode `HealthStatus` from a JSON document. -/
def ofJsonString? (text : String) : Except String HealthStatus :=
  Json.parse text >>= ofJson?

instance : FromJson HealthStatus := ⟨ofJson?⟩

end HealthStatus

/-- The `EXPVARZ` response (`ExpvarzStatus` in `server/monitor.go`): the raw
`memstats` object and `cmdline` array expvar values. -/
structure ExpvarzStatus where
  /-- The raw `memstats` expvar object. -/
  memstats : Json
  /-- The raw `cmdline` expvar array. -/
  cmdline : Json
  deriving BEq

namespace ExpvarzStatus

/-- Decode `ExpvarzStatus`; both `memstats` (object) and `cmdline` (array) are
required and their contents are kept as raw JSON. -/
def ofJson? (json : Json) : Except String ExpvarzStatus := do
  requireObject "expvarz status" json
  let memstats ← rawObjectMember "expvarz status" "memstats" json
  let cmdline ← rawArrayMember "expvarz status" "cmdline" json
  pure { memstats := memstats, cmdline := cmdline }

/-- Decode `ExpvarzStatus` from a JSON document. -/
def ofJsonString? (text : String) : Except String ExpvarzStatus :=
  Json.parse text >>= ofJson?

instance : FromJson ExpvarzStatus := ⟨ofJson?⟩

end ExpvarzStatus

/-- One IP queue's counts (`IpqueueszStatusIPQ` in `server/monitor.go`). -/
structure IpqueueszEntry where
  /-- Pending items. -/
  pending : Int
  /-- Items in progress, when reported. -/
  in_progress : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace IpqueueszEntry

/-- Decode one IP queue's counts; `pending` is required and `in_progress` is
optional. -/
def ofJson? (json : Json) : Except String IpqueueszEntry := do
  requireObject "ipqueuesz entry" json
  let pending ← intMember "ipqueuesz entry" "pending" json
  let in_progress ←
    optionalIntMember "ipqueuesz entry" "in_progress" json
  pure { pending := pending, in_progress := in_progress }

/-- Decode one IP queue's counts from a JSON document. -/
def ofJsonString? (text : String) : Except String IpqueueszEntry :=
  Json.parse text >>= ofJson?

instance : FromJson IpqueueszEntry := ⟨ofJson?⟩

end IpqueueszEntry

/-- The `IPQUEUESZ` response (`IpqueueszStatus` in `server/monitor.go`): a map
from queue name to its counts, in deterministic key order. -/
structure IpqueueszStatus where
  /-- The queue entries by name. -/
  entries : List (String × IpqueueszEntry) := []
  deriving Repr, DecidableEq, BEq

namespace IpqueueszStatus

/-- Decode `IpqueueszStatus`; the top level must be a JSON object and every
value a valid queue entry. -/
def ofJson? (json : Json) : Except String IpqueueszStatus := do
  match json.getObj? with
  | .error _ =>
    throw s!"ipqueuesz status must be a JSON object; got {json.compress}"
  | .ok map =>
    let entries ← map.toList.mapM fun (name, value) => do
      match IpqueueszEntry.ofJson? value with
      | .ok entry => pure (name, entry)
      | .error message => throw s!"ipqueuesz status entry {name}: {message}"
    pure { entries := entries }

/-- Decode `IpqueueszStatus` from a JSON document. -/
def ofJsonString? (text : String) : Except String IpqueueszStatus :=
  Json.parse text >>= ofJson?

instance : FromJson IpqueueszStatus := ⟨ofJson?⟩

end IpqueueszStatus

/-- One Raft group's state (`RaftzGroup` in `server/monitor.go`).

The required members are the group's identity, state, sizes, indices and
queues; the optional members decode to `none` when absent.  `wal` and `peers`
are kept as raw JSON objects and `wal_error` as any non-null JSON value. -/
structure RaftzGroup where
  /-- The Raft group id. -/
  id : String
  /-- The Raft state name. -/
  state : String
  /-- The group size. -/
  size : Int
  /-- The quorum size needed. -/
  quorum_needed : Int
  /-- The committed index. -/
  committed : Nat
  /-- The applied index. -/
  applied : Nat
  /-- Whether the group ever had a leader. -/
  ever_had_leader : Bool
  /-- The current term. -/
  term : Nat
  /-- The previous term. -/
  pterm : Nat
  /-- The previous index. -/
  pindex : Nat
  /-- Whether this is the system account's group. -/
  system_account : Bool
  /-- The traffic account name. -/
  traffic_account : String
  /-- Proposal queue length. -/
  ipq_proposal_len : Int
  /-- Entry queue length. -/
  ipq_entry_len : Int
  /-- Response queue length. -/
  ipq_resp_len : Int
  /-- Apply queue length. -/
  ipq_apply_len : Int
  /-- Whether this is an observer, when reported. -/
  observer : Option Bool := none
  /-- Whether the group is paused, when reported. -/
  paused : Option Bool := none
  /-- Whether the group overran, when reported. -/
  overrun : Option Bool := none
  /-- Overrun count, when reported. -/
  overrun_count : Option Nat := none
  /-- Whether the group is catching up, when reported. -/
  catching_up : Option Bool := none
  /-- The leader server name, when reported. -/
  leader : Option String := none
  /-- When the leader was elected, when reported. -/
  leader_since : Option String := none
  /-- The voted-for server, when reported. -/
  voted_for : Option String := none
  /-- The WAL state object, kept as raw JSON. -/
  wal : Option Json := none
  /-- The WAL error, kept as raw JSON. -/
  wal_error : Option Json := none
  /-- The peer map, kept as raw JSON. -/
  peers : Option Json := none
  deriving BEq

namespace RaftzGroup

/-- Decode one Raft group; required members are required and typed, optional
members are typed when present, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String RaftzGroup := do
  requireObject "raftz group" json
  let id ← stringMember "raftz group" "id" json
  let state ← stringMember "raftz group" "state" json
  let size ← intMember "raftz group" "size" json
  let quorum_needed ← intMember "raftz group" "quorum_needed" json
  let committed ← natMember "raftz group" "committed" json
  let applied ← natMember "raftz group" "applied" json
  let ever_had_leader ← boolMember "raftz group" "ever_had_leader" json
  let term ← natMember "raftz group" "term" json
  let pterm ← natMember "raftz group" "pterm" json
  let pindex ← natMember "raftz group" "pindex" json
  let system_account ← boolMember "raftz group" "system_account" json
  let traffic_account ← stringMember "raftz group" "traffic_account" json
  let ipq_proposal_len ← intMember "raftz group" "ipq_proposal_len" json
  let ipq_entry_len ← intMember "raftz group" "ipq_entry_len" json
  let ipq_resp_len ← intMember "raftz group" "ipq_resp_len" json
  let ipq_apply_len ← intMember "raftz group" "ipq_apply_len" json
  let observer ← optionalBoolMember "raftz group" "observer" json
  let paused ← optionalBoolMember "raftz group" "paused" json
  let overrun ← optionalBoolMember "raftz group" "overrun" json
  let overrun_count ← optionalNatMember "raftz group" "overrun_count" json
  let catching_up ← optionalBoolMember "raftz group" "catching_up" json
  let leader ← optionalStringMember "raftz group" "leader" json
  let leader_since ← optionalStringMember "raftz group" "leader_since" json
  let voted_for ← optionalStringMember "raftz group" "voted_for" json
  let wal ← optionalObjectJsonMember "raftz group" "wal" json
  let wal_error ← optionalNonNullJsonMember "raftz group" "wal_error" json
  let peers ← optionalObjectJsonMember "raftz group" "peers" json
  pure
    { id := id
      state := state
      size := size
      quorum_needed := quorum_needed
      committed := committed
      applied := applied
      ever_had_leader := ever_had_leader
      term := term
      pterm := pterm
      pindex := pindex
      system_account := system_account
      traffic_account := traffic_account
      ipq_proposal_len := ipq_proposal_len
      ipq_entry_len := ipq_entry_len
      ipq_resp_len := ipq_resp_len
      ipq_apply_len := ipq_apply_len
      observer := observer
      paused := paused
      overrun := overrun
      overrun_count := overrun_count
      catching_up := catching_up
      leader := leader
      leader_since := leader_since
      voted_for := voted_for
      wal := wal
      wal_error := wal_error
      peers := peers }

/-- Decode one Raft group from a JSON document. -/
def ofJsonString? (text : String) : Except String RaftzGroup :=
  Json.parse text >>= ofJson?

instance : FromJson RaftzGroup := ⟨ofJson?⟩

end RaftzGroup

/-- The `RAFTZ` response (`RaftzStatus` in `server/monitor.go`): a map from
account name to group name to group state, in deterministic key order. -/
structure RaftzStatus where
  /-- The accounts and their groups. -/
  entries : List (String × List (String × RaftzGroup)) := []
  deriving BEq

namespace RaftzStatus

/-- Decode `RaftzStatus`; the top level is a JSON object of account objects of
group objects. -/
def ofJson? (json : Json) : Except String RaftzStatus := do
  match json.getObj? with
  | .error _ =>
    throw s!"raftz status must be a JSON object; got {json.compress}"
  | .ok accounts =>
    let entries ← accounts.toList.mapM fun (accountName, groupsJson) => do
      match groupsJson.getObj? with
      | .error _ =>
        throw s!"raftz status account {accountName} must be a JSON object; \
          got {groupsJson.compress}"
      | .ok groups =>
        let decoded ← groups.toList.mapM fun (groupName, groupJson) => do
          match RaftzGroup.ofJson? groupJson with
          | .ok group => pure (groupName, group)
          | .error message =>
            throw s!"raftz status account {accountName} group {groupName}: {message}"
        pure (accountName, decoded)
    pure { entries := entries }

/-- Decode `RaftzStatus` from a JSON document. -/
def ofJsonString? (text : String) : Except String RaftzStatus :=
  Json.parse text >>= ofJson?

instance : FromJson RaftzStatus := ⟨ofJson?⟩

end RaftzStatus

/-- The `PROFILEZ` response (`ProfilezStatus` in `server/monitor.go`).

`profile` is a base64 string when a profile was captured and `null` when the
request failed; it is the one modelled member whose server Go value marshals as
`null`.  `error` is always a string, empty on success. -/
structure ProfilezStatus where
  /-- The base64 profile bytes, absent (`none`) when the server sent `null`. -/
  profile : Option String
  /-- The error message, empty on success. -/
  error : String
  deriving Repr, DecidableEq, BEq

namespace ProfilezStatus

/-- Decode `ProfilezStatus`; `profile` must be present and is a string or
`null`, and `error` is a required string. -/
def ofJson? (json : Json) : Except String ProfilezStatus := do
  requireObject "profilez status" json
  let profileJson ← member "profilez status" json "profile"
  let profile ←
    if profileJson.isNull then
      pure none
    else
      match profileJson.getStr? with
      | .ok text => pure (some text)
      | .error _ =>
        throw s!"profilez status member profile must be a base64 string or null, \
          got {profileJson.compress}"
  let error ← stringMember "profilez status" "error" json
  pure { profile := profile, error := error }

/-- Decode `ProfilezStatus` from a JSON document. -/
def ofJsonString? (text : String) : Except String ProfilezStatus :=
  Json.parse text >>= ofJson?

instance : FromJson ProfilezStatus := ⟨ofJson?⟩

end ProfilezStatus

/-! ## Broadcast and targeted request helpers -/

/-- Decode a bare `IDZ` reply into a broadcast responder, using the reply's
own `id` as the responder's server id. -/
def decodeServerIdResponder (json : Json) : Except String (Responder ServerID) := do
  let id ← ServerID.ofJson? json
  pure { serverId := id.id, response := id }

/-- Decode a bare `STATSZ` reply into a broadcast responder, using the reply's
`server.id` as the responder's server id. -/
def decodeStatszResponder (json : Json) : Except String (Responder ServerStatsMsg) := do
  let message ← ServerStatsMsg.ofJson? json
  pure { serverId := message.server.id, response := message }

/-- Classify a targeted `STATSZ` reply: a present `error` member is an error
envelope (the server's answer to a non-JSON request body) and is decoded
strictly before the bare `ServerStatsMsg` shape is read. -/
def decodeStatszReply (json : Json) :
    Except String (Except ServerError ServerStatsMsg) := do
  requireObject "server stats reply" json
  match json.getObjVal? "error" with
  | .ok errorJson =>
    match Nats.JetStream.ApiError.ofJson? errorJson with
    | .ok error => pure (.error error)
    | .error message => throw s!"server stats reply member error: {message}"
  | .error _ => pure (.ok (← ServerStatsMsg.ofJson? json))

/-- Broadcast one enveloped server endpoint and decode every responder.

The endpoint's broadcast subject is published once with the request body and
the client's bounded collection window; partial responders are returned in
delivery order with the answering server's id from the envelope's `server`. -/
def broadcastEnvelope {transportError α : Type} (client : Client transportError)
    (endpoint : ServerEndpoint) (label : String) (body : Json)
    (decode : Json → Except String α) :
    IO (Except (Error transportError) (Array (Responder α))) :=
  Client.broadcast client label (broadcastSubject endpoint) body
    (decodeResponder? label decode)

/-- Send one targeted request to an enveloped server endpoint and decode its
`data`.

The declared system-account context is checked first, then the server id must
be a single subject token; the one request carries `timeoutMs` from the client.
A server refusal envelope becomes `.serverError`, and a reply whose envelope
or `data` does not decode is `.malformed`. -/
def targetEnvelope {transportError α : Type} (client : Client transportError)
    (serverId : String) (endpoint : ServerEndpoint) (label : String)
    (body : Json) (decode : Json → Except String α) :
    IO (Except (Error transportError) α) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match targetedSubject? serverId endpoint with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestJson client label subject body with
    | .error error => return .error error
    | .ok json =>
      match decodeEnvelope label decode json with
      | .error message => return .error (.malformed message)
      | .ok (.serverError error) => return .error (.serverError error)
      | .ok (.ok _ data) => return .ok data

/-! ### `IDZ` -/

/-- Broadcast `IDZ` (`$SYS.REQ.SERVER.PING.IDZ`); every server answers its
bare `ServerID` whatever the request body, which is sent as `{}`. -/
def serverBroadcastIdz {transportError : Type} (client : Client transportError) :
    IO (Except (Error transportError) (Array (Responder ServerID))) :=
  Client.broadcast client "server id response" (broadcastSubject .idz)
    (Json.mkObj []) decodeServerIdResponder

/-- Target one server's `IDZ` (`$SYS.REQ.SERVER.<server-id>.IDZ`); the body
is `{}` and the reply is the bare `ServerID`. -/
def serverTargetIdz {transportError : Type} (client : Client transportError)
    (serverId : String) : IO (Except (Error transportError) ServerID) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match targetedSubject? serverId .idz with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestJson client "server id response" subject (Json.mkObj []) with
    | .error error => return .error error
    | .ok json =>
      match ServerID.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok id => return .ok id

/-! ### `STATSZ` -/

/-- Broadcast `STATSZ` (`$SYS.REQ.SERVER.PING.STATSZ`); every server answers
its bare `ServerStatsMsg`. -/
def serverBroadcastStatsz {transportError : Type} (client : Client transportError)
    (options : StatszEventOptions := {}) :
    IO (Except (Error transportError) (Array (Responder ServerStatsMsg))) :=
  Client.broadcast client "server stats response" (broadcastSubject .statsz)
    options.toJson decodeStatszResponder

/-- Broadcast on the legacy `STATSZ` subject `$SYS.REQ.SERVER.PING`; every
server answers its bare `ServerStatsMsg`. -/
def serverBroadcastLegacyStatsz {transportError : Type}
    (client : Client transportError) (options : StatszEventOptions := {}) :
    IO (Except (Error transportError) (Array (Responder ServerStatsMsg))) :=
  Client.broadcast client "server stats response" legacyStatszSubject
    options.toJson decodeStatszResponder

/-- Target one server's `STATSZ` (`$SYS.REQ.SERVER.<server-id>.STATSZ`).

The reply is the bare `ServerStatsMsg`; the server's error envelope for an
unreadable request body is classified first with the whole typed error. -/
def serverTargetStatsz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : StatszEventOptions := {}) :
    IO (Except (Error transportError) ServerStatsMsg) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match targetedSubject? serverId .statsz with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestJson client "server stats response" subject
        options.toJson with
    | .error error => return .error error
    | .ok json =>
      match decodeStatszReply json with
      | .error message => return .error (.malformed message)
      | .ok (.error error) => return .error (.serverError error)
      | .ok (.ok response) => return .ok response

/-! ### Enveloped endpoints -/

/-- Broadcast `VARZ`. -/
def serverBroadcastVarz {transportError : Type} (client : Client transportError)
    (options : EventFilterOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Varz))) :=
  broadcastEnvelope client .varz "varz response" options.toJson Varz.ofJson?

/-- Target one server's `VARZ`. -/
def serverTargetVarz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : EventFilterOptions := {}) :
    IO (Except (Error transportError) Varz) :=
  targetEnvelope client serverId .varz "varz response" options.toJson Varz.ofJson?

/-- Broadcast `SUBSZ`. -/
def serverBroadcastSubsz {transportError : Type} (client : Client transportError)
    (options : SubszOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Subsz))) :=
  broadcastEnvelope client .subsz "subsz response" options.toJson Subsz.ofJson?

/-- Target one server's `SUBSZ`. -/
def serverTargetSubsz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : SubszOptions := {}) :
    IO (Except (Error transportError) Subsz) :=
  targetEnvelope client serverId .subsz "subsz response" options.toJson Subsz.ofJson?

/-- Broadcast `CONNZ`. -/
def serverBroadcastConnz {transportError : Type} (client : Client transportError)
    (options : ConnzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Connz))) :=
  broadcastEnvelope client .connz "connz response" options.toJson Connz.ofJson?

/-- Target one server's `CONNZ`. -/
def serverTargetConnz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : ConnzOptions := {}) :
    IO (Except (Error transportError) Connz) :=
  targetEnvelope client serverId .connz "connz response" options.toJson Connz.ofJson?

/-- Broadcast `ROUTEZ`. -/
def serverBroadcastRoutez {transportError : Type} (client : Client transportError)
    (options : RoutezOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Routez))) :=
  broadcastEnvelope client .routez "routez response" options.toJson Routez.ofJson?

/-- Target one server's `ROUTEZ`. -/
def serverTargetRoutez {transportError : Type} (client : Client transportError)
    (serverId : String) (options : RoutezOptions := {}) :
    IO (Except (Error transportError) Routez) :=
  targetEnvelope client serverId .routez "routez response" options.toJson Routez.ofJson?

/-- Broadcast `GATEWAYZ`. -/
def serverBroadcastGatewayz {transportError : Type} (client : Client transportError)
    (options : GatewayzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Gatewayz))) :=
  broadcastEnvelope client .gatewayz "gatewayz response" options.toJson
    Gatewayz.ofJson?

/-- Target one server's `GATEWAYZ`. -/
def serverTargetGatewayz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : GatewayzOptions := {}) :
    IO (Except (Error transportError) Gatewayz) :=
  targetEnvelope client serverId .gatewayz "gatewayz response" options.toJson
    Gatewayz.ofJson?

/-- Broadcast `LEAFZ`. -/
def serverBroadcastLeafz {transportError : Type} (client : Client transportError)
    (options : LeafzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Leafz))) :=
  broadcastEnvelope client .leafz "leafz response" options.toJson Leafz.ofJson?

/-- Target one server's `LEAFZ`. -/
def serverTargetLeafz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : LeafzOptions := {}) :
    IO (Except (Error transportError) Leafz) :=
  targetEnvelope client serverId .leafz "leafz response" options.toJson Leafz.ofJson?

/-- Broadcast `ACCOUNTZ`. -/
def serverBroadcastAccountz {transportError : Type} (client : Client transportError)
    (options : AccountzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder Accountz))) :=
  broadcastEnvelope client .accountz "accountz response" options.toJson
    Accountz.ofJson?

/-- Target one server's `ACCOUNTZ`. -/
def serverTargetAccountz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : AccountzOptions := {}) :
    IO (Except (Error transportError) Accountz) :=
  targetEnvelope client serverId .accountz "accountz response" options.toJson
    Accountz.ofJson?

/-- Broadcast `JSZ`. -/
def serverBroadcastJsz {transportError : Type} (client : Client transportError)
    (options : JSzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder JSInfo))) :=
  broadcastEnvelope client .jsz "js info response" options.toJson JSInfo.ofJson?

/-- Target one server's `JSZ`. -/
def serverTargetJsz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : JSzOptions := {}) :
    IO (Except (Error transportError) JSInfo) :=
  targetEnvelope client serverId .jsz "js info response" options.toJson
    JSInfo.ofJson?

/-- Broadcast `HEALTHZ`. -/
def serverBroadcastHealthz {transportError : Type} (client : Client transportError)
    (options : HealthzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder HealthStatus))) :=
  broadcastEnvelope client .healthz "health status response" options.toJson
    HealthStatus.ofJson?

/-- Target one server's `HEALTHZ`. -/
def serverTargetHealthz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : HealthzOptions := {}) :
    IO (Except (Error transportError) HealthStatus) :=
  targetEnvelope client serverId .healthz "health status response"
    options.toJson HealthStatus.ofJson?

/-- Broadcast `EXPVARZ`. -/
def serverBroadcastExpvarz {transportError : Type} (client : Client transportError)
    (options : EventFilterOptions := {}) :
    IO (Except (Error transportError) (Array (Responder ExpvarzStatus))) :=
  broadcastEnvelope client .expvarz "expvarz response" options.toJson
    ExpvarzStatus.ofJson?

/-- Target one server's `EXPVARZ`. -/
def serverTargetExpvarz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : EventFilterOptions := {}) :
    IO (Except (Error transportError) ExpvarzStatus) :=
  targetEnvelope client serverId .expvarz "expvarz response" options.toJson
    ExpvarzStatus.ofJson?

/-- Broadcast `IPQUEUESZ`. -/
def serverBroadcastIpqueuesz {transportError : Type} (client : Client transportError)
    (options : IpqueueszOptions := {}) :
    IO (Except (Error transportError) (Array (Responder IpqueueszStatus))) :=
  broadcastEnvelope client .ipqueuesz "ipqueuesz response" options.toJson
    IpqueueszStatus.ofJson?

/-- Target one server's `IPQUEUESZ`. -/
def serverTargetIpqueuesz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : IpqueueszOptions := {}) :
    IO (Except (Error transportError) IpqueueszStatus) :=
  targetEnvelope client serverId .ipqueuesz "ipqueuesz response" options.toJson
    IpqueueszStatus.ofJson?

/-- Broadcast `RAFTZ`. -/
def serverBroadcastRaftz {transportError : Type} (client : Client transportError)
    (options : RaftzOptions := {}) :
    IO (Except (Error transportError) (Array (Responder RaftzStatus))) :=
  broadcastEnvelope client .raftz "raftz response" options.toJson
    RaftzStatus.ofJson?

/-- Target one server's `RAFTZ`. -/
def serverTargetRaftz {transportError : Type} (client : Client transportError)
    (serverId : String) (options : RaftzOptions := {}) :
    IO (Except (Error transportError) RaftzStatus) :=
  targetEnvelope client serverId .raftz "raftz response" options.toJson
    RaftzStatus.ofJson?

/-- Broadcast `PROFILEZ`. -/
def serverBroadcastProfilez {transportError : Type} (client : Client transportError)
    (options : ProfilezOptions := {}) :
    IO (Except (Error transportError) (Array (Responder ProfilezStatus))) :=
  broadcastEnvelope client .profilez "profilez response" options.toJson
    ProfilezStatus.ofJson?

/-- Target one server's `PROFILEZ`. -/
def serverTargetProfilez {transportError : Type} (client : Client transportError)
    (serverId : String) (options : ProfilezOptions := {}) :
    IO (Except (Error transportError) ProfilezStatus) :=
  targetEnvelope client serverId .profilez "profilez response" options.toJson
    ProfilezStatus.ofJson?

end Server
end Sys
end Nats
