/-
  Checks for the account monitoring endpoints: endpoint names and subject
  builders, the account option and response models, the direct account
  helpers over a deterministic fake host, the account-imported `PING` subject
  broadcasts, the `NSUBS` request and raw-integer reply, and the context guard
  that refuses system-only helpers from a declared non-system account while
  allowing the account-imported `PING` helpers from every context.

  Each new response fixture carries unknown members that must be ignored,
  removes every required member and requires a refusal naming it, replaces
  modeled members with wrong-typed or `null` values and requires refusal, and
  keeps the complete fixture as the same-run control.  The helper checks bind
  the reconstructed `Exchange` and `CollectExchange` values, so a helper that
  addresses another subject, sends another body or uses another window cannot
  pass.  The broadcast checks bind partial responders, zero-reply collection
  timeouts, status-503 no-responders and server-error envelopes.
-/
import Nats.Sys.Account.Monitor
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.Sys.AccountMonitor

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.Sys
open Nats.Sys.Account
open Nats.Sys.Server

/-! ## Fake hosts and small helpers -/

/-- A reply message carrying `text` as its payload. -/
private def replyText (text : String) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfString text }

/-- A status-503 no-responders reply header block. -/
private def noRespondersBlock : Headers.HeaderBlock :=
  { status := some { code := 503, description := viewOfString "No Responders" } }

/-- A reply message carrying the status-503 no-responders header. -/
private def noRespondersReply : Nats.Msg :=
  { subject := viewOfString "reply", headers := some noRespondersBlock }

/-- A fake host that records each request exchange and answers a fixed
`Nats.RequestResult`. -/
private def requestHost (exchanges : IO.Ref (List Exchange))
    (answer : Nats.RequestResult) : Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .ok answer
    collect := fun _ => return .ok #[] }

/-- A fake host that records each collection and delivers a fixed array of
messages. -/
private def collectHost (collects : IO.Ref (List CollectExchange))
    (messages : Array Nats.Msg) : Host String :=
  { request := fun _ => return .ok (.error .timeout)
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .ok messages }

/-! ## JSON helpers -/

private def j (text : String) : Json :=
  match Json.parse text with
  | .ok json => json
  | .error _ => Json.null

private def jsonIs (actual : Json) (text : String) : Bool :=
  match Json.parse text with
  | .ok expected => actual == expected
  | .error _ => false

private def withoutMember? (json : Json) (key : String) : Option Json :=
  match json.getObj? with
  | .ok map => some (Json.mkObj (map.erase key).toList)
  | .error _ => none

private def withoutMembers (json : Json) : List String → Option Json
  | [] => some json
  | key :: rest =>
    match withoutMember? json key with
    | some next => withoutMembers next rest
    | none => none

private def withMember (json : Json) (key : String) (value : Json) : Json :=
  json.setObjVal! key value

private def refused {α : Type} (result : Except String α) : Bool :=
  match result with
  | .error _ => true
  | .ok _ => false

private def isOk {ε α : Type} : Except ε α → Bool
  | .ok _ => true
  | .error _ => false

private def isPermissionDenied (name : String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.permissionDenied message) => message.contains name
  | _ => false

private def isInvalidRequestNaming (needle : String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.invalidRequest message) => message.contains needle
  | _ => false

private def isMalformed {α : Type} : Except (Error String) α → Bool
  | .error (.malformed message) => !message.isEmpty
  | _ => false

private def isServerError (expected : ServerError) {α : Type} :
    Except (Error String) α → Bool
  | .error (.serverError error) => error == expected
  | _ => false

private def isMalformedNaming (needles : List String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.malformed message) => needles.all fun needle => message.contains needle
  | _ => false

private def errorEq {α : Type} (expected : Error String) :
    Except (Error String) α → Bool
  | .error error => error == expected
  | .ok _ => false

private def okIs {ε α : Type} [BEq α] (expected : α) : Except ε α → Bool
  | .ok actual => actual == expected
  | .error _ => false

/-! ## Wrong-type variant builders -/

private def wrongString (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "1"), (key, Json.null), (key, j "true")]

private def wrongInt (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "true")]

private def wrongNat (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "-1")]

private def wrongBool (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "1"), (key, Json.null), (key, j "\"true\"")]

private def wrongArray (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "{}"), (key, Json.null), (key, j "\"x\"")]

private def wrongStringArray (keys : List String) : List (String × Json) :=
  keys.flatMap fun key =>
    [(key, j "{}"), (key, Json.null), (key, j "[1]"), (key, j "[null]")]

private def wrongObject (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "[]"), (key, Json.null), (key, j "\"x\"")]

/-- Decode a fixture strictly: exact record, required members removed, optional
members removed to their defaults, wrong-typed/null members refused and
non-object documents refused. -/
private def decodeAndStrictCheck {α : Type} [BEq α] (name : String)
    (baseText : String) (decode : Json → Except String α) (expected : α)
    (requiredKeys : List String) (optionalKeys : List String)
    (expectedMinimal : α) (wrongVariants : List (String × Json)) :
    IO Result := do
  match (Json.parse baseText).toOption with
  | none => check name false "fixture did not parse"
  | some base =>
    let control := isOk (decode base)
    let exact := (decode base).toOption == some expected
    let missingOk := requiredKeys.all fun key =>
      match withoutMember? base key with
      | some json =>
        match decode json with
        | .error message => message.contains key
        | .ok _ => false
      | none => false
    let minimalOk :=
      match withoutMembers base optionalKeys with
      | some json => (decode json).toOption == some expectedMinimal
      | none => false
    let wrongOk := wrongVariants.all fun (key, value) =>
      match decode (withMember base key value) with
      | .error message => message.contains key
      | .ok _ => false
    let nonObjectOk := ["[]", "\"text\"", "null", "42", "true"]
      |>.all fun text => refused (decode (j text))
    check name (control && exact && missingOk && minimalOk && wrongOk && nonObjectOk)
      s!"control {control}, exact {exact}, missing {missingOk}, minimal {minimalOk}, \
        wrong {wrongOk}, non-object {nonObjectOk}"

/-! ## Server-shaped fixtures and expected records -/

private def serverInfoJson (id : String) : String :=
  "{\"name\":\"S1\",\"host\":\"127.0.0.1\",\"id\":\"" ++ id ++
    "\",\"ver\":\"2.15.3\",\"jetstream\":true,\"flags\":1,\"seq\":42," ++
    "\"time\":\"2026-12-30T10:00:00Z\"}"

private def enveloped (serverId dataJson : String) : String :=
  "{\"server\":" ++ serverInfoJson serverId ++ ",\"data\":" ++ dataJson ++ "}"

private def subDetailJson : String :=
  "{\"subject\":\"orders.*\",\"sid\":\"1\",\"msgs\":2,\"cid\":7,\"future\":1}"

private def expectedSubDetail : SubDetail :=
  { subject := "orders.*", sid := "1", msgs := 2, cid := 7 }

private def subszJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"num_subscriptions\":3," ++
  "\"total\":1,\"offset\":0,\"limit\":1024,\"subscriptions_list\":[" ++
  subDetailJson ++ "],\"future\":true}"

private def expectedSubsz : Subsz :=
  { server_id := "N1"
    now := "t"
    num_subscriptions := 3
    total := 1
    offset := 0
    limit := 1024
    subscriptions_list := some #[expectedSubDetail] }

private def connInfoJson : String :=
  "{\"cid\":1,\"ip\":\"127.0.0.1\",\"port\":5000,\"start\":\"s\"," ++
  "\"last_activity\":\"la\",\"uptime\":\"5s\",\"idle\":\"1s\"," ++
  "\"pending_bytes\":10,\"in_msgs\":1,\"out_msgs\":2,\"in_bytes\":3," ++
  "\"out_bytes\":4,\"subscriptions\":2,\"account\":\"APP\",\"future\":true}"

private def expectedConnInfo : ConnInfo :=
  { cid := 1
    ip := "127.0.0.1"
    port := 5000
    start := "s"
    last_activity := "la"
    uptime := "5s"
    idle := "1s"
    pending_bytes := 10
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    subscriptions := 2
    account := some "APP" }

private def connzJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"num_connections\":1,\"total\":1," ++
  "\"offset\":0,\"limit\":1024,\"connections\":[" ++ connInfoJson ++ "]," ++
  "\"future\":true}"

private def expectedConnz : Connz :=
  { server_id := "N1"
    now := "t"
    num_connections := 1
    total := 1
    offset := 0
    limit := 1024
    connections := #[expectedConnInfo] }

private def emptyConnzJson (serverId : String) : String :=
  "{\"server_id\":\"" ++ serverId ++ "\",\"now\":\"t\",\"num_connections\":0," ++
    "\"total\":0,\"offset\":0,\"limit\":1024,\"connections\":[]}"

private def emptyConnz (serverId : String) : Connz :=
  { server_id := serverId
    now := "t"
    num_connections := 0
    total := 0
    offset := 0
    limit := 1024
    connections := #[] }

private def leafInfoJson : String :=
  "{\"id\":1,\"name\":\"L1\",\"is_spoke\":true,\"account\":\"APP\"," ++
  "\"ip\":\"127.0.0.1\",\"port\":7422,\"in_msgs\":1,\"out_msgs\":2," ++
  "\"in_bytes\":3,\"out_bytes\":4,\"subscriptions\":5,\"future\":1}"

private def expectedLeafInfo : LeafInfo :=
  { id := 1
    name := "L1"
    is_spoke := true
    account := "APP"
    ip := "127.0.0.1"
    port := 7422
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    subscriptions := 5 }

private def leafzJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"leafnodes\":1,\"leafs\":[" ++
  leafInfoJson ++ "],\"future\":true}"

private def expectedLeafz : Leafz :=
  { server_id := "N1"
    now := "t"
    leafnodes := 1
    leafs := #[expectedLeafInfo] }

private def accountInfoJson : String :=
  "{\"account_name\":\"APP\",\"update_time\":\"u\",\"is_system\":false," ++
  "\"expired\":false,\"complete\":true,\"jetstream_enabled\":true," ++
  "\"leafnode_connections\":1,\"client_connections\":2,\"subscriptions\":3," ++
  "\"mappings\":{\"a\":[{\"subject\":\"b\"}]},\"exports\":[{\"name\":\"e\"}]," ++
  "\"imports\":[{\"name\":\"i\"}],\"jwt\":\"j\",\"issuer_key\":\"ik\"," ++
  "\"name_tag\":\"nt\",\"tags\":[\"t\"]," ++
  "\"validation_result_jwt\":[{\"description\":\"d\"}]," ++
  "\"revoked_user\":{\"u\":\"2026-12-30T00:00:00Z\"}," ++
  "\"sublist_stats\":{\"num_subscriptions\":3}," ++
  "\"responses\":{\"r\":{\"name\":\"x\"}},\"decoded_jwt\":{\"sub\":\"APP\"}," ++
  "\"future\":true}"

private def expectedAccountInfo : AccountInfo :=
  { account_name := "APP"
    update_time := some "u"
    is_system := some false
    expired := false
    complete := true
    jetstream_enabled := true
    leafnode_connections := 1
    client_connections := 2
    subscriptions := 3
    mappings := some (j "{\"a\":[{\"subject\":\"b\"}]}")
    exports := some (j "[{\"name\":\"e\"}]")
    imports := some (j "[{\"name\":\"i\"}]")
    jwt := some "j"
    issuer_key := some "ik"
    name_tag := some "nt"
    tags := some #["t"]
    validation_result_jwt := some (j "[{\"description\":\"d\"}]")
    revoked_user := some (j "{\"u\":\"2026-12-30T00:00:00Z\"}")
    sublist_stats := some (j "{\"num_subscriptions\":3}")
    responses := some (j "{\"r\":{\"name\":\"x\"}}")
    decoded_jwt := some (j "{\"sub\":\"APP\"}") }

private def expectedAccountInfoMinimal : AccountInfo :=
  { account_name := "APP"
    expired := false
    complete := true
    jetstream_enabled := true
    leafnode_connections := 1
    client_connections := 2
    subscriptions := 3 }

private def accountInfoRequired : List String :=
  ["account_name", "expired", "complete", "jetstream_enabled",
   "leafnode_connections", "client_connections", "subscriptions"]

private def accountInfoOptional : List String :=
  ["update_time", "is_system", "mappings", "exports", "imports", "jwt",
   "issuer_key", "name_tag", "tags", "validation_result_jwt", "revoked_user",
   "sublist_stats", "responses", "decoded_jwt"]

private def accountInfoWrongVariants : List (String × Json) :=
  wrongString ["account_name", "update_time", "jwt", "issuer_key", "name_tag"] ++
  wrongBool ["expired", "complete", "jetstream_enabled", "is_system"] ++
  wrongInt ["leafnode_connections", "client_connections"] ++
  wrongNat ["subscriptions"] ++
  wrongStringArray ["tags"] ++
  wrongObject ["mappings", "revoked_user", "sublist_stats", "responses",
    "decoded_jwt"] ++
  wrongArray ["exports", "imports", "validation_result_jwt"]

private def accountDetailJson : String :=
  "{\"name\":\"APP\",\"id\":\"ID\",\"memory\":1,\"storage\":2," ++
  "\"reserved_memory\":3,\"reserved_storage\":4,\"accounts\":1,\"ha_assets\":0," ++
  "\"api\":{\"level\":0,\"total\":1,\"errors\":0},\"stream_detail\":[]," ++
  "\"future\":true}"

private def expectedAccountDetail : Nats.Sys.Account.AccountDetail :=
  { name := "APP"
    id := "ID"
    memory := 1
    storage := 2
    reserved_memory := 3
    reserved_storage := 4
    api := { level := 0, total := 1, errors := 0 } }

private def jsInfoJson : String :=
  "{\"memory\":1,\"storage\":2,\"reserved_memory\":3,\"reserved_storage\":4," ++
  "\"accounts\":1,\"ha_assets\":0," ++
  "\"api\":{\"level\":0,\"total\":1,\"errors\":0},\"server_id\":\"N1\"," ++
  "\"now\":\"t\",\"streams\":0,\"consumers\":0,\"messages\":0,\"bytes\":0," ++
  "\"total\":0}"

private def accountStatJson : String :=
  "{\"acc\":\"APP\",\"name\":\"APPNAME\",\"conns\":2,\"leafnodes\":1," ++
  "\"total_conns\":3,\"num_subscriptions\":4," ++
  "\"sent\":{\"msgs\":5,\"bytes\":6},\"received\":{\"msgs\":7,\"bytes\":8}," ++
  "\"slow_consumers\":9,\"future\":true}"

private def expectedAccountStat : AccountStat :=
  { acc := "APP"
    name := "APPNAME"
    conns := 2
    leafnodes := 1
    total_conns := 3
    num_subscriptions := 4
    sent := { msgs := 5, bytes := 6 }
    received := { msgs := 7, bytes := 8 }
    slow_consumers := 9 }

private def accountStatzJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"account_statz\":[" ++
  accountStatJson ++ "],\"future\":true}"

private def expectedAccountStatz : AccountStatz :=
  { server_id := "N1"
    now := "t"
    account_statz := #[expectedAccountStat] }

private def emptyAccountStatzJson (serverId : String) : String :=
  "{\"server_id\":\"" ++ serverId ++ "\",\"now\":\"t\",\"account_statz\":[]}"

private def emptyAccountStatz (serverId : String) : AccountStatz :=
  { server_id := serverId, now := "t", account_statz := #[] }

/-! ## Endpoint identity, subjects and options -/

/-- Every account endpoint's wire name, subject and wire lookup are exact, and
the account-wide subjects are the documented literals. -/
def accountWiresAndSubjectsAreExact : IO Result := do
  let name :=
    "every account endpoint has its exact wire name and subject, and the PING and NSUBS subjects are exact"
  let pairs : List (String × AccountEndpoint) :=
    [("INFO", .info), ("SUBSZ", .subsz), ("CONNZ", .connz),
     ("LEAFZ", .leafz), ("JSZ", .jsz), ("STATZ", .statz)]
  let wiresOk := pairs.all fun (wire, endpoint) =>
    endpoint.wire == wire &&
      AccountEndpoint.ofWire? wire == some endpoint &&
      (match Account.targetedSubject? "APP" endpoint with
       | .ok subject => subject == s!"$SYS.REQ.ACCOUNT.APP.{wire}"
       | .error _ => false)
  let allOk := AccountEndpoint.all.length == 6 &&
    pairs.all fun (_, endpoint) => AccountEndpoint.all.contains endpoint
  let pingOk := accountPingStatzSubject == "$SYS.REQ.ACCOUNT.PING.STATZ" &&
    accountPingConnzSubject == "$SYS.REQ.ACCOUNT.PING.CONNZ" &&
    accountNsubsSubject == "$SYS.REQ.ACCOUNT.NSUBS"
  let unknownOk := (AccountEndpoint.ofWire? "PING").isNone &&
    (AccountEndpoint.ofWire? "info").isNone &&
    (AccountEndpoint.ofWire? "CONNS").isNone
  check name (wiresOk && allOk && pingOk && unknownOk)
    s!"wires {wiresOk}, all {allOk}, ping {pingOk}, unknown {unknownOk}"

/-- Direct account subjects refuse every non-token account before a subject is
built, naming the label and the value. -/
def targetedAccountSubjectRefusesInvalidAccountTokens : IO Result := do
  let name :=
    "direct account subjects address every endpoint and refuse non-token account values"
  let subjectsOk := [("INFO", .info), ("SUBSZ", .subsz), ("CONNZ", .connz),
      ("LEAFZ", .leafz), ("JSZ", .jsz), ("STATZ", .statz)].all
    fun (wire, endpoint) =>
      match Account.targetedSubject? "N1" endpoint with
      | .ok subject => subject == s!"$SYS.REQ.ACCOUNT.N1.{wire}"
      | .error _ => false
  let badAccounts := ["", "a.b", "a b", "APP*", "APP>", ".", "a\n"]
  let allBadRefused := badAccounts.all fun value =>
    match Account.targetedSubject? value .info with
    | .error message => message.contains "account" && message.contains value
    | .ok _ => false
  let control :=
    match Account.targetedSubject? "APP_1-eu" .statz with
    | .ok subject => subject == "$SYS.REQ.ACCOUNT.APP_1-eu.STATZ"
    | .error _ => false
  check name (subjectsOk && allBadRefused && control)
    s!"subjects {subjectsOk}, bad refused {allBadRefused}, control {control}"

/-- `AccountStatzOptions` writes its exact keys, omits unset members and
writes `{}` when nothing is set. -/
def accountStatzOptionsEncodeExactKeysAndOmitUnset : IO Result := do
  let name :=
    "statz options encode exact wire keys, omit unset members and write {} when empty"
  let filter : EventFilterOptions :=
    { server_name := "S1", cluster := "C1", exact_match := true }
  let full : AccountStatzOptions :=
    { event_filter := filter, accounts := #["APP", "SYS"], include_unused := true }
  let fullOk :=
    jsonIs (AccountStatzOptions.toJson full)
      "{\"server_name\":\"S1\",\"cluster\":\"C1\",\"exact_match\":true,\"accounts\":[\"APP\",\"SYS\"],\"include_unused\":true}" &&
    Lean.toJson full == AccountStatzOptions.toJson full
  let variantsOk :=
    jsonIs (AccountStatzOptions.toJson {}) "{}" &&
    jsonIs (AccountStatzOptions.toJson { accounts := #["APP"] })
      "{\"accounts\":[\"APP\"]}" &&
    jsonIs (AccountStatzOptions.toJson { include_unused := true })
      "{\"include_unused\":true}" &&
    jsonIs (AccountStatzOptions.toJson { event_filter := filter })
      "{\"server_name\":\"S1\",\"cluster\":\"C1\",\"exact_match\":true}" &&
    jsonIs (AccountStatzOptions.toJson { accounts := #[], include_unused := false })
      "{}"
  check name (fullOk && variantsOk)
    s!"full {fullOk}, variants {variantsOk}"

/-- `NsubsRequest` encodes only `acc` and `subject`, with no `queue` member. -/
def nsubsRequestEncodesAccSubjectAndOmitsQueue : IO Result := do
  let name := "nsubs request encodes acc and subject and omits the queue member"
  let request : NsubsRequest := { acc := "APP", subject := "orders.*" }
  let encoded := NsubsRequest.toJson request
  let exact := jsonIs encoded "{\"acc\":\"APP\",\"subject\":\"orders.*\"}"
  let noQueue := (encoded.getObjVal? "queue").toOption.isNone
  let literal := jsonIs
    (NsubsRequest.toJson { acc := "APP", subject := "orders.created" })
    "{\"acc\":\"APP\",\"subject\":\"orders.created\"}"
  let instanceOk := Lean.toJson request == encoded
  check name (exact && noQueue && literal && instanceOk)
    s!"exact {exact}, no queue {noQueue}, literal {literal}, instance {instanceOk}"

/-! ## Strict response decoding -/

/-- The account info fixture decodes to its exact record with unknown members
ignored, defaults its optionals and refuses missing or wrong-typed members. -/
def accountInfoFixtureDecodesStrictly : IO Result :=
  decodeAndStrictCheck
    "account info decodes its full fixture, defaults optionals and refuses wrong types"
    accountInfoJson AccountInfo.ofJson? expectedAccountInfo
    accountInfoRequired accountInfoOptional expectedAccountInfoMinimal
    accountInfoWrongVariants

/-- The `AccountDetail` fixture decodes its required JetStream fields strictly,
ignoring unmodelled members. -/
def accountDetailDecodesStrictly : IO Result :=
  decodeAndStrictCheck
    "account detail decodes its required JetStream fields, ignoring unmodelled members"
    accountDetailJson Nats.Sys.Account.AccountDetail.ofJson? expectedAccountDetail
    ["name", "id", "memory", "storage", "reserved_memory", "reserved_storage", "api"]
    [] expectedAccountDetail
    (wrongString ["name", "id"] ++
     wrongNat ["memory", "storage", "reserved_memory", "reserved_storage"] ++
     wrongObject ["api"])

/-- The `<account>.JSZ` reply is an `AccountDetail`, not a `JSInfo`: a `JSInfo`
document is refused as an account detail and an account detail is refused as a
`JSInfo`. -/
def accountDetailIsDistinctFromJsInfo : IO Result := do
  let name := "account detail and js info are distinct shapes in both directions"
  let jsAsDetail :=
    match Nats.Sys.Account.AccountDetail.ofJson? (j jsInfoJson) with
    | .error message => message.contains "name"
    | .ok _ => false
  let detailAsJs :=
    match JSInfo.ofJson? (j accountDetailJson) with
    | .error message => message.contains "server_id"
    | .ok _ => false
  let controlDetail :=
    (Nats.Sys.Account.AccountDetail.ofJson? (j accountDetailJson)).toOption ==
      some expectedAccountDetail
  let controlJs := isOk (JSInfo.ofJson? (j jsInfoJson))
  check name (jsAsDetail && detailAsJs && controlDetail && controlJs)
    s!"js as detail refused {jsAsDetail}, detail as js refused {detailAsJs}, controls {controlDetail && controlJs}"

/-- `AccountStat` decodes its full fixture strictly and refuses missing or
wrong-typed members. -/
def accountStatDecodesStrictly : IO Result :=
  decodeAndStrictCheck
    "account stat decodes its full fixture and refuses missing or wrong typed members"
    accountStatJson AccountStat.ofJson? expectedAccountStat
    ["acc", "name", "conns", "leafnodes", "total_conns", "num_subscriptions",
     "sent", "received", "slow_consumers"]
    [] expectedAccountStat
    (wrongString ["acc", "name"] ++
     wrongInt ["conns", "leafnodes", "total_conns", "slow_consumers"] ++
     wrongNat ["num_subscriptions"] ++
     wrongObject ["sent", "received"] ++
     [("sent", j "{\"msgs\":1}")])

/-- `AccountStatz` decodes its full fixture strictly and refuses missing or
wrong-typed members and malformed nested stat elements. -/
def accountStatzDecodesFullFixtureStrictly : IO Result :=
  decodeAndStrictCheck
    "account statz decodes its full fixture and refuses missing or wrong typed members"
    accountStatzJson AccountStatz.ofJson? expectedAccountStatz
    ["server_id", "now", "account_statz"] [] expectedAccountStatz
    (wrongString ["server_id", "now"] ++ wrongArray ["account_statz"] ++
     [("account_statz", j "[{}]")])

/-- `AccountStatz` decodes an empty `account_statz` array (the include_unused
empty fixture), tolerates an unknown member and parses a JSON document. -/
def accountStatzDecodesEmptyFixture : IO Result := do
  let name :=
    "account statz decodes an empty account_statz fixture and ignores unknown members"
  let emptyOk :=
    (AccountStatz.ofJson? (j (emptyAccountStatzJson "N2"))).toOption ==
      some (emptyAccountStatz "N2")
  let emptyWithUnknown :=
    (AccountStatz.ofJson? (j
      "{\"server_id\":\"N2\",\"now\":\"t\",\"account_statz\":[],\"future\":true}")).toOption ==
      some (emptyAccountStatz "N2")
  let stringOk :=
    (AccountStatz.ofJsonString? accountStatzJson).toOption ==
      some expectedAccountStatz
  check name (emptyOk && emptyWithUnknown && stringOk)
    s!"empty {emptyOk}, empty unknown {emptyWithUnknown}, document {stringOk}"

/-- Malformed JSON, non-JSON and non-object documents are refused distinctly
from a missing member on the new account models, with a same-run control. -/
def malformedJsonDistinctFromMissingMembersOnAccountModels : IO Result := do
  let name :=
    "malformed JSON and missing members are distinct refusals on account stat and account statz"
  let noMissing {α : Type} (result : Except String α) : Bool :=
    match result with
    | .error message => !message.contains "has no member"
    | .ok _ => false
  let names {α : Type} (needle : String) (result : Except String α) : Bool :=
    match result with
    | .error message => message.contains needle
    | .ok _ => false
  let statTrunc := noMissing (AccountStat.ofJsonString? "{\"acc\":\"APP\"")
  let statNonJson := noMissing (AccountStat.ofJsonString? "not json")
  let statNonObject := names "JSON object" (AccountStat.ofJson? (j "[]"))
  let statMissing := names "has no member acc" (AccountStat.ofJson? (j "{\"name\":\"APP\"}"))
  let statWrong := names "conns"
    (AccountStat.ofJson? (withMember (j accountStatJson) "conns" (j "\"x\"")))
  let statControl := (AccountStat.ofJson? (j accountStatJson)).toOption ==
    some expectedAccountStat
  let statzTrunc := noMissing (AccountStatz.ofJsonString? "{\"server_id\":\"N1\"")
  let statzNonJson := noMissing (AccountStatz.ofJsonString? "not json")
  let statzNonObject := names "JSON object" (AccountStatz.ofJson? (j "[]"))
  let statzMissing := names "has no member server_id"
    (AccountStatz.ofJson? (j "{\"now\":\"t\",\"account_statz\":[]}"))
  let statzWrong := names "account_statz"
    (AccountStatz.ofJson? (withMember (j accountStatzJson) "account_statz" (j "{}")))
  let statzNested := names "account_statz"
    (AccountStatz.ofJson? (withMember (j accountStatzJson) "account_statz" (j "[{}]")))
  let statzControl := (AccountStatz.ofJson? (j accountStatzJson)).toOption ==
    some expectedAccountStatz
  let allOk := statTrunc && statNonJson && statNonObject && statMissing &&
    statWrong && statControl && statzTrunc && statzNonJson && statzNonObject &&
    statzMissing && statzWrong && statzNested && statzControl
  check name allOk
    s!"stat {statTrunc && statNonJson && statNonObject && statMissing && statWrong && statControl}, \
      statz {statzTrunc && statzNonJson && statzNonObject && statzMissing && statzWrong && statzNested && statzControl}"

/-- Decoding is idempotent and unknown members at any level are ignored whole,
while strictness still refuses a missing or wrong-typed modeled member. -/
def decodingIsIdempotentAndUnknownMembersTolerated : IO Result := do
  let name :=
    "decoding is idempotent and tolerates unknown members while remaining strict"
  let statBase := j accountStatJson
  let statExtra := withMember statBase "newer"
    (j "{\"nested\":[1,2,{\"deep\":true}]}")
  let statFirst := (AccountStat.ofJson? statBase).toOption
  let statSecond := (AccountStat.ofJson? statBase).toOption
  let statTwice := statFirst == statSecond && statFirst.isSome
  let statExtraOk :=
    (AccountStat.ofJson? statExtra).toOption == some expectedAccountStat
  let statExtraSecond := (AccountStat.ofJson? statExtra).toOption
  let statExtraTwice :=
    (AccountStat.ofJson? statExtra).toOption == statExtraSecond &&
      statExtraSecond.isSome
  let statStillStrict :=
    match AccountStat.ofJson? (withMember statExtra "conns" (j "\"x\"")) with
    | .error message => message.contains "conns"
    | .ok _ => false
  let statzBase := j accountStatzJson
  let statzExtra := withMember statzBase "future_server"
    (j "{\"a\":[{\"b\":null}]}")
  let statzFirst := (AccountStatz.ofJson? statzBase).toOption
  let statzSecond := (AccountStatz.ofJson? statzBase).toOption
  let statzTwice := statzFirst == statzSecond && statzFirst.isSome
  let statzExtraOk :=
    (AccountStatz.ofJson? statzExtra).toOption == some expectedAccountStatz
  let statzStillStrict :=
    match withoutMember? statzExtra "server_id" with
    | some json =>
      match AccountStatz.ofJson? json with
      | .error message => message.contains "server_id"
      | .ok _ => false
    | none => false
  let detailBase := j accountDetailJson
  let detailExtra := withMember detailBase "newer" (j "{\"x\":1}")
  let detailFirst := (Nats.Sys.Account.AccountDetail.ofJson? detailBase).toOption
  let detailSecond := (Nats.Sys.Account.AccountDetail.ofJson? detailBase).toOption
  let detailTwice := detailFirst == detailSecond && detailFirst.isSome
  let detailExtraOk :=
    (Nats.Sys.Account.AccountDetail.ofJson? detailExtra).toOption ==
      some expectedAccountDetail
  let infoBase := j accountInfoJson
  let infoExtra := withMember infoBase "newer" (j "{\"x\":1}")
  let infoFirst := (AccountInfo.ofJson? infoBase).toOption
  let infoSecond := (AccountInfo.ofJson? infoBase).toOption
  let infoTwice := infoFirst == infoSecond && infoFirst.isSome
  let infoExtraOk :=
    (AccountInfo.ofJson? infoExtra).toOption == some expectedAccountInfo
  let ok := statTwice && statExtraOk && statExtraTwice && statStillStrict &&
    statzTwice && statzExtraOk && statzStillStrict &&
    detailTwice && detailExtraOk && infoTwice && infoExtraOk
  check name ok
    s!"stat {statTwice && statExtraOk && statExtraTwice && statStillStrict}, \
      statz {statzTwice && statzExtraOk && statzStillStrict}, \
      detail {detailTwice && detailExtraOk}, info {infoTwice && infoExtraOk}"

/-! ## Direct account helpers -/

/-- `accountInfo` binds its subject, body and deadline, decodes the account
info envelope, and classifies unknown-account errors and malformed replies. -/
def accountInfoHelperRoutesAndClassifiesServerError : IO Result := do
  let name :=
    "accountInfo binds its exchange, decodes the envelope and classifies errors"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges
    (.ok (replyText (enveloped "N1" accountInfoJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountInfo client "APP"
    { server_name := "S1", exact_match := true }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.INFO" &&
        jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
          | .ok json => json
          | .error _ => Json.null)
          "{\"server_name\":\"S1\",\"exact_match\":true}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok info => info == expectedAccountInfo
    | .error _ => false
  let errExchanges ← IO.mkRef ([] : List Exchange)
  let errorReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"code\":500,\"description\":\"Account MISSING does not exist\"}}"
  let errClient : Client String :=
    { host := requestHost errExchanges (.ok (replyText errorReply)),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let errResult ← accountInfo errClient "MISSING"
  let expectedError : ServerError :=
    { code := 500, err_code := none,
      description := some "Account MISSING does not exist" }
  let errOk := isServerError expectedError errResult
  let badExchanges ← IO.mkRef ([] : List Exchange)
  let badClient : Client String :=
    { host := requestHost badExchanges (.ok (replyText "not json")),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let badResult ← accountInfo badClient "APP"
  let badOk := isMalformed badResult
  check name (exchangeOk && decodedOk && errOk && badOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}, serverError {errOk}, malformed {badOk}"

/-- `accountSubsz` reuses the server monitoring `Subsz` model and binds its
subject, body and deadline. -/
def accountSubszHelperReusesSubsz : IO Result := do
  let name :=
    "accountSubsz sends the exact exchange and decodes the reused Subsz model"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges (.ok (replyText (enveloped "N1" subszJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountSubsz client "APP"
    { offset := some 0, limit := some 5, account := "OTHER" }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.SUBSZ" &&
        jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
          | .ok json => json
          | .error _ => Json.null)
          "{\"offset\":0,\"limit\":5,\"account\":\"OTHER\"}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok subsz => subsz == expectedSubsz
    | .error _ => false
  check name (exchangeOk && decodedOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}"

/-- `accountConnz` reuses the server monitoring `Connz` model for a populated
and an empty (unknown-account) reply and binds its exchange. -/
def accountConnzHelperReusesConnz : IO Result := do
  let name :=
    "accountConnz sends the exact exchange and decodes populated and empty Connz replies"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges (.ok (replyText (enveloped "N1" connzJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountConnz client "APP" { sort := some .cid, limit := some 10 }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.CONNZ" &&
        jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
          | .ok json => json
          | .error _ => Json.null)
          "{\"sort\":\"cid\",\"limit\":10}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok connz => connz == expectedConnz
    | .error _ => false
  let emptyExchanges ← IO.mkRef ([] : List Exchange)
  let emptyClient : Client String :=
    { host := requestHost emptyExchanges
        (.ok (replyText (enveloped "N1" (emptyConnzJson "N1")))),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let emptyResult ← accountConnz emptyClient "UNKNOWN"
  let emptyOk := match emptyResult with
    | .ok connz => connz == emptyConnz "N1"
    | .error _ => false
  check name (exchangeOk && decodedOk && emptyOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}, empty {emptyOk}"

/-- `accountLeafz` reuses the server monitoring `Leafz` model and binds its
subject, body and deadline. -/
def accountLeafzHelperReusesLeafz : IO Result := do
  let name :=
    "accountLeafz sends the exact exchange and decodes the reused Leafz model"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges (.ok (replyText (enveloped "N1" leafzJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountLeafz client "APP" { subscriptions := true }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.LEAFZ" &&
        String.fromUTF8? exchange.payload == some "{\"subscriptions\":true}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok leafz => leafz == expectedLeafz
    | .error _ => false
  check name (exchangeOk && decodedOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}"

/-- `accountJsz` returns the `AccountDetail` shape, not `JSInfo`; it binds its
exchange, classifies a JetStream server error and refuses a `JSInfo` reply. -/
def accountJszHelperReturnsAccountDetail : IO Result := do
  let name :=
    "accountJsz sends the exact exchange, decodes AccountDetail and refuses JSInfo"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges
    (.ok (replyText (enveloped "N1" accountDetailJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountJsz client "APP" { streams := true, consumer := true }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.JSZ" &&
        jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
          | .ok json => json
          | .error _ => Json.null)
          "{\"streams\":true,\"consumer\":true}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok detail => detail == expectedAccountDetail
    | .error _ => false
  let errExchanges ← IO.mkRef ([] : List Exchange)
  let errReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"code\":500,\"description\":\"jetstream not enabled\"}}"
  let errClient : Client String :=
    { host := requestHost errExchanges (.ok (replyText errReply)),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let errResult ← accountJsz errClient "APP"
  let expectedError : ServerError :=
    { code := 500, err_code := none, description := some "jetstream not enabled" }
  let errOk := isServerError expectedError errResult
  let jsExchanges ← IO.mkRef ([] : List Exchange)
  let jsClient : Client String :=
    { host := requestHost jsExchanges
        (.ok (replyText (enveloped "N1" jsInfoJson))),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let jsResult ← accountJsz jsClient "APP"
  let jsRefused := isMalformedNaming ["name"] jsResult
  check name (exchangeOk && decodedOk && errOk && jsRefused)
    s!"exchange {exchangeOk}, decoded {decodedOk}, serverError {errOk}, jsInfo refused {jsRefused}"

/-- `accountStatz` binds its exchange, decodes `AccountStatz`, and maps the
server's no-reply skip to `.timeout` and a 503 to `.noResponders`. -/
def accountStatzHelperRoutesAndHandlesNoReply : IO Result := do
  let name :=
    "accountStatz sends the exact exchange, decodes AccountStatz and classifies no-reply and 503"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges
    (.ok (replyText (enveloped "N1" accountStatzJson)))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountStatz client "APP" { include_unused := true }
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.APP.STATZ" &&
        String.fromUTF8? exchange.payload == some "{\"include_unused\":true}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := match result with
    | .ok statz => statz == expectedAccountStatz
    | .error _ => false
  let emptyExchanges ← IO.mkRef ([] : List Exchange)
  let emptyClient : Client String :=
    { host := requestHost emptyExchanges
        (.ok (replyText (enveloped "N1" (emptyAccountStatzJson "N1")))),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let emptyResult ← accountStatz emptyClient "UNUSED" { include_unused := true }
  let emptyOk := match emptyResult with
    | .ok statz => statz == emptyAccountStatz "N1"
    | .error _ => false
  let timeoutExchanges ← IO.mkRef ([] : List Exchange)
  let timeoutClient : Client String :=
    { host := requestHost timeoutExchanges (.error .timeout),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let timeoutResult ← accountStatz timeoutClient "UNUSED"
  let timeoutOk := errorEq .timeout timeoutResult
  let noRespExchanges ← IO.mkRef ([] : List Exchange)
  let noRespClient : Client String :=
    { host := requestHost noRespExchanges (.error .noResponders),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let noRespResult ← accountStatz noRespClient "UNUSED"
  let noRespOk := errorEq .noResponders noRespResult
  check name (exchangeOk && decodedOk && emptyOk && timeoutOk && noRespOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}, empty {emptyOk}, timeout {timeoutOk}, noResponders {noRespOk}"

/-- Every direct account helper and `accountNsubs` refuses a declared
non-system account context before any exchange (even with an invalid account
or request), while system and unspecified contexts proceed. -/
def directHelpersRefuseAccountContextBeforeExchange : IO Result := do
  let name :=
    "direct account helpers and accountNsubs refuse a non-system account context before exchange"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host : Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        return .ok (.ok (replyText (enveloped "N1" accountInfoJson)))
      collect := fun exchange => do
        collects.modify (fun recorded => recorded ++ [exchange])
        return .ok #[replyText (enveloped "N1" accountStatzJson)] }
  let client : Client String :=
    { host := host, timeoutMs := 4321, collectionWindowMs := 750,
      context := .account "APP" }
  let info ← accountInfo client "APP"
  let subsz ← accountSubsz client "APP"
  let connz ← accountConnz client "APP"
  let leafz ← accountLeafz client "APP"
  let jsz ← accountJsz client "APP"
  let statz ← accountStatz client "APP"
  let nsubs ← accountNsubs client { acc := "APP", subject := "orders" }
  let badAccount ← accountInfo client "a.b"
  let badNsubs ← accountNsubs client { acc := "", subject := "" }
  let recorded ← exchanges.get
  let collections ← collects.get
  let refusedAll :=
    isPermissionDenied "APP" info && isPermissionDenied "APP" subsz &&
    isPermissionDenied "APP" connz && isPermissionDenied "APP" leafz &&
    isPermissionDenied "APP" jsz && isPermissionDenied "APP" statz &&
    isPermissionDenied "APP" nsubs && isPermissionDenied "APP" badAccount &&
    isPermissionDenied "APP" badNsubs
  let mut allowed := true
  for context in [Context.systemAccount "SYS", Context.unspecified] do
    let refs ← IO.mkRef ([] : List Exchange)
    let host := requestHost refs
      (.ok (replyText (enveloped "N1" accountInfoJson)))
    let client : Client String :=
      { host := host, timeoutMs := 4321, context := context }
    let ok ← match ← accountInfo client "APP" with
      | .ok info => pure (info == expectedAccountInfo)
      | .error _ => pure false
    if !ok then allowed := false
  check name (refusedAll && recorded.length == 0 && collections.length == 0 && allowed)
    s!"refused {refusedAll}, exchanges {recorded.length}, collections {collections.length}, allowed {allowed}"

/-! ## Account-wide `PING` broadcasts and context allowance -/

/-- `accountPingStatz` collects partial responders in delivery order on
`$SYS.REQ.ACCOUNT.PING.STATZ` with a bounded window and binds each responder's
server id to its decoded `AccountStatz`. -/
def accountPingStatzBroadcastsPartialResponders : IO Result := do
  let name :=
    "accountPingStatz collects partial responders on its subject with a bounded window"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let messages : Array Nats.Msg := #[
    replyText (enveloped "N1" accountStatzJson),
    replyText (enveloped "N2" (emptyAccountStatzJson "N2"))]
  let host := collectHost collects messages
  let client : Client String :=
    { host := host, timeoutMs := 4321, collectionWindowMs := 750,
      context := .systemAccount "SYS" }
  let result ← accountPingStatz client { include_unused := true }
  let recorded ← collects.get
  let collectionOk :=
    match recorded with
    | [collection] =>
      collection.subject == "$SYS.REQ.ACCOUNT.PING.STATZ" &&
        String.fromUTF8? collection.payload == some "{\"include_unused\":true}" &&
        collection.timeoutMs == 750 && collection.stopOnEmpty == false
    | _ => false
  let decodedOk := match result with
    | .ok responders =>
      match responders.toList with
      | [first, second] =>
        first.serverId == "N1" &&
        first.response == expectedAccountStatz &&
        second.serverId == "N2" &&
        second.response == emptyAccountStatz "N2"
      | _ => false
    | .error _ => false
  check name (collectionOk && decodedOk)
    s!"collection {collectionOk}, decoded {decodedOk}"

/-- `accountPingStatz` classifies zero replies as a bounded collection
timeout, a single 503 as no-responders, a server error envelope as the typed
error and a malformed reply by its responder id, with a valid control. -/
def accountPingStatzClassifiesCollectOutcomes : IO Result := do
  let name :=
    "accountPingStatz classifies zero replies, 503, server errors and malformed replies"
  let makeClient (window : Nat) (messages : Array Nats.Msg)
      (collects : IO.Ref (List CollectExchange)) : Client String :=
    { host := collectHost collects messages, timeoutMs := 4321,
      collectionWindowMs := window, context := .systemAccount "SYS" }
  let zeroCollects ← IO.mkRef ([] : List CollectExchange)
  let zeroResult ← accountPingStatz (makeClient 900 #[] zeroCollects)
  let zeroOk := errorEq (.collectionTimeout 900) zeroResult
  let zeroRecorded ← zeroCollects.get
  let zeroWindowOk :=
    match zeroRecorded with
    | [collection] =>
      collection.timeoutMs == 900 && collection.stopOnEmpty == false &&
        collection.subject == "$SYS.REQ.ACCOUNT.PING.STATZ"
    | _ => false
  let noRespCollects ← IO.mkRef ([] : List CollectExchange)
  let noRespResult ← accountPingStatz
    (makeClient 750 #[noRespondersReply] noRespCollects)
  let noRespOk := errorEq .noResponders noRespResult
  let errCollects ← IO.mkRef ([] : List CollectExchange)
  let errReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"code\":500,\"err_code\":3,\"description\":\"boom\"}}"
  let errResult ← accountPingStatz
    (makeClient 750 #[replyText errReply] errCollects)
  let expectedError : ServerError :=
    { code := 500, err_code := some 3, description := some "boom" }
  let errOk := isServerError expectedError errResult
  let malCollects ← IO.mkRef ([] : List CollectExchange)
  let malMessages : Array Nats.Msg := #[
    replyText (enveloped "N1" accountStatzJson),
    replyText (enveloped "N2" "{}")]
  let malResult ← accountPingStatz (makeClient 750 malMessages malCollects)
  let malOk := isMalformedNaming ["N2", "server_id"] malResult
  let controlCollects ← IO.mkRef ([] : List CollectExchange)
  let controlResult ← accountPingStatz
    (makeClient 750 #[replyText (enveloped "N1" accountStatzJson)] controlCollects)
  let controlOk := match controlResult with
    | .ok responders =>
      match responders.toList with
      | [only] => only.serverId == "N1" &&
          only.response == expectedAccountStatz
      | _ => false
    | .error _ => false
  check name (zeroOk && zeroWindowOk && noRespOk && errOk && malOk && controlOk)
    s!"zero {zeroOk && zeroWindowOk}, 503 {noRespOk}, serverError {errOk}, malformed {malOk}, control {controlOk}"

/-- `accountPingConnz` collects partial responders in delivery order on
`$SYS.REQ.ACCOUNT.PING.CONNZ` with a bounded window and binds each responder's
server id to its decoded `Connz`. -/
def accountPingConnzBroadcastsPartialResponders : IO Result := do
  let name :=
    "accountPingConnz collects partial responders on its subject with a bounded window"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let messages : Array Nats.Msg := #[
    replyText (enveloped "N1" connzJson),
    replyText (enveloped "N2" (emptyConnzJson "N2"))]
  let host := collectHost collects messages
  let client : Client String :=
    { host := host, timeoutMs := 4321, collectionWindowMs := 600,
      context := .systemAccount "SYS" }
  let result ← accountPingConnz client { limit := some 5 }
  let recorded ← collects.get
  let collectionOk :=
    match recorded with
    | [collection] =>
      collection.subject == "$SYS.REQ.ACCOUNT.PING.CONNZ" &&
        String.fromUTF8? collection.payload == some "{\"limit\":5}" &&
        collection.timeoutMs == 600 && collection.stopOnEmpty == false
    | _ => false
  let decodedOk := match result with
    | .ok responders =>
      match responders.toList with
      | [first, second] =>
        first.serverId == "N1" &&
        first.response == expectedConnz &&
        second.serverId == "N2" &&
        second.response == emptyConnz "N2"
      | _ => false
    | .error _ => false
  check name (collectionOk && decodedOk)
    s!"collection {collectionOk}, decoded {decodedOk}"

/-- `accountPingConnz` classifies zero replies as a bounded collection
timeout, a single 503 as no-responders, a server error envelope as the typed
error and a malformed reply by its responder id, with a valid control. -/
def accountPingConnzClassifiesCollectOutcomes : IO Result := do
  let name :=
    "accountPingConnz classifies zero replies, 503, server errors and malformed replies"
  let makeClient (window : Nat) (messages : Array Nats.Msg)
      (collects : IO.Ref (List CollectExchange)) : Client String :=
    { host := collectHost collects messages, timeoutMs := 4321,
      collectionWindowMs := window, context := .systemAccount "SYS" }
  let zeroCollects ← IO.mkRef ([] : List CollectExchange)
  let zeroResult ← accountPingConnz (makeClient 500 #[] zeroCollects)
  let zeroOk := errorEq (.collectionTimeout 500) zeroResult
  let noRespCollects ← IO.mkRef ([] : List CollectExchange)
  let noRespResult ← accountPingConnz
    (makeClient 600 #[noRespondersReply] noRespCollects)
  let noRespOk := errorEq .noResponders noRespResult
  let errCollects ← IO.mkRef ([] : List CollectExchange)
  let errReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"code\":500,\"err_code\":3,\"description\":\"boom\"}}"
  let errResult ← accountPingConnz
    (makeClient 600 #[replyText errReply] errCollects)
  let expectedError : ServerError :=
    { code := 500, err_code := some 3, description := some "boom" }
  let errOk := isServerError expectedError errResult
  let malCollects ← IO.mkRef ([] : List CollectExchange)
  let malResult ← accountPingConnz
    (makeClient 600 #[replyText (enveloped "N2" "{}")] malCollects)
  let malOk := isMalformedNaming ["N2", "server_id"] malResult
  let controlCollects ← IO.mkRef ([] : List CollectExchange)
  let controlResult ← accountPingConnz
    (makeClient 600 #[replyText (enveloped "N1" connzJson)] controlCollects)
  let controlOk := match controlResult with
    | .ok responders =>
      match responders.toList with
      | [only] => only.serverId == "N1" &&
          only.response == expectedConnz
      | _ => false
    | .error _ => false
  check name (zeroOk && noRespOk && errOk && malOk && controlOk)
    s!"zero {zeroOk}, 503 {noRespOk}, serverError {errOk}, malformed {malOk}, control {controlOk}"

/-- Both account-imported `PING` helpers run from every context (a declared
non-system account, unspecified and the system account) over their bounded
collection. -/
def accountPingHelpersAreAllowedFromEveryContext : IO Result := do
  let name :=
    "accountPingStatz and accountPingConnz are allowed from every account context"
  let contexts : List Context := [.account "APP", .unspecified, .systemAccount "SYS"]
  let mut statzOk := true
  let mut connzOk := true
  for context in contexts do
    let statzCollects ← IO.mkRef ([] : List CollectExchange)
    let statzClient : Client String :=
      { host := collectHost statzCollects
          #[replyText (enveloped "N1" accountStatzJson)],
        timeoutMs := 4321, collectionWindowMs := 750, context := context }
    let statzResult ← accountPingStatz statzClient
    let statzRecorded ← statzCollects.get
    let ok :=
      match statzResult, statzRecorded with
      | .ok responders, [collection] =>
        match responders.toList with
        | [only] =>
          only.serverId == "N1" &&
          only.response == expectedAccountStatz &&
          collection.subject == "$SYS.REQ.ACCOUNT.PING.STATZ" &&
          collection.timeoutMs == 750 && collection.stopOnEmpty == false
        | _ => false
      | _, _ => false
    if !ok then statzOk := false
    let connzCollects ← IO.mkRef ([] : List CollectExchange)
    let connzClient : Client String :=
      { host := collectHost connzCollects
          #[replyText (enveloped "N1" connzJson)],
        timeoutMs := 4321, collectionWindowMs := 600, context := context }
    let connzResult ← accountPingConnz connzClient
    let connzRecorded ← connzCollects.get
    let connzBatchOk :=
      match connzResult, connzRecorded with
      | .ok responders, [collection] =>
        match responders.toList with
        | [only] =>
          only.serverId == "N1" &&
          only.response == expectedConnz &&
          collection.subject == "$SYS.REQ.ACCOUNT.PING.CONNZ" &&
          collection.timeoutMs == 600 && collection.stopOnEmpty == false
        | _ => false
      | _, _ => false
    if !connzBatchOk then connzOk := false
  check name (statzOk && connzOk)
    s!"statz {statzOk}, connz {connzOk}"

/-! ## `NSUBS` -/

/-- The bare `NSUBS` reply decoder accepts nonnegative integers and refuses a
negative, fractional, string, boolean, null, array, object or malformed
document with a named error. -/
def nsubsResultDecodesRawNonnegativeIntegerStrictly : IO Result := do
  let name :=
    "NsubsResult decodes nonnegative bare integers strictly and refuses malformed, negative and wrong-typed replies"
  let validOk :=
    (NsubsResult.ofJsonString? "7").toOption == some 7 &&
    (NsubsResult.ofJsonString? "0").toOption == some 0 &&
    (NsubsResult.ofJson? (j "42")).toOption == some 42
  let badValues := ["-1", "1.5", "\"7\"", "null", "true", "[]", "{}"]
  let badValueOk := badValues.all fun text =>
    match NsubsResult.ofJson? (j text) with
    | .error message => message.contains "nonnegative integer"
    | .ok _ => false
  let badDocumentOk := ["7x", "", "{\"nsubs\":7}"].all fun text =>
    match NsubsResult.ofJsonString? text with
    | .error message => !message.isEmpty
    | .ok _ => false
  check name (validOk && badValueOk && badDocumentOk)
    s!"valid {validOk}, bad values {badValueOk}, bad documents {badDocumentOk}"

/-- `accountNsubs` binds its body and deadline, decodes a bare integer reply
and refuses malformed, negative and wrong-typed replies as `.malformed`. -/
def accountNsubsHelperCarriesExactBodyAndDecodesRawInteger : IO Result := do
  let name :=
    "accountNsubs binds its request and decodes a bare integer reply or refuses it as malformed"
  let request : NsubsRequest := { acc := "APP", subject := "orders.*" }
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host := requestHost exchanges (.ok (replyText "7"))
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← accountNsubs client request
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.ACCOUNT.NSUBS" &&
        jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
          | .ok json => json
          | .error _ => Json.null)
          "{\"acc\":\"APP\",\"subject\":\"orders.*\"}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let decodedOk := okIs 7 result
  let zeroRefs ← IO.mkRef ([] : List Exchange)
  let zeroClient : Client String :=
    { host := requestHost zeroRefs (.ok (replyText "0")),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let zeroResult ← accountNsubs zeroClient { acc := "APP", subject := "orders.created" }
  let zeroOk := okIs 0 zeroResult
  let badReplies := ["-1", "1.5", "\"7\"", "null", "true", "not json", "", "{\"nsubs\":7}"]
  let mut malformedOk := true
  for reply in badReplies do
    let refs ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost refs (.ok (replyText reply)),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let ok ← match ← accountNsubs client request with
      | .error (.malformed message) => pure (!message.isEmpty)
      | _ => pure false
    if !ok then malformedOk := false
  check name (exchangeOk && decodedOk && zeroOk && malformedOk)
    s!"exchange {exchangeOk}, decoded {decodedOk}, zero {zeroOk}, malformed {malformedOk}"

/-- `NsubsRequest` validation refuses a non-token account and an invalid
subject before any exchange, while literal and wildcard subjects proceed. -/
def nsubsRefusesInvalidRequestComponentsBeforeExchange : IO Result := do
  let name :=
    "NsubsRequest refuses invalid account and subject components before any exchange"
  let validRequests : List NsubsRequest :=
    [{ acc := "APP", subject := "orders" },
     { acc := "APP", subject := "orders.*" },
     { acc := "APP", subject := "orders.>" }]
  let validOk := validRequests.all fun request =>
    match NsubsRequest.validate request with
    | .ok () => true
    | .error _ => false
  let badAccounts := ["", "a.b", "a b", "APP*"]
  let accountOk := badAccounts.all fun acc =>
    match NsubsRequest.validate { acc := acc, subject := "orders" } with
    | .error message => message.contains "account" && message.contains acc
    | .ok () => false
  let badSubjects := ["", "a..b", "a b", "a.*b"]
  let subjectOk := badSubjects.all fun subject =>
    match NsubsRequest.validate { acc := "APP", subject := subject } with
    | .error message => message.contains "subject" && message.contains subject
    | .ok () => false
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host : Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        return .ok (.ok (replyText "1"))
      collect := fun _ => return .ok #[] }
  let client : Client String :=
    { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
  let badAccountResult ← accountNsubs client { acc := "a.b", subject := "orders" }
  let badSubjectResult ← accountNsubs client { acc := "APP", subject := "a..b" }
  let recorded ← exchanges.get
  let refusedOk :=
    isInvalidRequestNaming "account" badAccountResult &&
    isInvalidRequestNaming "subject" badSubjectResult &&
    recorded.length == 0
  check name (validOk && accountOk && subjectOk && refusedOk)
    s!"valid {validOk}, accounts {accountOk}, subjects {subjectOk}, refused {refusedOk}"

/-- `accountNsubs` maps a missing reply to the client's typed timeout,
no-responders or close case and keeps the exchange on `$SYS.REQ.ACCOUNT.NSUBS`. -/
def accountNsubsMapsNoReplyAndErrors : IO Result := do
  let name :=
    "accountNsubs maps no reply to typed timeout, noResponders and closed without exchanging elsewhere"
  let request : NsubsRequest := { acc := "APP", subject := "orders" }
  let outcomes : List (Nats.RequestResult × Error String) :=
    [(.error .timeout, .timeout),
     (.error .noResponders, .noResponders),
     (.error (.closed (some "drain")), .closed (some "drain"))]
  let mut allOk := true
  let mut detail := ""
  for (answer, expected) in outcomes do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges answer, timeoutMs := 4321,
        context := .systemAccount "SYS" }
    let result ← accountNsubs client request
    let recorded ← exchanges.get
    let exchangeOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == "$SYS.REQ.ACCOUNT.NSUBS" &&
          exchange.timeoutMs == 4321 &&
          jsonIs (match Json.parse (String.fromUTF8? exchange.payload |>.getD "") with
            | .ok json => json
            | .error _ => Json.null)
            "{\"acc\":\"APP\",\"subject\":\"orders\"}"
      | _ => false
    let ok := errorEq expected result && exchangeOk
    if !ok then
      allOk := false
      detail := s!"got {repr result} on {repr expected}"
  check name allOk detail

/-! ## Every account monitoring check -/

/-- Every account monitoring check. -/
def run : IO (List Result) := do
  let wires ← accountWiresAndSubjectsAreExact
  let targeted ← targetedAccountSubjectRefusesInvalidAccountTokens
  let options ← accountStatzOptionsEncodeExactKeysAndOmitUnset
  let nsubsBody ← nsubsRequestEncodesAccSubjectAndOmitsQueue
  let infoFixture ← accountInfoFixtureDecodesStrictly
  let detailStrict ← accountDetailDecodesStrictly
  let detailDistinct ← accountDetailIsDistinctFromJsInfo
  let statStrict ← accountStatDecodesStrictly
  let statzFixture ← accountStatzDecodesFullFixtureStrictly
  let statzEmpty ← accountStatzDecodesEmptyFixture
  let malformed ← malformedJsonDistinctFromMissingMembersOnAccountModels
  let idempotent ← decodingIsIdempotentAndUnknownMembersTolerated
  let infoHelper ← accountInfoHelperRoutesAndClassifiesServerError
  let subszHelper ← accountSubszHelperReusesSubsz
  let connzHelper ← accountConnzHelperReusesConnz
  let leafzHelper ← accountLeafzHelperReusesLeafz
  let jszHelper ← accountJszHelperReturnsAccountDetail
  let statzHelper ← accountStatzHelperRoutesAndHandlesNoReply
  let contextGuard ← directHelpersRefuseAccountContextBeforeExchange
  let pingStatzPartial ← accountPingStatzBroadcastsPartialResponders
  let pingStatzErrors ← accountPingStatzClassifiesCollectOutcomes
  let pingConnzPartial ← accountPingConnzBroadcastsPartialResponders
  let pingConnzErrors ← accountPingConnzClassifiesCollectOutcomes
  let pingContexts ← accountPingHelpersAreAllowedFromEveryContext
  let nsubsResult ← nsubsResultDecodesRawNonnegativeIntegerStrictly
  let nsubsHelper ← accountNsubsHelperCarriesExactBodyAndDecodesRawInteger
  let nsubsValidation ← nsubsRefusesInvalidRequestComponentsBeforeExchange
  let nsubsErrors ← accountNsubsMapsNoReplyAndErrors
  return [ wires, targeted, options, nsubsBody, infoFixture, detailStrict,
    detailDistinct, statStrict, statzFixture, statzEmpty, malformed, idempotent,
    infoHelper, subszHelper, connzHelper, leafzHelper, jszHelper, statzHelper,
    contextGuard, pingStatzPartial, pingStatzErrors, pingConnzPartial,
    pingConnzErrors, pingContexts, nsubsResult, nsubsHelper, nsubsValidation,
    nsubsErrors ]

end NatsTest.Sys.AccountMonitor
