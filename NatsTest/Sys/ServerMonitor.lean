/-
  Checks for the server monitoring endpoints: endpoint names and subject
  builders, every endpoint's option JSON body, every documented response shape
  decoded strictly from literal nats-server v2.15.3 JSON, the bare `IDZ` and
  `STATSZ` shapes versus the `ServerAPIResponse` envelope, and the broadcast
  and targeted request helpers over a deterministic fake host.

  Each response check pairs the server-shaped fixture (carrying unknown members
  that must be ignored) with the exact expected record, removes every required
  member and requires a refusal naming it, removes every optional member and
  checks its absent default, replaces every modeled member with a wrong type or
  `null` and requires refusal, and refuses non-object documents.  The request
  checks bind reconstructed `Exchange` and `CollectExchange` values, so a
  helper that addresses another subject, sends another body or uses another
  window cannot pass.
-/
import Nats.Sys.Server.Monitor
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.Sys.ServerMonitor

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.Sys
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

/-- A JSON value parsed from a literal; `null` when the literal is malformed,
which the control checks would catch. -/
private def j (text : String) : Json :=
  match Json.parse text with
  | .ok json => json
  | .error _ => Json.null

/-- Whether `actual` equals the JSON document `text` parses to. -/
private def jsonIs (actual : Json) (text : String) : Bool :=
  match Json.parse text with
  | .ok expected => actual == expected
  | .error _ => false

/-- Remove a top-level member from a JSON object. -/
private def withoutMember? (json : Json) (key : String) : Option Json :=
  match json.getObj? with
  | .ok map => some (Json.mkObj (map.erase key).toList)
  | .error _ => none

/-- Remove several top-level members from a JSON object. -/
private def withoutMembers (json : Json) : List String → Option Json
  | [] => some json
  | key :: rest =>
    match withoutMember? json key with
    | some next => withoutMembers next rest
    | none => none

/-- Replace a top-level member of a JSON object. -/
private def withMember (json : Json) (key : String) (value : Json) : Json :=
  json.setObjVal! key value

/-- Whether a JSON value is refused by a decoder. -/
private def refused {α : Type} (result : Except String α) : Bool :=
  match result with
  | .error _ => true
  | .ok _ => false

/-- Whether an `Except` result is a success. -/
private def isOk {ε α : Type} : Except ε α → Bool
  | .ok _ => true
  | .error _ => false

/-- A check-detail description of a client outcome. -/
private def describeError {α : Type} : Except (Error String) α → String
  | .ok _ => "ok"
  | .error error => s!"error {repr error}"

/-- A check-detail description of a decoder outcome. -/
private def describeStringError {α : Type} : Except String α → String
  | .ok _ => "ok"
  | .error message => s!"refused ({message})"

/-! ## Wrong-type variant builders -/

private def wrongString (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "1"), (key, Json.null), (key, j "true")]

private def wrongInt (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "true")]

private def wrongNat (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "-1")]

private def wrongFloat (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "true")]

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

private def testServerInfo : ServerInfo :=
  { name := "S1"
    host := "127.0.0.1"
    id := "N1"
    ver := "2.15.3"
    jetstream := true
    flags := 1
    seq := 42
    time := "2026-12-30T10:00:00Z" }

private def statszDataJson : String :=
  "{\"start\":\"2026-12-30T10:00:00Z\",\"mem\":1024,\"cores\":4,\"cpu\":0.25," ++
  "\"connections\":2,\"total_connections\":10,\"active_accounts\":1," ++
  "\"subscriptions\":5," ++
  "\"sent\":{\"msgs\":6,\"bytes\":60,\"gateways\":{\"msgs\":1,\"bytes\":10}," ++
  "\"routes\":{\"msgs\":2,\"bytes\":20},\"leafs\":{\"msgs\":3,\"bytes\":30}}," ++
  "\"sent_to_clients\":{\"msgs\":4,\"bytes\":40}," ++
  "\"received\":{\"msgs\":7,\"bytes\":70,\"leafs\":{\"msgs\":1,\"bytes\":1}}," ++
  "\"received_from_clients\":{\"msgs\":8,\"bytes\":80},\"slow_consumers\":1," ++
  "\"slow_consumer_stats\":{\"clients\":1,\"routes\":0,\"gateways\":0,\"leafs\":0}," ++
  "\"stale_connections\":2," ++
  "\"stale_connection_stats\":{\"clients\":1,\"routes\":1,\"gateways\":0,\"leafs\":0}," ++
  "\"stalled_clients\":3," ++
  "\"routes\":[{\"rid\":1,\"name\":\"R1\",\"sent\":{\"msgs\":1,\"bytes\":2}," ++
  "\"received\":{\"msgs\":3,\"bytes\":4},\"pending\":5}]," ++
  "\"gateways\":[{\"gwid\":2,\"name\":\"G1\",\"sent\":{\"msgs\":5,\"bytes\":6}," ++
  "\"received\":{\"msgs\":7,\"bytes\":8},\"inbound_connections\":1}]," ++
  "\"active_servers\":3,\"jetstream\":{\"config\":{\"x\":1}}," ++
  "\"gomemlimit\":4096,\"gomaxprocs\":8,\"future\":{\"nested\":true}}"

private def expectedStats : ServerStats :=
  { start := "2026-12-30T10:00:00Z"
    mem := 1024
    cores := 4
    cpu := 0.25
    connections := 2
    total_connections := 10
    active_accounts := 1
    subscriptions := 5
    sent := { msgs := 6, bytes := 60, gateways := some { msgs := 1, bytes := 10 }, routes := some { msgs := 2, bytes := 20 }, leafs := some { msgs := 3, bytes := 30 } }
    sent_to_clients := { msgs := 4, bytes := 40 }
    received := { msgs := 7, bytes := 70, leafs := some { msgs := 1, bytes := 1 } }
    received_from_clients := { msgs := 8, bytes := 80 }
    slow_consumers := 1
    slow_consumer_stats := some { clients := 1, routes := 0, gateways := 0, leafs := 0 }
    stale_connections := some 2
    stale_connection_stats := some { clients := 1, routes := 1, gateways := 0, leafs := 0 }
    stalled_clients := some 3
    routes := some #[{ rid := 1, name := some "R1", sent := { msgs := 1, bytes := 2 }, received := { msgs := 3, bytes := 4 }, pending := 5 }]
    gateways := some #[{ gwid := 2, name := some "G1", sent := { msgs := 5, bytes := 6 }, received := { msgs := 7, bytes := 8 }, inbound_connections := 1 }]
    active_servers := some 3
    jetstream := some (j "{\"config\":{\"x\":1}}")
    gomemlimit := some 4096
    gomaxprocs := some 8 }

private def expectedStatsMinimal : ServerStats :=
  { start := "2026-12-30T10:00:00Z"
    mem := 1024
    cores := 4
    cpu := 0.25
    connections := 2
    total_connections := 10
    active_accounts := 1
    subscriptions := 5
    sent := { msgs := 6, bytes := 60, gateways := some { msgs := 1, bytes := 10 }, routes := some { msgs := 2, bytes := 20 }, leafs := some { msgs := 3, bytes := 30 } }
    sent_to_clients := { msgs := 4, bytes := 40 }
    received := { msgs := 7, bytes := 70, leafs := some { msgs := 1, bytes := 1 } }
    received_from_clients := { msgs := 8, bytes := 80 }
    slow_consumers := 1 }

private def statszMsgJson : String :=
  "{\"server\":" ++ serverInfoJson "N1" ++ ",\"statsz\":" ++ statszDataJson ++ "}"

private def expectedStatsMsg : ServerStatsMsg :=
  { server := testServerInfo
    statsz := expectedStats }

private def varzJson : String :=
  "{\"server_id\":\"N1\",\"server_name\":\"S1\",\"version\":\"2.15.3\",\"proto\":1," ++
  "\"go\":\"go1.24\",\"host\":\"127.0.0.1\",\"port\":4222,\"max_connections\":1024," ++
  "\"ping_interval\":120000000000,\"ping_max\":3,\"http_host\":\"127.0.0.1\"," ++
  "\"http_port\":8222,\"http_base_path\":\"/\",\"https_port\":0,\"auth_timeout\":1.5," ++
  "\"max_control_line\":4096,\"max_payload\":1048576,\"max_pending\":67108864," ++
  "\"tls_timeout\":2,\"write_deadline\":10000000000," ++
  "\"start\":\"2026-12-30T10:00:00Z\",\"now\":\"2026-12-30T10:00:05Z\"," ++
  "\"uptime\":\"5s\",\"mem\":2048,\"cores\":4,\"gomaxprocs\":4,\"cpu\":0.75," ++
  "\"connections\":2,\"total_connections\":10,\"routes\":0,\"remotes\":0," ++
  "\"leafnodes\":0,\"in_msgs\":1,\"in_bytes\":2,\"in_client_msgs\":3," ++
  "\"in_client_bytes\":4,\"out_msgs\":5,\"out_bytes\":6,\"out_client_msgs\":7," ++
  "\"out_client_bytes\":8,\"slow_consumers\":0,\"stale_connections\":0," ++
  "\"stalled_clients\":0,\"subscriptions\":9," ++
  "\"config_load_time\":\"2026-12-30T10:00:00Z\",\"config_digest\":\"abc123\"," ++
  "\"git_commit\":\"deadbeef\",\"system_account\":\"SYS\",\"tags\":[\"a\",\"b\"]," ++
  "\"metadata\":{\"k\":\"v\"},\"connect_urls\":[\"nats://127.0.0.1:4222\"]," ++
  "\"ws_connect_urls\":[\"ws://127.0.0.1:8080\"]," ++
  "\"jetstream\":{\"stats\":{\"memory\":1}}," ++
  "\"cluster\":{\"name\":\"C1\"},\"http_req_stats\":{},\"future\":true}"

private def expectedVarz : Varz :=
  { server_id := "N1"
    server_name := "S1"
    version := "2.15.3"
    proto := 1
    go := "go1.24"
    host := "127.0.0.1"
    port := 4222
    max_connections := 1024
    ping_interval := 120000000000
    ping_max := 3
    http_host := "127.0.0.1"
    http_port := 8222
    http_base_path := "/"
    https_port := 0
    auth_timeout := 1.5
    max_control_line := 4096
    max_payload := 1048576
    max_pending := 67108864
    tls_timeout := 2.0
    write_deadline := 10000000000
    start := "2026-12-30T10:00:00Z"
    now := "2026-12-30T10:00:05Z"
    uptime := "5s"
    mem := 2048
    cores := 4
    gomaxprocs := 4
    cpu := 0.75
    connections := 2
    total_connections := 10
    routes := 0
    remotes := 0
    leafnodes := 0
    in_msgs := 1
    in_bytes := 2
    in_client_msgs := 3
    in_client_bytes := 4
    out_msgs := 5
    out_bytes := 6
    out_client_msgs := 7
    out_client_bytes := 8
    slow_consumers := 0
    stale_connections := 0
    stalled_clients := 0
    subscriptions := 9
    config_load_time := "2026-12-30T10:00:00Z"
    config_digest := "abc123"
    git_commit := some "deadbeef"
    system_account := some "SYS"
    tags := some #["a", "b"]
    metadata := some [("k", "v")]
    connect_urls := some #["nats://127.0.0.1:4222"]
    ws_connect_urls := some #["ws://127.0.0.1:8080"]
    jetstream := some (j "{\"stats\":{\"memory\":1}}") }

private def expectedVarzMinimal : Varz :=
  { expectedVarz with git_commit := none, system_account := none, tags := none, metadata := none, connect_urls := none, ws_connect_urls := none, jetstream := none }

private def subDetailJson : String :=
  "{\"account\":\"APP\",\"account_tag\":\"T\",\"subject\":\"a.b\",\"qgroup\":\"q\"," ++
  "\"sid\":\"1\",\"msgs\":2,\"max\":5,\"cid\":7,\"future\":1}"

private def expectedSubDetail : SubDetail :=
  { account := some "APP"
    account_tag := some "T"
    subject := "a.b"
    qgroup := some "q"
    sid := "1"
    msgs := 2
    max := some 5
    cid := 7 }

private def expectedSubDetailMinimal : SubDetail :=
  { subject := "a.b"
    sid := "1"
    msgs := 2
    cid := 7 }

private def subszJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"num_subscriptions\":3,\"num_cache\":1," ++
  "\"num_inserts\":2,\"num_removes\":3,\"num_matches\":4,\"cache_hit_rate\":0.5," ++
  "\"total\":2,\"offset\":0,\"limit\":1024,\"subscriptions_list\":[" ++
  subDetailJson ++ "],\"future\":true}"

private def expectedSubsz : Subsz :=
  { server_id := "N1"
    now := "t"
    num_subscriptions := 3
    total := 2
    offset := 0
    limit := 1024
    subscriptions_list := some #[expectedSubDetail] }

private def expectedSubszMinimal : Subsz :=
  { expectedSubsz with subscriptions_list := none }

private def proxyInfoJson : String :=
  "{\"key\":\"pk\",\"future\":true}"

private def expectedProxyInfo : ProxyInfo :=
  { key := "pk" }

private def connInfoJson : String :=
  "{\"cid\":1,\"kind\":\"Client\",\"type\":\"nats\",\"ip\":\"127.0.0.1\"," ++
  "\"port\":5000,\"start\":\"s\",\"last_activity\":\"la\",\"stop\":\"st\"," ++
  "\"reason\":\"done\",\"rtt\":\"1ms\",\"uptime\":\"5s\",\"idle\":\"1s\"," ++
  "\"pending_bytes\":10,\"in_msgs\":1,\"out_msgs\":2,\"in_bytes\":3," ++
  "\"out_bytes\":4,\"stalls\":0,\"subscriptions\":2,\"name\":\"c1\"," ++
  "\"lang\":\"go\",\"version\":\"1.0\",\"tls_version\":\"1.3\"," ++
  "\"tls_cipher_suite\":\"X\",\"tls_first\":true,\"authorized_user\":\"u\"," ++
  "\"account\":\"APP\",\"subscriptions_list\":[\"a\",\"b\"],\"jwt\":\"j\"," ++
  "\"issuer_key\":\"ik\",\"name_tag\":\"nt\",\"tags\":[\"t1\"]," ++
  "\"mqtt_client\":\"m1\",\"proxy\":{\"key\":\"pk\"},\"future\":true}"

private def expectedConnInfo : ConnInfo :=
  { cid := 1
    kind := some "Client"
    client_type := some "nats"
    ip := "127.0.0.1"
    port := 5000
    start := "s"
    last_activity := "la"
    stop := some "st"
    reason := some "done"
    rtt := some "1ms"
    uptime := "5s"
    idle := "1s"
    pending_bytes := 10
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    stalls := some 0
    subscriptions := 2
    name := some "c1"
    lang := some "go"
    version := some "1.0"
    tls_version := some "1.3"
    tls_cipher_suite := some "X"
    tls_first := some true
    authorized_user := some "u"
    account := some "APP"
    subscriptions_list := some #["a", "b"]
    jwt := some "j"
    issuer_key := some "ik"
    name_tag := some "nt"
    tags := some #["t1"]
    mqtt_client := some "m1"
    proxy := some { key := "pk" } }

private def expectedConnInfoMinimal : ConnInfo :=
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
    subscriptions := 2 }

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

private def subjectPermissionJson : String :=
  "{\"allow\":[\"a.>\"],\"deny\":[\"b\"],\"future\":true}"

private def expectedSubjectPermission : SubjectPermission :=
  { allow := some #["a.>"]
    deny := some #["b"] }

private def expectedSubjectPermissionMinimal : SubjectPermission :=
  { allow := none
    deny := none }

private def routeInfoJson : String :=
  "{\"rid\":1,\"remote_id\":\"R1\",\"remote_name\":\"RN\",\"did_solicit\":true," ++
  "\"is_configured\":false,\"ip\":\"10.0.0.1\",\"port\":6222,\"start\":\"s\"," ++
  "\"last_activity\":\"la\",\"rtt\":\"1ms\",\"uptime\":\"5s\",\"idle\":\"1s\"," ++
  "\"import\":{\"allow\":[\"x\"],\"deny\":[\"y\"]},\"export\":{\"allow\":[\"z\"]}," ++
  "\"pending_size\":10,\"in_msgs\":1,\"out_msgs\":2,\"in_bytes\":3," ++
  "\"out_bytes\":4,\"subscriptions\":5,\"subscriptions_list\":[\"a\"]," ++
  "\"subscriptions_list_detail\":[{\"subject\":\"a.b\",\"sid\":\"1\"," ++
  "\"msgs\":2,\"cid\":7}]," ++
  "\"account\":\"APP\",\"compression\":\"gzip\",\"future\":true}"

private def expectedRouteInfo : RouteInfo :=
  { rid := 1
    remote_id := "R1"
    remote_name := "RN"
    did_solicit := true
    is_configured := false
    ip := "10.0.0.1"
    port := 6222
    start := "s"
    last_activity := "la"
    rtt := some "1ms"
    uptime := "5s"
    idle := "1s"
    import_permissions := some { allow := some #["x"], deny := some #["y"] }
    export_permissions := some { allow := some #["z"], deny := none }
    pending_size := 10
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    subscriptions := 5
    subscriptions_list := some #["a"]
    subscriptions_list_detail := some #[expectedSubDetailMinimal]
    account := some "APP"
    compression := some "gzip" }

private def expectedRouteInfoMinimal : RouteInfo :=
  { rid := 1
    remote_id := "R1"
    remote_name := "RN"
    did_solicit := true
    is_configured := false
    ip := "10.0.0.1"
    port := 6222
    start := "s"
    last_activity := "la"
    uptime := "5s"
    idle := "1s"
    pending_size := 10
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    subscriptions := 5 }

private def routezJson : String :=
  "{\"server_id\":\"N1\",\"server_name\":\"S1\",\"now\":\"t\",\"num_routes\":1," ++
  "\"import\":{\"allow\":[\"a.>\"],\"deny\":[\"b\"]}," ++
  "\"export\":{\"allow\":[\"c\"]},\"routes\":[" ++ routeInfoJson ++ "]," ++
  "\"future\":true}"

private def expectedRoutez : Routez :=
  { server_id := "N1"
    server_name := "S1"
    now := "t"
    num_routes := 1
    routes := #[expectedRouteInfo]
    import_permissions := some { allow := some #["a.>"], deny := some #["b"] }
    export_permissions := some { allow := some #["c"], deny := none } }

private def expectedRoutezMinimal : Routez :=
  { expectedRoutez with import_permissions := none, export_permissions := none }

private def gatewayzJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"name\":\"S1\",\"host\":\"h\",\"port\":7222," ++
  "\"outbound_gateways\":{\"A\":{\"configured\":false},\"B\":{\"configured\":true}}," ++
  "\"inbound_gateways\":{\"B\":[{\"configured\":true}]},\"future\":true}"

private def expectedGatewayz : Gatewayz :=
  { server_id := "N1"
    now := "t"
    name := some "S1"
    host := some "h"
    port := some 7222
    outbound_gateways := j "{\"A\":{\"configured\":false},\"B\":{\"configured\":true}}"
    inbound_gateways := j "{\"B\":[{\"configured\":true}]}" }

private def expectedGatewayzMinimal : Gatewayz :=
  { expectedGatewayz with name := none, host := none, port := none }

private def leafInfoJson : String :=
  "{\"id\":1,\"name\":\"L1\",\"is_spoke\":true,\"is_isolated\":false," ++
  "\"account\":\"APP\",\"ip\":\"127.0.0.1\",\"port\":7422,\"rtt\":\"1ms\"," ++
  "\"in_msgs\":1,\"out_msgs\":2,\"in_bytes\":3,\"out_bytes\":4," ++
  "\"subscriptions\":5,\"subscriptions_list\":[\"a\"],\"compression\":\"gzip\"," ++
  "\"websocket\":true,\"proxy\":{\"key\":\"k\"},\"future\":1}"

private def expectedLeafInfo : LeafInfo :=
  { id := 1
    name := "L1"
    is_spoke := true
    is_isolated := some false
    account := "APP"
    ip := "127.0.0.1"
    port := 7422
    rtt := some "1ms"
    in_msgs := 1
    out_msgs := 2
    in_bytes := 3
    out_bytes := 4
    subscriptions := 5
    subscriptions_list := some #["a"]
    compression := some "gzip"
    websocket := some true
    proxy := some { key := "k" } }

private def expectedLeafInfoMinimal : LeafInfo :=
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

private def accountzJson : String :=
  "{\"server_id\":\"N1\",\"now\":\"t\",\"system_account\":\"SYS\"," ++
  "\"accounts\":[\"SYS\",\"APP\"],\"account_detail\":" ++ accountInfoJson ++
  ",\"future\":true}"

private def expectedAccountz : Accountz :=
  { server_id := "N1"
    now := "t"
    system_account := some "SYS"
    accounts := some #["SYS", "APP"]
    account_detail := some expectedAccountInfo }

private def expectedAccountzMinimal : Accountz :=
  { expectedAccountz with system_account := none, accounts := none, account_detail := none }

private def jsApiJson : String :=
  "{\"level\":1,\"total\":5,\"errors\":1,\"inflight\":2,\"future\":true}"

private def expectedJsApi : JetStreamAPIStats :=
  { level := 1
    total := 5
    errors := 1
    inflight := some 2 }

private def expectedJsApiMinimal : JetStreamAPIStats :=
  { level := 1
    total := 5
    errors := 1 }

private def jsStatsJson : String :=
  "{\"memory\":100,\"storage\":200,\"reserved_memory\":10,\"reserved_storage\":20," ++
  "\"accounts\":1,\"ha_assets\":2,\"api\":{\"level\":1,\"total\":5,\"errors\":1}," ++
  "\"future\":true}"

private def expectedJsStats : JetStreamStats :=
  { memory := 100
    storage := 200
    reserved_memory := 10
    reserved_storage := 20
    accounts := 1
    ha_assets := 2
    api := { level := 1, total := 5, errors := 1 } }

private def accountDetailJson : String :=
  "{\"name\":\"APP\",\"id\":\"ID\",\"memory\":1,\"storage\":2," ++
  "\"reserved_memory\":3,\"reserved_storage\":4,\"accounts\":1,\"ha_assets\":0," ++
  "\"api\":{\"level\":0,\"total\":1,\"errors\":0},\"stream_detail\":[]," ++
  "\"future\":true}"

private def expectedAccountDetail : AccountDetail :=
  { name := "APP"
    id := "ID"
    memory := 1
    storage := 2
    reserved_memory := 3
    reserved_storage := 4
    api := { level := 0, total := 1, errors := 0 } }

private def jszJson : String :=
  "{\"memory\":100,\"storage\":200,\"reserved_memory\":10,\"reserved_storage\":20," ++
  "\"accounts\":1,\"ha_assets\":2," ++
  "\"api\":{\"level\":1,\"total\":5,\"errors\":1,\"inflight\":2}," ++
  "\"server_id\":\"N1\",\"now\":\"t\",\"disabled\":false," ++
  "\"config\":{\"max_memory\":100},\"limits\":{\"max_memory\":100}," ++
  "\"streams\":3,\"streams_leader\":1,\"consumers\":4,\"consumers_leader\":2," ++
  "\"messages\":5,\"bytes\":6,\"meta_cluster\":{\"name\":\"C\"}," ++
  "\"account_details\":[" ++ accountDetailJson ++ "],\"total\":3,\"future\":true}"

private def expectedJsz : JSInfo :=
  { memory := 100
    storage := 200
    reserved_memory := 10
    reserved_storage := 20
    accounts := 1
    ha_assets := 2
    api := { level := 1, total := 5, errors := 1, inflight := some 2 }
    server_id := "N1"
    now := "t"
    disabled := some false
    config := some (j "{\"max_memory\":100}")
    limits := some (j "{\"max_memory\":100}")
    streams := 3
    streams_leader := some 1
    consumers := 4
    consumers_leader := some 2
    messages := 5
    bytes := 6
    meta_cluster := some (j "{\"name\":\"C\"}")
    account_details := some #[expectedAccountDetail]
    total := 3 }

private def expectedJszMinimal : JSInfo :=
  { expectedJsz with disabled := none, config := none, limits := none, streams_leader := none, consumers_leader := none, meta_cluster := none, account_details := none }

private def healthzErrorJson : String :=
  "{\"type\":\"CONNECTION\",\"account\":\"APP\",\"stream\":\"S\",\"consumer\":\"C\"," ++
  "\"error\":\"e\",\"future\":true}"

private def expectedHealthzError : HealthzError :=
  { error_type := "CONNECTION"
    account := some "APP"
    stream := some "S"
    consumer := some "C"
    error := some "e" }

private def expectedHealthzErrorMinimal : HealthzError :=
  { error_type := "CONNECTION" }

private def healthzJson : String :=
  "{\"status\":\"error\",\"status_code\":503,\"error\":\"boom\",\"errors\":[" ++
  "{\"type\":\"CONNECTION\",\"account\":\"APP\",\"stream\":\"S\"," ++
  "\"consumer\":\"C\",\"error\":\"e\"},{\"type\":\"NEW_KIND\"}],\"future\":true}"

private def expectedHealthz : HealthStatus :=
  { status := "error"
    status_code := some 503
    error := some "boom"
    errors := some #[expectedHealthzError, { error_type := "NEW_KIND" }] }

private def expectedHealthzMinimal : HealthStatus :=
  { expectedHealthz with status_code := none, error := none, errors := none }

private def expvarzJson : String :=
  "{\"memstats\":{\"alloc\":1,\"nested\":{\"x\":[1,2]}}," ++
  "\"cmdline\":[\"nats-server\",\"-c\",\"x\"],\"future\":true}"

private def expectedExpvarz : ExpvarzStatus :=
  { memstats := j "{\"alloc\":1,\"nested\":{\"x\":[1,2]}}"
    cmdline := j "[\"nats-server\",\"-c\",\"x\"]" }

private def ipqueueszJson : String :=
  "{\"q1\":{\"pending\":1,\"in_progress\":2}," ++
  "\"q2\":{\"pending\":0,\"future\":true}}"

private def expectedIpqueuesz : IpqueueszStatus :=
  { entries := [("q1", { pending := 1, in_progress := some 2 }), ("q2", { pending := 0, in_progress := none })] }

private def raftzGroupJson : String :=
  "{\"id\":\"g\",\"state\":\"Leader\",\"size\":3,\"quorum_needed\":2," ++
  "\"committed\":10,\"applied\":9,\"ever_had_leader\":true,\"term\":4," ++
  "\"pterm\":3,\"pindex\":8,\"system_account\":false," ++
  "\"traffic_account\":\"APP\",\"ipq_proposal_len\":1,\"ipq_entry_len\":2," ++
  "\"ipq_resp_len\":3,\"ipq_apply_len\":4,\"observer\":false,\"paused\":false," ++
  "\"overrun\":true,\"overrun_count\":5,\"catching_up\":false," ++
  "\"leader\":\"N1\",\"leader_since\":\"2026-12-30T10:00:00Z\"," ++
  "\"voted_for\":\"N1\",\"wal\":{\"msgs\":1},\"wal_error\":{}," ++
  "\"peers\":{\"N1\":{\"name\":\"N1\",\"known\":true}},\"future\":true}"

private def expectedRaftzGroup : RaftzGroup :=
  { id := "g"
    state := "Leader"
    size := 3
    quorum_needed := 2
    committed := 10
    applied := 9
    ever_had_leader := true
    term := 4
    pterm := 3
    pindex := 8
    system_account := false
    traffic_account := "APP"
    ipq_proposal_len := 1
    ipq_entry_len := 2
    ipq_resp_len := 3
    ipq_apply_len := 4
    observer := some false
    paused := some false
    overrun := some true
    overrun_count := some 5
    catching_up := some false
    leader := some "N1"
    leader_since := some "2026-12-30T10:00:00Z"
    voted_for := some "N1"
    wal := some (j "{\"msgs\":1}")
    wal_error := some (j "{}")
    peers := some (j "{\"N1\":{\"name\":\"N1\",\"known\":true}}") }

private def expectedRaftzGroupMinimal : RaftzGroup :=
  { id := "g"
    state := "Leader"
    size := 3
    quorum_needed := 2
    committed := 10
    applied := 9
    ever_had_leader := true
    term := 4
    pterm := 3
    pindex := 8
    system_account := false
    traffic_account := "APP"
    ipq_proposal_len := 1
    ipq_entry_len := 2
    ipq_resp_len := 3
    ipq_apply_len := 4 }

private def raftzJson : String :=
  "{\"APP\":{\"G1\":" ++ raftzGroupJson ++ "},\"SYS\":{}}"

private def expectedRaftz : RaftzStatus :=
  { entries := [("APP", [("G1", expectedRaftzGroup)]), ("SYS", [])] }

private def profilezNullJson : String :=
  "{\"profile\":null,\"error\":\"Profile name not specified\"}"

private def profilezStringJson : String :=
  "{\"profile\":\"AAEC\",\"error\":\"\",\"future\":true}"

private def expectedProfileNull : ProfilezStatus :=
  { profile := none, error := "Profile name not specified" }

private def expectedProfileString : ProfilezStatus :=
  { profile := some "AAEC", error := "" }

/-! ## Endpoint identity, subjects and options -/

/-- Every endpoint's wire name, broadcast subject and wire lookup are exact,
and the legacy STATSZ broadcast subject is distinct. -/
def endpointWiresAndBroadcastSubjectsAreExact : IO Result := do
  let name :=
    "every server endpoint has its exact wire name, broadcast subject and wire lookup"
  let pairs : List (String × ServerEndpoint) :=
    [("IDZ", .idz), ("STATSZ", .statsz), ("VARZ", .varz), ("SUBSZ", .subsz),
     ("CONNZ", .connz), ("ROUTEZ", .routez), ("GATEWAYZ", .gatewayz),
     ("LEAFZ", .leafz), ("ACCOUNTZ", .accountz), ("JSZ", .jsz),
     ("HEALTHZ", .healthz), ("EXPVARZ", .expvarz), ("IPQUEUESZ", .ipqueuesz),
     ("RAFTZ", .raftz), ("PROFILEZ", .profilez)]
  let wiresOk := pairs.all fun (wire, endpoint) =>
    endpoint.wire == wire &&
      ServerEndpoint.ofWire? wire == some endpoint &&
      broadcastSubject endpoint == s!"$SYS.REQ.SERVER.PING.{wire}"
  let allOk := ServerEndpoint.all.length == 15 &&
    pairs.all fun (_, endpoint) => ServerEndpoint.all.contains endpoint
  let legacyOk := legacyStatszSubject == "$SYS.REQ.SERVER.PING" &&
    legacyStatszSubject != broadcastSubject .statsz
  let unknownOk := (ServerEndpoint.ofWire? "PING").isNone &&
    (ServerEndpoint.ofWire? "idz").isNone
  check name (wiresOk && allOk && legacyOk && unknownOk)
    s!"wires {wiresOk}, all {allOk}, legacy {legacyOk}, unknown {unknownOk}"

/-- Targeted subjects name every endpoint and refuse every non-token server id
before a subject is built, naming the label and the value. -/
def targetedSubjectBuildsEveryEndpointAndRefusesInvalidServerIds : IO Result := do
  let name :=
    "targeted subjects address every endpoint and refuse non-token server ids"
  let pairs : List (String × ServerEndpoint) :=
    [("IDZ", .idz), ("STATSZ", .statsz), ("VARZ", .varz), ("SUBSZ", .subsz),
     ("CONNZ", .connz), ("ROUTEZ", .routez), ("GATEWAYZ", .gatewayz),
     ("LEAFZ", .leafz), ("ACCOUNTZ", .accountz), ("JSZ", .jsz),
     ("HEALTHZ", .healthz), ("EXPVARZ", .expvarz), ("IPQUEUESZ", .ipqueuesz),
     ("RAFTZ", .raftz), ("PROFILEZ", .profilez)]
  let subjectsOk := pairs.all fun (wire, endpoint) =>
    match targetedSubject? "N1" endpoint with
    | .ok subject => subject == s!"$SYS.REQ.SERVER.N1.{wire}"
    | .error _ => false
  let badIds := ["", "a.b", "a b", "N1*", "N1>", ".", "a\n"]
  let allBadRefused := badIds.all fun value =>
    match targetedSubject? value .varz with
    | .error message => message.contains "server id" && message.contains value
    | .ok _ => false
  let control :=
    match targetedSubject? "APP_1-eu" .jsz with
    | .ok subject => subject == "$SYS.REQ.SERVER.APP_1-eu.JSZ"
    | .error _ => false
  check name (subjectsOk && allBadRefused && control)
    s!"subjects {subjectsOk}, bad refused {allBadRefused}, control {control}"

/-- Every option record writes its exact wire keys, omits unset members, and
writes `{}` when nothing is set; `CONNZ` sort strings and numeric states and
`HEALTHZ` hyphenated keys are pinned. -/
def optionRecordsEncodeExactKeysAndOmitUnset : IO Result := do
  let name :=
    "option records encode exact wire keys, omit unset members and write {} when empty"
  let filterFull : EventFilterOptions :=
    { server_name := "S1", cluster := "C1", host := "127.0.0.1", exact_match := true, tags := #["a", "b"], domain := "D" }
  let filterPartial : EventFilterOptions :=
    { cluster := "C1", tags := #["x"] }
  let filterOk :=
    jsonIs (EventFilterOptions.toJson {}) "{}" &&
      jsonIs (EventFilterOptions.toJson filterFull)
        "{\"server_name\":\"S1\",\"cluster\":\"C1\",\"host\":\"127.0.0.1\",\"exact_match\":true,\"tags\":[\"a\",\"b\"],\"domain\":\"D\"}" &&
      jsonIs (EventFilterOptions.toJson filterPartial) "{\"cluster\":\"C1\",\"tags\":[\"x\"]}" &&
      jsonIs (StatszEventOptions.toJson {}) "{}" &&
      StatszEventOptions.toJson { event_filter := filterFull } ==
        EventFilterOptions.toJson filterFull
  let statszFilterOk := jsonIs
    (StatszEventOptions.toJson { event_filter := filterPartial })
    "{\"cluster\":\"C1\",\"tags\":[\"x\"]}"
  let sorts : List (String × ConnSort) :=
    [("cid", .cid), ("start", .start), ("subs", .subs), ("pending", .pending),
     ("msgs_to", .msgs_to), ("msgs_from", .msgs_from), ("bytes_to", .bytes_to),
     ("bytes_from", .bytes_from), ("last", .last), ("idle", .idle),
     ("uptime", .uptime), ("stop", .stop), ("reason", .reason), ("rtt", .rtt)]
  let sortsOk := sorts.all fun (wire, sort) =>
    sort.wire == wire && jsonIs (Lean.toJson sort) ("\"" ++ wire ++ "\"")
  let statesOk := jsonIs (Lean.toJson ConnState.open) "0" &&
    jsonIs (Lean.toJson ConnState.closed) "1" &&
    jsonIs (Lean.toJson ConnState.all) "2"
  let connzFull : ConnzOptions :=
    { event_filter := { server_name := "S1" }
      sort := some .pending
      auth := true
      subscriptions := true
      subscriptions_detail := true
      offset := some 5
      limit := some 20
      cid := some 7
      mqtt_client := "m"
      state := some .closed
      user := "u"
      acc := "APP"
      filter_subject := "a.>" }
  let connzFullExpected :=
    "{\"server_name\":\"S1\",\"sort\":\"pending\",\"auth\":true," ++
    "\"subscriptions\":true,\"subscriptions_detail\":true,\"offset\":5," ++
    "\"limit\":20,\"cid\":7,\"mqtt_client\":\"m\",\"state\":1,\"user\":\"u\"," ++
    "\"acc\":\"APP\",\"filter_subject\":\"a.>\"}"
  let connzOk :=
    jsonIs (ConnzOptions.toJson {}) "{}" &&
      jsonIs (ConnzOptions.toJson connzFull) connzFullExpected &&
      jsonIs (ConnzOptions.toJson { sort := some .cid, state := some .open })
        "{\"sort\":\"cid\",\"state\":0}" &&
      jsonIs (ConnzOptions.toJson { state := some .all }) "{\"state\":2}" &&
      jsonIs (ConnzOptions.toJson { event_filter := { server_name := "S1" } })
        "{\"server_name\":\"S1\"}"
  let subszOk :=
    jsonIs (SubszOptions.toJson {}) "{}" &&
      jsonIs (SubszOptions.toJson
        { event_filter := { server_name := "S1" }
          offset := some 10
          limit := some 50
          subscriptions := true
          account := "APP"
          test := "a.b" })
        "{\"server_name\":\"S1\",\"offset\":10,\"limit\":50,\"subscriptions\":true,\"account\":\"APP\",\"test\":\"a.b\"}"
  let routezOk :=
    jsonIs (RoutezOptions.toJson {}) "{}" &&
      jsonIs (RoutezOptions.toJson
        { event_filter := { server_name := "S1" }
          subscriptions := true
          subscriptions_detail := true })
        "{\"server_name\":\"S1\",\"subscriptions\":true,\"subscriptions_detail\":true}"
  let gatewayzOk :=
    jsonIs (GatewayzOptions.toJson {}) "{}" &&
      jsonIs (GatewayzOptions.toJson
        { event_filter := { server_name := "S1" }
          name := "G"
          accounts := true
          account_name := "APP"
          subscriptions := true
          subscriptions_detail := true })
        "{\"server_name\":\"S1\",\"name\":\"G\",\"accounts\":true,\"account_name\":\"APP\",\"subscriptions\":true,\"subscriptions_detail\":true}"
  let leafzOk :=
    jsonIs (LeafzOptions.toJson {}) "{}" &&
      jsonIs (LeafzOptions.toJson
        { event_filter := { server_name := "S1" }
          subscriptions := true
          account := "APP" })
        "{\"server_name\":\"S1\",\"subscriptions\":true,\"account\":\"APP\"}"
  let accountzOk :=
    jsonIs (AccountzOptions.toJson {}) "{}" &&
      jsonIs (AccountzOptions.toJson
        { event_filter := { server_name := "S1" }, account := "APP" })
        "{\"server_name\":\"S1\",\"account\":\"APP\"}"
  let jszOk :=
    jsonIs (JSzOptions.toJson {}) "{}" &&
      jsonIs (JSzOptions.toJson
        { event_filter := { server_name := "S1" }
          account := "APP"
          accounts := true
          streams := true
          consumer := true
          direct_consumer := true
          config := true
          leader_only := true
          offset := some 10
          limit := some 20
          raft := true
          stream_leader_only := true })
        ("{\"server_name\":\"S1\",\"account\":\"APP\",\"accounts\":true," ++
        "\"streams\":true,\"consumer\":true,\"direct_consumer\":true," ++
        "\"config\":true,\"leader_only\":true,\"offset\":10,\"limit\":20," ++
        "\"raft\":true,\"stream_leader_only\":true}")
  let healthzOk :=
    jsonIs (HealthzOptions.toJson {}) "{}" &&
      jsonIs (HealthzOptions.toJson
        { event_filter := { server_name := "S1" }
          js_enabled := true
          js_enabled_only := true
          js_server_only := true
          js_meta_only := true
          leaf_remotes_connected := true
          account := "APP"
          stream := "S"
          consumer := "C"
          details := true })
        ("{\"server_name\":\"S1\",\"js-enabled\":true,\"js-enabled-only\":true," ++
        "\"js-server-only\":true,\"js-meta-only\":true," ++
        "\"leaf-remotes-connected\":true,\"account\":\"APP\",\"stream\":\"S\"," ++
        "\"consumer\":\"C\",\"details\":true}")
  let ipqueueszOk :=
    jsonIs (IpqueueszOptions.toJson {}) "{}" &&
      jsonIs (IpqueueszOptions.toJson
        { event_filter := { server_name := "S1" }
          all := true
          filter := "ipq" })
        "{\"server_name\":\"S1\",\"all\":true,\"filter\":\"ipq\"}"
  let raftzOk :=
    jsonIs (RaftzOptions.toJson {}) "{}" &&
      jsonIs (RaftzOptions.toJson
        { event_filter := { server_name := "S1" }
          account := "APP"
          group := "G" })
        "{\"server_name\":\"S1\",\"account\":\"APP\",\"group\":\"G\"}"
  let profilezOk :=
    jsonIs (ProfilezOptions.toJson {}) "{}" &&
      jsonIs (ProfilezOptions.toJson
        { event_filter := { server_name := "S1" }
          name := "cpu"
          debug := 1
          duration := some 1000000000 })
        "{\"server_name\":\"S1\",\"name\":\"cpu\",\"debug\":1,\"duration\":1000000000}" &&
      jsonIs (ProfilezOptions.toJson { name := "cpu" }) "{\"name\":\"cpu\"}"
  check name
    (filterOk && statszFilterOk && sortsOk && statesOk && connzOk && subszOk &&
      routezOk && gatewayzOk && leafzOk && accountzOk && jszOk && healthzOk &&
      ipqueueszOk && raftzOk && profilezOk)
    s!"filter {filterOk}, statsz {statszFilterOk}, sorts {sortsOk}, \
      states {statesOk}, connz {connzOk}, subsz {subszOk}, routez {routezOk}, \
      gatewayz {gatewayzOk}, leafz {leafzOk}, accountz {accountzOk}, \
      jsz {jszOk}, healthz {healthzOk}, ipqueuesz {ipqueueszOk}, \
      raftz {raftzOk}, profilez {profilezOk}"

/-! ## Response decode checks -/

private def statsWrongVariants : List (String × Json) :=
  wrongString ["start"] ++
  wrongInt ["mem", "cores", "connections", "active_accounts", "slow_consumers",
    "stale_connections", "stalled_clients", "active_servers", "gomemlimit",
    "gomaxprocs"] ++
  wrongNat ["total_connections", "subscriptions"] ++
  wrongFloat ["cpu"] ++
  wrongObject ["sent", "sent_to_clients", "received", "received_from_clients",
    "slow_consumer_stats", "stale_connection_stats", "jetstream"] ++
  wrongArray ["routes", "gateways"]

private def varzWrongVariants : List (String × Json) :=
  wrongString ["server_id", "server_name", "version", "go", "host", "http_host",
    "http_base_path", "start", "now", "uptime", "config_load_time",
    "config_digest", "git_commit", "system_account"] ++
  wrongInt ["proto", "port", "max_connections", "ping_interval", "ping_max",
    "http_port", "https_port", "max_control_line", "max_payload", "max_pending",
    "write_deadline", "mem", "cores", "gomaxprocs", "connections", "routes",
    "remotes", "leafnodes", "in_msgs", "in_bytes", "in_client_msgs",
    "in_client_bytes", "out_msgs", "out_bytes", "out_client_msgs",
    "out_client_bytes", "slow_consumers", "stale_connections",
    "stalled_clients"] ++
  wrongNat ["total_connections", "subscriptions"] ++
  wrongFloat ["auth_timeout", "tls_timeout", "cpu"] ++
  wrongStringArray ["tags", "connect_urls", "ws_connect_urls"] ++
  wrongObject ["metadata", "jetstream"]

private def connInfoWrongVariants : List (String × Json) :=
  wrongNat ["cid", "subscriptions"] ++
  wrongString ["ip", "start", "last_activity", "uptime", "idle", "kind", "type",
    "stop", "reason", "rtt", "name", "lang", "version", "tls_version",
    "tls_cipher_suite", "authorized_user", "account", "jwt", "issuer_key",
    "name_tag", "mqtt_client"] ++
  wrongInt ["port", "pending_bytes", "in_msgs", "out_msgs", "in_bytes",
    "out_bytes", "stalls"] ++
  wrongBool ["tls_first"] ++
  wrongStringArray ["subscriptions_list", "tags"] ++
  wrongObject ["proxy"]

private def routeInfoWrongVariants : List (String × Json) :=
  wrongNat ["rid", "subscriptions"] ++
  wrongBool ["did_solicit", "is_configured"] ++
  wrongString ["remote_id", "remote_name", "ip", "start", "last_activity",
    "uptime", "idle", "rtt", "account", "compression"] ++
  wrongInt ["port", "pending_size", "in_msgs", "out_msgs", "in_bytes",
    "out_bytes"] ++
  wrongObject ["import", "export"] ++
  wrongStringArray ["subscriptions_list"] ++
  wrongArray ["subscriptions_list_detail"]

private def leafInfoWrongVariants : List (String × Json) :=
  wrongNat ["id", "subscriptions"] ++
  wrongBool ["is_spoke", "is_isolated", "websocket"] ++
  wrongString ["name", "account", "ip", "rtt", "compression"] ++
  wrongInt ["port", "in_msgs", "out_msgs", "in_bytes", "out_bytes"] ++
  wrongStringArray ["subscriptions_list"] ++
  wrongObject ["proxy"]

private def accountInfoWrongVariants : List (String × Json) :=
  wrongString ["account_name", "update_time", "jwt", "issuer_key", "name_tag"] ++
  wrongBool ["expired", "complete", "jetstream_enabled", "is_system"] ++
  wrongInt ["leafnode_connections", "client_connections"] ++
  wrongNat ["subscriptions"] ++
  wrongStringArray ["tags"] ++
  wrongObject ["mappings", "revoked_user", "sublist_stats", "responses",
    "decoded_jwt"] ++
  wrongArray ["exports", "imports", "validation_result_jwt"]

private def jszWrongVariants : List (String × Json) :=
  wrongNat ["memory", "storage", "reserved_memory", "reserved_storage",
    "messages", "bytes"] ++
  wrongInt ["accounts", "ha_assets", "streams", "consumers", "total",
    "streams_leader", "consumers_leader"] ++
  wrongString ["server_id", "now"] ++
  wrongBool ["disabled"] ++
  wrongObject ["api", "config", "limits", "meta_cluster"] ++
  wrongArray ["account_details"] ++
  [("api", j "{\"level\":1,\"total\":1}"), ("account_details", j "[{}]")]

private def raftzGroupWrongVariants : List (String × Json) :=
  wrongString ["id", "state", "traffic_account", "leader", "leader_since",
    "voted_for"] ++
  wrongInt ["size", "quorum_needed", "ipq_proposal_len", "ipq_entry_len",
    "ipq_resp_len", "ipq_apply_len"] ++
  wrongNat ["committed", "applied", "term", "pterm", "pindex",
    "overrun_count"] ++
  wrongBool ["ever_had_leader", "system_account", "observer", "paused",
    "overrun", "catching_up"] ++
  wrongObject ["wal", "peers"] ++
  [("wal_error", Json.null)]

private def slowConsumerStatsWrongVariants : List (String × Json) :=
  wrongNat ["clients", "routes", "gateways", "leafs"]

private def subDetailWrongVariants : List (String × Json) :=
  wrongString ["account", "account_tag", "subject", "qgroup", "sid"] ++
  wrongInt ["msgs", "max"] ++
  wrongNat ["cid"]

private def connzWrongVariants : List (String × Json) :=
  wrongString ["server_id", "now"] ++
  wrongInt ["num_connections", "total", "offset", "limit"] ++
  wrongArray ["connections"] ++
  [("connections", j "[{}]")]

private def routezWrongVariants : List (String × Json) :=
  wrongString ["server_id", "server_name", "now"] ++
  wrongInt ["num_routes"] ++
  wrongArray ["routes"] ++
  wrongObject ["import", "export"] ++
  [("routes", j "[{}]")]

private def gatewayzWrongVariants : List (String × Json) :=
  wrongString ["server_id", "now", "name", "host"] ++
  wrongInt ["port"] ++
  wrongObject ["outbound_gateways", "inbound_gateways"]

private def leafzWrongVariants : List (String × Json) :=
  wrongString ["server_id", "now"] ++
  wrongInt ["leafnodes"] ++
  wrongArray ["leafs"] ++
  [("leafs", j "[{}]")]

private def accountzWrongVariants : List (String × Json) :=
  wrongString ["server_id", "now", "system_account"] ++
  wrongStringArray ["accounts"] ++
  wrongObject ["account_detail"]

private def healthzWrongVariants : List (String × Json) :=
  wrongString ["status", "error"] ++
  wrongInt ["status_code"] ++
  wrongArray ["errors"] ++
  [("errors", j "[{}]")]

private def healthzErrorWrongVariants : List (String × Json) :=
  wrongString ["type", "account", "stream", "consumer", "error"]

private def serverStatsRequired : List String :=
  ["start", "mem", "cores", "cpu", "connections", "total_connections",
   "active_accounts", "subscriptions", "sent", "sent_to_clients", "received",
   "received_from_clients", "slow_consumers"]

private def serverStatsOptional : List String :=
  ["slow_consumer_stats", "stale_connections", "stale_connection_stats",
   "stalled_clients", "routes", "gateways", "active_servers", "jetstream",
   "gomemlimit", "gomaxprocs"]

private def varzRequired : List String :=
  ["server_id", "server_name", "version", "proto", "go", "host", "port",
   "max_connections", "ping_interval", "ping_max", "http_host", "http_port",
   "http_base_path", "https_port", "auth_timeout", "max_control_line",
   "max_payload", "max_pending", "tls_timeout", "write_deadline", "start",
   "now", "uptime", "mem", "cores", "gomaxprocs", "cpu", "connections",
   "total_connections", "routes", "remotes", "leafnodes", "in_msgs",
   "in_bytes", "in_client_msgs", "in_client_bytes", "out_msgs", "out_bytes",
   "out_client_msgs", "out_client_bytes", "slow_consumers",
   "stale_connections", "stalled_clients", "subscriptions",
   "config_load_time", "config_digest"]

private def varzOptional : List String :=
  ["git_commit", "system_account", "tags", "metadata", "connect_urls",
   "ws_connect_urls", "jetstream"]

private def connInfoRequired : List String :=
  ["cid", "ip", "port", "start", "last_activity", "uptime", "idle",
   "pending_bytes", "in_msgs", "out_msgs", "in_bytes", "out_bytes",
   "subscriptions"]

private def connInfoOptional : List String :=
  ["kind", "type", "stop", "reason", "rtt", "stalls", "name", "lang",
   "version", "tls_version", "tls_cipher_suite", "tls_first",
   "authorized_user", "account", "subscriptions_list", "jwt", "issuer_key",
   "name_tag", "tags", "mqtt_client", "proxy"]

private def routeInfoRequired : List String :=
  ["rid", "remote_id", "remote_name", "did_solicit", "is_configured", "ip",
   "port", "start", "last_activity", "uptime", "idle", "pending_size",
   "in_msgs", "out_msgs", "in_bytes", "out_bytes", "subscriptions"]

private def routeInfoOptional : List String :=
  ["rtt", "import", "export", "subscriptions_list", "subscriptions_list_detail",
   "account", "compression"]

private def leafInfoRequired : List String :=
  ["id", "name", "is_spoke", "account", "ip", "port", "in_msgs", "out_msgs",
   "in_bytes", "out_bytes", "subscriptions"]

private def leafInfoOptional : List String :=
  ["is_isolated", "rtt", "subscriptions_list", "compression", "websocket",
   "proxy"]

private def accountInfoRequired : List String :=
  ["account_name", "expired", "complete", "jetstream_enabled",
   "leafnode_connections", "client_connections", "subscriptions"]

private def accountInfoOptional : List String :=
  ["update_time", "is_system", "mappings", "exports", "imports", "jwt",
   "issuer_key", "name_tag", "tags", "validation_result_jwt", "revoked_user",
   "sublist_stats", "responses", "decoded_jwt"]

private def jszRequired : List String :=
  ["memory", "storage", "reserved_memory", "reserved_storage", "accounts",
   "ha_assets", "api", "server_id", "now", "streams", "consumers", "messages",
   "bytes", "total"]

private def jszOptional : List String :=
  ["disabled", "config", "limits", "streams_leader", "consumers_leader",
   "meta_cluster", "account_details"]

private def raftzGroupRequired : List String :=
  ["id", "state", "size", "quorum_needed", "committed", "applied",
   "ever_had_leader", "term", "pterm", "pindex", "system_account",
   "traffic_account", "ipq_proposal_len", "ipq_entry_len", "ipq_resp_len",
   "ipq_apply_len"]

private def raftzGroupOptional : List String :=
  ["observer", "paused", "overrun", "overrun_count", "catching_up", "leader",
   "leader_since", "voted_for", "wal", "wal_error", "peers"]

/-! ## Custom decode checks -/

/-- `IPQUEUESZ` decodes its map entries in deterministic key order, tolerates
unknown members inside an entry, and refuses a non-object top level or a
malformed entry. -/
def ipqueueszDecodesEntriesAndRefusesMalformedEntries : IO Result := do
  let name :=
    "ipqueuesz decodes its queue map, tolerates unknown entry members and refuses malformed entries"
  let full := (IpqueueszStatus.ofJsonString? ipqueueszJson).toOption ==
    some expectedIpqueuesz
  let emptyOk := (IpqueueszStatus.ofJsonString? "{}").toOption ==
    some ({} : IpqueueszStatus)
  let badDocuments :=
    ["[]", "null", "\"x\"", "42", "{\"q\":null}", "{\"q\":\"x\"}",
     "{\"q\":{}}", "{\"q\":{\"pending\":\"1\"}}",
     "{\"q\":{\"pending\":1,\"in_progress\":\"2\"}}",
     "{\"q\":{\"pending\":1,\"in_progress\":null}}"].all fun text =>
      refused (IpqueueszStatus.ofJsonString? text)
  check name (full && emptyOk && badDocuments)
    s!"full {full}, empty {emptyOk}, bad refused {badDocuments}"

/-- `RAFTZ` decodes its nested account/group map, tolerates an empty account
group map, and refuses malformed account, group or group members. -/
def raftzDecodesNestedGroupsAndRefusesMalformedMaps : IO Result := do
  let name :=
    "raftz decodes its nested account and group map and refuses malformed maps"
  let full := (RaftzStatus.ofJsonString? raftzJson).toOption == some expectedRaftz
  let emptyOk := (RaftzStatus.ofJsonString? "{}").toOption ==
    some ({} : RaftzStatus)
  let badDocuments :=
    ["[]", "null", "\"x\"", "42", "{\"APP\":null}", "{\"APP\":\"x\"}",
     "{\"APP\":{\"G1\":null}}", "{\"APP\":{\"G1\":{}}}",
     "{\"APP\":{\"G1\":{\"id\":1}}}"].all fun text =>
      refused (RaftzStatus.ofJsonString? text)
  check name (full && emptyOk && badDocuments)
    s!"full {full}, empty {emptyOk}, bad refused {badDocuments}"

/-- `PROFILEZ` accepts a base64 string or `null` for `profile`, requires a
string `error`, refuses any other `profile` type, a missing `profile` or
`error`, and malformed documents. -/
def profilezAcceptsNullOrStringProfileAndRefusesOthers : IO Result := do
  let name :=
    "profilez accepts a null or string profile with a required string error and refuses other shapes"
  let nullOk := (ProfilezStatus.ofJsonString? profilezNullJson).toOption ==
    some expectedProfileNull
  let stringOk := (ProfilezStatus.ofJsonString? profilezStringJson).toOption ==
    some expectedProfileString
  let profileVariants :=
    ["{\"error\":\"e\"}", "{\"profile\":1,\"error\":\"e\"}",
     "{\"profile\":true,\"error\":\"e\"}", "{\"profile\":[],\"error\":\"e\"}",
     "{\"profile\":{},\"error\":\"e\"}"].all fun text =>
      refused (ProfilezStatus.ofJsonString? text)
  let errorVariants :=
    ["{\"profile\":null}", "{\"profile\":null,\"error\":1}",
     "{\"profile\":null,\"error\":null}"].all fun text =>
      refused (ProfilezStatus.ofJsonString? text)
  let malformed := ["[]", "null", "\"x\"", "{", ""].all fun text =>
    refused (ProfilezStatus.ofJsonString? text)
  let unknownOk := (ProfilezStatus.ofJsonString?
    "{\"profile\":null,\"error\":\"e\",\"future\":true}").toOption ==
    some ({ profile := none, error := "e" } : ProfilezStatus)
  check name
    (nullOk && stringOk && profileVariants && errorVariants && malformed &&
      unknownOk)
    s!"null {nullOk}, string {stringOk}, profile variants {profileVariants}, \
      error variants {errorVariants}, malformed {malformed}, unknown {unknownOk}"

/-- Non-JSON, truncated and non-object replies are refused as malformed JSON
or shape errors, distinct from a missing modeled member which names the
member; the same decoder accepts a complete control. -/
def malformedJsonAndMissingMembersAreDistinctRefusals : IO Result := do
  let name :=
    "malformed JSON and missing modeled members are distinct refusals while a complete control decodes"
  let truncated := Varz.ofJsonString? "{\"server_id\":\"N1\""
  let notJson := Varz.ofJsonString? "not json"
  let nonObject := Varz.ofJsonString? "[]"
  let missing := match (Json.parse varzJson).toOption with
    | some base =>
      match withoutMember? base "server_id" with
      | some json => Varz.ofJson? json
      | none => .error "fixture did not parse"
    | none => .error "fixture did not parse"
  let wrongType := match (Json.parse varzJson).toOption with
    | some base => Varz.ofJson? (withMember base "port" (j "\"x\""))
    | none => .error "fixture did not parse"
  let truncatedOk :=
    match truncated with
    | .error message => !message.contains "has no member"
    | .ok _ => false
  let notJsonOk :=
    match notJson with
    | .error message => !message.contains "has no member"
    | .ok _ => false
  let nonObjectOk :=
    match nonObject with
    | .error message => message.contains "JSON object"
    | .ok _ => false
  let missingOk :=
    match missing with
    | .error message => message.contains "has no member server_id"
    | .ok _ => false
  let wrongTypeOk :=
    match wrongType with
    | .error message => message.contains "member port"
    | .ok _ => false
  let controlOk := (Varz.ofJsonString? varzJson).toOption == some expectedVarz
  check name
    (truncatedOk && notJsonOk && nonObjectOk && missingOk && wrongTypeOk &&
      controlOk)
    s!"truncated {describeStringError truncated}, not json {describeStringError notJson}, \
      non-object {describeStringError nonObject}, missing {describeStringError missing}, \
      wrong type {describeStringError wrongType}, control {controlOk}"

/-! ## Broadcast and targeted helpers -/

/-- A broadcast `VARZ` collects partial responders in delivery order with each
responder's server id, from one collection on `$SYS.REQ.SERVER.PING.VARZ`. -/
def broadcastVarzCollectsPartialRespondersWithServerIds : IO Result := do
  let name :=
    "a broadcast varz returns every partial responder with its server id from one bounded collection"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := collectHost collects
    #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ varzJson ++ "}"),
      replyText ("{\"server\":" ++ serverInfoJson "N2" ++ ",\"data\":" ++ varzJson ++ "}")]
  let client : Client String :=
    { host := host, timeoutMs := 4321, collectionWindowMs := 750, context := .systemAccount "SYS" }
  let result ← serverBroadcastVarz client
  let recorded ← collects.get
  let outcomeOk :=
    match result with
    | .ok responders =>
      match responders.toList with
      | [first, second] =>
        first.serverId == "N1" && first.response == expectedVarz &&
          second.serverId == "N2" && second.response == expectedVarz
      | _ => false
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.PING.VARZ" &&
        String.fromUTF8? exchange.payload == some "{}" &&
        exchange.timeoutMs == 750 && exchange.stopOnEmpty == false
    | _ => false
  check name (outcomeOk && exchangeOk && recorded.length == 1)
    s!"outcome {outcomeOk}, exchange {exchangeOk}, recorded {recorded.length}, \
      result {describeError result}"

/-- A broadcast with zero replies is `collectionTimeout` carrying the window,
a single 503 reply is `noResponders`, a server error envelope among replies is
the whole typed server error, and a malformed reply is named by its responder;
a valid control succeeds. -/
def broadcastVarzClassifiesZero503ServerErrorAndMalformed : IO Result := do
  let name :=
    "broadcast varz classifies zero replies, 503, server error and malformed replies"
  let run (messages : Array Nats.Msg) (options : EventFilterOptions := {}) :
      IO (Except (Error String) (Array (Responder Varz))) := do
    let collects ← IO.mkRef ([] : List CollectExchange)
    serverBroadcastVarz
      ({ host := collectHost collects messages, collectionWindowMs := 900,
         context := .systemAccount "SYS" } : Client String) options
  let empty ← run #[]
  let noResponders ← run #[noRespondersReply]
  let errorReply :=
    "{\"server\":" ++ serverInfoJson "N2" ++
      ",\"error\":{\"code\":500,\"err_code\":3,\"description\":\"boom\"}}"
  let serverError ← run #[replyText errorReply]
  let malformedReply :=
    "{\"server\":" ++ serverInfoJson "N2" ++
      ",\"data\":{\"server_id\":1}}"
  let malformed ← run #[replyText malformedReply]
  let control ← run #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ varzJson ++ "}")]
  let emptyOk := match empty with | .error (.collectionTimeout window) => window == 900 | _ => false
  let noRespondersOk := match noResponders with | .error .noResponders => true | _ => false
  let expectedError : ServerError :=
    { code := 500, err_code := some 3, description := some "boom" }
  let serverErrorOk := match serverError with
    | .error (.serverError error) => error == expectedError
    | _ => false
  let malformedOk := match malformed with
    | .error (.malformed message) => message.contains "N2" && message.contains "server_id"
    | _ => false
  let controlOk := match control with | .ok responders => responders.size == 1 | _ => false
  check name (emptyOk && noRespondersOk && serverErrorOk && malformedOk && controlOk)
    s!"empty {describeError empty}, no responders {describeError noResponders}, \
      server error {describeError serverError}, malformed {describeError malformed}, \
      control {describeError control}"

/-- A broadcast `IDZ` decodes bare `ServerID` replies with the reply's own id as
the responder id and refuses an enveloped reply naming the responder. -/
def broadcastIdzDecodesBareRepliesAndRefusesEnvelope : IO Result := do
  let name :=
    "broadcast idz decodes bare server ids and refuses enveloped replies naming the responder"
  let run (messages : Array Nats.Msg) :
      IO (Except (Error String) (Array (Responder ServerID))) := do
    let collects ← IO.mkRef ([] : List CollectExchange)
    serverBroadcastIdz
      ({ host := collectHost collects messages, collectionWindowMs := 500,
         context := .systemAccount "SYS" } : Client String)
  let bareReply (id : String) : Nats.Msg :=
    replyText ("{\"name\":\"S1\",\"host\":\"h\",\"id\":\"" ++ id ++
      "\",\"future\":true}")
  let bare ← run #[bareReply "D1", bareReply "D2"]
  let enveloped ← run #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++
      ",\"data\":{\"name\":\"D\",\"host\":\"h\",\"id\":\"D1\"}}")]
  let control ← run #[bareReply "D1"]
  let bareOk :=
    match bare with
    | .ok responders =>
      match responders.toList with
      | [first, second] =>
        first.serverId == "D1" &&
          first.response == ({ name := "S1", host := "h", id := "D1" } : ServerID) &&
          second.serverId == "D2" &&
          second.response == ({ name := "S1", host := "h", id := "D2" } : ServerID)
      | _ => false
    | _ => false
  let envelopedOk :=
    match enveloped with
    | .error (.malformed message) => message.contains "N1"
    | _ => false
  let controlOk := match control with | .ok responders => responders.size == 1 | _ => false
  check name (bareOk && envelopedOk && controlOk)
    s!"bare {describeError bare}, enveloped {describeError enveloped}, \
      control {describeError control}"

/-- A `STATSZ` broadcast uses the endpoint subject and the legacy subject, each
decoding the bare `ServerStatsMsg`; an enveloped success reply is refused and an
error envelope among the replies is the typed server error. -/
def broadcastStatszUsesBareShapeOnBothSubjects : IO Result := do
  let name :=
    "statsz broadcast decodes the bare server stats reply on the endpoint and legacy subjects"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let bareMessages := #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"statsz\":" ++ statszDataJson ++ "}")]
  let runWith (messages : Array Nats.Msg) (legacy : Bool := false) :
      IO (Except (Error String) (Array (Responder ServerStatsMsg))) := do
    let host := collectHost collects messages
    let client : Client String :=
      { host := host, collectionWindowMs := 600, context := .systemAccount "SYS" }
    if legacy then serverBroadcastLegacyStatsz client
    else serverBroadcastStatsz client { event_filter := { server_name := "S1" } }
  let endpoint ← runWith bareMessages
  let legacy ← runWith bareMessages true
  let recordedEndpoint ← collects.get
  let enveloped ← runWith
    #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ statszDataJson ++ "}")]
  let errorEnvelope ← runWith
    #[replyText ("{\"server\":{},\"error\":{\"code\":400,\"description\":\"bad body\"}}")]
  let expectedMsg : ServerStatsMsg :=
    { server := testServerInfo, statsz := expectedStats }
  let endpointOk :=
    match endpoint with
    | .ok responders =>
      match responders.toList with
      | [responder] =>
        responder.serverId == "N1" && responder.response == expectedMsg
      | _ => false
    | _ => false
  let legacyOk :=
    match legacy with
    | .ok responders =>
      match responders.toList with
      | [responder] => responder.response == expectedMsg
      | _ => false
    | _ => false
  let subjectsOk :=
    match recordedEndpoint with
    | [first, second] =>
      first.subject == "$SYS.REQ.SERVER.PING.STATSZ" &&
        String.fromUTF8? first.payload == some "{\"server_name\":\"S1\"}" &&
        second.subject == "$SYS.REQ.SERVER.PING" &&
        String.fromUTF8? second.payload == some "{}"
    | _ => false
  let envelopedOk := match enveloped with
    | .error (.malformed message) => message.contains "N1" && message.contains "statsz"
    | _ => false
  let errorOk := match errorEnvelope with
    | .error (.serverError error) => error.code == 400 && error.description == some "bad body"
    | _ => false
  check name (endpointOk && legacyOk && subjectsOk && envelopedOk && errorOk)
    s!"endpoint {describeError endpoint}, legacy {describeError legacy}, \
      subjects {subjectsOk}, enveloped {describeError enveloped}, \
      error {describeError errorEnvelope}"

/-- An account-context client is refused with `permissionDenied` before any
collection or exchange on every server monitoring helper family, while system
and unspecified contexts proceed. -/
def accountContextIsRefusedBeforeExchangeOnServerHelpers : IO Result := do
  let name :=
    "an account context is permissionDenied before any collection or exchange on server monitoring helpers"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let exchanges ← IO.mkRef ([] : List Exchange)
  let host : Host String :=
    { request := (requestHost exchanges (.ok (replyText "{}"))).request
      collect := (collectHost collects #[]).collect }
  let accountClient : Client String :=
    { host := host, context := .account "APP" }
  let broadcastVarz ← serverBroadcastVarz accountClient
  let broadcastIdz ← serverBroadcastIdz accountClient
  let broadcastStatsz ← serverBroadcastStatsz accountClient
  let targetVarz ← serverTargetVarz accountClient "N1"
  let targetIdz ← serverTargetIdz accountClient "N1"
  let targetStatsz ← serverTargetStatsz accountClient "N1"
  let targetInvalidId ← serverTargetVarz accountClient "a.b"
  let collectsAfter ← collects.get
  let exchangesAfter ← exchanges.get
  let refusedWith {α : Type} (result : Except (Error String) α) : Bool :=
    match result with
    | .error (.permissionDenied message) => message.contains "APP"
    | _ => false
  let allRefused := refusedWith broadcastVarz && refusedWith broadcastIdz &&
    refusedWith broadcastStatsz && refusedWith targetVarz &&
    refusedWith targetIdz && refusedWith targetStatsz &&
    refusedWith targetInvalidId
  let systemClient : Client String :=
    { host :=
        { request := (requestHost exchanges (.ok (replyText statszMsgJson))).request
          collect := (collectHost collects #[]).collect }
      context := .systemAccount "SYS" }
  let unspecifiedClient : Client String :=
    { host :=
        { request := (requestHost exchanges
            (.ok (replyText "{\"name\":\"S1\",\"host\":\"h\",\"id\":\"N1\"}"))).request
          collect := (collectHost collects #[]).collect }
      context := .unspecified }
  let systemTarget ← serverTargetStatsz systemClient "N1"
  let unspecifiedTarget ← serverTargetIdz unspecifiedClient "N1"
  let systemOk := isOk systemTarget
  let unspecifiedOk := match unspecifiedTarget with
    | .ok id => id.id == "N1"
    | _ => false
  check name
    (allRefused && collectsAfter.length == 0 && exchangesAfter.length == 0 &&
      systemOk && unspecifiedOk)
    s!"all refused {allRefused}, collects {collectsAfter.length}, \
      exchanges {exchangesAfter.length}, system {systemOk}, \
      unspecified {unspecifiedOk}"

/-- A targeted `VARZ` sends one request with the exact subject, body and
deadline, decodes its `data`, maps a server error envelope to `.serverError`,
refuses an invalid server id before any exchange and maps a request timeout for
an unknown server id to `.timeout`. -/
def targetedVarzCarriesExactExchangeAndClassifiesErrors : IO Result := do
  let name :=
    "targeted varz carries its exact subject, body and deadline and classifies data, error, invalid id and timeout"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let reply := "{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ varzJson ++ "}"
  let client : Client String :=
    { host := requestHost exchanges (.ok (replyText reply))
      timeoutMs := 4321
      context := .systemAccount "SYS" }
  let options : EventFilterOptions :=
    { server_name := "S1", cluster := "C1", exact_match := true }
  let result ← serverTargetVarz client "N1" options
  let recorded ← exchanges.get
  let dataOk :=
    match result with
    | .ok varz => varz == expectedVarz
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.N1.VARZ" &&
        exchange.timeoutMs == 4321 &&
        match String.fromUTF8? exchange.payload with
        | some text => jsonIs (j text)
            "{\"server_name\":\"S1\",\"cluster\":\"C1\",\"exact_match\":true}"
        | none => false
    | _ => false
  let runOnce (answer : Nats.RequestResult) (serverId : String := "N1") :
      IO (Except (Error String) Varz) := do
    let ref ← IO.mkRef ([] : List Exchange)
    serverTargetVarz
      ({ host := requestHost ref answer, timeoutMs := 4321,
         context := .systemAccount "SYS" } : Client String) serverId
  let errorReply := "{\"server\":" ++ serverInfoJson "N1" ++ ",\"error\":{\"code\":400,\"description\":\"bad\"}}"
  let serverError ← runOnce (.ok (replyText errorReply))
  let serverErrorOk := match serverError with
    | .error (.serverError error) =>
      error == ({ code := 400, err_code := none, description := some "bad" } : ServerError)
    | _ => false
  let beforeInvalid ← exchanges.get
  let invalidId ← serverTargetVarz client "a.b"
  let afterInvalid ← exchanges.get
  let invalidOk :=
    match invalidId with
    | .error (.invalidRequest message) => message.contains "a.b"
    | _ => false
  let unknownId ← runOnce (.error .timeout) "N9"
  let unknownOk := match unknownId with | .error .timeout => true | _ => false
  let malformed ← runOnce (.ok (replyText "not json"))
  let malformedOk := match malformed with
    | .error (.malformed message) => !message.isEmpty
    | _ => false
  check name
    (dataOk && exchangeOk && serverErrorOk && invalidOk &&
      beforeInvalid.length == afterInvalid.length && unknownOk && malformedOk)
    s!"data {dataOk}, exchange {exchangeOk}, server error {serverErrorOk}, \
      invalid {invalidOk}, unknown {unknownOk}, malformed {malformedOk}, \
      result {describeError result}"

/-- A targeted `IDZ` sends `{}` and decodes the bare `ServerID`, refusing an
enveloped reply and a wrong-typed bare reply. -/
def targetedIdzCarriesEmptyBodyAndDecodesBareId : IO Result := do
  let name :=
    "targeted idz sends an empty object and decodes the bare server id, refusing envelope shapes"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let client : Client String :=
    { host := requestHost exchanges
        (.ok (replyText "{\"name\":\"S1\",\"host\":\"h\",\"id\":\"N1\",\"future\":true}"))
      timeoutMs := 4321
      context := .systemAccount "SYS" }
  let result ← serverTargetIdz client "N1"
  let recorded ← exchanges.get
  let idOk :=
    match result with
    | .ok id => id == ({ name := "S1", host := "h", id := "N1" } : ServerID)
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.N1.IDZ" &&
        String.fromUTF8? exchange.payload == some "{}" &&
        exchange.timeoutMs == 4321
    | _ => false
  let runOnce (answer : Nats.RequestResult) :
      IO (Except (Error String) ServerID) := do
    let ref ← IO.mkRef ([] : List Exchange)
    serverTargetIdz
      ({ host := requestHost ref answer, context := .systemAccount "SYS" } :
        Client String) "N1"
  let enveloped ← runOnce (.ok (replyText ("{\"server\":" ++ serverInfoJson "N1" ++
      ",\"data\":{\"name\":\"D\",\"host\":\"h\",\"id\":\"D1\"}}")))
  let envelopedOk := match enveloped with
    | .error (.malformed message) => message.contains "name"
    | _ => false
  let wrongType ← runOnce (.ok (replyText "{\"name\":1,\"host\":\"h\",\"id\":\"N1\"}"))
  let wrongTypeOk := match wrongType with
    | .error (.malformed message) => message.contains "name"
    | _ => false
  check name (idOk && exchangeOk && envelopedOk && wrongTypeOk)
    s!"id {idOk}, exchange {exchangeOk}, enveloped {envelopedOk}, \
      wrong type {wrongTypeOk}, result {describeError result}"

/-- A targeted `STATSZ` decodes the bare `ServerStatsMsg`, classifies a present
error envelope first (even with an empty `server` object), refuses an
enveloped success shape, and refuses a malformed error member or reply. -/
def targetedStatszClassifiesBareAndErrorEnvelopeShapes : IO Result := do
  let name :=
    "targeted statsz decodes the bare reply and classifies an error envelope first"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let reply := "{\"server\":" ++ serverInfoJson "N1" ++ ",\"statsz\":" ++ statszDataJson ++ "}"
  let client : Client String :=
    { host := requestHost exchanges (.ok (replyText reply))
      timeoutMs := 4321
      context := .systemAccount "SYS" }
  let options : StatszEventOptions := { event_filter := { server_name := "S1" } }
  let result ← serverTargetStatsz client "N1" options
  let recorded ← exchanges.get
  let bareOk :=
    match result with
    | .ok msg => msg == expectedStatsMsg
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.N1.STATSZ" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{\"server_name\":\"S1\"}"
    | _ => false
  let runOnce (answer : Nats.RequestResult) :
      IO (Except (Error String) ServerStatsMsg) := do
    let ref ← IO.mkRef ([] : List Exchange)
    serverTargetStatsz
      ({ host := requestHost ref answer, context := .systemAccount "SYS" } :
        Client String) "N1"
  let errorReply := "{\"server\":{},\"error\":{\"code\":400,\"description\":\"invalid character\"}}"
  let errorEnvelope ← runOnce (.ok (replyText errorReply))
  let errorOk := match errorEnvelope with
    | .error (.serverError error) =>
      error == ({ code := 400, err_code := none, description := some "invalid character" } : ServerError)
    | _ => false
  let malformedError ← runOnce (.ok (replyText "{\"server\":{},\"error\":\"boom\"}"))
  let malformedErrorOk := match malformedError with
    | .error (.malformed message) => message.contains "error"
    | _ => false
  let envelopedSuccess ← runOnce (.ok (replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ statszDataJson ++ "}")))
  let envelopedOk := match envelopedSuccess with
    | .error (.malformed message) => message.contains "statsz"
    | _ => false
  let nonJson ← runOnce (.ok (replyText "not json"))
  let nonJsonOk := match nonJson with
    | .error (.malformed message) => !message.isEmpty
    | _ => false
  check name
    (bareOk && exchangeOk && errorOk && malformedErrorOk && envelopedOk &&
      nonJsonOk)
    s!"bare {bareOk}, exchange {exchangeOk}, error {errorOk}, \
      malformed error {malformedErrorOk}, enveloped {envelopedOk}, \
      non-json {nonJsonOk}, result {describeError result}"

/-- Every enveloped broadcast helper addresses its endpoint's broadcast subject
and decodes a responder; a routing mistake to another endpoint cannot pass. -/
def everyEnvelopedBroadcastHelperRoutesToItsEndpointSubject : IO Result := do
  let name :=
    "every enveloped broadcast helper addresses and decodes its own endpoint subject"
  let fixtures : List (ServerEndpoint × String × (Client String → IO Bool)) :=
    [(.varz, varzJson, fun client => do
        match ← serverBroadcastVarz client with
        | .ok responders =>
          match responders.toList with
          | [responder] => pure (responder.serverId == "N1")
          | _ => pure false
        | _ => pure false),
     (.subsz, subszJson, fun client => do
        match ← serverBroadcastSubsz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.connz, connzJson, fun client => do
        match ← serverBroadcastConnz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.routez, routezJson, fun client => do
        match ← serverBroadcastRoutez client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.gatewayz, gatewayzJson, fun client => do
        match ← serverBroadcastGatewayz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.leafz, leafzJson, fun client => do
        match ← serverBroadcastLeafz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.accountz, accountzJson, fun client => do
        match ← serverBroadcastAccountz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.jsz, jszJson, fun client => do
        match ← serverBroadcastJsz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.healthz, healthzJson, fun client => do
        match ← serverBroadcastHealthz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.expvarz, expvarzJson, fun client => do
        match ← serverBroadcastExpvarz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.ipqueuesz, ipqueueszJson, fun client => do
        match ← serverBroadcastIpqueuesz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.raftz, raftzJson, fun client => do
        match ← serverBroadcastRaftz client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false),
     (.profilez, profilezStringJson, fun client => do
        match ← serverBroadcastProfilez client with
        | .ok responders => pure (responders.size == 1)
        | _ => pure false)]
  let mut allOk := true
  for (endpoint, dataJson, action) in fixtures do
    let collects ← IO.mkRef ([] : List CollectExchange)
    let host := collectHost collects
      #[replyText ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ dataJson ++ "}")]
    let client : Client String :=
      { host := host, collectionWindowMs := 750, context := .systemAccount "SYS" }
    let actionOk ← action client
    let recorded ← collects.get
    let subjectOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == broadcastSubject endpoint &&
          String.fromUTF8? exchange.payload == some "{}" &&
          exchange.timeoutMs == 750 && exchange.stopOnEmpty == false
      | _ => false
    if !(actionOk && subjectOk) then allOk := false
  check name allOk s!"all endpoints {allOk}"

/-- Every enveloped targeted helper addresses its endpoint's targeted subject
for the given server id and decodes the data; a routing mistake cannot pass. -/
def everyEnvelopedTargetedHelperRoutesToItsEndpointSubject : IO Result := do
  let name :=
    "every enveloped targeted helper addresses and decodes its own endpoint subject"
  let fixtures : List (ServerEndpoint × String × (Client String → IO Bool)) :=
    [(.varz, varzJson, fun client => do
        match ← serverTargetVarz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.subsz, subszJson, fun client => do
        match ← serverTargetSubsz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.connz, connzJson, fun client => do
        match ← serverTargetConnz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.routez, routezJson, fun client => do
        match ← serverTargetRoutez client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.gatewayz, gatewayzJson, fun client => do
        match ← serverTargetGatewayz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.leafz, leafzJson, fun client => do
        match ← serverTargetLeafz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.accountz, accountzJson, fun client => do
        match ← serverTargetAccountz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.jsz, jszJson, fun client => do
        match ← serverTargetJsz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.healthz, healthzJson, fun client => do
        match ← serverTargetHealthz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.expvarz, expvarzJson, fun client => do
        match ← serverTargetExpvarz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.ipqueuesz, ipqueueszJson, fun client => do
        match ← serverTargetIpqueuesz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.raftz, raftzJson, fun client => do
        match ← serverTargetRaftz client "N9" with
        | .ok _ => pure true
        | _ => pure false),
     (.profilez, profilezStringJson, fun client => do
        match ← serverTargetProfilez client "N9" with
        | .ok _ => pure true
        | _ => pure false)]
  let mut allOk := true
  for (endpoint, dataJson, action) in fixtures do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let host := requestHost exchanges
      (.ok (replyText ("{\"server\":" ++ serverInfoJson "N9" ++ ",\"data\":" ++ dataJson ++ "}")))
    let client : Client String :=
      { host := host, timeoutMs := 4321, context := .systemAccount "SYS" }
    let actionOk ← action client
    let recorded ← exchanges.get
    let subjectOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == s!"$SYS.REQ.SERVER.N9.{endpoint.wire}" &&
          String.fromUTF8? exchange.payload == some "{}" &&
          exchange.timeoutMs == 4321
      | _ => false
    if !(actionOk && subjectOk) then allOk := false
  check name allOk s!"all endpoints {allOk}"

/-- Every server monitoring check. -/
def run : IO (List Result) := do
  let wires ← endpointWiresAndBroadcastSubjectsAreExact
  let targetedSubjects ← targetedSubjectBuildsEveryEndpointAndRefusesInvalidServerIds
  let options ← optionRecordsEncodeExactKeysAndOmitUnset
  let statszMsg ← decodeAndStrictCheck
    "server stats msg decodes its bare reply and enforces server and statsz strictly"
    statszMsgJson ServerStatsMsg.ofJson? expectedStatsMsg
    ["server", "statsz"] [] expectedStatsMsg
    (wrongObject ["server", "statsz"])
  let stats ← decodeAndStrictCheck
    "server stats decodes its full fixture, defaulting optionals and refusing wrong types"
    statszDataJson ServerStats.ofJson? expectedStats
    serverStatsRequired serverStatsOptional expectedStatsMinimal
    statsWrongVariants
  let slowConsumerStats ← decodeAndStrictCheck
    "slow consumer stats decodes its counters and refuses wrong or negative counts"
    "{\"clients\":1,\"routes\":0,\"gateways\":0,\"leafs\":0,\"future\":true}"
    SlowConsumersStats.ofJson?
    ({ clients := 1, routes := 0, gateways := 0, leafs := 0 } : SlowConsumersStats)
    ["clients", "routes", "gateways", "leafs"] []
    ({ clients := 1, routes := 0, gateways := 0, leafs := 0 } : SlowConsumersStats)
    slowConsumerStatsWrongVariants
  let routeStat ← decodeAndStrictCheck
    "route stat decodes its required fields and optional name strictly"
    "{\"rid\":1,\"name\":\"R1\",\"sent\":{\"msgs\":1,\"bytes\":2},\"received\":{\"msgs\":3,\"bytes\":4},\"pending\":5,\"future\":true}"
    RouteStat.ofJson?
    ({ rid := 1, name := some "R1", sent := { msgs := 1, bytes := 2 }, received := { msgs := 3, bytes := 4 }, pending := 5 } : RouteStat)
    ["rid", "sent", "received", "pending"] ["name"]
    ({ rid := 1, sent := { msgs := 1, bytes := 2 }, received := { msgs := 3, bytes := 4 }, pending := 5 } : RouteStat)
    (wrongNat ["rid"] ++ wrongString ["name"] ++ wrongObject ["sent", "received"] ++ wrongInt ["pending"])
  let gatewayStat ← decodeAndStrictCheck
    "gateway stat decodes its required fields and optional name strictly"
    "{\"gwid\":2,\"name\":\"G1\",\"sent\":{\"msgs\":5,\"bytes\":6},\"received\":{\"msgs\":7,\"bytes\":8},\"inbound_connections\":1,\"future\":true}"
    GatewayStat.ofJson?
    ({ gwid := 2, name := some "G1", sent := { msgs := 5, bytes := 6 }, received := { msgs := 7, bytes := 8 }, inbound_connections := 1 } : GatewayStat)
    ["gwid", "sent", "received", "inbound_connections"] ["name"]
    ({ gwid := 2, sent := { msgs := 5, bytes := 6 }, received := { msgs := 7, bytes := 8 }, inbound_connections := 1 } : GatewayStat)
    (wrongNat ["gwid"] ++ wrongString ["name"] ++ wrongObject ["sent", "received"] ++ wrongInt ["inbound_connections"])
  let varz ← decodeAndStrictCheck
    "varz decodes its full fixture, defaulting optionals and refusing wrong types"
    varzJson Varz.ofJson? expectedVarz
    varzRequired varzOptional expectedVarzMinimal varzWrongVariants
  let subDetail ← decodeAndStrictCheck
    "subscription detail decodes its required fields and optionals strictly"
    subDetailJson SubDetail.ofJson? expectedSubDetail
    ["subject", "sid", "msgs", "cid"]
    ["account", "account_tag", "qgroup", "max"] expectedSubDetailMinimal
    subDetailWrongVariants
  let subsz ← decodeAndStrictCheck
    "subsz decodes its full fixture, ignores other sublist stats and defaults the list"
    subszJson Subsz.ofJson? expectedSubsz
    ["server_id", "now", "num_subscriptions", "total", "offset", "limit"]
    ["subscriptions_list"] expectedSubszMinimal
    (wrongString ["server_id", "now"] ++ wrongNat ["num_subscriptions"] ++
     wrongInt ["total", "offset", "limit"] ++ wrongArray ["subscriptions_list"] ++
     [("subscriptions_list", j "[{}]")])
  let proxyInfo ← decodeAndStrictCheck
    "proxy info decodes its required key strictly"
    proxyInfoJson ProxyInfo.ofJson? expectedProxyInfo
    ["key"] [] expectedProxyInfo (wrongString ["key"])
  let connInfo ← decodeAndStrictCheck
    "conn info decodes its full fixture, defaults optionals and refuses wrong types"
    connInfoJson ConnInfo.ofJson? expectedConnInfo
    connInfoRequired connInfoOptional expectedConnInfoMinimal
    connInfoWrongVariants
  let connz ← decodeAndStrictCheck
    "connz decodes its full fixture and refuses missing or wrong typed members"
    connzJson Connz.ofJson? expectedConnz
    ["server_id", "now", "num_connections", "total", "offset", "limit", "connections"]
    [] expectedConnz connzWrongVariants
  let subjectPermission ← decodeAndStrictCheck
    "subject permission decodes optional allow and deny arrays and refuses wrong types"
    subjectPermissionJson SubjectPermission.ofJson? expectedSubjectPermission
    [] ["allow", "deny"] expectedSubjectPermissionMinimal
    (wrongStringArray ["allow", "deny"])
  let routeInfo ← decodeAndStrictCheck
    "route info decodes its full fixture, defaults optionals and refuses wrong types"
    routeInfoJson RouteInfo.ofJson? expectedRouteInfo
    routeInfoRequired routeInfoOptional expectedRouteInfoMinimal
    routeInfoWrongVariants
  let routez ← decodeAndStrictCheck
    "routez decodes its full fixture and strictly checks permissions and routes"
    routezJson Routez.ofJson? expectedRoutez
    ["server_id", "server_name", "now", "num_routes", "routes"]
    ["import", "export"] expectedRoutezMinimal routezWrongVariants
  let gatewayz ← decodeAndStrictCheck
    "gatewayz decodes its typed identity and raw gateway map objects strictly"
    gatewayzJson Gatewayz.ofJson? expectedGatewayz
    ["server_id", "now", "outbound_gateways", "inbound_gateways"]
    ["name", "host", "port"] expectedGatewayzMinimal gatewayzWrongVariants
  let leafInfo ← decodeAndStrictCheck
    "leaf info decodes its full fixture, defaults optionals and refuses wrong types"
    leafInfoJson LeafInfo.ofJson? expectedLeafInfo
    leafInfoRequired leafInfoOptional expectedLeafInfoMinimal
    leafInfoWrongVariants
  let leafz ← decodeAndStrictCheck
    "leafz decodes its full fixture and refuses missing or wrong typed members"
    leafzJson Leafz.ofJson? expectedLeafz
    ["server_id", "now", "leafnodes", "leafs"] [] expectedLeafz leafzWrongVariants
  let accountInfo ← decodeAndStrictCheck
    "account info decodes its full fixture, defaults optionals and refuses wrong types"
    accountInfoJson AccountInfo.ofJson? expectedAccountInfo
    accountInfoRequired accountInfoOptional expectedAccountInfoMinimal
    accountInfoWrongVariants
  let accountz ← decodeAndStrictCheck
    "accountz decodes its full fixture and strictly checks accounts and detail"
    accountzJson Accountz.ofJson? expectedAccountz
    ["server_id", "now"] ["system_account", "accounts", "account_detail"]
    expectedAccountzMinimal accountzWrongVariants
  let jsApi ← decodeAndStrictCheck
    "jetstream api stats decodes required counters and optional inflight strictly"
    jsApiJson JetStreamAPIStats.ofJson? expectedJsApi
    ["level", "total", "errors"] ["inflight"] expectedJsApiMinimal
    (wrongInt ["level"] ++ wrongNat ["total", "errors", "inflight"])
  let jsStats ← decodeAndStrictCheck
    "jetstream stats decodes its required fields and refuses wrong types"
    jsStatsJson JetStreamStats.ofJson? expectedJsStats
    ["memory", "storage", "reserved_memory", "reserved_storage", "accounts", "ha_assets", "api"]
    [] expectedJsStats
    (wrongNat ["memory", "storage", "reserved_memory", "reserved_storage"] ++
     wrongInt ["accounts", "ha_assets"] ++ wrongObject ["api"])
  let accountDetail ← decodeAndStrictCheck
    "account detail decodes its required JetStream fields and ignores unmodelled members"
    accountDetailJson AccountDetail.ofJson? expectedAccountDetail
    ["name", "id", "memory", "storage", "reserved_memory", "reserved_storage", "api"]
    [] expectedAccountDetail
    (wrongString ["name", "id"] ++
     wrongNat ["memory", "storage", "reserved_memory", "reserved_storage"] ++
     wrongObject ["api"])
  let jsz ← decodeAndStrictCheck
    "js info decodes its full fixture, defaults optionals and refuses wrong types"
    jszJson JSInfo.ofJson? expectedJsz
    jszRequired jszOptional expectedJszMinimal jszWrongVariants
  let healthzError ← decodeAndStrictCheck
    "healthz error decodes its string type and optionals strictly"
    healthzErrorJson HealthzError.ofJson? expectedHealthzError
    ["type"] ["account", "stream", "consumer", "error"]
    expectedHealthzErrorMinimal healthzErrorWrongVariants
  let healthz ← decodeAndStrictCheck
    "health status decodes its required status and optional details strictly"
    healthzJson HealthStatus.ofJson? expectedHealthz
    ["status"] ["status_code", "error", "errors"] expectedHealthzMinimal
    healthzWrongVariants
  let expvarz ← decodeAndStrictCheck
    "expvarz decodes raw memstats object and cmdline array strictly"
    expvarzJson ExpvarzStatus.ofJson? expectedExpvarz
    ["memstats", "cmdline"] [] expectedExpvarz
    ([( "memstats", j "[]"), ("memstats", Json.null), ("memstats", j "\"x\"")] ++
     [("cmdline", j "{}"), ("cmdline", Json.null), ("cmdline", j "\"x\"")])
  let ipqueuesz ← ipqueueszDecodesEntriesAndRefusesMalformedEntries
  let raftzGroup ← decodeAndStrictCheck
    "raftz group decodes its full fixture, defaults optionals and refuses wrong types"
    raftzGroupJson RaftzGroup.ofJson? expectedRaftzGroup
    raftzGroupRequired raftzGroupOptional expectedRaftzGroupMinimal
    raftzGroupWrongVariants
  let raftz ← raftzDecodesNestedGroupsAndRefusesMalformedMaps
  let profilez ← profilezAcceptsNullOrStringProfileAndRefusesOthers
  let malformed ← malformedJsonAndMissingMembersAreDistinctRefusals
  let broadcastVarz ← broadcastVarzCollectsPartialRespondersWithServerIds
  let broadcastVarzErrors ← broadcastVarzClassifiesZero503ServerErrorAndMalformed
  let broadcastIdz ← broadcastIdzDecodesBareRepliesAndRefusesEnvelope
  let broadcastStatsz ← broadcastStatszUsesBareShapeOnBothSubjects
  let contextGuard ← accountContextIsRefusedBeforeExchangeOnServerHelpers
  let targetedVarz ← targetedVarzCarriesExactExchangeAndClassifiesErrors
  let targetedIdz ← targetedIdzCarriesEmptyBodyAndDecodesBareId
  let targetedStatsz ← targetedStatszClassifiesBareAndErrorEnvelopeShapes
  let allBroadcast ← everyEnvelopedBroadcastHelperRoutesToItsEndpointSubject
  let allTargeted ← everyEnvelopedTargetedHelperRoutesToItsEndpointSubject
  return [ wires, targetedSubjects, options, statszMsg, stats,
    slowConsumerStats, routeStat, gatewayStat, varz, subDetail, subsz,
    proxyInfo, connInfo, connz, subjectPermission, routeInfo, routez,
    gatewayz, leafInfo, leafz, accountInfo, accountz, jsApi, jsStats,
    accountDetail, jsz, healthzError, healthz, expvarz, ipqueuesz, raftzGroup,
    raftz, profilez, malformed, broadcastVarz, broadcastVarzErrors,
    broadcastIdz, broadcastStatsz, contextGuard, targetedVarz, targetedIdz,
    targetedStatsz, allBroadcast, allTargeted ]

end NatsTest.Sys.ServerMonitor
