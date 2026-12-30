/-
  Checks for the shared system-plane layer: the strict server identity and
  counter decoders, the error-first `ServerAPIResponse` envelope, subject and
  token validation, the declared account-context guard, single request-error
  mapping and bounded broadcast collection.

  Every exchange check drives the client over a deterministic fake `Host
  String` that records each request or collection and answers canned messages
  or fails at the transport.  The recorded exchanges bind exact subjects,
  payload bytes, timeouts and the collection-window fields, so a request or
  broadcast routed elsewhere, carrying another body or a different window
  cannot pass.  The decode checks use literal server-shaped JSON derived from
  the nats-server v2.15.3 system event structs, pair missing or wrongly typed
  modeled members with an accepted control, and require refusal rather than a
  default.  Broadcast checks bind partial responder lists, zero-reply and
  status-503 outcomes, server-error envelopes and malformed replies named by
  responder.
-/
import Nats.Sys.Common
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.Sys.Common

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.Sys

/-! ## Fake hosts and message helpers -/

/-- A reply message carrying `text` as its payload. -/
private def replyText (text : String) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfString text }

/-- A reply message carrying raw bytes as its payload. -/
private def replyBytes (bytes : ByteArray) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfBytes bytes }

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

/-- A fake host that records each request exchange and fails at the
transport. -/
private def transportRequestHost (exchanges : IO.Ref (List Exchange))
    (error : String) : Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .error error
    collect := fun _ => return .ok #[] }

/-- A fake host that records each collection and delivers a fixed array of
messages. -/
private def collectHost (collects : IO.Ref (List CollectExchange))
    (messages : Array Nats.Msg) : Host String :=
  { request := fun _ => return .ok (.error .timeout)
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .ok messages }

/-- A fake host that records each collection and fails at the transport. -/
private def transportCollectHost (collects : IO.Ref (List CollectExchange))
    (error : String) : Host String :=
  { request := fun _ => return .ok (.error .timeout)
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .error error }

/-! ## JSON helpers -/

/-- A JSON value parsed from a literal; `null` when the literal is malformed,
which the control checks would catch. -/
private def j (text : String) : Json :=
  match Json.parse text with
  | .ok json => json
  | .error _ => Json.null

/-- Remove a top-level member from a JSON object. -/
private def withoutMember? (json : Json) (key : String) : Option Json :=
  match json.getObj? with
  | .ok map => some (Json.mkObj (map.erase key).toList)
  | .error _ => none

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

/-! ## Server identity and counter literals -/

/-- A complete literal `ServerInfo` with every optional member present and an
unknown member that must be ignored. -/
private def fullServerInfoJson : String :=
  "{\"name\":\"S1\",\"host\":\"127.0.0.1\",\"id\":\"N1\",\"ver\":\"2.15.3\"," ++
  "\"jetstream\":true,\"flags\":7,\"seq\":42," ++
  "\"time\":\"2026-12-30T10:00:00Z\",\"cluster\":\"C1\",\"domain\":\"D1\"," ++
  "\"tags\":[\"a\",\"b\"],\"metadata\":{\"a\":\"1\",\"b\":\"2\"}," ++
  "\"feature_flags\":{\"a\":true,\"b\":false}," ++
  "\"unknown_member\":{\"nested\":true}}"

/-- The `ServerInfo` `fullServerInfoJson` decodes to. -/
private def fullServerInfo : ServerInfo :=
  { name := "S1", host := "127.0.0.1", id := "N1", ver := "2.15.3",
    jetstream := true, flags := 7, seq := 42,
    time := "2026-12-30T10:00:00Z", cluster := some "C1", domain := some "D1",
    tags := #["a", "b"], metadata := [("a", "1"), ("b", "2")],
    feature_flags := [("a", true), ("b", false)] }

/-- A minimal literal `ServerInfo` without any optional member. -/
private def minimalServerInfoJson : String :=
  "{\"name\":\"S2\",\"host\":\"h\",\"id\":\"N2\",\"ver\":\"2.15.3\"," ++
  "\"jetstream\":false,\"flags\":0,\"seq\":0,\"time\":\"t\"}"

/-- The `ServerInfo` `minimalServerInfoJson` decodes to. -/
private def minimalServerInfo : ServerInfo :=
  { name := "S2", host := "h", id := "N2", ver := "2.15.3",
    jetstream := false, flags := 0, seq := 0, time := "t" }

/-- A `ServerInfo` reply carrying only the required identity and the given
`id`, for building broadcast envelopes. -/
private def serverInfoJsonWithId (id : String) : String :=
  "{\"name\":\"S1\",\"host\":\"127.0.0.1\",\"id\":\"" ++ id ++
    "\",\"ver\":\"2.15.3\",\"jetstream\":true,\"flags\":1,\"seq\":42," ++
    "\"time\":\"2026-12-30T10:00:00Z\"}"

/-- A `ServerID` object carrying the given `id`. -/
private def serverIdJsonWithId (id : String) : String :=
  "{\"name\":\"D\",\"host\":\"h\",\"id\":\"" ++ id ++ "\"}"

/-- An enveloped broadcast reply from server `serverId` carrying the
`ServerID` with `dataId` as its `data`. -/
private def envelopedServerIdReply (serverId dataId : String) : String :=
  "{\"server\":" ++ serverInfoJsonWithId serverId ++
    ",\"data\":" ++ serverIdJsonWithId dataId ++ "}"

/-- Decode an enveloped server-id reply into a broadcast responder. -/
private def envelopedServerIdDecoder : Json → Except String (Responder ServerID) :=
  decodeResponder? "server id response" ServerID.ofJson?

/-! ## Strict decode of server identity and counters -/

/-- Literal `ServerInfo` replies decode to their exact records: every optional
member present or absent, metadata and feature flags in deterministic key
order, unknown members ignored, and a bare `ServerID` reply with an unknown
member decodes too. -/
def serverInfoDecodesLiteralReplies : IO Result := do
  let name :=
    "server info decodes literal replies with optional fields present or absent and unknown members ignored"
  let full := (ServerInfo.ofJsonString? fullServerInfoJson).toOption
  let minimal := (ServerInfo.ofJsonString? minimalServerInfoJson).toOption
  let idReply :=
    (ServerID.ofJsonString?
      "{\"name\":\"S1\",\"host\":\"127.0.0.1\",\"id\":\"N1\",\"future\":true}").toOption
  let expectedId : ServerID := { name := "S1", host := "127.0.0.1", id := "N1" }
  check name
    (full == some fullServerInfo && minimal == some minimalServerInfo &&
      idReply == some expectedId)
    s!"full {repr full}, minimal {repr minimal}, id {repr idReply}"

/-- Key `withMember`-style removal helpers for each optional member, checking
that removing one leaves the remaining fields intact with that member defaulted. -/
private def optionalKeyDefaults : List (String × ServerInfo) :=
  [ ("cluster", { fullServerInfo with cluster := none }),
    ("domain", { fullServerInfo with domain := none }),
    ("tags", { fullServerInfo with tags := #[] }),
    ("metadata", { fullServerInfo with metadata := [] }),
    ("feature_flags", { fullServerInfo with feature_flags := [] }) ]

/-- Malformed JSON, every non-object document and every missing required
member of a server-info reply are refused, while removing each optional member
decodes to its default and the unmodified response decodes in the same run. -/
def serverInfoRefusesMalformedJsonAndMissingRequiredMembers : IO Result := do
  let name :=
    "server info refuses malformed JSON and every missing required member while absent optionals default"
  match (Json.parse fullServerInfoJson).toOption with
  | none => check name false "full literal did not parse"
  | some base =>
    let requiredKeys :=
      ["name", "host", "id", "ver", "jetstream", "flags", "seq", "time"]
    let requiredRefused := requiredKeys.all fun key =>
      match withoutMember? base key with
      | some json => refused (ServerInfo.ofJson? json)
      | none => false
    let malformedRefused :=
      ["{", "[]", "\"text\"", "null", "123", ""]
        |>.all fun text => refused (ServerInfo.ofJsonString? text)
    let optionalDefaults := optionalKeyDefaults.all fun (key, expected) =>
      match withoutMember? base key with
      | some json => (ServerInfo.ofJson? json).toOption == some expected
      | none => false
    let control := (ServerInfo.ofJson? base).toOption == some fullServerInfo
    check name
      (requiredRefused && malformedRefused && optionalDefaults && control)
      s!"required refused {requiredRefused}, malformed refused {malformedRefused}, \
        optional defaults {optionalDefaults}, control {control}"

/-- Every required member given a wrong type, every optional member present
with a wrong type or `null`, and non-array or non-object container values are
refused, while the unmodified response decodes in the same run. -/
def serverInfoRefusesWrongTypedAndNullMembers : IO Result := do
  let name :=
    "server info refuses wrong-typed modeled members and present null optionals while a valid reply decodes"
  match (Json.parse fullServerInfoJson).toOption with
  | none => check name false "full literal did not parse"
  | some base =>
    let variants : List Json :=
      [ withMember base "name" (j "1"),
        withMember base "host" (j "true"),
        withMember base "id" (j "[]"),
        withMember base "ver" Json.null,
        withMember base "jetstream" (j "\"true\""),
        withMember base "jetstream" (j "1"),
        withMember base "flags" (j "\"7\""),
        withMember base "flags" (j "-1"),
        withMember base "flags" (j "true"),
        withMember base "seq" (j "\"42\""),
        withMember base "seq" (j "-1"),
        withMember base "time" (j "42"),
        withMember base "cluster" (j "1"),
        withMember base "cluster" Json.null,
        withMember base "domain" (j "true"),
        withMember base "domain" Json.null,
        withMember base "tags" (j "\"a\""),
        withMember base "tags" Json.null,
        withMember base "tags" (j "[1]"),
        withMember base "tags" (j "[null]"),
        withMember base "metadata" (j "[]"),
        withMember base "metadata" Json.null,
        withMember base "metadata" (j "{\"a\":1}"),
        withMember base "feature_flags" (j "[]"),
        withMember base "feature_flags" Json.null,
        withMember base "feature_flags" (j "{\"a\":\"true\"}"),
        withMember base "feature_flags" (j "{\"a\":1}") ]
    let allRefused := variants.all fun json => refused (ServerInfo.ofJson? json)
    let control := (ServerInfo.ofJson? base).toOption == some fullServerInfo
    check name (allRefused && control)
      s!"variants refused {allRefused}, control {control}"

/-- A bare `ServerID` reply requires its three string members: every missing
member, every wrong-typed member and every non-object document is refused,
while the unmodified reply with an unknown member decodes in the same run. -/
def serverIdRefusesMissingWrongTypedAndNonObjectMembers : IO Result := do
  let name :=
    "server identity refuses missing, wrong-typed and non-object replies while a valid reply with unknown members decodes"
  let literal := "{\"name\":\"S1\",\"host\":\"127.0.0.1\",\"id\":\"N1\",\"future\":true}"
  match (Json.parse literal).toOption with
  | none => check name false "server id literal did not parse"
  | some base =>
    let missingRefused := ["name", "host", "id"].all fun key =>
      match withoutMember? base key with
      | some json => refused (ServerID.ofJson? json)
      | none => false
    let variantRefused :=
      [ withMember base "name" (j "1"),
        withMember base "host" Json.null,
        withMember base "id" (j "[]") ]
        |>.all fun json => refused (ServerID.ofJson? json)
    let nonObjectRefused :=
      ["[]", "\"x\"", "null", "1", "true", "{", ""].all fun text =>
        refused (ServerID.ofJsonString? text)
    let expected : ServerID := { name := "S1", host := "127.0.0.1", id := "N1" }
    let control := (ServerID.ofJson? base).toOption == some expected
    check name
      (missingRefused && variantRefused && nonObjectRefused && control)
      s!"missing refused {missingRefused}, variant refused {variantRefused}, \
        non-object refused {nonObjectRefused}, control {control}"

/-- `DataStats` and `MsgBytes` decode their required signed counters, optional
gateway/route/leaf breakdowns, absent breakdowns as `none`, and ignore unknown
members. -/
def dataStatsDecodesCountersAndOptionalBreakdowns : IO Result := do
  let name :=
    "data statistics decode required counters, optional breakdowns and signed integers"
  let fullJson :=
    "{\"msgs\":10,\"bytes\":2048,\"gateways\":{\"msgs\":1,\"bytes\":2}," ++
      "\"routes\":{\"msgs\":3,\"bytes\":4},\"leafs\":{\"msgs\":5,\"bytes\":6}," ++
      "\"unknown\":true}"
  let full := (DataStats.ofJsonString? fullJson).toOption
  let expectedFull : DataStats :=
    { msgs := 10, bytes := 2048,
      gateways := some { msgs := 1, bytes := 2 },
      routes := some { msgs := 3, bytes := 4 },
      leafs := some { msgs := 5, bytes := 6 } }
  let minimal := (DataStats.ofJsonString? "{\"msgs\":0,\"bytes\":0}").toOption
  let signed := (DataStats.ofJsonString? "{\"msgs\":-5,\"bytes\":7}").toOption
  let msgBytes := (MsgBytes.ofJsonString? "{\"msgs\":1,\"bytes\":2,\"future\":1}").toOption
  let expectedId : MsgBytes := { msgs := 1, bytes := 2 }
  check name
    (full == some expectedFull &&
      minimal == some ({ msgs := 0, bytes := 0 } : DataStats) &&
      signed == some ({ msgs := -5, bytes := 7 } : DataStats) &&
      msgBytes == some expectedId)
    s!"full {repr full}, minimal {repr minimal}, signed {repr signed}, \
      msg bytes {repr msgBytes}"

/-- Every required counter and every present breakdown of `DataStats` is
refused when missing, wrongly typed or `null`, and `MsgBytes` refuses missing
or wrongly typed members, while valid documents decode in the same run. -/
def dataStatsRefusesMissingWrongTypedAndNullMembers : IO Result := do
  let name :=
    "data statistics refuse missing, wrong-typed and null members at every level"
  let literal :=
    "{\"msgs\":10,\"bytes\":2048,\"gateways\":{\"msgs\":1,\"bytes\":2}," ++
      "\"routes\":{\"msgs\":3,\"bytes\":4},\"leafs\":{\"msgs\":5,\"bytes\":6}}"
  match (Json.parse literal).toOption with
  | none => check name false "data stats literal did not parse"
  | some base =>
    let missingRefused := ["msgs", "bytes"].all fun key =>
      match withoutMember? base key with
      | some json => refused (DataStats.ofJson? json)
      | none => false
    let variants : List Json :=
      [ withMember base "msgs" (j "\"10\""),
        withMember base "msgs" Json.null,
        withMember base "msgs" (j "true"),
        withMember base "bytes" (j "\"2048\""),
        withMember base "bytes" Json.null,
        withMember base "gateways" (j "1"),
        withMember base "gateways" Json.null,
        withMember base "gateways" (j "{}"),
        withMember base "gateways" (j "{\"bytes\":2}"),
        withMember base "gateways" (j "{\"msgs\":1,\"bytes\":\"2\"}"),
        withMember base "routes" (j "[]"),
        withMember base "routes" Json.null,
        withMember base "leafs" (j "\"x\""),
        withMember base "leafs" (j "{\"msgs\":1}") ]
    let variantsRefused := variants.all fun json => refused (DataStats.ofJson? json)
    let msgBytesRefused :=
      ["{\"bytes\":2}", "{\"msgs\":1}", "{\"msgs\":\"1\",\"bytes\":2}",
        "{\"msgs\":1,\"bytes\":null}", "[]", "null"]
        |>.all fun text => refused (MsgBytes.ofJsonString? text)
    let control :=
      (DataStats.ofJson? base).toOption ==
        some { msgs := 10, bytes := 2048,
               gateways := some { msgs := 1, bytes := 2 },
               routes := some { msgs := 3, bytes := 4 },
               leafs := some { msgs := 5, bytes := 6 } }
    check name
      (missingRefused && variantsRefused && msgBytesRefused && control)
      s!"missing refused {missingRefused}, variants refused {variantsRefused}, \
        msg bytes refused {msgBytesRefused}, control {control}"

/-! ## Error-first server envelopes -/

/-- A present `error` member decides an envelope's failure whatever `data` and
`server` carry, with the whole `ServerError`; the error member itself is
strictly decoded and unknown error members are ignored. -/
def envelopeErrorDecidesFailureFirstWithWholeServerError : IO Result := do
  let name :=
    "a present server error decides an envelope failure before server or data are read"
  let successEnvelope :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"data\":" ++ serverIdJsonWithId "D1" ++ "}"
  let errorEnvelope :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"data\":" ++ serverIdJsonWithId "D1" ++
      ",\"error\":{\"code\":500,\"err_code\":7,\"description\":\"boom\"}}"
  let errorOverMalformedData :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"data\":42" ++
      ",\"error\":{\"code\":503,\"future\":true}}"
  let errorWithoutServerOrData := "{\"error\":{\"code\":400}}"
  let expectedError : ServerError :=
    { code := 500, err_code := some 7, description := some "boom" }
  let expectedOverMalformed : ServerError :=
    { code := 503, err_code := none, description := none }
  let expectedBare : ServerError :=
    { code := 400, err_code := none, description := none }
  let success :=
    (decodeEnvelope "reply" ServerID.ofJson? (j successEnvelope)).toOption
  let expectedData : ServerID := { name := "D", host := "h", id := "D1" }
  let errorA :=
    (decodeEnvelope "reply" ServerID.ofJson? (j errorEnvelope)).toOption
  let errorB :=
    (decodeEnvelope "reply" ServerID.ofJson? (j errorOverMalformedData)).toOption
  let errorC :=
    (decodeEnvelope "reply" ServerID.ofJson? (j errorWithoutServerOrData)).toOption
  check name
    (success == some (.ok fullServerInfo expectedData) &&
      errorA == some (.serverError expectedError) &&
      errorB == some (.serverError expectedOverMalformed) &&
      errorC == some (.serverError expectedBare))
    s!"success {repr success}, error A {repr errorA}, error B {repr errorB}, \
      error C {repr errorC}"

/-- An envelope success requires both a strictly decoded `server` and a
present, typed `data`; a malformed or wrongly typed error member is refused
rather than classified, and non-object documents are refused, while a valid
success envelope decodes in the same run. -/
def envelopeSuccessRequiresServerAndDataAndStrictError : IO Result := do
  let name :=
    "an envelope success requires server and data with strict types and a malformed error member is refused"
  let successEnvelope :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"data\":" ++ serverIdJsonWithId "D1" ++ "}"
  let missingData := "{\"server\":" ++ fullServerInfoJson ++ "}"
  let missingServer := "{\"data\":" ++ serverIdJsonWithId "D1" ++ "}"
  let badServer :=
    "{\"server\":1,\"data\":" ++ serverIdJsonWithId "D1" ++ "}"
  let badData := "{\"server\":" ++ fullServerInfoJson ++ ",\"data\":1}"
  let badErrorString :=
    "{\"server\":" ++ fullServerInfoJson ++ ",\"error\":\"boom\"}"
  let badErrorNull :=
    "{\"server\":" ++ fullServerInfoJson ++ ",\"error\":null}"
  let badErrorMissingCode :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"error\":{\"description\":\"no code\"}}"
  let badErrorCodeType :=
    "{\"server\":" ++ fullServerInfoJson ++
      ",\"error\":{\"code\":\"500\"}}"
  let refusedAll :=
    [missingData, missingServer, badServer, badData, badErrorString,
      badErrorNull, badErrorMissingCode, badErrorCodeType, "[]", "\"x\"", "null"]
      |>.all fun text =>
        refused (decodeEnvelope "reply" ServerID.ofJson? (j text))
  let expectedData : ServerID := { name := "D", host := "h", id := "D1" }
  let control :=
    (decodeEnvelope "reply" ServerID.ofJson? (j successEnvelope)).toOption ==
      some (.ok fullServerInfo expectedData)
  check name (refusedAll && control)
    s!"refused all {refusedAll}, control {control}"

/-! ## Subject and token validation -/

/-- A subject token is one nonempty printable token without a period or a
wildcard; empty, dotted, whitespace and wildcard components are refused with
the component named. -/
def tokenValidationRefusesNonTokenComponents : IO Result := do
  let name :=
    "subject token validation refuses empty, multi-token, whitespace and wildcard components"
  let valid := requireToken "server id" "N1"
  let validPunct := requireToken "account" "APP_1-eu"
  let badValues := ["", "a.b", "a b", "N1*", "N1>", ".", "a\n"]
  let allBadRefused := badValues.all fun value =>
    match requireToken "server id" value with
    | .error _ => true
    | .ok _ => false
  let named :=
    match requireToken "server id" "a.b" with
    | .error message => message.contains "server id" && message.contains "a.b"
    | .ok _ => false
  check name
    (valid.toOption == some "N1" && validPunct.toOption == some "APP_1-eu" &&
      allBadRefused && named)
    s!"valid {describeStringError valid}, \
      valid punct {describeStringError validPunct}, \
      bad refused {allBadRefused}, named {named}"

/-- A request whose subject cannot be published (empty, empty token or a
wildcard) is `.invalidRequest` before the host records any exchange, while a
valid control subject makes exactly one exchange in the same run. -/
def requestRefusesUnpublishableSubjectBeforeHost : IO Result := do
  let name :=
    "a request with an unpublishable subject is invalidRequest before the host sees an exchange"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let client : Client String :=
    { host := requestHost exchanges (.ok (replyText "{}")) }
  let badSubjects := ["", "$SYS.REQ.*", "$SYS.REQ..VARZ", "not a subject", "$SYS.REQ.>"]
  let mut refusedAll := true
  for subject in badSubjects do
    match ← Client.requestRaw client subject ByteArray.empty with
    | .error (.invalidRequest _) => pure ()
    | _ => refusedAll := false
  let countAfterInvalid ← exchanges.get
  let control ←
    Client.requestRaw client "$SYS.REQ.SERVER.PING.VARZ" ByteArray.empty
  let countAfterControl ← exchanges.get
  let controlOk :=
    match control with
    | .ok message => message.payload.toByteArray == "{}".toUTF8
    | _ => false
  check name
    (refusedAll && countAfterInvalid.length == 0 &&
      controlOk && countAfterControl.length == 1)
    s!"refused {refusedAll}, exchanges after invalid {countAfterInvalid.length}, \
      control {controlOk}, exchanges after control {countAfterControl.length}"

/-- The client-facing request forms bind exact subjects and bytes: one request
carries the exact subject, the compressed JSON body and the client's deadline,
returns the reply message, and `requestJson` parses its JSON. -/
def requestCarriesExactExchangeAndReturnsReply : IO Result := do
  let name :=
    "one request exchange carries its exact subject, compressed JSON body and client deadline"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let client : Client String :=
    { host := requestHost exchanges (.ok (replyText "{\"ok\":true}")),
      timeoutMs := 4321 }
  let body := Json.mkObj [("a", Lean.toJson (1 : Nat))]
  let result ←
    Client.requestJson client "reply body" "$SYS.REQ.SERVER.PING.VARZ" body
  let recorded ← exchanges.get
  let outcomeOk :=
    match result with
    | .ok json =>
      (json.getObjVal? "ok").toOption == some (Lean.toJson true)
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.PING.VARZ" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{\"a\":1}"
    | _ => false
  let encodedEmpty := encodeJson (Json.mkObj []) == "{}".toUTF8
  check name
    (outcomeOk && exchangeOk && encodedEmpty && recorded.length == 1)
    s!"outcome ok {outcomeOk}, exchange ok {exchangeOk}, \
      empty encoding {encodedEmpty}, recorded {recorded.length}"

/-- A transport failure, a timeout, a no-responders answer, a clean close and a
caused close each keep their own typed error, while a delivered reply is
returned; every call records one exchange. -/
def requestMapsTransportAndRequestErrorsDistinctly : IO Result := do
  let name :=
    "transport failure, timeout, no responders and closed stay distinct request errors"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let run (host : Host String) :=
    Client.requestRaw ({ host := host } : Client String)
      "$SYS.REQ.USER.INFO" ByteArray.empty
  let timeout ← run (requestHost exchanges (.error .timeout))
  let noResponders ← run (requestHost exchanges (.error .noResponders))
  let closedClean ← run (requestHost exchanges (.error (.closed none)))
  let closedCaused ←
    run (requestHost exchanges (.error (.closed (some "drain"))))
  let transport ← run (transportRequestHost exchanges "socket down")
  let delivered ← run (requestHost exchanges (.ok (replyText "{\"ok\":true}")))
  let recorded ← exchanges.get
  let timeoutOk :=
    match timeout with
    | .error .timeout => true
    | _ => false
  let noRespondersOk :=
    match noResponders with
    | .error .noResponders => true
    | _ => false
  let closedCleanOk :=
    match closedClean with
    | .error (.closed none) => true
    | _ => false
  let closedCausedOk :=
    match closedCaused with
    | .error (.closed (some "drain")) => true
    | _ => false
  let transportOk :=
    match transport with
    | .error (.transport "socket down") => true
    | _ => false
  let deliveredOk :=
    match delivered with
    | .ok message => message.payload.toByteArray == "{\"ok\":true}".toUTF8
    | _ => false
  check name
    (timeoutOk && noRespondersOk && closedCleanOk && closedCausedOk &&
      transportOk && deliveredOk && recorded.length == 6)
    s!"timeout {describeError timeout}, no responders {describeError noResponders}, \
      closed clean {describeError closedClean}, \
      closed caused {describeError closedCaused}, \
      transport {describeError transport}, delivered {describeError delivered}, \
      recorded {recorded.length}"

/-- A non-UTF-8 reply, a non-JSON reply, an empty reply and truncated JSON are
`.malformed`, while the same request form parses a valid JSON reply in the
same run. -/
def requestJsonRefusesNonUtf8NonJsonAndTruncatedReplies : IO Result := do
  let name :=
    "a non-UTF-8, non-JSON or truncated reply is malformed while a valid JSON reply parses"
  let run (answer : Nats.RequestResult) : IO (Except (Error String) Json) := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    Client.requestJson
      ({ host := requestHost exchanges answer } : Client String)
      "reply body" "$SYS.REQ.USER.INFO" (Json.mkObj [])
  let invalidUtf8 ← run (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let notJson ← run (.ok (replyText "not json"))
  let empty ← run (.ok (replyText ""))
  let truncated ← run (.ok (replyText "{\"a\":1"))
  let control ← run (.ok (replyText "{\"a\":1}"))
  let malformed (result : Except (Error String) Json) : Bool :=
    match result with
    | .error (.malformed message) => !message.isEmpty
    | _ => false
  let controlOk :=
    match control with
    | .ok json => (json.getObjVal? "a").toOption == some (Lean.toJson (1 : Nat))
    | _ => false
  check name
    (malformed invalidUtf8 && malformed notJson && malformed empty &&
      malformed truncated && controlOk)
    s!"invalid utf8 {describeError invalidUtf8}, not json {describeError notJson}, \
      empty {describeError empty}, truncated {describeError truncated}, \
      control {describeError control}"

/-! ## Context guard -/

/-- The declared system guard refuses only an `.account` context, naming the
account, while `.systemAccount` and `.unspecified` proceed at both the
context and the client layer. -/
def contextGuardRefusesOnlyAccountContext : IO Result := do
  let name :=
    "the system guard refuses only an account context and proceeds for system and unspecified"
  let contextAccount := (Context.account "APP").requireSystem
  let contextSystem := (Context.systemAccount "SYS").requireSystem
  let contextUnspecified := (Context.unspecified).requireSystem
  let accountOk :=
    match contextAccount with
    | .error message => message.contains "APP"
    | .ok _ => false
  let dummyHost : Host String :=
    { request := fun _ => return .ok (.error .timeout),
      collect := fun _ => return .ok #[] }
  let clientAccount : Client String :=
    { host := dummyHost, context := .account "APP" }
  let clientSystem : Client String :=
    { host := dummyHost, context := .systemAccount "SYS" }
  let clientUnspecified : Client String :=
    { host := dummyHost, context := .unspecified }
  let clientAccountOk :=
    match Client.requireSystem clientAccount with
    | .error (.permissionDenied message) => message.contains "APP"
    | _ => false
  check name
    (accountOk && isOk contextSystem && isOk contextUnspecified &&
      clientAccountOk && isOk (Client.requireSystem clientSystem) &&
      isOk (Client.requireSystem clientUnspecified))
    s!"account {describeStringError contextAccount}, \
      system {describeStringError contextSystem}, \
      unspecified {describeStringError contextUnspecified}, \
      client account {clientAccountOk}"

/-- An account-context client's broadcast is `.permissionDenied` before the
host records any collection, while the same client's single request still
reaches the host because account-imported subjects are allowed from any
context. -/
def contextGuardRefusesSystemOnlyBroadcastFromAccountContextWithNoExchange :
    IO Result := do
  let name :=
    "an account-context system broadcast is permissionDenied before collection while single requests still exchange"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let exchanges ← IO.mkRef ([] : List Exchange)
  let collectHostWith := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let requestHostWith := requestHost exchanges (.ok (replyText "{}"))
  let host : Host String :=
    { request := requestHostWith.request, collect := collectHostWith.collect }
  let client : Client String :=
    { host := host, collectionWindowMs := 900, context := .account "APP" }
  let broadcastResult ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let collectsAfterBroadcast ← collects.get
  let requestResult ←
    Client.requestRaw client "$SYS.REQ.USER.INFO" ByteArray.empty
  let exchangesAfterRequest ← exchanges.get
  let broadcastOk :=
    match broadcastResult with
    | .error (.permissionDenied _) => true
    | _ => false
  let requestOk :=
    match requestResult with
    | .ok _ => true
    | _ => false
  check name
    (broadcastOk && collectsAfterBroadcast.length == 0 &&
      requestOk && exchangesAfterRequest.length == 1)
    s!"broadcast ok {broadcastOk}, collects {collectsAfterBroadcast.length}, \
      request ok {requestOk}, exchanges {exchangesAfterRequest.length}"

/-- Unspecified and system-account contexts both reach the host for a
broadcast and return the decoded responder within the bounded window. -/
def contextGuardAllowsSystemAndUnspecifiedContextsAtTheHost : IO Result := do
  let name :=
    "unspecified and system-account contexts reach the collection host for broadcast"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let run (context : Context) :
      IO (Except (Error String) (Array (Responder ServerID))) :=
    Client.broadcast
      ({ host := host, collectionWindowMs := 700, context := context } :
        Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let unspecified ← run .unspecified
  let system ← run (.systemAccount "SYS")
  let recorded ← collects.get
  let okResult (result : Except (Error String) (Array (Responder ServerID))) :=
    match result with
    | .ok responders =>
      match responders.toList with
      | [responder] =>
        responder.serverId == "N1" && responder.response.id == "D1"
      | _ => false
    | _ => false
  check name
    (okResult unspecified && okResult system &&
      recorded.length == 2 && recorded.all (fun exchange => exchange.timeoutMs == 700))
    s!"unspecified {describeError unspecified}, system {describeError system}, \
      recorded {recorded.length}"

/-! ## Broadcast collection -/

/-- A broadcast collects every reply delivered in its bounded window and
returns the partial set as responders in delivery order, with each responder's
server id and decoded data; the one recorded collection binds the exact
subject, empty-object body, collection window and `stopOnEmpty := false`. -/
def broadcastCollectsPartialRespondersWithinBoundedWindow : IO Result := do
  let name :=
    "a broadcast returns every partial responder from one bounded collection window with its server id"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1"),
      replyText (envelopedServerIdReply "N2" "D2")]
  let client : Client String :=
    { host := host, timeoutMs := 4321, collectionWindowMs := 750,
      context := .systemAccount "SYS" }
  let result ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let recorded ← collects.get
  let outcomeOk :=
    match result with
    | .ok responders =>
      match responders.toList with
      | [first, second] =>
        first.serverId == "N1" &&
          first.response == ({ name := "D", host := "h", id := "D1" } : ServerID) &&
          second.serverId == "N2" &&
          second.response == ({ name := "D", host := "h", id := "D2" } : ServerID)
      | _ => false
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.SERVER.PING.IDZ" &&
        String.fromUTF8? exchange.payload == some "{}" &&
        exchange.timeoutMs == 750 && exchange.stopOnEmpty == false
    | _ => false
  check name
    (outcomeOk && exchangeOk && recorded.length == 1)
    s!"outcome ok {outcomeOk}, exchange ok {exchangeOk}, \
      recorded {recorded.length}, result {describeError result}"

/-- A broadcast whose bounded window delivers zero replies is
`.collectionTimeout` carrying the window value, not success and not a plain
request timeout; a one-reply control in the same run succeeds. -/
def broadcastZeroRepliesIsCollectionTimeout : IO Result := do
  let name :=
    "a broadcast with zero replies is collectionTimeout carrying the collection window"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let emptyHost := collectHost collects #[]
  let client : Client String :=
    { host := emptyHost, collectionWindowMs := 900,
      context := .systemAccount "SYS" }
  let empty ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let recordedEmpty ← collects.get
  let controlHost := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let controlClient : Client String :=
    { host := controlHost, collectionWindowMs := 900,
      context := .systemAccount "SYS" }
  let control ←
    Client.broadcast controlClient "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let emptyOk :=
    match empty with
    | .error (.collectionTimeout window) => window == 900
    | _ => false
  let controlOk :=
    match control with
    | .ok responders => responders.size == 1
    | _ => false
  let recordedOk :=
    match recordedEmpty with
    | [exchange] => exchange.timeoutMs == 900
    | _ => false
  check name (emptyOk && controlOk && recordedOk)
    s!"empty {describeError empty}, control {describeError control}, \
      recorded {recordedEmpty.length}"

/-- A single status-503 no-responders header reply to a broadcast is
`.noResponders`, while a normal single reply decodes in the same run. -/
def broadcastNoResponders503IsTyped : IO Result := do
  let name :=
    "a single 503 no-responders header reply is noResponders while a normal single reply decodes"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := collectHost collects #[noRespondersReply]
  let client : Client String :=
    { host := host, collectionWindowMs := 1234, context := .unspecified }
  let result ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let controlHost := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let control ←
    Client.broadcast
      ({ host := controlHost, collectionWindowMs := 1234 } : Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let resultOk :=
    match result with
    | .error .noResponders => true
    | _ => false
  let controlOk :=
    match control with
    | .ok responders =>
      match responders.toList with
      | [responder] => responder.serverId == "N1"
      | _ => false
    | _ => false
  check name (resultOk && controlOk)
    s!"result {describeError result}, control {describeError control}"

/-- A broadcast reply carrying an error envelope fails with the whole typed
`ServerError` even after earlier replies decoded, including an error envelope
without a `server` member, while a valid multi-reply control succeeds. -/
def broadcastServerErrorReplyIsTypedServerError : IO Result := do
  let name :=
    "a server error envelope among broadcast replies is the whole typed server error"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let errorReply :=
    "{\"server\":" ++ serverInfoJsonWithId "N2" ++
      ",\"error\":{\"code\":500,\"err_code\":3,\"description\":\"boom\"}}"
  let host := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1"), replyText errorReply]
  let client : Client String := { host := host, collectionWindowMs := 500 }
  let result ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let bareHost := collectHost collects
    #[replyText "{\"error\":{\"code\":400}}"]
  let bare ←
    Client.broadcast
      ({ host := bareHost, collectionWindowMs := 500 } : Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let controlHost := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1"),
      replyText (envelopedServerIdReply "N2" "D2")]
  let control ←
    Client.broadcast
      ({ host := controlHost, collectionWindowMs := 500 } : Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let expectedError : ServerError :=
    { code := 500, err_code := some 3, description := some "boom" }
  let expectedBareError : ServerError :=
    { code := 400, err_code := none, description := none }
  let resultOk :=
    match result with
    | .error (.serverError error) => error == expectedError
    | _ => false
  let bareOk :=
    match bare with
    | .error (.serverError error) => error == expectedBareError
    | _ => false
  let controlOk :=
    match control with
    | .ok responders => responders.size == 2
    | _ => false
  check name (resultOk && bareOk && controlOk)
    s!"result {describeError result}, bare {describeError bare}, \
      control {describeError control}"

/-- A reply that fails decoding, is not JSON, is not a JSON object or carries
a malformed error member is `.malformed`; a decoded-data refusal names the
responder's server id and an unparseable reply names its position, while a
valid control decodes in the same run. -/
def broadcastMalformedReplyNamesResponder : IO Result := do
  let name :=
    "a malformed broadcast reply is malformed naming its responder or position"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let wrongDataReply :=
    "{\"server\":" ++ serverInfoJsonWithId "N2" ++
      ",\"data\":{\"name\":\"D\",\"host\":\"h\",\"id\":7}}"
  let malformedErrorReply :=
    "{\"server\":" ++ serverInfoJsonWithId "N3" ++ ",\"error\":\"boom\"}"
  let run (messages : Array Nats.Msg) :
      IO (Except (Error String) (Array (Responder ServerID))) :=
    Client.broadcast
      ({ host := collectHost collects messages, collectionWindowMs := 500 } :
        Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let wrongData ← run
    #[replyText (envelopedServerIdReply "N1" "D1"), replyText wrongDataReply]
  let notJson ← run #[replyText "not json"]
  let notObject ← run #[replyText "[]"]
  let malformedError ← run #[replyText malformedErrorReply]
  let control ← run #[replyText (envelopedServerIdReply "N1" "D1")]
  let names (result : Except (Error String) (Array (Responder ServerID)))
      (phrase : String) : Bool :=
    match result with
    | .error (.malformed message) => message.contains phrase
    | _ => false
  let controlOk :=
    match control with
    | .ok responders => responders.size == 1
    | _ => false
  check name
    (names wrongData "N2" && names wrongData "server id" &&
      names notJson "reply 0" && names notJson "not JSON" &&
      names notObject "reply 0" && names notObject "JSON object" &&
      names malformedError "N3" && names malformedError "error" &&
      controlOk)
    s!"wrong data {describeError wrongData}, not json {describeError notJson}, \
      not object {describeError notObject}, \
      malformed error {describeError malformedError}, \
      control {describeError control}"

/-- A collection whose transport fails is `.transport` carrying the
transport's error, while a delivered collection in the same run succeeds. -/
def broadcastTransportFailureStaysDistinct : IO Result := do
  let name := "a collection transport failure stays a transport error"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := transportCollectHost collects "link down"
  let result ←
    Client.broadcast ({ host := host } : Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let recorded ← collects.get
  let controlHost := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let control ←
    Client.broadcast ({ host := controlHost } : Client String)
      "server id response" "$SYS.REQ.SERVER.PING.IDZ" (Json.mkObj [])
      envelopedServerIdDecoder
  let resultOk :=
    match result with
    | .error (.transport "link down") => true
    | _ => false
  let controlOk :=
    match control with
    | .ok responders => responders.size == 1
    | _ => false
  check name
    (resultOk && controlOk && recorded.length == 1)
    s!"result {describeError result}, control {describeError control}, \
      recorded {recorded.length}"

/-- A broadcast whose subject cannot be published is `.invalidRequest` before
the host records any collection, while a valid control subject collects once
in the same run. -/
def broadcastRefusesUnpublishableSubjectBeforeCollect : IO Result := do
  let name :=
    "a broadcast with an unpublishable subject is invalidRequest before collection"
  let collects ← IO.mkRef ([] : List CollectExchange)
  let host := collectHost collects
    #[replyText (envelopedServerIdReply "N1" "D1")]
  let client : Client String :=
    { host := host, collectionWindowMs := 600, context := .systemAccount "SYS" }
  let badSubjects :=
    ["", "$SYS.REQ.*", "$SYS.REQ..IDZ", "$SYS.REQ.SERVER. N1", "$SYS.REQ.>",
      "$SYS.REQ.SERVER.N1."]
  let mut refusedAll := true
  for subject in badSubjects do
    match ← Client.broadcast client "server id response" subject (Json.mkObj [])
        envelopedServerIdDecoder with
    | .error (.invalidRequest _) => pure ()
    | _ => refusedAll := false
  let countAfterInvalid ← collects.get
  let control ←
    Client.broadcast client "server id response" "$SYS.REQ.SERVER.PING.IDZ"
      (Json.mkObj []) envelopedServerIdDecoder
  let countAfterControl ← collects.get
  let controlOk :=
    match control with
    | .ok responders => responders.size == 1
    | _ => false
  check name
    (refusedAll && countAfterInvalid.length == 0 && controlOk &&
      countAfterControl.length == 1)
    s!"refused {refusedAll}, collects after invalid {countAfterInvalid.length}, \
      control {controlOk}, collects after control {countAfterControl.length}"

/-- Every shared system-plane check. -/
def run : IO (List Result) := do
  let serverInfoLiteral ← serverInfoDecodesLiteralReplies
  let serverInfoMissing ← serverInfoRefusesMalformedJsonAndMissingRequiredMembers
  let serverInfoWrong ← serverInfoRefusesWrongTypedAndNullMembers
  let serverIdStrict ← serverIdRefusesMissingWrongTypedAndNonObjectMembers
  let dataStatsLiteral ← dataStatsDecodesCountersAndOptionalBreakdowns
  let dataStatsStrict ← dataStatsRefusesMissingWrongTypedAndNullMembers
  let envelopeError ← envelopeErrorDecidesFailureFirstWithWholeServerError
  let envelopeSuccess ← envelopeSuccessRequiresServerAndDataAndStrictError
  let tokenStrict ← tokenValidationRefusesNonTokenComponents
  let requestSubject ← requestRefusesUnpublishableSubjectBeforeHost
  let requestExchange ← requestCarriesExactExchangeAndReturnsReply
  let requestErrors ← requestMapsTransportAndRequestErrorsDistinctly
  let requestMalformed ← requestJsonRefusesNonUtf8NonJsonAndTruncatedReplies
  let contextGuard ← contextGuardRefusesOnlyAccountContext
  let contextBroadcast ←
    contextGuardRefusesSystemOnlyBroadcastFromAccountContextWithNoExchange
  let contextAllowed ← contextGuardAllowsSystemAndUnspecifiedContextsAtTheHost
  let broadcastPartial ← broadcastCollectsPartialRespondersWithinBoundedWindow
  let broadcastZero ← broadcastZeroRepliesIsCollectionTimeout
  let broadcast503 ← broadcastNoResponders503IsTyped
  let broadcastServerError ← broadcastServerErrorReplyIsTypedServerError
  let broadcastMalformed ← broadcastMalformedReplyNamesResponder
  let broadcastTransport ← broadcastTransportFailureStaysDistinct
  let broadcastSubject ← broadcastRefusesUnpublishableSubjectBeforeCollect
  return [ serverInfoLiteral, serverInfoMissing, serverInfoWrong, serverIdStrict,
    dataStatsLiteral, dataStatsStrict, envelopeError, envelopeSuccess, tokenStrict,
    requestSubject, requestExchange, requestErrors, requestMalformed, contextGuard,
    contextBroadcast, contextAllowed, broadcastPartial, broadcastZero, broadcast503,
    broadcastServerError, broadcastMalformed, broadcastTransport, broadcastSubject ]

end NatsTest.Sys.Common
