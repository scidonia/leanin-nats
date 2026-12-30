/-
  Checks for server control, account claims and user info: the targeted
  `KICK`/`LDM`/`RELOAD` subjects and request bodies, the control result
  envelope with an absent success `data`, the claim-update accepted and
  rejected shapes, `CLAIMS.LIST`, `CLAIMS.LOOKUP` empty/nonempty/JWT
  classification, the `CLAIMS.DELETE` raw generic-JWT payload, the
  `CLAIMS.PACK` line stream and terminator, the `UserInfo`/`Permissions`
  strict decoders and both user-info subject forms, and the declared
  system-account context guard over deterministic fake hosts.

  The fixtures are literal JSON derived from nats-server v2.15.3
  `server/events.go`, `server/accounts.go` and `server/auth.go`, with unknown
  members that must be ignored.  Each decode check removes every required
  member, replaces modeled members with wrong-typed or `null` values and
  requires refusal, removes optional members to their absent defaults, and
  keeps the complete fixture as the same-run control.  Every helper check
  binds the reconstructed `Exchange` or `CollectExchange` values, so a helper
  that addresses another subject, sends another body, or uses a different
  timeout or collection flag cannot pass.
-/
import Nats.Sys.Server.Control
import Nats.Sys.Claims
import Nats.Sys.User
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.Sys.ControlClaimsUser

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.Sys
open Nats.Sys.Server
open Nats.Sys.Claims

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

/-- A fake host recording requests and answering a fixed `RequestResult`. -/
private def requestHost (exchanges : IO.Ref (List Exchange))
    (answer : Nats.RequestResult) : Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .ok answer
    collect := fun _ => return .ok #[] }

/-- A fake host recording collections and delivering fixed messages. -/
private def collectHost (collects : IO.Ref (List CollectExchange))
    (messages : Array Nats.Msg) : Host String :=
  { request := fun _ => return .ok (.error .timeout)
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .ok messages }

/-- A fake host recording collections and failing at the transport. -/
private def transportCollectHost (collects : IO.Ref (List CollectExchange))
    (error : String) : Host String :=
  { request := fun _ => return .ok (.error .timeout)
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .error error }

/-- A fake host recording both requests and collections and answering with a
fixed reply and terminator, for context-guard checks that must reach neither
callback. -/
private def recordingHost (exchanges : IO.Ref (List Exchange))
    (collects : IO.Ref (List CollectExchange)) : Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .ok (.ok (replyText "{}"))
    collect := fun exchange => do
      collects.modify (fun recorded => recorded ++ [exchange])
      return .ok #[replyText ""] }

/-! ## JSON and assertion helpers -/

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

private def isMalformed {α : Type} : Except (Error String) α → Bool
  | .error (.malformed message) => !message.isEmpty
  | _ => false

private def isMalformedNaming (needles : List String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.malformed message) => needles.all fun needle => message.contains needle
  | _ => false

private def isPermissionDenied (name : String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.permissionDenied message) => message.contains name
  | _ => false

private def isInvalidRequestNaming (needle : String) {α : Type} :
    Except (Error String) α → Bool
  | .error (.invalidRequest message) => message.contains needle
  | _ => false

private def isServerError (expected : ServerError) {α : Type} :
    Except (Error String) α → Bool
  | .error (.serverError error) => error == expected
  | _ => false

private def errorEq {α : Type} (expected : Error String) :
    Except (Error String) α → Bool
  | .error error => error == expected
  | .ok _ => false

private def okIs {ε α : Type} [BEq α] (expected : α) : Except ε α → Bool
  | .ok actual => actual == expected
  | .error _ => false

/-- Whether a control decode returned the expected success result. -/
private def controlDecodeOk (expected : ControlResult)
    (actual : Except String (Except ServerError ControlResult)) : Bool :=
  match actual with
  | .ok (.ok result) => result == expected
  | _ => false

/-- Whether a control decode returned the expected server error. -/
private def controlDecodeError (expected : ServerError)
    (actual : Except String (Except ServerError ControlResult)) : Bool :=
  match actual with
  | .ok (.error error) => error == expected
  | _ => false

/-- Whether a user-info envelope decoded to the expected server and user info. -/
private def userEnvelopeOkIs (expectedServer : ServerInfo)
    (expectedInfo : Nats.Sys.User.UserInfo)
    (actual : Except String Nats.Sys.User.UserInfoResponse) : Bool :=
  match actual with
  | .ok (.ok server info) => server == expectedServer && info == expectedInfo
  | _ => false

/-- Whether a user-info envelope decoded to the expected server error. -/
private def userEnvelopeErrorIs (expected : ServerError)
    (actual : Except String Nats.Sys.User.UserInfoResponse) : Bool :=
  match actual with
  | .ok (.serverError error) => error == expected
  | _ => false

private def payloadJsonIs (bytes : ByteArray) (text : String) : Bool :=
  match String.fromUTF8? bytes with
  | some payload => jsonIs (j payload) text
  | none => false

private def wrongString (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "1"), (key, Json.null), (key, j "true")]

private def wrongInt (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "true")]

private def wrongNat (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "\"1\""), (key, Json.null), (key, j "-1")]

private def wrongStringArray (keys : List String) : List (String × Json) :=
  keys.flatMap fun key =>
    [(key, j "{}"), (key, Json.null), (key, j "[1]"), (key, j "[null]")]

private def wrongObject (keys : List String) : List (String × Json) :=
  keys.flatMap fun key => [(key, j "[]"), (key, Json.null), (key, j "\"x\"")]

/-- Decode a fixture strictly: exact record, required members removed, optional
members removed to their defaults, wrong-typed/null members refused and
non-object documents refused.  Returns the boolean and its detail for the
caller's single check. -/
private def decodeAndStrictCheck {α : Type} [BEq α]
    (baseText : String) (decode : Json → Except String α) (expected : α)
    (requiredKeys : List String) (optionalKeys : List String)
    (expectedMinimal : α) (wrongVariants : List (String × Json)) :
    IO (Bool × String) := do
  match (Json.parse baseText).toOption with
  | none => pure (false, "fixture did not parse")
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
    pure (control && exact && missingOk && minimalOk && wrongOk && nonObjectOk,
      s!"control {control}, exact {exact}, missing {missingOk}, minimal {minimalOk}, \
        wrong {wrongOk}, non-object {nonObjectOk}")

/-! ## Shared server-shaped fixtures -/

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

private def enveloped (serverId dataJson : String) : String :=
  "{\"server\":" ++ serverInfoJson serverId ++ ",\"data\":" ++ dataJson ++ "}"

private def errorEnvelope (code : Int) (description : String) : String :=
  "{\"server\":" ++ serverInfoJson "N1" ++
    ",\"error\":{\"code\":" ++ toString code ++
    ",\"description\":\"" ++ description ++ "\"}}"

/-- A valid three-segment JWT literal with a `sub` claim, as `Nats.Auth`
reads it (its signature is never verified by the system-plane layer). -/
private def validJwt : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ." ++
  "eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9." ++
  "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT with a payload but no `sub` claim. -/
private def jwtWithoutSub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ." ++
  "eyJqdGkiOiJhYmNkZWYifQ." ++
  "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-! ## Server control -/

/-- The three control subjects carry exact endpoint names, refuse non-token
server ids, and the request bodies encode `cid` as a number and the reload
filter as `{}`. -/
def controlSubjectsAndBodiesAreExact : IO Result := do
  let name :=
    "control subjects and bodies encode exact endpoints, numeric cid and empty reload filter"
  let kickOk := okIs "$SYS.REQ.SERVER.N1.KICK" (kickSubject? "N1")
  let ldmOk := okIs "$SYS.REQ.SERVER.APP_1-eu.LDM" (ldmSubject? "APP_1-eu")
  let reloadOk := okIs "$SYS.REQ.SERVER.N1.RELOAD" (reloadSubject? "N1")
  let badIds := ["", "a.b", "a b", "N1*", "N1>", ".", "a\n"]
  let refusals := ["kick", "ldm", "reload"].all fun kind =>
    badIds.all fun bad =>
      let built :=
        match kind with
        | "kick" => kickSubject? bad
        | "ldm" => ldmSubject? bad
        | _ => reloadSubject? bad
      match built with
      | .error message => message.contains "server id" && message.contains bad
      | .ok _ => false
  let kickBody := jsonIs (KickRequest.toJson { cid := 42 }) "{\"cid\":42}"
  let ldmBody := jsonIs (LdmRequest.toJson { cid := 7 }) "{\"cid\":7}"
  let reloadDefault := jsonIs (EventFilterOptions.toJson ({} : ReloadRequest)) "{}"
  let reloadFilter :=
    jsonIs (EventFilterOptions.toJson
      ({ server_name := "S1", exact_match := true } : ReloadRequest))
      "{\"server_name\":\"S1\",\"exact_match\":true}"
  check name (kickOk && ldmOk && reloadOk && refusals && kickBody && ldmBody &&
      reloadDefault && reloadFilter)
    s!"kick {kickOk}, ldm {ldmOk}, reload {reloadOk}, refusals {refusals}, \
      kickBody {kickBody}, ldmBody {ldmBody}, reloadDefault {reloadDefault}, \
      reloadFilter {reloadFilter}"

/-- A control success envelope with an absent `data` decodes to its exact
`ControlResult`; a present `error` decides failure first with the whole
`ServerError`, and malformed envelopes are refused. -/
def controlResultDecodesSuccessWithoutDataAndErrorFirst : IO Result := do
  let name :=
    "control result decodes success without data and classifies error first strictly"
  let expected : ControlResult := { server := testServerInfo }
  let successJson := j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"future\":true}")
  let successWithData :=
    j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":{\"ignored\":1}}")
  let success := controlDecodeOk expected (ControlResult.decode successJson)
  let withData := controlDecodeOk expected (ControlResult.decode successWithData)
  let expectedError : ServerError :=
    { code := 500, err_code := none, description := some "no such client or leafnode id" }
  let errorFirst :=
    controlDecodeError expectedError
      (ControlResult.decode (j "{\"server\":\"bad\",\"data\":\"bad\",\"error\":{\"code\":500,\"description\":\"no such client or leafnode id\"}}"))
  let errorWithoutServer :=
    controlDecodeError { code := 400, err_code := none, description := none }
      (ControlResult.decode (j "{\"error\":{\"code\":400}}"))
  let malformedError :=
    match ControlResult.decode (j ("{\"server\":" ++ serverInfoJson "N1" ++
        ",\"error\":\"boom\"}")) with
    | .error message => message.contains "error"
    | .ok _ => false
  let missingServer :=
    match ControlResult.decode (j "{}") with
    | .error message => message.contains "server"
    | .ok _ => false
  let nonObject := ["[]", "\"text\"", "null", "42", "true"]
    |>.all fun text => refused (ControlResult.decode (j text))
  let successOfJson := okIs expected (ControlResult.ofJson? successJson)
  let refusedError :=
    match ControlResult.ofJson? (j (errorEnvelope 500 "boom")) with
    | .error _ => true
    | .ok _ => false
  check name (success && withData && errorFirst && errorWithoutServer &&
      malformedError && missingServer && nonObject && successOfJson && refusedError)
    s!"success {success}, withData {withData}, errorFirst {errorFirst}, \
      errorWithoutServer {errorWithoutServer}, malformedError {malformedError}, \
      missingServer {missingServer}, nonObject {nonObject}, \
      successOfJson {successOfJson}, refusedError {refusedError}"

/-- `kick`, `ldm` and `reload` route to their targeted subjects with exact
bodies and deadlines, decode the success result, and map a server error,
malformed reply and request timeout distinctly. -/
def kickLdmReloadHelpersRouteAndClassify : IO Result := do
  let name :=
    "kick, ldm and reload bind their subjects and bodies and classify success, server error, malformed and timeout"
  let successBody := "{\"server\":" ++ serverInfoJson "N1" ++ "}"
  let expected : ControlResult := { server := testServerInfo }
  let expectedError : ServerError :=
    { code := 500, err_code := none, description := some "no such client or leafnode id" }
  let checkCase (subject payloadText : String)
      (expectedResult : Option ControlResult)
      (run : Client String → IO (Except (Error String) ControlResult)) : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText successBody)),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← run client
    let recorded ← exchanges.get
    let exchangeOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == subject && exchange.timeoutMs == 4321 &&
          payloadJsonIs exchange.payload payloadText
      | _ => false
    let resultOk :=
      match expectedResult with
      | some value => okIs value result
      | none => true
    pure (exchangeOk && resultOk)
  let kickOk ← checkCase "$SYS.REQ.SERVER.N1.KICK" "{\"cid\":42}"
    (some expected) fun client => kick client "N1" { cid := 42 }
  let ldmOk ← checkCase "$SYS.REQ.SERVER.N1.LDM" "{\"cid\":7}"
    (some expected) fun client => ldm client "N1" { cid := 7 }
  let reloadOk ← checkCase "$SYS.REQ.SERVER.N1.RELOAD" "{}"
    (some expected) fun client => reload client "N1"
  let reloadFilterOk ← checkCase "$SYS.REQ.SERVER.N1.RELOAD"
    "{\"server_name\":\"S9\"}" (some expected) fun client =>
      reload client "N1" { server_name := "S9" }
  -- server error envelope
  let errExchanges ← IO.mkRef ([] : List Exchange)
  let errClient : Client String :=
    { host := requestHost errExchanges (.ok (replyText (errorEnvelope 500 "no such client or leafnode id"))),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let errResult ← kick errClient "N1" { cid := 99 }
  let errOk := isServerError expectedError errResult
  -- malformed reply
  let badExchanges ← IO.mkRef ([] : List Exchange)
  let badClient : Client String :=
    { host := requestHost badExchanges (.ok (replyText "not json")),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let badResult ← reload badClient "N1"
  let malformedOk := isMalformed badResult
  -- timeout
  let timeoutExchanges ← IO.mkRef ([] : List Exchange)
  let timeoutClient : Client String :=
    { host := requestHost timeoutExchanges (.error .timeout),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let timeoutResult ← ldm timeoutClient "N1" { cid := 7 }
  let timeoutOk := errorEq (.timeout) timeoutResult
  check name (kickOk && ldmOk && reloadOk && reloadFilterOk && errOk &&
      malformedOk && timeoutOk)
    s!"kick {kickOk}, ldm {ldmOk}, reload {reloadOk}, filter {reloadFilterOk}, \
      serverError {errOk}, malformed {malformedOk}, timeout {timeoutOk}"

/-- The control helpers refuse a declared non-system account context before
any exchange and refuse a non-token server id from a system context. -/
def controlHelpersRefuseAccountContextAndInvalidServerId : IO Result := do
  let name :=
    "control helpers refuse account context before exchange and invalid server ids as invalidRequest"
  let accountOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .timeout),
        timeoutMs := 4321, context := .account "APP" }
    let k ← kick client "a.b" { cid := 1 }
    let l ← ldm client "N1" { cid := 1 }
    let r ← reload client "N1"
    let recorded ← exchanges.get
    pure (isPermissionDenied "APP" k && isPermissionDenied "APP" l &&
      isPermissionDenied "APP" r && recorded.length == 0)
  let accountGuard ← accountOk
  let invalidOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "{}")),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let k ← kick client "a.b" { cid := 1 }
    let l ← ldm client "N1*" { cid := 1 }
    let r ← reload client "a b"
    let recorded ← exchanges.get
    pure (isInvalidRequestNaming "server id" k &&
      isInvalidRequestNaming "server id" l &&
      isInvalidRequestNaming "server id" r && recorded.length == 0)
  let invalidIds ← invalidOk
  let allowedOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText
          ("{\"server\":" ++ serverInfoJson "N1" ++ "}"))),
        timeoutMs := 4321, context := .unspecified }
    let r ← reload client "N1"
    let recorded ← exchanges.get
    pure (okIs ({ server := testServerInfo } : ControlResult) r &&
      recorded.length == 1)
  let allowed ← allowedOk
  check name (accountGuard && invalidIds && allowed)
    s!"account {accountGuard}, invalid {invalidIds}, allowed {allowed}"

/-! ## Account claims -/

/-- The claim subject constants and account-scoped subjects are exact, and a
non-token account is refused before a subject is built. -/
def claimSubjectsAreExactAndAccountValidated : IO Result := do
  let name :=
    "claim subjects are exact and account-scoped claim subjects validate the account token"
  let constants :=
    claimsUpdateSubject == "$SYS.REQ.CLAIMS.UPDATE" &&
    claimsListSubject == "$SYS.REQ.CLAIMS.LIST" &&
    claimsDeleteSubject == "$SYS.REQ.CLAIMS.DELETE" &&
    claimsPackSubject == "$SYS.REQ.CLAIMS.PACK"
  let lookupOk :=
    okIs "$SYS.REQ.ACCOUNT.APP.CLAIMS.LOOKUP"
      (accountClaimsLookupSubject? "APP")
  let updateOk :=
    okIs "$SYS.REQ.ACCOUNT.APP_1-eu.CLAIMS.UPDATE"
      (accountClaimsUpdateSubject? "APP_1-eu")
  let badAccounts := ["", "a.b", "a b", "APP*", "APP>", "."]
  let refusals := badAccounts.all fun account =>
    (match accountClaimsLookupSubject? account with
      | .error message => message.contains "account" && message.contains account
      | .ok _ => false) &&
    (match accountClaimsUpdateSubject? account with
      | .error message => message.contains "account" && message.contains account
      | .ok _ => false)
  check name (constants && lookupOk && updateOk && refusals)
    s!"constants {constants}, lookup {lookupOk}, update {updateOk}, refusals {refusals}"

/-- The claim update status and error shapes decode strictly: optional
`account`/`code`/`message` and optional `account`/`description`, required error
`code`, absent defaults, wrong-typed/null refusal and unknown-member tolerance. -/
def claimUpdateStatusAndErrorDecodeStrictly : IO Result := do
  let name :=
    "claim update status decodes optional account, code and message strictly and claim update error requires code"
  let statusExpected : ClaimUpdateStatus :=
    { account := some "APP", code := some 200, message := some "jwt updated" }
  let statusMinimal : ClaimUpdateStatus := {}
  let (statusOk, statusDetail) ← decodeAndStrictCheck
    "{\"account\":\"APP\",\"code\":200,\"message\":\"jwt updated\",\"future\":1}"
    ClaimUpdateStatus.ofJson? statusExpected [] ["account", "code", "message"]
    statusMinimal
    (wrongString ["account", "message"] ++ wrongInt ["code"])
  let errorExpected : ClaimUpdateError :=
    { account := some "n/a", code := 500,
      description := some "jwt update resulted in error - bad" }
  let errorMinimal : ClaimUpdateError := { code := 500 }
  let (errorOk, errorDetail) ← decodeAndStrictCheck
    "{\"account\":\"n/a\",\"code\":500,\"description\":\"jwt update resulted in error - bad\",\"future\":1}"
    ClaimUpdateError.ofJson? errorExpected ["code"] ["account", "description"]
    errorMinimal
    (wrongString ["account", "description"] ++ wrongInt ["code"])
  let missingCode :=
    match ClaimUpdateError.ofJson? (j "{\"account\":\"APP\"}") with
    | .error message => message.contains "code"
    | .ok _ => false
  check name (statusOk && errorOk && missingCode)
    s!"status {statusDetail}, error {errorDetail}, missingCode {missingCode}"

/-- A claim-update response decodes the accepted status and the rejected error
into its closed result; a present error wins over data, and malformed envelopes
are refused. -/
def claimUpdateResponseClassifiesAcceptedAndRejectedStrictly : IO Result := do
  let name :=
    "claim update response classifies accepted status and rejected error, error first and strictly"
  let status : ClaimUpdateStatus :=
    { account := some "APP", code := some 200, message := some "jwt updated" }
  let accepted : ClaimUpdateResponse := { server := testServerInfo, result := .accepted status }
  let acceptedJson := enveloped "N1"
    "{\"account\":\"APP\",\"code\":200,\"message\":\"jwt updated\"}"
  let acceptedOk := okIs accepted (ClaimUpdateResponse.ofJson? (j acceptedJson))
  let error : ClaimUpdateError :=
    { account := some "n/a", code := 500,
      description := some "jwt update resulted in error - bad" }
  let rejected : ClaimUpdateResponse := { server := testServerInfo, result := .rejected error }
  let rejectedJson :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"data\":\"malformed-ignored\",\"error\":{\"account\":\"n/a\",\"code\":500," ++
      "\"description\":\"jwt update resulted in error - bad\"},\"future\":1}"
  let rejectedOk := okIs rejected (ClaimUpdateResponse.ofJson? (j rejectedJson))
  let errorFirstOverBadData :=
    isOk (ClaimUpdateResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++
      ",\"data\":{\"account\":5},\"error\":{\"code\":500}}")))
  let missingData :=
    match ClaimUpdateResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++ "}")) with
    | .error message => message.contains "data"
    | .ok _ => false
  let badData :=
    match ClaimUpdateResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++
      ",\"data\":{\"code\":\"bad\"}}")) with
    | .error message => message.contains "data" && message.contains "code"
    | .ok _ => false
  let badError :=
    match ClaimUpdateResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"account\":\"APP\"}}")) with
    | .error message => message.contains "error" && message.contains "code"
    | .ok _ => false
  let missingServer :=
    match ClaimUpdateResponse.ofJson? (j "{\"data\":{}}") with
    | .error message => message.contains "server"
    | .ok _ => false
  let nonObject := ["[]", "\"text\"", "null", "42"]
    |>.all fun text => refused (ClaimUpdateResponse.ofJson? (j text))
  check name (acceptedOk && rejectedOk && errorFirstOverBadData && missingData &&
      badData && badError && missingServer && nonObject)
    s!"accepted {acceptedOk}, rejected {rejectedOk}, errorFirst {errorFirstOverBadData}, \
      missingData {missingData}, badData {badData}, badError {badError}, \
      missingServer {missingServer}, nonObject {nonObject}"

/-- The claim list response decodes `server` and its string-array `data`
strictly, including an empty list. -/
def claimListResponseDecodesStrictly : IO Result := do
  let name := "claim list response decodes server and string array data strictly"
  let expected : ClaimListResponse :=
    { server := testServerInfo, data := #["APP", "SYS"] }
  let fullOk :=
    okIs expected (ClaimListResponse.ofJson?
      (j ("{\"server\":" ++ serverInfoJson "N1" ++
        ",\"data\":[\"APP\",\"SYS\"],\"future\":true}")))
  let emptyExpected : ClaimListResponse :=
    { server := testServerInfo, data := #[] }
  let emptyOk :=
    okIs emptyExpected (ClaimListResponse.ofJson?
      (j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":[]}")))
  let missingServer :=
    match ClaimListResponse.ofJson? (j "{\"data\":[]}") with
    | .error message => message.contains "server"
    | .ok _ => false
  let missingData :=
    match ClaimListResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++ "}")) with
    | .error message => message.contains "data"
    | .ok _ => false
  let badData :=
    ["{}", "null", "\"x\"", "[1]", "[null]", "[true]"].all fun literal =>
      match ClaimListResponse.ofJson? (j ("{\"server\":" ++ serverInfoJson "N1" ++
        ",\"data\":" ++ literal ++ "}")) with
      | .error message => message.contains "data"
      | .ok _ => false
  let nonObject := ["[]", "null", "42"].all fun text =>
    refused (ClaimListResponse.ofJson? (j text))
  check name (fullOk && emptyOk && missingServer && missingData && badData && nonObject)
    s!"full {fullOk}, empty {emptyOk}, missingServer {missingServer}, \
      missingData {missingData}, badData {badData}, nonObject {nonObject}"

/-- `updateClaim` and `accountUpdateClaim` send the raw JWT text on their
subjects, decode both accepted and rejected claim-update responses as typed
results, and refuse an invalid account before any exchange. -/
def claimUpdateHelpersSendRawJwtAndDecodeResponses : IO Result := do
  let name :=
    "claim update helpers send raw JWT text, decode accepted and rejected results, and validate the account"
  let status : ClaimUpdateStatus :=
    { account := some "APP", code := some 200, message := some "jwt updated" }
  let accepted : ClaimUpdateResponse :=
    { server := testServerInfo, result := .accepted status }
  let acceptedReply := enveloped "N1"
    "{\"account\":\"APP\",\"code\":200,\"message\":\"jwt updated\"}"
  let error : ClaimUpdateError :=
    { account := some "n/a", code := 500,
      description := some "jwt update resulted in error - bad" }
  let rejected : ClaimUpdateResponse :=
    { server := testServerInfo, result := .rejected error }
  let rejectedReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"account\":\"n/a\",\"code\":500," ++
      "\"description\":\"jwt update resulted in error - bad\"}}"
  let runCase (subject reply : String) (expected : ClaimUpdateResponse)
      (run : Client String → IO (Except (Error String) ClaimUpdateResponse)) :
      IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText reply)),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← run client
    let recorded ← exchanges.get
    let exchangeOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == subject && exchange.timeoutMs == 4321 &&
          String.fromUTF8? exchange.payload == some validJwt
      | _ => false
    pure (exchangeOk && okIs expected result)
  let acceptedOk ← runCase "$SYS.REQ.CLAIMS.UPDATE" acceptedReply accepted
    fun client => updateClaim client validJwt
  let rejectedOk ← runCase "$SYS.REQ.CLAIMS.UPDATE" rejectedReply rejected
    fun client => updateClaim client validJwt
  let accountAcceptedOk ← runCase "$SYS.REQ.ACCOUNT.APP.CLAIMS.UPDATE" acceptedReply accepted
    fun client => accountUpdateClaim client "APP" validJwt
  let accountRejectedOk ← runCase "$SYS.REQ.ACCOUNT.APP.CLAIMS.UPDATE" rejectedReply rejected
    fun client => accountUpdateClaim client "APP" validJwt
  let invalidAccountOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText acceptedReply)),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← accountUpdateClaim client "a.b" validJwt
    let recorded ← exchanges.get
    pure (isInvalidRequestNaming "account" result && recorded.length == 0)
  let invalidAccount ← invalidAccountOk
  let malformedOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "not json")),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    pure (isMalformed (← updateClaim client validJwt))
  let malformed ← malformedOk
  let timeoutOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .timeout),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← updateClaim client validJwt
    pure (errorEq .timeout result)
  let timeout ← timeoutOk
  check name (acceptedOk && rejectedOk && accountAcceptedOk && accountRejectedOk &&
      invalidAccount && malformed && timeout)
    s!"accepted {acceptedOk}, rejected {rejectedOk}, accountAccepted {accountAcceptedOk}, \
      accountRejected {accountRejectedOk}, invalidAccount {invalidAccount}, \
      malformed {malformed}, timeout {timeout}"

/-- `listClaims` sends an empty body on the list subject, decodes the list
strictly, and maps malformed and timeout outcomes. -/
def listClaimsSendsEmptyPayloadAndDecodes : IO Result := do
  let name :=
    "listClaims sends an empty payload on the list subject and classifies response outcomes"
  let expected : ClaimListResponse :=
    { server := testServerInfo, data := #["APP", "SYS"] }
  let reply := "{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":[\"APP\",\"SYS\"]}"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let client : Client String :=
    { host := requestHost exchanges (.ok (replyText reply)),
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← listClaims client
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.CLAIMS.LIST" && exchange.timeoutMs == 4321 &&
        exchange.payload.size == 0
    | _ => false
  let ok := okIs expected result && exchangeOk
  let malformedOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "not json")),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    pure (isMalformed (← listClaims client))
  let malformed ← malformedOk
  let timeoutOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .noResponders),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← listClaims client
    pure (errorEq .noResponders result)
  let noResponders ← timeoutOk
  check name (ok && malformed && noResponders)
    s!"ok {ok}, exchangeOk {exchangeOk}, malformed {malformed}, noResponders {noResponders}"

/-- `deleteClaimsRaw` sends the caller's raw generic JWT text on the delete
subject and decodes the claim-update response shape. -/
def deleteClaimsRawSendsRawGenericJwtPayload : IO Result := do
  let name :=
    "deleteClaimsRaw sends the raw generic JWT payload on the delete subject and decodes the response"
  let status : ClaimUpdateStatus :=
    { account := some "APP", code := some 200, message := some "deleted 1 accounts" }
  let accepted : ClaimUpdateResponse :=
    { server := testServerInfo, result := .accepted status }
  let acceptedReply := enveloped "N1"
    "{\"account\":\"APP\",\"code\":200,\"message\":\"deleted 1 accounts\"}"
  let error : ClaimUpdateError :=
    { account := none, code := 500,
      description := some "delete accounts request by  failed - not self signed" }
  let rejected : ClaimUpdateResponse :=
    { server := testServerInfo, result := .rejected error }
  let rejectedReply :=
    "{\"server\":" ++ serverInfoJson "N1" ++
      ",\"error\":{\"code\":500," ++
      "\"description\":\"delete accounts request by  failed - not self signed\"}}"
  let request : ClaimDeleteRequest := { jwt := validJwt }
  let runCase (reply expected) : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText reply)),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← deleteClaimsRaw client request
    let recorded ← exchanges.get
    let exchangeOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == "$SYS.REQ.CLAIMS.DELETE" &&
          exchange.timeoutMs == 4321 &&
          String.fromUTF8? exchange.payload == some request.jwt
      | _ => false
    pure (exchangeOk && okIs expected result)
  let acceptedOk ← runCase acceptedReply accepted
  let rejectedOk ← runCase rejectedReply rejected
  let malformedOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "not json")),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    pure (isMalformed (← deleteClaimsRaw client request))
  let malformed ← malformedOk
  check name (acceptedOk && rejectedOk && malformed)
    s!"accepted {acceptedOk}, rejected {rejectedOk}, malformed {malformed}"

/-- `lookupClaim` binds the lookup subject, returns `none` for an empty
payload, returns the JWT text for a valid three-segment JWT, and refuses
non-UTF-8, non-JWT, wrong-segment and no-`sub` payloads as malformed. -/
def lookupClaimReturnsNoneSomeAndRefusesMalformed : IO Result := do
  let name :=
    "lookupClaim returns none for empty, the JWT for valid, and malformed for invalid payloads"
  let runReply (payload : Nats.Msg) (account : String := "APP") :
      IO (Except (Error String) (Option String)) := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok payload),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← lookupClaim client account
    let recorded ← exchanges.get
    match recorded with
    | [exchange] =>
      if exchange.subject == "$SYS.REQ.ACCOUNT.APP.CLAIMS.LOOKUP" &&
          exchange.timeoutMs == 4321 && exchange.payload.size == 0 then
        return result
      else
        return .error (.malformed "lookup exchange mismatch")
    | _ => return .error (.malformed "lookup exchange count mismatch")
  let noneOk := okIs (none : Option String) (← runReply (replyText ""))
  let someOk := okIs (some validJwt) (← runReply (replyText validJwt))
  let nonUtf8 := isMalformed (← runReply (replyBytes (ByteArray.mk #[0xFF])))
  let notJwt := isMalformed (← runReply (replyText "not-a-jwt"))
  let twoSegments := isMalformed (← runReply (replyText "a.b"))
  let noSub := isMalformed (← runReply (replyText jwtWithoutSub))
  let trailing := isMalformed (← runReply (replyText (validJwt ++ "\n")))
  let invalidAccountOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "")),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← lookupClaim client "a.b"
    let recorded ← exchanges.get
    pure (isInvalidRequestNaming "account" result && recorded.length == 0)
  let invalidAccount ← invalidAccountOk
  let timeoutOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .timeout),
        timeoutMs := 4321, context := .systemAccount "SYS" }
    let result ← lookupClaim client "APP"
    pure (errorEq .timeout result)
  let timeout ← timeoutOk
  check name (noneOk && someOk && nonUtf8 && notJwt && twoSegments && noSub &&
      trailing && invalidAccount && timeout)
    s!"none {noneOk}, some {someOk}, nonUtf8 {nonUtf8}, notJwt {notJwt}, \
      twoSegments {twoSegments}, noSub {noSub}, trailing {trailing}, \
      invalidAccount {invalidAccount}, timeout {timeout}"

/-- A pack entry line requires exactly one `|` separator with nonempty
account and JWT parts; malformed lines and non-UTF-8 payloads are refused. -/
def packEntryParsesAccountAndJwtLine : IO Result := do
  let name := "pack entry parses <account>|<jwt> lines and refuses malformed lines"
  let expected : PackEntry := { account := "AAPP", jwt := validJwt }
  let ok := okIs expected (PackEntry.ofLine? ("AAPP|" ++ validJwt))
  let payloadOk := okIs expected
    (PackEntry.ofPayload? "entry" ("AAPP|" ++ validJwt).toUTF8)
  let badLines := ["", "AAPP", "|jwt", "account|", "a|b|c", "a|b|"]
  let refusals := badLines.all fun line => refused (PackEntry.ofLine? line)
  let badPayload :=
    match PackEntry.ofPayload? "entry" (ByteArray.mk #[0xFF]) with
    | .error message => message.contains "entry" && message.contains "UTF-8"
    | .ok _ => false
  check name (ok && payloadOk && refusals && badPayload)
    s!"ok {ok}, payloadOk {payloadOk}, refusals {refusals}, badPayload {badPayload}"

/-- `packClaims` collects `<account>|<jwt>` entries until the empty-payload
terminator with `stopOnEmpty := true` and `timeoutMs == client.timeoutMs`,
returns an empty array for a hash-equal terminator, and classifies a missing
terminator, zero replies, a 503, transport failure, malformed entry and wrong
hash length. -/
def packClaimsCollectsEntriesUntilEmptyTerminator : IO Result := do
  let name :=
    "packClaims collects entries until an empty terminator with stopOnEmpty and classifies failures"
  let entry1 : PackEntry := { account := "AACC1", jwt := "jwt-one" }
  let entry2 : PackEntry := { account := "AAPP", jwt := validJwt }
  let hash := ByteArray.mk ((List.replicate 32 (0 : UInt8)).toArray)
  -- entries + terminator
  let collects ← IO.mkRef ([] : List CollectExchange)
  let client : Client String :=
    { host := collectHost collects #[replyText ("AACC1|jwt-one"),
        replyText ("AAPP|" ++ validJwt), replyText ""],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let result ← packClaims client hash
  let recorded ← collects.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$SYS.REQ.CLAIMS.PACK" && exchange.payload == hash &&
        exchange.timeoutMs == 4321 && exchange.stopOnEmpty == true
    | _ => false
  let entriesOk := okIs #[entry1, entry2] result && exchangeOk
  -- default empty hash
  let defaultCollects ← IO.mkRef ([] : List CollectExchange)
  let defaultClient : Client String :=
    { host := collectHost defaultCollects #[replyText ""],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let defaultResult ← packClaims defaultClient
  let defaultRecorded ← defaultCollects.get
  let defaultOk :=
    okIs (#[] : Array PackEntry) defaultResult &&
    (match defaultRecorded with
     | [exchange] => exchange.payload.size == 0 &&
         exchange.timeoutMs == 4321 && exchange.stopOnEmpty == true
     | _ => false)
  -- hash-equal terminator only
  let equalCollects ← IO.mkRef ([] : List CollectExchange)
  let equalClient : Client String :=
    { host := collectHost equalCollects #[replyText ""],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let equalResult ← packClaims equalClient hash
  let equalOk := okIs (#[] : Array PackEntry) equalResult
  -- missing terminator
  let missingCollects ← IO.mkRef ([] : List CollectExchange)
  let missingClient : Client String :=
    { host := collectHost missingCollects #[replyText ("AAPP|" ++ validJwt)],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let missingResult ← packClaims missingClient hash
  let missingRecorded ← missingCollects.get
  let missingOk := errorEq .timeout missingResult && missingRecorded.length == 1
  -- zero replies
  let zeroCollects ← IO.mkRef ([] : List CollectExchange)
  let zeroClient : Client String :=
    { host := collectHost zeroCollects #[],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let zeroResult ← packClaims zeroClient hash
  let zeroOk := errorEq .timeout zeroResult
  -- single 503
  let noRespCollects ← IO.mkRef ([] : List CollectExchange)
  let noRespClient : Client String :=
    { host := collectHost noRespCollects #[noRespondersReply],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let noRespResult ← packClaims noRespClient hash
  let noRespOk := errorEq .noResponders noRespResult
  -- transport failure
  let transportCollects ← IO.mkRef ([] : List CollectExchange)
  let transportClient : Client String :=
    { host := transportCollectHost transportCollects "link down",
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let transportResult ← packClaims transportClient hash
  let transportOk := errorEq (.transport "link down") transportResult
  -- malformed entry
  let badLineCollects ← IO.mkRef ([] : List CollectExchange)
  let badLineClient : Client String :=
    { host := collectHost badLineCollects #[replyText "no-pipe", replyText ""],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let badLineResult ← packClaims badLineClient hash
  let badLineOk := isMalformedNaming ["claims pack response", "entry 0"] badLineResult
  -- non-UTF-8 entry
  let nonUtf8Collects ← IO.mkRef ([] : List CollectExchange)
  let nonUtf8Client : Client String :=
    { host := collectHost nonUtf8Collects
        #[replyBytes (ByteArray.mk #[0xFF]), replyText ""],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let nonUtf8Result ← packClaims nonUtf8Client hash
  let nonUtf8Ok := isMalformedNaming ["entry 0", "UTF-8"] nonUtf8Result
  -- wrong hash length refused before collection
  let badHashCollects ← IO.mkRef ([] : List CollectExchange)
  let badHashClient : Client String :=
    { host := collectHost badHashCollects #[],
      timeoutMs := 4321, context := .systemAccount "SYS" }
  let badHashResult ← packClaims badHashClient (ByteArray.mk #[1, 2, 3])
  let badHashRecorded ← badHashCollects.get
  let badHashOk := isInvalidRequestNaming "claims pack hash" badHashResult &&
    badHashRecorded.length == 0
  check name (entriesOk && defaultOk && equalOk && missingOk && zeroOk &&
      noRespOk && transportOk && badLineOk && nonUtf8Ok && badHashOk)
    s!"entries {entriesOk}, default {defaultOk}, equal {equalOk}, missing {missingOk}, \
      zero {zeroOk}, noResp {noRespOk}, transport {transportOk}, badLine {badLineOk}, \
      nonUtf8 {nonUtf8Ok}, badHash {badHashOk}"

/-- Every claim helper refuses a declared non-system account context before any
request or collection. -/
def claimHelpersRefuseAccountContextBeforeExchange : IO Result := do
  let name :=
    "claim helpers refuse account context before any exchange or collection"
  let exchanges ← IO.mkRef ([] : List Exchange)
  let collects ← IO.mkRef ([] : List CollectExchange)
  let client : Client String :=
    { host := recordingHost exchanges collects,
      timeoutMs := 4321, context := .account "APP" }
  let updateResult ← updateClaim client validJwt
  let accountUpdateResult ← accountUpdateClaim client "a.b" validJwt
  let listResult ← listClaims client
  let lookupResult ← lookupClaim client "a.b"
  let deleteResult ← deleteClaimsRaw client { jwt := validJwt }
  let packResult ← packClaims client (ByteArray.mk #[1, 2, 3])
  let requestRecorded ← exchanges.get
  let collectRecorded ← collects.get
  let guarded :=
    isPermissionDenied "APP" updateResult &&
    isPermissionDenied "APP" accountUpdateResult &&
    isPermissionDenied "APP" listResult &&
    isPermissionDenied "APP" lookupResult &&
    isPermissionDenied "APP" deleteResult &&
    isPermissionDenied "APP" packResult
  check name (guarded && requestRecorded.length == 0 && collectRecorded.length == 0)
    s!"guarded {guarded}, requests {requestRecorded.length}, collects {collectRecorded.length}"

/-! ## User info -/

/-- The user-info permission types decode strictly: absent `allow`/`deny`
default to empty arrays, `Permissions` requires publish and subscribe with an
optional responses object, and `ResponsePermission` requires `max` and `ttl`. -/
def userPermissionsDecodeStrictly : IO Result := do
  let name :=
    "user permissions decode optional allow/deny, required publish/subscribe, responses and max/ttl strictly"
  let subjectExpected : Nats.Sys.User.SubjectPermission :=
    { allow := #["pub.*"], deny := #["pub.secret"] }
  let subjectMinimal : Nats.Sys.User.SubjectPermission := {}
  let (subjectOk, subjectDetail) ← decodeAndStrictCheck
    "{\"allow\":[\"pub.*\"],\"deny\":[\"pub.secret\"],\"future\":1}"
    Nats.Sys.User.SubjectPermission.ofJson? subjectExpected [] ["allow", "deny"]
    subjectMinimal (wrongStringArray ["allow", "deny"])
  let responseExpected : Nats.Sys.User.ResponsePermission := { max := 2, ttl := 1000 }
  let (responseOk, responseDetail) ← decodeAndStrictCheck
    "{\"max\":2,\"ttl\":1000,\"future\":1}"
    Nats.Sys.User.ResponsePermission.ofJson? responseExpected ["max", "ttl"] []
    responseExpected (wrongInt ["max"] ++ wrongNat ["ttl"])
  let permissionsExpected : Nats.Sys.User.Permissions :=
    { publish := { allow := #["pub.*"], deny := #[] },
      subscribe := { allow := #["sub.*"], deny := #["sub.secret"] },
      responses := some { max := 2, ttl := 1000 } }
  let permissionsMinimal : Nats.Sys.User.Permissions :=
    { publish := { allow := #["pub.*"], deny := #[] },
      subscribe := { allow := #["sub.*"], deny := #["sub.secret"] },
      responses := none }
  let (permissionsOk, permissionsDetail) ← decodeAndStrictCheck
    "{\"publish\":{\"allow\":[\"pub.*\"]},\"subscribe\":{\"allow\":[\"sub.*\"],\"deny\":[\"sub.secret\"]},\"responses\":{\"max\":2,\"ttl\":1000},\"future\":1}"
    Nats.Sys.User.Permissions.ofJson? permissionsExpected ["publish", "subscribe"]
    ["responses"] permissionsMinimal
    (wrongObject ["publish", "subscribe", "responses"])
  let nestedWrong :=
    match Nats.Sys.User.Permissions.ofJson?
        (j "{\"publish\":{\"allow\":[1]},\"subscribe\":{}}") with
    | .error message => message.contains "publish" && message.contains "allow"
    | .ok _ => false
  let responseMissingTtl :=
    match Nats.Sys.User.ResponsePermission.ofJson? (j "{\"max\":1}") with
    | .error message => message.contains "ttl"
    | .ok _ => false
  let responseNegativeTtl :=
    match Nats.Sys.User.ResponsePermission.ofJson? (j "{\"max\":1,\"ttl\":-1}") with
    | .error message => message.contains "ttl"
    | .ok _ => false
  check name (subjectOk && responseOk && permissionsOk &&
      nestedWrong && responseMissingTtl && responseNegativeTtl)
    s!"subject {subjectDetail}, response {responseDetail}, \
      permissions {permissionsDetail}, nested {nestedWrong}, \
      missingTtl {responseMissingTtl}, negativeTtl {responseNegativeTtl}"

/-- `UserInfo` decodes its required identity fields and optional account/user
names, permissions and nanosecond `expires` strictly, with absent optional
members defaulting to `none`. -/
def userInfoDecodesOptionalFieldsStrictly : IO Result := do
  let name :=
    "user info decodes required identity and optional names, permissions and expires strictly"
  let expected : Nats.Sys.User.UserInfo :=
    { user := "u1", account := "APP", account_name := some "app",
      user_name := some "alice",
      permissions := some
        { publish := { allow := #["pub.*"], deny := #["pub.secret"] },
          subscribe := { allow := #["sub.*"], deny := #[] },
          responses := some { max := 2, ttl := 1000000000 } },
      expires := some 3600000000000 }
  let minimal : Nats.Sys.User.UserInfo := { user := "u1", account := "APP" }
  let baseText :=
    "{\"user\":\"u1\",\"account\":\"APP\",\"account_name\":\"app\"," ++
    "\"user_name\":\"alice\"," ++
    "\"permissions\":{\"publish\":{\"allow\":[\"pub.*\"],\"deny\":[\"pub.secret\"]}," ++
    "\"subscribe\":{\"allow\":[\"sub.*\"]},\"responses\":{\"max\":2,\"ttl\":1000000000}}," ++
    "\"expires\":3600000000000,\"future\":{\"nested\":true}}"
  let (strictOk, strictDetail) ← decodeAndStrictCheck baseText
    Nats.Sys.User.UserInfo.ofJson? expected ["user", "account"]
    ["account_name", "user_name", "permissions", "expires"] minimal
    (wrongString ["user", "account", "account_name", "user_name"] ++
      wrongObject ["permissions"] ++ wrongInt ["expires"])
  let missingPublish :=
    match Nats.Sys.User.UserInfo.ofJson?
        (j "{\"user\":\"u1\",\"account\":\"APP\",\"permissions\":{\"subscribe\":{}}}") with
    | .error message => message.contains "permissions" && message.contains "publish"
    | .ok _ => false
  let nullPermissions :=
    match Nats.Sys.User.UserInfo.ofJson?
        (j "{\"user\":\"u1\",\"account\":\"APP\",\"permissions\":null}") with
    | .error message => message.contains "permissions"
    | .ok _ => false
  let floatExpires :=
    match Nats.Sys.User.UserInfo.ofJson?
        (j "{\"user\":\"u1\",\"account\":\"APP\",\"expires\":1.5}") with
    | .error message => message.contains "expires"
    | .ok _ => false
  let emptyPermissionsExpected : Nats.Sys.User.UserInfo :=
    { user := "u1", account := "APP",
      permissions := some { publish := {}, subscribe := {} } }
  let emptyPermissions := okIs emptyPermissionsExpected
    (Nats.Sys.User.UserInfo.ofJson?
      (j "{\"user\":\"u1\",\"account\":\"APP\",\"permissions\":{\"publish\":{},\"subscribe\":{}}}"))
  check name (strictOk && missingPublish && nullPermissions &&
      floatExpires && emptyPermissions)
    s!"{strictDetail}, missingPublish {missingPublish}, \
      nullPermissions {nullPermissions}, floatExpires {floatExpires}, \
      emptyPermissions {emptyPermissions}"

/-- The user-info envelope classifies error first, requires server and data on
success, and refuses malformed documents. -/
def userInfoResponseEnvelopeDecodesErrorFirst : IO Result := do
  let name :=
    "user info response envelope classifies error first and requires server and data"
  let info : Nats.Sys.User.UserInfo :=
    { user := "u1", account := "APP", account_name := some "app" }
  let infoJson :=
    "{\"user\":\"u1\",\"account\":\"APP\",\"account_name\":\"app\"}"
  let successOk := userEnvelopeOkIs testServerInfo info
    (Nats.Sys.User.UserInfoResponse.ofJson?
      (j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":" ++ infoJson ++ "}")))
  let expectedError : ServerError :=
    { code := 400, err_code := none, description := none }
  let errorOk := userEnvelopeErrorIs expectedError
    (Nats.Sys.User.UserInfoResponse.ofJson? (j "{\"error\":{\"code\":400}}"))
  let errorFirst := userEnvelopeErrorIs expectedError
    (Nats.Sys.User.UserInfoResponse.ofJson?
      (j "{\"data\":\"bad\",\"error\":{\"code\":400}}"))
  let missingData :=
    match Nats.Sys.User.UserInfoResponse.ofJson?
        (j ("{\"server\":" ++ serverInfoJson "N1" ++ "}")) with
    | .error message => message.contains "data"
    | .ok _ => false
  let badData :=
    match Nats.Sys.User.UserInfoResponse.ofJson?
        (j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"data\":{\"user\":1}}")) with
    | .error message => message.contains "data" && message.contains "user"
    | .ok _ => false
  let badError :=
    match Nats.Sys.User.UserInfoResponse.ofJson?
        (j ("{\"server\":" ++ serverInfoJson "N1" ++ ",\"error\":\"boom\"}")) with
    | .error message => message.contains "error"
    | .ok _ => false
  let nonObject := ["[]", "null", "42"].all fun text =>
    refused (Nats.Sys.User.UserInfoResponse.ofJson? (j text))
  check name (successOk && errorOk && errorFirst && missingData && badData &&
      badError && nonObject)
    s!"success {successOk}, error {errorOk}, errorFirst {errorFirst}, \
      missingData {missingData}, badData {badData}, badError {badError}, \
      nonObject {nonObject}"

/-- The user-info subjects are exact and the targeted form validates its user
token while documenting that it does not select another user. -/
def userInfoSubjectsAreExactAndTokenValidated : IO Result := do
  let name :=
    "user info subjects are exact and the targeted subject validates the user token"
  let baseOk := Nats.Sys.User.userInfoSubject == "$SYS.REQ.USER.INFO"
  let targetedOk :=
    okIs "$SYS.REQ.USER.APP_1-eu.INFO"
      (Nats.Sys.User.userInfoForSubject? "APP_1-eu")
  let badUsers := ["", "a.b", "a b", "u*", "u>", ".", "a\n"]
  let refusals := badUsers.all fun bad =>
    match Nats.Sys.User.userInfoForSubject? bad with
    | .error message => message.contains "user" && message.contains bad
    | .ok _ => false
  check name (baseOk && targetedOk && refusals)
    s!"base {baseOk}, targeted {targetedOk}, refusals {refusals}"

/-- `userInfo` and `userInfoFor` send empty bodies on their subjects, are
allowed from every account context, decode the user info strictly, and map
server error, malformed and request failures. -/
def userInfoHelpersSendEmptyBodyFromEveryContext : IO Result := do
  let name :=
    "userInfo and userInfoFor send empty bodies from every context and classify replies"
  let info : Nats.Sys.User.UserInfo :=
    { user := "u1", account := "APP", account_name := some "app",
      permissions := some
        { publish := { allow := #["pub.*"], deny := #["pub.secret"] },
          subscribe := { allow := #["sub.*"], deny := #[] },
          responses := some { max := 2, ttl := 1000000000 } },
      expires := some 3600000000000 }
  let infoJson :=
    "{\"user\":\"u1\",\"account\":\"APP\",\"account_name\":\"app\"," ++
    "\"permissions\":{\"publish\":{\"allow\":[\"pub.*\"],\"deny\":[\"pub.secret\"]}," ++
    "\"subscribe\":{\"allow\":[\"sub.*\"]},\"responses\":{\"max\":2,\"ttl\":1000000000}}," ++
    "\"expires\":3600000000000}"
  let reply := enveloped "N1" infoJson
  let runCase (context : Context) (subject : String)
      (run : Client String → IO (Except (Error String) Nats.Sys.User.UserInfo)) :
      IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText reply)),
        timeoutMs := 4321, context := context }
    let result ← run client
    let recorded ← exchanges.get
    let exchangeOk :=
      match recorded with
      | [exchange] =>
        exchange.subject == subject && exchange.timeoutMs == 4321 &&
          exchange.payload.size == 0
      | _ => false
    pure (exchangeOk && okIs info result)
  let baseSystem ← runCase (.systemAccount "SYS") "$SYS.REQ.USER.INFO"
    fun client => Nats.Sys.User.userInfo client
  let baseAccount ← runCase (.account "APP") "$SYS.REQ.USER.INFO"
    fun client => Nats.Sys.User.userInfo client
  let baseUnspecified ← runCase .unspecified "$SYS.REQ.USER.INFO"
    fun client => Nats.Sys.User.userInfo client
  let forAccount ← runCase (.account "APP") "$SYS.REQ.USER.alice.INFO"
    fun client => Nats.Sys.User.userInfoFor client "alice"
  let forSystem ← runCase (.systemAccount "SYS") "$SYS.REQ.USER.bob.INFO"
    fun client => Nats.Sys.User.userInfoFor client "bob"
  let invalidUserOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText reply)),
        timeoutMs := 4321, context := .account "APP" }
    let result ← Nats.Sys.User.userInfoFor client "a.b"
    let recorded ← exchanges.get
    pure (isInvalidRequestNaming "user" result && recorded.length == 0)
  let invalidUser ← invalidUserOk
  let errorOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges
          (.ok (replyText ("{\"server\":" ++ serverInfoJson "N1" ++
            ",\"error\":{\"code\":400}}"))),
        timeoutMs := 4321, context := .account "APP" }
    let result ← Nats.Sys.User.userInfo client
    let expected : ServerError := { code := 400, err_code := none, description := none }
    pure (isServerError expected result)
  let serverError ← errorOk
  let malformedOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.ok (replyText "not json")),
        timeoutMs := 4321, context := .unspecified }
    pure (isMalformed (← Nats.Sys.User.userInfo client))
  let malformed ← malformedOk
  let badShapeOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges
          (.ok (replyText ("{\"server\":" ++ serverInfoJson "N1" ++
            ",\"data\":{\"user\":\"u1\"}}"))),
        timeoutMs := 4321, context := .unspecified }
    let result ← Nats.Sys.User.userInfo client
    pure (isMalformedNaming ["data", "account"] result)
  let badShape ← badShapeOk
  let timeoutOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .timeout),
        timeoutMs := 4321, context := .unspecified }
    let result ← Nats.Sys.User.userInfo client
    pure (errorEq .timeout result)
  let timeout ← timeoutOk
  let noRespondersOk : IO Bool := do
    let exchanges ← IO.mkRef ([] : List Exchange)
    let client : Client String :=
      { host := requestHost exchanges (.error .noResponders),
        timeoutMs := 4321, context := .unspecified }
    let result ← Nats.Sys.User.userInfoFor client "alice"
    pure (errorEq .noResponders result)
  let noResponders ← noRespondersOk
  check name (baseSystem && baseAccount && baseUnspecified && forAccount &&
      forSystem && invalidUser && serverError && malformed && badShape &&
      timeout && noResponders)
    s!"baseSystem {baseSystem}, baseAccount {baseAccount}, \
      baseUnspecified {baseUnspecified}, forAccount {forAccount}, \
      forSystem {forSystem}, invalidUser {invalidUser}, serverError {serverError}, \
      malformed {malformed}, badShape {badShape}, timeout {timeout}, \
      noResponders {noResponders}"

/-! ## Every control, claims and user-info check -/

/-- Every control, claims and user-info check. -/
def run : IO (List Result) := do
  let controlSubjects ← controlSubjectsAndBodiesAreExact
  let controlResult ← controlResultDecodesSuccessWithoutDataAndErrorFirst
  let controlHelpers ← kickLdmReloadHelpersRouteAndClassify
  let controlGuard ← controlHelpersRefuseAccountContextAndInvalidServerId
  let claimSubjects ← claimSubjectsAreExactAndAccountValidated
  let claimStatusError ← claimUpdateStatusAndErrorDecodeStrictly
  let claimResponse ← claimUpdateResponseClassifiesAcceptedAndRejectedStrictly
  let claimList ← claimListResponseDecodesStrictly
  let claimUpdateHelpers ← claimUpdateHelpersSendRawJwtAndDecodeResponses
  let claimListHelper ← listClaimsSendsEmptyPayloadAndDecodes
  let claimDelete ← deleteClaimsRawSendsRawGenericJwtPayload
  let claimLookup ← lookupClaimReturnsNoneSomeAndRefusesMalformed
  let packEntry ← packEntryParsesAccountAndJwtLine
  let packCollector ← packClaimsCollectsEntriesUntilEmptyTerminator
  let claimGuard ← claimHelpersRefuseAccountContextBeforeExchange
  let userPermissions ← userPermissionsDecodeStrictly
  let userInfoShape ← userInfoDecodesOptionalFieldsStrictly
  let userEnvelope ← userInfoResponseEnvelopeDecodesErrorFirst
  let userSubjects ← userInfoSubjectsAreExactAndTokenValidated
  let userHelpers ← userInfoHelpersSendEmptyBodyFromEveryContext
  return [controlSubjects, controlResult, controlHelpers, controlGuard,
    claimSubjects, claimStatusError, claimResponse, claimList,
    claimUpdateHelpers, claimListHelper, claimDelete, claimLookup, packEntry,
    packCollector, claimGuard, userPermissions, userInfoShape, userEnvelope,
    userSubjects, userHelpers]

end NatsTest.Sys.ControlClaimsUser
