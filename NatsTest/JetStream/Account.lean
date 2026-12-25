/-
  Checks for `Nats.JetStream.Api.Account`: the `$JS.API.INFO` subject, the
  empty request body and the strict account-info response decoder.

  The subject and request checks bind the account-info subject to
  `$JS.API.INFO` and the request body to the empty object, so a constructor
  wired to an invented `$JS.API.ACCOUNT.INFO` or `ACCOUNT.LIMITS` subject or
  writing a non-empty body cannot pass.

  The response decodes are driven by literal `nats-server` v2.15.3
  `$JS.API.INFO` responses.  One carries an account on default limits: every
  limit is the `-1` unlimited sentinel with `max_bytes_required: false`, the
  usage members have distinct values, `domain` is absent, `api` carries
  `level`, `total` and `errors` with `inflight` absent, and the server's
  `tiers` map plus unknown members at each level are ignored.  Another
  carries explicitly configured limits, a present `domain` and a present
  `inflight`, and binds every field to its own JSON member.

  Missing and wrongly typed modeled members are refused in paired runs: every
  required member at the response, limits and statistics levels is removed in
  turn and refused, every modeled member is given a wrong-typed value and
  refused, and the same decoder accepts the unmodified literal responses in
  the same run.  A present `domain` or `inflight` must have the right type,
  while their absence decodes to `none`.

  A present `error` decides failure first with its whole `ApiError` whatever
  the type says, including the generic `system_response` type and a
  success-shaped body; the terminal codes for this operation are kept whole.
  Another operation's success type, a missing or non-string `type`, malformed
  JSON and malformed error members are refused while the same decoder accepts
  valid responses in the same run.
-/
import Nats.JetStream.Api.Account
import NatsTest.Harness

namespace NatsTest.JetStream.Account

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Api.Account

/-- The success `type` value the account-info response carries. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.account_info_response"

/-! ## Subject and request -/

/-- The account-info subject is `$JS.API.INFO`, and the default request names
it with the empty object body; an explicitly set subject is kept. -/
def subjectAndRequest : IO Result :=
  let name :=
    "account info addresses $JS.API.INFO with an empty object request body"
  let infoSubject := AccountSubject.info?.toOption
  let constant := accountSubject
  let defaultRequest : InfoRequest := {}
  let explicitRequest : InfoRequest := { subject := "/custom" }
  check name
    (infoSubject == some "$JS.API.INFO" &&
      constant == "$JS.API.INFO" &&
      defaultRequest.subject == "$JS.API.INFO" &&
      (InfoRequest.body defaultRequest).compress == "{}" &&
      explicitRequest.subject == "/custom" &&
      (InfoRequest.body explicitRequest).compress == "{}")
    s!"info? {repr infoSubject}, constant {repr constant}, \
      default {repr defaultRequest.subject}, \
      body {(InfoRequest.body defaultRequest).compress}"

/-! ## Server-shaped responses -/

/-- The default account limits the server reports for an account with no
configured block: every numeric limit is `-1` (unlimited) and
`max_bytes_required` is false. -/
private def defaultLimits : AccountLimits :=
  { max_memory := -1, max_storage := -1, max_streams := -1, max_consumers := -1,
    max_ack_pending := -1, memory_max_stream_bytes := -1,
    storage_max_stream_bytes := -1, max_bytes_required := false }

/-- A literal `$JS.API.INFO` response for an account on default limits, with
`domain` and `api.inflight` absent, the server's `tiers` map present and
unknown members at each level. -/
private def defaultResponseJson : String :=
  "{\"type\":\"" ++ responseType ++ "\"," ++
  "\"memory\":1024,\"storage\":4096,\"reserved_memory\":7,\"reserved_storage\":11," ++
  "\"streams\":2,\"consumers\":3," ++
  "\"limits\":{\"max_memory\":-1,\"max_storage\":-1,\"max_streams\":-1," ++
  "\"max_consumers\":-1,\"max_ack_pending\":-1," ++
  "\"memory_max_stream_bytes\":-1,\"storage_max_stream_bytes\":-1," ++
  "\"max_bytes_required\":false,\"tier_limit\":10}," ++
  "\"api\":{\"level\":1,\"total\":42,\"errors\":3,\"unknown_stat\":true}," ++
  "\"tiers\":{\"R1\":{\"memory\":1,\"storage\":2,\"streams\":1,\"consumers\":0," ++
  "\"limits\":{}}}," ++
  "\"cluster\":\"ignored\"}"

/-- The account info `defaultResponseJson` decodes to. -/
private def defaultInfo : AccountInfo :=
  { memory := 1024, storage := 4096, reserved_memory := 7, reserved_storage := 11,
    streams := 2, consumers := 3, limits := defaultLimits, domain := none,
    api := { level := 1, total := 42, errors := 3, inflight := none } }

/-- The limits a small single-entry limits object decodes to. -/
private def smallLimits : AccountLimits :=
  { max_memory := 1, max_storage := 2, max_streams := 3, max_consumers := 4,
    max_ack_pending := 5, memory_max_stream_bytes := 6,
    storage_max_stream_bytes := 7, max_bytes_required := true }

/-- The configured account limits. -/
private def configuredLimits : AccountLimits :=
  { max_memory := 32000000, max_storage := 96000000, max_streams := 7,
    max_consumers := 9, max_ack_pending := 11, memory_max_stream_bytes := 16000000,
    storage_max_stream_bytes := 48000000, max_bytes_required := true }

/-- A literal `$JS.API.INFO` response carrying configured limits, a present
`domain` and a present `api.inflight`. -/
private def configuredResponseJson : String :=
  "{\"type\":\"" ++ responseType ++ "\"," ++
  "\"memory\":32000000,\"storage\":96000000,\"reserved_memory\":0," ++
  "\"reserved_storage\":128,\"streams\":1,\"consumers\":1," ++
  "\"limits\":{\"max_memory\":32000000,\"max_storage\":96000000," ++
  "\"max_streams\":7,\"max_consumers\":9,\"max_ack_pending\":11," ++
  "\"memory_max_stream_bytes\":16000000," ++
  "\"storage_max_stream_bytes\":48000000,\"max_bytes_required\":true}," ++
  "\"domain\":\"acc-eu\"," ++
  "\"api\":{\"level\":1,\"total\":7,\"errors\":0,\"inflight\":2}}"

/-- The account info `configuredResponseJson` decodes to. -/
private def configuredInfo : AccountInfo :=
  { memory := 32000000, storage := 96000000, reserved_memory := 0,
    reserved_storage := 128, streams := 1, consumers := 1,
    limits := configuredLimits, domain := some "acc-eu",
    api := { level := 1, total := 7, errors := 0, inflight := some 2 } }

/-- Both literal server responses decode to their exact modeled records,
including the `-1` unlimited limits, the ignored `tiers` map and unknown
members, and the optional `domain`/`inflight` as absent or present. -/
def serverResponses : IO Result :=
  let name :=
    "account info decodes literal server responses with -1 limits, optional domain and inflight, and ignored tiers"
  let defaults := (InfoResult.ofJsonString? defaultResponseJson).toOption
  let configured := (InfoResult.ofJsonString? configuredResponseJson).toOption
  let bodyOnly := (AccountInfo.ofJsonString? defaultResponseJson).toOption
  let limitsOnly :=
    (AccountLimits.ofJsonString?
      ("{\"max_memory\":1,\"max_storage\":2,\"max_streams\":3,\"max_consumers\":4," ++
        "\"max_ack_pending\":5,\"memory_max_stream_bytes\":6," ++
        "\"storage_max_stream_bytes\":7,\"max_bytes_required\":true}")).toOption
  check name
    (defaults == some (.ok defaultInfo) &&
      configured == some (.ok configuredInfo) &&
      bodyOnly == some defaultInfo &&
      limitsOnly == some smallLimits)
    s!"defaults {repr defaults}, configured {repr configured}, \
      body only {repr bodyOnly}, limits only {repr limitsOnly}"

/-- A present `api.inflight` of zero decodes to `some 0` rather than `none`,
and an empty `domain` string decodes to `some ""` rather than `none`. -/
def presentOptionals : IO Result :=
  let name := "account info keeps a present zero inflight and an empty domain distinct from absent"
  match (Json.parse configuredResponseJson).toOption with
  | none => check name false "configured literal did not parse"
  | some json =>
    let api := (json.getObjVal? "api").toOption.getD Json.null
    let apiWithZero := api.setObjVal! "inflight" (Lean.toJson (0 : Nat))
    let withZero :=
      (json.setObjVal! "api" apiWithZero).setObjVal! "domain" (Lean.toJson "")
    match (InfoResult.ofJson? withZero).toOption with
    | none => check name false "zero-inflight variant was refused"
    | some result =>
      let expected := configuredInfo
      let expected := { expected with
        domain := some ""
        api := { expected.api with inflight := some 0 } }
      let control := (InfoResult.ofJsonString? configuredResponseJson).toOption
      check name
        (result == .ok expected && control == some (.ok configuredInfo))
        s!"result {repr result}, control {repr control}"

/-! ## Missing and wrongly typed modeled members -/

/-- Remove a top-level member from a JSON object. -/
private def withoutMember? (json : Json) (key : String) : Option Json :=
  match json.getObj? with
  | .ok map => some (Json.mkObj (map.erase key).toList)
  | .error _ => none

/-- Remove a member of a nested JSON object. -/
private def withoutInnerMember? (json : Json) (outer key : String) : Option Json :=
  match json.getObjVal? outer with
  | .ok inner =>
    match withoutMember? inner key with
    | some changed => some (json.setObjVal! outer changed)
    | none => none
  | .error _ => none

/-- Replace a top-level member of a JSON object. -/
private def withMember (json : Json) (key : String) (value : Json) : Json :=
  json.setObjVal! key value

/-- Replace a member of a nested JSON object. -/
private def withInnerMember (json : Json) (outer key : String) (value : Json) : Json :=
  match json.getObjVal? outer with
  | .ok inner => json.setObjVal! outer (inner.setObjVal! key value)
  | .error _ => json

/-- Whether the decoder refuses a JSON response. -/
private def refused (json : Json) : Bool :=
  (InfoResult.ofJson? json).toOption.isNone

/-- Every required member of the response, of `limits` and of `api` is refused
when absent, while the unmodified response decodes in the same run; the absent
`domain` and `inflight` remain accepted as `none`. -/
def missingMembers : IO Result :=
  let name :=
    "account info refuses every missing required member while accepting absent domain and inflight"
  match (Json.parse defaultResponseJson).toOption with
  | none => check name false "default literal did not parse"
  | some base =>
    let topKeys := ["memory", "storage", "reserved_memory", "reserved_storage",
      "streams", "consumers", "limits", "api"]
    let limitKeys := ["max_memory", "max_storage", "max_streams", "max_consumers",
      "max_ack_pending", "memory_max_stream_bytes", "storage_max_stream_bytes",
      "max_bytes_required"]
    let apiKeys := ["level", "total", "errors"]
    let topRefused := topKeys.all fun key =>
      match withoutMember? base key with
      | some json => refused json
      | none => false
    let limitsRefused := limitKeys.all fun key =>
      match withoutInnerMember? base "limits" key with
      | some json => refused json
      | none => false
    let apiRefused := apiKeys.all fun key =>
      match withoutInnerMember? base "api" key with
      | some json => refused json
      | none => false
    let control := (InfoResult.ofJson? base).toOption == some (.ok defaultInfo)
    check name (topRefused && limitsRefused && apiRefused && control)
      s!"top refused {topRefused}, limits refused {limitsRefused}, \
        api refused {apiRefused}, control {control}"

/-- Every modeled member is refused when it carries a wrong type, at the
response, limits, statistics and optional levels, while the unmodified
responses decode in the same run. -/
def wrongTypedMembers : IO Result :=
  let name :=
    "account info refuses every wrongly typed modeled member while valid responses decode"
  match (Json.parse defaultResponseJson).toOption,
        (Json.parse configuredResponseJson).toOption with
  | none, _ => check name false "default literal did not parse"
  | _, none => check name false "configured literal did not parse"
  | some base, some configured =>
    let variants : List Json :=
      [
        withMember base "memory" (Lean.toJson "1024"),
        withMember base "memory" (Lean.toJson (-1)),
        withMember base "memory" (Lean.toJson true),
        withMember base "storage" (Lean.toJson "4096"),
        withMember base "storage" (Lean.toJson (-5)),
        withMember base "reserved_memory" (Lean.toJson true),
        withMember base "reserved_storage" (Lean.toJson (-1)),
        withMember base "streams" (Lean.toJson "2"),
        withMember base "streams" (Lean.toJson true),
        withMember base "consumers" (Lean.toJson "3"),
        withMember base "limits" (Lean.toJson "limits"),
        withMember base "limits" (Json.mkObj []),
        withMember base "api" (Lean.toJson "api"),
        withMember base "api" (Lean.toJson (42 : Nat)),
        withMember base "domain" (Lean.toJson (42 : Nat)),
        withMember base "domain" (Lean.toJson true),
        withMember base "domain" Json.null,
        withInnerMember base "limits" "max_memory" (Lean.toJson "1"),
        withInnerMember base "limits" "max_storage" (Lean.toJson true),
        withInnerMember base "limits" "max_streams" (Lean.toJson "7"),
        withInnerMember base "limits" "max_consumers" (Lean.toJson false),
        withInnerMember base "limits" "max_ack_pending" (Lean.toJson "11"),
        withInnerMember base "limits" "memory_max_stream_bytes" (Lean.toJson true),
        withInnerMember base "limits" "storage_max_stream_bytes" (Lean.toJson "1"),
        withInnerMember base "limits" "max_bytes_required" (Lean.toJson "true"),
        withInnerMember base "limits" "max_bytes_required" (Lean.toJson (1 : Nat)),
        withInnerMember base "api" "level" (Lean.toJson "1"),
        withInnerMember base "api" "total" (Lean.toJson "42"),
        withInnerMember base "api" "total" (Lean.toJson (-1)),
        withInnerMember base "api" "errors" (Lean.toJson (-3)),
        withInnerMember base "api" "errors" (Lean.toJson "3"),
        withInnerMember base "api" "inflight" (Lean.toJson "2"),
        withInnerMember base "api" "inflight" (Lean.toJson (-1)),
        withInnerMember base "api" "inflight" (Lean.toJson true),
        withInnerMember base "api" "inflight" Json.null,
        withInnerMember configured "api" "inflight" (Lean.toJson "2")]
    let allRefused := variants.all refused
    let controlDefaults := (InfoResult.ofJson? base).toOption == some (.ok defaultInfo)
    let controlConfigured := (InfoResult.ofJson? configured).toOption == some (.ok configuredInfo)
    check name (allRefused && controlDefaults && controlConfigured)
      s!"variants refused {allRefused}, default control {controlDefaults}, \
        configured control {controlConfigured}"

/-! ## Error envelope and type checks -/

/-- The wire form of `defaultLimits`, for embedding in literal envelopes. -/
private def defaultLimitsJson : String :=
  "{\"max_memory\":-1,\"max_storage\":-1,\"max_streams\":-1,\"max_consumers\":-1," ++
  "\"max_ack_pending\":-1,\"memory_max_stream_bytes\":-1," ++
  "\"storage_max_stream_bytes\":-1,\"max_bytes_required\":false}"

/-- A generic `system_response` failure: JetStream not enabled. -/
private def jetstreamDisabledError : ApiError :=
  { code := 503, err_code := some 10039, description := some "JetStream not enabled" }

/-- The error a cluster-less server reports. -/
private def clusterUnavailableError : ApiError :=
  { code := 503, err_code := some 10008, description := some "cluster not available" }

/-- The error an API level mismatch reports. -/
private def requiredApiLevelError : ApiError :=
  { code := 412, err_code := some 10185, description := some "required API level" }

/-- An error envelope carrying `type` and the error object. -/
private def errorResponseJson (type : String) (error : ApiError) : String :=
  "{\"type\":\"" ++ type ++ "\",\"error\":" ++ Json.compress (Lean.toJson error) ++ "}"

/-- The generic `system_response` type a pre-dispatch failure carries. -/
private def systemType : String := "io.nats.jetstream.api.v1.system_response"

/-- A present `error` decides failure first with the whole `ApiError` whatever
the type and body say, including the generic `system_response` type and a
success-shaped body; error envelopes without a string `type` and a malformed
`error` member are refused while a success response decodes in the same run. -/
def errorFirst : IO Result :=
  let name :=
    "an account info error decides the outcome whatever the type and body say and keeps the whole ApiError"
  let ownType :=
    (InfoResult.ofJsonString?
      (errorResponseJson responseType jetstreamDisabledError)).toOption
  let generic :=
    (InfoResult.ofJsonString?
      (errorResponseJson systemType clusterUnavailableError)).toOption
  let requiredLevel :=
    (InfoResult.ofJsonString?
      (errorResponseJson systemType requiredApiLevelError)).toOption
  let withSuccessBody :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"memory\":1024,\"storage\":4096," ++
        "\"reserved_memory\":0,\"reserved_storage\":0,\"streams\":0,\"consumers\":0," ++
        "\"limits\":" ++ defaultLimitsJson ++ "," ++
        "\"api\":{\"level\":1,\"total\":0,\"errors\":0},\"error\":" ++
        Json.compress (Lean.toJson jetstreamDisabledError) ++ "}")).toOption
  let errorNotObject :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"error\":42}")).toOption.isNone
  let errorMissingCode :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
        "\"error\":{\"description\":\"no responders\"}}")).toOption.isNone
  let errorNoType :=
    (InfoResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let errorTypedType :=
    (InfoResult.ofJsonString?
      "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let control := (InfoResult.ofJsonString? defaultResponseJson).toOption
  check name
    (ownType == some (.error jetstreamDisabledError) &&
      generic == some (.error clusterUnavailableError) &&
      requiredLevel == some (.error requiredApiLevelError) &&
      withSuccessBody == some (.error jetstreamDisabledError) &&
      errorNotObject && errorMissingCode && errorNoType && errorTypedType &&
      control == some (.ok defaultInfo))
    s!"own type {repr ownType}, generic {repr generic}, \
      required level {repr requiredLevel}, success body {repr withSuccessBody}, \
      error not object {errorNotObject}, error missing code {errorMissingCode}, \
      error without type {errorNoType}, error non-string type {errorTypedType}, \
      control {repr control}"

/-- A success response of another operation's type, one with no `type`, and one
whose `type` is not a string are refused; the same decoder accepts the correct
type in the same run. -/
def wrongType : IO Result :=
  let name := "an account info response requires its own success type and a string type member"
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
      "\"memory\":1,\"storage\":2,\"reserved_memory\":0,\"reserved_storage\":0," ++
      "\"streams\":0,\"consumers\":0,\"limits\":" ++
      defaultLimitsJson ++ "," ++
      "\"api\":{\"level\":1,\"total\":0,\"errors\":0}}"
  let noType :=
    "{\"memory\":1,\"storage\":2,\"reserved_memory\":0,\"reserved_storage\":0," ++
      "\"streams\":0,\"consumers\":0,\"limits\":" ++
      defaultLimitsJson ++ "," ++
      "\"api\":{\"level\":1,\"total\":0,\"errors\":0}}"
  let notAString :=
    "{\"type\":42,\"memory\":1,\"storage\":2,\"reserved_memory\":0," ++
      "\"reserved_storage\":0,\"streams\":0,\"consumers\":0,\"limits\":" ++
      defaultLimitsJson ++ "," ++
      "\"api\":{\"level\":1,\"total\":0,\"errors\":0}}"
  let otherRefused := (InfoResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (InfoResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (InfoResult.ofJsonString? notAString).toOption.isNone
  let accepted := (InfoResult.ofJsonString? defaultResponseJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- Truncated JSON, a non-object document and a response with a wrong-typed
`limits` or `api` object are refused, while the same decoder accepts both
valid literal responses in the same run. -/
def malformed : IO Result :=
  let name :=
    "malformed account info responses are refused while valid server responses decode"
  let truncated :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"memory\":1024")).toOption.isNone
  let notObject := (InfoResult.ofJsonString? "[]").toOption.isNone
  let stringLimits :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"memory\":1,\"storage\":2," ++
        "\"reserved_memory\":0,\"reserved_storage\":0,\"streams\":0,\"consumers\":0," ++
        "\"limits\":\"none\",\"api\":{\"level\":1,\"total\":0,\"errors\":0}}")).toOption.isNone
  let stringApi :=
    (InfoResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"memory\":1,\"storage\":2," ++
        "\"reserved_memory\":0,\"reserved_storage\":0,\"streams\":0,\"consumers\":0," ++
        "\"limits\":" ++ defaultLimitsJson ++ "," ++
        "\"api\":\"none\"}")).toOption.isNone
  let accepted :=
    (InfoResult.ofJsonString? defaultResponseJson).isOk &&
      (InfoResult.ofJsonString? configuredResponseJson).isOk
  check name
    (truncated && notObject && stringLimits && stringApi && accepted)
    s!"truncated {truncated}, not an object {notObject}, \
      string limits {stringLimits}, string api {stringApi}, control {accepted}"

/-- Every account-info check. -/
def run : IO (List Result) := do
  let subj ← subjectAndRequest
  let server ← serverResponses
  let present ← presentOptionals
  let missing ← missingMembers
  let wrongTypes ← wrongTypedMembers
  let errors ← errorFirst
  let otherType ← wrongType
  let badInput ← malformed
  return [subj, server, present, missing, wrongTypes, errors, otherType, badInput]

end NatsTest.JetStream.Account
