/-
  AD15: consumer priority-group configuration (`priority_groups`,
  `priority_policy`, `priority_timeout`) and config `pause_until` round-trip
  through the public config JSON boundary and through the public
  administration client on a loopback broker, with typed broker refusals.

  Actor: a Lean application using the public
  `Nats.JetStream.ConsumerConfig` JSON surface (`ofJsonString?`, `Lean.toJson`)
  and the public `Nats.JetStream.Admin.Client` operations (`createStream`,
  `createConsumer`, `infoConsumer`, `pauseConsumer`, `resumeConsumer`)
  through this driver.
  Boundary: the public consumer config JSON decode/encode and the public
  administration client operations over the loopback JetStream broker's
  `$JS.API.STREAM.CREATE.AD15_STREAM`,
  `$JS.API.CONSUMER.CREATE.AD15_STREAM.<consumer>`,
  `$JS.API.CONSUMER.INFO.AD15_STREAM.<consumer>` and
  `$JS.API.CONSUMER.PAUSE.AD15_STREAM.<consumer>` exchanges, reached through
  the example's LeanIn host (`JetStreamAdmin.withClient` /
  `JetStreamAdmin.client` in `examples/jetstream-admin/JetStreamAdminSupport.lean`).
  The state observer is `infoConsumer`, with each returned configuration
  inspected through the public `Lean.toJson info.config` JSON boundary.
  No fake broker, no external network, no clock-derived expectation: the only
  remaining-time check is positivity of the server-reported nanoseconds.
  Given: literal server-shaped config JSON documents carrying the four new
  members beside existing config members and an ignored `description` member;
  an isolated loopback broker; stream `AD15_STREAM` over `subjects:["ad15.>"]`;
  consumers `AD15_PIN`, `AD15_OVER`, `AD15_PLAIN` and the four refusal
  candidates `AD15_NONE`, `AD15_PUSH`, `AD15_GROUP`, `AD15_NOGROUP`.
  When: one config round-trip invocation decodes and re-encodes the JSON
  documents and checks member preservation, normalization and refusals; then
  one live invocation creates the stream and consumers through the public
  client, observes each through `infoConsumer` and `Lean.toJson info.config`,
  pauses and resumes `AD15_PLAIN`, and runs the four broker refusal controls
  beside the same-run success controls.
  Then: the re-encoded server-shaped config preserves `pause_until`,
  `priority_groups`, `priority_policy` and `priority_timeout` under their
  JSON keys and exact values, preserves the existing config controls, ignores
  the unknown `description` member, accepts all four priority-policy spellings
  and refuses an unknown one, omits absent or zero `priority_timeout`, omits
  absent `pause_until`/`priority_groups`/`priority_timeout`, writes
  `priority_policy` always (default `"none"`), and refuses the wrong-typed or
  `null` forms of each member beside accepted counterparts from the same
  decoder in the same run. Live, `AD15_PIN` reports `paused == true`, a
  positive `pause_remaining`, and parsed config `pause_until ==
  "2099-01-01T00:00:00Z"`, `priority_groups == ["workers"]`,
  `priority_policy == "pinned_client"` and `priority_timeout ==
  120000000000`; `AD15_OVER` reports `priority_groups == ["overflow-group"]`,
  `priority_policy == "overflow"` and no `priority_timeout` member;
  `AD15_PLAIN` carries `pause_until` after `pauseConsumer` and has no
  `pause_until` member, `paused == false` and `pause_remaining == none` after
  `resumeConsumer`; and each refusal control is `.error (.apiError error)`
  with the stated code, `err_code` and description. The driver names no new
  Lean config field, so it compiles against the pre-change API and fails at
  its own assertion when the JSON round trip or live path drops or fails to
  refuse a member. A failed relation prints one `FAIL` line with expected and
  observed values and exits 1; a passing run prints one `PASS` line and exits
  0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream

open Lean
open Nats.JetStream

namespace JetStreamAdminAD15Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: consumer priority-group configuration and pause_until round-trip through the public config JSON and the administration client with typed broker refusals"

/-- The stream the live fixtures create. -/
private def streamName : String := "AD15_STREAM"

/-- The fixed far-future pause deadline used by the config and live fixtures. -/
private def pauseUntil : String := "2099-01-01T00:00:00Z"

/-- The live stream fixture: `AD15_STREAM` over `ad15.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD15_STREAM\",\"subjects\":[\"ad15.>\"]}"

/-- A server-shaped config carrying the four modeled members beside existing
config controls and an unknown `description` member. -/
private def fullConfigJson : String :=
  "{\"name\":\"AD15_FULL\"," ++
  "\"durable_name\":\"AD15_FULL\"," ++
  "\"ack_policy\":\"explicit\"," ++
  "\"deliver_policy\":\"all\"," ++
  "\"replay_policy\":\"instant\"," ++
  "\"flow_control\":true," ++
  "\"max_batch\":50," ++
  "\"description\":\"ignored\"," ++
  "\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
  "\"priority_groups\":[\"workers\",\"auditors\"]," ++
  "\"priority_policy\":\"pinned_client\"," ++
  "\"priority_timeout\":120000000000}"

/-- A minimal config carrying one priority-policy spelling. -/
private def policyConfigJson (policy : String) : String :=
  "{\"name\":\"AD15_POLICY\",\"priority_policy\":\"" ++ policy ++ "\"}"

/-- A minimal config carrying one priority-group member form. -/
private def priorityGroupsConfigJson (member : String) : String :=
  "{\"name\":\"AD15_GROUPS\"," ++ member ++ "}"

/-- A minimal config carrying one priority-timeout member form. -/
private def priorityTimeoutConfigJson (member : String) : String :=
  "{\"name\":\"AD15_TIMEOUT\"," ++ member ++ "}"

/-- A minimal config carrying one pause-until member form. -/
private def pauseUntilConfigJson (member : String) : String :=
  "{\"name\":\"AD15_PAUSE\"," ++ member ++ "}"

/-- A minimal config carrying one priority-policy member form. -/
private def priorityPolicyConfigJson (member : String) : String :=
  "{\"name\":\"AD15_POLICY_MEMBER\"," ++ member ++ "}"

/-- The accepted control config proving the decoder and encoder handle the
existing members and ignore the unknown `description` member in this run. -/
private def controlConfigJson : String :=
  "{\"name\":\"AD15_CONTROL\",\"ack_policy\":\"explicit\"," ++
  "\"deliver_policy\":\"all\",\"replay_policy\":\"instant\"," ++
  "\"flow_control\":true,\"max_batch\":50,\"description\":\"ignored\"}"

/-- The live `pinned_client` consumer fixture with `pause_until`. -/
private def pinnedConfigJson : String :=
  "{\"name\":\"AD15_PIN\",\"durable_name\":\"AD15_PIN\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
  "\"priority_groups\":[\"workers\"],\"priority_policy\":\"pinned_client\"}"

/-- The live `overflow` consumer fixture without `priority_timeout`. -/
private def overflowConfigJson : String :=
  "{\"name\":\"AD15_OVER\",\"durable_name\":\"AD15_OVER\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_groups\":[\"overflow-group\"],\"priority_policy\":\"overflow\"}"

/-- The live ordinary explicit-ack pull consumer paused and resumed. -/
private def plainConfigJson : String :=
  "{\"name\":\"AD15_PLAIN\",\"durable_name\":\"AD15_PLAIN\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"}"

/-- The refusal candidate: groups with policy `none`. -/
private def noneConfigJson : String :=
  "{\"name\":\"AD15_NONE\",\"durable_name\":\"AD15_NONE\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_groups\":[\"workers\"],\"priority_policy\":\"none\"}"

/-- The refusal candidate: priority groups on a push consumer. -/
private def pushConfigJson : String :=
  "{\"name\":\"AD15_PUSH\",\"durable_name\":\"AD15_PUSH\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"deliver_subject\":\"deliver.ad15.push\"," ++
  "\"priority_groups\":[\"workers\"],\"priority_policy\":\"overflow\"}"

/-- The refusal candidate: a malformed priority-group name. -/
private def groupConfigJson : String :=
  "{\"name\":\"AD15_GROUP\",\"durable_name\":\"AD15_GROUP\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_groups\":[\"bad group!\"],\"priority_policy\":\"overflow\"}"

/-- The refusal candidate: a non-`none` policy without groups. -/
private def noGroupConfigJson : String :=
  "{\"name\":\"AD15_NOGROUP\",\"durable_name\":\"AD15_NOGROUP\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_policy\":\"overflow\"}"

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- An administration client over the example's LeanIn host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Parse a JSON document; a malformed fixture is a scaffolding failure. -/
private def parseJson (label text : String) : Except String Json :=
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: JSON did not parse: {message}"

/-- Decode a consumer config through the public config JSON boundary. -/
private def decodeConfig (label text : String) : Except String ConsumerConfig :=
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Re-encode a consumer config through the public `ToJson` instance and parse
the emitted text back, so every check reads the JSON the encoder wrote. -/
private def encodeConfig (label : String) (config : ConsumerConfig) : Except String Json :=
  parseJson label (Lean.toJson config).compress

/-- Bind an observed JSON member to an expected parsed value, naming both and
printing the observed re-encoded config on failure. -/
private def checkJsonMember (label : String) (observed : Json) (key : String)
    (expected : Json) : Except String Unit :=
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- Bind an observed JSON member to the fixture's parsed member value. -/
private def checkFixtureMember (label : String) (fixture observed : Json)
    (key : String) : Except String Unit := do
  let expected ←
    match fixture.getObjVal? key with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member {key}"
  checkJsonMember label observed key expected

/-- Require an observed JSON member to be absent. -/
private def checkAbsentMember (label : String) (observed : Json) (key : String) :
    Except String Unit :=
  match observed.getObjVal? key with
  | .error _ => pure ()
  | .ok value =>
    throw s!"{label} member {key}: expected absent, observed {value.compress} in {observed.compress}"

/-- Same-run control: existing config members decode/re-encode unchanged and
the unknown `description` member is ignored. -/
private def checkSameRunControl : Except String Unit := do
  let fixture ← parseJson "the AD15 control fixture" controlConfigJson
  let config ← decodeConfig "the AD15 control fixture" controlConfigJson
  let observed ← encodeConfig "the AD15 control round trip" config
  for key in ["name", "ack_policy", "deliver_policy", "replay_policy",
      "flow_control", "max_batch"] do
    checkFixtureMember "the AD15 control round trip" fixture observed key
  checkAbsentMember "the AD15 control round trip" observed "description"

/-- Require a config JSON document to be refused, beside an accepted
counterpart decoded by the same decoder in the same run. -/
private def checkRefusedBesideAccepted (label invalidJson validJson : String) :
    Except String Unit := do
  let invalidResult := ConsumerConfig.ofJsonString? invalidJson
  let invalidText :=
    match invalidResult with
    | .error message => s!"refused ({message})"
    | .ok config => s!"accepted as {(Lean.toJson config).compress}"
  match invalidResult with
  | .error _ => pure ()
  | .ok _ => throw s!"{label}: expected refusal, observed {invalidText}"
  match ConsumerConfig.ofJsonString? validJson with
  | .ok _ => pure ()
  | .error message =>
    throw s!"{label}: accepted counterpart was refused: {message}"

/-- The pure config round-trip assertions: preservation, policy spellings,
normalization, omissions and wrong-typed/unknown refusals. -/
private def pureChecks : Except String Unit := do
  checkSameRunControl
  let controlReport := "same-run control passed: true"
  let assertions : Except String Unit := do
    -- Full server-shaped config: new members and existing controls preserved,
    -- unknown description ignored.
    let fixture ← parseJson "the AD15 full fixture" fullConfigJson
    let fullConfig ← decodeConfig "the AD15 full fixture" fullConfigJson
    let fullObserved ← encodeConfig "the AD15 full round trip" fullConfig
    for key in ["name", "durable_name", "ack_policy", "deliver_policy",
        "replay_policy", "flow_control", "max_batch"] do
      checkFixtureMember "the AD15 full round trip" fixture fullObserved key
    for key in ["pause_until", "priority_groups", "priority_policy",
        "priority_timeout"] do
      checkFixtureMember "the AD15 full round trip" fixture fullObserved key
    checkAbsentMember "the AD15 full round trip" fullObserved "description"

    -- All four accepted priority-policy spellings decode and re-encode with
    -- their exact spelling and omit absent optional members.
    for policy in ["none", "overflow", "pinned_client", "prioritized"] do
      let config ← decodeConfig s!"the {policy} priority-policy fixture"
        (policyConfigJson policy)
      let observed ← encodeConfig s!"the {policy} priority-policy round trip" config
      checkJsonMember s!"the {policy} priority-policy round trip" observed
        "priority_policy" (Json.str policy)
      checkAbsentMember s!"the {policy} priority-policy round trip" observed
        "priority_timeout"
    checkRefusedBesideAccepted "the unknown priority-policy fixture"
      (policyConfigJson "unknown_policy") (policyConfigJson "overflow")

    -- Absent or zero priority_timeout normalizes to omitted; a positive value
    -- is preserved.
    let zeroTimeoutConfig ← decodeConfig "the zero priority_timeout fixture"
      (priorityTimeoutConfigJson "\"priority_timeout\":0")
    let zeroTimeoutObserved ← encodeConfig "the zero priority_timeout round trip"
      zeroTimeoutConfig
    checkAbsentMember "the zero priority_timeout round trip" zeroTimeoutObserved
      "priority_timeout"
    let minimalConfig ← decodeConfig "the minimal fixture"
      "{\"name\":\"AD15_MIN\"}"
    let minimalObserved ← encodeConfig "the minimal round trip" minimalConfig
    checkJsonMember "the minimal round trip" minimalObserved "priority_policy"
      (Json.str "none")
    for key in ["pause_until", "priority_groups", "priority_timeout"] do
      checkAbsentMember "the minimal round trip" minimalObserved key

    -- Wrong-typed and null pause_until forms are refused beside an accepted
    -- string counterpart.
    let validPause := pauseUntilConfigJson ("\"pause_until\":\"" ++ pauseUntil ++ "\"")
    checkRefusedBesideAccepted "the non-string pause_until fixture"
      (pauseUntilConfigJson "\"pause_until\":42") validPause
    checkRefusedBesideAccepted "the null pause_until fixture"
      (pauseUntilConfigJson "\"pause_until\":null") validPause

    -- Wrong-typed and null priority_groups forms are refused beside an
    -- accepted array-of-strings counterpart.
    let validGroups := priorityGroupsConfigJson "\"priority_groups\":[\"workers\"]"
    checkRefusedBesideAccepted "the non-array priority_groups fixture"
      (priorityGroupsConfigJson "\"priority_groups\":\"workers\"") validGroups
    checkRefusedBesideAccepted "the null priority_groups fixture"
      (priorityGroupsConfigJson "\"priority_groups\":null") validGroups
    checkRefusedBesideAccepted "the non-string priority_groups element fixture"
      (priorityGroupsConfigJson "\"priority_groups\":[1]") validGroups
    checkRefusedBesideAccepted "the null priority_groups element fixture"
      (priorityGroupsConfigJson "\"priority_groups\":[null]") validGroups

    -- Wrong-typed and unknown priority_policy forms are refused beside an
    -- accepted spelling.
    let validPolicy := priorityPolicyConfigJson "\"priority_policy\":\"overflow\""
    checkRefusedBesideAccepted "the non-string priority_policy fixture"
      (priorityPolicyConfigJson "\"priority_policy\":42") validPolicy
    checkRefusedBesideAccepted "the null priority_policy fixture"
      (priorityPolicyConfigJson "\"priority_policy\":null") validPolicy
    checkRefusedBesideAccepted "the unknown priority_policy fixture"
      (priorityPolicyConfigJson "\"priority_policy\":\"bogus\"") validPolicy

    -- Wrong-typed, negative, fractional and null priority_timeout forms are
    -- refused beside an accepted positive number.
    let validTimeout := priorityTimeoutConfigJson "\"priority_timeout\":120000000000"
    checkRefusedBesideAccepted "the negative priority_timeout fixture"
      (priorityTimeoutConfigJson "\"priority_timeout\":-1") validTimeout
    checkRefusedBesideAccepted "the fractional priority_timeout fixture"
      (priorityTimeoutConfigJson "\"priority_timeout\":1.5") validTimeout
    checkRefusedBesideAccepted "the non-number priority_timeout fixture"
      (priorityTimeoutConfigJson "\"priority_timeout\":\"120\"") validTimeout
    checkRefusedBesideAccepted "the null priority_timeout fixture"
      (priorityTimeoutConfigJson "\"priority_timeout\":null") validTimeout
  match assertions with
  | .ok () => pure ()
  | .error message => throw s!"{message}; {controlReport}"

/-- Decode a consumer config fixture as a live setup step. -/
private def decodeConfigLive (label text : String) : ExceptT String IO ConsumerConfig := do
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Parse a JSON fixture as a typed check input. -/
private def parseJsonLive (label text : String) : ExceptT String IO Json := do
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: JSON did not parse: {message}"

/-- Re-encode a decoded config through the public `ToJson` instance and parse
the emitted text back. -/
private def encodeConfigLive (label : String) (config : ConsumerConfig) :
    ExceptT String IO Json := do
  parseJsonLive label (Lean.toJson config).compress

/-- Bind an observed JSON member to an expected parsed value. -/
private def checkJsonMemberLive (label : String) (observed : Json) (key : String)
    (expected : Json) : ExceptT String IO Unit := do
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- Require an observed JSON member to be absent. -/
private def checkAbsentLive (label : String) (observed : Json) (key : String) :
    ExceptT String IO Unit := do
  match observed.getObjVal? key with
  | .error _ => pure ()
  | .ok value =>
    throw s!"{label} member {key}: expected absent, observed {value.compress} in {observed.compress}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Require a decoded JSON member to equal a fixture member. -/
private def checkFixtureMemberLive (label : String) (fixture observed : Json)
    (key : String) : ExceptT String IO Unit := do
  let expected ←
    match fixture.getObjVal? key with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member {key}"
  checkJsonMemberLive label observed key expected

/-- Require a stream create result to be `.ok`. -/
private def createStreamOk (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Require a consumer create result to be `.ok`. -/
private def createConsumerOk (client : AdminClient) (label : String)
    (consumer : String) (config : ConsumerConfig) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.createConsumer client streamName consumer config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer create failed: {describeError error}"

/-- Require an `infoConsumer` result to be `.ok`. -/
private def infoConsumerOk (client : AdminClient) (label consumer : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.infoConsumer client streamName consumer with
  | .ok info => pure info
  | .error error =>
    throw s!"{label}: expected .ok info, observed error: {describeError error}"

/-- Require a pause response result to be `.ok`. -/
private def expectPauseResponse (label : String)
    (result : Except (Nats.JetStream.Admin.Client.Error TransportError)
      Api.Consumer.PauseResponse) :
    ExceptT String IO Api.Consumer.PauseResponse := do
  match result with
  | .ok response => pure response
  | .error error =>
    throw s!"{label}: expected .ok response, observed error: {describeError error}"

/-- Check one administration error outcome is the stated typed API error. -/
private def checkApiError (label : String)
    (error : Nats.JetStream.Admin.Client.Error TransportError)
    (expectedCode : Int) (expectedErrCode : UInt16)
    (expectedDescription : String) : ExceptT String IO Unit := do
  match error with
  | .apiError apiError =>
    checkEq s!"{label} error code" expectedCode apiError.code
    checkEq s!"{label} error err_code" (some expectedErrCode) apiError.err_code
    checkEq s!"{label} error description" (some expectedDescription)
      apiError.description
  | other =>
    throw s!"{label}: expected .error (.apiError {expectedCode}/{expectedErrCode} \
      {repr expectedDescription}), observed error: {describeError other}"

/-- Run one consumer create refusal control and bind its typed API error. -/
private def checkCreateRefusal (client : AdminClient) (label consumer : String)
    (configJson : String) (expectedCode : Int) (expectedErrCode : UInt16)
    (expectedDescription : String) : ExceptT String IO Unit := do
  let config ← decodeConfigLive s!"{label} fixture" configJson
  match ← Nats.JetStream.Admin.Client.createConsumer client streamName consumer config with
  | .ok info =>
    throw s!"{label}: expected .error (.apiError {expectedCode}/{expectedErrCode} \
      {repr expectedDescription}), observed .ok create of {repr info.name}"
  | .error error =>
    checkApiError label error expectedCode expectedErrCode expectedDescription

/-- Parse `info.config` through the public config JSON boundary and require
the named member to equal the given literal JSON. -/
private def checkInfoConfigMember (label : String) (info : Api.Consumer.ConsumerInfo)
    (key expectedText : String) : ExceptT String IO Unit := do
  let observed ← encodeConfigLive s!"{label} info config" info.config
  let expected ← parseJsonLive s!"{label} expected member" expectedText
  checkJsonMemberLive s!"{label} info config" observed key expected

/-- Require `info.config` to omit the named member. -/
private def checkInfoConfigAbsent (label : String) (info : Api.Consumer.ConsumerInfo)
    (key : String) : ExceptT String IO Unit := do
  let observed ← encodeConfigLive s!"{label} info config" info.config
  checkAbsentLive s!"{label} info config" observed key

/-- Require `info.pause_remaining` to be some positive nanoseconds. -/
private def checkPositiveRemaining (label : String) (remaining : Option Nat) :
    ExceptT String IO Unit := do
  match remaining with
  | some ns =>
    if ns > 0 then
      pure ()
    else
      throw s!"{label}: expected some positive nanoseconds, observed some {ns}"
  | none =>
    throw s!"{label}: expected some positive nanoseconds, observed none"

/-- The live scenario: create the stream and the three success consumers,
observe their typed info state and parsed configs, pause and resume the plain
consumer, and check the four typed broker refusal controls beside the
same-run success controls. -/
private def live (client : AdminClient) : ExceptT String IO Unit := do
  -- Fixture setup: stream AD15_STREAM.
  let streamConfig ←
    match StreamConfig.ofJsonString? streamConfigJson with
    | .ok config => pure config
    | .error message =>
      throw s!"the AD15 stream fixture: expected decode, observed refusal: {message}"
  let createdStream ← createStreamOk client "the AD15 stream create" streamConfig
  checkEq "the AD15 stream create response name" streamName createdStream.config.name

  -- AD15_PIN: created with pause_until and pinned_client priority config.
  let pinnedConfig ← decodeConfigLive "the AD15_PIN fixture" pinnedConfigJson
  let pinnedCreated ← createConsumerOk client "the AD15_PIN create" "AD15_PIN"
    pinnedConfig
  checkEq "the AD15_PIN create response name" "AD15_PIN" pinnedCreated.name
  let pinnedInfo ← infoConsumerOk client "the AD15_PIN info" "AD15_PIN"
  checkEq "the AD15_PIN info paused" true pinnedInfo.paused
  checkPositiveRemaining "the AD15_PIN info pause_remaining"
    pinnedInfo.pause_remaining
  checkInfoConfigMember "the AD15_PIN" pinnedInfo "pause_until"
    ("\"" ++ pauseUntil ++ "\"")
  checkInfoConfigMember "the AD15_PIN" pinnedInfo "priority_groups"
    "[\"workers\"]"
  checkInfoConfigMember "the AD15_PIN" pinnedInfo "priority_policy"
    "\"pinned_client\""
  checkInfoConfigMember "the AD15_PIN" pinnedInfo "priority_timeout"
    "120000000000"

  -- AD15_OVER: overflow policy with no priority_timeout member.
  let overflowConfig ← decodeConfigLive "the AD15_OVER fixture" overflowConfigJson
  let overflowCreated ← createConsumerOk client "the AD15_OVER create"
    "AD15_OVER" overflowConfig
  checkEq "the AD15_OVER create response name" "AD15_OVER" overflowCreated.name
  let overflowInfo ← infoConsumerOk client "the AD15_OVER info" "AD15_OVER"
  checkInfoConfigMember "the AD15_OVER" overflowInfo "priority_groups"
    "[\"overflow-group\"]"
  checkInfoConfigMember "the AD15_OVER" overflowInfo "priority_policy"
    "\"overflow\""
  checkInfoConfigAbsent "the AD15_OVER" overflowInfo "priority_timeout"

  -- AD15_PLAIN: ordinary pull consumer paused with pauseConsumer, then
  -- resumed with resumeConsumer.
  let plainConfig ← decodeConfigLive "the AD15_PLAIN fixture" plainConfigJson
  let plainCreated ← createConsumerOk client "the AD15_PLAIN create" "AD15_PLAIN"
    plainConfig
  checkEq "the AD15_PLAIN create response name" "AD15_PLAIN" plainCreated.name

  let pauseResponse ← expectPauseResponse "the AD15_PLAIN pause" (←
    Nats.JetStream.Admin.Client.pauseConsumer client streamName "AD15_PLAIN"
      pauseUntil)
  checkEq "the AD15_PLAIN pause paused" true pauseResponse.paused
  checkEq "the AD15_PLAIN pause pause_until" pauseUntil pauseResponse.pause_until
  let pausedInfo ← infoConsumerOk client "the AD15_PLAIN paused info" "AD15_PLAIN"
  checkEq "the AD15_PLAIN paused info paused" true pausedInfo.paused
  checkInfoConfigMember "the AD15_PLAIN paused" pausedInfo "pause_until"
    ("\"" ++ pauseUntil ++ "\"")

  let resumeResponse ← expectPauseResponse "the AD15_PLAIN resume" (←
    Nats.JetStream.Admin.Client.resumeConsumer client streamName "AD15_PLAIN")
  checkEq "the AD15_PLAIN resume paused" false resumeResponse.paused
  let resumedInfo ← infoConsumerOk client "the AD15_PLAIN resumed info" "AD15_PLAIN"
  checkEq "the AD15_PLAIN resumed info paused" false resumedInfo.paused
  checkEq "the AD15_PLAIN resumed info pause_remaining" (none : Option Nat)
    resumedInfo.pause_remaining
  checkInfoConfigAbsent "the AD15_PLAIN resumed" resumedInfo "pause_until"

  -- Typed broker refusal controls, each beside the same-run success controls
  -- above.
  checkCreateRefusal client "the AD15_NONE refusal" "AD15_NONE" noneConfigJson
    400 10196 "consumer can not have priority groups when policy is none"
  checkCreateRefusal client "the AD15_PUSH refusal" "AD15_PUSH" pushConfigJson
    400 10178 "priority groups can not be used with push consumers"
  checkCreateRefusal client "the AD15_GROUP refusal" "AD15_GROUP" groupConfigJson
    400 10162
    "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters"
  checkCreateRefusal client "the AD15_NOGROUP refusal" "AD15_NOGROUP"
    noGroupConfigJson 400 10159
    "Setting PriorityPolicy requires at least one PriorityGroup to be set"

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_ADMIN_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_ADMIN_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_ADMIN_PORT")

/-- Run the pure config round-trip assertions first, then the live scenario,
and return the process status.  A connection or setup failure is its own
error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  match pureChecks with
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1
  | .ok () =>
    let port ← brokerPort args
    match ← JetStreamAdmin.withClient port (fun tcp =>
        live (JetStreamAdmin.client tcp)) with
    | .ok () =>
      IO.println s!"PASS  {checkName}"
      return 0
    | .error message =>
      IO.println s!"FAIL  {checkName}\n      {message}"
      return 1

end JetStreamAdminAD15Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD15Contract.run args)
