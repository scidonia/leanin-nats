/-
  AD5: consumer configuration breadth round-trips through the public config
  JSON and through the administration client on the loopback broker.

  Actor: a Lean application using the public `Nats.JetStream.ConsumerConfig`
  JSON surface (`ofJsonString?`, `Lean.toJson`) and the public
  `Nats.JetStream.Admin.Client` through this driver.
  Boundary: the public config JSON decode/encode, and the public
  `createConsumer` and `infoConsumer` operations over the loopback JetStream
  broker (with the prerequisite stream created through `createStream`).  The
  broker's own answer to the leaf `CONSUMER.INFO` request, read through
  `Api.Consumer.InfoRequest` on the same loopback connection, is the state
  observer.
  Given: a server-shaped config JSON carrying every modeled #61 member and the
  existing controls; a server-shaped config for each new policy spelling; the
  server's `undefined` compatibility spelling as a refusal control; a default
  config; and a fresh broker where three consumers are created on `AD5_STREAM`
  through the public client.
  When: one config round-trip invocation decodes and re-encodes the JSON
  documents, and then one live invocation creates the three consumers through
  `createConsumer` and reads each through the leaf observer and
  `infoConsumer`.
  Then: the re-encoded JSON binds every modeled #61 member and every control
  to its parsed input value, emits nonempty arrays and omits empty arrays and
  absent optionals, writes `flow_control` as a boolean, re-encodes the
  `flow_control` and `last_per_subject` policy spellings with the policy
  defaults, refuses `undefined`, and encodes a default config with
  `flow_control: false` and the empty/absent members omitted.  On the broker
  both observers report the #61 members each consumer exists to exercise and
  their controls, bound to the submitted values.  The driver names no new Lean
  config field and inspects the widened members through the public config JSON
  boundary, so it compiles against the pre-change API and fails at its own
  assertion when the JSON round trip drops or refuses a member.  A failed
  relation prints one `FAIL` line with the expected and observed values and
  exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client

open Lean
open Nats.JetStream

namespace JetStreamAdminAD5Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: consumer configuration members round-trip through the public config JSON and the administration client"

/-- A server-shaped config carrying every modeled #61 member alongside the
existing controls. -/
private def fullConfigJson : String :=
  "{\"name\":\"AD5_FULL\"," ++
  "\"durable_name\":\"AD5_FULL\"," ++
  "\"ack_policy\":\"explicit\"," ++
  "\"deliver_policy\":\"all\"," ++
  "\"replay_policy\":\"instant\"," ++
  "\"max_ack_pending\":10," ++
  "\"backoff\":[1000000000,2000000000]," ++
  "\"filter_subjects\":[\"ad5.orders.created\",\"ad5.orders.updated\"]," ++
  "\"max_batch\":50," ++
  "\"flow_control\":true," ++
  "\"idle_heartbeat\":1000000000}"

/-- A minimal config carrying the `flow_control` acknowledgement policy
spelling; the expected re-encoding carries the server's default policy
spellings and the always-written `flow_control` flag. -/
private def flowControlPolicyJson : String :=
  "{\"name\":\"AD5_FC_POLICY\",\"ack_policy\":\"flow_control\"}"

/-- The expected re-encoding of the `flow_control` policy config. -/
private def flowControlPolicyExpectedJson : String :=
  "{\"name\":\"AD5_FC_POLICY\",\"ack_policy\":\"flow_control\"," ++
  "\"deliver_policy\":\"all\",\"replay_policy\":\"instant\",\"flow_control\":false}"

/-- A minimal config carrying the `last_per_subject` delivery policy spelling;
the expected re-encoding carries the default policy spellings and the
always-written `flow_control` flag. -/
private def lastPerSubjectPolicyJson : String :=
  "{\"name\":\"AD5_LPS_POLICY\",\"deliver_policy\":\"last_per_subject\"}"

/-- The expected re-encoding of the `last_per_subject` policy config. -/
private def lastPerSubjectPolicyExpectedJson : String :=
  "{\"name\":\"AD5_LPS_POLICY\",\"ack_policy\":\"none\"," ++
  "\"deliver_policy\":\"last_per_subject\",\"replay_policy\":\"instant\"," ++
  "\"flow_control\":false}"

/-- The server's compatibility `undefined` spelling, which stays refused. -/
private def undefinedPolicyJson : String :=
  "{\"name\":\"AD5_UNDEFINED\",\"deliver_policy\":\"undefined\"}"

/-- A default consumer config with only a name control. -/
private def defaultConfigJson : String := "{\"name\":\"AD5_DEFAULT\"}"

/-- The expected re-encoding of a default consumer config: the policy defaults
and the always-written `flow_control: false`. -/
private def defaultExpectedJson : String :=
  "{\"name\":\"AD5_DEFAULT\",\"ack_policy\":\"none\",\"deliver_policy\":\"all\"," ++
  "\"replay_policy\":\"instant\",\"flow_control\":false}"

/-- The live fixture's prerequisite stream: `AD5_STREAM` over `ad5.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD5_STREAM\",\"subjects\":[\"ad5.>\"]}"

/-- The pull fixture with multiple filter subjects, a backoff schedule and a
batch limit. -/
private def multiConfigJson : String :=
  "{\"name\":\"AD5_MULTI\",\"durable_name\":\"AD5_MULTI\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"replay_policy\":\"instant\"," ++
  "\"filter_subjects\":[\"ad5.orders.created\",\"ad5.orders.updated\"]," ++
  "\"backoff\":[1000000000,2000000000],\"max_batch\":50}"

/-- The pull fixture with `last_per_subject` delivery and its required filter. -/
private def lastConfigJson : String :=
  "{\"name\":\"AD5_LAST\",\"durable_name\":\"AD5_LAST\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"last_per_subject\"," ++
  "\"replay_policy\":\"instant\",\"filter_subject\":\"ad5.keep.>\"}"

/-- The push fixture carrying the flow-control acknowledgement policy, the
flow-control boolean, a one-second idle heartbeat, a positive
`max_ack_pending`, the deliver subject and a filter subject.  The deliver
subject is outside the stream's `ad5.>` subjects because the server refuses a
deliver subject that matches the stream (`consumer deliver subject forms a
cycle`). -/
private def flowConfigJson : String :=
  "{\"name\":\"AD5_FLOW\",\"durable_name\":\"AD5_FLOW\"," ++
  "\"ack_policy\":\"flow_control\",\"deliver_policy\":\"all\"," ++
  "\"replay_policy\":\"instant\",\"filter_subject\":\"ad5.fc.>\"," ++
  "\"deliver_subject\":\"deliver.ad5.fc\"," ++
  "\"flow_control\":true,\"idle_heartbeat\":1000000000," ++
  "\"max_ack_pending\":10}"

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

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Parse a fixture JSON document; a malformed fixture is a scaffolding
failure rather than a scenario assertion. -/
private def parseFixture (label text : String) : ExceptT String IO Json := do
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: fixture JSON did not parse: {message}"

/-- Decode a fixture through the public consumer config JSON boundary; a
refusal is the scenario's own assertion that the config decodes. -/
private def decodeConsumerConfig (label text : String) : ExceptT String IO ConsumerConfig := do
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Decode a fixture through the public stream config JSON boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Re-encode a consumer config through the public `ToJson` instance and parse
the emitted text back, so every check reads the JSON the encoder actually
wrote. -/
private def encodeConsumerConfig (label : String) (config : ConsumerConfig) :
    ExceptT String IO Json := do
  let text := (Lean.toJson config).compress
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: re-encoded consumer config did not parse: {message}"

/-- Bind an observed JSON member to the exact parsed fixture value (or fail
naming the member and printing the observed re-encoded config). -/
private def checkConfigMember (label : String) (fixture : Json) (observed : Json)
    (key : String) : ExceptT String IO Unit := do
  let expected ←
    match fixture.getObjVal? key with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member {key}"
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- Require that an observed JSON member is absent (an omitted optional or an
omitted empty array). -/
private def checkAbsent (label : String) (observed : Json) (key : String) :
    ExceptT String IO Unit := do
  match observed.getObjVal? key with
  | .error _ => pure ()
  | .ok value =>
    throw s!"{label} member {key}: expected absent, observed {value.compress} in {observed.compress}"

/-- Require that an observed JSON member is a JSON boolean (with its exact
value already bound by a member check). -/
private def checkBooleanMember (label : String) (observed : Json) (key : String) :
    ExceptT String IO Unit := do
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected a boolean, observed absent in {observed.compress}"
  | .ok value =>
    match value.getBool? with
    | .ok _ => pure ()
    | .error _ =>
      throw s!"{label} member {key}: expected a boolean, observed {value.compress} in {observed.compress}"

/-- Check the re-encoded config against the expected JSON's members. -/
private def checkExpectedMembers (label : String) (expectedJson observedJson : Json)
    (keys : List String) : ExceptT String IO Unit := do
  for key in keys do
    checkConfigMember label expectedJson observedJson key

/-- Check a config re-encoding against an expected fixture's members, and
require its `flow_control` member to be written as a boolean. -/
private def checkPolicyEncoding (label inputJson expectedJsonText : String)
    (keys : List String) : ExceptT String IO Unit := do
  let expected ← parseFixture label expectedJsonText
  let config ← decodeConsumerConfig label inputJson
  let observed ← encodeConsumerConfig label config
  checkExpectedMembers label expected observed keys
  checkBooleanMember label observed "flow_control"

/-- The no-broker config breadth assertion: the full #61 config round trip,
the new policy spellings with their defaults, the `undefined` refusal control,
and the default-config omission rule. -/
private def checkConfigBreadth : ExceptT String IO Unit := do
  -- The full round trip: the existing controls first, then every modeled #61
  -- member, each bound to its exact parsed input value.
  let fullFixture ← parseFixture "the #61 config fixture" fullConfigJson
  let fullConfig ← decodeConsumerConfig "the #61 config fixture" fullConfigJson
  let fullObserved ← encodeConsumerConfig "the #61 config round trip" fullConfig
  for key in ["name", "durable_name", "ack_policy", "deliver_policy",
      "replay_policy", "max_ack_pending"] do
    checkConfigMember "the #61 config round trip" fullFixture fullObserved key
  for key in ["opt_start_seq", "opt_start_time", "ack_wait", "max_deliver",
      "filter_subject", "deliver_subject", "deliver_group", "max_waiting"] do
    checkAbsent "the #61 config round trip" fullObserved key
  for key in ["backoff", "filter_subjects", "max_batch", "flow_control",
      "idle_heartbeat"] do
    checkConfigMember "the #61 config round trip" fullFixture fullObserved key
  checkBooleanMember "the #61 config round trip" fullObserved "flow_control"

  -- The `flow_control` acknowledgement policy spelling decodes and re-encodes
  -- with the default policies and the always-written `flow_control` flag.
  checkPolicyEncoding "the flow_control policy config" flowControlPolicyJson
    flowControlPolicyExpectedJson
    ["name", "ack_policy", "deliver_policy", "replay_policy", "flow_control"]

  -- The `last_per_subject` delivery policy spelling decodes and re-encodes
  -- with the default policies and the always-written `flow_control` flag.
  checkPolicyEncoding "the last_per_subject policy config" lastPerSubjectPolicyJson
    lastPerSubjectPolicyExpectedJson
    ["name", "ack_policy", "deliver_policy", "replay_policy", "flow_control"]

  -- The server's `undefined` compatibility spelling remains refused.
  match ConsumerConfig.ofJsonString? undefinedPolicyJson with
  | .error _ => pure ()
  | .ok config =>
    throw s!"the undefined delivery policy config: expected refusal, observed decode: {(Lean.toJson config).compress}"

  -- A default consumer config writes `flow_control: false` and omits empty
  -- arrays and absent optionals.
  let defaultExpected ← parseFixture "the default config expectation" defaultExpectedJson
  let defaultConfig ← decodeConsumerConfig "the default config fixture" defaultConfigJson
  let defaultObserved ← encodeConsumerConfig "the default config" defaultConfig
  checkExpectedMembers "the default config" defaultExpected defaultObserved
    ["name", "ack_policy", "deliver_policy", "replay_policy", "flow_control"]
  checkBooleanMember "the default config" defaultObserved "flow_control"
  for key in ["backoff", "filter_subjects", "max_batch", "idle_heartbeat"] do
    checkAbsent "the default config" defaultObserved key

/-- Ask the broker for `stream`/`consumer` through the leaf `CONSUMER.INFO`
request, the state observer on the same loopback connection. -/
private def observeConsumer (tcp : TransportBridge.Client) (stream consumer : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  let request ←
    match Api.Consumer.InfoRequest.make? stream consumer with
    | .error message =>
      throw s!"the broker consumer info request for {repr stream}/{repr consumer} was refused: {message}"
    | .ok request => pure request
  let message ←
    match ← TransportBridge.Client.request tcp request.subject
        (Api.Consumer.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      throw s!"the broker consumer info request for {repr stream}/{repr consumer} failed: {repr error}"
    | .ok (.error error) =>
      throw s!"the broker consumer info request for {repr stream}/{repr consumer} settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      throw s!"the broker consumer info reply for {repr stream}/{repr consumer} is not UTF-8 text: {message.payload.size} bytes"
    | some text => pure text
  match Api.Consumer.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"the broker consumer info reply for {repr stream}/{repr consumer} did not decode: {message}"
  | .ok (.error apiError) =>
    throw s!"the broker consumer info request for {repr stream}/{repr consumer} was refused: {repr apiError}"
  | .ok (.ok response) => pure response

/-- Create a stream through the public administration client. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Create a consumer through the public administration client. -/
private def createConsumer (client : AdminClient) (label stream consumer : String)
    (config : ConsumerConfig) : ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.createConsumer client stream consumer config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer create failed: {describeError error}"

/-- Inspect a consumer through the public administration client. -/
private def infoConsumer (client : AdminClient) (label stream consumer : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.infoConsumer client stream consumer with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer info failed: {describeError error}"

/-- Bind one observed consumer config's submitted members to their exact parsed
fixture values.  The server derives and defaults other config members (such as
`ack_wait` from `backoff[0]`) and may annotate its object, so only the #61
members this consumer exercises and their controls are asserted; re-encoding
through the public config drops any unmodeled server-added member. -/
private def checkObservedConfig (label : String) (fixture : Json)
    (observed : ConsumerConfig) (keys : List String) : ExceptT String IO Unit := do
  let observedJson ← encodeConsumerConfig label observed
  for key in keys do
    checkConfigMember label fixture observedJson key

/-- The live round trip: create one consumer from JSON through the public
client and check its config through the leaf `CONSUMER.INFO` observer and
through `infoConsumer`. -/
private def liveConsumer (client : AdminClient) (tcp : TransportBridge.Client)
    (stream label configJson : String) (keys : List String) :
    ExceptT String IO Unit := do
  let fixture ← parseFixture s!"{label} fixture" configJson
  let config ← decodeConsumerConfig s!"{label} fixture" configJson
  let consumer ←
    match config.name with
    | some name => pure name
    | none => throw s!"{label} fixture has no name"
  let created ← createConsumer client label stream consumer config
  checkEq s!"{label} create response name" consumer created.name
  let observed ← observeConsumer tcp stream consumer
  checkObservedConfig s!"{label} broker config" fixture observed.config keys
  let info ← infoConsumer client label stream consumer
  checkObservedConfig s!"{label} info config" fixture info.config keys

/-- The live round trip: create the stream and the three consumers through the
public client, and check each consumer through both observers. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let streamConfig ← decodeStreamConfig "the AD5 stream fixture" streamConfigJson
  let streamCreate ← createStream client "the AD5 stream create" streamConfig
  checkEq "the AD5 stream create response name" streamConfig.name streamCreate.config.name

  liveConsumer client tcp streamConfig.name "the AD5_MULTI consumer" multiConfigJson
    ["name", "durable_name", "ack_policy", "deliver_policy", "replay_policy",
     "backoff", "filter_subjects", "max_batch"]

  liveConsumer client tcp streamConfig.name "the AD5_LAST consumer" lastConfigJson
    ["name", "durable_name", "ack_policy", "deliver_policy", "filter_subject"]

  liveConsumer client tcp streamConfig.name "the AD5_FLOW consumer" flowConfigJson
    ["name", "durable_name", "ack_policy", "deliver_policy", "replay_policy",
     "filter_subject", "deliver_subject", "flow_control", "idle_heartbeat",
     "max_ack_pending"]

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

/-- Run the config breadth assertion first, then the live round trip, and
return the process status.  A connection or setup failure is its own error,
not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  match ← checkConfigBreadth with
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1
  | .ok () =>
    let port ← brokerPort args
    match ← JetStreamAdmin.withClient port (fun tcp =>
        live (JetStreamAdmin.client tcp) tcp) with
    | .ok () =>
      IO.println s!"PASS  {checkName}"
      return 0
    | .error message =>
      IO.println s!"FAIL  {checkName}\n      {message}"
      return 1

end JetStreamAdminAD5Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD5Contract.run args)
