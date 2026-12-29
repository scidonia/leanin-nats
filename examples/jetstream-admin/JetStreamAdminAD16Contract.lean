/-
  AD16: the typed consumer priority-group info state
  (`ConsumerInfo.priority_groups` / `PriorityGroupState`) decodes a
  server-shaped `CONSUMER.INFO` response and round-trips through the public
  administration client on a loopback broker.

  Actor: a Lean application using the public `Nats.JetStream.Api.Consumer`
  typed surface (`PriorityGroupState`, `ConsumerInfo`, `ConsumerInfo.ofJson?`,
  `InfoResult.ofJsonString?`) and the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `createConsumer`,
  `infoConsumer`) through this driver.
  Boundary: the typed `ConsumerInfo` decoder in
  `Nats/JetStream/Api/Consumer.lean` driven with literal server-shaped
  `CONSUMER.INFO` JSON, and the live `Nats.JetStream.Admin.Client.infoConsumer`
  exchange over the broker's `$JS.API.CONSUMER.INFO.AD16_STREAM.AD16_CONSUMER`
  reached through the example's LeanIn host (`JetStreamAdmin.withClient` /
  `JetStreamAdmin.client` in `examples/jetstream-admin/JetStreamAdminSupport.lean`);
  `createStream` and `createConsumer` are fixture setup only. The state
  observer is the typed `info.priority_groups` value on the returned
  `ConsumerInfo`. No fake broker, no external network, no wall-clock
  assertion: the unpinned group's zero-time `pinned_ts` is the fixed server
  serialization `"0001-01-01T00:00:00Z"`.
  Given: a server-shaped `consumer_info_response` carrying
  `priority_groups:[{"group":"g1","pinned_ts":"0001-01-01T00:00:00Z"},
  {"group":"g2","pinned_client_id":"client-9","pinned_ts":"2026-11-29T13:00:02Z"},
  {"group":"g3"}]` and `paused:true`/`pause_remaining:5000000000`; an absent
  `priority_groups` response and a present empty `[]` response; wrong-typed and
  malformed `priority_groups` forms; an isolated loopback broker; stream
  `AD16_STREAM` over `subjects:["ad16.>"]`; and consumer `AD16_CONSUMER`
  created from config JSON carrying `priority_groups:["AD16_GROUP"]` and
  `priority_policy:"overflow"`.
  When: one pure invocation decodes the literal `CONSUMER.INFO` JSON through
  `InfoResult.ofJsonString?` / `ConsumerInfo.ofJson?` and inspects
  `priority_groups` and the preserved fields; then one live invocation creates
  the stream and consumer through the public client and reads the consumer
  through `Admin.Client.infoConsumer`.
  Then: the three-entry response decodes to the exact `Array
  PriorityGroupState` with `g1` having `pinned_client_id == none` and `pinned_ts
  == some "0001-01-01T00:00:00Z"`, `g2` having `pinned_client_id == some
  "client-9"` and `pinned_ts == some "2026-11-29T13:00:02Z"`, and `g3` having
  `pinned_client_id == none` and `pinned_ts == none`, while the existing
  `ConsumerInfo` fields (`stream_name`, `name`, `ts`, `num_pending`, `paused`,
  `pause_remaining`) bind unchanged; an absent `priority_groups` member decodes
  to `#[]` and a present `[]` decodes to `#[]`; the wrong-typed or malformed
  forms (`null`, non-array, non-object element, missing or non-string `group`,
  non-string or `null` `pinned_client_id`/`pinned_ts`) are refused as decoder
  errors beside a valid counterpart accepted by the same decoder in the same
  run; and a same-run detector control decodes known-present fields
  (`paused:true`, `pause_remaining:5000000000`). Live, `infoConsumer` returns
  `.ok info` whose `info.priority_groups` is exactly `#[{ group :=
  "AD16_GROUP", pinned_client_id := none, pinned_ts := some
  "0001-01-01T00:00:00Z" }]`, with `info.paused == false` and
  `info.pause_remaining == none`. A failed relation prints one `FAIL` line
  with expected and observed values and exits 1; a passing run prints one
  `PASS` line and exits 0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream

open Lean
open Nats.JetStream

namespace JetStreamAdminAD16Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: typed consumer priority-group info state decodes and round-trips through the administration client"

/-- The live fixture's stream: `AD16_STREAM` over `ad16.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD16_STREAM\",\"subjects\":[\"ad16.>\"]}"

/-- The live fixture's consumer carrying one priority group and the overflow
policy, with no `deliver_subject`. -/
private def consumerConfigJson : String :=
  "{\"name\":\"AD16_CONSUMER\",\"durable_name\":\"AD16_CONSUMER\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_groups\":[\"AD16_GROUP\"],\"priority_policy\":\"overflow\"}"

/-- The stream the fixture creates. -/
private def streamName : String := "AD16_STREAM"

/-- The consumer the fixture creates and inspects. -/
private def consumerName : String := "AD16_CONSUMER"

/-- The live priority group the server reports for the unpinned consumer. -/
private def liveGroup : String := "AD16_GROUP"

/-- The server's zero-time serialization reported for an unpinned group. -/
private def zeroTime : String := "0001-01-01T00:00:00Z"

/-- A server-shaped `consumer_info_response` carrying the given optional
`priority_groups` member text. -/
private def infoResponseJson (priorityGroupsMember : String) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
  "\"stream_name\":\"AD16_STREAM\",\"name\":\"AD16_CONSUMER\"," ++
  "\"created\":\"2026-11-29T13:00:00Z\"," ++
  "\"config\":{\"name\":\"AD16_CONSUMER\",\"durable_name\":\"AD16_CONSUMER\"," ++
  "\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"," ++
  "\"priority_groups\":[\"AD16_GROUP\"],\"priority_policy\":\"overflow\"}," ++
  "\"delivered\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
  "\"ack_floor\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
  "\"num_ack_pending\":0,\"num_redelivered\":0,\"num_waiting\":0,\"num_pending\":0," ++
  "\"ts\":\"2026-11-29T13:00:01Z\"," ++
  "\"paused\":true,\"pause_remaining\":5000000000" ++
  priorityGroupsMember ++ "}"

/-- The valid paired counterpart used beside each refusal: one group with a
pinned client and a pin timestamp. -/
private def validPairMember : String :=
  ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_client_id\":\"client-9\"," ++
  "\"pinned_ts\":\"2026-11-29T13:00:02Z\"}]"

/-- The typed value the valid paired counterpart decodes to. -/
private def validPairExpected : Array Api.Consumer.PriorityGroupState :=
  #[{ group := "g1", pinned_client_id := some "client-9",
      pinned_ts := some "2026-11-29T13:00:02Z" }]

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

/-- Decode a literal `CONSUMER.INFO` response through the public typed decoder
and require it to succeed with `ConsumerInfo`. -/
private def decodeInfo (label text : String) :
    Except String Api.Consumer.ConsumerInfo := do
  match Api.Consumer.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"{label}: expected the consumer info JSON to decode, observed refusal: {message}"
  | .ok (.error apiError) =>
    throw s!"{label}: expected a success info response, observed API error: {repr apiError}"
  | .ok (.ok info) => pure info

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEqIn {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Require one wrong-typed or malformed `priority_groups` member to be
refused by the decoder, beside a valid counterpart accepted by the same
decoder in the same run. -/
private def checkRefusedBesideAccepted (label invalidMember : String) :
    Except String Unit := do
  let invalidJson := infoResponseJson invalidMember
  let invalidResult := Api.Consumer.InfoResult.ofJsonString? invalidJson
  match invalidResult with
  | .error _ => pure ()
  | .ok (.error apiError) =>
    throw s!"{label}: expected a decoder refusal, observed API error: {repr apiError}"
  | .ok (.ok info) =>
    throw s!"{label}: expected a decoder refusal, observed decoded priority_groups: \
      {repr info.priority_groups}"
  let validInfo ← decodeInfo s!"{label} accepted counterpart"
    (infoResponseJson validPairMember)
  checkEqIn s!"{label} accepted counterpart priority_groups"
    validPairExpected validInfo.priority_groups

/-- The pure typed decode assertions: the three-entry state, absent and empty
normalization, the wrong-typed/malformed refusals beside valid counterparts,
and the same-run detector control. -/
private def pureChecks : Except String Unit := do
  -- Same-run detector control: a server-shaped response with known-present
  -- pause fields decodes through the same decoder path.
  let detectorInfo ← decodeInfo "the AD16 detector control"
    (infoResponseJson ",\"priority_groups\":[]")
  checkEqIn "the AD16 detector control stream_name" streamName
    detectorInfo.stream_name
  checkEqIn "the AD16 detector control name" consumerName detectorInfo.name
  checkEqIn "the AD16 detector control paused" true detectorInfo.paused
  checkEqIn "the AD16 detector control pause_remaining"
    (some 5000000000) detectorInfo.pause_remaining
  checkEqIn "the AD16 detector control present empty priority_groups"
    (#[] : Array Api.Consumer.PriorityGroupState) detectorInfo.priority_groups
  let detectorReport := "same-run detector control passed: true"

  let assertions : Except String Unit := do
    -- The server-shaped three-entry priority-group state binds exactly.
    let mainInfo ← decodeInfo "the AD16 three-entry response"
      (infoResponseJson
        ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_ts\":\"0001-01-01T00:00:00Z\"},{\"group\":\"g2\",\"pinned_client_id\":\"client-9\",\"pinned_ts\":\"2026-11-29T13:00:02Z\"},{\"group\":\"g3\"}]")
    let expected : Array Api.Consumer.PriorityGroupState :=
      #[{ group := "g1", pinned_client_id := none,
          pinned_ts := some "0001-01-01T00:00:00Z" },
        { group := "g2", pinned_client_id := some "client-9",
          pinned_ts := some "2026-11-29T13:00:02Z" },
        { group := "g3", pinned_client_id := none, pinned_ts := none }]
    checkEqIn "the AD16 three-entry response priority_groups" expected
      mainInfo.priority_groups
    checkEqIn "the AD16 three-entry response stream_name" streamName
      mainInfo.stream_name
    checkEqIn "the AD16 three-entry response name" consumerName mainInfo.name
    checkEqIn "the AD16 three-entry response ts"
      "2026-11-29T13:00:01Z" mainInfo.ts
    checkEqIn "the AD16 three-entry response num_pending" 0 mainInfo.num_pending
    checkEqIn "the AD16 three-entry response paused" true mainInfo.paused
    checkEqIn "the AD16 three-entry response pause_remaining"
      (some 5000000000) mainInfo.pause_remaining

    -- Absent priority_groups decodes to the empty array.
    let absentInfo ← decodeInfo "the AD16 absent priority_groups response"
      (infoResponseJson "")
    checkEqIn "the AD16 absent priority_groups response"
      (#[] : Array Api.Consumer.PriorityGroupState) absentInfo.priority_groups

    -- Wrong-typed and malformed priority_groups forms are refused beside a
    -- valid counterpart accepted by the same decoder in the same run.
    for (label, member) in [
        ("the AD16 null priority_groups refusal",
          ",\"priority_groups\":null"),
        ("the AD16 string priority_groups refusal",
          ",\"priority_groups\":\"workers\""),
        ("the AD16 number priority_groups refusal",
          ",\"priority_groups\":42"),
        ("the AD16 non-object element refusal",
          ",\"priority_groups\":[1]"),
        ("the AD16 missing group refusal",
          ",\"priority_groups\":[{}]"),
        ("the AD16 non-string group refusal",
          ",\"priority_groups\":[{\"group\":1}]"),
        ("the AD16 non-string pinned_client_id refusal",
          ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_client_id\":1}]"),
        ("the AD16 null pinned_client_id refusal",
          ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_client_id\":null}]"),
        ("the AD16 non-string pinned_ts refusal",
          ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_ts\":1}]"),
        ("the AD16 null pinned_ts refusal",
          ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_ts\":null}]")] do
      checkRefusedBesideAccepted label member
  match assertions with
  | .ok () => pure ()
  | .error message => throw s!"{message}; {detectorReport}"

/-- Decode the stream config fixture through the public stream config JSON
boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Decode the consumer config fixture through the public consumer config JSON
boundary. -/
private def decodeConsumerConfig (label text : String) : ExceptT String IO ConsumerConfig := do
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Require a stream create result to be `.ok`. -/
private def createStreamOk (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Require a consumer create result to be `.ok`. -/
private def createConsumerOk (client : AdminClient) (label : String)
    (config : ConsumerConfig) : ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.createConsumer client streamName consumerName
      config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer create failed: {describeError error}"

/-- Require an `infoConsumer` result to be `.ok`. -/
private def infoConsumerOk (client : AdminClient) (label : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.infoConsumer client streamName consumerName with
  | .ok info => pure info
  | .error error =>
    throw s!"{label}: expected .ok info, observed error: {describeError error}"

/-- The live scenario: create the stream and consumer fixture, read the
consumer through `infoConsumer`, and bind the typed priority-group state. -/
private def live (client : AdminClient) : ExceptT String IO Unit := do
  let streamConfig ← decodeStreamConfig "the AD16 stream fixture" streamConfigJson
  let createdStream ← createStreamOk client "the AD16 stream create" streamConfig
  checkEq "the AD16 stream create response name" streamName createdStream.config.name

  let consumerConfig ←
    decodeConsumerConfig "the AD16 consumer fixture" consumerConfigJson
  let createdConsumer ← createConsumerOk client "the AD16 consumer create"
    consumerConfig
  checkEq "the AD16 consumer create response name" consumerName
    createdConsumer.name

  let info ← infoConsumerOk client "the AD16 consumer info"
  checkEq "the AD16 consumer info stream_name" streamName info.stream_name
  checkEq "the AD16 consumer info name" consumerName info.name
  let expectedGroups : Array Api.Consumer.PriorityGroupState :=
    #[{ group := liveGroup, pinned_client_id := none,
        pinned_ts := some zeroTime }]
  checkEq "the AD16 consumer info priority_groups" expectedGroups
    info.priority_groups
  checkEq "the AD16 consumer info paused" false info.paused
  checkEq "the AD16 consumer info pause_remaining" (none : Option Nat)
    info.pause_remaining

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

/-- Run the pure typed decode assertions first, then the live scenario, and
return the process status.  A connection or setup failure is its own error,
not an assertion. -/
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

end JetStreamAdminAD16Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD16Contract.run args)
