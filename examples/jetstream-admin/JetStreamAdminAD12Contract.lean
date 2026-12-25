/-
  AD12: pausing and resuming a durable pull consumer through the public
  administration client reports the broker's pause state, and the structured
  consumer info view carries `paused` and `pause_remaining` alongside the
  preserved structured fields.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations `pauseConsumer`, `resumeConsumer`, `infoConsumer`, `createStream`
  and `createConsumer` (with `TransportBridge.JetStream.publishWithAck` for
  the fixture messages) through this driver.
  Boundary: the public administration client operations
  `Nats.JetStream.Admin.Client.pauseConsumer`, `resumeConsumer` and
  `infoConsumer` and their single bounded `Host` exchanges over the public
  `Nats.JetStream.Api.Consumer` request/response model; the loopback
  JetStream broker's `$JS.API.CONSUMER.PAUSE.AD12_STREAM.AD12_CONSUMER` and
  `$JS.API.CONSUMER.INFO.AD12_STREAM.AD12_CONSUMER` exchanges, reached through
  the example's LeanIn host (`JetStreamAdmin.withClient` /
  `JetStreamAdmin.client` in `examples/jetstream-admin/JetStreamAdminSupport.lean`).
  `Admin.Client.infoStream` observes the stored message count;
  `createStream`, `createConsumer` and `publishWithAck` are fixture setup only.
  Given: a fresh loopback broker; the stream `AD12_STREAM` over
  `subjects: ["ad12.>"]` created through `Admin.Client.createStream`; the
  durable explicit-ack pull consumer `AD12_CONSUMER` on `AD12_STREAM` (no
  `deliver_subject`) created through `Admin.Client.createConsumer`; and three
  stored messages on `ad12.orders.created` published through
  `TransportBridge.JetStream.publishWithAck` with payloads `one`, `two`, `three`
  and message ids `ad12-1`..`ad12-3`, so `infoStream` reports three stored
  messages.
  When: one live invocation performs, in order, a pre-pause `infoConsumer`
  control; `pauseConsumer client "AD12_STREAM" "AD12_CONSUMER"
  "2099-01-01T00:00:00Z"`; `infoConsumer` while paused; `resumeConsumer client
  "AD12_STREAM" "AD12_CONSUMER"`; `infoConsumer` after resume; and a typed
  error control `pauseConsumer client "AD12_STREAM" "AD12_MISSING"
  "2099-01-01T00:00:00Z"` on the same stream beside the same-run pause/resume
  success controls.
  Then: the pre-pause `infoConsumer` is `.ok info` with `num_pending == 3`,
  `num_ack_pending == 0`, `num_redelivered == 0`, `num_waiting == 0`,
  `delivered.consumer_seq == 0`, `delivered.stream_seq == 0`,
  `ack_floor.consumer_seq == 0`, `ack_floor.stream_seq == 0`, `paused == false`,
  `pause_remaining == none` and a nonempty `ts`.  The pause call returns `.ok
  response` with `paused == true`, `pause_until == "2099-01-01T00:00:00Z"` and
  `pause_remaining = some ns` with `ns > 0`.  `infoConsumer` while paused
  returns `.ok info` with `paused == true`, `pause_remaining = some ns2` with
  `ns2 > 0` and `num_pending == 3`.  The resume call returns `.ok response`
  with `paused == false`, `pause_until == "0001-01-01T00:00:00Z"` and
  `pause_remaining == none`.  `infoConsumer` after resume returns `.ok info`
  with `paused == false`, `pause_remaining == none` and `num_pending == 3`, and
  the `infoStream` message count stays 3.  The missing-consumer pause call
  returns `.error (.apiError err)` with `err.code == 404`, `err.err_code ==
  some 10014` and `err.description == some "consumer not found"`.  A malformed
  reply, transport failure, non-answer, wrong-typed member or any other API
  error is a setup failure or failed relation, not a claim of the stated
  outcome.  A failed relation prints one `FAIL` line with expected and observed
  values and exits 1; a passing run prints one `PASS` line and exits 0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD12Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: pause and resume a consumer with structured consumer info"

/-- The live fixture's stream: `AD12_STREAM` over `ad12.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD12_STREAM\",\"subjects\":[\"ad12.>\"]}"

/-- The live fixture's consumer: a durable explicit-ack pull consumer on
`AD12_STREAM`, with no `deliver_subject`. -/
private def consumerConfigJson : String :=
  "{\"name\":\"AD12_CONSUMER\",\"durable_name\":\"AD12_CONSUMER\",\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"}"

/-- The stream the fixture creates. -/
private def streamName : String := "AD12_STREAM"

/-- The consumer the fixture creates and pauses. -/
private def consumerName : String := "AD12_CONSUMER"

/-- A consumer name absent from the stream, addressed by the error control. -/
private def missingConsumerName : String := "AD12_MISSING"

/-- The subject carrying the three stored fixture messages. -/
private def messageSubject : String := "ad12.orders.created"

/-- The fixed far-future pause deadline the driver requests. -/
private def pauseUntil : String := "2099-01-01T00:00:00Z"

/-- The fixed zero time the server serializes after a resume. -/
private def resumeUntil : String := "0001-01-01T00:00:00Z"

/-- The number of stored fixture messages. -/
private def messageCount : Nat := 3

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

/-- Fail unless `text` is nonempty. -/
private def checkNonEmpty (label : String) (text : String) :
    ExceptT String IO Unit :=
  if text.isEmpty then
    throw s!"{label}: expected a nonempty value, observed {repr text}"
  else
    pure ()

/-- Decode the stream fixture through the public stream config JSON boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Decode the consumer fixture through the public consumer config JSON
boundary. -/
private def decodeConsumerConfig (label text : String) :
    ExceptT String IO ConsumerConfig := do
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Create a stream through the public administration client. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Create a consumer through the public administration client. -/
private def createConsumer (client : AdminClient) (label : String)
    (config : ConsumerConfig) : ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.createConsumer client streamName consumerName config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer create failed: {describeError error}"

/-- Inspect a stream through the public administration client. -/
private def infoStream (client : AdminClient) (label stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream info failed: {describeError error}"

/-- Publish one message with an acknowledged publish and return the stored
stream sequence the stream's acknowledgement reports.  A non-stored outcome, a
refusal or a transport failure is a setup failure, not a scenario assertion. -/
private def publishStored (tcp : TransportBridge.Client) (label subject payload messageId : String) :
    ExceptT String IO Nat := do
  let outcome ← TransportBridge.JetStream.publishWithAck tcp subject payload.toUTF8 messageId
  match outcome with
  | .acknowledged receipt =>
    match receipt with
    | .stored stream seq =>
      if stream == streamName then
        pure seq
      else
        throw s!"{label}: expected the acknowledgement to name stream {repr streamName}, observed {repr stream}"
    | .duplicate stream seq =>
      throw s!"{label}: expected a newly stored message, observed a duplicate at {repr stream}:{seq}"
    | .refused apiError =>
      throw s!"{label}: the publish was refused: {repr apiError}"
  | .deadline => throw s!"{label}: the acknowledged publish timed out"
  | .noResponders => throw s!"{label}: the publish had no responders"
  | .closed cause =>
    throw s!"{label}: the client closed during the publish: {repr cause}"

/-- Read a consumer's description through the public administration client. -/
private def infoConsumer (client : AdminClient) (label : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.infoConsumer client streamName consumerName with
  | .ok info => pure info
  | .error error =>
    throw s!"{label}: expected .ok info, observed error: {describeError error}"

/-- Bind the fresh-consumer structured fields and pause fields of the pre-pause
`infoConsumer` control. -/
private def checkFreshConsumerInfo (label : String) (info : Api.Consumer.ConsumerInfo) :
    ExceptT String IO Unit := do
  checkEq s!"{label} num_pending" messageCount info.num_pending
  checkEq s!"{label} num_ack_pending" (0 : Int) info.num_ack_pending
  checkEq s!"{label} num_redelivered" (0 : Int) info.num_redelivered
  checkEq s!"{label} num_waiting" (0 : Int) info.num_waiting
  checkEq s!"{label} delivered.consumer_seq" (0 : Nat) info.delivered.consumer_seq
  checkEq s!"{label} delivered.stream_seq" (0 : Nat) info.delivered.stream_seq
  checkEq s!"{label} ack_floor.consumer_seq" (0 : Nat) info.ack_floor.consumer_seq
  checkEq s!"{label} ack_floor.stream_seq" (0 : Nat) info.ack_floor.stream_seq
  checkEq s!"{label} paused" false info.paused
  checkEq s!"{label} pause_remaining" (none : Option Nat) info.pause_remaining
  checkNonEmpty s!"{label} ts" info.ts

/-- Require a pause/resume response to be `.ok` and bind its fields. -/
private def checkPauseResponse (label : String) (result : Except
    (Nats.JetStream.Admin.Client.Error TransportError) Api.Consumer.PauseResponse) :
    ExceptT String IO Api.Consumer.PauseResponse :=
  match result with
  | .ok response => pure response
  | .error error =>
    throw s!"{label}: expected .ok response, observed error: {describeError error}"

/-- Require a pause response's `pause_remaining` to be a positive number of
nanoseconds, binding only positivity rather than an exact value. -/
private def checkPositiveRemaining (label : String) (remaining : Option Nat) :
    ExceptT String IO Unit :=
  match remaining with
  | some ns =>
    if ns > 0 then
      pure ()
    else
      throw s!"{label} pause_remaining: expected some positive nanoseconds, observed some {ns}"
  | none =>
    throw s!"{label} pause_remaining: expected some positive nanoseconds, observed none"

/-- Bind the paused `infoConsumer` view: paused, a positive remaining time and
the preserved pending count. -/
private def checkPausedConsumerInfo (label : String) (info : Api.Consumer.ConsumerInfo) :
    ExceptT String IO Unit := do
  checkEq s!"{label} paused" true info.paused
  checkPositiveRemaining label info.pause_remaining
  checkEq s!"{label} num_pending" messageCount info.num_pending

/-- Bind the resumed `infoConsumer` view: unpaused, no remaining time and the
preserved pending count. -/
private def checkResumedConsumerInfo (label : String) (info : Api.Consumer.ConsumerInfo) :
    ExceptT String IO Unit := do
  checkEq s!"{label} paused" false info.paused
  checkEq s!"{label} pause_remaining" (none : Option Nat) info.pause_remaining
  checkEq s!"{label} num_pending" messageCount info.num_pending

/-- Check one administration error outcome is the stated typed API error,
binding its code, `err_code` and description. -/
private def checkApiError (label : String) (error : Nats.JetStream.Admin.Client.Error TransportError)
    (expectedCode : Int) (expectedErrCode : UInt16) (expectedDescription : String) :
    ExceptT String IO Unit := do
  match error with
  | .apiError apiError =>
    checkEq s!"{label} error code" expectedCode apiError.code
    checkEq s!"{label} error err_code" (some expectedErrCode) apiError.err_code
    checkEq s!"{label} error description" (some expectedDescription) apiError.description
  | other =>
    throw s!"{label}: expected .error (.apiError {expectedCode}/{expectedErrCode} \
      {repr expectedDescription}), observed error: {describeError other}"

/-- The live scenario: create the stream and pull consumer fixture, store three
acknowledged messages, observe fresh-consumer info, pause, observe paused info,
resume, observe resumed info and the stream count, and check the typed
missing-consumer pause error. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let streamConfig ← decodeStreamConfig "the AD12 stream fixture" streamConfigJson
  let createdStream ← createStream client "the AD12 stream create" streamConfig
  checkEq "the AD12 stream create response name" streamName createdStream.config.name

  let consumerConfig ← decodeConsumerConfig "the AD12 consumer fixture" consumerConfigJson
  let createdConsumer ← createConsumer client "the AD12 consumer create" consumerConfig
  checkEq "the AD12 consumer create response name" consumerName createdConsumer.name

  -- Store the three messages and bind the stored sequences to the stream's
  -- acknowledgements.
  let firstSeq ←
    publishStored tcp "the AD12 first publish" messageSubject "one" "ad12-1"
  let secondSeq ←
    publishStored tcp "the AD12 second publish" messageSubject "two" "ad12-2"
  let thirdSeq ←
    publishStored tcp "the AD12 third publish" messageSubject "three" "ad12-3"
  if !(firstSeq < secondSeq) || !(secondSeq < thirdSeq) then
    throw s!"the AD12 stored sequence assignment did not order the three messages: \
      acknowledgements {firstSeq}, {secondSeq}, {thirdSeq}"

  -- Fixture state: the stream holds exactly the three published messages.
  let preInfo ← infoStream client "the AD12 pre-pause stream state" streamName
  checkEq "the AD12 pre-pause stream state stored message count" messageCount
    preInfo.state.messages

  -- Pre-pause control: the fresh consumer's structured fields and pause fields.
  let prePauseInfo ← infoConsumer client "the AD12 pre-pause consumer info"
  checkFreshConsumerInfo "the AD12 pre-pause consumer info" prePauseInfo

  -- Pause the consumer until the fixed far-future timestamp.
  let pauseResponse ←
    checkPauseResponse "the AD12 pause" (←
      Nats.JetStream.Admin.Client.pauseConsumer client streamName consumerName pauseUntil)
  checkEq "the AD12 pause paused" true pauseResponse.paused
  checkEq "the AD12 pause pause_until" pauseUntil pauseResponse.pause_until
  checkPositiveRemaining "the AD12 pause" pauseResponse.pause_remaining

  -- While paused, the consumer info reports the pause and preserves the
  -- pending message count.
  let pausedInfo ← infoConsumer client "the AD12 paused consumer info"
  checkPausedConsumerInfo "the AD12 paused consumer info" pausedInfo

  -- Resume the consumer.
  let resumeResponse ←
    checkPauseResponse "the AD12 resume" (←
      Nats.JetStream.Admin.Client.resumeConsumer client streamName consumerName)
  checkEq "the AD12 resume paused" false resumeResponse.paused
  checkEq "the AD12 resume pause_until" resumeUntil resumeResponse.pause_until
  checkEq "the AD12 resume pause_remaining" (none : Option Nat)
    resumeResponse.pause_remaining

  -- After resume, the info view reports no pause and the pending count stays 3.
  let resumedInfo ← infoConsumer client "the AD12 resumed consumer info"
  checkResumedConsumerInfo "the AD12 resumed consumer info" resumedInfo

  -- The stream's stored message count is unchanged throughout.
  let postInfo ← infoStream client "the AD12 post-resume stream state" streamName
  checkEq "the AD12 post-resume stream state stored message count" messageCount
    postInfo.state.messages

  -- Error control: pausing a consumer that does not exist on the same stream
  -- returns the broker's typed consumer-not-found API error, beside the
  -- same-run pause and resume successes above.
  match ← Nats.JetStream.Admin.Client.pauseConsumer client streamName
      missingConsumerName pauseUntil with
  | .ok response =>
    throw s!"the AD12 missing-consumer pause: expected .error (.apiError 404/10014 \
      consumer not found), observed .ok {repr response}"
  | .error error =>
    checkApiError "the AD12 missing-consumer pause" error 404 10014 "consumer not found"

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

/-- Run the live consumer-pause scenario and return the process status.  A
connection or setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamAdmin.withClient port (fun tcp =>
      live (JetStreamAdmin.client tcp) tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD12Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD12Contract.run args)
