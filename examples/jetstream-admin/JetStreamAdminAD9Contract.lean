/-
  AD9: purge a stream by sequence and keep bounds, then full purge, through
  the public administration client, and bind the removed count and the
  remaining or purged messages to the acknowledged stored sequences.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations `purgeStream` and `getMessage` (with `createStream`/`infoStream`
  for the fixture) and the example transport bridge's acknowledged publish
  (`TransportBridge.JetStream.publishWithAck`) through this driver.
  Boundary: the public `Nats.JetStream.Admin.Client.purgeStream` operation and
  its single bounded `Host` exchange, with the public
  `Nats.JetStream.Api.Stream` purge request/response model; the loopback
  JetStream broker's `$JS.API.STREAM.PURGE.AD9_STREAM` exchange, reached
  through `JetStreamAdmin.withClient` / `JetStreamAdmin.client`;
  `Admin.Client.getMessage` on the acknowledged stored sequences and
  `Admin.Client.infoStream` on the same stream are the broker-state observers
  binding removed counts, remaining stored messages and the no-side-effect
  client refusal.
  Given: a fresh broker; the stream `AD9_STREAM` over `subjects: ["ad9.>"]`
  created through `Admin.Client.createStream`; five stored messages on
  `ad9.orders.created` published with acknowledged publishes — payloads `one`,
  `two`, `three`, `four`, `five` with message ids `ad9-1`..`ad9-5` — with their
  stored sequences `seq1`..`seq5` bound from the acknowledgements and
  required strictly increasing (`seq1 < seq2 < seq3 < seq4 < seq5`); a setup
  control through `Admin.Client.infoStream` requires `state.messages == 5`,
  `state.first_seq == seq1` and `state.last_seq == seq5`.
  When: one live invocation performs, in order: `purgeStream` with
  `seq := some <seq3>` (strictly below the third stored sequence);
  `purgeStream` with `keep := some 1` (retain the newest matching message);
  `purgeStream` with `seq := some <seq1>` and `keep := some 1` (the client's
  `seq`+`keep` refusal); and `purgeStream` with no options (full purge).  After
  each step the driver reads `infoStream` and `getMessage` on the bound stored
  sequences.
  Then: the sequence-bounded purge is `.ok response` with `success == true`
  and `purged == 2`, `infoStream` reports `state.messages == 3`, `getMessage`
  on `seq1` and `seq2` is `.error (.apiError err)` with `code == 404`,
  `err_code == some 10037` and `description == some "no message found"`, and
  `getMessage` on `seq3`, `seq4` and `seq5` returns `.ok` with subject
  `ad9.orders.created`, the bound sequence and exact payload bytes `three`,
  `four`, `five`; the keep-bounded purge is `.ok response` with
  `success == true` and `purged == 2`, `infoStream` reports
  `state.messages == 1`, `getMessage` on `seq3`/`seq4` is `.error
  (.apiError 404/10037 "no message found")` and `getMessage` on `seq5` returns
  `.ok` with payload `five`; the `seq`+`keep` request is `.error
  (.invalidRequest _)` with `infoStream` still reporting `state.messages == 1`
  and `seq5` still readable with payload `five`; the full purge is `.ok
  response` with `success == true` and `purged == 1`, `infoStream` reports
  `state.messages == 0` and `getMessage` on `seq5` is `.error (.apiError
  404/10037 "no message found")`.  A malformed reply, transport failure,
  non-answer or any other API error than the stated 404/10037 is a setup
  failure or failed relation, not a claim of the stated outcome.  A failed
  relation prints one `FAIL` line with expected and observed values and exits
  1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Error
import Nats.JetStream.Get
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD9Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: purge a stream by sequence and keep bounds, then full purge, reporting the removed count"

/-- The live fixture's stream: `AD9_STREAM` over `ad9.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD9_STREAM\",\"subjects\":[\"ad9.>\"]}"

/-- The stream the purge operations address. -/
private def streamName : String := "AD9_STREAM"

/-- The subject carrying the five stored messages. -/
private def messageSubject : String := "ad9.orders.created"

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

/-- Decode the stream fixture through the public stream config JSON boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Create a stream through the public administration client. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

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

/-- Read one stored message by sequence through the public administration
client and require `.ok stored`; any other outcome is a failure. -/
private def getStoredMessage (client : AdminClient) (label : String) (seq : UInt64) :
    ExceptT String IO Get.StoredMessage := do
  match ← Nats.JetStream.Admin.Client.getMessage client streamName { seq := some seq } with
  | .ok stored => pure stored
  | .error error =>
    throw s!"{label}: expected .ok stored, observed error: {describeError error}"

/-- Bind the stored-message fields of one success read to their expected
values. -/
private def checkStoredMessage (label : String) (stored : Get.StoredMessage)
    (expectedSubject payload : String) (expectedSeq : UInt64) :
    ExceptT String IO Unit := do
  checkEq s!"{label} subject" expectedSubject stored.subject
  checkEq s!"{label} sequence" expectedSeq stored.seq
  checkEq s!"{label} data" payload.toUTF8 stored.data

/-- Require a get read of `seq` to be the broker's own 404/10037 missing-message
typed API error. -/
private def checkMessageGone (client : AdminClient) (label : String) (seq : UInt64) :
    ExceptT String IO Unit := do
  match ← Nats.JetStream.Admin.Client.getMessage client streamName { seq := some seq } with
  | .ok stored =>
    throw s!"{label}: expected .error (.apiError 404/10037 \"no message found\"), \
      observed .ok subject {repr stored.subject} at sequence {stored.seq}"
  | .error (.apiError err) =>
    checkEq s!"{label} error code" (404 : Int) err.code
    checkEq s!"{label} error err_code" (some (10037 : UInt16)) err.err_code
    checkEq s!"{label} error description" (some "no message found") err.description
  | .error error =>
    throw s!"{label}: expected .error (.apiError 404/10037 \"no message found\"), \
      observed error: {describeError error}"

/-- Require a purge result to be `.ok response` with `success == true` and the
expected removed-message count. -/
private def checkPurgeSuccess (label : String)
    (result : Except (Nats.JetStream.Admin.Client.Error TransportError)
      Api.Stream.StreamPurgeResponse)
    (expectedPurged : Nat) : ExceptT String IO Unit := do
  match result with
  | .ok response =>
    checkEq s!"{label} success" true response.success
    checkEq s!"{label} purged" expectedPurged response.purged
  | .error error =>
    throw s!"{label}: expected .ok with success=true and purged={expectedPurged}, \
      observed error: {describeError error}"

/-- Require a purge request carrying both bounds to be refused client-side as
`invalidRequest` before any exchange. -/
private def checkPurgeInvalidRequest (label : String)
    (result : Except (Nats.JetStream.Admin.Client.Error TransportError)
      Api.Stream.StreamPurgeResponse) : ExceptT String IO Unit := do
  match result with
  | .error (.invalidRequest _) => pure ()
  | .ok response =>
    throw s!"{label}: expected .error (.invalidRequest _), observed .ok {repr response}"
  | .error error =>
    throw s!"{label}: expected .error (.invalidRequest _), observed error: {describeError error}"

/-- The live scenario: create the stream, store five messages through
acknowledged publishes, and purge by sequence then keep then the refused
`seq`+`keep` request then a full purge, checking the stream state and the
stored messages after each step. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let config ← decodeStreamConfig "the AD9 stream fixture" streamConfigJson
  let created ← createStream client "the AD9 stream create" config
  checkEq "the AD9 stream create response name" streamName created.config.name

  -- Store the five messages and bind their stored sequences to the stream's
  -- acknowledgements.
  let seq1 ← publishStored tcp "the AD9 first publish" messageSubject "one" "ad9-1"
  let seq2 ← publishStored tcp "the AD9 second publish" messageSubject "two" "ad9-2"
  let seq3 ← publishStored tcp "the AD9 third publish" messageSubject "three" "ad9-3"
  let seq4 ← publishStored tcp "the AD9 fourth publish" messageSubject "four" "ad9-4"
  let seq5 ← publishStored tcp "the AD9 fifth publish" messageSubject "five" "ad9-5"
  if !(seq1 < seq2 && seq2 < seq3 && seq3 < seq4 && seq4 < seq5) then
    throw s!"the AD9 stored sequence assignment did not order the five messages: \
      acknowledgements {seq1}, {seq2}, {seq3}, {seq4}, {seq5}"

  -- The broker's stored state must agree with the publish acknowledgements; a
  -- discrepancy is a setup failure, not a purge assertion.
  let info ← infoStream client "the AD9 stream state" streamName
  if info.state.messages != 5 || info.state.first_seq != seq1
      || info.state.last_seq != seq5 then
    throw s!"the AD9 stored message state differs from the publish acknowledgements: \
      expected 5 stored messages from {seq1} through {seq5}, observed messages \
      {info.state.messages} from {info.state.first_seq} through {info.state.last_seq}"

  let seq1U64 := UInt64.ofNat seq1
  let seq2U64 := UInt64.ofNat seq2
  let seq3U64 := UInt64.ofNat seq3
  let seq4U64 := UInt64.ofNat seq4
  let seq5U64 := UInt64.ofNat seq5

  -- Step 1: purge strictly below the third stored sequence; the two earlier
  -- acknowledged messages are removed and the third through fifth remain.
  checkPurgeSuccess "the AD9 sequence-bounded purge"
    (← Nats.JetStream.Admin.Client.purgeStream client streamName
      (seq := some seq3U64)) 2
  let info1 ← infoStream client "the AD9 state after the sequence-bounded purge" streamName
  checkEq "the AD9 state after the sequence-bounded purge stored message count" 3
    info1.state.messages
  checkMessageGone client "the AD9 first sequence after the sequence-bounded purge" seq1U64
  checkMessageGone client "the AD9 second sequence after the sequence-bounded purge" seq2U64
  let third ← getStoredMessage client "the AD9 third sequence after the sequence-bounded purge"
    seq3U64
  checkStoredMessage "the AD9 third sequence after the sequence-bounded purge" third
    messageSubject "three" seq3U64
  let fourth ← getStoredMessage client "the AD9 fourth sequence after the sequence-bounded purge"
    seq4U64
  checkStoredMessage "the AD9 fourth sequence after the sequence-bounded purge" fourth
    messageSubject "four" seq4U64
  let fifth ← getStoredMessage client "the AD9 fifth sequence after the sequence-bounded purge"
    seq5U64
  checkStoredMessage "the AD9 fifth sequence after the sequence-bounded purge" fifth
    messageSubject "five" seq5U64

  -- Step 2: keep the newest matching message; two of the three remaining
  -- messages are removed and only the fifth remains readable.
  checkPurgeSuccess "the AD9 keep-bounded purge"
    (← Nats.JetStream.Admin.Client.purgeStream client streamName
      (keep := some 1)) 2
  let info2 ← infoStream client "the AD9 state after the keep-bounded purge" streamName
  checkEq "the AD9 state after the keep-bounded purge stored message count" 1
    info2.state.messages
  checkMessageGone client "the AD9 third sequence after the keep-bounded purge" seq3U64
  checkMessageGone client "the AD9 fourth sequence after the keep-bounded purge" seq4U64
  let kept ← getStoredMessage client "the AD9 fifth sequence after the keep-bounded purge" seq5U64
  checkStoredMessage "the AD9 fifth sequence after the keep-bounded purge" kept
    messageSubject "five" seq5U64

  -- Step 3: a request carrying both `seq` and `keep` is refused client-side
  -- and has no effect on the stored message or the stream state.
  checkPurgeInvalidRequest "the AD9 seq-and-keep purge"
    (← Nats.JetStream.Admin.Client.purgeStream client streamName
      (seq := some seq1U64) (keep := some 1))
  let info3 ← infoStream client "the AD9 state after the seq-and-keep refusal" streamName
  checkEq "the AD9 state after the seq-and-keep refusal stored message count" 1
    info3.state.messages
  let untouched ← getStoredMessage client "the AD9 fifth sequence after the seq-and-keep refusal"
    seq5U64
  checkStoredMessage "the AD9 fifth sequence after the seq-and-keep refusal" untouched
    messageSubject "five" seq5U64

  -- Step 4: a request with no options is a full purge of the last message.
  checkPurgeSuccess "the AD9 full purge"
    (← Nats.JetStream.Admin.Client.purgeStream client streamName) 1
  let info4 ← infoStream client "the AD9 state after the full purge" streamName
  checkEq "the AD9 state after the full purge stored message count" 0 info4.state.messages
  checkMessageGone client "the AD9 fifth sequence after the full purge" seq5U64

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

/-- Run the live stream-purge scenario and return the process status.  A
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

end JetStreamAdminAD9Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD9Contract.run args)
