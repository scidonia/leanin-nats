/-
  AD10: purge a stream by subject filter through the public administration
  client, leaving the nonmatching message readable and removing the matching
  ones.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations `purgeStream` and `getMessage` (with `createStream`/`infoStream`
  for the fixture) and the example transport bridge's acknowledged publish
  (`TransportBridge.JetStream.publishWithAck`) through this driver.
  Boundary: the public `Nats.JetStream.Admin.Client.purgeStream` operation and
  its `filter` member, and its single bounded `Host` exchange over the public
  `Nats.JetStream.Api.Stream` purge request/response model; the loopback
  JetStream broker's `$JS.API.STREAM.PURGE.AD10_STREAM` exchange with
  `{"filter":"ad10.orders.>"}`, reached through `JetStreamAdmin.withClient` /
  `JetStreamAdmin.client`; `Admin.Client.getMessage` on the acknowledged stored
  sequences and `Admin.Client.infoStream` on the same stream are the
  broker-state observers binding the removed count and the kept nonmatching
  message.
  Given: a fresh broker; the stream `AD10_STREAM` over `subjects: ["ad10.>"]`
  created through `Admin.Client.createStream`; four stored messages published
  with acknowledged publishes — two on `ad10.orders.created` (payloads `first`
  and `second`, message ids `ad10-1` and `ad10-2`), one on
  `ad10.orders.updated` (`other`, id `ad10-3`) and one on `ad10.other` (`keep`,
  id `ad10-4`) — each bound to its acknowledged stored sequence; a setup
  control through `Admin.Client.infoStream` requires `state.messages == 4`.
  When: one live invocation calls `purgeStream` on `AD10_STREAM` with
  `filter := some "ad10.orders.>"`, then reads `infoStream` and `getMessage` on
  the acknowledged stored sequences.
  Then: the purge is `.ok response` with `response.success == true` and
  `response.purged == 3` (the two `ad10.orders.created` messages and the
  `ad10.orders.updated` message); `infoStream` reports `state.messages == 1`;
  `getMessage` on the kept `ad10.other` sequence returns `.ok` with
  `subject == "ad10.other"`, `seq` equal to its acknowledged stored sequence
  and `data == "keep".toUTF8`; `getMessage` on each of the three matching
  sequences returns `.error (.apiError err)` with `err.code == 404`,
  `err.err_code == some 10037` and `err.description == some "no message
  found"`.  A malformed reply, transport failure, non-answer or any other API
  error than the stated 404/10037 is a setup failure or failed relation, not a
  claim of the stated outcome.  A failed relation prints one `FAIL` line with
  expected and observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Error
import Nats.JetStream.Get
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD10Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: purge a stream by subject filter and leave nonmatching messages"

/-- The live fixture's stream: `AD10_STREAM` over `ad10.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD10_STREAM\",\"subjects\":[\"ad10.>\"]}"

/-- The stream the purge operation addresses. -/
private def streamName : String := "AD10_STREAM"

/-- The subject filter the purge carries; it matches `ad10.orders.created` and
`ad10.orders.updated` and excludes `ad10.other`. -/
private def purgeFilter : String := "ad10.orders.>"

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

/-- The live scenario: create the stream, store four messages through
acknowledged publishes (three matching the filter and one on a nonmatching
subject), purge by the subject filter, and check the removed count, the
remaining nonmatching message and the purged sequences. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let config ← decodeStreamConfig "the AD10 stream fixture" streamConfigJson
  let created ← createStream client "the AD10 stream create" config
  checkEq "the AD10 stream create response name" streamName created.config.name

  -- Store the four messages and bind their stored sequences to the stream's
  -- acknowledgements.
  let firstMatchSeq ←
    publishStored tcp "the AD10 first matching publish" "ad10.orders.created" "first" "ad10-1"
  let secondMatchSeq ←
    publishStored tcp "the AD10 second matching publish" "ad10.orders.created" "second" "ad10-2"
  let updatedMatchSeq ←
    publishStored tcp "the AD10 updated matching publish" "ad10.orders.updated" "other" "ad10-3"
  let keptSeq ←
    publishStored tcp "the AD10 nonmatching publish" "ad10.other" "keep" "ad10-4"

  -- The broker's stored state must agree with the publish acknowledgements; a
  -- discrepancy is a setup failure, not a purge assertion.
  let info ← infoStream client "the AD10 stream state" streamName
  if info.state.messages != 4 then
    throw s!"the AD10 stored message state differs from the publish acknowledgements: \
      expected 4 stored messages, observed {info.state.messages}"

  let firstMatchSeqU64 := UInt64.ofNat firstMatchSeq
  let secondMatchSeqU64 := UInt64.ofNat secondMatchSeq
  let updatedMatchSeqU64 := UInt64.ofNat updatedMatchSeq
  let keptSeqU64 := UInt64.ofNat keptSeq

  -- Purge only the messages whose subjects match `ad10.orders.>`.
  match ← Nats.JetStream.Admin.Client.purgeStream client streamName
      (filter := some purgeFilter) with
  | .ok response =>
    checkEq "the AD10 filtered purge success" true response.success
    checkEq "the AD10 filtered purge purged" 3 response.purged
  | .error error =>
    throw s!"the AD10 filtered purge: expected .ok with success=true and purged=3, \
      observed error: {describeError error}"

  -- Only the nonmatching message remains stored and readable.
  let infoAfter ← infoStream client "the AD10 state after the filtered purge" streamName
  checkEq "the AD10 state after the filtered purge stored message count" 1
    infoAfter.state.messages

  let kept ← getStoredMessage client "the AD10 nonmatching message after the filtered purge"
    keptSeqU64
  checkStoredMessage "the AD10 nonmatching message after the filtered purge" kept
    "ad10.other" "keep" keptSeqU64

  -- Each matching sequence is gone: the broker's own 404/10037.
  checkMessageGone client "the AD10 first matching sequence after the filtered purge"
    firstMatchSeqU64
  checkMessageGone client "the AD10 second matching sequence after the filtered purge"
    secondMatchSeqU64
  checkMessageGone client "the AD10 updated matching sequence after the filtered purge"
    updatedMatchSeqU64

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

/-- Run the live filtered-purge scenario and return the process status.  A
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

end JetStreamAdminAD10Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD10Contract.run args)
