/-
  AD8: delete a stored message through the public administration client and
  surface the typed missing-sequence errors, with the remaining message still
  readable.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations `getMessage` and `deleteMessage` (with `createStream`/`infoStream`
  for the fixture) and the example transport bridge's acknowledged publish
  (`TransportBridge.JetStream.publishWithAck`) through this driver.
  Boundary: the public `Nats.JetStream.Admin.Client.deleteMessage` operation
  and its single bounded `Host` exchange, with the public
  `Nats.JetStream.Api.Msg` request/response model; the loopback JetStream
  broker's `$JS.API.STREAM.MSG.DELETE.AD8_STREAM` exchange, reached through
  `JetStreamAdmin.withClient` / `JetStreamAdmin.client`; `Admin.Client.getMessage`
  observes the deleted sequence before and after the delete, and
  `Admin.Client.infoStream` observes the stored message count.
  Given: a fresh broker; the stream `AD8_STREAM` over `subjects: ["ad8.>"]`
  created through `Admin.Client.createStream`; two stored messages on
  `ad8.orders.created` published with acknowledged publishes — payload `first`
  with message id `ad8-1` at stored sequence `firstSeq`, then payload `second`
  with message id `ad8-2` at stored sequence `secondSeq` — with a pre-delete
  read of `secondSeq` returning it with subject, sequence and data intact.
  When: one live invocation deletes `secondSeq` through
  `Admin.Client.deleteMessage` with the default `noErase := false` (the
  server's erase path), reads that sequence again, repeats the delete on the
  same sequence, reads the remaining first message, and inspects the stream
  state.
  Then: the first delete is `.ok response` with `response.success == true`;
  after it the read of `secondSeq` is `.error (.apiError err)` with
  `code == 404`, `err_code == some 10037` and
  `description == some "no message found"`; the repeated delete is
  `.error (.apiError err2)` with `code == 400`, `err_code == some 10043` and
  `description == some "sequence <secondSeq> not found"` bound to the actual
  sequence decimal; the remaining first message still reads with subject
  `ad8.orders.created`, sequence `firstSeq` and exact payload bytes `first`;
  and `infoStream` reports one stored message.  The pre-delete read success
  and the post-delete controls occur in the same run.  A malformed reply,
  transport failure, non-answer or any other API error than the stated pair is
  a setup failure rather than a claim of the stated outcome.  A failed relation
  prints one `FAIL` line with expected and observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Get
import Nats.JetStream.Api.Error
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD8Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: delete a stored message and surface the typed missing-sequence error"

/-- The live fixture's stream: `AD8_STREAM` over `ad8.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD8_STREAM\",\"subjects\":[\"ad8.>\"]}"

/-- The stream the message operations address. -/
private def streamName : String := "AD8_STREAM"

/-- The subject carrying both stored messages. -/
private def messageSubject : String := "ad8.orders.created"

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

/-- The live scenario: create the stream, store two messages through
acknowledged publishes, delete the second, and observe the typed missing-
sequence outcome, the repeated-delete error, the remaining message and the
stream's stored count. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let config ← decodeStreamConfig "the AD8 stream fixture" streamConfigJson
  let created ← createStream client "the AD8 stream create" config
  checkEq "the AD8 stream create response name" streamName created.config.name

  -- Store the two messages and bind their stored sequences to the stream's
  -- acknowledgements.
  let firstSeq ← publishStored tcp "the AD8 first publish" messageSubject "first" "ad8-1"
  let secondSeq ← publishStored tcp "the AD8 second publish" messageSubject "second" "ad8-2"
  if !(firstSeq < secondSeq) then
    throw s!"the AD8 stored sequence assignment did not order the two messages: \
      first acknowledgement {firstSeq}, second acknowledgement {secondSeq}"

  let firstSeqU64 := UInt64.ofNat firstSeq
  let secondSeqU64 := UInt64.ofNat secondSeq

  -- Fixture existence control: the second message is readable before deletion.
  let preDelete ← getStoredMessage client "the AD8 pre-delete read" secondSeqU64
  checkStoredMessage "the AD8 pre-delete read" preDelete messageSubject "second" secondSeqU64

  -- Delete the second message with the default `noErase := false` (the
  -- server's erase path).
  let deleted ←
    match ← Nats.JetStream.Admin.Client.deleteMessage client streamName secondSeqU64 with
    | .ok response => pure response
    | .error error =>
      throw s!"the AD8 first delete: expected .ok with success=true, observed error: \
        {describeError error}"
  checkEq "the AD8 first delete success" true deleted.success

  -- The deleted sequence is no longer readable: the broker's own 404/10037.
  match ← Nats.JetStream.Admin.Client.getMessage client streamName
      { seq := some secondSeqU64 } with
  | .ok stored =>
    throw s!"the AD8 post-delete read: expected .error (.apiError 404/10037 \
      no message found), observed .ok subject {repr stored.subject} at sequence \
      {stored.seq} with time {repr stored.time}"
  | .error error =>
    checkApiError "the AD8 post-delete read" error 404 10037 "no message found"

  -- A repeated delete of the same sequence takes the server's missing-sequence
  -- branch and reports 400/10043 naming the sequence.
  match ← Nats.JetStream.Admin.Client.deleteMessage client streamName secondSeqU64 with
  | .ok response =>
    throw s!"the AD8 repeated delete: expected .error (.apiError 400/10043), \
      observed .ok {repr response}"
  | .error error =>
    checkApiError "the AD8 repeated delete" error 400 10043
      s!"sequence {secondSeq} not found"

  -- The remaining first message is still readable.
  let remaining ← getStoredMessage client "the AD8 remaining-message read" firstSeqU64
  checkStoredMessage "the AD8 remaining-message read" remaining messageSubject "first"
    firstSeqU64

  -- The broker's stored count reflects the one remaining message.
  let info ← infoStream client "the AD8 stream state" streamName
  checkEq "the AD8 stream state stored message count" 1 info.state.messages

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

/-- Run the live message-delete scenario and return the process status.  A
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

end JetStreamAdminAD8Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD8Contract.run args)
