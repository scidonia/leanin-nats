/-
  AD7: fetch a stored message by sequence through the public administration
  client, with its parsed `Nats-Msg-Id` header bound to the published id.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operation `getMessage` (with `createStream`/`infoStream` for the fixture) and
  the example transport bridge's acknowledged publish
  (`TransportBridge.JetStream.publishWithAck`) through this driver.
  Boundary: the public `Nats.JetStream.Admin.Client.getMessage` operation, its
  single bounded `Host` exchange and the public `Nats.JetStream.Get`
  request/response model; the loopback JetStream broker's
  `$JS.API.STREAM.MSG.GET.AD7_STREAM` exchange, reached through
  `JetStreamAdmin.withClient` / `JetStreamAdmin.client`; and the parsed
  header relation through `Nats.Headers.parseHeaders` and `Nats.Wire`.
  Given: a fresh broker; the stream `AD7_STREAM` over `subjects: ["ad7.>"]`
  created through `Admin.Client.createStream`; two stored messages on
  `ad7.orders.created` published with acknowledged publishes — payload `first`
  with message id `ad7-1`, then payload `second` with message id `ad7-2` — so
  the second stored sequence is the one the stream's acknowledgement reports.
  When: one live invocation reads the stored second sequence through
  `Admin.Client.getMessage` and reads a never-stored sequence (the second
  stored sequence plus 1000) through the same operation.
  Then: the stored-sequence reply is `.ok stored` binding `subject` to
  `ad7.orders.created`, `seq` to the stored sequence, `data` to the exact bytes
  of `second`, a nonempty `time`, and `hdrs` to a present header block whose
  `parseHeaders` result has no status line and carries a `Nats-Msg-Id` field
  whose value text is `ad7-2`; the never-stored reply is
  `.error (.apiError err)` with `code == 404`, `err_code == some 10037` and
  `description == some "no message found"`, beside the same-run success
  control.  A malformed reply, transport failure, non-answer or other API
  error on the success read is a setup failure, not an absence claim.  A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Get
import Nats.JetStream.Api.Error
import Nats.Headers
import Nats.Wire
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD7Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: fetch a stored message by sequence with parsed headers"

/-- The live fixture's stream: `AD7_STREAM` over `ad7.>`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD7_STREAM\",\"subjects\":[\"ad7.>\"]}"

/-- The stream the message-get reads address. -/
private def streamName : String := "AD7_STREAM"

/-- The subject carrying both stored messages. -/
private def messageSubject : String := "ad7.orders.created"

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

/-- Whether the header block carries a field whose key is byte-equal to `key`
and whose value text is `some value`. -/
private def hasHeaderField (key value : String) :
    List (Nats.Wire.View × Nats.Wire.View) → Bool
  | [] => false
  | pair :: rest =>
    (Nats.Wire.viewEqString pair.1 key && Nats.Wire.viewText? pair.2 == some value)
      || hasHeaderField key value rest

/-- Bind the stored-message fields and the parsed `Nats-Msg-Id` header relation
of one success read to their expected values. -/
private def checkStoredMessage (label : String) (stored : Get.StoredMessage)
    (expectedSubject payload messageId : String) (expectedSeq : UInt64) :
    ExceptT String IO Unit := do
  checkEq s!"{label} subject" expectedSubject stored.subject
  checkEq s!"{label} sequence" expectedSeq stored.seq
  checkEq s!"{label} data" payload.toUTF8 stored.data
  checkNonEmpty s!"{label} time" stored.time
  let hdrs ←
    match stored.hdrs with
    | some hdrs => pure hdrs
    | none =>
      throw s!"{label} hdrs: expected the stored header block to be present, observed none"
  let block ←
    match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes hdrs) with
    | .ok block => pure block
    | .error error =>
      throw s!"{label} hdrs: expected the stored header block to parse, observed refusal: {repr error}"
  match block.status with
  | some status =>
    throw s!"{label} hdrs status: expected a statusless header block (none), observed {repr status}"
  | none => pure ()
  if !hasHeaderField "Nats-Msg-Id" messageId block.fields then
    throw s!"{label} hdrs: expected a Nats-Msg-Id field whose value text is \
      {repr (some messageId)}, observed fields {repr block.fields}"

/-- The live scenario: create the stream, store two messages through
acknowledged publishes, and read the second by sequence beside a never-stored
sequence. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let config ← decodeStreamConfig "the AD7 stream fixture" streamConfigJson
  let created ← createStream client "the AD7 stream create" config
  checkEq "the AD7 stream create response name" streamName created.config.name

  -- Store the two messages and bind the second stored sequence to the
  -- stream's acknowledgement.
  let _ ← publishStored tcp "the AD7 first publish" messageSubject "first" "ad7-1"
  let secondSeq ← publishStored tcp "the AD7 second publish" messageSubject "second" "ad7-2"

  -- The broker's stored state must agree with the publish acknowledgement; a
  -- discrepancy is a setup failure, not a read failure.
  let info ← infoStream client "the AD7 stream state" streamName
  if info.state.messages != 2 || info.state.last_seq != secondSeq then
    throw s!"the AD7 stored message state differs from the publish acknowledgements: \
      expected 2 stored messages ending at {secondSeq}, observed messages {info.state.messages} \
      with last sequence {info.state.last_seq}"

  -- Fetch the stored second sequence through the public administration client.
  let secondSeqU64 := UInt64.ofNat secondSeq
  let stored ←
    match ← Nats.JetStream.Admin.Client.getMessage client streamName
        { seq := some secondSeqU64 } with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the AD7 stored-sequence read: expected .ok stored, observed error: \
        {describeError error}"
  checkStoredMessage "the AD7 stored-sequence read" stored messageSubject "second"
    "ad7-2" secondSeqU64

  -- A sequence that was never stored yields the broker's own 404/10037 API
  -- error, beside the same-run stored-message success control above.
  let missingSeq := UInt64.ofNat (secondSeq + 1000)
  match ← Nats.JetStream.Admin.Client.getMessage client streamName
      { seq := some missingSeq } with
  | .ok stored =>
    throw s!"the AD7 never-stored sequence read: expected .error (.apiError 404/10037 \
      no message found), observed .ok subject {repr stored.subject} at sequence \
      {stored.seq} with time {repr stored.time}"
  | .error (.apiError err) =>
    checkEq "the AD7 never-stored sequence error code" (404 : Int) err.code
    checkEq "the AD7 never-stored sequence error err_code" (some (10037 : UInt16))
      err.err_code
    checkEq "the AD7 never-stored sequence error description" (some "no message found")
      err.description
  | .error error =>
    throw s!"the AD7 never-stored sequence read: expected .error (.apiError 404/10037 \
      \"no message found\"), observed {describeError error}"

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

/-- Run the live message-get scenario and return the process status.  A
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

end JetStreamAdminAD7Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD7Contract.run args)
