/-
  AD6: direct get reads stored messages by sequence and by last subject from
  an `allow_direct` stream on the loopback broker.

  Actor: a Lean application using the public `Nats.JetStream.Api.Direct`
  exchange model (`DirectSubject.get?`, `DirectGetSelector`,
  `DirectGetRequest.make?`/`body?`, `DirectGetResponse.ofMessage?`,
  `DirectMessage`) and the public `Nats.JetStream.Admin.Client` through this
  driver.
  Boundary: the public direct-get leaf API (request subject, selector/body
  encoding and raw response message decoding with typed outcomes), the public
  administration client `createStream` for the stream fixture, and the example
  transport bridge (`TransportBridge.Client.request` for the
  `$JS.API.DIRECT.GET.<stream>` exchange; `TransportBridge.JetStream.publishWithAck`
  for acknowledged, stored-message setup) over the loopback JetStream broker.
  Given: a fresh broker; the stream `AD6_STREAM` over `subjects: ["ad6.>"]`
  with `allow_direct: true` created through `Admin.Client.createStream`; three
  stored messages published with acknowledged publishes — two on
  `ad6.orders.created` with payloads `first` and `second`, and one on
  `ad6.orders.updated` with payload `other` — so the driver knows the stored
  stream sequence of the later `ad6.orders.created` message and of the
  `ad6.orders.updated` message.
  When: one live invocation sends four direct-get requests on
  `$JS.API.DIRECT.GET.AD6_STREAM`: `{seq: <stored sequence of second>}`,
  `{last_by_subj: "ad6.orders.created"}`, `{last_by_subj: "ad6.orders.updated"}`
  and `{seq: <last stored sequence plus 1000>}`.  Each request is built
  through `DirectGetRequest.make?`/`body?`, sent through
  `TransportBridge.Client.request`, and its reply message decoded through
  `DirectGetResponse.ofMessage?`.
  Then: the by-sequence reply decodes as `.success`, binding `Nats-Stream` to
  `AD6_STREAM`, `Nats-Subject` to `ad6.orders.created`, `Nats-Sequence` to the
  stored sequence, a nonempty `Nats-Time-Stamp`, `data` to the exact bytes of
  `second`, and the response header block retained; the `last_by_subj` reply
  for `ad6.orders.created` decodes as `.success` with the same stream, subject,
  sequence and payload `second`; the `last_by_subj` reply for
  `ad6.orders.updated` decodes as `.success` with subject
  `ad6.orders.updated`, the stored sequence and payload `other`; the
  never-stored sequence decodes as `.noMessageFound` carrying the broker status
  `404` with exact description `Message Not Found`, beside the same-run
  by-sequence success control.  A malformed reply, a transport failure, a
  non-answer or a broker refusal on a success read is a setup failure, not a
  claim of absence.  A failed relation prints one `FAIL` line with the expected
  and observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Direct

open Lean
open Nats.JetStream

namespace JetStreamAdminAD6Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: direct get reads stored messages by sequence and last subject from an allow_direct stream"

/-- The live fixture's stream: `AD6_STREAM` over `ad6.>` with `allow_direct`. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD6_STREAM\",\"subjects\":[\"ad6.>\"],\"allow_direct\":true}"

/-- The stream the direct-get requests address. -/
private def streamName : String := "AD6_STREAM"

/-- The subject carrying the two messages whose latest read is `second`. -/
private def createdSubject : String := "ad6.orders.created"

/-- The subject carrying the single message `other`. -/
private def updatedSubject : String := "ad6.orders.updated"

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

/-- Build and send one direct-get request through the public leaf API and the
transport bridge, and decode its raw reply message with the public response
decoder.  A refused request, a transport failure, a non-answer or a malformed
reply is a setup failure. -/
private def directGet (tcp : TransportBridge.Client) (label : String)
    (selector : Api.Direct.DirectGetSelector) :
    ExceptT String IO Api.Direct.DirectGetResponse := do
  let request ←
    match Api.Direct.DirectGetRequest.make? streamName selector with
    | .error message =>
      throw s!"{label}: the direct get request for {repr streamName} was refused: {message}"
    | .ok request => pure request
  let body ←
    match Api.Direct.DirectGetRequest.body? request with
    | .error message => throw s!"{label}: the direct get request body was refused: {message}"
    | .ok body => pure body
  let message ←
    match ← TransportBridge.Client.request tcp request.subject body.compress.toUTF8 with
    | .error error =>
      throw s!"{label}: the direct get request for {repr streamName} failed in transport: {repr error}"
    | .ok (.error error) =>
      throw s!"{label}: the direct get request for {repr streamName} settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  match Api.Direct.DirectGetResponse.ofMessage? message with
  | .error message =>
    throw s!"{label}: the direct get reply for {repr streamName} did not decode: {message}"
  | .ok response => pure response

/-- Require a decoded direct-get response to be `.success` and return the
stored message; any other typed outcome fails naming the observed response. -/
private def expectSuccess (label : String) (response : Api.Direct.DirectGetResponse) :
    ExceptT String IO Api.Direct.DirectMessage :=
  match response with
  | .success message => pure message
  | other => throw s!"{label}: expected .success, observed {repr other}"

/-- Require the response header block retained on a success message, with no
status line (a status line would have selected a status outcome instead). -/
private def checkHeaderBlockRetained (label : String) (message : Api.Direct.DirectMessage) :
    ExceptT String IO Unit :=
  match message.headers with
  | none =>
    throw s!"{label}: expected the response header block retained, observed none"
  | some block =>
    match block.status with
    | some headerStatus =>
      throw s!"{label}: expected no status line on the success response header block, observed {repr headerStatus}"
    | none => pure ()

/-- Bind the stored-message fields of one success read to their expected
values. -/
private def checkStoredMessage (label : String) (message : Api.Direct.DirectMessage)
    (subject payload : String) (expectedSeq : UInt64) :
    ExceptT String IO Unit := do
  checkEq s!"{label} stream" streamName message.stream
  checkEq s!"{label} subject" subject message.subject
  checkEq s!"{label} sequence" expectedSeq message.seq
  checkEq s!"{label} data" payload.toUTF8 message.data
  checkHeaderBlockRetained label message

/-- The live scenario: create the direct-enabled stream, store three messages
through acknowledged publishes, and read them by sequence and by last subject
beside a never-stored sequence. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let config ← decodeStreamConfig "the AD6 stream fixture" streamConfigJson
  let created ← createStream client "the AD6 stream create" config
  checkEq "the AD6 stream create response name" streamName created.config.name

  -- Store the three messages and bind the stored sequences to the stream's
  -- acknowledgements.
  let _ ← publishStored tcp "the AD6 first created publish" createdSubject "first" "ad6-1"
  let secondSeq ←
    publishStored tcp "the AD6 second created publish" createdSubject "second" "ad6-2"
  let otherSeq ←
    publishStored tcp "the AD6 updated publish" updatedSubject "other" "ad6-3"

  -- The broker's stored sequence assignment must agree with the publish
  -- acknowledgements; a discrepancy is a setup failure, not a read failure.
  let info ← infoStream client "the AD6 stream state" streamName
  if info.state.messages != 3 || info.state.last_seq != otherSeq then
    throw s!"the AD6 stored sequence assignment differs from the publish acknowledgements: \
      expected 3 stored messages ending at {otherSeq}, observed messages {info.state.messages} \
      with last sequence {info.state.last_seq}"

  -- By sequence: the later `ad6.orders.created` message.
  let secondSeqU64 := UInt64.ofNat secondSeq
  let bySeq ← directGet tcp "the AD6 by-sequence read"
    { seq := some secondSeqU64 }
  let bySeqMessage ← expectSuccess "the AD6 by-sequence read" bySeq
  checkStoredMessage "the AD6 by-sequence read" bySeqMessage createdSubject "second"
    secondSeqU64
  checkNonEmpty "the AD6 by-sequence read time" bySeqMessage.time

  -- By last subject: `ad6.orders.created` returns its latest message `second`.
  let lastCreated ← directGet tcp "the AD6 last-by-subject created read"
    { last_by_subj := some createdSubject }
  let lastCreatedMessage ← expectSuccess "the AD6 last-by-subject created read" lastCreated
  checkStoredMessage "the AD6 last-by-subject created read" lastCreatedMessage
    createdSubject "second" secondSeqU64

  -- By last subject: `ad6.orders.updated` returns its message `other`.
  let lastUpdated ← directGet tcp "the AD6 last-by-subject updated read"
    { last_by_subj := some updatedSubject }
  let lastUpdatedMessage ← expectSuccess "the AD6 last-by-subject updated read" lastUpdated
  checkStoredMessage "the AD6 last-by-subject updated read" lastUpdatedMessage
    updatedSubject "other" (UInt64.ofNat otherSeq)

  -- A sequence that was never stored yields the broker's own 404 status,
  -- beside the same-run by-sequence success control above.
  let missingSeq := UInt64.ofNat (otherSeq + 1000)
  let missing ← directGet tcp "the AD6 never-stored sequence read"
    { seq := some missingSeq }
  match missing with
  | .noMessageFound status =>
    checkEq "the AD6 never-stored sequence status code" 404 status.code
    checkEq "the AD6 never-stored sequence status description" (some "Message Not Found")
      (Nats.Wire.viewText? status.description)
  | other =>
    throw s!"the AD6 never-stored sequence read: expected .noMessageFound (404 Message Not Found), \
      observed {repr other}"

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

/-- Run the live direct-get scenario and return the process status.  A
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

end JetStreamAdminAD6Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD6Contract.run args)
