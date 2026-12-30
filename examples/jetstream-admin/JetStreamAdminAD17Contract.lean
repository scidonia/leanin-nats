/-
  AD17: general JetStream publish `Nats-TTL` through the shared encoder, the
  publish header model, the example bridge and the loopback broker, with live
  TTL expiry, `max_age` bounding, disabled-stream refusal and raw malformed
  TTL refusals.

  Actor: a Lean application using the public `Nats.JetStream.Ttl` encoder
  (`header`, `minTtlNs`, `wire?`, `field?`), the public `Nats.JetStream.Submit`
  publish model (`publishHeaders?`, `Submission.ttlNs`, `Submission.headers?`,
  `messageIdHeaders`, `PublishOutcome`), the public
  `Nats.Transport.LeanIn.JetStream.publishWithAck`/`submit` path through
  `TransportBridge.JetStream`, the public `Nats.JetStream.Admin.Client`
  operations (`createStream`, `infoStream`, `getMessage`), and
  `TransportBridge.Client.request` for raw malformed-`Nats-TTL` controls
  through this driver.
  Boundary: the public pure `Ttl` and `Submit` encoders/refusals, the general
  acknowledged publish and submit validation over the example bridge, the
  loopback broker's stream subjects and `$JS.API.CONSUMER.INFO`/message-get
  observers (`infoStream`, `getMessage`), and raw requests carrying an explicit
  `Nats-TTL` header block. No fake broker, no external network; expiry uses
  bounded monotonic-deadline polls with fixed sleeps and no wall-clock-derived
  payload or sequence assertions.
  Given: literal nanosecond values, message ids and raw TTL strings; an
  isolated loopback broker; streams `AD17_TTL` (`subjects:["ad17.ttl.>"]`,
  `allow_msg_ttl:true`, no `max_age`), `AD17_AGE`
  (`subjects:["ad17.age.>"]`, `allow_msg_ttl:true`, `max_age:2000000000`) and
  `AD17_OFF` (`subjects:["ad17.off.>"]`, `allow_msg_ttl` default false).
  When: one pure invocation checks `Ttl.wire?`/`field?` encodings and
  refusals, `Submit.messageIdHeaders`/`publishHeaders?`/`Submission.headers?`
  and `Attempt.retry`; then one live invocation creates the streams, checks the
  typed client-side refusal before any exchange, publishes the TTL and no-TTL
  fixtures, observes expiry/control by bounded get-message polls and stream
  counts, checks the disabled-stream refusal and non-TTL control, and sends the
  four raw malformed-`Nats-TTL` publishes through `TransportBridge.Client.request`.
  Then: pure encodings and exact wire bytes match the stated values; sub-second
  values are refused with the one-second message beside accepted counterparts
  in the same run; the live typed refusals return the one-second message and
  leave the stream count unchanged; `AD17_TTL` stores the control, stores the
  1 s TTL message immediately, polls the TTL message to the typed 404/10037
  missing-message error while the control survives with count 1; `AD17_AGE`
  accepts the 60 s TTL, shows it immediately and polls it to the typed
  missing-message error with count 0; `AD17_OFF` refuses the TTL publish with
  typed 400/10166 and stores nothing, then stores the no-TTL control with count
  1; and each raw malformed TTL produces typed 400/10165 with the stored count
  unchanged. A failed relation prints one `FAIL` line with expected and
  observed values and exits 1; a passing run prints one `PASS` line and exits
  0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Get
import Nats.JetStream.Submit
import Nats.JetStream.Ttl
import Nats.Headers
import Nats.Wire
import Lean.Data.Json

open Lean
open Nats.JetStream

namespace JetStreamAdminAD17Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: general JetStream publish Nats-TTL encodes and validates, expires and respects max_age on the loopback broker, and refuses disabled or malformed TTLs with typed errors"

/-- The stream permitting per-message TTLs without a max age. -/
private def ttlStream : String := "AD17_TTL"

/-- The stream with a two-second max age permitting per-message TTLs. -/
private def ageStream : String := "AD17_AGE"

/-- The stream not permitting per-message TTLs. -/
private def offStream : String := "AD17_OFF"

/-- The literal stream configs. -/
private def ttlStreamConfigJson : String :=
  "{\"name\":\"AD17_TTL\",\"subjects\":[\"ad17.ttl.>\"],\"allow_msg_ttl\":true}"

private def ageStreamConfigJson : String :=
  "{\"name\":\"AD17_AGE\",\"subjects\":[\"ad17.age.>\"],\"allow_msg_ttl\":true,\"max_age\":2000000000}"

private def offStreamConfigJson : String :=
  "{\"name\":\"AD17_OFF\",\"subjects\":[\"ad17.off.>\"]}"

/-- The fixed message id the pure header-block checks use. -/
private def pureMessageId : String := "job-4711"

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

/-- Fail unless `expected` and `observed` agree, naming both (pure result). -/
private def checkEqIn {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `text` contains `needle`, naming both. -/
private def checkContains (label : String) (text needle : String) :
    Except String Unit :=
  if text.contains needle then
    pure ()
  else
    throw s!"{label}: expected {repr text} to contain {repr needle}"

/-- Fail unless `expected` bytes equal `observed` bytes, naming both. -/
private def checkBytesEq (label : String) (expected observed : ByteArray) :
    Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected bytes {repr expected}, observed bytes {repr observed}"

/-- Check an accepted `Ttl.wire?` encoding. -/
private def checkTtlWire (ttlNs : Nat) (expected : String) : Except String Unit := do
  match Nats.JetStream.Ttl.wire? ttlNs with
  | .ok observed =>
    if observed == expected then pure ()
    else throw s!"Ttl.wire? {ttlNs}: expected {repr expected}, observed {repr observed}"
  | .error message =>
    throw s!"Ttl.wire? {ttlNs}: expected {repr expected}, observed refusal {repr message}"

/-- Check a refused `Ttl.wire?` value names the one-second minimum. -/
private def checkTtlWireRefusal (ttlNs : Nat) : Except String Unit := do
  match Nats.JetStream.Ttl.wire? ttlNs with
  | .error message => do
    checkContains s!"Ttl.wire? {ttlNs} refusal" message "at least one second"
    checkContains s!"Ttl.wire? {ttlNs} refusal" message "1000000000"
  | .ok observed =>
    throw s!"Ttl.wire? {ttlNs}: expected a refusal, observed {repr observed}"

/-- Check an accepted `Ttl.field?` pair. -/
private def checkTtlFieldAccepted (ttlNs : Nat) (expectedValue : String) :
    Except String Unit := do
  match Nats.JetStream.Ttl.field? (some ttlNs) with
  | .ok (some (name, value)) => do
    checkEqIn s!"Ttl.field? {ttlNs} header name"
      (Nats.Wire.viewOfString Nats.JetStream.Ttl.header) name
    checkEqIn s!"Ttl.field? {ttlNs} header value"
      (Nats.Wire.viewOfString expectedValue) value
  | .ok none =>
    throw s!"Ttl.field? {ttlNs}: expected some (header, {repr expectedValue}), observed none"
  | .error message =>
    throw s!"Ttl.field? {ttlNs}: expected some (header, {repr expectedValue}), observed refusal {repr message}"

/-- Check a refused `Ttl.field?` value names the one-second minimum. -/
private def checkTtlFieldRefusal (ttlNs : Nat) : Except String Unit := do
  match Nats.JetStream.Ttl.field? (some ttlNs) with
  | .error message => do
    checkContains s!"Ttl.field? {ttlNs} refusal" message "at least one second"
    checkContains s!"Ttl.field? {ttlNs} refusal" message "1000000000"
  | .ok _ =>
    throw s!"Ttl.field? {ttlNs}: expected a refusal, observed .ok"

/-- One exact header block: statusless, expected ordered fields, expected wire
text, and parsed back to itself. -/
private def checkHeaderBlock (label : String) (block : Nats.Headers.HeaderBlock)
    (expectedFields : List (Nats.Wire.View × Nats.Wire.View))
    (expectedWire : String) : Except String Unit := do
  checkEqIn s!"{label}: the header block status"
    (none : Option Nats.Headers.HeaderStatus) block.status
  checkEqIn s!"{label}: the header fields" expectedFields block.fields
  match Nats.Headers.HeaderBlock.encode block with
  | .error error =>
    throw s!"{label}: encoding the header block failed: {repr error}"
  | .ok bytes =>
    match String.fromUTF8? bytes with
    | none => throw s!"{label}: the encoded header block is not UTF-8"
    | some text =>
      if text == expectedWire then pure ()
      else
        throw s!"{label}: expected wire {repr expectedWire}, observed {repr text}"
  match Nats.Headers.HeaderBlock.encode block with
  | .error _ => pure ()
  | .ok bytes =>
    match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes bytes) with
    | .error error =>
      throw s!"{label}: parsing the encoded header block failed: {repr error}"
    | .ok parsed =>
      checkEqIn s!"{label}: the parsed header block" block parsed

/-- One header field with exact string name and value. -/
private def headerField (name value : String) :
    Nats.Wire.View × Nats.Wire.View :=
  (Nats.Wire.viewOfString name, Nats.Wire.viewOfString value)

/-- Check a `Submit.publishHeaders?` block and its exact wire text. -/
private def checkPublishHeaders (label : String) (messageId : String)
    (ttlNs : Option Nat) (expectedFields : List (Nats.Wire.View × Nats.Wire.View))
    (expectedWire : String) : Except String Unit := do
  match Nats.JetStream.Submit.publishHeaders? messageId ttlNs with
  | .error message =>
    throw s!"{label}: expected a header block, observed refusal {repr message}"
  | .ok block =>
    checkHeaderBlock label block expectedFields expectedWire

/-- Check a refused `Submit.publishHeaders?` value. -/
private def checkPublishHeadersRefusal (label : String) (messageId : String)
    (ttlNs : Nat) : Except String Unit := do
  match Nats.JetStream.Submit.publishHeaders? messageId (some ttlNs) with
  | .error message => do
    checkContains s!"{label} refusal" message "at least one second"
    checkContains s!"{label} refusal" message "1000000000"
  | .ok block =>
    throw s!"{label}: expected a refusal, observed header block {repr block}"

/-- Check the pure `Ttl` and `Submit` surfaces: the exact header name and
minimum, the accepted and refused durations, the message-id block unchanged,
the ordered message-id/TTL blocks, submission header blocks and retry
preservation.  Accepted counterparts are evaluated in the same run as each
refusal family. -/
private def pureChecks : Except String Unit := do
  -- Ttl constants.
  checkEqIn "Ttl.header" "Nats-TTL" Nats.JetStream.Ttl.header
  checkEqIn "Ttl.minTtlNs" (1000000000 : Nat) Nats.JetStream.Ttl.minTtlNs

  -- Ttl.wire? accepted encodings.
  checkTtlWire 1000000000 "1s"
  checkTtlWire 1500000000 "1.5s"
  checkTtlWire 1000000001 "1.000000001s"
  checkTtlWire 60000000000 "60s"
  checkTtlWire 1200000000 "1.2s"

  -- Ttl.wire? refused values beside the accepted values above.
  for ttlNs in [0, 1, 500000000, 999999999] do
    checkTtlWireRefusal ttlNs

  -- Ttl.field? none and accepted pair, then refused values.
  match Nats.JetStream.Ttl.field? none with
  | .ok none => pure ()
  | .ok (some pair) =>
    throw s!"Ttl.field? none: expected .ok none, observed .ok (some {repr pair})"
  | .error message =>
    throw s!"Ttl.field? none: expected .ok none, observed refusal {repr message}"
  checkTtlFieldAccepted 1500000000 "1.5s"
  for ttlNs in [0, 999999999] do
    checkTtlFieldRefusal ttlNs

  -- Submit.messageIdHeaders is unchanged.
  let idBlock := Nats.JetStream.Submit.messageIdHeaders pureMessageId
  checkHeaderBlock "Submit.messageIdHeaders"
    idBlock
    [(headerField "Nats-Msg-Id" pureMessageId)]
    "NATS/1.0\r\nNats-Msg-Id: job-4711\r\n\r\n"

  -- publishHeaders? with no TTL equals messageIdHeaders byte-for-byte.
  match Nats.JetStream.Submit.publishHeaders? pureMessageId none with
  | .error message =>
    throw s!"Submit.publishHeaders? without TTL: observed refusal {repr message}"
  | .ok noTtlBlock => do
    checkEqIn "Submit.publishHeaders? without TTL equals messageIdHeaders"
      idBlock noTtlBlock
    match Nats.Headers.HeaderBlock.encode noTtlBlock with
    | .error error =>
      throw s!"Submit.publishHeaders? without TTL encode failed: {repr error}"
    | .ok bytes =>
      match Nats.Headers.HeaderBlock.encode idBlock with
      | .error error =>
        throw s!"Submit.messageIdHeaders encode failed: {repr error}"
      | .ok idBytes => checkBytesEq "Submit.publishHeaders? no-TTL bytes" idBytes bytes

  -- publishHeaders? with a TTL appends Nats-TTL second.
  checkPublishHeaders "Submit.publishHeaders? with 1.5s TTL" pureMessageId
    (some 1500000000)
    [(headerField "Nats-Msg-Id" pureMessageId),
     (headerField "Nats-TTL" "1.5s")]
    "NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1.5s\r\n\r\n"
  checkPublishHeaders "Submit.publishHeaders? with 1s TTL" pureMessageId
    (some 1000000000)
    [(headerField "Nats-Msg-Id" pureMessageId),
     (headerField "Nats-TTL" "1s")]
    "NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1s\r\n\r\n"

  -- Submission.headers? binds no-TTL, TTL and refusals.
  let noTtlSubmission : Nats.JetStream.Submit.Submission :=
    { subject := "ad17.ttl.never", payload := "x".toUTF8,
      messageId := pureMessageId }
  match noTtlSubmission.headers? with
  | .ok block =>
    checkEqIn "Submission.headers? without TTL equals messageIdHeaders"
      idBlock block
  | .error message =>
    throw s!"Submission.headers? without TTL: observed refusal {repr message}"
  let ttlSubmission : Nats.JetStream.Submit.Submission :=
    { subject := "ad17.ttl.never", payload := "x".toUTF8,
      messageId := pureMessageId, ttlNs := some 1500000000 }
  match ttlSubmission.headers? with
  | .error message =>
    throw s!"Submission.headers? with TTL: observed refusal {repr message}"
  | .ok block =>
    checkHeaderBlock "Submission.headers? with 1.5s TTL" block
      [(headerField "Nats-Msg-Id" pureMessageId),
       (headerField "Nats-TTL" "1.5s")]
      "NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1.5s\r\n\r\n"
  for badTtl in [0, 500000000] do
    let badSubmission : Nats.JetStream.Submit.Submission :=
      { subject := "ad17.ttl.never", payload := "x".toUTF8,
        messageId := pureMessageId, ttlNs := some badTtl }
    match badSubmission.headers? with
    | .error message => do
      checkContains s!"Submission.headers? refusal for {badTtl}" message
        "at least one second"
      checkContains s!"Submission.headers? refusal for {badTtl}" message
        "1000000000"
    | .ok block =>
      throw s!"Submission.headers? for {badTtl}: expected refusal, observed {repr block}"

  -- Attempt.retry retains ttlNs and the same header block.
  let attempt : Nats.JetStream.Submit.Attempt :=
    { submission := ttlSubmission, inbox := "INBOX.AD17.one" }
  let retried := attempt.retry "INBOX.AD17.two"
  checkEqIn "Attempt.retry retains ttlNs"
    (some 1500000000) retried.submission.ttlNs
  checkEqIn "Attempt.retry retains messageId"
    pureMessageId retried.submission.messageId
  match attempt.submission.headers?, retried.submission.headers? with
  | .ok original, .ok reissued =>
    checkEqIn "Attempt.retry retains the same header block" original reissued
  | original, reissued =>
    throw s!"Attempt.retry header blocks: expected both .ok, observed \
      {repr original} and {repr reissued}"

/-- Decode a stream config fixture through the public config JSON boundary. -/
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

/-- Read a stream's stored message count through `infoStream`. -/
private def infoCount (client : AdminClient) (label stream : String) :
    ExceptT String IO Nat := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .ok info => pure info.state.messages
  | .error error => throw s!"{label}: the stream info failed: {describeError error}"

/-- Read a stored message by sequence and bind subject, sequence and payload. -/
private def checkStoredMessage (client : AdminClient) (label stream : String)
    (seq : Nat) (subject : String) (payload : String) : ExceptT String IO Unit := do
  let seq64 := UInt64.ofNat seq
  match ← Nats.JetStream.Admin.Client.getMessage client stream { seq := some seq64 } with
  | .ok stored => do
    checkEq s!"{label}: the stored subject" subject stored.subject
    checkEq s!"{label}: the stored sequence" seq64 stored.seq
    checkEq s!"{label}: the stored payload bytes" payload.toUTF8 stored.data
  | .error error =>
    throw s!"{label}: expected .ok stored, observed error: {describeError error}"

/-- Publish one message through the acknowledged publish path and return the
stored sequence its acknowledgement reports. -/
private def publishStored (tcp : TransportBridge.Client) (label subject payload
    messageId stream : String) (ttlNs : Option Nat) : ExceptT String IO Nat := do
  let outcome ← TransportBridge.JetStream.publishWithAck tcp subject payload.toUTF8
    messageId (ttlNs := ttlNs)
  match outcome with
  | .acknowledged receipt =>
    match receipt with
    | .stored observedStream seq =>
      if observedStream == stream then
        pure seq
      else
        throw s!"{label}: expected the acknowledgement to name stream \
          {repr stream}, observed {repr observedStream}"
    | .duplicate observedStream seq =>
      throw s!"{label}: expected a newly stored message, observed a duplicate \
        at {repr observedStream}:{seq}"
    | .refused apiError =>
      throw s!"{label}: the publish was refused: {repr apiError}"
  | .deadline => throw s!"{label}: the acknowledged publish timed out"
  | .noResponders => throw s!"{label}: the publish had no responders"
  | .closed cause =>
    throw s!"{label}: the client closed during the publish: {repr cause}"

/-- Run the acknowledged publish path in `IO` and box its inner `Except` value,
so the `ExceptT` result can observe a client-side refusal text instead of the
monad flattening it. -/
private def capturePublishWithAck (tcp : TransportBridge.Client) (subject payload
    messageId : String) (ttlNs : Option Nat) :
    IO (Option (Except String Nats.JetStream.Submit.PublishOutcome)) := do
  let result ← TransportBridge.JetStream.publishWithAck tcp subject payload.toUTF8
    messageId (ttlNs := ttlNs)
  pure (some result)

/-- Call the acknowledged publish path and return its inner `Except` value. -/
private def publishWithAckResult (tcp : TransportBridge.Client) (label subject
    payload messageId : String) (ttlNs : Option Nat) :
    ExceptT String IO (Except String Nats.JetStream.Submit.PublishOutcome) := do
  match ← capturePublishWithAck tcp subject payload messageId ttlNs with
  | some result => pure result
  | none => throw s!"{label}: the acknowledged publish returned no result"

/-- Run the submit path in `IO` and box its inner `Except` value. -/
private def captureSubmit (tcp : TransportBridge.Client)
    (submission : Nats.JetStream.Submit.Submission) (applicationInbox : String)
    (timeoutMs : Nat) : IO (Option (Except String Nats.JetStream.Submit.SubmitResult)) := do
  let result ← TransportBridge.JetStream.submit tcp submission applicationInbox
    timeoutMs
  pure (some result)

/-- Check a typed server refusal from an acknowledged publish. -/
private def checkRefusedOutcome (label : String)
    (outcome : Nats.JetStream.Submit.PublishOutcome)
    (expectedCode : Int) (expectedErrCode : UInt16)
    (expectedDescription : String) : ExceptT String IO Unit := do
  match outcome with
  | .acknowledged (.refused error) => do
    checkEq s!"{label} code" expectedCode error.code
    checkEq s!"{label} err_code" (some expectedErrCode) error.err_code
    checkEq s!"{label} description" (some expectedDescription) error.description
  | other =>
    throw s!"{label}: expected .acknowledged (.refused error \
      {expectedCode}/{expectedErrCode} {repr expectedDescription}), observed \
      {repr other}"

/-- Check a client-side refusal error text names the one-second minimum. -/
private def checkClientRefusal (label : String) (result : Except String α) :
    ExceptT String IO Unit := do
  match result with
  | .error message => do
    let check (needle : String) : ExceptT String IO Unit :=
      match checkContains label message needle with
      | .ok () => pure ()
      | .error error => throw error
    check "at least one second"
    check "1000000000"
  | .ok _ =>
    throw s!"{label}: expected .error naming the one-second minimum, observed .ok"

/-- Poll `getMessage` for `stream`/`seq` until the broker reports the typed
404/10037 missing-message error, within the monotonic deadline and attempt
bound, sleeping 100 ms between attempts. -/
private def pollToMessageGone (client : AdminClient) (label stream : String)
    (seq : Nat) (deadline : Nat) (maxAttempts : Nat) (boundMs : Nat) :
    ExceptT String IO Unit := do
  let seq64 := UInt64.ofNat seq
  let mut attempt := 0
  let mut last := "no reading yet"
  let mut gone := false
  while attempt < maxAttempts && !gone do
    if attempt > 0 then
      let now ← IO.monoMsNow
      if now >= deadline then
        throw s!"{label}: expected .error (.apiError 404/10037 \"no message found\") \
          within {boundMs} ms, observed {last}"
      IO.sleep 100
    match ← Nats.JetStream.Admin.Client.getMessage client stream { seq := some seq64 } with
    | .ok stored =>
      last := s!"a stored message on subject {repr stored.subject} at sequence \
        {stored.seq.toNat}"
    | .error (.apiError error) =>
      if error.code == 404 && error.err_code == some (10037 : UInt16) &&
          error.description == some "no message found" then
        gone := true
      else
        throw s!"{label}: expected .error (.apiError 404/10037 \
          \"no message found\"), observed error: {describeError (.apiError error)}"
    | .error error =>
      throw s!"{label}: expected .error (.apiError 404/10037 \
        \"no message found\"), observed error: {describeError error}"
    attempt := attempt + 1
  if !gone then
    throw s!"{label}: expected .error (.apiError 404/10037 \"no message found\") \
      within {maxAttempts} attempts, observed {last}"

/-- One raw `Nats-TTL` request: build a header block with only `Nats-TTL` and
classify the returned reply through the public publish-outcome classifier. -/
private def rawTtlOutcome (tcp : TransportBridge.Client) (label value : String) :
    ExceptT String IO Nats.JetStream.Submit.PublishOutcome := do
  let block : Nats.Headers.HeaderBlock :=
    { fields := [(Nats.Wire.viewOfString Nats.JetStream.Ttl.header,
                  Nats.Wire.viewOfString value)] }
  match ← TransportBridge.Client.request tcp "ad17.ttl.raw" "raw".toUTF8 5000
      (some block) with
  | .error error =>
    throw s!"{label}: the raw publish request failed: {repr error}"
  | .ok result =>
    match Nats.JetStream.Submit.publishOutcomeOfResult? result with
    | .error message =>
      throw s!"{label}: the raw reply is not a publish acknowledgement: {message}"
    | .ok outcome => pure outcome

/-- The live scenario: create the three streams, check typed client-side
refusals before exchange, observe TTL expiry and the no-TTL control, the
`max_age` bound, the disabled-stream refusal and non-TTL control, and the raw
malformed-TTL refusals. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  -- Stream fixtures.
  for (label, jsonText) in [
      ("the AD17_TTL stream fixture", ttlStreamConfigJson),
      ("the AD17_AGE stream fixture", ageStreamConfigJson),
      ("the AD17_OFF stream fixture", offStreamConfigJson)] do
    let config ← decodeStreamConfig label jsonText
    let created ← createStream client s!"{label} create" config
    checkEq s!"{label} create response name" config.name created.config.name

  -- Typed client-side refusals before any exchange, with the stored count
  -- unchanged.
  let preCount ← infoCount client "the AD17_TTL pre-refusal count" ttlStream
  checkEq "the AD17_TTL pre-refusal count" 0 preCount

  let zeroOutcome ← publishWithAckResult tcp "the AD17 zero-TTL publishWithAck refusal"
    "ad17.ttl.never" "x" "ad17-zero" (some 0)
  checkClientRefusal "the AD17 zero-TTL publishWithAck refusal" zeroOutcome
  let afterZero ← infoCount client "the AD17_TTL count after zero-TTL refusal" ttlStream
  checkEq "the AD17_TTL count after zero-TTL refusal" 0 afterZero

  let badSubmission : Nats.JetStream.Submit.Submission :=
    { subject := "ad17.ttl.never", payload := "x".toUTF8,
      messageId := "ad17-submit-ttl", ttlNs := some 500000000 }
  let submitOutcome ←
    match ← captureSubmit tcp badSubmission "_INBOX.AD17.refusal" 500 with
    | some result => pure result
    | none => throw "the AD17 sub-second submit returned no result"
  checkClientRefusal "the AD17 sub-second submit refusal" submitOutcome
  let afterSubmit ← infoCount client "the AD17_TTL count after submit refusal" ttlStream
  checkEq "the AD17_TTL count after submit refusal" 0 afterSubmit

  -- AD17_TTL: no-TTL control survives; the 1 s TTL message is stored and
  -- expires to the typed missing-message error.
  let controlSeq ← publishStored tcp "the AD17_TTL control publish"
    "ad17.ttl.control" "control" "ad17-control" ttlStream none
  checkStoredMessage client "the AD17_TTL immediate control read" ttlStream
    controlSeq "ad17.ttl.control" "control"

  let ttlSeq ← publishStored tcp "the AD17_TTL 1s TTL publish"
    "ad17.ttl.expire" "ttl" "ad17-ttl" ttlStream (some 1000000000)
  checkStoredMessage client "the AD17_TTL immediate TTL read" ttlStream
    ttlSeq "ad17.ttl.expire" "ttl"

  let ttlDeadline ← IO.monoMsNow
  let ttlDeadline := ttlDeadline + 5000
  pollToMessageGone client "the AD17_TTL expiry poll" ttlStream ttlSeq
    ttlDeadline 50 5000

  checkStoredMessage client "the AD17_TTL surviving control read" ttlStream
    controlSeq "ad17.ttl.control" "control"
  let ttlCount ← infoCount client "the AD17_TTL post-expiry count" ttlStream
  checkEq "the AD17_TTL post-expiry count" 1 ttlCount

  -- AD17_AGE: a 60 s TTL on a 2 s max_age stream is accepted, stored, and
  -- expires to the typed missing-message error, leaving the stream empty.
  let boundedSeq ← publishStored tcp "the AD17_AGE 60s TTL publish"
    "ad17.age.bounded" "bounded" "ad17-bounded" ageStream
    (some 60000000000)
  checkStoredMessage client "the AD17_AGE immediate read" ageStream
    boundedSeq "ad17.age.bounded" "bounded"
  let ageDeadline ← IO.monoMsNow
  let ageDeadline := ageDeadline + 8000
  pollToMessageGone client "the AD17_AGE expiry poll" ageStream boundedSeq
    ageDeadline 80 8000
  let ageCount ← infoCount client "the AD17_AGE post-expiry count" ageStream
  checkEq "the AD17_AGE post-expiry count" 0 ageCount

  -- AD17_OFF: the TTL publish is refused with typed 400/10166 and stores
  -- nothing; the no-TTL control is stored on the same stream.
  let refusedRaw ← publishWithAckResult tcp "the AD17_OFF TTL publish"
    "ad17.off.a" "refused" "ad17-off" (some 1000000000)
  let refusedOutcome ←
    match refusedRaw with
    | .error message =>
      throw s!"the AD17_OFF TTL publish: expected a typed refusal outcome, \
        observed error: {message}"
    | .ok outcome => pure outcome
  checkRefusedOutcome "the AD17_OFF TTL refusal" refusedOutcome 400 10166
    "per-message TTL is disabled"
  let offZeroCount ← infoCount client "the AD17_OFF post-refusal count" offStream
  checkEq "the AD17_OFF post-refusal count" 0 offZeroCount

  let _plainSeq ← publishStored tcp "the AD17_OFF non-TTL control publish"
    "ad17.off.b" "plain" "ad17-off-plain" offStream none
  let offCount ← infoCount client "the AD17_OFF post-control count" offStream
  checkEq "the AD17_OFF post-control count" 1 offCount

  -- AD17_TTL raw malformed Nats-TTL literals: each produces typed 400/10165
  -- and leaves the stored count unchanged across the four attempts.
  let rawBaseCount ← infoCount client "the AD17_TTL pre-raw count" ttlStream
  checkEq "the AD17_TTL pre-raw count" 1 rawBaseCount
  for literal in ["-1", "0", "500ms", "bogus"] do
    let label := s!"the AD17 raw Nats-TTL {repr literal} refusal"
    let outcome ← rawTtlOutcome tcp label literal
    checkRefusedOutcome label outcome 400 10165 "invalid per-message TTL"
    let rawCount ← infoCount client s!"{label} stored count" ttlStream
    checkEq s!"{label} stored count" rawBaseCount rawCount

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

/-- Run the pure Ttl/Submit assertions first, then the live scenario, and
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
        live (JetStreamAdmin.client tcp) tcp) with
    | .ok () =>
      IO.println s!"PASS  {checkName}"
      return 0
    | .error message =>
      IO.println s!"FAIL  {checkName}\n      {message}"
      return 1

end JetStreamAdminAD17Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD17Contract.run args)
