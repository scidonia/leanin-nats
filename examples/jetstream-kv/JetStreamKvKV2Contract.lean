/-
  KV2: create-if-absent keeps a nonmatching API error as the generic typed
  error, refuses an existing key with the typed sequence conflict, and leaves
  the original value stored.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `createIfAbsent` and `get`
  results against the loopback JetStream broker; the conflict and generic-error
  assertions inspect the typed mutation-error variant and every modeled
  `ApiError` field.  The stream-admin request that creates the small fixture
  stream is setup, not a caller operation.
  Given: bucket `KV2B`; key `alpha` absent before the first create; two
  distinct byte payloads; a fixture stream `KV_KV2SMALL` over
  `$KV.KV2SMALL.>` with `max_msg_size` 16, created through the same LeanIn
  transport.
  When: create-if-absent `"KV2SMALL" "oversize"` with a 64-byte payload and
  assert the generic API error before continuing; then create-if-absent
  `alpha` with the first payload, get the key, create-if-absent it again with
  the second payload, then get it again.
  Then: the oversized fixture call is `.error (.apiError e)`, not
  `.conflict`, with `e.code = 400`, `e.err_code = some 10054` and
  `e.description = some "message size exceeds maximum allowed"`; the first
  ordinary call is `.ok firstAck` (the affirmative control that the operation
  accepts an absent key) and the get is `.ok firstStored` with the key's
  subject, that acknowledgement's sequence and the first payload; the second
  call is `.error (.conflict e)` with `e.code = 400`,
  `e.err_code = some 10071` and
  `e.description = some s!"wrong last sequence: {firstAck.seq}"`; and the
  final get is `.ok stillStored` with the original sequence and bytes.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client
import Nats.JetStream.Api.Stream

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV2Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: create-if-absent keeps a nonmatching API error as .apiError and refuses an existing key with the typed (400, 10071) sequence conflict, retaining each full ApiError"

/-- The bucket this scenario creates. -/
private def bucketName : String := "KV2B"

/-- The key this scenario creates once and then tries to create again. -/
private def alpha : String := "alpha"

/-- The bucket of the small fixture stream, whose publish subject is limited
to 16 bytes. -/
private def fixtureBucket : String := "KV2SMALL"

/-- The key of the oversize fixture publish. -/
private def fixtureKey : String := "oversize"

/-- The fixture stream's admin-create subject. -/
private def fixtureSubject : String := "$JS.API.STREAM.CREATE.KV_KV2SMALL"

/-- The fixture stream's admin-create body, exactly as the decision record
states it: the stream name, its subject filter and a 16-byte maximum message
size. -/
private def fixtureBody : ByteArray :=
  "{\"name\":\"KV_KV2SMALL\",\"subjects\":[\"$KV.KV2SMALL.>\"],\"max_msg_size\":16}".toUTF8

/-- The fixture publish payload: exactly 64 ASCII `x` bytes, so the payload
alone exceeds the fixture stream's 16-byte maximum. -/
private def fixturePayload : ByteArray :=
  (String.ofList (List.replicate 64 'x')).toUTF8

/-- The bytes the first ordinary create submits. -/
private def firstPayload : ByteArray :=
  "KV2 first payload: 7 × 3 = 21 — ✓".toUTF8

/-- The bytes the refused second create submits. -/
private def secondPayload : ByteArray :=
  "KV2 second payload: 6 × 4 = 24 — ✗".toUTF8

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The bytes of a value as printable text with their exact size. -/
private def describeBytes (bytes : ByteArray) : String :=
  s!"{bytes.size} bytes {repr (String.fromUTF8? bytes)}"

/-- A stored message as its structured fields. -/
private def describeStored (message : Get.StoredMessage) : String :=
  s!"subject {repr message.subject}, seq {message.seq.toNat}, \
     data {describeBytes message.data}"

/-- Why a bucket-create produced no stream description, in words. -/
private def describeCreateError : Client.CreateError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a write produced no acknowledgement, in words. -/
private def describeMutationError : Client.MutationError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .conflict error => s!"conflict: {repr error}"

/-- Why a get produced no value, in words. -/
private def describeGetError : Client.GetError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .streamNotFound error => s!"stream not found: {repr error}"
  | .badRequest error => s!"bad request: {repr error}"
  | .apiError error => s!"API error: {repr error}"
  | .missing (.noMessage error) => s!"missing, no message: {repr error}"
  | .missing (.deleted message) => s!"missing, deleted tombstone: {describeStored message}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Create the small fixture stream through the transport's stream-admin
request.

This is setup, not a caller operation: a transport failure, a request without
an answer, a reply that does not decode as a stream-create response, or a
refusal is the run's own failure rather than an assertion the scenario makes.
-/
private def ensureSmallStream (tcp : TransportBridge.Client) :
    IO (Except String Unit) := do
  match ← TransportBridge.Client.request tcp fixtureSubject fixtureBody with
  | .error error =>
    return .error s!"the KV_KV2SMALL fixture stream admin request failed: {repr error}"
  | .ok (.error error) =>
    return .error s!"the KV_KV2SMALL fixture stream admin request settled without \
      an answer: {repr error}"
  | .ok (.ok message) =>
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      return .error s!"the KV_KV2SMALL fixture stream admin reply is not UTF-8 \
        text: {message.payload.size} bytes"
    | some text =>
      match Api.Stream.CreateResult.ofJsonString? text with
      | .error message =>
        return .error s!"the KV_KV2SMALL fixture stream create reply did not \
          decode: {message}"
      | .ok (.error error) =>
        return .error s!"the KV_KV2SMALL fixture stream create was refused: {repr error}"
      | .ok (.ok _) => return .ok ()

/-- The scenario: the small fixture stream's negative control first, then one
caller's create-if-absent, get, second create-if-absent and get, in that order,
through the same public client. -/
private def exercise (client : KvClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  ensureSmallStream tcp

  let keySubject := Key.subject bucketName alpha

  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  -- The negative control: a nonmatching API error stays the generic typed
  -- error, with every modeled field read from the same returned `ApiError`.
  match ← Client.createIfAbsent client fixtureBucket fixtureKey fixturePayload with
  | .ok ack =>
    throw s!"the oversized fixture create-if-absent: expected \
      `.error (.apiError ...)` with code 400, err_code 10054 and description \
      \"message size exceeds maximum allowed\", observed \
      `.ok (stream {repr ack.stream}, seq {ack.seq})`"
  | .error (.apiError error) => do
    checkEq "the oversize API error's code" (400 : Int) error.code
    checkEq "the oversize API error's err_code" (some (10054 : UInt16)) error.err_code
    checkEq "the oversize API error's description"
      (some "message size exceeds maximum allowed") error.description
  | .error other =>
    throw s!"the oversized fixture create-if-absent: expected \
      `.error (.apiError ...)` with code 400, err_code 10054 and description \
      \"message size exceeds maximum allowed\", observed {describeMutationError other}"

  -- The affirmative control: the same operation accepts an absent key.
  let firstAck ←
    match ← Client.createIfAbsent client bucketName alpha firstPayload with
    | .ok ack => pure ack
    | .error error => throw s!"the first create-if-absent of the absent key failed: \
        expected `.ok ack`, observed {describeMutationError error}"

  let firstStored ←
    match ← Client.get client bucketName alpha with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the value read after the first create-if-absent failed: \
               expected a stored value, observed {describeGetError error}"
  checkEq "the first stored value's subject" keySubject firstStored.subject
  checkEq "the first stored value's sequence" firstAck.seq firstStored.seq.toNat
  if firstStored.data != firstPayload then
    checkEq "the first stored value's bytes" firstPayload firstStored.data

  -- The refusal: the structured pair is the client's typed conflict, and the
  -- description is the broker's exact sequence report for this stored value.
  match ← Client.createIfAbsent client bucketName alpha secondPayload with
  | .ok ack =>
    throw s!"the second create-if-absent over the stored key: expected \
      `.error (.conflict ...)` with code 400, err_code 10071 and description \
      {repr (some s!"wrong last sequence: {firstAck.seq}")}, observed \
      `.ok (stream {repr ack.stream}, seq {ack.seq})`"
  | .error (.conflict error) => do
    checkEq "the conflict's error code" (400 : Int) error.code
    checkEq "the conflict's error err_code" (some (10071 : UInt16)) error.err_code
    checkEq "the conflict's error description"
      (some s!"wrong last sequence: {firstAck.seq}") error.description
  | .error other =>
    throw s!"the second create-if-absent over the stored key: expected \
      `.error (.conflict ...)` with code 400, err_code 10071 and description \
      {repr (some s!"wrong last sequence: {firstAck.seq}")}, observed \
      {describeMutationError other}"

  -- The refused write did not replace the stored value.
  let stillStored ←
    match ← Client.get client bucketName alpha with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the value read after the refused create-if-absent failed: \
               expected a stored value, observed {describeGetError error}"
  checkEq "the still-stored value's sequence" firstAck.seq stillStored.seq.toNat
  if stillStored.data != firstPayload then
    checkEq "the still-stored value's bytes" firstPayload stillStored.data

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_KV_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_KV_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_KV_PORT")

/-- Run the scenario once and return the process status.  A connection or
setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamKv.withClient port
      (fun tcp => exercise (JetStreamKv.client tcp) tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV2Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV2Contract.run args)
