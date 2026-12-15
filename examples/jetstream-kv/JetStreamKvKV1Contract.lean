/-
  KV1: a caller creates a bucket, puts bytes under a key, reads them back with
  the acknowledgement's sequence, and reads a never-written and a deleted key
  as missing.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `put`, `get` and `delete`
  results against the loopback JetStream broker.
  Given: bucket `KV1B` created with history 3 and file storage; a submitted
  payload; key `alpha` initially unwritten, as is key `beta`.
  When: create the bucket, put the payload under `alpha`, get `alpha`, get
  never-written `beta`, delete `alpha`, then get `alpha` again.
  Then: the create succeeds with the requested stream settings; the put is
  `.ok ack` and the get is `.ok stored` with the key's subject, the
  acknowledgement's sequence and the submitted bytes; the never-written key is
  `.missing (.noMessage ...)` with the server's `(404, 10037)` pair; the delete
  returns `.ok deleteAck` on the bucket's stream; and the deleted key is
  `.missing (.deleted ...)` whose tombstone sequence is that acknowledgement's
  sequence.  The pre-delete value read is the affirmative control for the same
  get detector.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV1Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: create a bucket, put bytes under a key, read them back with the acknowledgement's sequence, and read a never-written and a deleted key as missing"

/-- The bucket this scenario creates. -/
private def bucketName : String := "KV1B"

/-- The key this scenario writes, deletes, and reads again. -/
private def alpha : String := "alpha"

/-- The key this scenario never writes. -/
private def beta : String := "beta"

/-- The bytes the caller submits; they survive the wire's base64 round trip
unchanged. -/
private def payload : ByteArray := "KV1 value bytes: 7 × 3 = 21 — ✓".toUTF8

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName, history := 3, storage := .file }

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

/-- Fail with the expected and observed values, without a generic rendering. -/
private def checkWith (label expected observed : String) : ExceptT String IO Unit :=
  throw s!"{label}: expected {expected}, observed {observed}"

/-- The scenario: one caller's create, put, two gets, delete and get, in that
order, through the same public client. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  let streamName : String := (BucketConfig.streamConfig config).name
  let keySubject := Key.subject bucketName alpha
  let betaSubject := Key.subject bucketName beta

  -- The bucket create: the returned configuration carries the requested
  -- bucket settings.
  let response ←
    match ← Client.createBucket client config with
    | .ok response => pure response
    | .error error => throw s!"the bucket create failed: {describeCreateError error}"
  let expected := BucketConfig.streamConfig config
  checkEq "the created stream's name" expected.name response.config.name
  checkEq "the created stream's subject filter" expected.subjects response.config.subjects
  checkEq "the created stream's retention" expected.retention response.config.retention
  checkEq "the created stream's storage" expected.storage response.config.storage
  checkEq "the created stream's max_msgs_per_subject"
    (Int.ofNat config.history) response.config.max_msgs_per_subject
  checkEq "the created stream's discard" expected.discard response.config.discard

  -- The put: one acknowledgement, whose sequence the read must agree with.
  let ack ←
    match ← Client.put client bucketName alpha payload with
    | .ok ack => pure ack
    | .error error => throw s!"the put of {repr alpha} failed: {describeMutationError error}"

  -- The affirmative control for the get detector: the same get returns the
  -- stored value before the key is deleted.
  let stored ←
    match ← Client.get client bucketName alpha with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the value read of {repr alpha} before deletion failed: \
               expected a stored value, observed {describeGetError error}"
  checkEq "the stored value's subject" keySubject stored.subject
  checkEq "the stored value's sequence" ack.seq stored.seq.toNat
  if stored.data != payload then
    checkWith "the stored value's bytes" (describeBytes payload) (describeBytes stored.data)

  -- The never-written key: the server's own no-message answer.
  match ← Client.get client bucketName beta with
  | .ok stored =>
    checkWith s!"the never-written key {repr beta} (subject {repr betaSubject})"
      "`.error (.missing (.noMessage ...))` with code 404 and err_code 10037"
      s!"a stored value {describeStored stored}"
  | .error (.missing (.noMessage error)) => do
    checkEq "the never-written key's error code" (404 : Int) error.code
    checkEq "the never-written key's error err_code" (some (10037 : UInt16)) error.err_code
  | .error other =>
    checkWith s!"the never-written key {repr beta}"
      "`.error (.missing (.noMessage ...))` with code 404 and err_code 10037"
      (describeGetError other)

  -- The delete: its tombstone acknowledgement names the bucket's stream.
  let deleteAck ←
    match ← Client.delete client bucketName alpha with
    | .ok ack => pure ack
    | .error error => throw s!"the delete of {repr alpha} failed: {describeMutationError error}"
  checkEq "the delete acknowledgement's stream" streamName deleteAck.stream

  -- The deleted key: read through the same get, the tombstone is missing.
  match ← Client.get client bucketName alpha with
  | .ok stored =>
    checkWith s!"the deleted key {repr alpha}" 
      s!"`.error (.missing (.deleted ...))` whose tombstone sequence is the delete \
         acknowledgement's {deleteAck.seq}"
      s!"a stored value {describeStored stored}"
  | .error (.missing (.deleted deleted)) => do
    checkEq "the deleted key's tombstone sequence" deleteAck.seq deleted.seq.toNat
  | .error other =>
    checkWith s!"the deleted key {repr alpha}"
      s!"`.error (.missing (.deleted ...))` whose tombstone sequence is the delete \
         acknowledgement's {deleteAck.seq}"
      (describeGetError other)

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
  match ← JetStreamKv.withClient port (fun tcp => exercise (JetStreamKv.client tcp)) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV1Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV1Contract.run args)
