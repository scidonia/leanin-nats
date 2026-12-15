/-
  KV4: a bucket watch created before any write returns the put, delete and
  purge entries in broker order, each bound to its own operation.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `watch`, `put`, `delete`,
  `purge`, `watchNext` and `stopWatch` results against the loopback JetStream
  broker.
  Given: bucket `KV4B` created with history 4 and file storage; a bucket-target
  watch named `KV4WATCH` created at stream sequence 1 before any publish; key
  `alpha`; one submitted put payload.
  When: create the bucket and the watch, put the payload under `alpha`, delete
  `alpha`, and purge `alpha` in that order, calling `watchNext` once after each
  acknowledgement, then stop the watch.
  Then: the first `watchNext` is the put entry, with `streamSeq` equal to the
  put acknowledgement's `seq`, subject `$KV.KV4B.alpha`, the submitted payload
  bytes and kind `.put`; the second is the delete entry, with `streamSeq` equal
  to the delete acknowledgement's `seq`, the same subject, the submitted
  `ByteArray.empty` and kind `.delete`; the third is the purge entry, with
  `streamSeq` equal to the purge acknowledgement's `seq`, the same subject, the
  submitted `ByteArray.empty` and kind `.purge`; and `stopWatch` succeeds.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV4Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a bucket watch started at sequence 1 returns the put, delete and purge entries in broker order"

/-- The bucket this scenario watches. -/
private def bucketName : String := "KV4B"

/-- The key this scenario writes, deletes and purges. -/
private def alpha : String := "alpha"

/-- The watch consumer's name. -/
private def consumer : String := "KV4WATCH"

/-- The stream sequence the watch starts at: the first message the fresh
stream will store. -/
private def startSequence : Nat := 1

/-- The bytes the caller puts; they survive the wire's base64 round trip
unchanged. -/
private def putPayload : ByteArray := "KV4 put payload".toUTF8

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName, history := 4, storage := .file }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The relations this scenario binds for one delivered entry: the stream
sequence of the operation's own acknowledgement, the key's subject, the
submitted payload bytes and the operation kind. -/
private structure ExpectedEntry where
  streamSeq : Nat
  subject : String
  payload : ByteArray
  kind : Watch.Kind

/-- The bytes of a value as printable text with their exact size. -/
private def describeBytes (bytes : ByteArray) : String :=
  s!"{bytes.size} bytes {repr (String.fromUTF8? bytes)}"

/-- A delivered entry as its structured fields. -/
private def describeEntry (entry : Watch.Entry) : String :=
  s!"subject {repr entry.subject}, seq {entry.streamSeq}, \
     kind {repr entry.kind}, data {describeBytes entry.payload}"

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

/-- Why a consumer administration exchange produced no typed result, in
words. -/
private def describeConsumerError : Client.ConsumerError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why one bounded pull produced no entry, in words. -/
private def describeNextError : Client.NextError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed delivery: {message}"
  | .consumerDeleted => "the consumer was deleted"
  | .unexpectedStatus status => s!"unexpected status: {repr status}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail with the expected and observed values already rendered. -/
private def checkWith (label expected observed : String) : ExceptT String IO Unit :=
  throw s!"{label}: expected {expected}, observed {observed}"

/-- Fail unless the entry carries the expected acknowledgement sequence,
subject, payload bytes and kind. -/
private def checkEntry (label : String) (expected : ExpectedEntry)
    (observed : Watch.Entry) : ExceptT String IO Unit := do
  checkEq s!"{label}'s stream sequence" expected.streamSeq observed.streamSeq
  checkEq s!"{label}'s subject" expected.subject observed.subject
  if expected.payload != observed.payload then
    checkWith s!"{label}'s payload bytes"
      (describeBytes expected.payload) (describeBytes observed.payload)
  checkEq s!"{label}'s kind" expected.kind observed.kind

/-- Pull one entry from the watch and fail unless it carries the expected
relations. -/
private def expectEntry (client : KvClient) (handle : Watch.Handle)
    (label : String) (expected : ExpectedEntry) : ExceptT String IO Unit := do
  match ← Client.watchNext client handle with
  | .error error =>
    throw s!"{label}: expected one delivered entry, observed {describeNextError error}"
  | .ok none =>
    throw s!"{label}: expected one delivered entry, observed no entry within \
             the bounded wait"
  | .ok (some observed) => checkEntry label expected observed

/-- The scenario: one caller's bucket create, watch create, put, delete and
purge, one pull after each write, then the watch stop, through the same public
client. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  let keySubject := Key.subject bucketName alpha

  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  -- The watch exists before the first write, so the entries it delivers are
  -- the operations this scenario submits.
  let handle ←
    match ← Client.watch client bucketName consumer .bucket startSequence with
    | .ok handle => pure handle
    | .error error =>
      throw s!"the bucket watch creation failed: expected a watch handle, \
               observed {describeConsumerError error}"

  let putAck ←
    match ← Client.put client bucketName alpha putPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the put of {repr alpha} failed: expected `.ok ack`, observed \
               {describeMutationError error}"
  expectEntry client handle "the first watched entry"
    { streamSeq := putAck.seq
      subject := keySubject
      payload := putPayload
      kind := .put }

  let deleteAck ←
    match ← Client.delete client bucketName alpha with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the delete of {repr alpha} failed: expected `.ok ack`, observed \
               {describeMutationError error}"
  expectEntry client handle "the second watched entry"
    { streamSeq := deleteAck.seq
      subject := keySubject
      payload := ByteArray.empty
      kind := .delete }

  let purgeAck ←
    match ← Client.purge client bucketName alpha with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the purge of {repr alpha} failed: expected `.ok ack`, observed \
               {describeMutationError error}"
  expectEntry client handle "the third watched entry"
    { streamSeq := purgeAck.seq
      subject := keySubject
      payload := ByteArray.empty
      kind := .purge }

  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"stopping the watch failed: expected the consumer delete to \
             succeed, observed {describeConsumerError error}"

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

end JetStreamKvKV4Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV4Contract.run args)
