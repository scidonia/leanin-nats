/-
  KV5: a key watch starts at the caller's sequence, returns alpha's selected
  post-watch put, and excludes a beta-only publish.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `watch`, `put` and `watchNext`
  results against the loopback JetStream broker.
  Given: bucket `KV5B` created with history 3 and file storage; an earlier
  alpha value written before the watch with the distinct pre-watch payload; a
  key-target watch named `KV5WATCH` over key `alpha`, created at stream
  sequence 2; a distinct selected alpha payload and a beta payload.
  When: create the bucket, put the pre-watch alpha value, create the watch at
  start sequence 2, put the selected alpha value, pull once and verify that
  entry, put beta, then pull once more from the same watch.
  Then: the first pull is the selected post-watch alpha put, with `streamSeq`
  equal to the selected put's acknowledgement `seq` and to the requested start
  sequence 2, and not the pre-watch put's sequence; subject
  `$KV.KV5B.alpha`, the selected alpha payload bytes — which differ from the
  pre-watch payload — and kind `.put`. The pull after the beta-only publish
  returns `none` within the bounded wait, because the watch filters one key.
  The selected alpha entry is the affirmative control for the same delivery
  detector whose absence the beta assertion states.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV5Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a key watch starts at the caller's sequence and returns alpha's put, not a beta-only publish"

/-- The bucket this scenario watches. -/
private def bucketName : String := "KV5B"

/-- The watched key. -/
private def alpha : String := "alpha"

/-- The key the watch must not deliver. -/
private def beta : String := "beta"

/-- The watch consumer's name. -/
private def consumer : String := "KV5WATCH"

/-- The stream sequence the watch starts at: the selected put's sequence,
after the pre-watch put. -/
private def startSequence : Nat := 2

/-- The bytes of the alpha value written before the watch is created. -/
private def preWatchPayload : ByteArray := "KV5 pre-watch alpha payload".toUTF8

/-- The bytes the caller puts under the watched key after the watch exists. -/
private def alphaPayload : ByteArray := "KV5 alpha payload".toUTF8

/-- The bytes the caller puts under the excluded key. -/
private def betaPayload : ByteArray := "KV5 beta payload".toUTF8

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName, history := 3, storage := .file }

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

/-- Fail unless `observed` differs from `forbidden`, naming both. -/
private def checkNe {α : Type} [BEq α] [Repr α] (label : String)
    (forbidden observed : α) : ExceptT String IO Unit :=
  if forbidden == observed then
    throw s!"{label}: expected a value other than {repr forbidden}, \
             observed {repr observed}"
  else
    pure ()

/-- Fail with the expected and observed values already rendered. -/
private def checkWith (label expected observed : String) : ExceptT String IO Unit :=
  throw s!"{label}: expected {expected}, observed {observed}"

/-- Fail unless the delivered entry is the selected post-watch write: its
stream sequence is the selected put's acknowledgement, the watch was asked to
start at that sequence, and the sequence is not the pre-watch put's; its
subject, payload bytes and kind are the selected write's, and its bytes are
not the pre-watch value's. -/
private def checkSelectedEntry (expected : ExpectedEntry) (selectedSeq : Nat)
    (preWatchSeq : Nat) (observed : Watch.Entry) : ExceptT String IO Unit := do
  checkEq "the first watched entry's stream sequence"
    expected.streamSeq observed.streamSeq
  checkEq "the watch's start sequence, the selected put's acknowledgement"
    selectedSeq expected.streamSeq
  checkNe "the first watched entry's stream sequence, distinct from the \
    pre-watch put's" preWatchSeq observed.streamSeq
  checkEq "the first watched entry's subject" expected.subject observed.subject
  if expected.payload != observed.payload then
    checkWith "the first watched entry's payload bytes"
      (describeBytes expected.payload) (describeBytes observed.payload)
  checkNe "the first watched entry's payload bytes, distinct from the \
    pre-watch put's" (describeBytes preWatchPayload) (describeBytes observed.payload)
  checkEq "the first watched entry's kind" expected.kind observed.kind

/-- Pull one entry from the watch, failing when the bounded pull reports no
entry or its own error. -/
private def nextEntry (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Watch.Entry := do
  match ← Client.watchNext client handle with
  | .error error =>
    throw s!"{label}: expected one delivered entry, observed {describeNextError error}"
  | .ok none =>
    throw s!"{label}: expected one delivered entry, observed no entry within \
             the bounded wait"
  | .ok (some observed) => pure observed

/-- The scenario: one caller's bucket create, pre-watch alpha put, key-watch
create at the selected sequence, selected alpha put and pull, then a beta put
and the same watch's next pull, through the same public client. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  let alphaSubject := Key.subject bucketName alpha

  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  -- The pre-watch value sits at the bucket's first sequence, before the watch
  -- exists; the watch must start after it.
  let preWatchAck ←
    match ← Client.put client bucketName alpha preWatchPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the pre-watch put of {repr alpha} failed: expected `.ok ack`, \
               observed {describeMutationError error}"

  let handle ←
    match ← Client.watch client bucketName consumer (.key alpha) startSequence with
    | .ok handle => pure handle
    | .error error =>
      throw s!"the key watch creation failed: expected a watch handle, \
               observed {describeConsumerError error}"

  -- The affirmative control: the watched key's selected put is delivered.
  let selectedAck ←
    match ← Client.put client bucketName alpha alphaPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the put of {repr alpha} failed: expected `.ok ack`, observed \
               {describeMutationError error}"
  let selected ← nextEntry client handle "the watched key's entry"
  checkSelectedEntry
    { streamSeq := selectedAck.seq
      subject := alphaSubject
      payload := alphaPayload
      kind := .put }
    startSequence preWatchAck.seq selected

  -- The beta-only publish must not reach this one-key watch.
  let betaAck ←
    match ← Client.put client bucketName beta betaPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the put of {repr beta} failed: expected `.ok ack`, observed \
               {describeMutationError error}"
  match ← Client.watchNext client handle with
  | .ok none => pure ()
  | .ok (some entry) =>
    throw s!"the pull after the beta-only publish at sequence {betaAck.seq}: \
      expected the one-key watch to return none within the bounded wait, \
      observed a delivered {describeEntry entry}"
  | .error error =>
    throw s!"the pull after the beta-only publish at sequence {betaAck.seq}: \
      expected the one-key watch to return none within the bounded wait, \
      observed {describeNextError error}"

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

end JetStreamKvKV5Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV5Contract.run args)
