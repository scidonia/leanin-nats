/-
  KV8: a fresh bucket's reader connection starts a bucket-target watch and a
  one-key watch at stream sequence 1 before a second, writer connection is
  opened; the writer's put/delete/purge sequence, selected key put, other key
  put and sentinel put arrive bucket-wide in writer order, the key watch
  delivers only the selected put, and both watches and both connections close.

  The reader pulls the bucket watch's next entry immediately after each
  acknowledged write, in the same order, so the alpha put and delete entries
  are observed before the purge's `Nats-Rollup: sub` removes the subject's
  earlier revisions.  The writer still publishes the whole sequence and then
  closes, and the bucket pull loop still ends on the sentinel entry's subject
  rather than on a clock.

  Actor: a caller using the public `JetStreamKv.client` through this driver,
  invoked by the example's `scripts/test.sh` route.
  Boundary: the caller's public `createBucket`, `watch`, `put`, `delete`,
  `purge`, `watchNext` and `stopWatch` results, run over the two connections
  `JetStreamKv.withClient` owns, against the loopback JetStream broker; the
  watches are created on the reader connection before the writer connection
  exists, and the assertions read only those public results.
  Given: bucket `KV8B` created with history 4 and file storage; a bucket-target
  watch named `KV8BUCKET` and a `KV8KEY` watch over key `selected`, both at
  stream sequence 1, created on the reader connection; a distinct writer
  connection; keys `alpha`, `selected`, `other` and `sentinel`.
  When: the writer puts, deletes and purges `alpha`, puts the selected value
  under `selected`, puts a different value under `other`, and puts the
  sentinel value under `sentinel`, then closes; the reader pulls the bucket
  watch's next entry after each acknowledgement.
  Then: the bucket watch delivers the six entries in writer-operation order,
  each with `streamSeq` equal to its own operation acknowledgement's `seq`,
  its key's subject, the submitted payload bytes and its kind, and the loop
  stops on the sentinel entry's subject; the key watch delivers the selected
  put with those relations and returns `none` within its bounded wait after
  the other key's publish; both `stopWatch` calls succeed; and both the writer
  and the reader connection close successfully.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV8Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: bucket and key watches created before a second connection's writes deliver the writer's operations in order and filter by key"

/-- The bucket this scenario watches. -/
private def bucketName : String := "KV8B"

/-- The key the writer puts, deletes and purges. -/
private def alpha : String := "alpha"

/-- The key the one-key watch selects. -/
private def selectedKey : String := "selected"

/-- The key the one-key watch must exclude. -/
private def otherKey : String := "other"

/-- The key whose put ends the bucket watch's deterministic loop. -/
private def sentinelKey : String := "sentinel"

/-- The bucket watch consumer's name. -/
private def bucketConsumer : String := "KV8BUCKET"

/-- The key watch consumer's name. -/
private def keyConsumer : String := "KV8KEY"

/-- The stream sequence both watches start at: the fresh stream's first
message. -/
private def startSequence : Nat := 1

/-- The bytes the writer puts under `alpha`. -/
private def putPayload : ByteArray := "KV8 alpha put payload".toUTF8

/-- The bytes the writer puts under the watched key. -/
private def selectedPayload : ByteArray := "KV8 selected payload".toUTF8

/-- The bytes the writer puts under the excluded key. -/
private def otherPayload : ByteArray := "KV8 other payload".toUTF8

/-- The bytes the writer puts under the sentinel key. -/
private def sentinelPayload : ByteArray := "KV8 sentinel payload".toUTF8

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

/-- One writer operation and the bucket entry it must produce. -/
private structure WriteStep where
  label : String
  subject : String
  payload : ByteArray
  kind : Watch.Kind
  write : KvClient → ExceptT String IO Nat

/-- The bytes of a value as printable text with its exact size. -/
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

/-- Pull one entry from a watch, failing when the bounded pull reports no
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

/-- Create one named watch and fail with the typed reason unless the
consumer-create succeeded. -/
private def createWatch (client : KvClient) (consumer : String)
    (target : Watch.Target) (startSequence : Nat) (label : String) :
    ExceptT String IO Watch.Handle := do
  match ← Client.watch client bucketName consumer target startSequence with
  | .ok handle => pure handle
  | .error error =>
    throw s!"{label} creation failed: expected a watch handle, observed \
             {describeConsumerError error}"

/-- Stop one watch and fail unless the consumer delete succeeded. -/
private def stopWatch (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"stopping {label} failed: expected the consumer delete to \
             succeed, observed {describeConsumerError error}"

/-- Put `payload` under `key` and return the acknowledgement's sequence. -/
private def putSequence (client : KvClient) (key : String) (payload : ByteArray)
    (label : String) : ExceptT String IO Nat := do
  match ← Client.put client bucketName key payload with
  | .ok ack => pure ack.seq
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Delete `key` and return the acknowledgement's sequence. -/
private def deleteSequence (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Nat := do
  match ← Client.delete client bucketName key with
  | .ok ack => pure ack.seq
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Purge `key` and return the acknowledgement's sequence. -/
private def purgeSequence (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Nat := do
  match ← Client.purge client bucketName key with
  | .ok ack => pure ack.seq
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- The writer's operations in the order it submits them, each with the
bucket entry it must produce.  The purge rolls the alpha subject up to its
marker, so the reader pulls each entry immediately after its acknowledgement
and before the next operation. -/
private def writeSteps : List WriteStep :=
  [ { label := "the bucket watch's alpha put entry"
      subject := Key.subject bucketName alpha
      payload := putPayload
      kind := .put
      write := fun writer => putSequence writer alpha putPayload "the put of alpha" }
  , { label := "the bucket watch's alpha delete entry"
      subject := Key.subject bucketName alpha
      payload := ByteArray.empty
      kind := .delete
      write := fun writer => deleteSequence writer alpha "the delete of alpha" }
  , { label := "the bucket watch's alpha purge entry"
      subject := Key.subject bucketName alpha
      payload := ByteArray.empty
      kind := .purge
      write := fun writer => purgeSequence writer alpha "the purge of alpha" }
  , { label := "the bucket watch's selected put entry"
      subject := Key.subject bucketName selectedKey
      payload := selectedPayload
      kind := .put
      write := fun writer =>
        putSequence writer selectedKey selectedPayload "the put of the selected key" }
  , { label := "the bucket watch's other put entry"
      subject := Key.subject bucketName otherKey
      payload := otherPayload
      kind := .put
      write := fun writer =>
        putSequence writer otherKey otherPayload "the put of the other key" }
  , { label := "the bucket watch's sentinel put entry"
      subject := Key.subject bucketName sentinelKey
      payload := sentinelPayload
      kind := .put
      write := fun writer =>
        putSequence writer sentinelKey sentinelPayload "the put of the sentinel key" }
  ]

/-- Submit each writer operation, then pull the bucket watch's next entry and
bind it to that operation's acknowledgement.  The loop ends when the sentinel
entry's subject arrives; a `none` from a bounded pull fails the position it
was pulled for, so the loop never waits on a clock.  Returns the six
acknowledgement sequences in write order. -/
private def writeAndExpect (writer reader : KvClient) (handle : Watch.Handle)
    (steps : List WriteStep) : ExceptT String IO (List Nat) := do
  let sentinelSubject := Key.subject bucketName sentinelKey
  let rec go : List WriteStep → List Nat → ExceptT String IO (List Nat)
    | [], _ =>
      throw "the bucket watch delivered no sentinel entry: expected the \
             sentinel put to end the loop, observed the writer's operations \
             exhausted"
    | step :: rest, collected => do
      let seq ← step.write writer
      let observed ← nextEntry reader handle step.label
      let _ ← IO.println s!"  bucket entry: {describeEntry observed}"
      checkEntry step.label
        { streamSeq := seq
          subject := step.subject
          payload := step.payload
          kind := step.kind }
        observed
      if observed.subject == sentinelSubject then
        pure ((seq :: collected).reverse)
      else
        go rest (seq :: collected)
  go steps []

/-- The scenario: one reader connection creates the bucket and both watches,
a second writer connection submits the six operations while the reader pulls
the bucket watch's matching entry after each acknowledgement, the writer
closes, then the reader asserts the key watch's selected delivery and
exclusion and stops both watches. -/
private def exercise (reader : KvClient) (port : Nat) : ExceptT String IO Unit := do
  match ← Client.createBucket reader config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  let bucketWatch ←
    createWatch reader bucketConsumer .bucket startSequence "the bucket watch"
  let keyWatch ←
    createWatch reader keyConsumer (.key selectedKey) startSequence "the key watch"

  -- Both watches exist on the reader connection before the writer's
  -- connection is opened, so every delivered entry is one the writer produced.
  -- `withClient` owns this second connection: it opens it here, after the
  -- watches, and closes it however the action ends.
  let sequences ←
    JetStreamKv.withClient port (fun writerTcp =>
      writeAndExpect (JetStreamKv.client writerTcp) reader bucketWatch writeSteps)

  -- The acknowledgements in write order: alpha put, delete, purge, selected
  -- put, other put, sentinel put.
  let (selectedSeq, otherSeq) ←
    match sequences with
    | [_, _, _, selectedSeq, otherSeq, _] => pure (selectedSeq, otherSeq)
    | _ =>
      throw s!"the writer produced {sequences.length} acknowledgements: \
               expected one per operation (6)"

  -- The key watch's affirmative control: the selected put is delivered with
  -- the selected acknowledgement's sequence.
  let selectedEntry ← nextEntry reader keyWatch "the key watch's selected entry"
  checkEntry "the key watch's selected entry"
    { streamSeq := selectedSeq
      subject := Key.subject bucketName selectedKey
      payload := selectedPayload
      kind := .put }
    selectedEntry

  -- The exclusion: the other key's publish must not reach this one-key watch.
  match ← Client.watchNext reader keyWatch with
  | .ok none => pure ()
  | .ok (some entry) =>
    throw s!"the key watch's pull after the other key's put at sequence \
             {otherSeq}: expected the one-key watch to return none within \
             the bounded wait, observed a delivered {describeEntry entry}"
  | .error error =>
    throw s!"the key watch's pull after the other key's put at sequence \
             {otherSeq}: expected the one-key watch to return none within \
             the bounded wait, observed {describeNextError error}"

  stopWatch reader bucketWatch "the bucket watch"
  stopWatch reader keyWatch "the key watch"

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

/-- Run the scenario once and return the process status.  `withClient` owns
both connections: it closes the reader however the action ends, and a
connection or setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamKv.withClient port (fun tcp =>
      exercise (JetStreamKv.client tcp) port) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV8Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV8Contract.run args)
