/-
  KV6: history returns a quiescent key's retained put revisions and its delete
  marker, once each and in broker order.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `put`, `delete` and `history`
  results against the loopback JetStream broker.
  Given: bucket `KV6B` created with history 4 and file storage; key `alpha`
  written twice and then deleted, with the writes quiescent before the read;
  an ephemeral history consumer named `KV6HIST`.
  When: create the bucket, put the first payload under `alpha`, put the second
  payload under `alpha`, delete `alpha`, then read the key's history.
  Then: history returns exactly three entries in broker order: the two put
  revisions, each with `streamSeq` equal to its own put acknowledgement `seq`,
  subject `$KV.KV6B.alpha`, its submitted payload bytes and kind `.put`; and
  then the delete marker, with `streamSeq` equal to the delete acknowledgement
  `seq`, the same subject, the submitted `ByteArray.empty` and kind `.delete`.
  The list cardinality and order are asserted together with each relation, so
  a repeated or reordered revision fails the scenario.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV6Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: history returns a key's two put revisions and its delete marker, once each and in broker order"

/-- The bucket this scenario reads. -/
private def bucketName : String := "KV6B"

/-- The key this scenario writes twice and deletes. -/
private def alpha : String := "alpha"

/-- The ephemeral history consumer's name. -/
private def consumer : String := "KV6HIST"

/-- The bytes of the first retained revision. -/
private def firstPayload : ByteArray := "KV6 revision one bytes".toUTF8

/-- The bytes of the second retained revision. -/
private def secondPayload : ByteArray := "KV6 revision two bytes".toUTF8

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName, history := 4, storage := .file }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The relations this scenario binds for one returned entry: the stream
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

/-- Why history produced no revision list, in words. -/
private def describeHistoryError : Client.HistoryError TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .create error => s!"consumer create failed: {describeConsumerError error}"
  | .info error => s!"consumer info failed: {describeConsumerError error}"
  | .read error => s!"pull failed: {describeNextError error}"
  | .incomplete expected received =>
    s!"incomplete history: expected {expected}, received {received}"
  | .cleanup error => s!"consumer cleanup failed: {describeConsumerError error}"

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

/-- The scenario: one caller's bucket create, two puts, delete and history
read, in that order, through the same public client. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  let keySubject := Key.subject bucketName alpha

  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  let firstAck ←
    match ← Client.put client bucketName alpha firstPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the first put of {repr alpha} failed: expected `.ok ack`, \
               observed {describeMutationError error}"

  let secondAck ←
    match ← Client.put client bucketName alpha secondPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the second put of {repr alpha} failed: expected `.ok ack`, \
               observed {describeMutationError error}"

  let deleteAck ←
    match ← Client.delete client bucketName alpha with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the delete of {repr alpha} failed: expected `.ok ack`, \
               observed {describeMutationError error}"

  let entries ←
    match ← Client.history client bucketName alpha consumer with
    | .ok entries => pure entries
    | .error error =>
      throw s!"the history of {repr alpha} failed: expected the retained \
               revisions, observed {describeHistoryError error}"

  checkEq "the history entry count" 3 entries.length
  match entries with
  | [first, second, deleted] => do
    checkEntry "the first put revision"
      { streamSeq := firstAck.seq
        subject := keySubject
        payload := firstPayload
        kind := .put } first
    checkEntry "the second put revision"
      { streamSeq := secondAck.seq
        subject := keySubject
        payload := secondPayload
        kind := .put } second
    checkEntry "the delete marker"
      { streamSeq := deleteAck.seq
        subject := keySubject
        payload := ByteArray.empty
        kind := .delete } deleted
  | other =>
    throw s!"the history list: expected three entries in broker order, \
      observed {other.length} entries"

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

end JetStreamKvKV6Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV6Contract.run args)
