/-
  KV7: purge removes a key's old revisions, history retains only the purge
  marker it acknowledged, and get reports that marker as the existing missing
  deleted result.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `put`, `history`, `purge` and
  `get` results against the loopback JetStream broker; both history reads, the
  purge and the post-purge get cross that boundary.
  Given: bucket `KV7B` created with history 4 and file storage; key `alpha`
  written twice; an ephemeral history consumer named `KV7HIST`, reused because
  a successful history read deletes it.
  When: create the bucket, put both revisions under `alpha`, read and verify
  the history, get `alpha`, purge `alpha`, read and verify the history again,
  then get `alpha` again through the same public client.
  Then: before the purge, history is the affirmative control and returns
  exactly the two put revisions in order, each with `streamSeq` equal to its
  own put acknowledgement `seq`, subject `$KV.KV7B.alpha`, its submitted
  payload bytes and kind `.put`.  Before the purge, the public get is the
  second affirmative control and returns `.ok stored`, with `stored.seq.toNat`
  equal to the second put's acknowledgement `seq`, its subject the same key
  subject, and its bytes the second submitted payload.  The purge returns
  `.ok purgeAck`; after it, history returns exactly one entry, with
  `streamSeq` equal to `purgeAck.seq`, the same subject, the purged
  `ByteArray.empty` and kind `.purge`.  The singleton list proves both that the
  marker is retained and that the two control revisions are gone.  The
  post-purge get returns `.error (.missing (.deleted marker))`, never
  `.ok marker`, with the marker's `seq.toNat` equal to `purgeAck.seq`, its
  subject the same key subject, and its bytes the purge's submitted
  `ByteArray.empty`.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV7Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: purge removes a key's old revisions and history retains only the acknowledged purge marker"

/-- The bucket this scenario purges. -/
private def bucketName : String := "KV7B"

/-- The key this scenario writes twice and purges. -/
private def alpha : String := "alpha"

/-- The ephemeral history consumer's name. -/
private def consumer : String := "KV7HIST"

/-- The bytes of the first retained revision. -/
private def firstPayload : ByteArray := "KV7 revision one bytes".toUTF8

/-- The bytes of the second retained revision. -/
private def secondPayload : ByteArray := "KV7 revision two bytes".toUTF8

/-- The bytes the purge submits: a purge publishes an empty payload. -/
private def purgePayload : ByteArray := ByteArray.empty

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

/-- A stored message as its structured fields. -/
private def describeStored (message : Get.StoredMessage) : String :=
  s!"subject {repr message.subject}, seq {message.seq.toNat}, \
     data {describeBytes message.data}"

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
  | .missing (.deleted message) => s!"missing, deleted marker: {describeStored message}"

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

/-- Read `alpha`'s history through the public client, failing the scenario
when the read itself does not settle. -/
private def readHistory (client : KvClient) (label : String) :
    ExceptT String IO (List Watch.Entry) := do
  match ← Client.history client bucketName alpha consumer with
  | .ok entries => pure entries
  | .error error =>
    throw s!"{label}: expected the key's retained revisions, observed \
             {describeHistoryError error}"

/-- The scenario: one caller's bucket create, two puts, history read, purge,
history read again and post-purge get, in that order, through the same public
client. -/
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

  -- The affirmative control: the same history route sees both revisions
  -- before the purge.
  let before ← readHistory client "the pre-purge history"
  checkEq "the pre-purge history entry count" 2 before.length
  match before with
  | [first, second] => do
    checkEntry "the first pre-purge revision"
      { streamSeq := firstAck.seq
        subject := keySubject
        payload := firstPayload
        kind := .put } first
    checkEntry "the second pre-purge revision"
      { streamSeq := secondAck.seq
        subject := keySubject
        payload := secondPayload
        kind := .put } second
  | other =>
    throw s!"the pre-purge history list: expected two entries in broker \
      order, observed {other.length} entries"

  -- The affirmative control for the get detector: before the purge the same
  -- public get returns the second revision as a value.
  let beforeValue ←
    match ← Client.get client bucketName alpha with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the value read of {repr alpha} before the purge failed: \
               expected `.ok stored`, observed {describeGetError error}"
  checkEq "the pre-purge stored value's sequence"
    secondAck.seq beforeValue.seq.toNat
  checkEq "the pre-purge stored value's subject" keySubject beforeValue.subject
  if beforeValue.data != secondPayload then
    checkWith "the pre-purge stored value's bytes"
      (describeBytes secondPayload) (describeBytes beforeValue.data)

  let purgeAck ←
    match ← Client.purge client bucketName alpha with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the purge of {repr alpha} failed: expected `.ok ack`, observed \
               {describeMutationError error}"

  -- The rollup kept only the marker, which is now the key's sole revision.
  let after ← readHistory client "the post-purge history"
  checkEq "the post-purge history entry count" 1 after.length
  match after with
  | [marker] =>
    checkEntry "the retained purge marker"
      { streamSeq := purgeAck.seq
        subject := keySubject
        payload := purgePayload
        kind := .purge } marker
  | other =>
    throw s!"the post-purge history list: expected the single purge marker, \
      observed {other.length} entries"

  -- After the purge, the public get reports the retained PURGE marker as the
  -- existing missing deleted result, never as a value.
  match ← Client.get client bucketName alpha with
  | .ok stored =>
    checkWith s!"the purged key {repr alpha}"
      s!"`.error (.missing (.deleted ...))` whose marker seq is the purge \
         acknowledgement's {purgeAck.seq}, subject {repr keySubject}, and \
         bytes {describeBytes purgePayload}"
      s!"a stored value {describeStored stored}"
  | .error (.missing (.deleted marker)) => do
    checkEq "the purged key's marker sequence" purgeAck.seq marker.seq.toNat
    checkEq "the purged key's marker subject" keySubject marker.subject
    if purgePayload != marker.data then
      checkWith "the purged key's marker bytes"
        (describeBytes purgePayload) (describeBytes marker.data)
  | .error other =>
    checkWith s!"the purged key {repr alpha}"
      s!"`.error (.missing (.deleted ...))` whose marker seq is the purge \
         acknowledgement's {purgeAck.seq}, subject {repr keySubject}, and \
         bytes {describeBytes purgePayload}"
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

end JetStreamKvKV7Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV7Contract.run args)
