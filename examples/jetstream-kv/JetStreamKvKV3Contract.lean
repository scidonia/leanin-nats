/-
  KV3: compare-and-update with a stale revision is refused with the typed
  sequence conflict and leaves the newer value stored.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `createIfAbsent`,
  `compareAndUpdate` and `get` results against the loopback JetStream broker;
  the assertions inspect the acknowledgement sequences, the typed mutation
  error and the returned stored message.
  Given: bucket `KV3B`; key `alpha` absent before the initial create; three
  distinct byte payloads.
  When: create the key with `createIfAbsent`, take the initial revision `r1`
  from that acknowledgement, update once with `r1` and the second payload,
  take the later revision `r2` from that acknowledgement, retry
  `compareAndUpdate` with the now-stale `r1` and the stale payload, then get
  the key.
  Then: the create is `.ok firstAck`; the matching-revision update is
  `.ok updateAck` with `r2 > r1`; the stale retry is `.error (.conflict e)`
  with the exact pair `e.code = 400` and `e.err_code = some 10071`; and the
  final get is `.ok stored` with the key's subject, the later sequence `r2`
  and the second payload.

  The driver parses the typed constructors and compares their structured
  fields; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV3Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: compare-and-update with an older revision is refused with the typed (400, 10071) sequence conflict and leaves the newer value stored"

/-- The bucket this scenario creates. -/
private def bucketName : String := "KV3B"

/-- The key this scenario creates and then updates. -/
private def alpha : String := "alpha"

/-- The bytes the initial create submits. -/
private def firstPayload : ByteArray :=
  "KV3 first payload: 7 × 3 = 21 — ✓".toUTF8

/-- The bytes the matching-revision update submits. -/
private def secondPayload : ByteArray :=
  "KV3 second payload: 6 × 4 = 24 — ✓".toUTF8

/-- The bytes the stale-revision retry submits. -/
private def stalePayload : ByteArray :=
  "KV3 stale payload: 5 × 5 = 25 — ✗".toUTF8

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

/-- The scenario: one caller's create, update, stale retry and get, in that
order, through the same public client. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  let keySubject := Key.subject bucketName alpha

  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"

  -- The initial revision the later stale retry will carry.
  let firstAck ←
    match ← Client.createIfAbsent client bucketName alpha firstPayload with
    | .ok ack => pure ack
    | .error error => throw s!"the initial create of the absent key failed: \
        expected `.ok ack`, observed {describeMutationError error}"
  let r1 : Nat := firstAck.seq

  -- The accepted matching-revision update, and the sequence it stores.
  let updateAck ←
    match ← Client.compareAndUpdate client bucketName alpha r1 secondPayload with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the compare-and-update with the current revision {r1} failed: \
               expected `.ok ack`, observed {describeMutationError error}"
  let r2 : Nat := updateAck.seq
  if !(r2 > r1) then
    throw s!"the later write's sequence: expected a sequence above the stale \
      revision {r1}, observed {r2}"

  -- The stale retry: the structured pair is the client's typed conflict.
  match ← Client.compareAndUpdate client bucketName alpha r1 stalePayload with
  | .ok ack =>
    throw s!"the compare-and-update with the stale revision {r1}: expected \
      `.error (.conflict ...)` with code 400 and err_code 10071, observed \
      `.ok (stream {repr ack.stream}, seq {ack.seq})`"
  | .error (.conflict error) => do
    checkEq "the conflict's error code" (400 : Int) error.code
    checkEq "the conflict's error err_code" (some (10071 : UInt16)) error.err_code
  | .error other =>
    throw s!"the compare-and-update with the stale revision {r1}: expected \
      `.error (.conflict ...)` with code 400 and err_code 10071, observed \
      {describeMutationError other}"

  -- The refused stale write did not replace the accepted update's value.
  let stored ←
    match ← Client.get client bucketName alpha with
    | .ok stored => pure stored
    | .error error =>
      throw s!"the value read after the refused stale update failed: \
               expected a stored value, observed {describeGetError error}"
  checkEq "the stored value's subject" keySubject stored.subject
  checkEq "the stored value's sequence" r2 stored.seq.toNat
  if stored.data != secondPayload then
    checkEq "the stored value's bytes" secondPayload stored.data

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

end JetStreamKvKV3Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV3Contract.run args)
