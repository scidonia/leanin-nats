/-
  JO7: updating an object's description and user metadata preserves its
  content identity and its stored sequence positions.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `put`, `metadata`,
  `bucketStatus`, `update`, `deleteBucket`) and the `JetStreamObjectTcp` LeanIn
  adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; every creation, publication and read
  travels that one transport.  No fake or in-process broker is involved.
  Given: an empty temporary store, bucket `jo7`, and the deterministic
  multi-chunk object `jo7-object` with the initial description
  `jo7 initial description`.  The caller reads its metadata and the bucket
  status before the update.
  When: the caller calls public `update` on `jo7-object` with the distinct
  description `jo7 updated description` and the user-metadata pairs
  `owner = jo7-suite` and `phase = metadata`, then rereads the object's
  metadata and the bucket status.
  Then: the reread document's `description` equals the supplied description and
  its parsed `userMetadata` map equals the supplied pairs as a map; its
  `nuid`, `size`, `chunks` and `digest` equal the pre-update document's values;
  and the post-update bucket status has the pre-update message count and first
  sequence, while `last_seq` is exactly the pre-update `last_seq` plus one.
  The update's report is required to be success, but the assertions read the
  public metadata and status rereads rather than the operation's returned copy.

  No assertion reads printed output; the `PASS`/`FAIL` lines report the result
  and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectMetadataUpdateContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev Document := Nats.JetStream.Object.Meta.Document
private abbrev StreamInfoResponse := Nats.JetStream.Api.Stream.StreamInfoResponse

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: an update replaces the description and user metadata while preserving the object's content identity, message count and first sequence"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo7"

/-- The object whose metadata is updated. -/
private def objectName : String := "jo7-object"

/-- The description the object is stored with. -/
private def initialDescription : String := "jo7 initial description"

/-- The description the update supplies. -/
private def updatedDescription : String := "jo7 updated description"

/-- The user-metadata map the update supplies. -/
private def updatedUserMetadata : List (String × String) :=
  [("owner", "jo7-suite"), ("phase", "metadata")]

/-- The submitted payload: 200 KiB, two chunks of 131072 and 73728 bytes. -/
private def payload : ByteArray :=
  ByteArray.mk <| ((List.range (200 * 1024)).toArray.map fun index =>
    UInt8.ofNat ((29 * index + 5) % 256))

/-- The submitted payload's chunk count, derived from the same payload. -/
private def payloadChunks : Nat := Nats.JetStream.Object.chunkCount payload

/-- The messages the stored object occupies: its chunks and its metadata. -/
private def storedMessages : Nat := payloadChunks + 1

/-! ## Reporting -/

/-- Refuse with the assertion and what was observed. -/
private def fail {α : Type} (assertion observed : String) : IO α :=
  throw (IO.userError s!"{assertion}\n      observed: {observed}")

/-- Record a failed assertion without stopping the remaining ones. -/
private def record (failures : IO.Ref (Array String))
    (assertion observed : String) : IO Unit :=
  failures.modify fun current => current.push s!"{assertion}\n      observed: {observed}"

/-- Record an equality assertion, reporting both operands when they differ. -/
private def expectEq {α : Type} [BEq α] [Repr α]
    (failures : IO.Ref (Array String)) (assertion : String)
    (expected observed : α) : IO Unit :=
  if expected == observed then
    pure ()
  else
    record failures assertion s!"expected {repr expected}, observed {repr observed}"

/-- The user-metadata pairs as a map, in key order, so a reordered wire
encoding is not mistaken for a changed relation. -/
private def asMap (entries : List (String × String)) : Array (String × String) :=
  entries.toArray.qsort fun left right => left.1 < right.1

/-- Create a bucket or fail the step that depends on it. -/
private def createBucket (client : ObjectClient) (assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok () => pure ()

/-- Store an object or fail the step that depends on it. -/
private def put (client : ObjectClient) (name : String) (data : ByteArray)
    (description assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.put client name data description with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ => pure ()

/-- Read an object's metadata or fail the step that depends on it. -/
private def metadata (client : ObjectClient) (assertion : String) : IO Document := do
  match ← Nats.JetStream.Object.Client.metadata client objectName with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok document => pure document

/-- Read the bucket status or fail the step that depends on it. -/
private def status (client : ObjectClient) (assertion : String) :
    IO StreamInfoResponse := do
  match ← Nats.JetStream.Object.Client.bucketStatus client with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok status => pure status

/-- Delete a bucket, keeping a setup or cleanup failure from hiding the
assertion it follows. -/
private def deleteQuietly (client : ObjectClient) : IO Unit := do
  let _ ← Nats.JetStream.Object.Client.deleteBucket client
  pure ()

/-- A caller's object client for the bucket over the started transport. -/
private def clientFor (transport : Transport) : IO ObjectClient := do
  match ← JetStreamObjectTcp.clientFor transport bucket with
  | .ok client => pure client
  | .error error =>
    fail "the object client is created for the bucket"
      (Nats.JetStream.Object.Client.Error.message error)

/-! ## The scenario -/

/-- Run the metadata update once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ← clientFor transport
  try
    createBucket client "the bucket is created"
    put client objectName payload initialDescription "the object is stored"

    let before ← metadata client "the object's metadata before the update is read"
    let beforeStatus ← status client "the bucket status before the update is read"
    let failures ← IO.mkRef #[]
    expectEq failures
      "the stored object's description is the one it was stored with"
      initialDescription before.objectMeta.description
    expectEq failures
      "the stored object's metadata records its chunk count"
      payloadChunks before.objectMeta.chunks
    expectEq failures
      "the bucket status before the update reports the stored chunks and metadata"
      storedMessages beforeStatus.state.messages
    expectEq failures
      "the bucket's first sequence before the update is the object's first chunk"
      1 beforeStatus.state.first_seq

    match ← Nats.JetStream.Object.Client.update client objectName
        (description := some updatedDescription)
        (userMetadata := some updatedUserMetadata) with
    | .error error => fail "the metadata update succeeds" (Nats.JetStream.Object.Client.Error.message error)
    | .ok _ => pure ()

    let after ← metadata client "the object's metadata after the update is read"
    let afterStatus ← status client "the bucket status after the update is read"

    expectEq failures
      "the updated description is the one the update supplied"
      updatedDescription after.objectMeta.description
    expectEq failures
      "the updated user metadata map is the one the update supplied"
      (asMap updatedUserMetadata) (asMap after.userMetadata)
    expectEq failures
      "the update preserves the object's chunk-group identifier"
      before.objectMeta.nuid after.objectMeta.nuid
    expectEq failures
      "the update preserves the object's byte count"
      before.objectMeta.size after.objectMeta.size
    expectEq failures
      "the update preserves the object's chunk count"
      before.objectMeta.chunks after.objectMeta.chunks
    expectEq failures
      "the update preserves the object's content digest"
      before.objectMeta.digest after.objectMeta.digest
    expectEq failures
      "the update stores no chunk and no second metadata message"
      beforeStatus.state.messages afterStatus.state.messages
    expectEq failures
      "the update leaves the bucket's first sequence unchanged"
      beforeStatus.state.first_seq afterStatus.state.first_seq
    expectEq failures
      "the update advances the bucket's last sequence by one"
      (beforeStatus.state.last_seq + 1) afterStatus.state.last_seq

    let failed ← failures.get
    if !failed.isEmpty then
      throw (IO.userError (String.intercalate "\n      " failed.toList))
  finally
    deleteQuietly client

/-! ## Entry point -/

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_OBJECT_PORT`. -/
private def portOf : Option String → Option UInt16
  | some text => text.toNat?.map fun value => value.toUInt16
  | none => none

private def brokerPort (args : List String) : IO UInt16 := do
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_OBJECT_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set \
          NATS_JETSTREAM_OBJECT_PORT")

/-- Start the one transport the driver uses. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port
        inboxId := "contracts-jetstream-object-metadata-update" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    try
      exercise transport
    finally
      let _ ← TransportBridge.Client.close transport
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectMetadataUpdateContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectMetadataUpdateContract.run args)
