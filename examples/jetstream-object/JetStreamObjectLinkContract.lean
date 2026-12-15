/-
  JO5: an object link and a bucket link report their targets through the
  public metadata read.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `put`, `link`,
  `bucketLink`, `metadata`, `deleteBucket`) and the `JetStreamObjectTcp` LeanIn
  adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; every creation, publication and read
  travels that one transport.  No fake or in-process broker is involved.
  Given: for each case, its own source and target buckets in the empty
  temporary store.  JO5a also stores `jo5-target-object` in its target bucket;
  JO5b needs no stored object because a bucket link names the bucket alone.
  When: JO5a creates `jo5-link` as an object link to its target bucket and
  target object, then reads that link's metadata through the public read.
  JO5b creates `jo5b-link` as a bucket link to its target bucket, then reads
  that link's metadata through the same public read.  Each case runs its own
  buckets and its own link, so a failure in one does not stop the other.
  Then: the decoded `Meta.Document` of JO5a's link carries `link.bucket` equal
  to the `targetBucket` argument it was created with and `link.name` equal to
  `some` of the `targetName` argument; JO5b's link carries `link.bucket` equal
  to its `targetBucket` argument and `link.name = none`.  The assertions read
  the parsed document, never the operation's returned copy or printed text.

  No assertion reads printed output; the `PASS`/`FAIL` lines report the result
  and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import JetStreamObjectTcp

namespace JetStreamObjectLinkContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev Document := Nats.JetStream.Object.Meta.Document
private abbrev Link := Nats.JetStream.Object.Meta.Link

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: an object link reports its target object and a bucket link reports its target bucket through the public metadata read"

/-! ## Reporting -/

/-- Refuse with the assertion and what was observed. -/
private def fail {α : Type} (assertion observed : String) : IO α :=
  throw (IO.userError s!"{assertion}\n      observed: {observed}")

/-- Require two values to agree, reporting both when they do not. -/
private def assertEq {α : Type} [BEq α] [Repr α]
    (assertion : String) (expected observed : α) : IO Unit :=
  if expected == observed then
    pure ()
  else
    fail assertion s!"expected {repr expected}, observed {repr observed}"

/-- Create a bucket or fail the step that depends on it. -/
private def createBucket (client : ObjectClient) (assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok () => pure ()

/-- Store an object or fail the step that depends on it. -/
private def put (client : ObjectClient) (name : String) (data : ByteArray)
    (assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.put client name data with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ => pure ()

/-- Read an object's metadata or fail the step that depends on it. -/
private def metadata (client : ObjectClient) (name : String)
    (assertion : String) : IO Document := do
  match ← Nats.JetStream.Object.Client.metadata client name with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok document => pure document

/-- The link target a link document carries, or the failed assertion. -/
private def requireLink (assertion : String) (link : Option Link) : IO Link :=
  match link with
  | some link => pure link
  | none => fail assertion "the metadata document carries no link target"

/-- Delete a bucket, keeping a setup or cleanup failure from hiding the
assertion it follows. -/
private def deleteQuietly (client : ObjectClient) : IO Unit := do
  let _ ← Nats.JetStream.Object.Client.deleteBucket client
  pure ()

/-- A caller's object client for one bucket over the started transport. -/
private def clientFor (transport : Transport) (bucket assertion : String) :
    IO ObjectClient := do
  match ← JetStreamObjectTcp.clientFor transport bucket with
  | .ok client => pure client
  | .error error =>
    fail assertion (Nats.JetStream.Object.Client.Error.message error)

/-! ## JO5a: an object link names its target object -/

private def sourceBucket : String := "jo5-source"
private def targetBucket : String := "jo5-target"
private def linkName : String := "jo5-link"
private def targetName : String := "jo5-target-object"

/-- The stored target's deterministic payload: the byte at index `i` is
`(17 * i + 4) % 256`. -/
private def payload : ByteArray :=
  ByteArray.mk <| ((List.range 64).toArray.map fun index =>
    UInt8.ofNat ((17 * index + 4) % 256))

/-- JO5a: create both buckets, store the target, link it, and read the link's
target back through the public metadata read. -/
private def caseObjectLink (transport : Transport) : IO Unit := do
  let source ← clientFor transport sourceBucket
    "the object-link case's source client is created"
  let target ← clientFor transport targetBucket
    "the object-link case's target client is created"
  try
    createBucket source "the object-link case's source bucket is created"
    createBucket target "the object-link case's target bucket is created"
    put target targetName payload "the object-link case's target object is stored"
    match ← Nats.JetStream.Object.Client.link source linkName targetBucket targetName with
    | .error error => fail "the object link is created" (Nats.JetStream.Object.Client.Error.message error)
    | .ok _ => pure ()
    let document ← metadata source linkName "the object link's metadata is read"
    let link ← requireLink
      "the object link's metadata carries a link target" document.link
    assertEq "the object link names the target bucket" targetBucket link.bucket
    assertEq "the object link names the target object" (some targetName) link.name
  finally
    deleteQuietly target
    deleteQuietly source

/-! ## JO5b: a bucket link names its target bucket alone -/

private def bucketLinkSource : String := "jo5b-source"
private def bucketLinkTarget : String := "jo5b-target"
private def bucketLinkName : String := "jo5b-link"

/-- JO5b: create both buckets, link the whole target bucket, and read the
link's target back through the public metadata read. -/
private def caseBucketLink (transport : Transport) : IO Unit := do
  let source ← clientFor transport bucketLinkSource
    "the bucket-link case's source client is created"
  let target ← clientFor transport bucketLinkTarget
    "the bucket-link case's target client is created"
  try
    createBucket source "the bucket-link case's source bucket is created"
    createBucket target "the bucket-link case's target bucket is created"
    match ← Nats.JetStream.Object.Client.bucketLink source bucketLinkName bucketLinkTarget with
    | .error error => fail "the bucket link is created" (Nats.JetStream.Object.Client.Error.message error)
    | .ok _ => pure ()
    let document ← metadata source bucketLinkName "the bucket link's metadata is read"
    let link ← requireLink
      "the bucket link's metadata carries a link target" document.link
    assertEq "the bucket link names the target bucket" bucketLinkTarget link.bucket
    assertEq "the bucket link names no target object" (none : Option String) link.name
  finally
    deleteQuietly target
    deleteQuietly source

/-! ## Running the cases -/

/-- Run one case, returning its failures instead of stopping the other case. -/
private def runCase (label : String) (action : IO Unit) : IO (Array String) := do
  try
    action
    pure #[]
  catch error =>
    pure #[s!"{label}: {error}"]

private def report (failures : Array String) : IO UInt32 := do
  if failures.isEmpty then
    IO.println s!"PASS  {checkName}"
    return 0
  else
    IO.println s!"FAIL  {checkName}"
    for failure in failures do
      IO.println s!"      {failure}"
    return 1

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

/-- Start the one transport every case uses. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port
        inboxId := "contracts-jetstream-object-link" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    let failures ←
      try
        let mut failures : Array String := #[]
        failures := failures ++ (← runCase "JO5a" (caseObjectLink transport))
        failures := failures ++ (← runCase "JO5b" (caseBucketLink transport))
        pure failures
      finally
        let _ ← TransportBridge.Client.close transport
    report failures
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectLinkContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectLinkContract.run args)
