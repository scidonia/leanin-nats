/-
  JO8: a content read follows object links across buckets, refuses a bucket
  link, terminates on a cycle, and names a dangling object link's absent
  target as missing.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`create`, `createBucket`, `put`, `link`,
  `bucketLink`, `get`, `deleteBucket`) and the `JetStreamObjectTcp` LeanIn
  adapter., with every bucket's client created through public
  `Nats.JetStream.Object.Client.create` over that adapter's broker seam on the
  one started transport.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; every creation, publication and content
  read travels that one transport.  No fake or in-process broker is involved.
  Given: for each case, its own buckets in the empty temporary store.  JO8a
  also stores the deterministic payload `jo8a-payload` in its target bucket,
  creates a middle-bucket object link to that stored object, and creates a
  source-bucket object link to the middle link.  JO8b creates a bucket link.
  JO8c creates two object links that target one another.  JO8d creates its own
  source and target buckets, stores a distinct control object in the target
  bucket, leaves a different target object name absent, and creates a
  source-bucket object link to that absent target.
  When: JO8a calls public `get` on the source link; JO8b calls `get` on the
  bucket link; JO8c calls `get` on one of its two mutually targeting links;
  JO8d calls `get` on its dangling source link.
  Each case uses its own buckets, so one case's failure does not stop another.
  Then: JO8a's returned `StoredObject.data` equals the exact submitted target
  payload, byte for byte, which requires the read to follow the object-link
  chain across the source, middle and target buckets; JO8b returns exactly the
  typed `Error.linkObject` naming the bucket link, because a bucket link names
  no object to read; JO8c terminates with a typed `Error.linkObject`
  rather than content or a hang; and JO8d first reads its stored control
  object to confirm the target bucket answers a content read with exactly
  those bytes, then expects the dangling link's read to return exactly the
  typed `Error.missingObject` whose name is the absent target's name, not the
  source link's name: returned content, `.linkObject`, another error, or a
  different name fails that assertion.  The failure of JO8a's payload
  assertion is reported under that assertion even when the read returned a
  typed error, so the observed result is the production behavior rather than
  a setup failure.

  No assertion reads printed output; the `PASS`/`FAIL` lines report the result
  and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import JetStreamObjectTcp

namespace JetStreamObjectLinkGetContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a content read follows object links across buckets, refuses a bucket link as a link object, terminates on a link cycle, and names a dangling link's absent target"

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

/-- Require two byte arrays to agree byte for byte, reporting the first
difference or the differing lengths rather than a whole-array `repr`. -/
private def assertBytes (assertion : String) (expected observed : ByteArray) :
    IO Unit :=
  if expected == observed then
    pure ()
  else
    let shared := min expected.size observed.size
    let mismatch := (List.range shared).find? fun index =>
      expected.get! index != observed.get! index
    let difference :=
      match mismatch with
      | some index => s!"first differing index {index}"
      | none => "every shared byte agrees, but the lengths differ"
    fail assertion s!"expected {expected.size} bytes, observed {observed.size} bytes, \
      {difference}"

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

/-- Create an object link or fail the step that depends on it. -/
private def link (client : ObjectClient) (name targetBucket targetName
    assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.link client name targetBucket targetName with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ => pure ()

/-- Create a bucket link or fail the step that depends on it. -/
private def bucketLink (client : ObjectClient) (name targetBucket
    assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.bucketLink client name targetBucket with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ => pure ()

/-- Delete a bucket, keeping a setup or cleanup failure from hiding the
assertion it follows. -/
private def deleteQuietly (client : ObjectClient) : IO Unit := do
  let _ ← Nats.JetStream.Object.Client.deleteBucket client
  pure ()

/-- A caller's object client for one bucket over the started transport,
created through the object client's public `create` over the adapter's broker
seam. -/
private def clientFor (transport : Transport) (bucket assertion : String) :
    IO ObjectClient := do
  match ← Nats.JetStream.Object.Client.create
      (JetStreamObjectTcp.brokerFor transport) bucket with
  | .ok client => pure client
  | .error error =>
    fail assertion (Nats.JetStream.Object.Client.Error.message error)

/-! ## JO8a: get follows an object-link chain to the stored payload -/

private def sourceBucket : String := "jo8a-source"
private def middleBucket : String := "jo8a-middle"
private def targetBucket : String := "jo8a-target"
private def sourceLinkName : String := "jo8a-source-link"
private def middleLinkName : String := "jo8a-middle-link"
private def targetName : String := "jo8a-payload"

/-- The target's deterministic payload: the byte at index `i` is
`(53 * i + 7) % 256`. -/
private def payload : ByteArray :=
  ByteArray.mk <| ((List.range 96).toArray.map fun index =>
    UInt8.ofNat ((53 * index + 7) % 256))

/-- The assertion JO8a makes about the read's returned content. -/
private def payloadAssertion : String :=
  "the source link's get returns the exact target payload byte for byte"

/-- JO8a: store the target, link the target from the middle bucket, link the
middle link from the source bucket, and read the source link's content. -/
private def caseObjectLinkChain (transport : Transport) : IO Unit := do
  let target ← clientFor transport targetBucket
    "the link-chain case's target client is created"
  let middle ← clientFor transport middleBucket
    "the link-chain case's middle client is created"
  let source ← clientFor transport sourceBucket
    "the link-chain case's source client is created"
  try
    createBucket target "the link-chain case's target bucket is created"
    createBucket middle "the link-chain case's middle bucket is created"
    createBucket source "the link-chain case's source bucket is created"
    put target targetName payload "the link-chain case's target payload is stored"
    link middle middleLinkName targetBucket targetName
      "the middle object link to the target object is created"
    link source sourceLinkName middleBucket middleLinkName
      "the source object link to the middle link is created"
    match ← Nats.JetStream.Object.Client.get source sourceLinkName with
    | .error error => fail payloadAssertion (Nats.JetStream.Object.Client.Error.message error)
    | .ok stored => assertBytes payloadAssertion payload stored.data
  finally
    deleteQuietly target
    deleteQuietly middle
    deleteQuietly source

/-! ## JO8b: get refuses a bucket link as a link object -/

private def bucketLinkSource : String := "jo8b-source"
private def bucketLinkTarget : String := "jo8b-target"
private def bucketLinkName : String := "jo8b-bucket-link"

/-- JO8b: create a bucket link and read it as content. -/
private def caseBucketLinkRefusal (transport : Transport) : IO Unit := do
  let source ← clientFor transport bucketLinkSource
    "the bucket-link case's source client is created"
  let target ← clientFor transport bucketLinkTarget
    "the bucket-link case's target client is created"
  try
    createBucket source "the bucket-link case's source bucket is created"
    createBucket target "the bucket-link case's target bucket is created"
    bucketLink source bucketLinkName bucketLinkTarget
      "the bucket link to the target bucket is created"
    match ← Nats.JetStream.Object.Client.get source bucketLinkName with
    | .ok stored =>
      fail "a bucket link's get is refused as a typed link object"
        s!"the read returned {stored.data.size} bytes"
    | .error (.linkObject name) =>
      assertEq "a bucket link's get is refused as a typed link object naming that link"
        bucketLinkName name
    | .error error =>
      fail "a bucket link's get is refused as a typed link object"
        (Nats.JetStream.Object.Client.Error.message error)
  finally
    deleteQuietly target
    deleteQuietly source

/-! ## JO8c: get terminates on a two-link cycle -/

private def cycleBucket : String := "jo8c-cycle"
private def cycleLinkOne : String := "jo8c-link-one"
private def cycleLinkTwo : String := "jo8c-link-two"

/-- JO8c: create two mutually targeting object links and read one of them. -/
private def caseCycle (transport : Transport) : IO Unit := do
  let client ← clientFor transport cycleBucket
    "the link-cycle case's client is created"
  try
    createBucket client "the link-cycle case's bucket is created"
    link client cycleLinkOne cycleBucket cycleLinkTwo
      "the cycle's first object link is created"
    link client cycleLinkTwo cycleBucket cycleLinkOne
      "the cycle's second object link is created"
    match ← Nats.JetStream.Object.Client.get client cycleLinkOne with
    | .ok stored =>
      fail "a two-link object cycle terminates with a typed link refusal"
        s!"the read returned {stored.data.size} bytes"
    | .error (.linkObject _) => pure ()
    | .error error =>
      fail "a two-link object cycle terminates with a typed link refusal"
        (Nats.JetStream.Object.Client.Error.message error)
  finally
    deleteQuietly client

/-! ## JO8d: get names a dangling object link's absent target -/

private def danglingSourceBucket : String := "jo8d-source"
private def danglingTargetBucket : String := "jo8d-target"
private def danglingControlName : String := "jo8d-control"
private def danglingAbsentName : String := "jo8d-absent-target"
private def danglingLinkName : String := "jo8d-dangling-link"

/-- The control object's deterministic payload: the byte at index `i` is
`(97 * i + 11) % 256`, distinct from JO8a's payload. -/
private def controlPayload : ByteArray :=
  ByteArray.mk <| ((List.range 64).toArray.map fun index =>
    UInt8.ofNat ((97 * index + 11) % 256))

private def controlAssertion : String :=
  "the target bucket's stored control object reads back its exact payload byte for byte"

private def danglingAssertion : String :=
  "the link to an absent target reads as a typed missing object naming that absent target"

/-- JO8d: confirm the target bucket answers a content read for a stored
control object, leave a different target name absent, link to it from the
source bucket, and read the link. -/
private def caseDanglingLink (transport : Transport) : IO Unit := do
  let source ← clientFor transport danglingSourceBucket
    "the dangling-link case's source client is created"
  let target ← clientFor transport danglingTargetBucket
    "the dangling-link case's target client is created"
  try
    createBucket source "the dangling-link case's source bucket is created"
    createBucket target "the dangling-link case's target bucket is created"
    put target danglingControlName controlPayload
      "the dangling-link case's control object is stored"
    match ← Nats.JetStream.Object.Client.get target danglingControlName with
    | .error error =>
      fail controlAssertion (Nats.JetStream.Object.Client.Error.message error)
    | .ok stored => assertBytes controlAssertion controlPayload stored.data
    link source danglingLinkName danglingTargetBucket danglingAbsentName
      "the source object link to the absent target is created"
    match ← Nats.JetStream.Object.Client.get source danglingLinkName with
    | .ok stored =>
      fail danglingAssertion
        s!"the read returned {stored.data.size} bytes instead of the typed \
          missing-object refusal"
    | .error (.missingObject name) =>
      assertEq danglingAssertion danglingAbsentName name
    | .error (.linkObject name) =>
      fail danglingAssertion
        s!"the read returned .linkObject naming {repr name} instead of \
          .missingObject naming {repr danglingAbsentName}"
    | .error error =>
      fail danglingAssertion (Nats.JetStream.Object.Client.Error.message error)
  finally
    deleteQuietly target
    deleteQuietly source

/-! ## Running the cases -/

/-- Run one case, returning its failures instead of stopping the other cases. -/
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
        inboxId := "contracts-jetstream-object-link-get" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    let failures ←
      try
        let mut failures : Array String := #[]
        failures := failures ++ (← runCase "JO8a" (caseObjectLinkChain transport))
        failures := failures ++ (← runCase "JO8b" (caseBucketLinkRefusal transport))
        failures := failures ++ (← runCase "JO8c" (caseCycle transport))
        failures := failures ++ (← runCase "JO8d" (caseDanglingLink transport))
        pure failures
      finally
        let _ ← TransportBridge.Client.close transport
    report failures
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectLinkGetContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectLinkGetContract.run args)
