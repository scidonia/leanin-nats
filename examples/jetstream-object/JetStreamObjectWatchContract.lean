/-
  JO3: the object store's metadata watch against a real broker.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`watch`, `watchNext`, `stopWatch`) and the
  `JetStreamObjectTcp` LeanIn adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; the watch consumer reads the bucket's
  metadata subject, and the `put` and `delete` calls that produce the metadata
  travel the same transport.  No fake or in-process broker is involved.
  Given: an initially empty temporary store, bucket `jo3`, an active watch
  consumer on `$O.jo3.M.>` started with `deliver_policy: new` before any object
  is mutated, and the intended object `jo3-object` and sentinel `jo3-sentinel`
  with their deterministic 64-byte payload; neither is stored yet.
  When: the caller puts `jo3-object` and confirms it in the public listing,
  reads one watch entry, deletes `jo3-object` (only after that put entry was
  read) and confirms it is gone from the listing, reads one watch entry, puts
  `jo3-sentinel` and confirms it in the listing, reads one watch entry — the
  run ends only when the sentinel's entry has arrived — and stops the watch.
  Then: the listing visibility assertions hold before each pull, and the read
  entries are a put and a delete for `jo3-object`, followed by a put for
  `jo3-sentinel`, each a structured `Watch.Entry` whose kind and metadata name
  are asserted directly.

  The watch is a live per-name latest-state feed, not a history: metadata is
  published with `Nats-Rollup: sub`, so a later write for the same name
  replaces the earlier metadata message.  The driver consumes the put entry
  before invoking delete for that very reason; publishing the tombstone first
  would leave only the tombstone observable.

  `Nats.JetStream.Object.Client.put` returns once the transport accepted its
  chunk and metadata publications.  `Nats.JetStream.Object.Client.delete`
  publishes the tombstone and then awaits the reply to its `STREAM.PURGE`
  request.  Neither operation waits for the watch consumer, so each mutation is
  followed by a public `list` read that establishes the store's visible state
  before the single watch pull; the scenario uses no sleep, clock or retry to
  bridge that gap.

  No assertion reads a stream sequence or an acknowledgement: `Watch.Entry`
  carries no sequence and this client records none.

  Every relation is a structured value assertion over returned values.  No
  assertion reads printed output; the `PASS`/`FAIL` line reports the result and
  nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import JetStreamObjectTcp

namespace JetStreamObjectWatchContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev WatchEntry := Nats.JetStream.Object.Watch.Entry

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a live metadata watch reports a put and a delete for one object name, then a later put for another name"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo3"

/-- The watched object's caller-supplied name. -/
private def objectName : String := "jo3-object"

/-- The object whose later put ends the run. -/
private def sentinelName : String := "jo3-sentinel"

/-- The name of the ephemeral pull consumer the watch owns. -/
private def watchConsumer : String := "jo3-watch"

/-- The submitted payload: 64 bytes, the byte at index `i` is `(7 * i + 3) % 256`. -/
private def payload : ByteArray :=
  ByteArray.mk <| ((List.range 64).toArray.map fun index =>
    UInt8.ofNat ((7 * index + 3) % 256))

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

/-- The single entry a watch pull delivered, or the assertion it violated.

A pull that reported no metadata available, or the client's typed failure, is
a failed assertion for the step it belongs to rather than a silently skipped
check. -/
private def requireEntry (assertion : String)
    (result : Except Nats.JetStream.Object.Client.Error (Option WatchEntry)) :
    IO WatchEntry := do
  match result with
  | .error error =>
    fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok none => fail assertion "the watch pull reported no metadata available"
  | .ok (some entry) => pure entry

/-- The bucket's listed object names, normalized because the listing promises
no order. -/
private def sortedNames (names : Array String) : Array String :=
  names.qsort fun left right => left < right

/-- Read the public listing and require exactly the expected object names.

The listing is the visibility barrier between a mutation and the watch pull:
`put` returns once the transport accepted its publications and `delete` after
its `STREAM.PURGE` reply, but neither waits for the watch consumer, so this
broker read establishes the mutation's visible state before the watch is asked
for an entry. -/
private def requireListing (assertion : String)
    (client : Nats.JetStream.Object.Client) (expected : Array String) :
    IO Unit := do
  match ← Nats.JetStream.Object.Client.list client with
  | .error error =>
    fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok metas =>
    let observed := sortedNames (metas.map fun objectMeta => objectMeta.name)
    assertEq assertion (sortedNames expected) observed

/-! ## The scenario -/

/-- Run the watch sequence once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error =>
      fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- Given: the watch exists before any metadata is published.
  let handle ←
    match ← Nats.JetStream.Object.Client.watch client watchConsumer with
    | .ok handle => pure handle
    | .error error => fail "the watch starts on the empty bucket" (toString error)

  -- When: put `jo3-object`, establish that the store lists it, and consume its
  -- put entry before deleting it.  The metadata is published with
  -- `Nats-Rollup: sub`, so the watch is a live per-name latest-state feed;
  -- deleting first would replace this message and the put entry would never be
  -- observable.
  match ← Nats.JetStream.Object.Client.put client objectName payload with
  | .error error => fail "put stores the watched object" (toString error)
  | .ok _ => pure ()
  requireListing
    "the put object is visible in the bucket's listing before the watch pull"
    client #[objectName]
  let putEntry ← requireEntry "the first watch entry is the object's put"
    (← Nats.JetStream.Object.Client.watchNext client handle)
  assertEq "the first watch entry classifies the metadata as a put"
    Nats.JetStream.Object.Watch.Kind.put putEntry.kind
  assertEq "the first watch entry names the put object"
    objectName putEntry.name

  match ← Nats.JetStream.Object.Client.delete client objectName with
  | .error error => fail "delete removes the watched object" (toString error)
  | .ok () => pure ()
  requireListing
    "the deleted object is absent from the bucket's listing before the watch pull"
    client #[]
  let deleteEntry ← requireEntry "the second watch entry is the object's delete"
    (← Nats.JetStream.Object.Client.watchNext client handle)
  assertEq "the second watch entry classifies the tombstone as a delete"
    Nats.JetStream.Object.Watch.Kind.delete deleteEntry.kind
  assertEq "the second watch entry names the deleted object"
    objectName deleteEntry.name

  match ← Nats.JetStream.Object.Client.put client sentinelName payload with
  | .error error => fail "put stores the sentinel object" (toString error)
  | .ok _ => pure ()
  requireListing
    "the sentinel object is visible in the bucket's listing before the watch pull"
    client #[sentinelName]
  let sentinelEntry ← requireEntry "the third watch entry is the sentinel's put"
    (← Nats.JetStream.Object.Client.watchNext client handle)
  assertEq "the third watch entry classifies the sentinel as a put"
    Nats.JetStream.Object.Watch.Kind.put sentinelEntry.kind
  assertEq "the third watch entry names the sentinel object"
    sentinelName sentinelEntry.name

  match ← Nats.JetStream.Object.Client.stopWatch client handle with
  | .error error => fail "the watch stops" (toString error)
  | .ok () => pure ()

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

/-- Start the one transport the driver uses for the public client. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port
        inboxId := "contracts-jetstream-object-watch" } with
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

end JetStreamObjectWatchContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectWatchContract.run args)
