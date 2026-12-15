/-
  KV9: a keys enumeration reports same-key live names before their delete and
  purge markers and omits them after, and leaves no consumer behind.

  Actor: a caller using the public `JetStreamKv.client` through this driver.
  Boundary: the caller's public `createBucket`, `put`, `delete`, `purge`,
  `keys`, `watch` and `stopWatch` results against the loopback JetStream
  broker; both enumerations and the reuse of their consumer name cross that
  boundary, and the assertions read only those public results.
  Given: a fresh bucket `KV9B` with history 4 and file storage; live key
  `active`; key `revisions` with two put revisions; key `gone` put and still
  live; key `purged` put and still live; key `restored` initially put; dotted
  key `dotted.key` put once; an ephemeral keys consumer named `KV9KEYS`.
  When: the caller creates the bucket and performs those writes, enumerates
  the bucket's live keys through `Client.keys` on `KV9KEYS` and asserts the
  pre-marker set; deletes `gone`, purges `purged`, deletes and re-puts
  `restored`; enumerates again on the same consumer name and asserts the
  post-marker set; then creates a bucket watch on the same consumer name and
  stops it.
  Then: the first enumeration returns exactly the unique names
  `{active, revisions, gone, purged, restored, dotted.key}` in an order this
  scenario does not constrain, so `gone` and `purged` are affirmatively
  reported while live; the second enumeration returns exactly the unique names
  `{active, revisions, restored, dotted.key}`, so the deleted `gone` and
  purged `purged` names are absent after their markers while the later put
  makes `restored` live again; the dotted suffix is preserved whole in both;
  neither enumeration leaves a duplicate; and the watch on the same consumer
  name is created and stopped, so each enumeration deleted its ephemeral
  consumer before it returned.

  The driver parses the typed constructors and compares the structured name
  lists; it never searches printed text for tokens.  A failed relation prints
  one `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV9Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a keys enumeration reports same-key live names before their markers, omits them after, and deletes its consumer"

/-- The bucket this scenario enumerates twice. -/
private def bucketName : String := "KV9B"

/-- The ephemeral keys consumer's name, reused by both enumerations and then
by a watch to observe that the last enumeration deleted it. -/
private def consumer : String := "KV9KEYS"

/-- A key with no marker: it is live in both enumerations. -/
private def activeKey : String := "active"

/-- A key with two put revisions, both live revisions of the same name. -/
private def revisionsKey : String := "revisions"

/-- A key that is put and then deleted: live before the marker, absent after. -/
private def goneKey : String := "gone"

/-- A key that is put and then purged: live before the marker, absent after. -/
private def purgedKey : String := "purged"

/-- A key deleted and then put again: the later put makes it live. -/
private def restoredKey : String := "restored"

/-- A dotted key, whose name after the bucket prefix must survive whole. -/
private def dottedKey : String := "dotted.key"

/-- The bucket configuration the scenario requests. -/
private def config : BucketConfig :=
  { name := bucketName, history := 4, storage := .file }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The bytes the first live key stores. -/
private def activePayload : ByteArray := "KV9 active bytes".toUTF8

/-- The bytes of the first revision under the revised key. -/
private def firstRevisionPayload : ByteArray := "KV9 revision one bytes".toUTF8

/-- The bytes of the second revision under the revised key. -/
private def secondRevisionPayload : ByteArray := "KV9 revision two bytes".toUTF8

/-- The bytes of the key that is later deleted. -/
private def gonePayload : ByteArray := "KV9 gone bytes".toUTF8

/-- The bytes of the key that is later purged. -/
private def purgedPayload : ByteArray := "KV9 purged bytes".toUTF8

/-- The bytes of the restored key's first, deleted write. -/
private def restoredFirstPayload : ByteArray := "KV9 restored first bytes".toUTF8

/-- The bytes of the restored key's later put. -/
private def restoredSecondPayload : ByteArray := "KV9 restored second bytes".toUTF8

/-- The bytes of the dotted key. -/
private def dottedPayload : ByteArray := "KV9 dotted bytes".toUTF8

/-- The unique live key names before the delete and purge markers, in no
particular order: `gone` and `purged` are among them while they are live. -/
private def preMarkerNames : List String :=
  [activeKey, revisionsKey, goneKey, purgedKey, restoredKey, dottedKey]

/-- The unique live key names after the delete and purge markers, in no
particular order: `gone` and `purged` are absent, and the later put under
`restored` makes that name live again. -/
private def postMarkerNames : List String :=
  [activeKey, revisionsKey, restoredKey, dottedKey]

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

/-- Why a keys enumeration produced no live key list, in words. -/
private def describeKeysError : Client.KeysError TransportError → String
  | .create error => s!"consumer create failed: {describeConsumerError error}"
  | .info error => s!"consumer info failed: {describeConsumerError error}"
  | .read error => s!"a bounded pull failed: {describeNextError error}"
  | .incomplete expected received =>
    s!"the read delivered {received} entries but the consumer reported \
       {expected} pending"
  | .cleanup error => s!"consumer delete failed: {describeConsumerError error}"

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

/-- Whether the list carries the same name twice. -/
private def hasDuplicates : List String → Bool
  | [] => false
  | name :: rest => rest.contains name || hasDuplicates rest

/-- Check one enumeration against its exact unordered name set: the same
number of names, no expected name missing, no reported name outside the set,
and no duplicate.  The order the enumeration reports is not constrained. -/
private def checkNameSet (label : String) (expected observed : List String) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the number of live key names" expected.length observed.length
  let missing := expected.filter (fun name => !observed.contains name)
  if !missing.isEmpty then
    checkWith s!"{label}: the live key names missing from the enumeration"
      s!"{repr ([] : List String)}" s!"{repr missing}"
  let unexpected := observed.filter (fun name => !expected.contains name)
  if !unexpected.isEmpty then
    checkWith s!"{label}: the names the enumeration reported that are not live"
      s!"{repr ([] : List String)}" s!"{repr unexpected}"
  checkEq s!"{label}: the enumeration's duplicate-free names" false
    (hasDuplicates observed)

/-- Put `payload` under `key`, failing unless the publish was acknowledged. -/
private def putKey (client : KvClient) (key : String) (payload : ByteArray)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.put client bucketName key payload with
  | .ok _ => pure ()
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Delete `key`, failing unless the tombstone was acknowledged. -/
private def deleteKey (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Unit := do
  match ← Client.delete client bucketName key with
  | .ok _ => pure ()
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Purge `key`, failing unless the purge marker was acknowledged. -/
private def purgeKey (client : KvClient) (key : String) (label : String) :
    ExceptT String IO Unit := do
  match ← Client.purge client bucketName key with
  | .ok _ => pure ()
  | .error error =>
    throw s!"{label} failed: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- The writes that establish the pre-marker key names: one live key, two
revisions of one key, the keys that are later deleted and purged while still
live, the restored key's first write and a dotted key.  No delete or purge has
happened yet, so `gone` and `purged` are live when the first enumeration runs. -/
private def writeInitialKeys (client : KvClient) : ExceptT String IO Unit := do
  putKey client activeKey activePayload "the put of the live key"
  putKey client revisionsKey firstRevisionPayload "the first revision put"
  putKey client revisionsKey secondRevisionPayload "the second revision put"
  putKey client goneKey gonePayload "the put of the key that is later deleted"
  putKey client purgedKey purgedPayload "the put of the key that is later purged"
  putKey client restoredKey restoredFirstPayload "the first put of the restored key"
  putKey client dottedKey dottedPayload "the put of the dotted key"

/-- The markers that make `gone` and `purged` absent: delete the first, purge
the second, and delete then re-put `restored` so its later put makes it live. -/
private def applyMarkers (client : KvClient) : ExceptT String IO Unit := do
  deleteKey client goneKey "the delete of the deleted key"
  purgeKey client purgedKey "the purge of the purged key"
  deleteKey client restoredKey "the delete of the restored key"
  putKey client restoredKey restoredSecondPayload "the later put of the restored key"

/-- Enumerate the bucket's live keys and fail unless the result is `expected`
as an unordered set, or unless the enumeration itself returns a typed error. -/
private def enumerateKeys (client : KvClient) (label : String)
    (expected : List String) : ExceptT String IO (List String) := do
  match ← Client.keys client bucketName consumer with
  | .ok names => pure names
  | .error error =>
    throw s!"{label}: expected the live names {repr expected}, observed \
             {describeKeysError error}"

/-- Enumerate before the markers and assert the exact unordered set,
including the affirmative presence of `gone` and `purged` while live. -/
private def checkPreMarkerKeys (client : KvClient) : ExceptT String IO Unit := do
  let label := "the live keys before the delete and purge markers"
  let names ← enumerateKeys client label preMarkerNames
  checkNameSet label preMarkerNames names
  checkEq "the deleted key's presence before its tombstone" true
    (names.contains goneKey)
  checkEq "the purged key's presence before its purge marker" true
    (names.contains purgedKey)

/-- Enumerate after the markers and assert the exact unordered set, including
the absence of `gone` and `purged` and the restored key's later-put presence. -/
private def checkPostMarkerKeys (client : KvClient) : ExceptT String IO Unit := do
  let label := "the live keys after the delete and purge markers"
  let names ← enumerateKeys client label postMarkerNames
  checkNameSet label postMarkerNames names
  checkEq "the deleted key's absence after its tombstone" false
    (names.contains goneKey)
  checkEq "the purged key's absence after its purge marker" false
    (names.contains purgedKey)
  checkEq "the restored key's presence after its later put" true
    (names.contains restoredKey)

/-- Reuse the enumerations' consumer name for a bucket watch and stop it: a
consumer either enumeration failed to delete makes the watch creation fail. -/
private def reuseConsumerName (client : KvClient) : ExceptT String IO Unit := do
  let handle ←
    match ← Client.watch client bucketName consumer .bucket 1 with
    | .ok handle => pure handle
    | .error error =>
      throw s!"reusing the enumeration's consumer name: expected the \
               consumer to have been deleted, observed the watch creation \
               failed: {describeConsumerError error}"
  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"stopping the watch on the reused consumer name failed: \
             expected `.ok ()`, observed {describeConsumerError error}"

/-- The scenario: create the fresh bucket, establish the pre-marker live
names, enumerate and assert them, apply the delete/purge markers, enumerate
and assert the post-marker set, and reuse the enumeration's consumer name. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  match ← Client.createBucket client config with
  | .ok _ => pure ()
  | .error error => throw s!"the bucket create failed: {describeCreateError error}"
  writeInitialKeys client
  checkPreMarkerKeys client
  applyMarkers client
  checkPostMarkerKeys client
  reuseConsumerName client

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
the connection: it closes it however the action ends, and a connection or
setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamKv.withClient port (fun tcp =>
      exercise (JetStreamKv.client tcp)) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV9Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV9Contract.run args)
