/-
  JO2: a delete whose chunk purge fails after the tombstone is published.

  Actor: a caller invoking `Nats.JetStream.Object.Client.delete` through the
  public object-client API, supplying a fake `Nats.JetStream.Object.Broker`.
  Boundary: the one caller-supplied broker record; the fake captures every
  request and every publication, so no socket, network service, model or
  external file is involved.
  Given: bucket `jo2`, object `jo2-object`, and a live `STREAM.MSG.GET`
  metadata reply at the object's metadata subject.  The fake's `publish`
  succeeds and records each publication's subject and payload; its purge
  request either fails in transport or answers a valid successful
  `stream_purge_response`.  Each case gets a fresh instance of the same fake
  implementation with its selected purge outcome.
  When: the caller invokes public `delete` once in each fake-broker case.
  Then: the failure case returns the typed `Error.purgeFailed` naming
  `jo2-object`, whose caller-visible message says the metadata was already
  tombstoned and the object's chunks may remain; the recorded effects bind the
  tombstone publication to the metadata subject, decode its payload as a
  deleted zero-byte zero-chunk tombstone, and place it before the purge
  request to `$JS.API.STREAM.PURGE.OBJ_jo2`.  The success control returns
  `.ok ()` with the same publication-before-request order.

  Every assertion reads a typed result or a parsed captured value.  No
  assertion reads printed output or an internal implementation call; the
  `PASS`/`FAIL` line reports the result and nothing more.
-/
import Lean.Data.Json
import Nats.Wire
import Nats.Msg
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get

namespace JetStreamObjectPurgeFailureContract

open Lean

private abbrev Broker := Nats.JetStream.Object.Broker
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev ObjectMeta := Nats.JetStream.Object.Meta

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a purge failure after the tombstone reports the typed purge-failed outcome, and a successful purge returns ()"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo2"

/-- The object's caller-supplied name. -/
private def objectName : String := "jo2-object"

/-- The live object's chunk-group identifier. -/
private def nuid : String := "jo2nuid0001"

/-- The live object's payload: the byte at index `i` is `(37 * i + 11) % 256`,
1000 bytes, so its metadata is a live record with one chunk. -/
private def liveData : ByteArray :=
  ByteArray.mk <| ((List.range 1000).toArray.map fun index =>
    UInt8.ofNat ((37 * index + 11) % 256))

/-- The live metadata the fake broker returns for the object's subject: the
same bucket and name, with the byte count, chunk count and digest derived from
the live payload. -/
private def liveMeta : ObjectMeta :=
  { name := objectName
    bucket := bucket
    nuid := nuid
    size := liveData.size
    chunks := Nats.JetStream.Object.chunkCount liveData
    digest := Nats.JetStream.Object.digest liveData }

/-- The object's metadata subject, from the production subject rule. -/
private def metaSubject : String :=
  Nats.JetStream.Object.metaSubjectFor bucket objectName

/-- The stream-purge subject the public delete must address. -/
private def purgeSubject : String :=
  s!"$JS.API.STREAM.PURGE.{Nats.JetStream.Object.Client.streamName bucket}"

/-- The metadata read subject, from the production request rule. -/
private def metadataRequestSubject : String :=
  match Nats.JetStream.Get.GetSubject.get? (Nats.JetStream.Object.Client.streamName bucket) with
  | .ok subject => subject
  | .error message => "!" ++ message

/-- The deterministic transport failure the failure case's purge request
returns. -/
private def purgeFailureText : String :=
  "the purge transport under test refused the request"

/-- The purged count the control's success response reports, derived from the
live metadata's chunk count. -/
private def purgedCount : Nat := liveMeta.chunks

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

/-- Require the caller-visible text to contain `needle`. -/
private def assertContains (assertion needle haystack : String) : IO Unit :=
  if (haystack.splitOn needle).length > 1 then
    pure ()
  else
    fail assertion s!"expected {reprStr needle} in {reprStr haystack}"

/-! ## Fake broker -/

/-- The reply the fake broker's purge request returns. -/
private inductive PurgeReply where
  /-- A deterministic transport failure. -/
  | transportError (message : String)
  /-- A valid successful `stream_purge_response` with the purged count. -/
  | success (purged : Nat)

/-- One captured effect at the fake broker boundary. -/
private inductive Effect where
  /-- A publication: its subject and payload. -/
  | publish (subject : String) (payload : ByteArray)
  /-- A request: its subject and body. -/
  | request (subject : String) (body : ByteArray)

/-- A fake broker's shared state: the captured effects and its purge reply. -/
private structure Fake where
  /-- The effects captured so far, in the order the client produced them. -/
  effects : IO.Ref (Array Effect)
  /-- The reply this instance's purge request returns. -/
  purge : PurgeReply

/-- One effect in words, for a failure that has to show the capture. -/
private def Effect.summary : Effect → String
  | .publish subject _ => s!"publish {subject}"
  | .request subject _ => s!"request {subject}"

/-- The captured effects in words. -/
private def effectSummaries (effects : Array Effect) : String :=
  String.intercalate ", " (effects.toList.map Effect.summary)

/-- The effect captured at `index`, when there is one. -/
private def effectAt (effects : Array Effect) (index : Nat) : Option Effect :=
  match effects.toList.drop index with
  | effect :: _ => some effect
  | [] => none

/-- The first index whose effect satisfies `predicate`. -/
private def findIndex (effects : Array Effect) (predicate : Effect → Bool) :
    Option Nat :=
  (List.range effects.size).find? fun index =>
    match effectAt effects index with
    | some effect => predicate effect
    | none => false

/-- Whether an effect is the tombstone publication on the metadata subject. -/
private def isTombstonePublication : Effect → Bool
  | .publish subject _ => subject == metaSubject
  | .request _ _ => false

/-- Whether an effect is the purge request on the stream-purge subject. -/
private def isPurgeRequest : Effect → Bool
  | .request subject _ => subject == purgeSubject
  | .publish _ _ => false

/-- A reply message carrying `text` as its payload. -/
private def messageOf (subject text : String) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString subject
    payload := Nats.Wire.viewOfString text }

/-- Encode bytes as standard base64: the object store's padded base64url
alphabet, translated to the standard alphabet the message-get decoder reads. -/
private def standardBase64 (bytes : ByteArray) : String :=
  String.ofList <| ((Nats.JetStream.Object.base64UrlEncode bytes).toList.map fun char =>
    if char == '-' then '+' else if char == '_' then '/' else char)

/-- The fake broker's valid success envelope for the metadata request: the
message carries the object's metadata subject, sequence 1, a string time, and
the standard-base64 encoding of `Meta.toJson` for the live metadata. -/
private def metadataReplyJson : Json :=
  Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_msg_get_response")
    , ("message", Json.mkObj
        [ ("subject", Json.str metaSubject)
        , ("seq", Lean.toJson (1 : Nat))
        , ("data", Json.str
            (standardBase64 (Nats.JetStream.Object.Meta.toJson liveMeta).compress.toUTF8))
        , ("time", Json.str "2026-11-30T00:00:00Z")
        ]) ]

/-- The fake broker's valid successful `stream_purge_response`. -/
private def purgeSuccessJson (purged : Nat) : Json :=
  Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_purge_response")
    , ("success", Json.bool true)
    , ("purged", Lean.toJson purged) ]

/-- The `last_by_subj` the metadata request selected, when it carries one. -/
private def lastBySubjOf (body : ByteArray) : Option String :=
  match String.fromUTF8? body with
  | none => none
  | some text =>
    match Json.parse text with
    | .error _ => none
    | .ok json =>
      match json.getObjVal? "last_by_subj" with
      | .ok value =>
        match value.getStr? with
        | .ok subject => some subject
        | .error _ => none
      | .error _ => none

/-- The fake broker: records every request and publication, answers the
metadata request with the live metadata envelope, and returns either the
fixed transport failure or the successful purge response for the purge
request. -/
private def fakeBroker (fake : Fake) : Broker :=
  { request := fun subject body _timeout => do
      fake.effects.modify fun effects => effects.push (.request subject body)
      if subject == metadataRequestSubject then
        match lastBySubjOf body with
        | some selected =>
          if selected == metaSubject then
            pure (.ok (messageOf metaSubject metadataReplyJson.compress))
          else
            pure (.error
              s!"the metadata request selected {selected}, expected {metaSubject}")
        | none =>
          pure (.error "the metadata request carries no last_by_subj selector")
      else if subject == purgeSubject then
        match fake.purge with
        | .transportError message => pure (.error message)
        | .success purged =>
          pure (.ok (messageOf subject (purgeSuccessJson purged).compress))
      else
        pure (.error s!"the fake broker received an unexpected request on {subject}")
    publish := fun subject payload _headers => do
      fake.effects.modify fun effects => effects.push (.publish subject payload)
      pure (.ok ()) }

/-- Build a client over a fresh fake instance with the selected purge reply. -/
private def clientOver (purge : PurgeReply) : IO (Fake × ObjectClient) := do
  let effects ← IO.mkRef (#[] : Array Effect)
  let fake : Fake := { effects := effects, purge := purge }
  match ← Nats.JetStream.Object.Client.create (fakeBroker fake) bucket with
  | .ok client => pure (fake, client)
  | .error error => fail "the object client is created for the bucket" (toString error)

/-! ## Captured effects -/

/-- The tombstone publication's index and the purge request's index, requiring
both to be captured and the publication to precede the request. -/
private def publicationAndPurgeIndices (effects : Array Effect) : IO (Nat × Nat) := do
  let publicationIndex ←
    match findIndex effects isTombstonePublication with
    | some index => pure index
    | none =>
      fail "the tombstone publication is captured on the object's metadata subject"
        s!"no publication on {metaSubject}; effects: {effectSummaries effects}"
  let purgeIndex ←
    match findIndex effects isPurgeRequest with
    | some index => pure index
    | none =>
      fail s!"the purge request is captured on {purgeSubject}"
        s!"no such request; effects: {effectSummaries effects}"
  if publicationIndex < purgeIndex then
    pure (publicationIndex, purgeIndex)
  else
    fail "the tombstone publication precedes the purge request"
      s!"publication at effect {publicationIndex}, purge request at effect {purgeIndex}"

/-- Decode the captured tombstone publication: the payload is object metadata
marking the object deleted with no bytes and no chunks. -/
private def observeTombstone (effects : Array Effect) (publicationIndex : Nat) :
    IO Unit := do
  let payload :=
    match effectAt effects publicationIndex with
    | some (.publish _ payload) => payload
    | _ => ByteArray.empty
  match String.fromUTF8? payload with
  | none =>
    fail "the tombstone publication payload is UTF-8 object metadata"
      "the captured payload is not UTF-8"
  | some text =>
    match Nats.JetStream.Object.Meta.ofJsonString? text with
    | .error message =>
      fail "the tombstone publication payload decodes as object metadata" message
    | .ok tombstone =>
      assertEq "the tombstone publication marks the object deleted"
        true tombstone.deleted
      assertEq "the tombstone publication records no bytes" 0 tombstone.size
      assertEq "the tombstone publication records no chunks" 0 tombstone.chunks

/-! ## The two cases -/

/-- The failure case: the purge request fails in transport after the tombstone
is published, and the public delete reports the typed `purgeFailed` outcome. -/
private def failureCase : IO Unit := do
  let (fake, client) ← clientOver (.transportError purgeFailureText)
  match ← Nats.JetStream.Object.Client.delete client objectName with
  | .error (.purgeFailed name detail) =>
    assertEq "delete reports the typed purgeFailed outcome for the submitted name"
      objectName name
    let message := Nats.JetStream.Object.Client.Error.message (.purgeFailed name detail)
    assertContains "the purgeFailed message says the metadata was already tombstoned"
      "already tombstoned" message
    assertContains "the purgeFailed message says the object's chunks may remain"
      "chunks may remain" message
  | .error error =>
    fail "delete reports the typed purgeFailed outcome" (toString error)
  | .ok () =>
    fail "delete reports the typed purgeFailed outcome" "delete reported success"
  let effects ← fake.effects.get
  let (publicationIndex, _) ← publicationAndPurgeIndices effects
  observeTombstone effects publicationIndex

/-- The affirmative control: the same fake implementation answers the purge
request successfully, so delete returns success with the same order. -/
private def successCase : IO Unit := do
  let (fake, client) ← clientOver (.success purgedCount)
  match ← Nats.JetStream.Object.Client.delete client objectName with
  | .ok () => pure ()
  | .error error => fail "delete reports a successful purge" (toString error)
  let effects ← fake.effects.get
  let _ ← publicationAndPurgeIndices effects
  pure ()

/-! ## Entry point -/

private def run (_args : List String) : IO UInt32 := do
  let cases : List (String × IO Unit) :=
    [ ("purge failure", failureCase)
    , ("successful purge control", successCase) ]
  let failures ← IO.mkRef (#[] : Array String)
  for (label, action) in cases do
    try
      action
    catch error =>
      failures.modify fun accumulated => accumulated.push s!"{label}: {error}"
  let observed ← failures.get
  if observed.isEmpty then
    IO.println s!"PASS  {checkName}"
    return 0
  else
    IO.println s!"FAIL  {checkName}"
    for message in observed do
      IO.println s!"      {message}"
    return 1

end JetStreamObjectPurgeFailureContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  JetStreamObjectPurgeFailureContract.run args
