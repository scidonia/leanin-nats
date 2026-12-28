/-
  JO14: a domain-configured LeanIn bridge and object client address their
  JetStream API and fetch requests under `$JS.JO14DOM.API`, `watchNext`
  returns the stored put metadata, a same-run default-prefix control addresses
  `$JS.API` on its own connection, and `$O` object data subjects, payloads,
  digests and headers stay unchanged.

  The live scenario runs against an isolated `nats-server v2.15.3` configured
  with `jetstream { domain: JO14DOM }` and `-DV`, whose protocol trace is read
  from `NATS_JETSTREAM_OBJECT_BROKER_LOG`.  The configured client creates
  bucket `JO14B`, reads its status, updates its byte limit, opens a metadata
  watch, puts `jo14-object` with fixed payload bytes, reads it back, reads its
  metadata and info, lists the bucket, pulls the put metadata with `watchNext`
  and stops its watch, updates the metadata and links `jo14-link`.  A second,
  default-prefix client on its own connection reads the same bucket and stored
  object, puts and watches `jo14-default`, reads it back and deletes its own
  object.  The configured client then deletes `jo14-object`, seals the bucket
  and deletes it.

  The trace assertions parse connection ids, inbound PUB/HPUB and outbound
  MSG/HMSG frames, their declared sizes and their paired payload lines.  Each
  connection's JetStream API publications stay within its own root
  (`$JS.JO14DOM.API.` configured, `$JS.API.` default); the configured fetch's
  exact subject, reply inbox and parsed request body are bound to the
  configured connection and its server mapping line is present; the default
  fetch's exact subject, reply inbox and equal request body are bound to the
  default connection; every object data publication stays on its `$O.JO14B...`
  subject with headerless chunks, `Nats-Rollup: sub` metadata headers and the
  stored payload bytes; and each watch delivery decodes its `$JS.ACK` reply to
  the stream, consumer and the sequence the put metadata publication was
  acknowledged with.  A failed relation prints one `FAIL` line with expected
  and observed values and exits 1.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Stream
import Nats.JetStream.Ack
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Get
import JetStreamObjectTcp

open Lean
open Nats.JetStream

namespace JetStreamObjectJO14Contract

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev ObjectError := Nats.JetStream.Object.Client.Error
private abbrev ObjectMeta := Nats.JetStream.Object.Meta
private abbrev ObjectDocument := Nats.JetStream.Object.Meta.Document
private abbrev ObjectLink := Nats.JetStream.Object.Meta.Link
private abbrev WatchHandle := Nats.JetStream.Object.Watch.Handle
private abbrev WatchEntry := Nats.JetStream.Object.Watch.Entry

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream object: a domain-configured LeanIn bridge and object client address their API and fetch requests under $JS.JO14DOM.API, watchNext returns the stored put metadata, a same-run default-prefix control addresses $JS.API on its own connection, and $O object data subjects, payloads, digests and headers stay unchanged"

/-- The JetStream domain the broker is configured with and the configured
client addresses. -/
private def domain : String := "JO14DOM"

/-- The configured client's API root. -/
private def configuredApiRoot : String := "$JS.JO14DOM.API"

/-- The bucket both clients address. -/
private def bucket : String := "JO14B"

/-- The bucket's stream. -/
private def streamName : String := Nats.JetStream.Object.Client.streamName bucket

/-- The object the configured client stores, reads, updates and deletes. -/
private def objectName : String := "jo14-object"

/-- The link the configured client creates. -/
private def linkName : String := "jo14-link"

/-- The object the default control stores, watches, reads and deletes. -/
private def defaultObjectName : String := "jo14-default"

/-- The configured client's metadata subject, `$O.JO14B.M.am8xNC1vYmplY3Q=`
when the object name is `jo14-object`. -/
private def configuredMetaSubject : String :=
  Nats.JetStream.Object.metaSubjectFor bucket objectName

/-- The configured client's link metadata subject. -/
private def linkMetaSubject : String :=
  Nats.JetStream.Object.metaSubjectFor bucket linkName

/-- The default control's metadata subject. -/
private def defaultMetaSubject : String :=
  Nats.JetStream.Object.metaSubjectFor bucket defaultObjectName

/-- The configured client's metadata watch consumer. -/
private def configuredConsumer : String := "JO14WATCH"

/-- The default control's metadata watch consumer. -/
private def defaultConsumer : String := "JO14WATCHD"

/-- The configured client's inbox namespace. -/
private def configuredInboxId : String := "jo14domain"

/-- The default control's inbox namespace. -/
private def defaultInboxId : String := "jo14default"

/-- The configured client's fetch reply inbox. -/
private def configuredFetchInbox : String :=
  s!"FETCH.{configuredInboxId}.0"

/-- The default control's fetch reply inbox. -/
private def defaultFetchInbox : String :=
  s!"FETCH.{defaultInboxId}.0"

/-- The UTF-8 text of the stored object content. -/
private def payloadText : String := "JO14 payload bytes"

/-- The stored object content bytes. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The description the metadata update supplies. -/
private def updatedDescription : String := "JO14 updated description"

/-- The user metadata map the metadata update supplies. -/
private def updatedUserMetadata : List (String × String) :=
  [("owner", "jo14"), ("kind", "object")]

/-- The user-metadata pairs in key order, so a reordered wire map still
compares equal. -/
private def sortedUserMetadata (entries : List (String × String)) :
    Array (String × String) :=
  entries.toArray.qsort fun left right => left.1 < right.1

/-- The positive byte limit the bucket update requests. -/
private def requestedMaxBytes : Int := 1048576

/-- The configured client's exact wire subjects. -/
private def configuredStreamCreateSubject : String :=
  s!"{configuredApiRoot}.STREAM.CREATE.{streamName}"

private def configuredStreamInfoSubject : String :=
  s!"{configuredApiRoot}.STREAM.INFO.{streamName}"

private def configuredStreamUpdateSubject : String :=
  s!"{configuredApiRoot}.STREAM.UPDATE.{streamName}"

private def configuredStreamDeleteSubject : String :=
  s!"{configuredApiRoot}.STREAM.DELETE.{streamName}"

private def configuredStreamPurgeSubject : String :=
  s!"{configuredApiRoot}.STREAM.PURGE.{streamName}"

private def configuredMsgGetSubject : String :=
  s!"{configuredApiRoot}.STREAM.MSG.GET.{streamName}"

private def configuredConsumerCreateSubject : String :=
  s!"{configuredApiRoot}.CONSUMER.CREATE.{streamName}.{configuredConsumer}"

private def configuredFetchSubject : String :=
  s!"{configuredApiRoot}.CONSUMER.MSG.NEXT.{streamName}.{configuredConsumer}"

private def configuredConsumerDeleteSubject : String :=
  s!"{configuredApiRoot}.CONSUMER.DELETE.{streamName}.{configuredConsumer}"

/-- The server's domain mapping line for the configured fetch reflects the
request subject to the server's unprefixed JetStream API subject. -/
private def configuredFetchMappingText : String :=
  s!"<<- [MAPPING {configuredFetchSubject} -> $JS.API.CONSUMER.MSG.NEXT.{streamName}.{configuredConsumer}]"

/-- The default-prefix control's exact wire subjects. -/
private def defaultStreamInfoSubject : String :=
  s!"$JS.API.STREAM.INFO.{streamName}"

private def defaultMsgGetSubject : String :=
  s!"$JS.API.STREAM.MSG.GET.{streamName}"

private def defaultStreamPurgeSubject : String :=
  s!"$JS.API.STREAM.PURGE.{streamName}"

private def defaultConsumerCreateSubject : String :=
  s!"$JS.API.CONSUMER.CREATE.{streamName}.{defaultConsumer}"

private def defaultFetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{defaultConsumer}"

private def defaultConsumerDeleteSubject : String :=
  s!"$JS.API.CONSUMER.DELETE.{streamName}.{defaultConsumer}"

/-- The fetch request the object client's `watchNext` sends: one message with
`no_wait` and no server wait. -/
private def expectedWatchRequest : Fetch.FetchRequest :=
  { batch := 1, expires := none, no_wait := true }

/-! ## Reporting helpers -/

/-- Fail unless `expected` and `observed` agree, naming both (pure result). -/
private def checkEqIn {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `expected` and `observed` agree, naming both (IO result). -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit := do
  match checkEqIn label expected observed with
  | .ok () => pure ()
  | .error message => throw message

/-- An object client error in words. -/
private def objectErrorMessage (error : ObjectError) : String :=
  Nats.JetStream.Object.Client.Error.message error

/-- Require an object client operation's typed success result. -/
private def checkResult {α : Type} (label : String)
    (action : IO (Except ObjectError α)) : ExceptT String IO α := do
  match ← action with
  | .ok value => pure value
  | .error error =>
    throw s!"{label}: expected `.ok`, observed {objectErrorMessage error}"

/-- Require a watch pull to deliver one metadata entry. -/
private def requireEntry (label : String)
    (action : IO (Except ObjectError (Option WatchEntry))) :
    ExceptT String IO WatchEntry := do
  match ← action with
  | .error error =>
    throw s!"{label}: expected `.ok (some entry)`, observed {objectErrorMessage error}"
  | .ok none =>
    throw s!"{label}: expected `.ok (some entry)`, observed `.ok none`"
  | .ok (some entry) => pure entry

/-- Sort strings so an unordered listing compares by names. -/
private def sortedNames (names : Array String) : Array String :=
  names.qsort fun left right => left < right

/-- Run `action` against a started bridge client, closing the client on both
the result and exception paths. -/
private def withBridgeClientIO (label : String) (config : TransportBridge.Config)
    (action : TransportBridge.Client → ExceptT String IO α) :
    IO (Except String α) := do
  match ← TransportBridge.start config with
  | .error error => return .error s!"starting the {label} client: {error.message}"
  | .ok tcp =>
    let result ←
      try
        ExceptT.run (action tcp)
      catch error => do
        let _ ← TransportBridge.Client.close tcp
        throw error
    match ← TransportBridge.Client.close tcp with
    | .error error => return .error s!"closing the {label} client: {error.message}"
    | .ok () => return result

/-! ## The configured client -/

/-- The configured client's operations: bucket lifecycle, object put/get/
metadata/info/list/update/link, and the metadata watch with its `watchNext`
fetch.  The default-prefix control runs in the middle while the bucket is
open, and the configured client then deletes the object, seals the bucket and
deletes it.  Returns the put metadata and the default control's put metadata. -/
private def configuredClientPhase (tcp : Transport) (domainPrefix : ApiPrefix)
    (port : UInt16)
    (control : UInt16 → ObjectMeta → ExceptT String IO ObjectMeta) :
    ExceptT String IO (ObjectMeta × ObjectMeta) := do
  let client ←
    match ← JetStreamObjectTcp.clientFor tcp bucket 5000 domainPrefix with
    | .ok client => pure client
    | .error error =>
      throw s!"the configured object client: expected `.ok`, observed \
               {objectErrorMessage error}"
  checkEq "the configured object client's API prefix" configuredApiRoot
    client.apiPrefix.prefix

  let _ ← checkResult "creating bucket JO14B"
    (Nats.JetStream.Object.Client.createBucket client)
  let status ← checkResult "reading the bucket status"
    (Nats.JetStream.Object.Client.bucketStatus client)
  checkEq "the created bucket's stream name" streamName status.config.name
  checkEq "the created bucket's stream subjects"
    (sortedNames #[Nats.JetStream.Object.Client.chunkSubjectFilter bucket,
      Nats.JetStream.Object.Client.metaSubjectFilter bucket])
    (sortedNames status.config.subjects)
  checkEq "the created bucket's retention" Nats.JetStream.RetentionPolicy.limits
    status.config.retention
  checkEq "the created bucket's storage" Nats.JetStream.StoragePolicy.file
    status.config.storage
  checkEq "the created bucket's discard" Nats.JetStream.DiscardPolicy.new
    status.config.discard

  let updated ← checkResult "updating the bucket max bytes"
    (Nats.JetStream.Object.Client.updateBucket client requestedMaxBytes)
  checkEq "the bucket update response's max_bytes" requestedMaxBytes
    updated.config.max_bytes

  let handle ← checkResult "starting the configured metadata watch"
    (Nats.JetStream.Object.Client.watch client configuredConsumer)
  checkEq "the configured watch handle's stream" streamName handle.stream
  checkEq "the configured watch handle's consumer" configuredConsumer
    handle.consumer

  let putMeta ← checkResult "storing the configured object"
    (Nats.JetStream.Object.Client.put client objectName payload)
  checkEq "the put's object name" objectName putMeta.name
  checkEq "the put's bucket" bucket putMeta.bucket
  checkEq "the put's byte count" payload.size putMeta.size
  checkEq "the put's chunk count" (Nats.JetStream.Object.chunkCount payload)
    putMeta.chunks
  checkEq "the put's digest" (Nats.JetStream.Object.digest payload)
    putMeta.digest
  checkEq "the put's description" "" putMeta.description
  checkEq "the put's deleted flag" false putMeta.deleted
  if putMeta.nuid.isEmpty then
    throw "the put's nuid: expected a nonempty chunk-group identifier, observed \"\""

  let stored ← checkResult "reading the configured object back"
    (Nats.JetStream.Object.Client.get client objectName)
  checkEq "the configured read-back's metadata" putMeta stored.metadata
  checkEq "the configured read-back's bytes" payload stored.data

  let document ← checkResult "reading the configured object metadata"
    (Nats.JetStream.Object.Client.metadata client objectName)
  checkEq "the metadata document's record" putMeta document.objectMeta
  checkEq "the metadata document's link" (none : Option ObjectLink)
    document.link
  checkEq "the metadata document's user metadata"
    ([] : List (String × String)) document.userMetadata

  let objectInfo ← checkResult "reading the configured object info"
    (Nats.JetStream.Object.Client.info client objectName)
  checkEq "the info document's record" putMeta objectInfo.document.objectMeta
  checkEq "the info chunk count"
    (Nats.JetStream.Object.chunkCount payload) objectInfo.chunks.size
  let chunk := objectInfo.chunks[0]!
  checkEq "the info chunk index" 0 chunk.index
  checkEq "the info chunk subject"
    (Nats.JetStream.Object.chunkSubjectFor bucket putMeta.nuid) chunk.subject
  checkEq "the info chunk size" payload.size chunk.size
  checkEq "the info chunk digest" (Nats.JetStream.Object.chunkDigest payload)
    chunk.digest
  if chunk.seq == 0 then
    throw "the info chunk's stream sequence: expected a positive sequence, observed 0"

  let metas ← checkResult "listing the bucket"
    (Nats.JetStream.Object.Client.list client)
  checkEq "the bucket listing's names" #[objectName]
    (sortedNames (metas.map fun objectMeta => objectMeta.name))
  checkEq "the bucket listing's metadata" [putMeta] metas.toList

  let entry ← requireEntry "the configured watchNext"
    (Nats.JetStream.Object.Client.watchNext client handle)
  checkEq "the configured watchNext entry's kind"
    Nats.JetStream.Object.Watch.Kind.put entry.kind
  checkEq "the configured watchNext entry's name" objectName entry.name
  checkEq "the configured watchNext entry's metadata" putMeta entry.metadata

  let _ ← checkResult "stopping the configured watch"
    (Nats.JetStream.Object.Client.stopWatch client handle)

  let updatedDocument ← checkResult "updating the configured object metadata"
    (Nats.JetStream.Object.Client.update client objectName
      (description := some updatedDescription)
      (userMetadata := some updatedUserMetadata))
  checkEq "the updated document's record"
    { putMeta with description := updatedDescription }
    updatedDocument.objectMeta
  checkEq "the updated document's user metadata"
    (sortedUserMetadata updatedUserMetadata)
    (sortedUserMetadata updatedDocument.userMetadata)
  checkEq "the updated document's link" (none : Option ObjectLink)
    updatedDocument.link

  let reread ← checkResult "rereading the updated metadata"
    (Nats.JetStream.Object.Client.metadata client objectName)
  checkEq "the reread metadata's record" updatedDocument.objectMeta
    reread.objectMeta
  checkEq "the reread metadata's user metadata"
    (sortedUserMetadata updatedUserMetadata)
    (sortedUserMetadata reread.userMetadata)

  let linkDocument ← checkResult "linking the object"
    (Nats.JetStream.Object.Client.link client linkName bucket objectName)
  checkEq "the link document's name" linkName linkDocument.objectMeta.name
  checkEq "the link document's bucket" bucket linkDocument.objectMeta.bucket
  checkEq "the link document's size" 0 linkDocument.objectMeta.size
  checkEq "the link document's chunk count" 0 linkDocument.objectMeta.chunks
  checkEq "the link document's digest" "" linkDocument.objectMeta.digest
  checkEq "the link document's target"
    (some ({ bucket := bucket, name := some objectName } : ObjectLink))
    linkDocument.link
  let linkRead ← checkResult "reading the link metadata"
    (Nats.JetStream.Object.Client.metadata client linkName)
  checkEq "the reread link metadata's record" linkDocument.objectMeta
    linkRead.objectMeta
  checkEq "the reread link metadata's target" linkDocument.link linkRead.link

  let defaultMeta ← control port putMeta

  let _ ← checkResult "deleting the configured object"
    (Nats.JetStream.Object.Client.delete client objectName)
  let tombstone ← checkResult "reading the deleted object's metadata"
    (Nats.JetStream.Object.Client.metadata client objectName)
  checkEq "the tombstone's deleted flag" true tombstone.objectMeta.deleted
  checkEq "the tombstone's nuid" putMeta.nuid tombstone.objectMeta.nuid
  checkEq "the tombstone's size" 0 tombstone.objectMeta.size
  checkEq "the tombstone's chunks" 0 tombstone.objectMeta.chunks
  checkEq "the tombstone's digest" "" tombstone.objectMeta.digest

  let sealed ← checkResult "sealing the bucket"
    (Nats.JetStream.Object.Client.seal client)
  checkEq "the seal response's stream name" streamName sealed.config.name

  let _ ← checkResult "deleting the bucket"
    (Nats.JetStream.Object.Client.deleteBucket client)

  pure (putMeta, defaultMeta)

/-! ## The default-prefix control -/

/-- The same-run default-prefix control on its own connection: it reads the
same bucket and stored configured object, starts its own metadata watch, puts,
watches, reads back and deletes its own object on the same payload bytes. -/
private def defaultControlPhase (port : UInt16) (putMeta : ObjectMeta) :
    ExceptT String IO ObjectMeta := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port := port, inboxId := defaultInboxId }
  checkEq "the default control's bridge API prefix" ApiPrefix.default.prefix
    config.apiPrefix.prefix
  withBridgeClientIO "default" config (fun tcp => do
    let client ←
      match ← JetStreamObjectTcp.clientFor tcp bucket with
      | .ok client => pure client
      | .error error =>
        throw s!"the default object client: expected `.ok`, observed \
                 {objectErrorMessage error}"
    checkEq "the default object client's API prefix" ApiPrefix.default.prefix
      client.apiPrefix.prefix

    let status ← checkResult "reading the bucket status from the default control"
      (Nats.JetStream.Object.Client.bucketStatus client)
    checkEq "the default control sees the bucket's stream" streamName
      status.config.name
    checkEq "the default control sees the updated bucket limit"
      requestedMaxBytes status.config.max_bytes

    let configuredRead ←
      checkResult "reading the configured object's metadata from the default control"
        (Nats.JetStream.Object.Client.metadata client objectName)
    checkEq "the default control reads the configured object's metadata record"
      { putMeta with description := updatedDescription }
      configuredRead.objectMeta
    checkEq "the default control reads the configured object's annotations"
      (sortedUserMetadata updatedUserMetadata)
      (sortedUserMetadata configuredRead.userMetadata)

    let storedConfigured ←
      checkResult "reading the configured object from the default control"
        (Nats.JetStream.Object.Client.get client objectName)
    checkEq "the default control read-back's metadata"
      { putMeta with description := updatedDescription }
      storedConfigured.metadata
    checkEq "the default control read-back's bytes" payload
      storedConfigured.data

    let handle ← checkResult "starting the default control watch"
      (Nats.JetStream.Object.Client.watch client defaultConsumer)
    checkEq "the default control watch's stream" streamName handle.stream
    checkEq "the default control watch's consumer" defaultConsumer
      handle.consumer

    let defaultMeta ← checkResult "storing the default control object"
      (Nats.JetStream.Object.Client.put client defaultObjectName payload)
    checkEq "the default control put's name" defaultObjectName defaultMeta.name
    checkEq "the default control put's bucket" bucket defaultMeta.bucket
    checkEq "the default control put's byte count" payload.size defaultMeta.size
    checkEq "the default control put's chunk count"
      (Nats.JetStream.Object.chunkCount payload) defaultMeta.chunks
    checkEq "the default control put's digest equals the configured object's"
      putMeta.digest defaultMeta.digest
    checkEq "the default control put's description" "" defaultMeta.description
    if defaultMeta.nuid.isEmpty then
      throw "the default control put's nuid: expected a nonempty chunk-group identifier, observed \"\""

    let entry ← requireEntry "the default control watchNext"
      (Nats.JetStream.Object.Client.watchNext client handle)
    checkEq "the default control watchNext entry's kind"
      Nats.JetStream.Object.Watch.Kind.put entry.kind
    checkEq "the default control watchNext entry's name" defaultObjectName
      entry.name
    checkEq "the default control watchNext entry's metadata" defaultMeta
      entry.metadata

    let _ ← checkResult "stopping the default control watch"
      (Nats.JetStream.Object.Client.stopWatch client handle)

    let stored ← checkResult "reading the default control object back"
      (Nats.JetStream.Object.Client.get client defaultObjectName)
    checkEq "the default control read-back's metadata" defaultMeta
      stored.metadata
    checkEq "the default control read-back's bytes" payload stored.data

    let _ ← checkResult "deleting the default control object"
      (Nats.JetStream.Object.Client.delete client defaultObjectName)

    pure defaultMeta)

/-! ## The broker's protocol trace -/

/-- One trace line, with its position, the connection id the server named it
by, and the line's text after that id. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String
  deriving Repr

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace's lines, each bound to its position and the connection id it
names. -/
private def traceRows (trace : String) : List TraceRow :=
  let rec go (ordinal : Nat) : List String → List TraceRow
    | [] => []
    | line :: rest =>
      match line.splitOn " - cid:" with
      | _ :: afterCid :: _ =>
        match afterCid.splitOn " - " with
        | cidText :: tail =>
          match cidText.toNat? with
          | some cid =>
            { ordinal, cid, text := dropClientTag (String.intercalate " - " tail) } ::
              go (ordinal + 1) rest
          | none => go (ordinal + 1) rest
        | [] => go (ordinal + 1) rest
      | _ => go (ordinal + 1) rest
  go 0 (trace.splitOn "\n")

/-- The trace lines of one connection, in emission order. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  subject : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  subject : String
  sid : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The inbound `PUB` or `HPUB` a trace row records, when it records one. -/
private def inboundPublication? (text : String) : Option InboundPublication :=
  match text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, reply := none, headerSize := none, totalSize }
        | none => none
      | [subject, reply, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, reply := some reply, headerSize := none, totalSize }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, reply, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := none, headerSize := none, totalSize }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := some reply, headerSize := none, totalSize }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "->> [HMSG " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, sid, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, sid, reply, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a `MSG_PAYLOAD` trace row records, as the JSON array's first
element. -/
private def payloadText? (text : String) : Option String :=
  let payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a header row: the next payload line on the same
connection in the same direction, skipping a domain mapping line the server
prints between a request and its payload.  Another frame header before a
payload line ends the search without a body. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  let rec find : List TraceRow → Option String
    | [] => none
    | row :: tail =>
      if outboundRow row != outboundRow header then find tail
      else
        match payloadText? row.text with
        | some payload => some payload
        | none =>
          match row.text.dropPrefix? "<<- [" with
          | some inner =>
            if inner.startsWith "MAPPING " then find tail else none
          | none => none
  find rest

/-- One inbound publication, with its trace position, connection and paired
payload line. -/
private structure InboundEntry where
  ordinal : Nat
  cid : Nat
  publication : InboundPublication
  traced : Option String
  deriving Repr

/-- One outbound message, with its trace position, connection and paired
payload line. -/
private structure OutboundEntry where
  ordinal : Nat
  cid : Nat
  message : OutboundMessage
  traced : Option String
  deriving Repr

/-- Every inbound publication the trace records, paired with the payload row
that follows it on the same connection and direction. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          { ordinal := header.ordinal, cid, publication,
            traced := pairedPayload? header rest } :: collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- Every outbound message the trace records, paired with the payload row that
follows it on the same connection and direction. -/
private def outboundEntries (rows : List TraceRow) : List OutboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List OutboundEntry
      | [] => []
      | header :: rest =>
        match outboundMessage? header.text with
        | some message =>
          { ordinal := header.ordinal, cid, message,
            traced := pairedPayload? header rest } :: collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- A traced payload split into its optional `NATS/1.0` header block and its
body, accepted only when the frame's declared size agrees. -/
private structure TracedPayload where
  headerBlock : Option String
  body : String
  deriving Repr

/-- Split a traced payload, requiring its byte size to agree with the declared
size and its `NATS/1.0` header block to be present exactly when the frame
declares header bytes. -/
private def tracedPayloadOf (headerSize : Option Nat) (totalSize : Nat)
    (traced : String) : Except String TracedPayload := do
  let tracedSize := traced.toUTF8.size
  match headerSize with
  | some headerSize =>
    if tracedSize != totalSize && tracedSize + headerSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares \
        {headerSize} header bytes of {totalSize} total; the trace line is not \
        the complete body"
  | none =>
    if tracedSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares \
        {totalSize}; the trace line is not the complete body"
  if traced.startsWith "NATS/1.0" then
    match traced.splitOn "\r\n\r\n" with
    | header :: body :: rest =>
      pure { headerBlock := some header,
             body := String.intercalate "\r\n\r\n" (body :: rest) }
    | _ => throw "a traced NATS/1.0 header block has no terminating blank line"
  else
    match headerSize with
    | some _ =>
      throw "a traced header frame's payload has no NATS/1.0 header block"
    | none => pure { headerBlock := none, body := traced }

/-- One inbound publication's traced payload. -/
private def inboundTracedPayload (label : String) (entry : InboundEntry) :
    Except String TracedPayload := do
  let text ←
    match entry.traced with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the publication"
  tracedPayloadOf entry.publication.headerSize entry.publication.totalSize text

/-- One outbound message's traced payload. -/
private def outboundTracedPayload (label : String) (entry : OutboundEntry) :
    Except String TracedPayload := do
  let text ←
    match entry.traced with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the message"
  tracedPayloadOf entry.message.headerSize entry.message.totalSize text

/-- The field list every metadata publication's header block carries. -/
private def rollupHeaderFields : List String := ["Nats-Rollup: sub"]

/-- Require a traced payload's header block to carry exactly the rollup field. -/
private def checkRollupHeader (label : String) (payload : TracedPayload) :
    Except String Unit := do
  let block ←
    match payload.headerBlock with
    | some block => pure block
    | none => throw s!"{label}: expected a NATS/1.0 header block, observed a headerless frame"
  match block.splitOn "\r\n" with
  | status :: fields =>
    if !status.startsWith "NATS/1.0" then
      throw s!"{label}: expected the status line NATS/1.0, observed {repr status}"
    checkEqIn s!"{label}: header fields" rollupHeaderFields fields
  | [] => throw s!"{label}: observed an empty header block"

/-- Decode a traced object metadata document. -/
private def parseDocument (label : String) (body : String) :
    Except String ObjectDocument := do
  let json ←
    match Json.parse body with
    | .ok json => pure json
    | .error message =>
      throw s!"{label}: the traced payload is not JSON: {message}"
  match Nats.JetStream.Object.Meta.Document.ofJson? json with
  | .ok document => pure document
  | .error message =>
    throw s!"{label}: the traced payload did not decode as object metadata: {message}"

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : ExceptT String IO (List TraceRow) := do
  let path ← liftM (IO.getEnv "NATS_JETSTREAM_OBJECT_BROKER_LOG")
  let path ←
    match path with
    | some path => pure path
    | none =>
      throw "no broker trace: set NATS_JETSTREAM_OBJECT_BROKER_LOG (scripts/test.sh JO14 does)"
  let outcome ← liftM (do
    try
      let text ← IO.FS.readFile path
      pure (.ok (traceRows text) : Except String (List TraceRow))
    catch error =>
      pure (.error s!"could not read the broker trace at {repr path}: {error}"))
  match outcome with
  | .ok rows => pure rows
  | .error message => throw message

/-! ## Trace relations -/

/-- The one item a relation expects, failing on none or many. -/
private def expectOne {α : Type} (label : String) (items : List α) :
    Except String α :=
  match items with
  | [item] => pure item
  | [] => throw s!"{label}: expected exactly one, observed none"
  | items => throw s!"{label}: expected exactly one, observed {items.length}"

/-- The first item, failing when there are none. -/
private def expectFirst {α : Type} (label : String) (items : List α) :
    Except String α :=
  match items with
  | item :: _ => pure item
  | [] => throw s!"{label}: expected at least one, observed none"

/-- Require at least `minimum` items. -/
private def expectAtLeast {α : Type} (label : String) (minimum : Nat)
    (items : List α) : Except String Unit :=
  if items.length < minimum then
    throw s!"{label}: expected at least {minimum}, observed {items.length}"
  else
    pure ()

/-- Require exactly `expected` items. -/
private def expectCount {α : Type} (label : String) (expected : Nat)
    (items : List α) : Except String Unit :=
  if items.length == expected then
    pure ()
  else
    throw s!"{label}: expected {expected}, observed {items.length}"

/-- The inbound publications on one connection with exact `subject`. -/
private def onSubject (inbound : List InboundEntry) (cid : Nat)
    (subject : String) : List InboundEntry :=
  inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject

/-- The one inbound publication on `cid` whose subject is `subject`. -/
private def findOnePublication (label : String) (inbound : List InboundEntry)
    (cid : Nat) (subject : String) : Except String InboundEntry :=
  expectOne label (onSubject inbound cid subject)

/-- Require a publication's reply inbox to start with `expectedPrefix`. -/
private def checkReplyInbox (label : String) (expectedPrefix reply : String) :
    Except String Unit :=
  if reply.startsWith expectedPrefix then
    pure ()
  else
    throw s!"{label}: expected the reply inbox under {repr expectedPrefix}, \
             observed {repr reply}"

/-- Parse a traced `CONSUMER.MSG.NEXT` request body as the fetch request. -/
private def parseFetchRequest (label body : String) :
    Except String Fetch.FetchRequest := do
  let json ←
    match Json.parse body with
    | .ok json => pure json
    | .error message =>
      throw s!"{label}: the traced request body is not JSON: {message}"
  match Fetch.FetchRequest.ofJson? json with
  | .ok request => pure request
  | .error message =>
    throw s!"{label}: the traced request body did not decode: {message}"

/-- Find the one fetch request publication with exact `subject` and
`replyInbox`, return its entry, body text and parsed request. -/
private def traceFetchRequest (label : String) (inbound : List InboundEntry)
    (subject replyInbox : String) :
    Except String (InboundEntry × String × Fetch.FetchRequest) := do
  let found := inbound.filter fun entry =>
    entry.publication.subject == subject &&
      entry.publication.reply == some replyInbox
  let entry ← expectOne label found
  if entry.publication.headerSize.isSome then
    throw s!"{label}: expected a headerless PUB, observed a header block"
  let payload ← inboundTracedPayload label entry
  let request ← parseFetchRequest label payload.body
  pure (entry, payload.body, request)

/-- Decode the publish acknowledgement the stream sent to `inbox` and return
its positive stream sequence. -/
private def publishAckSeq (label : String) (outbound : List OutboundEntry)
    (cid : Nat) (inbox : String) : Except String Nat := do
  let found := outbound.filter fun entry =>
    entry.cid == cid && entry.message.subject == inbox
  let entry ← expectOne label found
  let payload ← outboundTracedPayload label entry
  if payload.headerBlock.isSome then
    throw s!"{label}: expected a headerless acknowledgement, observed a header block"
  match Nats.JetStream.Ack.PubAckResult.ofJsonString? payload.body with
  | .error message =>
    throw s!"{label}: the publish acknowledgement did not decode: {message}"
  | .ok (.error apiError) =>
    throw s!"{label}: the stream refused the publish with code {apiError.code}"
  | .ok (.ok ack) => do
    checkEqIn s!"{label}: the acknowledged stream" streamName ack.stream
    if ack.seq == 0 then
      throw s!"{label}: expected a positive acknowledged sequence, observed 0"
    else
      pure ack.seq

/-- Check a watch delivery on `cid` for `consumer` carries the stored metadata
and decodes its `$JS.ACK` reply to the stream, consumer and stored sequence. -/
private def checkWatchDelivery (label : String) (outbound : List OutboundEntry)
    (cid : Nat) (subject consumer : String) (expectedMeta : ObjectMeta)
    (expectedSeq : Nat) : Except String Unit := do
  let found := outbound.filter fun entry =>
    entry.cid == cid && entry.message.subject == subject
  let entry ← expectOne label found
  let payload ← outboundTracedPayload label entry
  let document ← parseDocument label payload.body
  checkEqIn s!"{label}: the delivered metadata record" expectedMeta
    document.objectMeta
  match entry.message.reply with
  | none => throw s!"{label}: the delivery carries no reply subject"
  | some reply =>
    match Nats.JetStream.Ack.AckAddress.parse reply with
    | .error message =>
      throw s!"{label}: the delivery's reply {repr reply} is not an \
               acknowledgement address: {message}"
    | .ok address => do
      checkEqIn s!"{label}: the acknowledged stream" streamName address.stream
      checkEqIn s!"{label}: the acknowledged consumer" consumer address.consumer
      checkEqIn s!"{label}: the acknowledged stream sequence" expectedSeq
        address.streamSeq

/-- Every JetStream API publication on `cid` must start with `rootPrefix`. -/
private def checkConnectionApiRoot (label : String) (inbound : List InboundEntry)
    (cid : Nat) (rootPrefix : String) : Except String Unit := do
  let entries := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject.startsWith "$JS."
  if entries.isEmpty then
    throw s!"{label}: expected the connection's JetStream API publications, \
             observed none carrying a $JS subject"
  let stray := entries.filterMap fun entry =>
    if entry.publication.subject.startsWith rootPrefix then none
    else some entry.publication.subject
  if !stray.isEmpty then
    throw s!"{label}: expected every JetStream API publication under \
             {repr rootPrefix}, observed outside subjects {repr stray}"

/-- Check a chunk publication set: the expected count, headerless frames on
the exact chunk subject, the stored payload bytes and the reply inbox. -/
private def checkChunkPublications (label : String) (inbound : List InboundEntry)
    (cid : Nat) (chunkSubject : String) (replyPrefix : String) :
    Except String Unit := do
  let entries := onSubject inbound cid chunkSubject
  expectCount s!"{label}: chunk publications" (Nats.JetStream.Object.chunkCount payload)
    entries
  entries.forM fun entry => do
    if entry.publication.headerSize.isSome then
      throw s!"{label}: expected a headerless PUB, observed a header block"
    let payloadTrace ← inboundTracedPayload label entry
    checkEqIn s!"{label}: chunk payload bytes" payloadText payloadTrace.body
    checkEqIn s!"{label}: declared chunk size" payload.size
      entry.publication.totalSize
    match entry.publication.reply with
    | some reply => checkReplyInbox label replyPrefix reply
    | none => throw s!"{label}: expected a reply inbox, observed none"

/-- Check the publications on `cid` whose subject is under the bucket's `$O.`
namespace are only the expected chunk and metadata subjects. -/
private def checkObjectDataSubjects (label : String) (inbound : List InboundEntry)
    (cid : Nat) (expected : List String) : Except String Unit := do
  let dataRoot := s!"$O.{bucket}."
  let dataPubs := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject.startsWith dataRoot
  let stray := dataPubs.filterMap fun entry =>
    if expected.contains entry.publication.subject then none
    else some entry.publication.subject
  if !stray.isEmpty then
    throw s!"{label}: expected object data publications only on {repr expected}, \
             observed outside subjects {repr stray}"

/-- The trace relations for both connections: fetch subjects, request bodies,
connection separation, API roots, object data publications, payload bytes,
digests, headers and watch deliveries bound to the put acknowledgements. -/
private def traceCheck (rows : List TraceRow) (putMeta defaultMeta : ObjectMeta) :
    Except String Unit := do
  let inbound := inboundEntries rows
  let outbound := outboundEntries rows

  -- The configured fetch request and its parsed body.
  let (configuredFetch, configuredBody, configuredRequest) ←
    traceFetchRequest
      s!"the configured fetch request on {repr configuredFetchSubject} with reply {repr configuredFetchInbox}"
      inbound configuredFetchSubject configuredFetchInbox
  checkEqIn "the configured fetch request body" expectedWatchRequest
    configuredRequest

  -- The default-prefix control's fetch request and its parsed body.
  let (defaultFetch, defaultBody, defaultRequest) ←
    traceFetchRequest
      s!"the default control fetch request on {repr defaultFetchSubject} with reply {repr defaultFetchInbox}"
      inbound defaultFetchSubject defaultFetchInbox
  checkEqIn "the default control fetch request body" expectedWatchRequest
    defaultRequest
  checkEqIn "the configured and default control fetch request bodies"
    configuredBody defaultBody

  let configuredCid := configuredFetch.cid
  let defaultCid := defaultFetch.cid
  if configuredCid == defaultCid then
    throw s!"the configured and default control fetch requests were observed \
             on the same connection {configuredCid}, expected one connection each"

  let mappingRows := rows.filter fun row =>
    row.cid == configuredCid && row.text == configuredFetchMappingText
  let _ ← expectOne "the configured fetch's domain mapping line" mappingRows

  -- Each connection's JetStream API publications stay under its own root.
  checkConnectionApiRoot "the configured client connection" inbound configuredCid
    (configuredApiRoot ++ ".")
  checkConnectionApiRoot "the default control connection" inbound defaultCid
    "$JS.API."

  -- The configured client's API routes.
  let _ ← findOnePublication "the configured stream create publication"
    inbound configuredCid configuredStreamCreateSubject
  let _ ← findOnePublication "the configured stream delete publication"
    inbound configuredCid configuredStreamDeleteSubject
  let _ ← findOnePublication "the configured stream purge publication"
    inbound configuredCid configuredStreamPurgeSubject
  let _ ← findOnePublication "the configured consumer create publication"
    inbound configuredCid configuredConsumerCreateSubject
  let _ ← findOnePublication "the configured fetch publication"
    inbound configuredCid configuredFetchSubject
  let _ ← findOnePublication "the configured consumer delete publication"
    inbound configuredCid configuredConsumerDeleteSubject
  expectAtLeast "the configured STREAM.INFO publications" 4
    (onSubject inbound configuredCid configuredStreamInfoSubject)
  expectAtLeast "the configured STREAM.UPDATE publications" 2
    (onSubject inbound configuredCid configuredStreamUpdateSubject)
  expectAtLeast "the configured STREAM.MSG.GET publications" 1
    (onSubject inbound configuredCid configuredMsgGetSubject)

  -- The default control's API routes.
  expectAtLeast "the default control STREAM.INFO publications" 1
    (onSubject inbound defaultCid defaultStreamInfoSubject)
  expectAtLeast "the default control STREAM.MSG.GET publications" 1
    (onSubject inbound defaultCid defaultMsgGetSubject)
  let _ ← findOnePublication "the default control stream purge publication"
    inbound defaultCid defaultStreamPurgeSubject
  let _ ← findOnePublication "the default control consumer create publication"
    inbound defaultCid defaultConsumerCreateSubject
  let _ ← findOnePublication "the default control fetch publication"
    inbound defaultCid defaultFetchSubject
  let _ ← findOnePublication "the default control consumer delete publication"
    inbound defaultCid defaultConsumerDeleteSubject

  -- Equal request payloads for the same operations on distinct API roots.
  let configuredInfoEntry ← expectFirst "the configured bucket status request"
    (onSubject inbound configuredCid configuredStreamInfoSubject)
  let defaultInfoEntry ← expectFirst "the default control bucket status request"
    (onSubject inbound defaultCid defaultStreamInfoSubject)
  let configuredInfoPayload ← inboundTracedPayload
    "the configured bucket status request" configuredInfoEntry
  let defaultInfoPayload ← inboundTracedPayload
    "the default control bucket status request" defaultInfoEntry
  if configuredInfoPayload.headerBlock.isSome ||
      defaultInfoPayload.headerBlock.isSome then
    throw "the STREAM.INFO requests: expected headerless publications"
  checkEqIn "the configured STREAM.INFO request body carries no options" "{}"
    configuredInfoPayload.body
  checkEqIn "the default control STREAM.INFO request body equals the configured one"
    configuredInfoPayload.body defaultInfoPayload.body

  let configuredGetEntry ← expectFirst "the configured first STREAM.MSG.GET request"
    (onSubject inbound configuredCid configuredMsgGetSubject)
  let defaultGetEntry ← expectFirst "the default control first STREAM.MSG.GET request"
    (onSubject inbound defaultCid defaultMsgGetSubject)
  let configuredGetPayload ← inboundTracedPayload
    "the configured first STREAM.MSG.GET request" configuredGetEntry
  let defaultGetPayload ← inboundTracedPayload
    "the default control first STREAM.MSG.GET request" defaultGetEntry
  if configuredGetPayload.headerBlock.isSome ||
      defaultGetPayload.headerBlock.isSome then
    throw "the STREAM.MSG.GET requests: expected headerless publications"
  match Nats.JetStream.Get.GetRequest.make? streamName
      ({ last_by_subj := some configuredMetaSubject } :
        Nats.JetStream.Get.GetSelector) with
  | .error message =>
    throw s!"the expected STREAM.MSG.GET request: {message}"
  | .ok request =>
    match request.body? with
    | .error message =>
      throw s!"the expected STREAM.MSG.GET request body: {message}"
    | .ok body =>
      checkEqIn "the configured STREAM.MSG.GET request reads the object metadata"
        body.compress configuredGetPayload.body
      checkEqIn "the default control STREAM.MSG.GET request body equals the configured one"
        configuredGetPayload.body defaultGetPayload.body

  -- The configured object's metadata publications: put, update and tombstone.
  let configuredMetaPubs := onSubject inbound configuredCid configuredMetaSubject
  expectCount "the configured object metadata publications" 3 configuredMetaPubs
  let configuredDocs ← configuredMetaPubs.mapM fun entry => do
    let payload ← inboundTracedPayload
      "the configured object metadata publication" entry
    checkRollupHeader "the configured object metadata publication" payload
    let document ← parseDocument
      "the configured object metadata publication" payload.body
    pure (entry, document)

  let putPubs := configuredDocs.filter fun (_, document) =>
    document.objectMeta == putMeta && document.link.isNone &&
      document.userMetadata.isEmpty
  let (putEntry, _) ← expectOne "the configured put metadata publication" putPubs
  let putReply ←
    match putEntry.publication.reply with
    | some reply => pure reply
    | none =>
      throw "the configured put metadata publication carries no reply inbox"
  checkReplyInbox "the configured put metadata publication"
    (s!"INBOX.{configuredInboxId}.") putReply

  let updatedRecord : ObjectMeta :=
    { putMeta with description := updatedDescription }
  let updatePubs := configuredDocs.filter fun (_, document) =>
    document.objectMeta == updatedRecord &&
      sortedUserMetadata document.userMetadata ==
        sortedUserMetadata updatedUserMetadata
  let (updateEntry, _) ← expectOne "the configured update metadata publication"
    updatePubs
  match updateEntry.publication.reply with
  | some reply =>
    checkReplyInbox "the configured update metadata publication"
      (s!"INBOX.{configuredInboxId}.") reply
  | none =>
    throw "the configured update metadata publication carries no reply inbox"

  let tombstonePubs := configuredDocs.filter fun (_, document) =>
    document.objectMeta.deleted && document.objectMeta.name == objectName
  let (tombstoneEntry, tombstoneDoc) ←
    expectOne "the configured metadata tombstone publication" tombstonePubs
  checkEqIn "the configured tombstone publication carries no reply inbox"
    (none : Option String) tombstoneEntry.publication.reply
  checkEqIn "the configured tombstone's bucket" bucket
    tombstoneDoc.objectMeta.bucket
  checkEqIn "the configured tombstone's nuid" putMeta.nuid
    tombstoneDoc.objectMeta.nuid
  checkEqIn "the configured tombstone's size" 0 tombstoneDoc.objectMeta.size
  checkEqIn "the configured tombstone's chunks" 0 tombstoneDoc.objectMeta.chunks
  checkEqIn "the configured tombstone's digest" ""
    tombstoneDoc.objectMeta.digest

  -- The configured link metadata publication.
  let linkPubs := onSubject inbound configuredCid linkMetaSubject
  expectCount "the configured link metadata publication" 1 linkPubs
  let linkEntry ← expectFirst "the configured link metadata publication" linkPubs
  let linkPayload ← inboundTracedPayload
    "the configured link metadata publication" linkEntry
  checkRollupHeader "the configured link metadata publication" linkPayload
  let linkDoc ← parseDocument
    "the configured link metadata publication" linkPayload.body
  match linkEntry.publication.reply with
  | some reply =>
    checkReplyInbox "the configured link metadata publication"
      (s!"INBOX.{configuredInboxId}.") reply
  | none =>
    throw "the configured link metadata publication carries no reply inbox"
  checkEqIn "the link document's name" linkName linkDoc.objectMeta.name
  checkEqIn "the link document's bucket" bucket linkDoc.objectMeta.bucket
  checkEqIn "the link document's size" 0 linkDoc.objectMeta.size
  checkEqIn "the link document's chunk count" 0 linkDoc.objectMeta.chunks
  checkEqIn "the link document's digest" "" linkDoc.objectMeta.digest
  checkEqIn "the link document's target"
    (some ({ bucket := bucket, name := some objectName } : ObjectLink))
    linkDoc.link

  -- The configured object's data subjects, payload bytes and headers.
  let configuredChunkSubject :=
    Nats.JetStream.Object.chunkSubjectFor bucket putMeta.nuid
  if !configuredChunkSubject.startsWith (s!"$O.{bucket}.C.") then
    throw s!"the configured chunk subject {repr configuredChunkSubject} is not \
             under $O.{bucket}.C."
  if !configuredMetaSubject.startsWith (s!"$O.{bucket}.M.") then
    throw s!"the configured metadata subject {repr configuredMetaSubject} is \
             not under $O.{bucket}.M."
  checkChunkPublications "the configured client" inbound configuredCid
    configuredChunkSubject (s!"INBOX.{configuredInboxId}.")
  checkObjectDataSubjects "the configured client" inbound configuredCid
    [configuredChunkSubject, configuredMetaSubject, linkMetaSubject]

  -- The configured purge request filters the object's chunk subject.
  let configuredPurge ← findOnePublication
    "the configured purge publication" inbound configuredCid
    configuredStreamPurgeSubject
  let configuredPurgePayload ← inboundTracedPayload
    "the configured purge publication" configuredPurge
  if configuredPurgePayload.headerBlock.isSome then
    throw "the configured purge publication: expected a headerless PUB, \
           observed a header block"
  let expectedPurgeBody :=
    (Json.mkObj [("filter", Json.str configuredChunkSubject)]).compress
  checkEqIn "the configured purge request filters the object's chunk subject"
    expectedPurgeBody configuredPurgePayload.body

  -- The configured watch delivery decodes its ACK to the put's sequence.
  let configuredSeq ← publishAckSeq
    "the configured put metadata acknowledgement" outbound configuredCid putReply
  checkWatchDelivery "the configured watch delivery" outbound configuredCid
    configuredMetaSubject configuredConsumer putMeta configuredSeq

  -- The default control's object metadata publications: put and tombstone.
  let defaultMetaPubs := onSubject inbound defaultCid defaultMetaSubject
  expectCount "the default control object metadata publications" 2
    defaultMetaPubs
  let defaultDocs ← defaultMetaPubs.mapM fun entry => do
    let payload ← inboundTracedPayload
      "the default control object metadata publication" entry
    checkRollupHeader "the default control object metadata publication" payload
    let document ← parseDocument
      "the default control object metadata publication" payload.body
    pure (entry, document)

  let defaultPutPubs := defaultDocs.filter fun (_, document) =>
    document.objectMeta == defaultMeta && document.link.isNone &&
      document.userMetadata.isEmpty
  let (defaultPutEntry, _) ←
    expectOne "the default control put metadata publication" defaultPutPubs
  let defaultPutReply ←
    match defaultPutEntry.publication.reply with
    | some reply => pure reply
    | none =>
      throw "the default control put metadata publication carries no reply inbox"
  checkReplyInbox "the default control put metadata publication"
    (s!"INBOX.{defaultInboxId}.") defaultPutReply

  let defaultTombstonePubs := defaultDocs.filter fun (_, document) =>
    document.objectMeta.deleted && document.objectMeta.name == defaultObjectName
  let (defaultTombstoneEntry, defaultTombstoneDoc) ←
    expectOne "the default control metadata tombstone publication"
      defaultTombstonePubs
  checkEqIn "the default control tombstone publication carries no reply inbox"
    (none : Option String) defaultTombstoneEntry.publication.reply
  checkEqIn "the default control tombstone's nuid" defaultMeta.nuid
    defaultTombstoneDoc.objectMeta.nuid
  checkEqIn "the default control tombstone's size" 0
    defaultTombstoneDoc.objectMeta.size
  checkEqIn "the default control tombstone's chunks" 0
    defaultTombstoneDoc.objectMeta.chunks
  checkEqIn "the default control tombstone's digest" ""
    defaultTombstoneDoc.objectMeta.digest

  -- The default control's data subjects, payload bytes and headers.
  let defaultChunkSubject :=
    Nats.JetStream.Object.chunkSubjectFor bucket defaultMeta.nuid
  if !defaultChunkSubject.startsWith (s!"$O.{bucket}.C.") then
    throw s!"the default control chunk subject {repr defaultChunkSubject} is \
             not under $O.{bucket}.C."
  if !defaultMetaSubject.startsWith (s!"$O.{bucket}.M.") then
    throw s!"the default control metadata subject {repr defaultMetaSubject} is \
             not under $O.{bucket}.M."
  checkChunkPublications "the default control" inbound defaultCid
    defaultChunkSubject (s!"INBOX.{defaultInboxId}.")
  checkObjectDataSubjects "the default control" inbound defaultCid
    [defaultChunkSubject, defaultMetaSubject]

  -- The default control performs its representative operations on `$JS.API`.
  let defaultPurge ← findOnePublication
    "the default control purge publication" inbound defaultCid
    defaultStreamPurgeSubject
  let defaultPurgePayload ← inboundTracedPayload
    "the default control purge publication" defaultPurge
  if defaultPurgePayload.headerBlock.isSome then
    throw "the default control purge publication: expected a headerless PUB, \
           observed a header block"
  let expectedDefaultPurgeBody :=
    (Json.mkObj [("filter", Json.str defaultChunkSubject)]).compress
  checkEqIn "the default control purge request filters its object's chunk subject"
    expectedDefaultPurgeBody defaultPurgePayload.body

  -- The default control watch delivery decodes its ACK to its put's sequence.
  let defaultSeq ← publishAckSeq
    "the default control put metadata acknowledgement" outbound defaultCid
    defaultPutReply
  checkWatchDelivery "the default control watch delivery" outbound defaultCid
    defaultMetaSubject defaultConsumer defaultMeta defaultSeq

/-- The live scenario: configured client, nested default control, then the
trace relations over the broker's protocol trace. -/
private def scenario (port : Nat) : ExceptT String IO Unit := do
  if port > 65535 then
    throw s!"{port} is not a TCP port: a port is in 0..65535"
  let port := UInt16.ofNat port
  let domainPrefix ←
    match ApiPrefix.ofDomain? domain with
    | .ok apiPrefix => pure apiPrefix
    | .error message => throw s!"the domain prefix: {message}"
  checkEq "the configured domain prefix" configuredApiRoot domainPrefix.prefix
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := configuredInboxId,
      apiPrefix := domainPrefix }
  checkEq "the configured bridge's API prefix" configuredApiRoot
    config.apiPrefix.prefix
  let (putMeta, defaultMeta) ← withBridgeClientIO "configured" config
    (fun tcp => configuredClientPhase tcp domainPrefix port defaultControlPhase)
  let rows ← readTrace
  traceCheck rows putMeta defaultMeta

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_OBJECT_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_OBJECT_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_OBJECT_PORT")

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← ExceptT.run (scenario port) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamObjectJO14Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectJO14Contract.run args)
