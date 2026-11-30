/-
  The object store's broker client: create a bucket, put an object, read it back,
  list the bucket and delete an object through a transport the caller supplies.

  This module is transport-neutral.  It owns no socket: the two operations it
  needs are a [`Broker`] record's `request` and `publish`, so the core — which
  has no Lake dependencies and never imports an optional package — stays free of
  one, and an example adapts its transport to the seam.  Every failure this
  layer reports is its own typed [`Error`]; the broker seam hands an operation's
  failure over as the transport's own message.

  ## The broker facts these paths rest on

  The paths below were observed against `nats-server` v2.15.3 with JetStream
  enabled.  They are claims about that server, not about every version:

  * A bucket is the stream `OBJ_<bucket>` over `$O.<bucket>.C.>` and
    `$O.<bucket>.M.>`, with `allow_rollup_hdrs` on, `limits` retention, the
    requested storage and `new` discard.
  * Publishing metadata to `$O.<bucket>.M.<name>` with `Nats-Rollup: sub`
    replaces the previous message stored on that subject.
  * `STREAM.MSG.GET` with `last_by_subj` reads the last metadata, and with
    `next_by_subj` reads the first chunk on the chunk subject.  With both `seq`
    and `next_by_subj` the server selects the first message **at or after**
    `seq`, not strictly after it, so a reader passes `lastSeq + 1`.
  * A filtered `STREAM.INFO` lists the matching metadata subjects in
    `state.subjects`; this module reads those keys from the raw response because
    the shared decoder models only the message counts.
  * `STREAM.PURGE` accepts a subject `filter` and answers a
    `stream_purge_response` carrying `success`, `purged` and, on failure, an
    `error`.

  ## Failure after a partial write

  Publishing is not transactional.  A `put` publishes the chunks first and the
  metadata last, so a failure before the metadata publish leaves unreferenced
  chunk messages but no stored object: a later `get` sees no metadata and
  reports the object missing.  A `delete` publishes the tombstone first and
  purges the chunks afterwards, so a purge failure leaves an object that is
  already deleted but whose chunks may remain; that state is reported as
  [`Error.purgeFailed`], never as success.

  <https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-20.md>
-/
import Lean.Data.Json
import Nats.Msg
import Nats.Headers
import Nats.Subject
import Nats.JetStream.Object
import Nats.JetStream.Object.Meta
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Get
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Error

namespace Nats
namespace JetStream
namespace Object

open Lean

/-- The transport seam the object client needs.

`request` sends a payload on a subject and waits at most `timeoutMs` for one
reply; `publish` sends one message, optionally carrying a header block, and
returns once the transport accepted it.  A failure is the transport's own
message, which the client records as [`Error.broker`] beside the operation it
was carrying out. -/
structure Broker where
  /-- Send a request and return the one reply, or the transport's failure. -/
  request : String → ByteArray → Nat → IO (Except String Nats.Msg)
  /-- Publish one message, optionally with a header block. -/
  publish : String → ByteArray → Option Nats.Headers.HeaderBlock →
    IO (Except String Unit)

/-- One object-store client: a broker, the bucket it addresses, the request
deadline it sends with, and the sequence its chunk-group identifiers advance.

The bucket is validated by [`Client.create`] as one subject token, because the
bucket appears in the stream name `OBJ_<bucket>` and in each subject's second
token; a value that changed either shape would address a different store.  The
`nuidSeq` counter makes every put's chunk-group identifier fresh within this
client. -/
structure Client where
  /-- The transport the client sends through. -/
  broker : Broker
  /-- The bucket's name: one subject token. -/
  bucket : String
  /-- How long one broker request may wait, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The chunk-group sequence this client has handed out so far. -/
  nuidSeq : IO.Ref Nat

namespace Client

/-- Why an object-store operation produced no result.

Each constructor names the repair or the state a caller can act on.  The
`operation` a broker or API failure carries is the object-store operation that
failed (`STREAM.CREATE`, `chunk publish`, `STREAM.MSG.GET`, `STREAM.INFO`,
`STREAM.PURGE`, …), so a failure names where it happened rather than only that
something went wrong. -/
inductive Error where
  /-- A caller-supplied value the store cannot map, such as a bucket that is
  not one subject token. -/
  | invalidInput (message : String)
  /-- The transport failed while carrying out `operation`. -/
  | broker (operation : String) (message : String)
  /-- The server's JetStream API refused `operation`; the error object is kept
  whole. -/
  | api (operation : String) (error : ApiError)
  /-- `operation` answered with something that is not the expected shape. -/
  | malformed (operation : String) (message : String)
  /-- The bucket holds no metadata for the named object. -/
  | missingObject (name : String)
  /-- The named object's latest metadata is a deletion tombstone. -/
  | deletedObject (name : String)
  /-- A chunk the metadata requires is not stored on its chunk subject. -/
  | missingChunk (subject : String)
  /-- A stored message was selected for a chunk but was published on another
  subject. -/
  | unexpectedChunkSubject (expected actual : String)
  /-- The assembled object's byte count differs from the metadata's `size`. -/
  | sizeMismatch (expected actual : Nat)
  /-- The assembled object's digest differs from the metadata's `digest`. -/
  | digestMismatch (expected actual : String)
  /-- The metadata was already tombstoned, but the chunk purge failed, so the
  object's chunks may remain on the broker.  This is a partial delete reported
  as an error, never as success. -/
  | purgeFailed (name : String) (detail : String)
  deriving Repr, BEq, DecidableEq

/-- A JetStream API error in words: its status pair and its description. -/
private def apiErrorText (error : ApiError) : String :=
  let code :=
    match error.err_code with
    | some errCode => s!"{error.code}/{errCode}"
    | none => toString error.code
  match error.description with
  | some description => s!"{code}: {description}"
  | none => code

/-- An [`Error`] in words, naming the state a caller can act on. -/
def Error.message : Error → String
  | .invalidInput message => message
  | .broker operation message =>
    s!"the {operation} operation failed at the broker: {message}"
  | .api operation error =>
    s!"the {operation} operation was refused by the JetStream API: {apiErrorText error}"
  | .malformed operation message =>
    s!"the {operation} operation answered with an unexpected shape: {message}"
  | .missingObject name =>
    s!"object {reprStr name} is not stored in the bucket"
  | .deletedObject name =>
    s!"object {reprStr name} is deleted or was already deleted"
  | .missingChunk subject =>
    s!"a chunk the metadata requires is not stored on {subject}"
  | .unexpectedChunkSubject expected actual =>
    s!"expected a chunk on {expected}, but the selected message was published on {actual}"
  | .sizeMismatch expected actual =>
    s!"the assembled object is {actual} bytes, but its metadata records {expected}"
  | .digestMismatch expected actual =>
    s!"the assembled object digests to {actual}, but its metadata records {expected}"
  | .purgeFailed name detail =>
    s!"the metadata of object {reprStr name} was already tombstoned, but its \
      chunk purge failed: {detail}; the object's chunks may remain on the broker"

instance : ToString Error := ⟨Error.message⟩

/-! ## Names -/

/-- The stream a bucket is stored in: `OBJ_<bucket>`. -/
def streamName (bucket : String) : String := "OBJ_" ++ bucket

/-- The chunk subject filter a bucket's stream stores: `$O.<bucket>.C.>`. -/
def chunkSubjectFilter (bucket : String) : String := s!"$O.{bucket}.C.>"

/-- The metadata subject filter a bucket's stream stores: `$O.<bucket>.M.>`. -/
def metaSubjectFilter (bucket : String) : String := s!"$O.{bucket}.M.>"

/-- The `$JS.API.STREAM.PURGE.{stream}` subject, refusing a name that is not a
single subject token so the purge cannot address another stream. -/
private def purgeSubject (stream : String) : Except String String :=
  if isToken stream then
    pure s!"$JS.API.STREAM.PURGE.{stream}"
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

/-- Why a bucket name was refused, in the accepted form. -/
private def invalidBucket (bucket : String) : Error :=
  .invalidInput s!"{reprStr bucket} is not a valid bucket name: a bucket name \
    is a single nonempty subject token of printable ASCII other than '.', '*' \
    and '>'"

/-! ## Construction -/

/-- Build a client for `bucket` over `broker`, validating the bucket.

The bucket must be one subject token: it becomes the stream's `OBJ_<bucket>`
name and each subject's second token, so an empty or dotted value would address
a different stream or subject shape and is refused as
[`Error.invalidInput`].  A fresh chunk-group sequence starts at zero. -/
def create (broker : Broker) (bucket : String) (timeoutMs : Nat := 5000) :
    IO (Except Error Client) := do
  if isToken bucket then
    let nuidSeq ← IO.mkRef 0
    return .ok { broker, bucket, timeoutMs, nuidSeq }
  else
    return .error (invalidBucket bucket)

/-- A fresh chunk-group identifier for one put.

The identifier is this client's next sequence number, the monotonic clock and
eight random bytes: the sequence makes two puts of one client differ, and the
clock and random bytes keep two clients apart.  It is an object identifier, not
a cryptographic-security promise, and it is a valid single subject token. -/
private def freshNuid (client : Client) : IO String := do
  let sequence ← client.nuidSeq.modifyGet fun next => (next, next + 1)
  let nanos ← IO.monoNanosNow
  let random ← IO.getRandomBytes 8
  return s!"{sequence}{nanos}{Nats.Wire.hexOf random}"

/-! ## Broker exchanges -/

/-- One request, with the operation name a failure carries. -/
private def requestJson (client : Client) (operation subject : String) (body : Json) :
    IO (Except Error Nats.Msg) := do
  match ← client.broker.request subject body.compress.toUTF8 client.timeoutMs with
  | .error message => pure (.error (.broker operation message))
  | .ok message => pure (.ok message)

/-- A response's payload as a JSON value.

A payload that is not UTF-8 or not JSON is [`Error.malformed`], naming the
operation; it is never read as an empty success. -/
private def responseJson (operation : String) (message : Nats.Msg) : Except Error Json := do
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | some text => pure text
    | none => throw (.malformed operation "the response payload is not UTF-8")
  match Json.parse text with
  | .ok json => pure json
  | .error message =>
    throw (.malformed operation s!"the response payload is not JSON: {message}")

/-- The rollup header a metadata publication carries, so it replaces the
subject's previous message: `Nats-Rollup: sub`. -/
private def rollupBlock : Nats.Headers.HeaderBlock :=
  { status := none
    fields := [(Nats.Wire.viewOfString "Nats-Rollup",
      Nats.Wire.viewOfString "sub")] }

/-! ## Bucket creation -/

/-- Create the `OBJ_<bucket>` stream a bucket needs.

The stream stores `$O.<bucket>.C.>` and `$O.<bucket>.M.>`, has
`allow_rollup_hdrs` on, keeps messages under `limits` retention, discards with
`new`, and uses the caller's `storage` (file by default).  The configuration is
encoded here rather than through the shared `StreamConfig`, which does not model
`allow_rollup_hdrs`.  A server refusal is [`Error.api`]; a create the server
accepts returns `()`. -/
def createBucket (client : Client) (storage : StoragePolicy := .file) :
    IO (Except Error Unit) := do
  let stream := streamName client.bucket
  match Api.Stream.StreamSubject.create? stream with
  | .error message => return .error (.invalidInput message)
  | .ok subject =>
    let body : Json :=
      Json.mkObj
        [ ("name", Json.str stream)
        , ("subjects", Json.arr
            #[Json.str (chunkSubjectFilter client.bucket),
              Json.str (metaSubjectFilter client.bucket)])
        , ("retention", Json.str "limits")
        , ("storage", Json.str storage.toWire)
        , ("discard", Json.str "new")
        , ("allow_rollup_hdrs", Json.bool true)
        ]
    match ← requestJson client "STREAM.CREATE" subject body with
    | .error error => return .error error
    | .ok message =>
      match responseJson "STREAM.CREATE" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Stream.CreateResult.ofJson? json with
        | .error message => return .error (.malformed "STREAM.CREATE" message)
        | .ok (.error apiError) => return .error (.api "STREAM.CREATE" apiError)
        | .ok (.ok _) => return .ok ()

/-! ## Put -/

/-- Publish `chunks` in order on `subject`, stopping at the first failure. -/
private def publishChunks (client : Client) (subject : String) :
    List ByteArray → IO (Except Error Unit)
  | [] => pure (.ok ())
  | chunk :: rest => do
    match ← client.broker.publish subject chunk none with
    | .error message => pure (.error (.broker "chunk publish" message))
    | .ok () => publishChunks client subject rest

/-- Store `data` as an object named `name`.

The content is split at the 128 KiB boundary and its chunks are published, in
order, on `$O.<bucket>.C.<nuid>` under a fresh chunk-group identifier.  The
metadata is published last on `$O.<bucket>.M.<name>` with `Nats-Rollup: sub`,
carrying the byte count, the chunk count and the whole-content digest.  Because
the metadata is last, a failure before it leaves unreferenced chunks but no
stored object; the returned metadata is the one this call published, and the
publish establishes the transport's acceptance rather than the broker's storage.

`description` is the metadata's human-readable description.  An empty name has
no metadata subject and is refused as [`Error.invalidInput`]. -/
def put (client : Client) (name : String) (data : ByteArray)
    (description : String := "") : IO (Except Error Meta) := do
  if name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  let nuid ← freshNuid client
  let objectMeta : Meta :=
    { name := name
      bucket := client.bucket
      nuid := nuid
      size := data.size
      chunks := chunkCount data
      digest := digest data
      description := description }
  match ← publishChunks client (chunkSubjectFor client.bucket nuid) (chunkify data) with
  | .error error => return .error error
  | .ok () =>
    match ← client.broker.publish (metaSubjectFor client.bucket name)
        (Meta.toJson objectMeta).compress.toUTF8 (some rollupBlock) with
    | .error message => return .error (.broker "metadata publish" message)
    | .ok () => return .ok objectMeta

/-! ## Reading metadata -/

/-- Parse the metadata document a stored message carries.

A document that is not UTF-8 or does not decode as object metadata is
[`Error.malformed`], naming the operation; it is never read as an empty
object. -/
private def metadataOf (operation : String) (bytes : ByteArray) : Except Error Meta := do
  let text ←
    match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw (.malformed operation "the stored metadata is not UTF-8")
  match Meta.ofJsonString? text with
  | .ok objectMeta => pure objectMeta
  | .error message =>
    throw (.malformed operation
      s!"the stored metadata is not an object metadata document: {message}")

/-- The last metadata stored on `subject`, or `none` when nothing is stored
there.

`last_by_subj` reads the subject's latest message, which is the object's
current metadata; a deletion tombstone is returned as metadata with
`deleted = true`, so the caller decides whether that is a get's `deleted` or a
delete's not-found. -/
private def readLatestMeta (client : Client) (subject : String) :
    IO (Except Error (Option Meta)) := do
  match Get.GetRequest.make? (streamName client.bucket)
      ({ last_by_subj := some subject } : Get.GetSelector) with
  | .error message => pure (.error (.invalidInput message))
  | .ok request =>
    match request.body? with
    | .error message => pure (.error (.invalidInput message))
    | .ok body =>
      match ← requestJson client "STREAM.MSG.GET" request.subject body with
      | .error error => pure (.error error)
      | .ok message =>
        match responseJson "STREAM.MSG.GET" message with
        | .error error => pure (.error error)
        | .ok json =>
          match Get.GetResponse.ofJson? json with
          | .error message =>
            pure (.error (.malformed "STREAM.MSG.GET" message))
          | .ok (.noMessageFound _) => pure (.ok none)
          | .ok (.streamNotFound apiError) =>
            pure (.error (.api "STREAM.MSG.GET" apiError))
          | .ok (.badRequest apiError) =>
            pure (.error (.api "STREAM.MSG.GET" apiError))
          | .ok (.apiError apiError) =>
            pure (.error (.api "STREAM.MSG.GET" apiError))
          | .ok (.success stored) =>
            match metadataOf "STREAM.MSG.GET" stored.data with
            | .error error => pure (.error error)
            | .ok objectMeta => pure (.ok (some objectMeta))

/-! ## Get -/

/-- A stored object: its latest metadata and the content assembled from its
chunks. -/
structure StoredObject where
  /-- The metadata the broker returned. -/
  metadata : Meta
  /-- The content the chunks assembled to. -/
  data : ByteArray
  deriving Repr, BEq, DecidableEq

/-- Read exactly `remaining` chunks, starting at or after `lastSeq + 1` when a
chunk was already read.

The first read carries no `seq`, so `next_by_subj` selects the first chunk; each
later read passes the previous sequence plus one, because the observed server
treats `seq` as at-or-after.  Each selected message must be published on the
chunk subject, and a missing message is [`Error.missingChunk`] rather than an
empty object. -/
private def readChunksFrom (client : Client) (chunkSubject : String)
    (lastSeq : Option UInt64) (acc : Array ByteArray) :
    Nat → IO (Except Error (Array ByteArray))
  | 0 => pure (.ok acc)
  | remaining + 1 => do
    let selector : Get.GetSelector :=
      { next_by_subj := some chunkSubject
        seq := lastSeq.map (fun seq => seq + 1) }
    match Get.GetRequest.make? (streamName client.bucket) selector with
    | .error message => pure (.error (.invalidInput message))
    | .ok request =>
      match request.body? with
      | .error message => pure (.error (.invalidInput message))
      | .ok body =>
        match ← requestJson client "STREAM.MSG.GET" request.subject body with
        | .error error => pure (.error error)
        | .ok message =>
          match responseJson "STREAM.MSG.GET" message with
          | .error error => pure (.error error)
          | .ok json =>
            match Get.GetResponse.ofJson? json with
            | .error message =>
              pure (.error (.malformed "STREAM.MSG.GET" message))
            | .ok (.noMessageFound _) =>
              pure (.error (.missingChunk chunkSubject))
            | .ok (.streamNotFound apiError) =>
              pure (.error (.api "STREAM.MSG.GET" apiError))
            | .ok (.badRequest apiError) =>
              pure (.error (.api "STREAM.MSG.GET" apiError))
            | .ok (.apiError apiError) =>
              pure (.error (.api "STREAM.MSG.GET" apiError))
            | .ok (.success stored) =>
              if stored.subject != chunkSubject then
                pure (.error (.unexpectedChunkSubject chunkSubject stored.subject))
              else
                readChunksFrom client chunkSubject (some stored.seq)
                  (acc.push stored.data) remaining

/-- Read the object named `name` back byte for byte.

The latest metadata on `$O.<bucket>.M.<name>` decides the object's state: no
message is [`Error.missingObject`] and a tombstone is [`Error.deletedObject`],
never an empty object.  The metadata's chunk count, subject, `size` and `digest`
are then enforced: exactly that many stored messages are read on the chunk
subject, assembled in sequence order, and compared by both byte count and
whole-content digest before the metadata and bytes are returned.

The metadata's `modified` is `none`: this layer reads no message timestamp. -/
def get (client : Client) (name : String) : IO (Except Error StoredObject) := do
  let metaSubject := metaSubjectFor client.bucket name
  match ← readLatestMeta client metaSubject with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some objectMeta) =>
    if objectMeta.deleted then
      return .error (.deletedObject name)
    else
      let chunkSubject := objectMeta.chunkSubject
      match ← readChunksFrom client chunkSubject none #[] objectMeta.chunks with
      | .error error => return .error error
      | .ok chunks =>
        let data := assemble chunks.toList
        if data.size != objectMeta.size then
          return .error (.sizeMismatch objectMeta.size data.size)
        else
          let actual := digest data
          if actual != objectMeta.digest then
            return .error (.digestMismatch objectMeta.digest actual)
          else
            return .ok { metadata := objectMeta, data := data }

/-! ## List -/

/-- One page of a filtered `STREAM.INFO` response: the matching metadata
subjects, and the paging totals the server reported for them. -/
private structure InfoPage where
  /-- The metadata subjects this page lists. -/
  subjects : Array String
  /-- How many matching subjects exist in total. -/
  total : Int
  /-- How many matching subjects this page skips. -/
  offset : Int

/-- The `state.subjects` keys of a stream-info response.

The shared decoder models the state's message counts but discards the subject
breakdown, so the keys are read here from the raw response.  A missing
`state.subjects` object is no subjects; a `subjects` member that is not an
object, or a state that is not there, is a malformed response. -/
private def subjectsIn (json : Json) : Except String (Array String) := do
  let state ←
    match json.getObjVal? "state" with
    | .ok state => pure state
    | .error _ => throw "stream info response has no member state"
  let subjects :=
    match state.getObjVal? "subjects" with
    | .ok value => value
    | .error _ => Json.mkObj []
  match subjects.getObj? with
  | .ok object => pure object.keys.toArray
  | .error _ =>
    throw s!"stream info response member state.subjects must be an object, \
      got {subjects.compress}"

/-- One page of the bucket's metadata subjects.

`subjects_filter` restricts the listing to `$O.<bucket>.M.>` and `offset` skips
the pages before this one.  The envelope and error are validated by the shared
`InfoResult` decoder; the subject keys are then read from the same raw JSON. -/
private def infoPage (client : Client) (stream filter : String) (offset : Int) :
    IO (Except Error InfoPage) := do
  match Api.Stream.InfoRequest.make? stream
      (some ({ subjects_filter := some filter, offset := some offset } :
        Api.Stream.StreamInfoRequest)) with
  | .error message => pure (.error (.invalidInput message))
  | .ok request =>
    let body := Api.Stream.InfoRequest.body request
    match ← requestJson client "STREAM.INFO" request.subject body with
    | .error error => pure (.error error)
    | .ok message =>
      match responseJson "STREAM.INFO" message with
      | .error error => pure (.error error)
      | .ok json =>
        match Api.Stream.InfoResult.ofJson? json with
        | .error message => pure (.error (.malformed "STREAM.INFO" message))
        | .ok (.error apiError) => pure (.error (.api "STREAM.INFO" apiError))
        | .ok (.ok info) =>
          match subjectsIn json with
          | .error message => pure (.error (.malformed "STREAM.INFO" message))
          | .ok subjects =>
            pure (.ok { subjects, total := info.total, offset := info.offset })

/-- Page through the bucket's metadata subjects until the reported total is
covered.

A page that returns no subjects while the reported total still demands more is
[`Error.malformed`] rather than a loop that never advances. -/
private partial def collectSubjects (client : Client) (stream filter : String)
    (offset : Int) (acc : Array String) : IO (Except Error (Array String)) := do
  match ← infoPage client stream filter offset with
  | .error error => pure (.error error)
  | .ok page =>
    let collected := acc ++ page.subjects
    let next := page.offset + Int.ofNat page.subjects.size
    if next >= page.total then
      pure (.ok collected)
    else if page.subjects.isEmpty then
      pure (.error (.malformed "STREAM.INFO"
        s!"the page at offset {page.offset} held no subjects, but \
          {page.total} matching subjects are reported"))
    else
      collectSubjects client stream filter next collected

/-- Read the latest metadata of every listed subject, skipping tombstones and
subjects whose object vanished before it could be read. -/
private def readMetas (client : Client) (subjects : List String) (acc : Array Meta) :
    IO (Except Error (Array Meta)) :=
  match subjects with
  | [] => pure (.ok acc)
  | subject :: rest => do
    match ← readLatestMeta client subject with
    | .error error => pure (.error error)
    | .ok none => readMetas client rest acc
    | .ok (some objectMeta) =>
      if objectMeta.deleted then
        readMetas client rest acc
      else
        readMetas client rest (acc.push objectMeta)

/-- The live objects in the bucket, in no promised order.

The listing asks `STREAM.INFO` for `$O.<bucket>.M.>`, paging by `offset` while
the reported total demands it, then reads each listed subject's last metadata.
Deletion tombstones are skipped, so a deleted object is not named.  The order
of the returned records is whatever the paged subjects and their metadata
yield, and is not part of this function's contract. -/
def list (client : Client) : IO (Except Error (Array Meta)) := do
  let stream := streamName client.bucket
  let filter := metaSubjectFilter client.bucket
  match ← collectSubjects client stream filter 0 #[] with
  | .error error => return .error error
  | .ok subjects =>
    match ← readMetas client subjects.toList #[] with
    | .error error => return .error error
    | .ok metas =>
      return .ok metas

/-! ## Delete -/

/-- The typed outcome of one `STREAM.PURGE` response. -/
private inductive PurgeOutcome where
  /-- The server reported success, having purged this many messages. -/
  | ok (purged : Nat)
  /-- The server reported a failure, in words. -/
  | refused (detail : String)

/-- The success `type` a stream-purge response carries. -/
private def purgeResponseType : String :=
  "io.nats.jetstream.api.v1.stream_purge_response"

/-- A required string member of a local response object. -/
private def stringMember (label key : String) (json : Json) : Except String String :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getStr? with
    | .ok text => pure text
    | .error _ =>
      throw s!"{label} member {key} must be a string, got {value.compress}"
  | .error _ => throw s!"{label} has no member {key}"

/-- A required boolean member of a local response object. -/
private def boolMember (label key : String) (json : Json) : Except String Bool :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getBool? with
    | .ok boolean => pure boolean
    | .error _ =>
      throw s!"{label} member {key} must be a boolean, got {value.compress}"
  | .error _ => throw s!"{label} has no member {key}"

/-- A required nonnegative integer member of a local response object. -/
private def natMember (label key : String) (json : Json) : Except String Nat :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getNat? with
    | .ok natural => pure natural
    | .error _ =>
      throw s!"{label} member {key} must be a nonnegative integer, got {value.compress}"
  | .error _ => throw s!"{label} has no member {key}"

/-- Decode the local `stream_purge_response`.

A present `error` is the server's refusal; otherwise the `type` must be the
purge literal and `success` decides.  `purged` is reported, not compared with
the metadata's chunk count: an object whose chunk subject carried more messages
is still deleted. -/
private def decodePurge (json : Json) : Except String PurgeOutcome := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"stream purge response must be a JSON object; got {json.compress}"
  let type ← stringMember "stream purge response" "type" json
  match json.getObjVal? "error" with
  | .ok errorJson =>
    match (fromJson? errorJson : Except String ApiError) with
    | .ok apiError => pure (.refused (apiErrorText apiError))
    | .error message =>
      throw s!"stream purge response error member is not an API error: {message}"
  | .error _ =>
    if type != purgeResponseType then
      throw s!"stream purge response has type {reprStr type}, expected \
        {reprStr purgeResponseType}"
    let success ← boolMember "stream purge response" "success" json
    let purged ← natMember "stream purge response" "purged" json
    if success then
      pure (.ok purged)
    else
      pure (.refused
        s!"the server reported success=false after purging {purged} messages")

/-- Delete the object named `name`: publish its tombstone, then purge its
chunks.

The order is the reference client's and is observable.  First the current
metadata is read; no metadata is [`Error.missingObject`] and an existing
tombstone is [`Error.deletedObject`], so deleting twice is refused rather than
silently repeated.  The tombstone keeps the object's `nuid`, name, bucket and
description, and sets `deleted := true`, `size := 0`, `chunks := 0` and
`digest := ""`; it is published on the same metadata subject with
`Nats-Rollup: sub`.  Only then is `$O.<bucket>.C.<nuid>` purged with a
subject-filtered `STREAM.PURGE`.

A purge failure happens after the tombstone is already published: the object is
deleted as seen by `get` and `list`, but its chunks may remain on the broker.
That state is [`Error.purgeFailed`], whose message says so; it is never reported
as success.  A successful purge returns `()` and does not require the purged
count to equal the metadata's chunk count. -/
def delete (client : Client) (name : String) : IO (Except Error Unit) := do
  let metaSubject := metaSubjectFor client.bucket name
  match ← readLatestMeta client metaSubject with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some objectMeta) =>
    if objectMeta.deleted then
      return .error (.deletedObject name)
    else
      let tombstone : Meta :=
        { objectMeta with deleted := true, size := 0, chunks := 0, digest := "" }
      match ← client.broker.publish metaSubject
          (Meta.toJson tombstone).compress.toUTF8 (some rollupBlock) with
      | .error message =>
        return .error (.broker "metadata tombstone publish" message)
      | .ok () =>
        let chunkSubject := chunkSubjectFor client.bucket objectMeta.nuid
        match purgeSubject (streamName client.bucket) with
        | .error message =>
          return .error (.purgeFailed name
            s!"the purge request could not be addressed: {message}")
        | .ok subject =>
          let body : Json := Json.mkObj [("filter", Json.str chunkSubject)]
          match ← client.broker.request subject body.compress.toUTF8
              client.timeoutMs with
          | .error message =>
            return .error (.purgeFailed name
              s!"the purge request failed at the broker: {message}")
          | .ok message =>
            match responseJson "STREAM.PURGE" message with
            | .error error =>
              return .error (.purgeFailed name (Error.message error))
            | .ok json =>
              match decodePurge json with
              | .error message =>
                return .error (.purgeFailed name
                  s!"the purge response was malformed: {message}")
              | .ok (.refused detail) =>
                return .error (.purgeFailed name detail)
              | .ok (.ok _) => return .ok ()

end Client

end Object
end JetStream
end Nats
