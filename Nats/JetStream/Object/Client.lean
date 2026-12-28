/-
  The object store's broker client: create a bucket, report its status, change
  its byte limit, seal and delete it, put an object, read it back, list the
  bucket, create an object or bucket link, read an object's metadata, update
  its description and user metadata, delete an object and watch the bucket's
  metadata subject through a transport the caller supplies.

  This module is transport-neutral.  It owns no socket: the operations it needs
  are a [`Broker`] record's `request`, `publish`, `publishAck` and `pullBatch`,
  so the core — which has no Lake dependencies and never imports an optional
  package — stays free of one, and an example adapts its transport to the seam.
  Every failure this layer reports is its own typed [`Error`]; the broker seam
  hands an operation's failure over as the transport's own message.

  ## API prefix

  Every JetStream API request subject is addressed under the client's
  `apiPrefix`, which defaults to `$JS.API` and can be configured to a
  domain-scoped `$JS.<domain>.API` or any imported or remapped prefix.  The
  prefix changes only the JetStream API request subjects; object data subjects
  stay on `$O.<bucket>.C...`/`$O.<bucket>.M...`, and payloads, headers and
  metadata stay unchanged.  It is distinct from LeanIn's application
  `subjectPrefix`, which never applies to JetStream protocol subjects.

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
  * A `CONSUMER.MSG.NEXT` pull with `batch=1` and `no_wait=true` returns the
    metadata messages already available.  Metadata publication is rolled up, so
    a later write replaces the stored message for the same name; a watch that
    reads between writes sees each name's latest state rather than its history.
  * `STREAM.PURGE` accepts a subject `filter` and answers a
    `stream_purge_response` carrying `success`, `purged` and, on failure, an
    `error`.
  * `STREAM.UPDATE` requires the complete stream configuration; a partial
    update is refused (`10052`).  The server refuses a storage-policy change,
    so this module submits the configuration it read with only the intended
    member replaced.
  * `STREAM.UPDATE` with `sealed: true` seals the stream.  The observed server
    also forces `deny_delete` and `deny_purge` true and `allow_rollup_hdrs`
    false on it, and refuses a later unseal (`10052`), so sealing is one-way.
  * A publish with a reply subject is acknowledged there.  A sealed stream
    answers `{"error":{"code":400,"err_code":10109,"description":"invalid
    operation on sealed stream"}}`, while the same publish without a reply
    subject is dropped and reports nothing; an operation that must know
    whether its message was stored therefore publishes with acknowledgement.
  * A link is an ordinary metadata document under the link's own name whose
    `options.link` names the target bucket and, for an object link, the target
    object.  A bucket link omits the target name, and a link stores no chunks.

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
import Nats.JetStream.Object.Transfer
import Nats.JetStream.Get
import Nats.JetStream.Fetch
import Nats.JetStream.Ack
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Error

namespace Nats
namespace JetStream
namespace Object

open Lean

/-- The transport seam the object client needs.

`request` sends a payload on a subject and waits at most `timeoutMs` for one
reply; `publish` sends one message, optionally carrying a header block, and
returns once the transport accepted it; `publishAck` sends one message the same
way but returns the stream's acknowledgement; `pullBatch` performs one bounded
pull against a pull consumer and returns the messages and terminal status it
read.  A failure is the transport's own message, which the client records as
[`Error.broker`] beside the operation it was carrying out.

`publishAck` is the path a put, a link and a metadata update use, because a
no-reply publish to a sealed stream is dropped without an error.  The default
reports that the transport cannot acknowledge a publication instead of falling
back to a no-reply publish, so an operation that needs the acknowledgement
fails loudly rather than reporting a write the stream refused.  `pullBatch`
has a default of the same kind for a watch. -/
structure Broker where
  /-- Send a request and return the one reply, or the transport's failure. -/
  request : String → ByteArray → Nat → IO (Except String Nats.Msg)
  /-- Publish one message, optionally with a header block. -/
  publish : String → ByteArray → Option Nats.Headers.HeaderBlock →
    IO (Except String Unit)
  /-- Publish one message with a reply subject and return the stream's
  acknowledgement.

  `subject` is the stream subject, `payload` the body, `headers` the optional
  header block the message carries and `timeoutMs` the wait for the
  acknowledgement.  The acknowledgement is the message the stream sent to the
  reply subject: on a stored message its payload is the `stream`/`seq` object,
  and on a refused one it is the `error` object.  A transport that published
  without a reply subject cannot implement this, because the server then
  reports nothing — the default reports that absence. -/
  publishAck : String → ByteArray → Option Nats.Headers.HeaderBlock → Nat →
    IO (Except String Nats.Msg) :=
    fun _ _ _ _ =>
      pure (.error
        "this broker has no acknowledged publish transport, so a publish that \
          needs the stream's acknowledgement cannot run over it")
  /-- Perform one bounded pull of a consumer and return its batch.

  `stream` and `consumer` address the pull consumer, `request` is the pull
  request body, and `timeoutMs` is the local deadline the transport applies to
  the whole pull. -/
  pullBatch : String → String → Fetch.FetchRequest → Nat →
    IO (Except String Fetch.Batch) :=
    fun _ _ _ _ =>
      pure (.error
        "this broker has no pull transport, so a watch cannot run over it")

/-- One object-store client: a broker, the bucket it addresses, the request
deadline it sends with, the sequence its chunk-group identifiers advance and
the JetStream API prefix its API requests are addressed under.

The bucket is validated by [`Client.create`] as one subject token, because the
bucket appears in the stream name `OBJ_<bucket>` and in each subject's second
token; a value that changed either shape would address a different store.  The
`nuidSeq` counter makes every put's chunk-group identifier fresh within this
client.

`apiPrefix` addresses only JetStream API requests (`STREAM.*`, `CONSUMER.*`,
`STREAM.MSG.GET`); object data subjects stay on `$O.<bucket>.C...` and
`$O.<bucket>.M...`. -/
structure Client where
  /-- The transport the client sends through. -/
  broker : Broker
  /-- The bucket's name: one subject token. -/
  bucket : String
  /-- How long one broker request may wait, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The chunk-group sequence this client has handed out so far. -/
  nuidSeq : IO.Ref Nat
  /-- The root subject API requests are addressed under; `$JS.API` by default. -/
  apiPrefix : ApiPrefix := .default

namespace Client

/-- Why an object-store operation produced no result.

Each constructor names the repair or the state a caller can act on.  The
`operation` a broker or API failure carries is the object-store operation that
failed (`STREAM.CREATE`, `chunk publish`, `metadata publish`,
`metadata tombstone publish`, `STREAM.MSG.GET`, `STREAM.INFO`,
`STREAM.UPDATE`, `STREAM.DELETE`, `STREAM.PURGE`, `CONSUMER.CREATE`,
`CONSUMER.DELETE`, `watch pull`, …), so a failure names where it happened
rather than only that something went wrong. -/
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
  /-- The named object is a bucket link, which names a bucket rather than an
  object to read, or following the object links from it returned to an object
  already read on the same path, which is a cycle.  Either way this content
  read has no bytes to return.  Read the metadata to learn a link's target. -/
  | linkObject (name : String)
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
  /-- The server answered a bucket delete with `success: false`, so the stream
  and its messages remain.  This is not a deletion. -/
  | bucketNotDeleted (stream : String)
  /-- The server answered a watch consumer delete with `success: false`, so the
  consumer remains at the broker.  This is not a stopped watch. -/
  | consumerNotDeleted (consumer : String)
  /-- A watch pull reported that its consumer was deleted, so no further
  metadata can arrive on that watch. -/
  | watchConsumerDeleted
  /-- A watch pull ended on a status this watch cannot continue, in words. -/
  | watchStatus (description : String)
  /-- The caller-supplied byte source failed while supplying an object's
  content, or returned more bytes than it was asked for. -/
  | source (message : String)
  /-- The caller-supplied byte sink failed while consuming an object's
  content. -/
  | sink (message : String)
  /-- The upload cannot be resumed: the server does not expose the stored
  chunk prefix, or the stored prefix does not match the recorded chunks or the
  selected resume point.  No chunk or metadata has been published by this
  call. -/
  | resumeRefused (detail : String)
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
  | .linkObject name =>
    s!"object {reprStr name} is a bucket link or closes an object-link cycle, \
      so this content read has no bytes to return: a bucket link names no \
      object to read, and a repeated object link never reaches content"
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
  | .bucketNotDeleted stream =>
    s!"the server answered the delete of stream {reprStr stream} with success \
      false; the bucket was not deleted"
  | .consumerNotDeleted consumer =>
    s!"the server answered the delete of watch consumer {reprStr consumer} with \
      success false; the consumer remains at the broker"
  | .watchConsumerDeleted =>
    "the watch consumer was deleted, so the watch cannot deliver another \
      metadata change"
  | .watchStatus description =>
    s!"the watch pull ended on a status it cannot continue: {description}"
  | .source message =>
    s!"the caller-supplied byte source failed while supplying the object's \
      content: {message}"
  | .sink message =>
    s!"the caller-supplied byte sink failed while consuming the object's \
      content: {message}"
  | .resumeRefused detail =>
    s!"the upload cannot resume: {detail}"

instance : ToString Error := ⟨Error.message⟩

/-- The outcome of a streamed object upload.

An invalid-input precondition (an empty object name) is returned as
[`Error`] rather than as a `PutOutcome`.  Once the upload has started, a source
failure, a source response larger than the requested chunk, a chunk
publication the stream refused, or a metadata publication that failed returns
`.incomplete upload error`, where `upload` records every chunk the stream
acknowledged, possibly none. -/
inductive PutOutcome where
  /-- Every chunk and the metadata were acknowledged by the stream. -/
  | complete (metadata : Meta)
  /-- The upload stopped before its metadata was stored; `upload` records the
  acknowledged chunks and `error` says what stopped it. -/
  | incomplete (upload : Upload) (error : Error)
  deriving Repr, BEq, DecidableEq

/-! ## Names -/

/-- The stream a bucket is stored in: `OBJ_<bucket>`. -/
def streamName (bucket : String) : String := "OBJ_" ++ bucket

/-- The chunk subject filter a bucket's stream stores: `$O.<bucket>.C.>`. -/
def chunkSubjectFilter (bucket : String) : String := s!"$O.{bucket}.C.>"

/-- The metadata subject filter a bucket's stream stores: `$O.<bucket>.M.>`. -/
def metaSubjectFilter (bucket : String) : String := s!"$O.{bucket}.M.>"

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
[`Error.invalidInput`].  A fresh chunk-group sequence starts at zero.  The
client's JetStream API requests are addressed under `apiPrefix`, `$JS.API` by
default; object data subjects stay on `$O.<bucket>...` whatever the prefix. -/
def create (broker : Broker) (bucket : String) (timeoutMs : Nat := 5000)
    (apiPrefix : ApiPrefix := .default) :
    IO (Except Error Client) := do
  if isToken bucket then
    let nuidSeq ← IO.mkRef 0
    return .ok { broker, bucket, timeoutMs, nuidSeq, apiPrefix }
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

/-- Classify one publish acknowledgement.

The acknowledgement payload is the stream's answer on the publish's reply
subject.  A stored message is success; a structured `error` is the stream's
refusal, kept whole and named by `operation` — a sealed stream's `400/10109`
arrives here — and a payload that is not an acknowledgement is
[`Error.malformed`] rather than a stored message. -/
private def acknowledged (operation : String) (message : Nats.Msg) :
    Except Error Unit := do
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | some text => pure text
    | none =>
      throw (.malformed operation "the publish acknowledgement is not UTF-8")
  match Ack.PubAckResult.ofJsonString? text with
  | .ok (.ok _) => pure ()
  | .ok (.error apiError) => throw (.api operation apiError)
  | .error message =>
    throw (.malformed operation
      s!"the reply is not a publish acknowledgement: {message}")

/-- Publish one message and require the stream's acknowledgement.

The broker seam's `publishAck` returns the acknowledgement message, and this
classifies it, so a write the stream refused is never reported as stored.  A
broker whose transport only carries no-reply publications reports its absence
through the seam's default, which is [`Error.broker`] here. -/
private def publishAcked (client : Client) (operation subject : String)
    (payload : ByteArray) (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except Error Unit) := do
  match ← client.broker.publishAck subject payload headers client.timeoutMs with
  | .error message => pure (.error (.broker operation message))
  | .ok message =>
    match acknowledged operation message with
    | .error error => pure (.error error)
    | .ok () => pure (.ok ())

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
  match Api.Stream.StreamSubject.create? stream client.apiPrefix with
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

/-! ## Bucket status, update and deletion -/

/-- One plain `STREAM.INFO` exchange: the raw response JSON beside the typed
description it carries.

The response JSON is returned as well as the decoded description because a
caller that resubmits the configuration must send the members this layer does
not model, and the typed description drops them. -/
private def streamInfo (client : Client) (stream : String) :
    IO (Except Error (Json × Api.Stream.StreamInfoResponse)) := do
  match Api.Stream.InfoRequest.make? stream none client.apiPrefix with
  | .error message => return .error (.invalidInput message)
  | .ok request =>
    let body := Api.Stream.InfoRequest.body request
    match ← requestJson client "STREAM.INFO" request.subject body with
    | .error error => return .error error
    | .ok message =>
      match responseJson "STREAM.INFO" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Stream.InfoResult.ofJson? json with
        | .error message => return .error (.malformed "STREAM.INFO" message)
        | .ok (.error apiError) => return .error (.api "STREAM.INFO" apiError)
        | .ok (.ok info) => return .ok (json, info)

/-- Report the `OBJ_<bucket>` stream: the settings the server applied and its
current state.

The exchange is one `$JS.API.STREAM.INFO.OBJ_<bucket>` request by default (or
the same route under `client.apiPrefix`) with no options, so the answer
describes the whole stream.  The decoded
`Api.Stream.StreamInfoResponse` carries the configuration, the message counts
and the first and last timestamps.  A server refusal is [`Error.api`] and a
reply of the wrong shape is [`Error.malformed`], never an empty status. -/
def bucketStatus (client : Client) :
    IO (Except Error Api.Stream.StreamInfoResponse) := do
  match ← streamInfo client (streamName client.bucket) with
  | .error error => return .error error
  | .ok (_, info) => return .ok info

/-- The complete configuration a `STREAM.UPDATE` submits: the raw `config`
object of a stream-info response with one member replaced and every other
member, modeled or not, left exactly as the server wrote it. -/
private def configWith (json : Json) (key : String) (value : Json) :
    Except String Json := do
  let config ←
    match json.getObjVal? "config" with
    | .ok config => pure config
    | .error _ => throw "stream info response has no member config"
  let members ←
    match config.getObj? with
    | .ok members => pure members
    | .error _ =>
      throw s!"stream info response member config must be an object, got \
        {config.compress}"
  pure (Json.obj (members.insert key value))

/-- Submit a complete stream configuration to `$JS.API.STREAM.UPDATE` by
default, or the same route under the client's `apiPrefix`.

`STREAM.UPDATE` replaces the stream's whole configuration rather than patching
one member, and a partial submission is refused (`10052`), so a caller reads
the complete configuration with `STREAM.INFO`, changes the one member it wants,
and submits the rest exactly as the server wrote it.  A refusal is
[`Error.api`] under `STREAM.UPDATE` and a reply of the wrong shape is
[`Error.malformed`]; the returned description is the configuration the server
applied. -/
private def submitConfig (client : Client) (config : Json) :
    IO (Except Error Api.Stream.StreamUpdateResponse) := do
  match Api.Stream.StreamSubject.update? (streamName client.bucket) client.apiPrefix with
  | .error message => return .error (.invalidInput message)
  | .ok subject =>
    match ← requestJson client "STREAM.UPDATE" subject config with
    | .error error => return .error error
    | .ok message =>
      match responseJson "STREAM.UPDATE" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Stream.UpdateResult.ofJson? json with
        | .error message =>
          return .error (.malformed "STREAM.UPDATE" message)
        | .ok (.error apiError) =>
          return .error (.api "STREAM.UPDATE" apiError)
        | .ok (.ok info) => return .ok info

/-- Change the `OBJ_<bucket>` stream's byte limit to `maxBytes`.

`maxBytes` is the server's signed limit: `-1` means unlimited, as the stream
configuration's `max_bytes` carries it.  The exchange reads the complete
configuration with `STREAM.INFO`, replaces only `max_bytes`, and submits it to
`$JS.API.STREAM.UPDATE.OBJ_<bucket>` by default (or the same route under
`client.apiPrefix`).

The configuration is kept as the raw JSON object the server returned, so every
member this module does not model — `allow_rollup_hdrs`, a description,
compression and members newer servers add — is preserved rather than dropped.
The storage policy is not changed: the observed server refuses a storage
update, so no parameter exposes it here.

A refusal at either step is [`Error.api`] under the operation that failed
(`STREAM.INFO` or `STREAM.UPDATE`); a reply of the wrong shape is
[`Error.malformed`]. -/
def updateBucket (client : Client) (maxBytes : Int) :
    IO (Except Error Api.Stream.StreamUpdateResponse) := do
  match ← streamInfo client (streamName client.bucket) with
  | .error error => return .error error
  | .ok (json, _) =>
    match configWith json "max_bytes" (Lean.toJson maxBytes) with
    | .error message => return .error (.malformed "STREAM.INFO" message)
    | .ok config => submitConfig client config

/-- Seal the bucket so the stream stores no further message.

The exchange reads the complete configuration with `STREAM.INFO`, sets
`sealed` to `true`, and submits it to
`$JS.API.STREAM.UPDATE.OBJ_<bucket>` by default (or the same route under
`client.apiPrefix`), so
every other member the server wrote is preserved.  Against the observed
server, sealing also turns off `allow_rollup_hdrs` and turns on `deny_delete`
and `deny_purge`, and a later unseal is refused (`10052`); a sealed bucket can
still be deleted with [`deleteBucket`], and the objects it already holds can
still be read.

A put after this returns [`Error.api`] carrying the server's
`400/10109 invalid operation on sealed stream` refusal, because its publications
wait for an acknowledgement.  A refusal of the update itself is [`Error.api`]
under `STREAM.INFO` or `STREAM.UPDATE`. -/
def «seal» (client : Client) :
    IO (Except Error Api.Stream.StreamUpdateResponse) := do
  match ← streamInfo client (streamName client.bucket) with
  | .error error => return .error error
  | .ok (json, _) =>
    match configWith json "sealed" (Json.bool true) with
    | .error message => return .error (.malformed "STREAM.INFO" message)
    | .ok config => submitConfig client config

/-- Delete the `OBJ_<bucket>` stream and the messages it stores.

The exchange is one `$JS.API.STREAM.DELETE.OBJ_<bucket>` request by default (or
the same route under `client.apiPrefix`) with an empty body.  A success `type`
carrying `success: true` is the deletion; a
`success: false` answer is [`Error.bucketNotDeleted`] and a present `error` is
the typed API error, so a bucket that is still there is never reported as
deleted. -/
def deleteBucket (client : Client) : IO (Except Error Unit) := do
  match Api.Stream.DeleteRequest.make? (streamName client.bucket) client.apiPrefix with
  | .error message => return .error (.invalidInput message)
  | .ok request =>
    let body := Api.Stream.DeleteRequest.body request
    match ← requestJson client "STREAM.DELETE" request.subject body with
    | .error error => return .error error
    | .ok message =>
      match responseJson "STREAM.DELETE" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Stream.DeleteResult.ofJson? json with
        | .error message => return .error (.malformed "STREAM.DELETE" message)
        | .ok (.error apiError) => return .error (.api "STREAM.DELETE" apiError)
        | .ok (.ok response) =>
          if response.success then
            return .ok ()
          else
            return .error (.bucketNotDeleted (streamName client.bucket))

/-! ## Put -/

/-- Publish `chunks` in order on `subject`, each with the stream's
acknowledgement, stopping at the first failure. -/
private def publishChunks (client : Client) (subject : String) :
    List ByteArray → IO (Except Error Unit)
  | [] => pure (.ok ())
  | chunk :: rest => do
    match ← publishAcked client "chunk publish" subject chunk with
    | .error error => pure (.error error)
    | .ok () => publishChunks client subject rest

/-- Store `data` as an object named `name`.

The content is split at the 128 KiB boundary and its chunks are published, in
order, on `$O.<bucket>.C.<nuid>` under a fresh chunk-group identifier.  The
metadata is published last on `$O.<bucket>.M.<name>` with `Nats-Rollup: sub`,
carrying the byte count, the chunk count and the whole-content digest.  Because
the metadata is last, a failure before it leaves unreferenced chunks but no
stored object.

Every publication waits for the stream's acknowledgement, so a refusal is
[`Error.api`] naming the operation that was refused (`chunk publish` or
`metadata publish`) — a sealed bucket's `400/10109` is one — and the returned
metadata describes messages the stream acknowledged rather than payloads the
transport merely accepted.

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
    match ← publishAcked client "metadata publish"
        (metaSubjectFor client.bucket name)
        (Meta.toJson objectMeta).compress.toUTF8 (some rollupBlock) with
    | .error error => return .error error
    | .ok () => return .ok objectMeta

/-- Publish each framed chunk in order on `chunkSubject`, recording every
chunk the stream acknowledges into `upload`.  A failure returns the upload as
it stood before the refused chunk together with the error. -/
private def publishRecorded (client : Client) (chunkSubject : String)
    (upload : Upload) : List ByteArray →
    IO (Except (Upload × Error) Upload)
  | [] => pure (.ok upload)
  | chunk :: rest => do
    match ← publishAcked client "chunk publish" chunkSubject chunk with
    | .error error => pure (.error (upload, error))
    | .ok () =>
      match recordChunk upload upload.chunks.size chunk with
      | .error message =>
        pure (.error (upload, .malformed "chunk record" message))
      | .ok recorded => publishRecorded client chunkSubject recorded rest

/-- Publish the metadata of a completed upload and report the outcome.

The whole-object digest is finalized from the running SHA-256 state, so the
state must already include every chunk in `upload`.  A metadata publication
the stream refuses is `.incomplete upload error`; an acknowledged publication
is `.complete objectMeta`. -/
private def publishUploadMeta (client : Client) (name : String)
    (state : Sha256.State) (upload : Upload) : IO (Except Error PutOutcome) := do
  let wholeDigest :=
    "SHA-256=" ++ base64UrlEncode (Sha256.finalize state)
  let objectMeta := deriveMeta upload wholeDigest
  match ← publishAcked client "metadata publish"
      (metaSubjectFor client.bucket name)
      (Meta.toJson objectMeta).compress.toUTF8 (some rollupBlock) with
  | .error error => return .ok (.incomplete upload error)
  | .ok () => return .ok (.complete objectMeta)

/-- The upload loop of [`putFromSource`].

The framer holds at most one chunk and the SHA-256 state holds one partial
hash block, so the working memory is bounded by one chunk.  Each source
request asks for at most `chunkSize` bytes; a response larger than that is
[`Error.source`]. -/
private partial def putFromSourceLoop (client : Client) (name : String)
    (source : Source) (chunkSubject : String) (framer : ChunkFramer.State)
    (state : Sha256.State) (upload : Upload) :
    IO (Except Error PutOutcome) := do
  match ← source.read chunkSize with
  | .error message => return .ok (.incomplete upload (.source message))
  | .ok piece =>
    if piece.size > chunkSize then
      return .ok (.incomplete upload
        (.source s!"the source returned {piece.size} bytes after being asked \
          for at most {chunkSize}"))
    else if piece.size == 0 then
      let tail := ChunkFramer.finish framer
      match ← publishRecorded client chunkSubject upload tail with
      | .error (failed, error) => return .ok (.incomplete failed error)
      | .ok recorded => publishUploadMeta client name state recorded
    else
      let state := Sha256.update state piece
      let (emitted, nextFramer) := ChunkFramer.push framer piece
      match ← publishRecorded client chunkSubject upload emitted with
      | .error (failed, error) => return .ok (.incomplete failed error)
      | .ok updated =>
        putFromSourceLoop client name source chunkSubject nextFramer state updated

/-- Store the content `source` yields as an object named `name`.

The content is read at most `chunkSize` bytes at a time, framed into the
fixed 128 KiB chunks and published in order on `$O.<bucket>.C.<nuid>` under a
fresh chunk-group identifier, each waiting for the stream's acknowledgement
and recorded as an acknowledged chunk.  The metadata is published last on
`$O.<bucket>.M.<name>` with `Nats-Rollup: sub`, carrying the byte count, the
chunk count and the whole-content digest computed incrementally over every
source piece.  Only one chunk is held at a time.

An empty name has no metadata subject and is refused as
[`Error.invalidInput`].  Once the upload has started, the result is always
`.ok`: a source failure (including a response larger than requested), a
refused chunk publication, or a refused metadata publication stops the upload
and returns `.incomplete upload error`, where `upload` records every chunk the
stream acknowledged and nothing already stored is rolled back.  When every
chunk and the metadata are acknowledged the result is `.complete objectMeta`
and `objectMeta` carries the derived metadata. -/
def putFromSource (client : Client) (name : String) (source : Source)
    (description : String := "") : IO (Except Error PutOutcome) := do
  if name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  let nuid ← freshNuid client
  let upload : Upload :=
    { bucket := client.bucket
      name := name
      nuid := nuid
      description := description }
  putFromSourceLoop client name source (chunkSubjectFor client.bucket nuid)
    ChunkFramer.init Sha256.init upload

/-! ## Reading metadata -/

/-- The stored metadata document as the raw member map the broker returned and
the typed document it decodes to.

A document that is not UTF-8 or does not decode as object metadata is
[`Error.malformed`], naming the operation; it is never read as an empty
object.  The raw member map is returned because an update resubmits it with
only the members it changes, so the members this model does not carry survive
the update. -/
private def documentWithMembersOf (operation : String) (bytes : ByteArray) :
    Except Error (Std.TreeMap.Raw String Json compare × Meta.Document) := do
  let text ←
    match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw (.malformed operation "the stored metadata is not UTF-8")
  let json ←
    match Json.parse text with
    | .ok json => pure json
    | .error message =>
      throw (.malformed operation s!"the stored metadata is not JSON: {message}")
  let members ←
    match json.getObj? with
    | .ok members => pure members
    | .error _ =>
      throw (.malformed operation
        s!"the stored metadata must be a JSON object; got {json.compress}")
  match Meta.Document.ofJson? json with
  | .ok document => pure (members, document)
  | .error message =>
    throw (.malformed operation
      s!"the stored metadata is not an object metadata document: {message}")

/-- Parse the metadata document a stored message carries. -/
private def documentOf (operation : String) (bytes : ByteArray) :
    Except Error Meta.Document := do
  let (_, document) ← documentWithMembersOf operation bytes
  pure document

/-- The last message stored on `subject`, or `none` when nothing is stored
there.

`last_by_subj` reads the subject's latest message, which is the object's
current metadata; a deletion tombstone is returned as a stored message, so the
caller decides whether that is a get's `deleted` or a delete's not-found. -/
private def readLatestStored (client : Client) (subject : String) :
    IO (Except Error (Option Get.StoredMessage)) := do
  match Get.GetRequest.make? (streamName client.bucket)
      ({ last_by_subj := some subject } : Get.GetSelector) client.apiPrefix with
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
          | .ok (.success stored) => pure (.ok (some stored))

/-- The last metadata document stored on `subject`, or `none` when nothing is
stored there. -/
private def readLatestDocument (client : Client) (subject : String) :
    IO (Except Error (Option Meta.Document)) := do
  match ← readLatestStored client subject with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some stored) =>
    match documentOf "STREAM.MSG.GET" stored.data with
    | .error error => pure (.error error)
    | .ok document => pure (.ok (some document))

/-- The last metadata stored on `subject`, or `none` when nothing is stored
there. -/
private def readLatestMeta (client : Client) (subject : String) :
    IO (Except Error (Option Meta)) := do
  match ← readLatestDocument client subject with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some document) => pure (.ok (some document.objectMeta))

/-- Read the metadata document of the object named `name` without reading its
chunks.

The document carries the core record plus the two members the core record does
not model: a link's target and the user metadata map.  An object link decodes
with `link.name = some target`, a bucket link with `link.name = none`, and an
ordinary object has no link.  A deletion tombstone decodes with
`objectMeta.deleted = true`, so a caller sees that state; no metadata at all
is [`Error.missingObject`].  No chunk is read, so this is the cheap index a
caller consults before deciding to read content. -/
def metadata (client : Client) (name : String) :
    IO (Except Error Meta.Document) := do
  match ← readLatestDocument client (metaSubjectFor client.bucket name) with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some document) => return .ok document

/-! ## Get -/

/-- A stored object: its latest metadata and the content assembled from its
chunks. -/
structure StoredObject where
  /-- The metadata the broker returned. -/
  metadata : Meta
  /-- The content the chunks assembled to. -/
  data : ByteArray
  deriving Repr, BEq, DecidableEq

/-- Read the next chunk message on `chunkSubject`, starting at or after
`lastSeq + 1` when a chunk was already read.

The first read carries no `seq`, so `next_by_subj` selects the first chunk; each
later read passes the previous sequence plus one, because the observed server
treats `seq` as at-or-after.  The selected message must be published on the
chunk subject, and a missing message is [`Error.missingChunk`] rather than an
empty object. -/
private def readChunkMessage (client : Client) (chunkSubject : String)
    (lastSeq : Option UInt64) :
    IO (Except Error Get.StoredMessage) := do
  let selector : Get.GetSelector :=
    { next_by_subj := some chunkSubject
      seq := lastSeq.map (fun seq => seq + 1) }
  match Get.GetRequest.make? (streamName client.bucket) selector client.apiPrefix with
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
              pure (.ok stored)

/-- Read exactly `remaining` chunks, starting at or after `lastSeq + 1` when a
chunk was already read. -/
private def readChunksFrom (client : Client) (chunkSubject : String)
    (lastSeq : Option UInt64) (acc : Array ByteArray) :
    Nat → IO (Except Error (Array ByteArray))
  | 0 => pure (.ok acc)
  | remaining + 1 => do
    match ← readChunkMessage client chunkSubject lastSeq with
    | .error error => pure (.error error)
    | .ok stored =>
      readChunksFrom client chunkSubject (some stored.seq)
        (acc.push stored.data) remaining

/-- Resolve `name` in `client`'s bucket to the client and metadata of the
stored content it names, following object links and refusing a bucket link or
a repeated object.

`visited` holds the `(bucket, name)` pairs this path has already read, so a
chain that returns to one of them is [`Error.linkObject`] naming the repeated
object instead of an unbounded traversal.  An object link is followed by
building the target bucket's client through [`create`] over the same broker
and request deadline; the returned client is the target bucket's, so a caller
reads its chunks from the bucket that stores them.  A bucket link names no
target object and is [`Error.linkObject`] for its own name.  A target with no
metadata stays [`Error.missingObject`], and a target tombstone stays
[`Error.deletedObject`]. -/
private partial def resolveContentMeta (client : Client) (name : String)
    (visited : List (String × String)) :
    IO (Except Error (Client × Meta)) := do
  if visited.contains (client.bucket, name) then
    return .error (.linkObject name)
  match ← readLatestDocument client (metaSubjectFor client.bucket name) with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some document) =>
    if document.objectMeta.deleted then
      return .error (.deletedObject name)
    else
      match document.link with
      | none => return .ok (client, document.objectMeta)
      | some link =>
        match link.name with
        | none => return .error (.linkObject name)
        | some targetName =>
          match ← create client.broker link.bucket client.timeoutMs
              client.apiPrefix with
          | .error error => return .error error
          | .ok target =>
            resolveContentMeta target targetName ((client.bucket, name) :: visited)

/-- Resolve `name` to stored content, following object links, and assemble the
content from its chunks.

For stored content, the metadata's chunk count, subject, `size` and `digest`
are enforced exactly as they are by [`get`]. -/
private partial def getFollowing (client : Client) (name : String)
    (visited : List (String × String)) : IO (Except Error StoredObject) := do
  match ← resolveContentMeta client name visited with
  | .error error => return .error error
  | .ok (target, objectMeta) =>
    let chunkSubject := objectMeta.chunkSubject
    match ← readChunksFrom target chunkSubject none #[] objectMeta.chunks with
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

/-- Read the object named `name` back byte for byte, following object links to
their stored content.

The latest metadata on `$O.<bucket>.M.<name>` decides the object's state: no
message is [`Error.missingObject`], a tombstone is [`Error.deletedObject`], and
a bucket link is [`Error.linkObject`] because it names a bucket rather than an
object to read.  An object link is followed: the target bucket's client is
built through [`create`] over the same broker and request deadline, and the
read repeats until it reaches stored content.  A chain that returns to a
`(bucket, object)` pair already read on the path is a cycle and ends as
[`Error.linkObject`] naming the repeated object, so the read terminates.  A
dangling target is [`Error.missingObject`] naming the target, and a deleted
target is [`Error.deletedObject`] naming it.  None of these is ever an empty
object.

For stored content, the metadata's chunk count, subject, `size` and `digest`
are then enforced: exactly that many stored messages are read on the chunk
subject, assembled in sequence order, and compared by both byte count and
whole-content digest before the content object's metadata and bytes are
returned.  A link's own metadata is never returned as the read's metadata.

The metadata's `modified` is `none`: this layer reads no message timestamp. -/
def get (client : Client) (name : String) : IO (Except Error StoredObject) :=
  getFollowing client name []

/-- Stream exactly `remaining` stored chunks to `sink`, one chunk at a time,
hashing each as it arrives and finally enforcing the metadata's `size` and
whole-object `digest`.

Each chunk is read with the same `next_by_subj` and at-or-after sequence rule
as [`get`], so the chunks arrive in stream sequence order.  A chunk is never
held together with another: the state carries only the running hash and the
byte count, so the whole object is never assembled.  A sink failure is
[`Error.sink`]; a byte-count difference is [`Error.sizeMismatch`] and a digest
difference is [`Error.digestMismatch`], both reported with the expected value
first and the observed one second. -/
private partial def streamChunksToSink (client : Client) (objectMeta : Meta)
    (sink : Sink) (remaining : Nat) (lastSeq : Option UInt64)
    (state : Sha256.State) (total : Nat) : IO (Except Error Unit) := do
  match remaining with
  | 0 =>
    if total != objectMeta.size then
      return .error (.sizeMismatch objectMeta.size total)
    else
      let actual := "SHA-256=" ++ base64UrlEncode (Sha256.finalize state)
      if actual != objectMeta.digest then
        return .error (.digestMismatch objectMeta.digest actual)
      else
        return .ok ()
  | more + 1 => do
    let chunkSubject := objectMeta.chunkSubject
    match ← readChunkMessage client chunkSubject lastSeq with
    | .error error => return .error error
    | .ok stored =>
      let state := Sha256.update state stored.data
      let total := total + stored.data.size
      match ← sink.write stored.data with
      | .error message => return .error (.sink message)
      | .ok () =>
        streamChunksToSink client objectMeta sink more (some stored.seq) state total

/-- Read the object named `name` to `sink` chunk by chunk, following object
links to their stored content.

Link resolution, missing and deleted objects, bucket-link refusals and cycle
detection are exactly those of [`get`], and the returned metadata is the
resolved target's metadata, never a link's own.  For stored content the
metadata's `chunks` count chunk messages are read one at a time in sequence
order on the metadata's chunk subject and each is written to `sink`; an empty
object writes nothing.  The running digest and byte count are then checked
against the metadata, so a wrong size is [`Error.sizeMismatch`] and a wrong
digest is [`Error.digestMismatch`].  A failure reported by `sink` is
[`Error.sink`]; the chunks already written are not rolled back, so a failed
call leaves whatever `sink` accepted. -/
def getToSink (client : Client) (name : String) (sink : Sink) :
    IO (Except Error Meta) := do
  match ← resolveContentMeta client name [] with
  | .error error => return .error error
  | .ok (target, objectMeta) =>
    match ← streamChunksToSink target objectMeta sink objectMeta.chunks none
        Sha256.init 0 with
    | .error error => return .error error
    | .ok () => return .ok objectMeta

/-! ## Resume -/

/-- Select the continuation index a resume point names in `upload`.

`.index n` continues at `n` when `0 ≤ n ≤ upload.chunks.size`.  `.digest d`
locates the unique recorded chunk whose per-chunk digest is `d` and continues
at the index after it.  An index beyond the records, an unknown digest and a
digest matching more than one recorded chunk are [`Error.resumeRefused`]. -/
private def resumeContinuation (upload : Upload) (point : ResumePoint) :
    Except Error Nat := do
  match point with
  | .index n =>
    if n > upload.chunks.size then
      throw (.resumeRefused s!"resume index {n} is beyond the \
        {upload.chunks.size} recorded chunks")
    else
      pure n
  | .digest expectedDigest =>
    let matchingIndices := (List.range upload.chunks.size).filter fun index =>
      upload.chunks[index]!.digest == expectedDigest
    match matchingIndices with
    | [] =>
      throw (.resumeRefused s!"no recorded chunk has digest {expectedDigest}")
    | [index] => pure (index + 1)
    | _ =>
      throw (.resumeRefused s!"digest {expectedDigest} matches more than one \
        recorded chunk")

/-- Ask the broker for the stored message count of `chunkSubject` through a
filtered `STREAM.INFO`.

The raw `state.subjects` member is read because the shared decoder discards
the subject breakdown.  A response with an `error` member, a missing or
non-object `state` or `state.subjects`, a chunk subject absent from the
listing, or a non-numeric count is [`Error.resumeRefused`] naming the stored
prefix; any transport, API or malformed reply during this verification is
mapped to [`Error.resumeRefused`] as well. -/
private def storedChunkCount (client : Client) (chunkSubject : String) :
    IO (Except Error Nat) := do
  match Api.Stream.InfoRequest.make? (streamName client.bucket)
      (some ({ subjects_filter := some chunkSubject } :
        Api.Stream.StreamInfoRequest)) client.apiPrefix with
  | .error message =>
    pure (.error (.resumeRefused s!"the stored chunk subject {chunkSubject} \
      cannot be queried: {message}"))
  | .ok request =>
    let body := Api.Stream.InfoRequest.body request
    match ← requestJson client "STREAM.INFO" request.subject body with
    | .error error =>
      pure (.error (.resumeRefused s!"the STREAM.INFO query of the stored \
        chunk subject {chunkSubject} failed: {Error.message error}"))
    | .ok message =>
      match responseJson "STREAM.INFO" message with
      | .error error =>
        pure (.error (.resumeRefused s!"the STREAM.INFO reply for the stored \
          chunk subject {chunkSubject} was malformed: {Error.message error}"))
      | .ok json =>
        match json.getObjVal? "error" with
        | .ok errorJson =>
          match (fromJson? errorJson : Except String ApiError) with
          | .ok apiError =>
            pure (.error (.resumeRefused s!"the server refused the STREAM.INFO \
              query of the stored chunk subject {chunkSubject}: \
              {apiErrorText apiError}"))
          | .error message =>
            pure (.error (.resumeRefused s!"the STREAM.INFO reply for the stored \
              chunk subject {chunkSubject} carried a malformed error: {message}"))
        | .error _ =>
          match json.getObjVal? "state" with
          | .error _ =>
            pure (.error (.resumeRefused s!"the STREAM.INFO reply has no state \
              member, so the stored chunk subject {chunkSubject} is not exposed"))
          | .ok state =>
            match state.getObjVal? "subjects" with
            | .error _ =>
              pure (.error (.resumeRefused s!"the STREAM.INFO reply has no \
                state.subjects member, so the stored chunk subject \
                {chunkSubject} is not exposed"))
            | .ok subjects =>
              match subjects.getObj? with
              | .error _ =>
                pure (.error (.resumeRefused s!"the STREAM.INFO reply's \
                  state.subjects is not an object (got {subjects.compress}), so \
                  the stored chunk subject {chunkSubject} is not exposed"))
              | .ok _ =>
                match subjects.getObjVal? chunkSubject with
                | .error _ =>
                  pure (.error (.resumeRefused s!"the STREAM.INFO reply does \
                    not list the stored chunk subject {chunkSubject}, so the \
                    stored prefix is unavailable"))
                | .ok countJson =>
                  match countJson.getNat? with
                  | .error _ =>
                    pure (.error (.resumeRefused s!"the STREAM.INFO reply does \
                      not report a numeric message count for the stored chunk \
                      subject {chunkSubject}: got {countJson.compress}"))
                  | .ok count => pure (.ok count)

/-- Read exactly `remaining` stored chunk messages on `chunkSubject`, starting
at or after `lastSeq + 1` when a chunk was already read, recording each
message's position, byte size and per-chunk digest and feeding its bytes into
`state`.

The chunks are read one at a time with `next_by_subj` and the at-or-after
sequence rule, so the prefix is hashed without re-reading it and without
holding more than one stored chunk.  Any read, API or shape failure is mapped
to [`Error.resumeRefused`] naming the stored prefix. -/
private partial def readStoredPrefix (client : Client) (chunkSubject : String)
    (lastSeq : Option UInt64) (acc : Array UploadedChunk) (state : Sha256.State) :
    Nat → IO (Except Error (Array UploadedChunk × Sha256.State))
  | 0 => pure (.ok (acc, state))
  | remaining + 1 => do
    match ← readChunkMessage client chunkSubject lastSeq with
    | .error error =>
      pure (.error (.resumeRefused s!"the stored chunk prefix on \
        {chunkSubject} could not be read: {Error.message error}"))
    | .ok stored =>
      let chunk : UploadedChunk :=
        { index := acc.size
          size := stored.data.size
          digest := chunkDigest stored.data }
      let state := Sha256.update state stored.data
      readStoredPrefix client chunkSubject (some stored.seq)
        (acc.push chunk) state remaining

/-- Resume an interrupted upload from its stored chunk prefix.

`upload` records the object's identity and the chunks already acknowledged by
an earlier [`putFromSource`] or [`resumeUpload`].  `upload.bucket` must equal
the client's bucket, `upload.name` must be nonempty, and the upload's records
must be contiguous and consistent; otherwise the result is
[`Error.invalidInput`] before any broker effect.

`point` selects the prefix to verify: `.index n` selects chunks `[0, n)` and
`.digest d` selects the recorded chunk with digest `d` and its predecessors.
An index beyond the records, an unknown digest and an ambiguous digest are
[`Error.resumeRefused`].  When the selected continuation is zero, the client
probes `upload.chunkSubject` with `STREAM.MSG.GET` (`next_by_subj`): a missing
chunk means the stored prefix is empty and the resume proceeds, while any
stored chunk is [`Error.resumeRefused`] because the broker holds a prefix the
point selects as empty, so the client refuses rather than restarting from
chunk 0.  When the selected continuation is nonzero, the client asks the
broker with a filtered `STREAM.INFO` for the message count on
`upload.chunkSubject`, refuses when the reply does not expose that subject or
reports a different count, then reads exactly that many stored chunk messages
with `STREAM.MSG.GET` (`next_by_subj`, at or after the previous sequence),
hashes their bytes into a running SHA-256 state, and verifies the stored
prefix against the recorded chunks through [`planResume`] by index, size and
per-chunk digest.  A server that does not list or retain the stored prefix, a
prefix shorter or longer than the resume point selects, a stored chunk where
the point selects an empty prefix, or any digest, size or index mismatch is
[`Error.resumeRefused`] with a detail naming the stored prefix; no chunk and no
metadata is published on any refusal.  The server has no object-store resume
endpoint: resuming is this client-side verification over generic `STREAM.INFO`
and `STREAM.MSG.GET`.

After verification the working upload is trimmed to the verified prefix, so a
resume never skips an unverified recorded chunk.  `source` must be positioned
at the first remaining byte — chunk boundary `continuation * chunkSize` —
because the remaining bytes are always read through the bounded framer from
that point and published on the same chunk subject before the metadata.  When
`source` yields no remaining bytes, the upload loop reaches end of input
immediately and publishes the metadata from the verified upload and prefix
hash.  A source or broker failure after resume progress returns `.ok
(.incomplete updatedUpload error)` with the verified prefix and the chunks
acknowledged so far; a metadata publication refusal returns `.ok (.incomplete
verifiedUpload error)`, and success returns `.ok (.complete objectMeta)`.  At
most one chunk is held at a time. -/
def resumeUpload (client : Client) (upload : Upload) (point : ResumePoint)
    (source : Source) : IO (Except Error PutOutcome) := do
  if upload.bucket != client.bucket then
    return .error (.invalidInput s!"upload bucket {reprStr upload.bucket} does \
      not match the client's bucket {reprStr client.bucket}")
  if upload.name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  match validateUploadRecords upload with
  | .error message => return .error (.invalidInput message)
  | .ok () =>
    let chunkSubject := upload.chunkSubject
    let continuation ←
      match resumeContinuation upload point with
      | .error error => return .error error
      | .ok continuation => pure continuation
    let prefixResult ←
      if continuation == 0 then
        match ← readChunkMessage client chunkSubject none with
        | .error (.missingChunk _) =>
          pure (.ok ((#[] : Array UploadedChunk), Sha256.init))
        | .error error =>
          pure (.error (.resumeRefused s!"the stored chunk prefix on \
            {chunkSubject} could not be verified: {Error.message error}"))
        | .ok _ =>
          pure (.error (.resumeRefused s!"the broker holds stored chunks on \
            {chunkSubject}, but the resume point selects an empty prefix; \
            refusing rather than restarting from chunk 0"))
      else
        match ← storedChunkCount client chunkSubject with
        | .error error => pure (.error error)
        | .ok storedCount =>
          if storedCount != continuation then
            pure (.error (.resumeRefused s!"the broker reports {storedCount} \
              stored messages on {chunkSubject}, but the resume point selects \
              a prefix of {continuation} chunks; refusing rather than \
              continuing from an unverified prefix"))
          else
            readStoredPrefix client chunkSubject none #[] Sha256.init
              continuation
    match prefixResult with
    | .error error => return .error error
    | .ok (storedChunks, state) =>
      match planResume upload point storedChunks with
      | .error message => return .error (.resumeRefused message)
      | .ok verifiedContinuation =>
        let verifiedChunks :=
          (upload.chunks.toList.take verifiedContinuation).toArray
        let verifiedSize :=
          verifiedChunks.foldl (fun total chunk => total + chunk.size) 0
        let verifiedUpload : Upload :=
          { upload with chunks := verifiedChunks, size := verifiedSize }
        putFromSourceLoop client upload.name source chunkSubject
          ChunkFramer.init state verifiedUpload

/-! ## Info -/

/-- Read exactly `remaining` chunk messages on `chunkSubject`, starting at or
after `lastSeq + 1` when a chunk was already read, recording each chunk's
index, stream sequence, subject, byte size and per-chunk digest.

Only one chunk payload is held at a time: each chunk is hashed and recorded
before the next is read, and the content is never assembled.  `readChunkMessage`
applies the `next_by_subj` at-or-after rule and rejects a missing chunk or a
message on another subject. -/
private partial def readChunkInfos (client : Client) (chunkSubject : String)
    (lastSeq : Option UInt64) (acc : Array ChunkInfo) :
    Nat → IO (Except Error (Array ChunkInfo))
  | 0 => pure (.ok acc)
  | remaining + 1 => do
    match ← readChunkMessage client chunkSubject lastSeq with
    | .error error => pure (.error error)
    | .ok stored =>
      let info : ChunkInfo :=
        { index := acc.size
          seq := stored.seq.toNat
          subject := stored.subject
          size := stored.data.size
          digest := chunkDigest stored.data }
      readChunkInfos client chunkSubject (some stored.seq) (acc.push info) remaining

/-- Read the object named `name`'s latest metadata document and its stored
chunk listing.

The latest metadata document is returned as stored, without following links:
a link or deletion tombstone keeps its recorded metadata and normally has no
chunks, so no chunk is read for it.  For an object whose metadata records
`chunks` chunks, exactly that many chunk messages are read on the metadata's
chunk subject in stream sequence order, each recorded with its index, stream
sequence, subject, byte size and per-chunk digest.  The listing is then checked
against the metadata by `validateChunkInfo`: a missing chunk is
[`Error.missingChunk`], a message on another subject is
[`Error.unexpectedChunkSubject`], and a listing that does not match the
metadata's chunk count, subject, sequences or size layout is
[`Error.malformed`] under `STREAM.MSG.GET`.  No metadata at all is
[`Error.missingObject`] naming `name`. -/
def info (client : Client) (name : String) :
    IO (Except Error ObjectInfo) := do
  match ← readLatestDocument client (metaSubjectFor client.bucket name) with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some document) =>
    let objectMeta := document.objectMeta
    match ← readChunkInfos client objectMeta.chunkSubject none #[]
        objectMeta.chunks with
    | .error error => return .error error
    | .ok chunks =>
      match validateChunkInfo document chunks with
      | .error message => return .error (.malformed "STREAM.MSG.GET" message)
      | .ok () => return .ok { document := document, chunks := chunks }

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
        Api.Stream.StreamInfoRequest)) client.apiPrefix with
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
Deletion tombstones are skipped, so a deleted object is not named.  A link is
listed by its own metadata: the record names the link but carries neither the
link target nor the user metadata map, because the core record has no field for
them; [`metadata`] reads those for a name that needs them.  The order of the
returned records is whatever the paged subjects and their metadata yield, and
is not part of this function's contract. -/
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
        match Api.Stream.StreamSubject.purge? (streamName client.bucket)
            client.apiPrefix with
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

/-! ## Links -/

/-- Publish one link document under the link's own name and return it.

The document stores no chunks: its `nuid` starts a chunk-group identifier that
nothing is written to, its `size` and `chunks` are zero and its `digest` is
empty, and the link target travels in `options.link`.  The publication waits
for the stream's acknowledgement, so a refused publication is [`Error.api`].
-/
private def publishLink (client : Client) (name : String) (link : Meta.Link) :
    IO (Except Error Meta.Document) := do
  let nuid ← freshNuid client
  let document : Meta.Document :=
    { objectMeta :=
        { name := name
          bucket := client.bucket
          nuid := nuid
          size := 0
          chunks := 0
          digest := "" }
      link := some link }
  match ← publishAcked client "metadata publish"
      (metaSubjectFor client.bucket name)
      (Meta.Document.toJson document).compress.toUTF8 (some rollupBlock) with
  | .error error => return .error error
  | .ok () => return .ok document

/-- Create an object link named `name` that points at `targetName` in
`targetBucket`.

The link is one metadata document whose `options.link` carries the target
bucket and object, so a reader learns the target from the link's metadata
without reading any object's bytes.  A link records the target as given; this
call does not read the target, so a caller that needs the target to exist
confirms it with [`metadata`] first, and a link to a name that is later deleted
is left dangling.  A target bucket that is not one subject token is
[`Error.invalidInput`], because every bucket name is one token.

The publication on `$O.<bucket>.M.<name>` waits for the stream's
acknowledgement, so a refusal is [`Error.api`] and the returned document is the
one the stream stored. -/
def link (client : Client) (name : String) (targetBucket : String)
    (targetName : String) : IO (Except Error Meta.Document) := do
  if name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  else if targetName.isEmpty then
    return .error (.invalidInput "an object link needs a target object name")
  else if !isToken targetBucket then
    return .error (.invalidInput
      s!"{reprStr targetBucket} is not a valid target bucket name: a bucket \
        name is a single nonempty subject token")
  else
    publishLink client name { bucket := targetBucket, name := some targetName }

/-- Create a bucket link named `name` that points at the whole `targetBucket`.

A bucket link is the same document as an object link with an empty target name,
so its `options.link` carries only the target bucket and the wire omits the
`name` member.  A content read on a bucket link returns no bytes; a reader
learns the target bucket from the link's metadata and opens that bucket itself.
The target bucket must be one subject token, or the call is
[`Error.invalidInput`]. -/
def bucketLink (client : Client) (name : String) (targetBucket : String) :
    IO (Except Error Meta.Document) := do
  if name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  else if !isToken targetBucket then
    return .error (.invalidInput
      s!"{reprStr targetBucket} is not a valid target bucket name: a bucket \
        name is a single nonempty subject token")
  else
    publishLink client name { bucket := targetBucket }

/-! ## Metadata update -/

/-- Update an object's description and user metadata without rewriting its
chunks.

The latest metadata document is read, and every member this call does not
change survives exactly as stored: `nuid`, `size`, `chunks`, `digest`, `mtime`,
a link's `options` and members this model does not carry.  A provided
`description` replaces the stored one, and the empty string clears it; a
provided `userMetadata` replaces the stored `metadata` map, and the empty list
clears it; `none` leaves that field unchanged.  The updated document is
published on the object's metadata subject with `Nats-Rollup: sub`, so it
replaces the previous metadata and no chunk is published or rewritten.

No metadata is [`Error.missingObject`], a tombstone is
[`Error.deletedObject`], and a publication the stream refuses — including one
to a sealed bucket — is [`Error.api`] naming `metadata publish`.  The returned
document is the one this call published. -/
def update (client : Client) (name : String)
    (description : Option String := none)
    (userMetadata : Option (List (String × String)) := none) :
    IO (Except Error Meta.Document) := do
  if name.isEmpty then
    return .error (.invalidInput "an object name must be nonempty")
  let metaSubject := metaSubjectFor client.bucket name
  match ← readLatestStored client metaSubject with
  | .error error => return .error error
  | .ok none => return .error (.missingObject name)
  | .ok (some stored) =>
    match documentWithMembersOf "STREAM.MSG.GET" stored.data with
    | .error error => return .error error
    | .ok (members, document) =>
      if document.objectMeta.deleted then
        return .error (.deletedObject name)
      else
        let members :=
          match description with
          | none => members
          | some description =>
            if description.isEmpty then members.erase "description"
            else members.insert "description" (Json.str description)
        let members :=
          match userMetadata with
          | none => members
          | some entries =>
            if entries.isEmpty then members.erase "metadata"
            else
              members.insert "metadata"
                (Json.mkObj (entries.map fun entry =>
                  (entry.1, Json.str entry.2)))
        let payload := (Json.obj members).compress.toUTF8
        match ← publishAcked client "metadata publish" metaSubject payload
            (some rollupBlock) with
        | .error error => return .error error
        | .ok () =>
          match documentOf "metadata publish" payload with
          | .error error => return .error error
          | .ok updated => return .ok updated

/-! ## Watch -/

/-- The pull consumer a watch starts: a named ephemeral consumer of the bucket's
metadata subject that starts with new metadata, replays instantly and
acknowledges nothing.

The consumer is a pull consumer because `deliver_subject` is absent; the name is
the caller's, and `deliver_policy: new` makes the watch a feed of the metadata
published after it starts rather than a replay of what is already stored. -/
private def watchConsumerConfig (consumer filterSubject : String) :
    ConsumerConfig :=
  { name := some consumer
    durable_name := none
    ack_policy := .none
    deliver_policy := .new
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some filterSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- A fetch status in words, with its exact description bytes.

The description is the server's own status line, rendered as text when it is
printable and as hex otherwise, so a caller reads what the server sent. -/
private def watchStatusText : Fetch.Status → String
  | .noMessages description =>
    s!"404 {Nats.Wire.render description.toByteArray}"
  | .requestTimeout description =>
    s!"408 {Nats.Wire.render description.toByteArray}"
  | .consumerDeleted description =>
    s!"409 {Nats.Wire.render description.toByteArray}"
  | .idleHeartbeat description =>
    s!"100 {Nats.Wire.render description.toByteArray}"
  | .unknown code description =>
    s!"{code} {Nats.Wire.render description.toByteArray}"

/-- Classify one bounded pull's batch as at most one entry, no entry, or a
typed failure.

A one-message pull accepts at most one message: more than one is malformed, and
so is a delivery accompanied by a terminal status.  With no message, a 404 (no
message available) and a 408 (the request's wait expired) both mean no metadata
was available within this bounded pull, so they are `none`; a 409 is the
consumer's deletion and every other status is its own typed failure rather than
a fabricated absence.  A batch with neither a message nor a terminal status is
malformed too, because the transport's deadline elapsed with nothing to report.
One message alone is decoded as object metadata and classified by its `deleted`
member. -/
private def classifyWatchBatch (batch : Fetch.Batch) :
    Except Error (Option Watch.Entry) :=
  match batch.messages with
  | [] =>
    match batch.status with
    | none =>
      .error (.malformed "watch pull"
        "a bounded pull returned neither a delivery nor a terminal status")
    | some (.noMessages _) => .ok none
    | some (.requestTimeout _) => .ok none
    | some (.consumerDeleted _) => .error .watchConsumerDeleted
    | some status => .error (.watchStatus (watchStatusText status))
  | [message] =>
    match batch.status with
    | some _ =>
      .error (.malformed "watch pull"
        "a bounded pull returned a delivery and a terminal status")
    | none =>
      match documentOf "watch pull" message.payload.toByteArray with
      | .error error => .error error
      | .ok document => .ok (some (Watch.Entry.ofMeta document.objectMeta))
  | messages =>
    .error (.malformed "watch pull"
      s!"a single-message pull returned {messages.length} messages, at most \
        one is accepted")

/-- Start watching the bucket's metadata subject `$O.<bucket>.M.>` from the
watch's creation.

The exchange is one `CONSUMER.CREATE` for the caller's named ephemeral pull
consumer: it filters `$O.<bucket>.M.>` and starts with `deliver_policy: new`,
replays instantly and acknowledges nothing, so it delivers the metadata
published after the watch exists and does not replay what is already stored.
The returned `Watch.Handle` carries the stream and consumer the subsequent
`watchNext` and `stopWatch` calls use.

The watch is a per-name latest-state feed, not a history.  Metadata is
published with `Nats-Rollup: sub`, so a later write replaces the stored message
for the same metadata subject; a caller that reads between writes sees each
name's latest state at the time of the read. -/
def watch (client : Client) (consumer : String) :
    IO (Except Error Watch.Handle) := do
  let stream := streamName client.bucket
  match Api.Consumer.CreateRequest.make? stream consumer stream
      (watchConsumerConfig consumer (metaSubjectFilter client.bucket))
      client.apiPrefix with
  | .error message => return .error (.invalidInput message)
  | .ok request =>
    let body := Api.Consumer.CreateRequest.body request
    match ← requestJson client "CONSUMER.CREATE" request.subject body with
    | .error error => return .error error
    | .ok message =>
      match responseJson "CONSUMER.CREATE" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Consumer.CreateResult.ofJson? json with
        | .error message => return .error (.malformed "CONSUMER.CREATE" message)
        | .ok (.error apiError) =>
          return .error (.api "CONSUMER.CREATE" apiError)
        | .ok (.ok _) => return .ok { stream, consumer }

/-- Pull at most one metadata change from a watch, without waiting.

The pull is one `CONSUMER.MSG.NEXT` batch request with `batch: 1` and
`no_wait: true`, performed by the broker seam's `pullBatch` and bounded by the
client's deadline.  A 404 or 408 means no metadata was available within the
pull, so it is `none`; a 409 is [`Error.watchConsumerDeleted`] and any other
status is [`Error.watchStatus`].  One delivery is decoded as object metadata and
classified as a put or a delete from its `deleted` member; more than one
message, or a delivery accompanying a terminal status, is malformed.

The entry carries no stream sequence: this layer reads no acknowledgement
subject, so it promises neither sequence order nor a sequence field. -/
def watchNext (client : Client) (handle : Watch.Handle) :
    IO (Except Error (Option Watch.Entry)) := do
  if client.timeoutMs == 0 then
    return .error (.invalidInput
      "a watch needs a positive broker deadline: 0 cannot bound a pull")
  match ← client.broker.pullBatch handle.stream handle.consumer
      { batch := 1, no_wait := true } client.timeoutMs with
  | .error message => return .error (.broker "watch pull" message)
  | .ok batch => return classifyWatchBatch batch

/-- Stop a watch by deleting its consumer.

The exchange is one `CONSUMER.DELETE`; the watch is stopped only when the
response says `success: true`.  A response saying it did not delete is
[`Error.consumerNotDeleted`], and a refusal keeps the whole `ApiError`, so a
consumer that remains is never reported as stopped. -/
def stopWatch (client : Client) (handle : Watch.Handle) :
    IO (Except Error Unit) := do
  match Api.Consumer.DeleteRequest.make? handle.stream handle.consumer
      client.apiPrefix with
  | .error message => return .error (.invalidInput message)
  | .ok request =>
    let body := Api.Consumer.DeleteRequest.body request
    match ← requestJson client "CONSUMER.DELETE" request.subject body with
    | .error error => return .error error
    | .ok message =>
      match responseJson "CONSUMER.DELETE" message with
      | .error error => return .error error
      | .ok json =>
        match Api.Consumer.DeleteResult.ofJson? json with
        | .error message => return .error (.malformed "CONSUMER.DELETE" message)
        | .ok (.error apiError) =>
          return .error (.api "CONSUMER.DELETE" apiError)
        | .ok (.ok response) =>
          if response.success then
            return .ok ()
          else
            return .error (.consumerNotDeleted handle.consumer)

end Client

end Object
end JetStream
end Nats
