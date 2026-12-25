/-
  KV13: a bucket purge returns the observed stored-message count, erases delete
  and key-purge markers while keeping the stream configuration and consumers,
  reads keys and history as empty and deleted keys as no-message, and a later
  put succeeds with a new sequence.

  The live scenario runs on one connection through the example's public client
  and reads the stream's raw configuration through separate direct LeanIn
  `STREAM.INFO` exchanges.  It creates `KV13B` with history 4 and file storage,
  writes `alpha` twice, `beta` once, `gone` once then deletes it, and
  `purgedKey` once then purges it, binding every acknowledgement and their
  strict write order.  Both tombstone kinds are therefore stored: `gone` holds
  a put plus a `DEL` marker (2 messages) and `purgedKey` holds only its `PURGE`
  marker after the rollup (1 message), so the bucket holds 6 stored messages.
  It creates the active bucket watch `KV13WATCH`, reads `Client.bucketInfo`,
  captures the raw config, and reads the pre-purge affirmative controls: the
  live keys are `alpha` and `beta`, `history alpha` holds both puts, `get
  alpha` returns the second put's value, and `get gone` / `get purgedKey`
  return `Missing.deleted` with their own marker sequences and empty payloads.
  It then calls `Client.purgeBucket` and binds the returned count to the
  stored-message count observed immediately before the purge.  The post-purge
  info (read while the watch still exists) has the same config, zero messages,
  an empty per-subject breakdown and the same consumer count of 1; the raw
  config is structurally equal to the pre-purge snapshot with
  `allow_rollup_hdrs` still true; and `stopWatch` confirms the consumer
  survived the purge.  Post-purge `keys` and `history alpha` are empty, and
  `get` for `alpha`, `gone` and `purgedKey` all return `Missing.noMessage` with
  `(404, 10037)` rather than `Missing.deleted`.  A later put on `alpha`
  returns a new sequence past the pre-purge writes and reads back byte-for-byte.

  Deterministic `Client.Host String` fakes cover what the live broker cannot:
  a capturing host with `timeoutMs := 1234` binds the single success exchange's
  exact subject, deadline, header absence and filter body to the returned
  count; scripted hosts pin `success: false` as `notPurged`, the error envelope
  as `apiError`, and non-JSON or a wrong type as `malformed`, each with one
  exchange; a timeout host and a transport host pin `request` and `transport`;
  and a counting host checks that two invalid bucket names are refused as
  `invalidRequest` naming the stream name with zero exchanges.

  The driver parses the typed constructors and compares structured fields; it
  never searches printed text for tokens.  A failed relation prints one `FAIL`
  line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Lean
open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV13Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a bucket purge returns the observed stored-message count, erases delete and key-purge markers while keeping the stream configuration and consumers, reads keys and history as empty and deleted keys as no-message, and a later put succeeds with a new sequence"

/-- The bucket this scenario creates and purges. -/
private def bucketName : String := "KV13B"

/-- The key written twice before the purge. -/
private def alphaKey : String := "alpha"

/-- The key written once before the purge. -/
private def betaKey : String := "beta"

/-- The key written once then deleted, leaving a put and a `DEL` marker. -/
private def goneKey : String := "gone"

/-- The key written once then key-purged, leaving only its `PURGE` marker. -/
private def purgedKeyName : String := "purgedKey"

/-- The active bucket watch consumer name. -/
private def watchConsumer : String := "KV13WATCH"

/-- The pre-purge keys enumeration consumer name. -/
private def keysConsumerPre : String := "KV13KEYS0"

/-- The pre-purge history consumer name for `alpha`. -/
private def historyConsumerPre : String := "KV13HIST0"

/-- The post-purge keys enumeration consumer name. -/
private def keysConsumerPost : String := "KV13KEYS1"

/-- The post-purge history consumer name for `alpha`. -/
private def historyConsumerPost : String := "KV13HIST1"

/-- The watch's start sequence: the fresh stream's first message. -/
private def watchStart : Nat := 1

/-- The bytes of `alpha`'s first put. -/
private def alphaFirstPayload : ByteArray := "KV13 alpha first bytes".toUTF8

/-- The bytes of `alpha`'s second put. -/
private def alphaSecondPayload : ByteArray := "KV13 alpha second bytes".toUTF8

/-- The bytes of `beta`'s put. -/
private def betaPayload : ByteArray := "KV13 beta bytes".toUTF8

/-- The bytes of `gone`'s put. -/
private def gonePayload : ByteArray := "KV13 gone bytes".toUTF8

/-- The bytes of `purgedKey`'s put. -/
private def purgedKeyPayload : ByteArray := "KV13 purged key bytes".toUTF8

/-- The bytes of the post-purge put on `alpha`. -/
private def alphaAfterPayload : ByteArray := "KV13 alpha after purge bytes".toUTF8

/-- The bucket configuration the scenario creates: history 4, no maximum age
and file storage, with `allowMsgTtl` omitted so its default `false` is used. -/
private def config : BucketConfig :=
  { name := bucketName, history := 4, maxAge := 0, storage := .file }

/-- The per-key stored-message counts expected before the purge: alpha 2,
beta 1, gone 2 (put + `DEL` marker) and purgedKey 1 (its `PURGE` marker). -/
private def expectedPreSubjectCounts : Array (String × Nat) :=
  #[(Key.subject bucketName alphaKey, 2),
    (Key.subject bucketName betaKey, 1),
    (Key.subject bucketName goneKey, 2),
    (Key.subject bucketName purgedKeyName, 1)]

/-- The live keys expected before the purge. -/
private def expectedPreKeys : List String := [alphaKey, betaKey]

/-- The transport error type the live driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The stream a bucket is stored in, from the bucket's name alone. -/
private def streamOf (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- Why a bucket-create produced no stream description, in words. -/
private def describeCreateError {τ : Type} [Repr τ] :
    Client.CreateError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a write produced no acknowledgement, in words. -/
private def describeMutationError {τ : Type} [Repr τ] :
    Client.MutationError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .conflict error => s!"conflict: {repr error}"

/-- Why a bucket-info exchange produced no stream description, in words. -/
private def describeBucketInfoError {τ : Type} [Repr τ] :
    Client.BucketInfoError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a bucket purge produced no purged count, in words. -/
private def describePurgeBucketError {τ : Type} [Repr τ] :
    Client.PurgeBucketError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notPurged purged message =>
    s!"not purged ({purged} messages reported): {message}"

/-- Why a consumer administration exchange produced no typed result, in
words. -/
private def describeConsumerError {τ : Type} [Repr τ] :
    Client.ConsumerError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why one bounded pull delivered no entry, in words. -/
private def describeNextError {τ : Type} [Repr τ] :
    Client.NextError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed delivery: {message}"
  | .consumerDeleted => "the consumer was deleted"
  | .unexpectedStatus status => s!"unexpected status: {repr status}"

/-- Why a keys enumeration produced no live key list, in words. -/
private def describeKeysError {τ : Type} [Repr τ] :
    Client.KeysError τ → String
  | .create error => s!"consumer create: {describeConsumerError error}"
  | .info error => s!"consumer info: {describeConsumerError error}"
  | .read error => s!"pull: {describeNextError error}"
  | .incomplete expected received =>
    s!"incomplete read: expected {expected} entries, received {received}"
  | .cleanup error => s!"cleanup: {describeConsumerError error}"

/-- Why a history read produced no revision list, in words. -/
private def describeHistoryError {τ : Type} [Repr τ] :
    Client.HistoryError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .create error => s!"consumer create: {describeConsumerError error}"
  | .info error => s!"consumer info: {describeConsumerError error}"
  | .read error => s!"pull: {describeNextError error}"
  | .incomplete expected received =>
    s!"incomplete read: expected {expected} entries, received {received}"
  | .cleanup error => s!"cleanup: {describeConsumerError error}"

/-- Why a key read produced no stored value, in words. -/
private def describeGetError {τ : Type} [Repr τ] :
    Client.GetError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .streamNotFound error => s!"stream not found: {repr error}"
  | .badRequest error => s!"bad request: {repr error}"
  | .apiError error => s!"API error: {repr error}"
  | .missing (.noMessage error) => s!"no message: {repr error}"
  | .missing (.deleted message) =>
    s!"the key's last message is a delete or purge marker at sequence \
       {message.seq.toNat}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `text` contains `needle`, naming both. -/
private def checkContains (label : String) (text needle : String) :
    ExceptT String IO Unit :=
  if text.contains needle then
    pure ()
  else
    throw s!"{label}: expected {repr text} to contain {repr needle}"

/-- Fail unless `lower < upper`, naming both. -/
private def checkLt (label : String) (lower upper : Nat) : ExceptT String IO Unit :=
  if lower < upper then
    pure ()
  else
    throw s!"{label}: expected {lower} < {upper}"

/-- The per-key subject counts as an unordered relation: the same number of
pairs, no expected pair absent, and no reported pair outside the expected set. -/
private def checkSubjectCounts (label : String)
    (expected observed : Array (String × Nat)) : ExceptT String IO Unit := do
  checkEq s!"{label}: the number of subject counts" expected.size observed.size
  let missing := expected.toList.filter (fun pair => !observed.toList.contains pair)
  if !missing.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             missing {repr missing}"
  let unexpected := observed.toList.filter (fun pair => !expected.toList.contains pair)
  if !unexpected.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             not expected {repr unexpected}"

/-- The live key names as an unordered set: the same length, no expected key
absent, and no reported key outside the expected set. -/
private def checkKeySet (label : String) (expected observed : List String) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the number of keys" expected.length observed.length
  let missing := expected.filter (fun key => !observed.contains key)
  if !missing.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             missing {repr missing}"
  let unexpected := observed.filter (fun key => !expected.contains key)
  if !unexpected.isEmpty then
    throw s!"{label}: expected {repr expected}, observed {repr observed}; \
             not expected {repr unexpected}"

/-- A stored message bound to its key's subject, its write acknowledgement's
sequence and its payload bytes. -/
private def checkStoredValue (label : String) (stored : Get.StoredMessage)
    (subject : String) (ack : Ack.PubAck) (payload : ByteArray) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the stored subject" subject stored.subject
  checkEq s!"{label}: the stored sequence" ack.seq stored.seq.toNat
  checkEq s!"{label}: the stored payload bytes" payload stored.data

/-- The message used for a fake request/reply answer. -/
private def replyMessage (subject : String) (payload : ByteArray) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString subject
    payload := Nats.Wire.viewOfBytes payload }

/-- A settled fake answer carrying the UTF-8 text `body` on `subject`. -/
private def replyText (subject body : String) : Nats.RequestResult :=
  .ok (replyMessage subject body.toUTF8)

/-- A settled fake answer carrying the compressed JSON `body` on `subject`. -/
private def reply (subject : String) (body : Json) : Nats.RequestResult :=
  .ok (replyMessage subject body.compress.toUTF8)

/-- Assert one JSON object member is a string equal to `expected`. -/
private def checkStrMember (label member : String) (json : Json)
    (expected : String) : ExceptT String IO Unit := do
  match json.getObjVal? member with
  | .error message =>
    throw s!"{label}: expected member {member} to be the string \
             {repr expected}, observed no such member ({message})"
  | .ok value =>
    match value with
    | Json.str observed =>
      checkEq s!"{label}: member {member}" expected observed
    | other =>
      throw s!"{label}: expected member {member} to be the string \
               {repr expected}, observed non-string {other.compress}"

/-- Fail unless `error` is the no-message outcome's server error `(404,
10037)`. -/
private def checkNoMessageError (label : String) (error : ApiError) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the error code" (404 : Int) error.code
  checkEq s!"{label}: the error err_code" (some (10037 : UInt16)) error.err_code

/-- The raw config's `allow_rollup_hdrs` member is present with exactly
`true`; an absent or non-boolean member fails. -/
private def checkRawAllowRollupHdrs (label : String) (config : Json) :
    ExceptT String IO Unit := do
  match config.getObjVal? "allow_rollup_hdrs" with
  | .ok (Json.bool true) => pure ()
  | .ok value =>
    throw s!"{label}: expected the raw allow_rollup_hdrs member to be the \
             boolean true, observed non-boolean {value.compress}"
  | .error message =>
    throw s!"{label}: expected the raw allow_rollup_hdrs member to be the \
             boolean true, observed no such member ({message})"

/-! ## Live helpers -/

/-- Create the bucket and return the server's stream-create response. -/
private def createBucket (client : KvClient) :
    ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Client.createBucket client config with
  | .ok response => pure response
  | .error error =>
    throw s!"creating the bucket: expected `.ok response`, observed \
             {describeCreateError error}"

/-- Check a write result's acknowledgement and its stream name, returning the
acknowledgement. -/
private def acceptMutation (label : String)
    (result : Except (Client.MutationError TransportError) Ack.PubAck) :
    ExceptT String IO Ack.PubAck := do
  match result with
  | .ok ack => do
      checkEq s!"{label}: the acknowledgement's stream"
        (streamOf bucketName) ack.stream
      pure ack
  | .error error =>
    throw s!"{label}: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- Create the bucket-target watch and check its handle binds the requested
stream, consumer, target and start sequence. -/
private def createWatch (client : KvClient) :
    ExceptT String IO Watch.Handle := do
  match ← Client.watch client bucketName watchConsumer Watch.Target.bucket
      watchStart with
  | .ok handle => do
      checkEq "the watch handle's stream" (streamOf bucketName) handle.stream
      checkEq "the watch handle's consumer" watchConsumer handle.consumer
      checkEq "the watch handle's target" Watch.Target.bucket handle.target
      checkEq "the watch handle's start sequence" watchStart handle.startSequence
      pure handle
  | .error error =>
    throw s!"creating the watch: expected `.ok handle`, observed \
             {describeConsumerError error}"

/-- Stop the watch and fail unless the consumer delete succeeded. -/
private def stopWatch (client : KvClient) (handle : Watch.Handle) :
    ExceptT String IO Unit := do
  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"stopping the watch: expected `.ok ()`, observed \
             {describeConsumerError error}"

/-- Read the latest stored value of `key`, failing with the typed reason. -/
private def getStored (client : KvClient) (key label : String) :
    ExceptT String IO Get.StoredMessage := do
  match ← Client.get client bucketName key with
  | .ok message => pure message
  | .error error =>
    throw s!"{label}: expected `.ok` with the stored message, observed \
             {describeGetError error}"

/-- Check that `key` reads as the server's no-message outcome `(404, 10037)`. -/
private def expectNoMessage (client : KvClient) (key label : String) :
    ExceptT String IO Unit := do
  match ← Client.get client bucketName key with
  | .ok message =>
    throw s!"{label}: expected `.error (.missing (.noMessage ...))`, observed \
             a stored value at sequence {message.seq.toNat}"
  | .error (.missing (.noMessage error)) =>
    checkNoMessageError label error
  | .error other =>
    throw s!"{label}: expected `.error (.missing (.noMessage ...))`, \
             observed {describeGetError other}"

/-- Check that `key` reads as `Missing.deleted` carrying its own marker's
sequence, subject and empty payload. -/
private def expectDeleted (client : KvClient) (key expectedSubject : String)
    (expectedSeq : Nat) (label : String) : ExceptT String IO Unit := do
  match ← Client.get client bucketName key with
  | .error (.missing (.deleted marker)) => do
      checkEq s!"{label}: the marker's sequence" expectedSeq marker.seq.toNat
      checkEq s!"{label}: the marker's subject" expectedSubject marker.subject
      checkEq s!"{label}: the marker's payload bytes"
        (ByteArray.empty : ByteArray) marker.data
  | .ok message =>
    throw s!"{label}: expected `.error (.missing (.deleted ...))`, observed \
             a stored value at sequence {message.seq.toNat}"
  | .error other =>
    throw s!"{label}: expected `.error (.missing (.deleted ...))`, observed \
             {describeGetError other}"

/-- Read the raw `config` object of `bucket`'s `STREAM.INFO` reply through a
direct LeanIn connection of its own, not through the KV client. -/
private def observeRawConfig (port : Nat) (bucket : String) :
    ExceptT String IO Json := do
  let streamName := streamOf bucket
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request
    | .error message =>
      throw s!"the raw STREAM.INFO request for {streamName}: {message}"
  let body := (Api.Stream.InfoRequest.body request).compress.toUTF8
  JetStreamKv.withClient port (fun tcp => do
      match ← TransportBridge.Client.request tcp request.subject body with
      | .error error =>
        return .error s!"the raw STREAM.INFO exchange for {streamName} failed: \
                         {repr error}"
      | .ok (.error error) =>
        return .error s!"the raw STREAM.INFO exchange for {streamName} settled \
                         without an answer: {repr error}"
      | .ok (.ok message) =>
        match String.fromUTF8? message.payload.toByteArray with
        | none =>
          return .error s!"the raw STREAM.INFO reply for {streamName} is not \
                           UTF-8 text: {message.payload.size} bytes"
        | some text =>
          match Lean.Json.parse text with
          | .error message =>
            return .error s!"the raw STREAM.INFO reply for {streamName} did not \
                             parse: {message}"
          | .ok json =>
            match json.getObjVal? "config" with
            | .error message =>
              return .error s!"the raw STREAM.INFO reply for {streamName} has \
                               no config: {message}"
            | .ok config => return .ok config)

/-- The live scenario: bucket creation, seven ordered writes leaving both
tombstone kinds, pre-purge controls, the bucket purge bound to the stored
count, post-purge stream/config/consumer preservation, empty keys/history and
no-message reads, and a later put with a new sequence. -/
private def exercise (client : KvClient) (port : Nat) : ExceptT String IO Unit := do
  -- 1. Bucket creation and write acknowledgements.
  let response ← createBucket client
  checkEq "the created bucket's stream name"
    (streamOf bucketName) response.config.name
  checkEq "the created bucket's config subjects"
    #[Key.subjectFilter bucketName] response.config.subjects
  checkEq "the created bucket's max_msgs_per_subject"
    (Int.ofNat 4) response.config.max_msgs_per_subject
  checkEq "the created bucket's max_age" (0 : Nat) response.config.max_age
  checkEq "the created bucket's storage" .file response.config.storage

  let alpha1Ack ← acceptMutation "the first put of alpha"
    (← Client.put client bucketName alphaKey alphaFirstPayload)
  let alpha2Ack ← acceptMutation "the second put of alpha"
    (← Client.put client bucketName alphaKey alphaSecondPayload)
  let betaAck ← acceptMutation "the put of beta"
    (← Client.put client bucketName betaKey betaPayload)
  let gonePutAck ← acceptMutation "the put of gone"
    (← Client.put client bucketName goneKey gonePayload)
  let goneDeleteAck ← acceptMutation "the delete of gone"
    (← Client.delete client bucketName goneKey)
  let purgedKeyPutAck ← acceptMutation "the put of purgedKey"
    (← Client.put client bucketName purgedKeyName purgedKeyPayload)
  let purgedKeyPurgeAck ← acceptMutation "the purge of purgedKey"
    (← Client.purge client bucketName purgedKeyName)
  checkLt "the alpha first and second acknowledgement order"
    alpha1Ack.seq alpha2Ack.seq
  checkLt "the alpha second and beta acknowledgement order"
    alpha2Ack.seq betaAck.seq
  checkLt "the beta and gone put acknowledgement order"
    betaAck.seq gonePutAck.seq
  checkLt "the gone put and delete acknowledgement order"
    gonePutAck.seq goneDeleteAck.seq
  checkLt "the gone delete and purgedKey put acknowledgement order"
    goneDeleteAck.seq purgedKeyPutAck.seq
  checkLt "the purgedKey put and purge acknowledgement order"
    purgedKeyPutAck.seq purgedKeyPurgeAck.seq

  -- 2. Pre-purge affirmative controls: tombstones stored, info and detectors
  -- working.
  let watchHandle ← createWatch client
  match ← Client.bucketInfo client bucketName with
  | .error error =>
    throw s!"the pre-purge bucket info: expected `.ok info`, observed \
             {describeBucketInfoError error}"
  | .ok preInfo => do
      checkEq "the pre-purge bucket's stream name"
        (streamOf bucketName) preInfo.stream.config.name
      checkEq "the pre-purge bucket's config subjects"
        #[Key.subjectFilter bucketName] preInfo.stream.config.subjects
      checkEq "the pre-purge bucket's max_msgs_per_subject"
        (Int.ofNat 4) preInfo.stream.config.max_msgs_per_subject
      checkEq "the pre-purge bucket's max_age"
        (0 : Nat) preInfo.stream.config.max_age
      checkEq "the pre-purge bucket's storage" .file preInfo.stream.config.storage
      checkEq "the pre-purge bucket's message count"
        (6 : Nat) preInfo.stream.state.messages
      checkLt "the pre-purge stored message count is positive"
        0 preInfo.stream.state.messages
      checkEq "the pre-purge bucket's last sequence"
        purgedKeyPurgeAck.seq preInfo.stream.state.last_seq
      checkEq "the pre-purge bucket's consumer count"
        (1 : Nat) preInfo.stream.state.consumer_count
      checkSubjectCounts "the pre-purge bucket's subject counts"
        expectedPreSubjectCounts preInfo.subjects
      let rawBefore ← observeRawConfig port bucketName
      checkRawAllowRollupHdrs "the pre-purge raw config" rawBefore
      match ← Client.keys client bucketName keysConsumerPre with
      | .error error =>
        throw s!"the pre-purge live keys: expected `.ok ...`, observed \
                 {describeKeysError error}"
      | .ok preKeys =>
        checkKeySet "the pre-purge live keys" expectedPreKeys preKeys
      match ← Client.history client bucketName alphaKey historyConsumerPre with
      | .error error =>
        throw s!"the pre-purge history of alpha: expected `.ok ...`, observed \
                 {describeHistoryError error}"
      | .ok [first, second] => do
          checkEq "the pre-purge history of alpha: the first entry's stream \
                   sequence" alpha1Ack.seq first.streamSeq
          checkEq "the pre-purge history of alpha: the first entry's subject"
            (Key.subject bucketName alphaKey) first.subject
          checkEq "the pre-purge history of alpha: the first entry's payload"
            alphaFirstPayload first.payload
          checkEq "the pre-purge history of alpha: the first entry's kind"
            Watch.Kind.put first.kind
          checkEq "the pre-purge history of alpha: the second entry's stream \
                   sequence" alpha2Ack.seq second.streamSeq
          checkEq "the pre-purge history of alpha: the second entry's subject"
            (Key.subject bucketName alphaKey) second.subject
          checkEq "the pre-purge history of alpha: the second entry's payload"
            alphaSecondPayload second.payload
          checkEq "the pre-purge history of alpha: the second entry's kind"
            Watch.Kind.put second.kind
      | .ok entries =>
        throw s!"the pre-purge history of alpha: expected 2 entries, observed \
                 {entries.length} entries: {repr entries}"
      let alphaStored ← getStored client alphaKey "the pre-purge read of alpha"
      checkStoredValue "the pre-purge read of alpha" alphaStored
        (Key.subject bucketName alphaKey) alpha2Ack alphaSecondPayload
      expectDeleted client goneKey (Key.subject bucketName goneKey)
        goneDeleteAck.seq "the pre-purge read of gone"
      expectDeleted client purgedKeyName
        (Key.subject bucketName purgedKeyName) purgedKeyPurgeAck.seq
        "the pre-purge read of purgedKey"

      -- 3. Bucket purge returns the observed stored-message count.
      match ← Client.purgeBucket client bucketName with
      | .error error =>
        throw s!"the bucket purge: expected `.ok purged`, observed \
                 {describePurgeBucketError error}"
      | .ok purged => do
          checkEq "the bucket purge's returned count"
            preInfo.stream.state.messages purged
          checkLt "the bucket purge's returned count is positive" 0 purged

          -- 4. Post-purge stream, configuration and consumer preservation.
          match ← Client.bucketInfo client bucketName with
          | .error error =>
            throw s!"the post-purge bucket info: expected `.ok info`, \
                     observed {describeBucketInfoError error}"
          | .ok postInfo => do
              checkEq "the post-purge bucket's stream config"
                preInfo.stream.config postInfo.stream.config
              checkEq "the post-purge bucket's stream name"
                (streamOf bucketName) postInfo.stream.config.name
              checkEq "the post-purge bucket's config subjects"
                #[Key.subjectFilter bucketName] postInfo.stream.config.subjects
              checkEq "the post-purge bucket's max_msgs_per_subject"
                (Int.ofNat 4) postInfo.stream.config.max_msgs_per_subject
              checkEq "the post-purge bucket's max_age"
                (0 : Nat) postInfo.stream.config.max_age
              checkEq "the post-purge bucket's storage"
                .file postInfo.stream.config.storage
              checkEq "the post-purge bucket's message count"
                (0 : Nat) postInfo.stream.state.messages
              checkEq "the post-purge bucket's subject counts"
                (#[] : Array (String × Nat)) postInfo.subjects
              checkEq "the post-purge bucket's consumer count"
                preInfo.stream.state.consumer_count
                postInfo.stream.state.consumer_count
              checkEq "the post-purge bucket's consumer count is one"
                (1 : Nat) postInfo.stream.state.consumer_count
              let rawAfter ← observeRawConfig port bucketName
              if rawBefore != rawAfter then
                throw s!"the raw config after the purge expected \
                         {rawBefore.compress}, observed {rawAfter.compress}"
              checkRawAllowRollupHdrs "the post-purge raw config" rawAfter
              stopWatch client watchHandle

              -- 5. Post-purge reads: empty keys/history and Missing.noMessage.
              match ← Client.keys client bucketName keysConsumerPost with
              | .error error =>
                throw s!"the post-purge live keys: expected `.ok []`, \
                         observed {describeKeysError error}"
              | .ok postKeys =>
                checkEq "the post-purge live keys"
                  ([] : List String) postKeys
              match ← Client.history client bucketName alphaKey
                  historyConsumerPost with
              | .error error =>
                throw s!"the post-purge history of alpha: expected `.ok []`, \
                         observed {describeHistoryError error}"
              | .ok postHistory =>
                checkEq "the post-purge history of alpha"
                  ([] : List Watch.Entry) postHistory
              expectNoMessage client alphaKey
                "the post-purge read of alpha"
              expectNoMessage client goneKey
                "the post-purge read of gone"
              expectNoMessage client purgedKeyName
                "the post-purge read of purgedKey"

              -- 6. A later put works with a new sequence.
              let afterAck ← acceptMutation "the post-purge put of alpha"
                (← Client.put client bucketName alphaKey alphaAfterPayload)
              checkLt "the post-purge put follows the pre-purge key purge"
                purgedKeyPurgeAck.seq afterAck.seq
              let afterStored ← getStored client alphaKey
                "the post-purge read of alpha"
              checkStoredValue "the post-purge read of alpha" afterStored
                (Key.subject bucketName alphaKey) afterAck alphaAfterPayload

/-! ## Fake hosts for the deterministic branches -/

/-- A host that counts every exchange and fails it deterministically. -/
private def countingHost (requests : IO.Ref Nat) : Client.Host String :=
  { request := fun _ => do
      requests.modify (fun n => n + 1)
      return .error "unexpected request"
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- A host that records each exchange and answers it with `body` on the
exchange's subject. -/
private def scriptedHost (body : String) :
    IO (Client String × IO.Ref (List Client.Exchange)) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let host : Client.Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        return .ok (replyText exchange.subject body)
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure ({ host := host }, exchanges)

/-- The success exchange carries the exact subject, filter body, deadline and
no headers, and returns the server's purged count. -/
private def checkSuccessExchange : ExceptT String IO Unit := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let successBody : Json := Json.mkObj
    [ ("type", Json.str "io.nats.jetstream.api.v1.stream_purge_response"),
      ("success", Lean.toJson true),
      ("purged", Lean.toJson (4 : Nat)) ]
  let host : Client.Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        return .ok (reply exchange.subject successBody)
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  let client : Client String := { host := host, timeoutMs := 1234 }
  match ← Client.purgeBucket client "orders" with
  | .ok purged => checkEq "the fake success purge's count" (4 : Nat) purged
  | .error error =>
    throw s!"the fake success purge: expected `.ok 4`, observed \
             {describePurgeBucketError error}"
  let recorded ← exchanges.get
  match recorded with
  | [exchange] => do
      checkEq "the fake success purge: the exchange subject"
        "$JS.API.STREAM.PURGE.KV_orders" exchange.subject
      checkEq "the fake success purge: the exchange deadline"
        (1234 : Nat) exchange.timeoutMs
      checkEq "the fake success purge: the exchange headers"
        (none : Option Nats.Headers.HeaderBlock) exchange.headers
      let payloadText := String.fromUTF8? exchange.payload
      checkEq "the fake success purge: the exchange payload text"
        (some "{\"filter\":\"$KV.orders.>\"}") payloadText
      let text ←
        match payloadText with
        | none => throw "the fake success purge: the exchange payload is not UTF-8 text"
        | some text => pure text
      let json ←
        match Lean.Json.parse text with
        | .error message =>
          throw s!"the fake success purge: the exchange payload did not \
                   parse: {message}"
        | .ok json => pure json
      checkStrMember "the fake success purge payload" "filter" json
        "$KV.orders.>"
  | other =>
    throw s!"the fake success purge: expected exactly 1 exchange, observed \
             {other.length}"

/-- A scripted single-reply host pins the typed outcome and exactly one
exchange. -/
private def checkScriptedOutcome (label body : String)
    (expect : Except (Client.PurgeBucketError String) Nat → ExceptT String IO Unit) :
    ExceptT String IO Unit := do
  let (client, exchanges) ← scriptedHost body
  let result ← Client.purgeBucket client "orders"
  expect result
  let recorded ← exchanges.get
  match recorded with
  | [_] => pure ()
  | other =>
    throw s!"{label}: expected exactly 1 exchange, observed {other.length}"

/-- The `notPurged`, `apiError` and `malformed` outcomes stay distinct typed
outcomes. -/
private def checkTypedOutcomes : ExceptT String IO Unit := do
  let successFalse :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_purge_response\"," ++
    "\"success\":false,\"purged\":2}"
  checkScriptedOutcome "the fake success:false purge" successFalse fun result => do
    match result with
    | .error (.notPurged purged message) => do
        checkEq "the fake success:false purge: the reported count"
          (2 : Nat) purged
        checkContains "the fake success:false purge: the message"
          message "success false"
    | .ok purged =>
      throw s!"the fake success:false purge: expected `.error (.notPurged 2 \
               ...)`, observed `.ok {purged}`"
    | .error other =>
      throw s!"the fake success:false purge: expected `.error (.notPurged 2 \
               ...)`, observed {describePurgeBucketError other}"
  let errorEnvelope :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_purge_response\"," ++
    "\"error\":{\"code\":404,\"err_code\":10059," ++
    "\"description\":\"stream not found\"}}"
  checkScriptedOutcome "the fake error-envelope purge" errorEnvelope fun result => do
    match result with
    | .error (.apiError error) => do
        checkEq "the fake error-envelope purge: the error code"
          (404 : Int) error.code
        checkEq "the fake error-envelope purge: the error err_code"
          (some (10059 : UInt16)) error.err_code
        checkEq "the fake error-envelope purge: the error description"
          (some "stream not found") error.description
    | .ok purged =>
      throw s!"the fake error-envelope purge: expected `.error (.apiError \
               ...)`, observed `.ok {purged}`"
    | .error other =>
      throw s!"the fake error-envelope purge: expected `.error (.apiError \
               ...)`, observed {describePurgeBucketError other}"
  checkScriptedOutcome "the fake non-JSON purge" "not json" fun result => do
    match result with
    | .error (.malformed _) => pure ()
    | .ok purged =>
      throw s!"the fake non-JSON purge: expected `.error (.malformed ...)`, \
               observed `.ok {purged}`"
    | .error other =>
      throw s!"the fake non-JSON purge: expected `.error (.malformed ...)`, \
               observed {describePurgeBucketError other}"
  let wrongType :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\"," ++
    "\"success\":true,\"purged\":1}"
  checkScriptedOutcome "the fake wrong-type purge" wrongType fun result => do
    match result with
    | .error (.malformed _) => pure ()
    | .ok purged =>
      throw s!"the fake wrong-type purge: expected `.error (.malformed ...)`, \
               observed `.ok {purged}`"
    | .error other =>
      throw s!"the fake wrong-type purge: expected `.error (.malformed ...)`, \
               observed {describePurgeBucketError other}"

/-- `request`, `transport` and invalid bucket names before any exchange. -/
private def checkRequestTransportAndRefusals : ExceptT String IO Unit := do
  let timeoutExchanges ← IO.mkRef ([] : List Client.Exchange)
  let timeoutHost : Client.Host String :=
    { request := fun exchange => do
        timeoutExchanges.modify (fun recorded => recorded ++ [exchange])
        let result : Nats.RequestResult := .error .timeout
        return .ok result
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  let timeoutClient : Client String := { host := timeoutHost }
  match ← Client.purgeBucket timeoutClient "orders" with
  | .error (.request .timeout) => pure ()
  | .ok purged =>
    throw s!"the fake timeout purge: expected `.error (.request .timeout)`, \
             observed `.ok {purged}`"
  | .error other =>
    throw s!"the fake timeout purge: expected `.error (.request .timeout)`, \
             observed {describePurgeBucketError other}"
  let timeoutRecorded ← timeoutExchanges.get
  match timeoutRecorded with
  | [_] => pure ()
  | other =>
    throw s!"the fake timeout purge: expected exactly 1 exchange, observed \
             {other.length}"

  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportHost : Client.Host String :=
    { request := fun exchange => do
        transportExchanges.modify (fun recorded => recorded ++ [exchange])
        return .error "socket closed"
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  let transportClient : Client String := { host := transportHost }
  match ← Client.purgeBucket transportClient "orders" with
  | .error (.transport "socket closed") => pure ()
  | .ok purged =>
    throw s!"the fake transport purge: expected `.error (.transport \"socket \
             closed\")`, observed `.ok {purged}`"
  | .error other =>
    throw s!"the fake transport purge: expected `.error (.transport \"socket \
             closed\")`, observed {describePurgeBucketError other}"
  let transportRecorded ← transportExchanges.get
  match transportRecorded with
  | [_] => pure ()
  | other =>
    throw s!"the fake transport purge: expected exactly 1 exchange, \
             observed {other.length}"

  let requests ← IO.mkRef 0
  let client : Client String := { host := countingHost requests }
  match ← Client.purgeBucket client "bad.bucket" with
  | .error (.invalidRequest message) =>
    checkContains "the invalid bucket name bad.bucket: the refusal message"
      message "stream name"
  | .ok purged =>
    throw s!"the invalid bucket name bad.bucket: expected `.error \
             (.invalidRequest ...)`, observed `.ok {purged}`"
  | .error other =>
    throw s!"the invalid bucket name bad.bucket: expected `.error \
             (.invalidRequest ...)`, observed {describePurgeBucketError other}"
  match ← Client.purgeBucket client "bad bucket" with
  | .error (.invalidRequest message) =>
    checkContains "the invalid bucket name bad bucket: the refusal message"
      message "stream name"
  | .ok purged =>
    throw s!"the invalid bucket name bad bucket: expected `.error \
             (.invalidRequest ...)`, observed `.ok {purged}`"
  | .error other =>
    throw s!"the invalid bucket name bad bucket: expected `.error \
             (.invalidRequest ...)`, observed {describePurgeBucketError other}"
  let count ← requests.get
  checkEq "the number of host exchanges for the two invalid bucket names"
    (0 : Nat) count

/-! ## The live scenario and entry point -/

/-- Run the live scenario on the port's broker.  `withClient`'s result is the
`ExceptT` action itself, so the bind propagates its typed failure and yields
`Unit` on success. -/
private def runLive (port : Nat) : ExceptT String IO Unit := do
  let _ ← JetStreamKv.withClient port (fun tcp =>
    exercise (JetStreamKv.client tcp) port)

/-- The live scenario first, then the deterministic fake-host branches. -/
private def scenario (port : Nat) : ExceptT String IO Unit := do
  runLive port
  checkSuccessExchange
  checkTypedOutcomes
  checkRequestTransportAndRefusals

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

end JetStreamKvKV13Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV13Contract.run args)
