/-
  KV11: a per-entry TTL key is readable immediately and expires to a no-message
  read while a no-TTL control key survives, a non-TTL bucket refuses the TTL
  publish, and a sub-second TTL is refused before any exchange.

  The live scenario runs on one connection through the example's public client
  and reads each bucket's raw stream configuration, including `allow_msg_ttl`,
  through separate direct LeanIn `STREAM.INFO` exchanges.  It creates a fresh
  TTL-enabled bucket `KV11B` and a fresh default bucket `KV11N`, and binds each
  bucket's requested stream name, subject filter and raw `allow_msg_ttl` to the
  permission the server actually holds.  On `KV11N` it puts a headerless
  `plain` value and reads it back byte-for-byte, then puts `refused` with a
  one-second TTL and observes the server's `(400, 10166)` refusal and the
  following no-message read.  On `KV11B` it puts a headerless `control` key and
  reads it, puts `ttl` with a one-second TTL and reads it immediately, polls
  the same typed read within a bounded deadline until the fresh key with no
  earlier revision reads as `Missing.noMessage` with `(404, 10037)`, and
  re-reads `control` unchanged.  It then exercises `createIfAbsent` with a TTL
  on a fresh key, whose expiry likewise reads as no-message, and on the
  existing `control` key (the server's `(400, 10071)` conflict), and
  `compareAndUpdate` with a TTL on a matched revision and on a stale revision
  of `control`.  Because `KV11B` keeps `history := 2`, expiry of the TTL
  update revision removes only that revision and the earlier non-TTL seed
  revision becomes the key's last message again, so the bounded poll binds to
  the retained seed revision.  Every immediate read is bound to its own write
  acknowledgement and the acknowledgement sequences in increasing order.

  Deterministic `Client.Host String` fakes cover what the live broker cannot:
  four sub-second TTL writes over a counting host each return their own
  `.invalidRequest` naming the one-second minimum and make no exchange; a
  capturing host checks the exact `Nats-TTL` and expected-sequence header
  blocks, their encoded UTF-8 wire text and parsed round-trip, carried by
  `put`, `put` without a TTL, `createIfAbsent` and `compareAndUpdate`; and two
  single-reply hosts pin the classification of the server's `(400, 10166)` and
  `(400, 10165)` refusals as typed `apiError`s with exactly one exchange each.

  The driver parses the typed constructors and compares structured fields; it
  never searches printed text for tokens.  A failed relation prints one `FAIL`
  line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client
import Nats.JetStream.Ttl

open Lean
open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV11Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a per-entry TTL key is readable immediately and expires to a no-message read while a no-TTL control key survives, a non-TTL bucket refuses the TTL publish, and a sub-second TTL is refused before any exchange"

/-- The bucket whose stream permits per-entry TTLs. -/
private def ttlBucket : String := "KV11B"

/-- The default bucket whose stream does not permit per-entry TTLs. -/
private def plainBucket : String := "KV11N"

/-- The headerless key that must survive the TTL key's expiry. -/
private def controlKey : String := "control"

/-- The key published with a one-second TTL. -/
private def ttlKey : String := "ttl"

/-- The key created with a one-second TTL. -/
private def createdKey : String := "created"

/-- The key written and then updated with a one-second TTL. -/
private def updatedKey : String := "updated"

/-- The headerless key on the non-TTL bucket. -/
private def plainKey : String := "plain"

/-- The key whose TTL publish the non-TTL bucket must refuse. -/
private def refusedKey : String := "refused"

/-- The key the capturing fake host binds the public operations to. -/
private def wireKeyA : String := "a"

/-- The key the counting and error-classification fake hosts bind to. -/
private def wireKeyK : String := "k"

/-- The one-second TTL the live scenario requests, in nanoseconds. -/
private def ttlNs : Nat := 1000000000

/-- The payload bytes of the control key's put. -/
private def controlPayload : ByteArray := "KV11 control payload bytes".toUTF8

/-- The payload bytes of the TTL key's put. -/
private def ttlPayload : ByteArray := "KV11 ttl payload bytes".toUTF8

/-- The payload bytes of the created key's put. -/
private def createdPayload : ByteArray := "KV11 created payload bytes".toUTF8

/-- The payload bytes of the refused create on the existing control key. -/
private def extraPayload : ByteArray := "KV11 extra payload bytes".toUTF8

/-- The payload bytes of the seed put on the updated key. -/
private def seedPayload : ByteArray := "KV11 seed payload bytes".toUTF8

/-- The payload bytes of the headerless put on the non-TTL bucket. -/
private def plainPayload : ByteArray := "KV11 plain payload bytes".toUTF8

/-- The payload bytes of the refused TTL put on the non-TTL bucket. -/
private def refusedPayload : ByteArray := "KV11 refused payload bytes".toUTF8

/-- The payload bytes the fake-host branches publish. -/
private def fakePayload : ByteArray := "KV11 fake payload bytes".toUTF8

/-- The TTL-enabled bucket configuration the scenario creates. -/
private def ttlConfig : BucketConfig :=
  { name := ttlBucket, history := 2, maxAge := 0, storage := .file,
    allowMsgTtl := true }

/-- The default bucket configuration the scenario creates: `allowMsgTtl`
omitted so its default `false` is exercised. -/
private def plainConfig : BucketConfig :=
  { name := plainBucket, history := 2, maxAge := 0, storage := .file }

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

/-- The message used for a fake request/reply answer. -/
private def replyMessage (subject : String) (payload : ByteArray) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString subject
    payload := Nats.Wire.viewOfBytes payload }

/-- A settled fake answer carrying `body` on `subject`. -/
private def reply (subject : String) (body : Json) : Nats.RequestResult :=
  .ok (replyMessage subject body.compress.toUTF8)

/-- One header field with its exact name and value bytes. -/
private def headerField (name value : String) :
    Nats.Wire.View × Nats.Wire.View :=
  (Nats.Wire.viewOfString name, Nats.Wire.viewOfString value)

/-- The `Nats-TTL` field with a literal value. -/
private def ttlFieldSpec (value : String) :
    Nats.Wire.View × Nats.Wire.View :=
  headerField Nats.JetStream.Ttl.header value

/-- The expected-sequence field with a literal value. -/
private def expectedField (value : String) :
    Nats.Wire.View × Nats.Wire.View :=
  headerField expectedLastSubjectSequenceHeader value

/-- Fail unless the block has no status, exactly the expected fields, the
expected encoded UTF-8 wire text, and parses back to itself. -/
private def checkHeaderBlock (label : String)
    (block : Nats.Headers.HeaderBlock)
    (expectedFields : List (Nats.Wire.View × Nats.Wire.View))
    (expectedWire : String) : ExceptT String IO Unit := do
  checkEq s!"{label}: the header block status"
    (none : Option Nats.Headers.HeaderStatus) block.status
  checkEq s!"{label}: the header fields" expectedFields block.fields
  match Nats.Headers.HeaderBlock.encode block with
  | .error error =>
    throw s!"{label}: encoding the header block failed: {repr error}"
  | .ok bytes => do
      checkEq s!"{label}: the encoded header wire text"
        (some expectedWire) (String.fromUTF8? bytes)
      match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes bytes) with
      | .error error =>
        throw s!"{label}: parsing the encoded header block failed: \
                 {repr error}"
      | .ok parsed =>
        checkEq s!"{label}: the parsed header block" block parsed

/-- Check a fake exchange's subject and return its header block. -/
private def expectExchangeHeader (label : String) (exchange : Client.Exchange)
    (subject : String) : ExceptT String IO Nats.Headers.HeaderBlock := do
  checkEq s!"{label}: the exchange subject" subject exchange.subject
  match exchange.headers with
  | some block => pure block
  | none => throw s!"{label}: expected a header block, observed none"

/-- Check one write acknowledgement's stream, sequence and duplicate flag. -/
private def checkAckFields (label : String) (ack : Ack.PubAck)
    (stream : String) (seq : Nat) (duplicate : Bool) : ExceptT String IO Unit := do
  checkEq s!"{label}: the acknowledgement's stream" stream ack.stream
  checkEq s!"{label}: the acknowledgement's sequence" seq ack.seq
  checkEq s!"{label}: the acknowledgement's duplicate flag" duplicate ack.duplicate

/-- A stored message bound to its key's subject, its write acknowledgement's
sequence and its payload bytes. -/
private def checkStoredValue (label : String) (stored : Get.StoredMessage)
    (subject : String) (ack : Ack.PubAck) (payload : ByteArray) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the stored subject" subject stored.subject
  checkEq s!"{label}: the stored sequence" ack.seq stored.seq.toNat
  checkEq s!"{label}: the stored payload bytes" payload stored.data

/-! ## Bounded expiry poll -/

/-- Poll `Client.get` for `bucket`/`key` until it returns the server's
no-message answer, within a fixed deadline and at most 50 attempts with a
100 ms sleep between attempts.  Any other reading fails immediately, and
passing the bound fails naming the last reading observed. -/
private def pollToNoMessageUntil (client : KvClient) (bucket key label : String)
    (deadline : Nat) : ExceptT String IO ApiError := do
  let mut attempt := 0
  let mut last := "no reading yet"
  let mut outcome : Option ApiError := none
  while attempt < 50 && outcome.isNone do
    if attempt > 0 then
      let now ← IO.monoMsNow
      if now >= deadline then
        throw s!"{label}: expected `.error (.missing (.noMessage ...))` \
                 within 5000 ms, observed {last}"
      IO.sleep 100
    match ← Client.get client bucket key with
    | .ok message =>
      last := s!"a stored value at sequence {message.seq.toNat}"
    | .error (.missing (.noMessage error)) =>
      outcome := some error
    | .error other =>
      throw s!"{label}: expected `.error (.missing (.noMessage ...))`, \
               observed {describeGetError other}"
    attempt := attempt + 1
  match outcome with
  | some error => pure error
  | none =>
    throw s!"{label}: expected `.error (.missing (.noMessage ...))` within \
             50 attempts, observed {last}"

/-- Poll `Client.get` for `bucket`/`key` until the retained non-TTL seed
revision is again the key's last message — the expected subject, `seedAck.seq`
and `seedPayload` — within a fixed deadline and at most 50 attempts with a
100 ms sleep between attempts.  The pre-expiry updated revision is an expected
intermediate reading and does not satisfy the poll; any `.error` reading fails
immediately, and passing the bound fails naming the last reading observed. -/
private def pollToSeedResurfaced (client : KvClient) (bucket key label : String)
    (deadline : Nat) (subject : String) (seedAck : Ack.PubAck)
    (seedPayload : ByteArray) : ExceptT String IO Get.StoredMessage := do
  let mut attempt := 0
  let mut last := "no reading yet"
  let mut outcome : Option Get.StoredMessage := none
  while attempt < 50 && outcome.isNone do
    if attempt > 0 then
      let now ← IO.monoMsNow
      if now >= deadline then
        throw s!"{label}: expected `.ok` with subject {repr subject}, seq \
                 {seedAck.seq} and the seed payload within 5000 ms, observed \
                 {last}"
      IO.sleep 100
    match ← Client.get client bucket key with
    | .ok message =>
      if message.subject == subject && message.seq.toNat == seedAck.seq &&
          message.data == seedPayload then
        outcome := some message
      else
        last := s!"a stored value with subject {repr message.subject}, seq \
                   {message.seq.toNat}, payload \
                   {repr (String.fromUTF8? message.data)}"
    | .error other =>
      throw s!"{label}: expected `.ok` with subject {repr subject}, seq \
               {seedAck.seq} and the seed payload, observed \
               {describeGetError other}"
    attempt := attempt + 1
  match outcome with
  | some message => pure message
  | none =>
    throw s!"{label}: expected `.ok` with subject {repr subject}, seq \
             {seedAck.seq} and the seed payload within 50 attempts, observed \
             {last}"

/-- Fail unless `error` is the no-message outcome's server error `(404,
10037)`. -/
private def checkNoMessageError (label : String) (error : ApiError) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: the error code" (404 : Int) error.code
  checkEq s!"{label}: the error err_code" (some (10037 : UInt16)) error.err_code

/-! ## Live helpers -/

/-- Create `config` and return the server's stream-create response. -/
private def createBucket (client : KvClient) (config : BucketConfig)
    (label : String) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Client.createBucket client config with
  | .ok response => pure response
  | .error error =>
    throw s!"{label}: expected `.ok response`, observed \
             {describeCreateError error}"

/-- Put `payload` under `bucket`/`key` with an optional TTL and return the
publish acknowledgement. -/
private def putKey (client : KvClient) (bucket key : String)
    (payload : ByteArray) (label : String) (ttlNs : Option Nat := none) :
    ExceptT String IO Ack.PubAck := do
  match ← Client.put client bucket key payload ttlNs with
  | .ok ack => pure ack
  | .error error =>
    throw s!"{label}: expected `.ok ack`, observed {describeMutationError error}"

/-- Read the latest stored value of `bucket`/`key`. -/
private def getStoredValue (client : KvClient) (bucket key label : String) :
    ExceptT String IO Get.StoredMessage := do
  match ← Client.get client bucket key with
  | .ok message => pure message
  | .error error =>
    throw s!"{label}: expected `.ok` with the stored message, observed \
             {describeGetError error}"

/-- Check that `bucket`/`key` reads as the server's no-message outcome. -/
private def expectNoMessage (client : KvClient) (bucket key label : String) :
    ExceptT String IO Unit := do
  match ← Client.get client bucket key with
  | .ok message =>
    throw s!"{label}: expected `.error (.missing (.noMessage ...))`, observed \
             a stored value at sequence {message.seq.toNat}"
  | .error (.missing (.noMessage error)) =>
    checkNoMessageError label error
  | .error other =>
    throw s!"{label}: expected `.error (.missing (.noMessage ...))`, \
             observed {describeGetError other}"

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

/-- The raw config's `allow_msg_ttl` member is present with exactly the
expected boolean value; an absent or non-boolean member fails. -/
private def checkRawAllowMsgTtl (label : String) (config : Json)
    (expected : Bool) : ExceptT String IO Unit := do
  match config.getObjVal? "allow_msg_ttl" with
  | .ok (Json.bool observed) =>
    checkEq s!"{label}: the raw allow_msg_ttl member" expected observed
  | .ok value =>
    throw s!"{label}: expected the raw allow_msg_ttl member to be the \
             boolean {expected}, observed non-boolean {value.compress}"
  | .error message =>
    throw s!"{label}: expected the raw allow_msg_ttl member to be the \
             boolean {expected}, observed no such member ({message})"

/-- The live scenario: bucket creation and raw permissions, non-TTL refusal,
TTL immediate read, bounded expiry and control survival, TTL creates and
updates, and the acknowledgement sequence order. -/
private def exercise (client : KvClient) (port : Nat) : ExceptT String IO Unit := do
  -- 1. Create both buckets and read each stream's raw config.
  let ttlResponse ← createBucket client ttlConfig "creating the TTL-enabled bucket"
  checkEq "the TTL-enabled bucket's stream name"
    (streamOf ttlBucket) ttlResponse.config.name
  checkEq "the TTL-enabled bucket's config subjects"
    #[Key.subjectFilter ttlBucket] ttlResponse.config.subjects
  let plainResponse ← createBucket client plainConfig "creating the default bucket"
  checkEq "the default bucket's stream name"
    (streamOf plainBucket) plainResponse.config.name
  checkEq "the default bucket's config subjects"
    #[Key.subjectFilter plainBucket] plainResponse.config.subjects
  let rawTtl ← observeRawConfig port ttlBucket
  checkRawAllowMsgTtl "the TTL-enabled bucket" rawTtl true
  let rawPlain ← observeRawConfig port plainBucket
  checkRawAllowMsgTtl "the default bucket" rawPlain false

  -- 2. Non-TTL bucket: headerless control and TTL refusal.
  let plainAck ← putKey client plainBucket plainKey plainPayload
    "the headerless put on the non-TTL bucket"
  checkEq "the headerless put on the non-TTL bucket: stream"
    (streamOf plainBucket) plainAck.stream
  let plainStored ← getStoredValue client plainBucket plainKey
    "the read of the plain key"
  checkStoredValue "the plain key" plainStored
    (Key.subject plainBucket plainKey) plainAck plainPayload
  match ← Client.put client plainBucket refusedKey refusedPayload
      (ttlNs := some ttlNs) with
  | .error (.apiError error) => do
      checkEq "the non-TTL bucket's TTL refusal: code" (400 : Int) error.code
      checkEq "the non-TTL bucket's TTL refusal: err_code"
        (some (10166 : UInt16)) error.err_code
      checkEq "the non-TTL bucket's TTL refusal: description"
        (some "per-message TTL is disabled") error.description
  | .ok ack =>
    throw s!"the non-TTL bucket's TTL publish: expected `.error (.apiError ...)` \
             with (400, 10166), observed `.ok` with stream {repr ack.stream}, \
             seq {ack.seq}"
  | .error other =>
    throw s!"the non-TTL bucket's TTL publish: expected `.error (.apiError ...)` \
             with (400, 10166), observed {describeMutationError other}"
  expectNoMessage client plainBucket refusedKey
    "the refused key on the non-TTL bucket"

  -- 3. TTL-enabled bucket: immediate read, expiry to no-message, control
  -- survival.
  let controlAck ← putKey client ttlBucket controlKey controlPayload
    "the headerless put of the control key"
  checkEq "the control key's put: stream" (streamOf ttlBucket) controlAck.stream
  let controlStored ← getStoredValue client ttlBucket controlKey
    "the immediate read of the control key"
  checkStoredValue "the control key" controlStored
    (Key.subject ttlBucket controlKey) controlAck controlPayload
  let ttlAck ← putKey client ttlBucket ttlKey ttlPayload
    "the TTL put of the ttl key" (ttlNs := some ttlNs)
  checkEq "the ttl key's put: stream" (streamOf ttlBucket) ttlAck.stream
  checkLt "the ttl put follows the control put" controlAck.seq ttlAck.seq
  let ttlStored ← getStoredValue client ttlBucket ttlKey
    "the immediate read of the ttl key"
  checkStoredValue "the ttl key" ttlStored
    (Key.subject ttlBucket ttlKey) ttlAck ttlPayload
  let ttlDeadline ← do
    let now ← IO.monoMsNow
    pure (now + 5000)
  let expired ← pollToNoMessageUntil client ttlBucket ttlKey
    "the expiry of the ttl key" ttlDeadline
  checkNoMessageError "the expiry of the ttl key" expired
  let controlAfter ← getStoredValue client ttlBucket controlKey
    "the read of the control key after the ttl key expired"
  checkStoredValue "the control key after the ttl key expired" controlAfter
    (Key.subject ttlBucket controlKey) controlAck controlPayload

  -- 4. createIfAbsent with TTL and with the existing control key.
  let createdAck ←
    match ← Client.createIfAbsent client ttlBucket createdKey createdPayload
        (ttlNs := some ttlNs) with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the TTL create of the created key: expected `.ok ack`, \
               observed {describeMutationError error}"
  checkEq "the created key's create: stream"
    (streamOf ttlBucket) createdAck.stream
  checkLt "the TTL create follows the ttl put" ttlAck.seq createdAck.seq
  let createdStored ← getStoredValue client ttlBucket createdKey
    "the immediate read of the created key"
  checkStoredValue "the created key" createdStored
    (Key.subject ttlBucket createdKey) createdAck createdPayload
  let createdDeadline ← do
    let now ← IO.monoMsNow
    pure (now + 5000)
  let createdExpired ← pollToNoMessageUntil client ttlBucket createdKey
    "the expiry of the created key" createdDeadline
  checkNoMessageError "the expiry of the created key" createdExpired
  match ← Client.createIfAbsent client ttlBucket controlKey extraPayload
      (ttlNs := some ttlNs) with
  | .error (.conflict conflict) => do
      checkEq "the TTL create on the existing control key: code"
        (400 : Int) conflict.code
      checkEq "the TTL create on the existing control key: err_code"
        (some (10071 : UInt16)) conflict.err_code
  | .ok ack =>
    throw s!"the TTL create on the existing control key: expected \
             `.error (.conflict ...)` with (400, 10071), observed `.ok` with \
             stream {repr ack.stream}, seq {ack.seq}"
  | .error other =>
    throw s!"the TTL create on the existing control key: expected \
             `.error (.conflict ...)` with (400, 10071), observed \
             {describeMutationError other}"
  let controlAfterConflict ← getStoredValue client ttlBucket controlKey
    "the read of the control key after the refused TTL create"
  checkEq "the control key's sequence after the refused TTL create"
    controlAck.seq controlAfterConflict.seq.toNat
  checkEq "the control key's payload after the refused TTL create"
    controlPayload controlAfterConflict.data

  -- 5. compareAndUpdate with TTL, matched and stale revisions.
  let seedAck ← putKey client ttlBucket updatedKey seedPayload
    "the seed put of the updated key"
  checkEq "the seed put of the updated key: stream"
    (streamOf ttlBucket) seedAck.stream
  checkLt "the seed put follows the TTL create" createdAck.seq seedAck.seq
  let seedStored ← getStoredValue client ttlBucket updatedKey
    "the immediate read of the updated key's seed"
  checkStoredValue "the updated key's seed" seedStored
    (Key.subject ttlBucket updatedKey) seedAck seedPayload
  let updatedAck ←
    match ← Client.compareAndUpdate client ttlBucket updatedKey seedAck.seq
        ttlPayload (ttlNs := some ttlNs) with
    | .ok ack => pure ack
    | .error error =>
      throw s!"the TTL update of the updated key: expected `.ok ack`, \
               observed {describeMutationError error}"
  checkEq "the TTL update of the updated key: stream"
    (streamOf ttlBucket) updatedAck.stream
  checkLt "the TTL update follows the seed put" seedAck.seq updatedAck.seq
  let updatedStored ← getStoredValue client ttlBucket updatedKey
    "the immediate read of the updated key after its TTL update"
  checkStoredValue "the updated key after its TTL update" updatedStored
    (Key.subject ttlBucket updatedKey) updatedAck ttlPayload
  let updatedDeadline ← do
    let now ← IO.monoMsNow
    pure (now + 5000)
  let resurfaced ← pollToSeedResurfaced client ttlBucket updatedKey
    "the expiry of the updated key's TTL revision" updatedDeadline
    (Key.subject ttlBucket updatedKey) seedAck seedPayload
  checkStoredValue "the resurfaced seed revision of the updated key" resurfaced
    (Key.subject ttlBucket updatedKey) seedAck seedPayload
  match ← Client.compareAndUpdate client ttlBucket controlKey
      (controlAck.seq + 1) ttlPayload (ttlNs := some ttlNs) with
  | .error (.conflict conflict) => do
      checkEq "the stale TTL update of the control key: code"
        (400 : Int) conflict.code
      checkEq "the stale TTL update of the control key: err_code"
        (some (10071 : UInt16)) conflict.err_code
  | .ok ack =>
    throw s!"the stale TTL update of the control key: expected \
             `.error (.conflict ...)` with (400, 10071), observed `.ok` with \
             stream {repr ack.stream}, seq {ack.seq}"
  | .error other =>
    throw s!"the stale TTL update of the control key: expected \
             `.error (.conflict ...)` with (400, 10071), observed \
             {describeMutationError other}"
  let controlFinal ← getStoredValue client ttlBucket controlKey
    "the read of the control key after the stale TTL update"
  checkEq "the control key's sequence after the stale TTL update"
    controlAck.seq controlFinal.seq.toNat
  checkEq "the control key's payload after the stale TTL update"
    controlPayload controlFinal.data

  -- The acknowledgement sequence chain across the live writes on KV11B.
  checkLt "the control and ttl acknowledgement order"
    controlAck.seq ttlAck.seq
  checkLt "the ttl and created acknowledgement order"
    ttlAck.seq createdAck.seq
  checkLt "the created and seed acknowledgement order"
    createdAck.seq seedAck.seq
  checkLt "the seed and updated acknowledgement order"
    seedAck.seq updatedAck.seq

/-! ## Fake hosts for the deterministic branches -/

/-- A host that counts every exchange and fails it deterministically. -/
private def countingHost (requests : IO.Ref Nat) : Client.Host String :=
  { request := fun _ => do
      requests.modify (fun n => n + 1)
      return .error "unexpected request"
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- A host that records each exchange and answers a fixed ack envelope. -/
private def capturingHost (exchanges : IO.Ref (List Client.Exchange)) :
    Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      let ack : Json := Json.mkObj
        [ ("stream", Json.str (streamOf ttlBucket)),
          ("seq", Lean.toJson (7 : Nat)) ]
      return .ok (reply exchange.subject ack)
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- Check a write result as an `.invalidRequest` naming both the one-second
minimum and 1000000000 nanoseconds. -/
private def expectInvalidTtl (label : String)
    (result : Except (Client.MutationError String) Ack.PubAck) :
    ExceptT String IO Unit := do
  match result with
  | .ok ack =>
    throw s!"{label}: expected `.error (.invalidRequest ...)`, observed `.ok` \
             with stream {repr ack.stream}, seq {ack.seq}"
  | .error (.invalidRequest message) => do
      checkContains s!"{label}: the refusal message" message "one second"
      checkContains s!"{label}: the refusal message" message "1000000000"
  | .error other =>
    throw s!"{label}: expected `.error (.invalidRequest ...)`, observed \
             {describeMutationError other}"

/-- A sub-second TTL is refused before any exchange on all four public write
operations. -/
private def checkSubSecondRefusals : ExceptT String IO Unit := do
  let requests ← IO.mkRef 0
  let client : Client String := { host := countingHost requests }
  expectInvalidTtl "the put with a 999999999 ns TTL"
    (← Client.put client ttlBucket wireKeyK fakePayload
        (ttlNs := some 999999999))
  expectInvalidTtl "the put with a zero TTL"
    (← Client.put client ttlBucket wireKeyK fakePayload (ttlNs := some 0))
  expectInvalidTtl "the create with a 500000000 ns TTL"
    (← Client.createIfAbsent client ttlBucket wireKeyK fakePayload
        (ttlNs := some 500000000))
  expectInvalidTtl "the update with a 999999999 ns TTL"
    (← Client.compareAndUpdate client ttlBucket wireKeyK 1 fakePayload
        (ttlNs := some 999999999))
  let count ← requests.get
  checkEq "the number of host exchanges for the four sub-second TTL refusals"
    (0 : Nat) count

/-- A write result expected to be a successful publish acknowledgement. -/
private def expectOkAck (label : String)
    (result : Except (Client.MutationError String) Ack.PubAck) :
    ExceptT String IO Ack.PubAck := do
  match result with
  | .ok ack => pure ack
  | .error error =>
    throw s!"{label}: expected `.ok ack`, observed {describeMutationError error}"

/-- The public operations carry their exact header blocks through the host. -/
private def checkCapturedHeaderExchanges : ExceptT String IO Unit := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String := { host := capturingHost exchanges }
  let expectedSubject := Key.subject ttlBucket wireKeyA
  let expectedStream := streamOf ttlBucket
  let ackPutTtl ← expectOkAck "the fake put with a 1.5s TTL"
    (← Client.put client ttlBucket wireKeyA fakePayload
        (ttlNs := some 1500000000))
  checkAckFields "the fake put with a 1.5s TTL" ackPutTtl expectedStream 7 false
  let ackPutPlain ← expectOkAck "the fake put without a TTL"
    (← Client.put client ttlBucket wireKeyA fakePayload)
  checkAckFields "the fake put without a TTL" ackPutPlain expectedStream 7 false
  let ackCreate ← expectOkAck "the fake create with a 1.5s TTL"
    (← Client.createIfAbsent client ttlBucket wireKeyA fakePayload
        (ttlNs := some 1500000000))
  checkAckFields "the fake create with a 1.5s TTL" ackCreate expectedStream 7 false
  let ackUpdate ← expectOkAck "the fake update with a 1000000001 ns TTL"
    (← Client.compareAndUpdate client ttlBucket wireKeyA 42 fakePayload
        (ttlNs := some 1000000001))
  checkAckFields "the fake update with a 1000000001 ns TTL" ackUpdate
    expectedStream 7 false
  let recorded ← exchanges.get
  match recorded with
  | [e0, e1, e2, e3] => do
      let block0 ← expectExchangeHeader "the fake put with a 1.5s TTL" e0
        expectedSubject
      checkHeaderBlock "the fake put with a 1.5s TTL" block0
        [ttlFieldSpec "1.5s"]
        "NATS/1.0\r\nNats-TTL: 1.5s\r\n\r\n"
      checkEq "the fake put without a TTL: exchange subject"
        expectedSubject e1.subject
      checkEq "the fake put without a TTL: exchange headers"
        (none : Option Nats.Headers.HeaderBlock) e1.headers
      let block2 ← expectExchangeHeader "the fake create with a 1.5s TTL" e2
        expectedSubject
      checkHeaderBlock "the fake create with a 1.5s TTL" block2
        [expectedField "0", ttlFieldSpec "1.5s"]
        "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\nNats-TTL: 1.5s\r\n\r\n"
      let block3 ← expectExchangeHeader
        "the fake update with a 1000000001 ns TTL" e3 expectedSubject
      checkHeaderBlock "the fake update with a 1000000001 ns TTL" block3
        [expectedField "42", ttlFieldSpec "1.000000001s"]
        "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 42\r\nNats-TTL: 1.000000001s\r\n\r\n"
  | other =>
    throw s!"the capturing host: expected 4 exchanges (one per public \
             operation), observed {other.length}"

/-- A host that answers one publish with an error envelope and records the
exchange. -/
private def singleErrorHost (errorJson : Json) :
    IO (Client String × IO.Ref (List Client.Exchange)) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let host : Client.Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        let body := Json.mkObj [("error", errorJson)]
        return .ok (reply exchange.subject body)
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  pure ({ host := host }, exchanges)

/-- A typed `apiError` with the exact code, err_code and description, from
exactly one exchange on the key's subject. -/
private def checkTtlRefusalClassification (label : String)
    (result : Except (Client.MutationError String) Ack.PubAck)
    (expectedCode : Int) (expectedErrCode : UInt16)
    (expectedDescription : String)
    (exchanges : IO.Ref (List Client.Exchange))
    (expectedSubject : String) : ExceptT String IO Unit := do
  match result with
  | .ok ack =>
    throw s!"{label}: expected `.error (.apiError ...)` with \
             ({expectedCode}, {expectedErrCode}), observed `.ok` with stream \
             {repr ack.stream}, seq {ack.seq}"
  | .error (.apiError error) => do
      checkEq s!"{label}: the error code" expectedCode error.code
      checkEq s!"{label}: the error err_code" (some expectedErrCode) error.err_code
      checkEq s!"{label}: the error description"
        (some expectedDescription) error.description
  | .error other =>
    throw s!"{label}: expected `.error (.apiError ...)` with \
             ({expectedCode}, {expectedErrCode}), observed \
             {describeMutationError other}"
  let recorded ← exchanges.get
  match recorded with
  | [exchange] =>
    checkEq s!"{label}: the single exchange's subject"
      expectedSubject exchange.subject
  | other =>
    throw s!"{label}: expected exactly 1 host exchange, observed {other.length}"

/-- The server's `(400, 10166)` and `(400, 10165)` TTL refusals stay typed
`apiError`s with exactly one exchange each. -/
private def checkTtlRefusalTypes : ExceptT String IO Unit := do
  let expectedSubject := Key.subject ttlBucket wireKeyK
  let disabledError : Json := Json.mkObj
    [ ("code", Lean.toJson (400 : Int)),
      ("err_code", Lean.toJson (10166 : Nat)),
      ("description", Json.str "per-message TTL is disabled") ]
  let (disabledClient, disabledExchanges) ← singleErrorHost disabledError
  checkTtlRefusalClassification "the (400, 10166) TTL refusal"
    (← Client.put disabledClient ttlBucket wireKeyK fakePayload
        (ttlNs := some ttlNs))
    400 10166 "per-message TTL is disabled" disabledExchanges expectedSubject
  let invalidError : Json := Json.mkObj
    [ ("code", Lean.toJson (400 : Int)),
      ("err_code", Lean.toJson (10165 : Nat)),
      ("description", Json.str "invalid per-message TTL") ]
  let (invalidClient, invalidExchanges) ← singleErrorHost invalidError
  checkTtlRefusalClassification "the (400, 10165) TTL refusal"
    (← Client.put invalidClient ttlBucket wireKeyK fakePayload
        (ttlNs := some ttlNs))
    400 10165 "invalid per-message TTL" invalidExchanges expectedSubject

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
  checkSubSecondRefusals
  checkCapturedHeaderExchanges
  checkTtlRefusalTypes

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

end JetStreamKvKV11Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV11Contract.run args)
