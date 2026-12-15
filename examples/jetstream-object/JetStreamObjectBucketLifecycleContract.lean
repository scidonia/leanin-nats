/-
  JO4: the object bucket's status, max-bytes update and deletion against a real
  broker.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `bucketStatus`, `put`,
  `updateBucket`, `deleteBucket`) and the `JetStreamObjectTcp` LeanIn adapter,
  beside an independent second LeanIn observer issuing raw `STREAM.INFO` and the
  setup `STREAM.UPDATE` request.
  Boundary: one real LeanIn transport for the public client and a second one for
  the observer, both connected to the isolated `nats-server` JetStream process
  the fixture harness starts; the observer's `STREAM.INFO` and `STREAM.UPDATE`
  requests travel the second connection, so the broker's configuration and
  state are read independently of the client operation under test.  No fake or
  in-process broker is involved.
  Given: an empty temporary store, bucket `jo4`, and the submitted object
  `jo4-object` whose deterministic 64-byte payload is one chunk.  The bucket's
  raw configuration is seeded with a non-empty `description` through the
  independent observer, by reading the full raw configuration and sending it
  back with only `description` added; that is setup, not the client operation
  under test.
  When: the caller confirms the initial status settings and empty state, puts
  the one-chunk object and confirms the status state, captures the observer's
  raw configuration, calls public `updateBucket` with a positive max-bytes
  value, checks the decoded response, reads the raw configuration again through
  the observer, deletes the bucket through the public client, and observes the
  stream's absence through the observer.
  Then: the status reflects the settings and state, the requested `max_bytes` is
  applied in the response and in the raw configuration, every other raw
  configuration member and value — including `allow_rollup_hdrs` and the seeded
  `description` — is unchanged, the observer's same `InfoResult` detector reads
  the stream as present immediately before the delete and as the recognized
  not-found reply after it, and the delete succeeds.

  Every relation is a structured value assertion over a decoded reply or a
  returned value.  No assertion reads printed output; the `PASS`/`FAIL` line
  reports the result and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectBucketLifecycleContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev StreamInfoResponse := Nats.JetStream.Api.Stream.StreamInfoResponse
private abbrev ApiError := Nats.JetStream.ApiError

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: bucket status reports the settings and state, updateBucket applies max_bytes while preserving the raw configuration, and deleteBucket removes the bucket"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo4"

/-- The submitted object's caller-supplied name. -/
private def objectName : String := "jo4-object"

/-- The submitted payload's byte count: one 64-byte chunk. -/
private def payloadSize : Nat := 64

/-- The submitted payload: the byte at index `i` is `(7 * i + 3) % 256`. -/
private def payload : ByteArray :=
  ByteArray.mk <| ((List.range payloadSize).toArray.map fun index =>
    UInt8.ofNat ((7 * index + 3) % 256))

/-- The description the observer seeds into the raw configuration, which the
shared stream configuration model does not carry. -/
private def seededDescription : String := "jo4 observer-seeded description"

/-- The positive byte limit the caller requests. -/
private def requestedMaxBytes : Int := 1048576

/-- The stream the bucket addresses. -/
private def stream : String := Nats.JetStream.Object.Client.streamName bucket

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

/-- A JetStream API error's status pair and description. -/
private def apiErrorText (error : ApiError) : String :=
  let code :=
    match error.err_code with
    | some errCode => s!"{error.code}/{errCode}"
    | none => toString error.code
  match error.description with
  | some description => s!"{code}: {description}"
  | none => code

/-- Reverse the order a sorted comparison needs. -/
private def sortedStrings (values : Array String) : Array String :=
  values.qsort fun left right => left < right

/-- A member of a broker reply, named when it is absent. -/
private def member (assertion : String) (json : Json) (key : String) : IO Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => fail assertion s!"the broker reply has no member {key}"

/-! ## The independent observer -/

/-- Send one request on `subject` and decode its reply as JSON.

The observer's own channel: it uses the second started LeanIn transport, so its
reads do not travel the object client's connection. -/
private def rawRequest (transport : Transport) (subject : String) (body : Json) :
    IO Json := do
  match ← TransportBridge.Client.request transport subject body.compress.toUTF8 5000 with
  | .error error =>
    fail "the observer's broker request is sent" s!"{subject} failed: {error}"
  | .ok (.error requestError) =>
    fail "the observer's broker request is answered"
      s!"{subject}: {repr requestError}"
  | .ok (.ok message) =>
    match Nats.Wire.viewText? message.payload with
    | none => fail "the observer's broker reply is UTF-8 text" subject
    | some text =>
      match Json.parse text with
      | .ok json => pure json
      | .error message => fail "the observer's broker reply is JSON" s!"{subject}: {message}"

/-- One raw `STREAM.INFO` exchange on the observer's transport: the undecoded
reply document, whose `config` carries the members the typed model does not. -/
private def rawInfo (transport : Transport) (stream : String) : IO Json := do
  let request ←
    match Nats.JetStream.Api.Stream.InfoRequest.make? stream none with
    | .ok request => pure request
    | .error message => fail "the observer's stream info request is well formed" message
  rawRequest transport request.subject
    (Nats.JetStream.Api.Stream.InfoRequest.body request)

/-- The raw configuration object of a stream-info reply. -/
private def configOf (assertion : String) (reply : Json) : IO Json :=
  member assertion reply "config"

/-- Decode a stream-info reply through the shared `InfoResult` detector, keeping
its success-or-error outcome so the same reader serves the pre-delete presence
control and the post-delete absence check. -/
private def decodeInfo (assertion : String) (reply : Json) :
    IO (Except ApiError StreamInfoResponse) :=
  match Nats.JetStream.Api.Stream.InfoResult.ofJson? reply with
  | .error message => fail assertion message
  | .ok (.ok info) => pure (.ok info)
  | .ok (.error apiError) => pure (.error apiError)

/-- Seed the raw configuration's `description`: read the full configuration and
send it back with only that member added.

This is setup through the independent observer, so the client operation under
test is not the one that places the unmodeled member. -/
private def seedDescription (transport : Transport) (stream : String)
    (config : Json) : IO Unit := do
  let members ←
    match config.getObj? with
    | .ok members => pure members
    | .error _ =>
      fail "the stream configuration is a JSON object" config.compress
  let seeded := Json.obj (members.insert "description" (Json.str seededDescription))
  let subject ←
    match Nats.JetStream.Api.Stream.StreamSubject.update? stream with
    | .ok subject => pure subject
    | .error message => fail "the observer's stream update subject is well formed" message
  let reply ← rawRequest transport subject seeded
  match Nats.JetStream.Api.Stream.UpdateResult.ofJson? reply with
  | .ok (.ok _) => pure ()
  | .ok (.error apiError) =>
    fail "the observer's setup update is applied" (apiErrorText apiError)
  | .error message => fail "the observer's setup update reply decodes" message

/-! ## Raw configuration members -/

/-- Require a boolean member of the raw configuration. -/
private def assertMemberBool (assertion : String) (config : Json) (key : String)
    (expected : Bool) : IO Unit := do
  let value ← member assertion config key
  match value.getBool? with
  | .ok observed => assertEq assertion expected observed
  | .error _ => fail assertion s!"{key} is {value.compress}, not a boolean"

/-- Require a string member of the raw configuration. -/
private def assertMemberString (assertion : String) (config : Json) (key : String)
    (expected : String) : IO Unit := do
  let value ← member assertion config key
  match value.getStr? with
  | .ok observed => assertEq assertion expected observed
  | .error _ => fail assertion s!"{key} is {value.compress}, not a string"

/-- Require an integer member of the raw configuration. -/
private def assertMemberInt (assertion : String) (config : Json) (key : String)
    (expected : Int) : IO Unit := do
  let value ← member assertion config key
  match value.getInt? with
  | .ok observed => assertEq assertion expected observed
  | .error _ => fail assertion s!"{key} is {value.compress}, not an integer"

/-- The raw configuration's members except `excluded`, as name and canonical
value pairs.

The map enumerates in key order, so two configurations with the same member set
and values compare equal regardless of the insertion order, and a member whose
value changed is reported by name. -/
private def membersExcept (assertion : String) (config : Json) (excluded : String) :
    IO (List (String × String)) := do
  let members ←
    match config.getObj? with
    | .ok members => pure members
    | .error _ => fail assertion config.compress
  pure <| members.toList.filterMap fun (key, value) =>
    if key == excluded then none else some (key, value.compress)

/-! ## The scenario -/

/-- The bucket creation's settings, as the public status reports them. -/
private def observeInitialSettings (status : StreamInfoResponse) : IO Unit := do
  assertEq "the bucket's stream is named OBJ_jo4" "OBJ_jo4" status.config.name
  assertEq "the bucket's stream stores exactly the chunk and metadata subject filters"
    (sortedStrings #["$O.jo4.C.>", "$O.jo4.M.>"])
    (sortedStrings status.config.subjects)
  assertEq "the bucket's stream retains messages under limits retention"
    Nats.JetStream.RetentionPolicy.limits status.config.retention
  assertEq "the bucket's stream is file-backed"
    Nats.JetStream.StoragePolicy.file status.config.storage
  assertEq "the bucket's stream discards new messages when it is full"
    Nats.JetStream.DiscardPolicy.new status.config.discard
  assertEq "the bucket's stream starts with the server's unlimited byte limit"
    (-1 : Int) status.config.max_bytes

/-- The empty bucket's state, as the public status reports it. -/
private def observeEmptyState (status : StreamInfoResponse) : IO Unit := do
  assertEq "the fresh bucket holds no messages" 0 status.state.messages
  assertEq "the fresh bucket's first sequence is unset" 0 status.state.first_seq
  assertEq "the fresh bucket's last sequence is unset" 0 status.state.last_seq
  assertEq "the fresh bucket has no consumers" 0 status.state.consumer_count

/-- The state after the one-chunk object and its metadata are stored. -/
private def observeStoredState (status : StreamInfoResponse) : IO Unit := do
  let expectedMessages := Nats.JetStream.Object.chunkCount payload + 1
  assertEq "the bucket's state records the object's chunks and its metadata"
    expectedMessages status.state.messages
  assertEq "the bucket's first sequence is the object's first chunk" 1 status.state.first_seq
  assertEq "the bucket's last sequence is the object's metadata"
    expectedMessages status.state.last_seq
  assertEq "the bucket still has no consumers" 0 status.state.consumer_count

/-- The post-delete observation through the independent transport: the broker
recognizes the stream as absent. -/
private def observeStreamAbsent (transport : Transport) (stream : String) : IO Unit := do
  let reply ← rawInfo transport stream
  match ← decodeInfo "the observer's post-delete stream info reply decodes" reply with
  | .ok _ =>
    fail "the deleted bucket's stream is absent" "the broker described the stream"
  | .error apiError =>
    assertEq "the deleted bucket's stream reports the not-found status" 404 apiError.code
    assertEq "the deleted bucket's stream reports the not-found error code"
      (some (10059 : UInt16)) apiError.err_code

/-- Run the lifecycle once, over the public client's transport and the
independent observer's transport. -/
private def exercise (transport observer : Transport) : IO Unit := do
  let client ←
    match ← JetStreamObjectTcp.clientFor transport bucket with
    | .ok client => pure client
    | .error error => fail "the object client is created for the bucket" (toString error)
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail "bucket creation succeeds" (toString error)
  | .ok () => pure ()

  -- 1. The public status reports the settings the creation asked for, on an
  -- empty stream.
  match ← Nats.JetStream.Object.Client.bucketStatus client with
  | .error error => fail "bucketStatus reads the fresh bucket" (toString error)
  | .ok status =>
    observeInitialSettings status
    observeEmptyState status

  -- Given: seed the unmodeled description through the independent observer.
  let initialReply ← rawInfo observer stream
  let initialConfig ← configOf "the stream info reply carries the configuration" initialReply
  seedDescription observer stream initialConfig

  -- 2. The one-chunk object is stored, and the public status reflects the
  -- chunk and its metadata.
  match ← Nats.JetStream.Object.Client.put client objectName payload with
  | .error error => fail "put stores the submitted object" (toString error)
  | .ok stored =>
    assertEq "the submitted object is one chunk"
      (Nats.JetStream.Object.chunkCount payload) stored.chunks
    assertEq "put records the submitted byte count" payloadSize stored.size
  match ← Nats.JetStream.Object.Client.bucketStatus client with
  | .error error => fail "bucketStatus reads the stored bucket" (toString error)
  | .ok status => observeStoredState status

  -- 3. The observer captures the raw configuration before the update.
  let beforeReply ← rawInfo observer stream
  let beforeConfig ←
    configOf "the observer's stream info reply carries the configuration" beforeReply
  assertMemberBool "the raw configuration accepts rollup headers"
    beforeConfig "allow_rollup_hdrs" true
  assertMemberString "the observer's seeded description is in the raw configuration"
    beforeConfig "description" seededDescription
  assertMemberInt "the raw configuration still carries the server's unlimited byte limit"
    beforeConfig "max_bytes" (-1)

  -- 4. The public update succeeds and its decoded response reports the
  -- requested limit.
  match ← Nats.JetStream.Object.Client.updateBucket client requestedMaxBytes with
  | .error error =>
    fail "the public updateBucket result is an ok response" (toString error)
  | .ok response =>
    assertEq "the update response reports the requested max_bytes"
      requestedMaxBytes response.config.max_bytes

  -- 5. The observer reads the raw configuration after the update: the limit is
  -- applied and every other member the server wrote is unchanged.
  let afterReply ← rawInfo observer stream
  let afterConfig ←
    configOf "the observer's stream info reply carries the configuration" afterReply
  assertMemberInt "the broker's raw configuration carries the requested max_bytes"
    afterConfig "max_bytes" requestedMaxBytes
  assertMemberBool "the update keeps rollup-header acceptance"
    afterConfig "allow_rollup_hdrs" true
  assertMemberString "the update keeps the observer's seeded description"
    afterConfig "description" seededDescription
  let beforeMembers ←
    membersExcept "the pre-update configuration is a JSON object" beforeConfig "max_bytes"
  let afterMembers ←
    membersExcept "the post-update configuration is a JSON object" afterConfig "max_bytes"
  assertEq "the update leaves every other configuration member and value unchanged"
    beforeMembers afterMembers

  -- 6. The affirmative control for the absence detector: the same `InfoResult`
  -- detector reads the stream as present immediately before deletion.
  match ← decodeInfo "the observer's pre-delete stream info reply decodes" afterReply with
  | .ok info =>
    assertEq "the observer sees the bucket's stream present before deletion"
      "OBJ_jo4" info.config.name
  | .error apiError =>
    fail "the observer sees the bucket's stream present before deletion"
      (apiErrorText apiError)

  -- 7. The public delete succeeds, and the independent observer's same
  -- detector reports the recognized not-found reply.
  match ← Nats.JetStream.Object.Client.deleteBucket client with
  | .error error => fail "the public deleteBucket succeeds" (toString error)
  | .ok () => pure ()
  observeStreamAbsent observer stream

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

/-- Start one transport on the broker's loopback port. -/
private def startTransport (port : UInt16) (inboxId : String) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port, inboxId := inboxId } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port "contracts-jetstream-object-lifecycle"
    try
      let observer ← startTransport port "contracts-jetstream-object-lifecycle-observer"
      try
        exercise transport observer
      finally
        let _ ← TransportBridge.Client.close observer
      finally
        let _ ← TransportBridge.Client.close transport
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectBucketLifecycleContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectBucketLifecycleContract.run args)
