/-
  AD20: snapshot and restore errors are typed across the public snapshot and
  restore client: unknown streams, existing streams, and corrupt or truncated
  chunk sources surface as typed errors with complete controls and a released,
  reusable snapshot delivery subscription; deterministic fake-host controls
  distinguish protocol status, incomplete, malformed, transport and request
  failures and release the snapshot subscription exactly once on every exit
  path.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations (`createStream`, `infoStream`, `getMessage`, `deleteStream`), the
  public `Nats.JetStream.Snapshot.Client` operations (`snapshotStream`,
  `restoreStream`), and the example bridge's publish
  (`TransportBridge.Client.publish`) through this driver, reached through
  `JetStreamAdmin.withClient`, `JetStreamAdmin.client` and
  `JetStreamAdmin.snapshotClient`; deterministic fake-host controls exercise
  the public client over a local recording `Snapshot.Host String` with no
  network, broker or clock.
  Boundary: the loopback JetStream broker's
  `$JS.API.STREAM.SNAPSHOT.<stream>` and `$JS.API.STREAM.RESTORE.<stream>`
  routes, the server-streamed snapshot chunk and acknowledgement protocol, and
  the administration routes `$JS.API.STREAM.CREATE.<stream>`,
  `$JS.API.STREAM.INFO.<stream>`, `$JS.API.STREAM.MSG.GET.<stream>` and
  `$JS.API.STREAM.DELETE.<stream>`; the chunk bytes the snapshot client
  receives are observed through the public `Nats.JetStream.Snapshot.Host` seam
  wrapped around `JetStreamAdmin.snapshotHost` and handed unchanged to
  `restoreStream`, while the host events record every request, publish and
  subscription release. The fake-host controls touch only the local
  `Snapshot.Host` seam. No mock broker, no external network, no fixed clock.
  Given: a fresh broker; the file-storage streams `AD20_SOURCE` over
  `ad20.source.>` and `AD20_EXISTING` over `ad20.existing.>`; four messages
  on `ad20.source.msg.<i>` (i = 0..3), each carrying a deterministic
  pseudo-random payload of over 768 bytes so the server's s2-compressed
  snapshot archive spans multiple 1024-byte chunks; one message on
  `ad20.existing.msg.0`; snapshot options
  `deliver_subject: "ad20.snapshot.reuse"`, `chunk_size: 1024`,
  `window_size: 1024` and `jsck: true`; snapshot and restore configurations
  renamed from `AD20_SOURCE` to `AD20_CORRUPT`, `AD20_COMPLETE` and
  `AD20_TRUNCATED`; the literal non-archive chunk
  `["not-a-snapshot-archive"]`; and a proper prefix of the captured valid
  snapshot chunks (the last chunk dropped).
  When: one live invocation creates `AD20_SOURCE` and `AD20_EXISTING`,
  publishes the fixture messages and polls `infoStream` to the stored counts,
  reads the existing stream's info and stored message, snapshots the unknown
  stream `AD20_UNKNOWN` into the delivery subject, snapshots `AD20_SOURCE`
  into the same delivery subject while capturing the chunks, attempts to
  restore the captured chunks into the existing stream `AD20_EXISTING`,
  re-reads the existing stream's info and stored message, deletes
  `AD20_SOURCE`, attempts a corrupt restore into `AD20_CORRUPT` and a complete
  restore into `AD20_COMPLETE` then deletes `AD20_COMPLETE`, attempts a
  truncated restore into `AD20_TRUNCATED` and then restores the complete
  captured chunks into `AD20_TRUNCATED`; in the same process the fake-host
  controls run the public client over deterministic scripted requests and
  delivery arrivals.
  Then: the unknown-stream snapshot is `.error (.apiError error)` with the
  server's stream-not-found `code` 404, `err_code` 10059 and description
  `stream not found`, releases its delivery subscription once, and the same
  delivery subject serves the subsequent successful snapshot control whose
  typed completion reports the source config and state with at least two
  chunks and matching chunk and byte counts; the existing-stream restore is
  `.error (.apiError error)` with the server's stream-exists `code` 400,
  `err_code` 10130 and description, with only the direct restore request
  recorded and no chunk publication, while the existing stream's state, config
  and stored message remain unchanged; the corrupt restore and the truncated
  restore are each `.error (.apiError error)` with a non-empty description
  arriving on the server reply path recorded below, leave no stream created,
  and the complete restores into `AD20_COMPLETE` and `AD20_TRUNCATED` succeed
  with matching chunk and byte counts and restored stream state; the fake-host
  controls report `.protocolStatus` with exact code and description for
  non-204 terminal statuses (408 `No Flow Response`, 500 checksum mismatch and
  400 abort), `.incomplete (.timedOut timeoutMs)` distinct from
  `.incomplete .ended`, `.malformed` for malformed direct/chunk/final replies,
  invalid acknowledgement reply subjects and status headers on data chunks,
  `.transport` distinct from `.request`, and exactly one `unsubscribe` per
  snapshot exit path while a failed subscribe releases nothing. Observed
  server reply paths for nats-server v2.15.3 are recorded at the assertions
  below. A malformed reply, transport failure, non-answer or wrong-typed error
  is a setup failure or failed relation, not a claim of the stated outcome. A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1; a passing run prints one `PASS` line and exits 0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Error
import Nats.JetStream.Get
import Nats.JetStream.Snapshot
import Nats.Headers
import Nats.Wire
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD20Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: snapshot and restore surface typed errors for unknown streams, existing streams and corrupt or truncated chunk sources while complete controls succeed and snapshot subscriptions are released exactly once"

/-- The source stream that is snapshotted for the complete-restore controls. -/
private def sourceName : String := "AD20_SOURCE"

/-- The existing stream a restore attempt must not modify. -/
private def existingName : String := "AD20_EXISTING"

/-- The stream name an unknown-stream snapshot addresses. -/
private def unknownName : String := "AD20_UNKNOWN"

/-- The stream name a corrupt-chunk restore addresses. -/
private def corruptName : String := "AD20_CORRUPT"

/-- The fresh stream a complete-snapshot restore control addresses. -/
private def completeName : String := "AD20_COMPLETE"

/-- The stream name a truncated-chunk restore addresses. -/
private def truncatedName : String := "AD20_TRUNCATED"

/-- The caller-supplied snapshot delivery subject reused after the
unknown-stream refusal. -/
private def reuseDeliver : String := "ad20.snapshot.reuse"

/-- The number of fixture messages in `AD20_SOURCE`. -/
private def fixtureMessageCount : Nat := 4

/-- The snapshot chunk and window size, small enough to force multiple chunks
for the fixture's payload. -/
private def snapshotChunkSize : Nat := 1024

/-- The subject of the `i`-th source fixture message. -/
private def fixtureSubject (i : Nat) : String := s!"ad20.source.msg.{i}"

/-- The number of pseudo-random bytes appended to each source fixture
payload. -/
private def fixturePayloadBytes : Nat := 768

/-- The payload of the `i`-th source fixture message: a distinct prefix and
deterministic pseudo-random bytes, so the server's s2-compressed snapshot
archive spans multiple 1024-byte chunks. -/
private def fixturePayload (i : Nat) : ByteArray :=
  let header := (s!"ad20-payload-{i}:").toUTF8
  let rec build : Nat → UInt64 → ByteArray → ByteArray
    | 0, _, bytes => bytes
    | n + 1, state, bytes =>
      let x := state ^^^ (state <<< 13)
      let x := x ^^^ (x >>> 7)
      let x := x ^^^ (x <<< 17)
      build n x (bytes.push (UInt8.ofNat (x % 256).toNat))
  build fixturePayloadBytes (UInt64.ofNat (i * 2654435761 + 1)) header

/-- The existing stream's single fixture message subject. -/
private def existingSubject : String := "ad20.existing.msg.0"

/-- The existing stream's single fixture message payload. -/
private def existingPayload : ByteArray := "ad20-existing-message".toUTF8

/-- The corrupt restore chunk source: literal bytes that are not a snapshot
archive. -/
private def corruptChunks : Array ByteArray :=
  #["not-a-snapshot-archive".toUTF8]

/-- The source stream's configuration JSON. -/
private def sourceConfigJson : String :=
  "{\"name\":\"AD20_SOURCE\",\"subjects\":[\"ad20.source.>\"],\"storage\":\"file\"}"

/-- The existing stream's configuration JSON. -/
private def existingConfigJson : String :=
  "{\"name\":\"AD20_EXISTING\",\"subjects\":[\"ad20.existing.>\"],\"storage\":\"file\"}"

/-- The transport error type this driver's live host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- An administration client over the example's LeanIn host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- A snapshot/restore client over the example's LeanIn bridge. -/
private abbrev SnapshotClient := Nats.JetStream.Snapshot.Client TransportError

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why a snapshot or restore operation produced no completion, in words. -/
private def describeSnapshotError {transportError : Type} [Repr transportError] :
    Snapshot.Error transportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .protocolStatus code description => s!"protocol status {code}: {description}"
  | .incomplete (.timedOut timeoutMs) =>
    s!"incomplete: the bounded receive elapsed after {timeoutMs} ms"
  | .incomplete .ended => "incomplete: the delivery subscription ended"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `observed` is at least `minimum`. -/
private def checkAtLeast (label : String) (minimum observed : Nat) :
    ExceptT String IO Unit :=
  if observed >= minimum then
    pure ()
  else
    throw s!"{label}: expected at least {minimum}, observed {observed}"

/-- Require a snapshot result to carry the typed API error and return it. -/
private def expectSnapshotApiError {transportError : Type} [Repr transportError]
    (label : String)
    (result : Except (Snapshot.Error transportError) Snapshot.SnapshotCompletion) :
    ExceptT String IO ApiError := do
  match result with
  | .error (.apiError error) => pure error
  | .error error =>
    throw s!"{label}: expected .error (.apiError ...), observed {describeSnapshotError error}"
  | .ok completion =>
    throw s!"{label}: expected .error (.apiError ...), observed a completion with \
      {completion.chunks} chunks and {completion.bytes} bytes"

/-- Require a restore result to carry the typed API error and return it. -/
private def expectRestoreApiError {transportError : Type} [Repr transportError]
    (label : String)
    (result : Except (Snapshot.Error transportError) Snapshot.RestoreCompletion) :
    ExceptT String IO ApiError := do
  match result with
  | .error (.apiError error) => pure error
  | .error error =>
    throw s!"{label}: expected .error (.apiError ...), observed {describeSnapshotError error}"
  | .ok completion =>
    throw s!"{label}: expected .error (.apiError ...), observed a completion with \
      {completion.chunks} chunks and {completion.bytes} bytes"

/-- Bind an API error's `code`, `err_code` and either its exact `description`
or just that the description is non-empty. -/
private def checkApiErrorFields (label : String) (error : ApiError)
    (expectedCode : Int) (expectedErrCode : Option UInt16)
    (expectedDescription : Option String := none) : ExceptT String IO Unit := do
  checkEq s!"{label} error code" expectedCode error.code
  checkEq s!"{label} error err_code" expectedErrCode error.err_code
  match expectedDescription with
  | some description =>
    checkEq s!"{label} error description" (some description) error.description
  | none =>
    match error.description with
    | some text =>
      if text.isEmpty then
        throw s!"{label}: expected a non-empty error description, observed {repr error.description}"
    | none =>
      throw s!"{label}: expected a non-empty error description, observed none"

/-! ## Deterministic fake-host controls -/

/-- The synthetic configuration a fake snapshot response reports and a fake
restore request carries. -/
private def fakeConfig : StreamConfig :=
  { name := "ORDERS"
    subjects := #["orders.>"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 120000000000 }

/-- The stream config JSON a fake snapshot or create response carries. -/
private def fakeConfigJson : String :=
  "{\"name\":\"ORDERS\",\"subjects\":[\"orders.>\"]}"

/-- The stream state JSON a fake snapshot or create response carries. -/
private def fakeStateJson : String :=
  "{\"messages\":2,\"bytes\":8,\"first_seq\":1,\"last_seq\":2,\"consumer_count\":0,\"first_ts\":\"2026-11-29T10:05:01Z\",\"last_ts\":\"2026-11-29T10:05:02Z\"}"

private def snapshotType : String :=
  "io.nats.jetstream.api.v1.stream_snapshot_response"

private def restoreType : String :=
  "io.nats.jetstream.api.v1.stream_restore_response"

private def createType : String :=
  "io.nats.jetstream.api.v1.stream_create_response"

/-- A server-shaped snapshot success direct response. -/
private def fakeSnapshotSuccessJson : String :=
  "{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++ fakeConfigJson ++
    ",\"state\":" ++ fakeStateJson ++ "}"

/-- A server-shaped direct restore response naming `deliverSubject`. -/
private def fakeRestoreDirectJson (deliverSubject : String) : String :=
  "{\"type\":\"" ++ restoreType ++ "\",\"deliver_subject\":\"" ++ deliverSubject ++ "\"}"

/-- A server-shaped stream-create success response. -/
private def fakeCreateSuccessJson : String :=
  "{\"type\":\"" ++ createType ++ "\",\"config\":" ++ fakeConfigJson ++
    ",\"created\":\"2026-11-29T10:05:00Z\",\"state\":" ++ fakeStateJson ++
    ",\"ts\":\"2026-11-29T10:05:01Z\",\"did_create\":true}"

/-- A server-shaped error envelope carrying `error` under `responseType`. -/
private def apiErrorEnvelope (responseType : String) (error : ApiError) : String :=
  "{\"type\":\"" ++ responseType ++ "\",\"error\":" ++
    (Nats.JetStream.ApiError.toJson error).compress ++ "}"

private def fakeStreamNotFound : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

private def fakeRestoreFailed : ApiError :=
  { code := 500, err_code := some 10055, description := some "stream restore failed" }

/-- A fake delivery message carrying `payload`, an optional reply subject and
an optional header block. -/
private def fakeMessage (payload : ByteArray) (reply : Option String := none)
    (headers : Option Nats.Headers.HeaderBlock := none) : Nats.Msg :=
  { subject := Nats.Wire.viewOfString "orders.snap"
    reply := reply.map Nats.Wire.viewOfString
    headers := headers
    payload := Nats.Wire.viewOfBytes payload }

/-- A fake empty terminal message with an optional header block. -/
private def fakeTerminal (headers : Option Nats.Headers.HeaderBlock := none) :
    Nats.Msg :=
  fakeMessage ByteArray.empty (headers := headers)

/-- A fake header block carrying only a status code and description. -/
private def fakeStatus (code : Nat) (description : String) :
    Nats.Headers.HeaderBlock :=
  { status := some { code := code, description := Nats.Wire.viewOfString description } }

/-- One host call, recorded in the order it was made. -/
private inductive FakeEvent where
  | subscribe (subject : String)
  | request (exchange : Snapshot.Exchange)
  | publish (subject : String) (payload : ByteArray)
  | nextWithin (timeoutMs : Nat)
  | unsubscribe
  deriving Repr, DecidableEq, BEq

/-- One scripted answer to a fake host request. -/
private inductive RequestAnswer where
  | transport (error : String)
  | result (result : Nats.RequestResult)

/-- One scripted answer to a fake bounded receive. -/
private inductive NextAnswer where
  | transport (error : String)
  | arrival (arrival : Snapshot.Arrival)

/-- A fake direct reply carrying `text` as its payload. -/
private def replyAnswer (text : String) : RequestAnswer :=
  .result (.ok (fakeMessage text.toUTF8))

/-- A deterministic recording fake host: request answers and arrivals are
popped from their scripts, every call is recorded, and publish, subscribe and
unsubscribe outcomes are configured up front. -/
private structure Fake where
  events : IO.Ref (List FakeEvent)
  requests : IO.Ref (List RequestAnswer)
  arrivals : IO.Ref (List NextAnswer)
  publishError : Option String := none
  subscribeError : Option String := none
  unsubscribeResult : Except String Unit := .ok ()

namespace Fake

/-- Create a fake host with the given scripts and configured failures. -/
private def create
    (requests : List RequestAnswer := [])
    (arrivals : List NextAnswer := [])
    (publishError : Option String := none)
    (subscribeError : Option String := none)
    (unsubscribeResult : Except String Unit := .ok ()) :
    IO Fake := do
  let events ← IO.mkRef ([] : List FakeEvent)
  let requestsRef ← IO.mkRef requests
  let arrivalsRef ← IO.mkRef arrivals
  pure
    { events := events
      requests := requestsRef
      arrivals := arrivalsRef
      publishError := publishError
      subscribeError := subscribeError
      unsubscribeResult := unsubscribeResult }

/-- The transport host the client exercises. -/
private def host (fake : Fake) : Snapshot.Host String :=
  { request := fun exchange => do
      fake.events.modify (fun recorded => recorded ++ [.request exchange])
      let answers ← fake.requests.get
      match answers with
      | [] => return .error "no scripted request answer"
      | answer :: rest =>
        fake.requests.set rest
        match answer with
        | .transport error => return .error error
        | .result result => return .ok result
    publish := fun subject payload => do
      fake.events.modify (fun recorded => recorded ++ [.publish subject payload])
      match fake.publishError with
      | some error => return .error error
      | none => return .ok ()
    subscribe := fun subject => do
      fake.events.modify (fun recorded => recorded ++ [.subscribe subject])
      match fake.subscribeError with
      | some error => return .error error
      | none =>
        let subscription : Snapshot.Subscription String :=
          { nextWithin := fun timeoutMs => do
              fake.events.modify (fun recorded => recorded ++ [.nextWithin timeoutMs])
              let answers ← fake.arrivals.get
              match answers with
              | [] => return .error "no scripted arrival"
              | answer :: rest =>
                fake.arrivals.set rest
                match answer with
                | .transport error => return .error error
                | .arrival arrival => return .ok arrival
            unsubscribe := do
              fake.events.modify (fun recorded => recorded ++ [.unsubscribe])
              match fake.unsubscribeResult with
              | .error error => return .error error
              | .ok () => return .ok () }
        return .ok subscription }

end Fake

/-- Run `snapshotStream` over `fake` and return its outcome and recorded host
calls. -/
private def runFakeSnapshot (fake : Fake) (stream : String)
    (options : Snapshot.SnapshotOptions := { deliver_subject := "orders.snap" })
    (timeoutMs : Nat := 4321) :
    IO (Except (Snapshot.Error String) Snapshot.SnapshotCompletion × List FakeEvent) := do
  let client : Snapshot.Client String :=
    { host := fake.host, timeoutMs := timeoutMs }
  let result ← Snapshot.snapshotStream client stream options
  let events ← fake.events.get
  pure (result, events)

/-- Run `restoreStream` over `fake` and return its outcome and recorded host
calls. -/
private def runFakeRestore (fake : Fake) (stream : String)
    (options : Snapshot.RestoreOptions) (timeoutMs : Nat := 4321) :
    IO (Except (Snapshot.Error String) Snapshot.RestoreCompletion × List FakeEvent) := do
  let client : Snapshot.Client String :=
    { host := fake.host, timeoutMs := timeoutMs }
  let result ← Snapshot.restoreStream client stream options
  let events ← fake.events.get
  pure (result, events)

/-- How many times a recorded event list called unsubscribe. -/
private def unsubscribeCalls (events : List FakeEvent) : Nat :=
  events.foldl (fun count event =>
    match event with
    | .unsubscribe => count + 1
    | _ => count) 0

/-- Whether the recorded calls ended with exactly one unsubscribe. -/
private def singleTrailingUnsubscribe (events : List FakeEvent) : Bool :=
  unsubscribeCalls events == 1 &&
    (match events.reverse with
     | .unsubscribe :: _ => true
     | _ => false)

/-- Require exactly one unsubscribe at the end of a snapshot exit path. -/
private def checkReleasedOnce (label : String) (events : List FakeEvent) :
    ExceptT String IO Unit := do
  checkEq s!"{label} unsubscribe count" 1 (unsubscribeCalls events)
  if !singleTrailingUnsubscribe events then
    throw s!"{label}: expected the subscription release to be the final event, \
      observed {repr events}"

/-- Whether any recorded call published a message. -/
private def hasPublish (events : List FakeEvent) : Bool :=
  events.any (fun event =>
    match event with
    | .publish _ _ => true
    | _ => false)

/-- The fake-host controls: every snapshot exit path and the restore error and
success shapes, over the local deterministic host with no network or clock. -/
private def fakeHostControls : ExceptT String IO Unit := do
  let ackSubject := "$JS.SNAPSHOT.ACK.ORDERS.nuid.3.1"
  let deliverSubject := "orders.restore.deliver"

  -- Success path: one acknowledged chunk, one reply-less trailing chunk, a
  -- 204 terminal message and exactly one release after the receives.
  let successFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [
      .arrival (.message (fakeMessage "abc".toUTF8 (reply := some ackSubject))),
      .arrival (.message (fakeMessage "defgh".toUTF8)),
      .arrival (.message (fakeTerminal (some (fakeStatus 204 ""))))])
  let (successResult, successEvents) ← runFakeSnapshot successFake "ORDERS"
  match successResult with
  | .ok completion =>
    checkEq "the fake snapshot success config name" "ORDERS" completion.config.name
    checkEq "the fake snapshot success chunk count" 2 completion.chunks
    checkEq "the fake snapshot success byte count" 8 completion.bytes
  | .error error =>
    throw s!"the fake snapshot success: expected a completion, observed {describeSnapshotError error}"
  match successEvents with
  | .subscribe "orders.snap" :: .request direct :: .nextWithin 4321 ::
      .publish publishedSubject publishedPayload :: .nextWithin 4321 ::
      .nextWithin 4321 :: .unsubscribe :: [] =>
    checkEq "the fake snapshot success request subject"
      "$JS.API.STREAM.SNAPSHOT.ORDERS" direct.subject
    checkEq "the fake snapshot success request timeout" 4321 direct.timeoutMs
    checkEq "the fake snapshot success ack subject" ackSubject publishedSubject
    checkEq "the fake snapshot success ack payload" ByteArray.empty publishedPayload
  | _ =>
    throw s!"the fake snapshot success event order: unexpected {repr successEvents}"

  -- Direct API error: stream not found, released once with no chunk receive.
  let apiErrorFake ← Fake.create
    (requests := [replyAnswer (apiErrorEnvelope snapshotType fakeStreamNotFound)])
  let (apiErrorResult, apiErrorEvents) ← runFakeSnapshot apiErrorFake "ORDERS"
  let apiError ← expectSnapshotApiError "the fake snapshot direct API error" apiErrorResult
  checkApiErrorFields "the fake snapshot direct API error" apiError 404 (some 10059)
    (some "stream not found")
  match apiErrorEvents with
  | .subscribe "orders.snap" :: .request direct :: .unsubscribe :: [] =>
    checkEq "the fake snapshot direct API error request subject"
      "$JS.API.STREAM.SNAPSHOT.ORDERS" direct.subject
    checkEq "the fake snapshot direct API error request timeout" 4321 direct.timeoutMs
  | _ =>
    throw s!"the fake snapshot direct API error event order: unexpected {repr apiErrorEvents}"
  checkReleasedOnce "the fake snapshot direct API error" apiErrorEvents

  -- Terminal 408 No Flow Response after acknowledging a chunk.
  let status408Fake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [
      .arrival (.message (fakeMessage "abc".toUTF8 (reply := some ackSubject))),
      .arrival (.message (fakeTerminal (some (fakeStatus 408 "No Flow Response"))))])
  let (status408Result, status408Events) ← runFakeSnapshot status408Fake "ORDERS"
  match status408Result with
  | .error (.protocolStatus code description) =>
    checkEq "the fake snapshot 408 protocol status code" 408 code
    checkEq "the fake snapshot 408 protocol status description" "No Flow Response" description
  | .error error =>
    throw s!"the fake snapshot 408 protocol status: expected .error (.protocolStatus 408 ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot 408 protocol status: expected .error (.protocolStatus 408 ...), observed a completion"
  match status408Events with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 ::
      .publish publishedSubject publishedPayload :: .nextWithin 4321 ::
      .unsubscribe :: [] =>
    checkEq "the fake snapshot 408 ack subject" ackSubject publishedSubject
    checkEq "the fake snapshot 408 ack payload" ByteArray.empty publishedPayload
  | _ =>
    throw s!"the fake snapshot 408 protocol status event order: unexpected {repr status408Events}"
  checkReleasedOnce "the fake snapshot 408 protocol status" status408Events

  -- Terminal 500 checksum/abort-style server failure.
  let status500Fake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [
      .arrival (.message (fakeTerminal
        (some (fakeStatus 500 "snapshot failed: checksum mismatch"))))])
  let (status500Result, status500Events) ← runFakeSnapshot status500Fake "ORDERS"
  match status500Result with
  | .error (.protocolStatus code description) =>
    checkEq "the fake snapshot 500 protocol status code" 500 code
    checkEq "the fake snapshot 500 protocol status description"
      "snapshot failed: checksum mismatch" description
  | .error error =>
    throw s!"the fake snapshot 500 protocol status: expected .error (.protocolStatus 500 ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot 500 protocol status: expected .error (.protocolStatus 500 ...), observed a completion"
  match status500Events with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot 500 protocol status event order: unexpected {repr status500Events}"
  checkReleasedOnce "the fake snapshot 500 protocol status" status500Events

  -- Terminal 400 abort status, distinct from success.
  let status400Fake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [
      .arrival (.message (fakeTerminal
        (some (fakeStatus 400 "snapshot aborted: corrupt record"))))])
  let (status400Result, status400Events) ← runFakeSnapshot status400Fake "ORDERS"
  match status400Result with
  | .error (.protocolStatus code description) =>
    checkEq "the fake snapshot 400 protocol status code" 400 code
    checkEq "the fake snapshot 400 protocol status description"
      "snapshot aborted: corrupt record" description
  | .error error =>
    throw s!"the fake snapshot 400 protocol status: expected .error (.protocolStatus 400 ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot 400 protocol status: expected .error (.protocolStatus 400 ...), observed a completion"
  match status400Events with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot 400 protocol status event order: unexpected {repr status400Events}"
  checkReleasedOnce "the fake snapshot 400 protocol status" status400Events

  -- Bounded receive timeout, distinct from an ended subscription.
  let timeoutFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival .silent])
  let (timeoutResult, timeoutEvents) ← runFakeSnapshot timeoutFake "ORDERS"
  match timeoutResult with
  | .error (.incomplete (.timedOut timeoutMs)) =>
    checkEq "the fake snapshot timeout bound" 4321 timeoutMs
  | .error error =>
    throw s!"the fake snapshot timeout: expected .error (.incomplete (.timedOut 4321)), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot timeout: expected .error (.incomplete (.timedOut 4321)), observed a completion"
  match timeoutEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot timeout event order: unexpected {repr timeoutEvents}"
  checkReleasedOnce "the fake snapshot timeout" timeoutEvents

  let endedFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival .ended])
  let (endedResult, endedEvents) ← runFakeSnapshot endedFake "ORDERS"
  match endedResult with
  | .error (.incomplete .ended) => pure ()
  | .error error =>
    throw s!"the fake snapshot ended: expected .error (.incomplete .ended), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot ended: expected .error (.incomplete .ended), observed a completion"
  match endedEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot ended event order: unexpected {repr endedEvents}"
  checkReleasedOnce "the fake snapshot ended" endedEvents

  -- Malformed direct reply.
  let malformedDirectFake ← Fake.create (requests := [replyAnswer "not-json"])
  let (malformedDirectResult, malformedDirectEvents) ←
    runFakeSnapshot malformedDirectFake "ORDERS"
  match malformedDirectEvents with
  | .subscribe _ :: .request direct :: .unsubscribe :: [] =>
    match malformedDirectResult with
    | .error (.malformed _) => pure ()
    | .error error =>
      throw s!"the fake snapshot malformed direct reply: expected .error (.malformed ...), observed {describeSnapshotError error}"
    | .ok _ =>
      throw "the fake snapshot malformed direct reply: expected .error (.malformed ...), observed a completion"
    checkEq "the fake snapshot malformed direct reply request timeout" 4321 direct.timeoutMs
    checkReleasedOnce "the fake snapshot malformed direct reply" malformedDirectEvents
  | _ =>
    throw s!"the fake snapshot malformed direct reply event order: unexpected {repr malformedDirectEvents}"

  -- Malformed data chunk with a wildcard acknowledgement reply subject.
  let badAckFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival (.message (fakeMessage "abc".toUTF8 (reply := some "orders.*")))])
  let (badAckResult, badAckEvents) ← runFakeSnapshot badAckFake "ORDERS"
  match badAckResult with
  | .error (.malformed _) => pure ()
  | .error error =>
    throw s!"the fake snapshot invalid ack reply subject: expected .error (.malformed ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot invalid ack reply subject: expected .error (.malformed ...), observed a completion"
  match badAckEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] => pure ()
  | _ =>
    throw s!"the fake snapshot invalid ack reply subject event order: unexpected {repr badAckEvents}"
  checkReleasedOnce "the fake snapshot invalid ack reply subject" badAckEvents

  -- Malformed data chunk with an empty acknowledgement reply subject.
  let emptyAckFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival (.message (fakeMessage "abc".toUTF8 (reply := some "")))])
  let (emptyAckResult, emptyAckEvents) ← runFakeSnapshot emptyAckFake "ORDERS"
  match emptyAckResult with
  | .error (.malformed _) => pure ()
  | .error error =>
    throw s!"the fake snapshot empty ack reply subject: expected .error (.malformed ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot empty ack reply subject: expected .error (.malformed ...), observed a completion"
  match emptyAckEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot empty ack reply subject event order: unexpected {repr emptyAckEvents}"
  checkReleasedOnce "the fake snapshot empty ack reply subject" emptyAckEvents

  -- Malformed data chunk carrying a terminal status header.
  let chunkStatusFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [
      .arrival (.message (fakeMessage "abc".toUTF8 (reply := some ackSubject)
        (headers := some (fakeStatus 204 ""))))])
  let (chunkStatusResult, chunkStatusEvents) ← runFakeSnapshot chunkStatusFake "ORDERS"
  match chunkStatusResult with
  | .error (.malformed _) => pure ()
  | .error error =>
    throw s!"the fake snapshot chunk status header: expected .error (.malformed ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot chunk status header: expected .error (.malformed ...), observed a completion"
  match chunkStatusEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 :: .unsubscribe :: [] =>
    pure ()
  | _ =>
    throw s!"the fake snapshot chunk status header event order: unexpected {repr chunkStatusEvents}"
  checkReleasedOnce "the fake snapshot chunk status header" chunkStatusEvents

  -- Transport failure on the direct request.
  let transportFake ← Fake.create (requests := [.transport "socket closed"])
  let (transportResult, transportEvents) ← runFakeSnapshot transportFake "ORDERS"
  match transportResult with
  | .error (.transport "socket closed") => pure ()
  | .error error =>
    throw s!"the fake snapshot direct transport failure: expected .error (.transport \"socket closed\"), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot direct transport failure: expected .error (.transport \"socket closed\"), observed a completion"
  match transportEvents with
  | .subscribe _ :: .request _ :: .unsubscribe :: [] => pure ()
  | _ =>
    throw s!"the fake snapshot direct transport failure event order: unexpected {repr transportEvents}"
  checkReleasedOnce "the fake snapshot direct transport failure" transportEvents

  -- A settled request without an answer stays distinct from a transport failure.
  let requestTimeoutFake ← Fake.create (requests := [.result (.error .timeout)])
  let (requestTimeoutResult, requestTimeoutEvents) ← runFakeSnapshot requestTimeoutFake "ORDERS"
  match requestTimeoutResult with
  | .error (.request .timeout) => pure ()
  | .error error =>
    throw s!"the fake snapshot direct request timeout: expected .error (.request .timeout), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot direct request timeout: expected .error (.request .timeout), observed a completion"
  match requestTimeoutEvents with
  | .subscribe _ :: .request _ :: .unsubscribe :: [] => pure ()
  | _ =>
    throw s!"the fake snapshot direct request timeout event order: unexpected {repr requestTimeoutEvents}"
  checkReleasedOnce "the fake snapshot direct request timeout" requestTimeoutEvents

  -- Acknowledgement publish failure stops the receive loop and releases once.
  let publishFailFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival (.message (fakeMessage "abc".toUTF8 (reply := some ackSubject)))])
    (publishError := some "publish failed")
  let (publishFailResult, publishFailEvents) ← runFakeSnapshot publishFailFake "ORDERS"
  match publishFailResult with
  | .error (.transport "publish failed") => pure ()
  | .error error =>
    throw s!"the fake snapshot ack publish failure: expected .error (.transport \"publish failed\"), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot ack publish failure: expected .error (.transport \"publish failed\"), observed a completion"
  match publishFailEvents with
  | .subscribe "orders.snap" :: .request _ :: .nextWithin 4321 ::
      .publish publishedSubject publishedPayload :: .unsubscribe :: [] =>
    checkEq "the fake snapshot ack publish failure subject" ackSubject publishedSubject
    checkEq "the fake snapshot ack publish failure payload" ByteArray.empty publishedPayload
    checkReleasedOnce "the fake snapshot ack publish failure" publishFailEvents
  | _ =>
    throw s!"the fake snapshot ack publish failure event order: unexpected {repr publishFailEvents}"

  -- A failed subscribe performs no request and releases nothing.
  let subscribeFailFake ← Fake.create (subscribeError := some "subscribe refused")
  let (subscribeFailResult, subscribeFailEvents) ←
    runFakeSnapshot subscribeFailFake "ORDERS"
  match subscribeFailResult with
  | .error (.transport "subscribe refused") => pure ()
  | .error error =>
    throw s!"the fake snapshot subscribe failure: expected .error (.transport \"subscribe refused\"), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot subscribe failure: expected .error (.transport \"subscribe refused\"), observed a completion"
  checkEq "the fake snapshot subscribe failure event order"
    [FakeEvent.subscribe "orders.snap"] subscribeFailEvents
  checkEq "the fake snapshot subscribe failure unsubscribe count" 0
    (unsubscribeCalls subscribeFailEvents)

  -- A release failure after a successful snapshot becomes a transport error;
  -- after a primary API error the primary error is preserved.
  let releaseFailFake ← Fake.create
    (requests := [replyAnswer fakeSnapshotSuccessJson])
    (arrivals := [.arrival (.message (fakeTerminal (some (fakeStatus 204 ""))))])
    (unsubscribeResult := .error "release failed")
  let (releaseFailResult, releaseFailEvents) ← runFakeSnapshot releaseFailFake "ORDERS"
  match releaseFailResult with
  | .error (.transport "release failed") => pure ()
  | .error error =>
    throw s!"the fake snapshot release failure: expected .error (.transport \"release failed\"), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake snapshot release failure: expected .error (.transport \"release failed\"), observed a completion"
  checkReleasedOnce "the fake snapshot release failure" releaseFailEvents

  let primaryReleaseFake ← Fake.create
    (requests := [replyAnswer (apiErrorEnvelope snapshotType fakeStreamNotFound)])
    (unsubscribeResult := .error "release failed")
  let (primaryReleaseResult, primaryReleaseEvents) ←
    runFakeSnapshot primaryReleaseFake "ORDERS"
  let primaryReleaseError ←
    expectSnapshotApiError "the fake snapshot primary error with release failure"
      primaryReleaseResult
  checkApiErrorFields "the fake snapshot primary error with release failure"
    primaryReleaseError 404 (some 10059) (some "stream not found")
  checkReleasedOnce "the fake snapshot primary error with release failure"
    primaryReleaseEvents

  -- Restore success: direct response, two acknowledged chunks and the final
  -- stream-create response on the server-returned deliver subject.
  let restoreFake ← Fake.create
    (requests := [
      replyAnswer (fakeRestoreDirectJson deliverSubject),
      replyAnswer "",
      replyAnswer "",
      replyAnswer fakeCreateSuccessJson])
  let restoreOptions : Snapshot.RestoreOptions :=
    { config := fakeConfig, chunks := #["abc".toUTF8, "defgh".toUTF8] }
  let (restoreResult, restoreEvents) ←
    runFakeRestore restoreFake "ORDERS" restoreOptions
  match restoreResult with
  | .ok completion =>
    checkEq "the fake restore success config name" "ORDERS" completion.response.config.name
    checkEq "the fake restore success chunk count" 2 completion.chunks
    checkEq "the fake restore success byte count" 8 completion.bytes
  | .error error =>
    throw s!"the fake restore success: expected a completion, observed {describeSnapshotError error}"
  match restoreEvents with
  | .request direct :: .request chunk1 :: .request chunk2 :: .request final :: [] =>
    checkEq "the fake restore success direct subject"
      "$JS.API.STREAM.RESTORE.ORDERS" direct.subject
    checkEq "the fake restore success direct timeout" 4321 direct.timeoutMs
    checkEq "the fake restore success first chunk subject" deliverSubject chunk1.subject
    checkEq "the fake restore success first chunk payload" "abc".toUTF8 chunk1.payload
    checkEq "the fake restore success second chunk subject" deliverSubject chunk2.subject
    checkEq "the fake restore success second chunk payload" "defgh".toUTF8 chunk2.payload
    checkEq "the fake restore success terminator subject" deliverSubject final.subject
    checkEq "the fake restore success terminator payload" ByteArray.empty final.payload
  | _ =>
    throw s!"the fake restore success event order: unexpected {repr restoreEvents}"

  -- Restore malformed chunk reply stops before the remaining chunk and the
  -- terminator.
  let restoreBadChunkFake ← Fake.create
    (requests := [
      replyAnswer (fakeRestoreDirectJson deliverSubject),
      replyAnswer "not-json"])
  let (restoreBadChunkResult, restoreBadChunkEvents) ←
    runFakeRestore restoreBadChunkFake "ORDERS" restoreOptions
  match restoreBadChunkResult with
  | .error (.malformed _) => pure ()
  | .error error =>
    throw s!"the fake restore malformed chunk reply: expected .error (.malformed ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake restore malformed chunk reply: expected .error (.malformed ...), observed a completion"
  match restoreBadChunkEvents with
  | .request direct :: .request chunk1 :: [] =>
    checkEq "the fake restore malformed chunk reply direct subject"
      "$JS.API.STREAM.RESTORE.ORDERS" direct.subject
    checkEq "the fake restore malformed chunk reply chunk subject"
      deliverSubject chunk1.subject
    checkEq "the fake restore malformed chunk reply chunk payload" "abc".toUTF8 chunk1.payload
  | _ =>
    throw s!"the fake restore malformed chunk reply event order: unexpected {repr restoreBadChunkEvents}"

  -- Restore malformed final reply.
  let restoreBadFinalFake ← Fake.create
    (requests := [
      replyAnswer (fakeRestoreDirectJson deliverSubject),
      replyAnswer "",
      replyAnswer "",
      replyAnswer "not-json"])
  let (restoreBadFinalResult, restoreBadFinalEvents) ←
    runFakeRestore restoreBadFinalFake "ORDERS" restoreOptions
  match restoreBadFinalResult with
  | .error (.malformed _) => pure ()
  | .error error =>
    throw s!"the fake restore malformed final reply: expected .error (.malformed ...), observed {describeSnapshotError error}"
  | .ok _ =>
    throw "the fake restore malformed final reply: expected .error (.malformed ...), observed a completion"
  match restoreBadFinalEvents with
  | .request direct :: .request chunk1 :: .request chunk2 :: .request final :: [] =>
    checkEq "the fake restore malformed final reply direct subject"
      "$JS.API.STREAM.RESTORE.ORDERS" direct.subject
    checkEq "the fake restore malformed final reply first chunk payload" "abc".toUTF8 chunk1.payload
    checkEq "the fake restore malformed final reply second chunk payload" "defgh".toUTF8 chunk2.payload
    checkEq "the fake restore malformed final reply terminator payload" ByteArray.empty final.payload
  | _ =>
    throw s!"the fake restore malformed final reply event order: unexpected {repr restoreBadFinalEvents}"

  -- Restore chunk API error stops before the remaining chunk and terminator.
  let restoreChunkErrorFake ← Fake.create
    (requests := [
      replyAnswer (fakeRestoreDirectJson deliverSubject),
      replyAnswer (apiErrorEnvelope createType fakeRestoreFailed)])
  let (restoreChunkErrorResult, restoreChunkErrorEvents) ←
    runFakeRestore restoreChunkErrorFake "ORDERS" restoreOptions
  let restoreChunkError ←
    expectRestoreApiError "the fake restore chunk API error" restoreChunkErrorResult
  checkApiErrorFields "the fake restore chunk API error" restoreChunkError 500 (some 10055)
    (some "stream restore failed")
  match restoreChunkErrorEvents with
  | .request direct :: .request chunk1 :: [] =>
    checkEq "the fake restore chunk API error direct subject"
      "$JS.API.STREAM.RESTORE.ORDERS" direct.subject
    checkEq "the fake restore chunk API error chunk subject"
      deliverSubject chunk1.subject
    checkEq "the fake restore chunk API error chunk payload" "abc".toUTF8 chunk1.payload
  | _ =>
    throw s!"the fake restore chunk API error event order: unexpected {repr restoreChunkErrorEvents}"

/-! ## Live scenario -/

/-- Decode a stream config fixture through the public JSON boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Require a stream create result to be `.ok`. -/
private def createStreamOk (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Require an `infoStream` result to be `.ok`. -/
private def infoStreamOk (client : AdminClient) (label stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .ok info => pure info
  | .error error => throw s!"{label}: the stream info failed: {describeError error}"

/-- Read one stored message by sequence and require `.ok`. -/
private def getMessageOk (client : AdminClient) (label stream : String)
    (seq : Nat) : ExceptT String IO Get.StoredMessage := do
  match ← Nats.JetStream.Admin.Client.getMessage client stream
      { seq := some (UInt64.ofNat seq) } with
  | .ok stored => pure stored
  | .error error => throw s!"{label}: the message get failed: {describeError error}"

/-- Delete a stream and require the server's success. -/
private def deleteStreamOk (client : AdminClient) (label stream : String) :
    ExceptT String IO Unit := do
  match ← Nats.JetStream.Admin.Client.deleteStream client stream with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw s!"{label}: expected success, observed {repr response}"
  | .error error => throw s!"{label}: the stream delete failed: {describeError error}"

/-- Require a stream to be absent, with the server's stream-not-found error. -/
private def checkStreamAbsent (client : AdminClient) (label stream : String) :
    ExceptT String IO Unit := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .error (.apiError error) =>
    checkApiErrorFields label error 404 (some 10059) (some "stream not found")
  | .error error =>
    throw s!"{label}: expected .error (.apiError 404 stream not found), observed {describeError error}"
  | .ok info =>
    throw s!"{label}: expected no stream, observed {repr info.config.name}"

/-- Poll `infoStream` until the stream reports the expected stored count, within
the monotonic deadline and attempt bound, sleeping 100 ms between attempts. -/
private def pollMessageCount (client : AdminClient) (label stream : String)
    (expected : Nat) (deadline : Nat) (maxAttempts : Nat) (boundMs : Nat) :
    ExceptT String IO Unit := do
  let mut attempt := 0
  let mut last := 0
  let mut reached := false
  while attempt < maxAttempts && !reached do
    if attempt > 0 then
      let now ← IO.monoMsNow
      if now >= deadline then
        throw s!"{label}: expected {expected} stored messages within {boundMs} ms, observed {last}"
      IO.sleep 100
    let info ← infoStreamOk client label stream
    last := info.state.messages
    if last == expected then reached := true
    attempt := attempt + 1
  if !reached then
    throw s!"{label}: expected {expected} stored messages within {maxAttempts} attempts, observed {last}"

/-- Compare two stream configurations ignoring the server's per-request
internal `metadata` entries. -/
private def checkConfigMatches (label : String) (expected observed : StreamConfig) :
    ExceptT String IO Unit :=
  checkEq label { expected with metadata := [] } { observed with metadata := [] }

/-- Require two stream states to agree on messages, bytes, sequence bounds and
timestamps. -/
private def checkStateMatches (label : String) (expected observed : Api.Stream.StreamState) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: messages" expected.messages observed.messages
  checkEq s!"{label}: bytes" expected.bytes observed.bytes
  checkEq s!"{label}: first_seq" expected.first_seq observed.first_seq
  checkEq s!"{label}: last_seq" expected.last_seq observed.last_seq
  checkEq s!"{label}: first_ts" expected.first_ts observed.first_ts
  checkEq s!"{label}: last_ts" expected.last_ts observed.last_ts

/-- One live host call, recorded in the order it was made. -/
private inductive LiveEvent where
  | subscribe (subject : String)
  | unsubscribe
  | request (subject : String) (payload : ByteArray)
  | publish (subject : String) (payload : ByteArray)
  deriving Repr, DecidableEq, BEq

/-- The live snapshot host over the LeanIn bridge that records every host call
and captures each data chunk's payload as the snapshot client receives it. -/
private def recordingHost (tcp : TransportBridge.Client)
    (chunks : IO.Ref (Array ByteArray))
    (events : IO.Ref (List LiveEvent)) :
    Snapshot.Host TransportError :=
  let base := JetStreamAdmin.snapshotHost tcp
  { request := fun exchange => do
      events.modify (fun recorded =>
        recorded ++ [.request exchange.subject exchange.payload])
      base.request exchange
    publish := fun subject payload => do
      events.modify (fun recorded => recorded ++ [.publish subject payload])
      base.publish subject payload
    subscribe := fun subject => do
      events.modify (fun recorded => recorded ++ [.subscribe subject])
      match ← base.subscribe subject with
      | .error error => pure (.error error)
      | .ok subscription =>
        pure (.ok {
          nextWithin := fun timeoutMs => do
            match ← subscription.nextWithin timeoutMs with
            | .ok (.message message) =>
              if message.payload.size > 0 then
                chunks.modify (fun current => current.push message.payload.toByteArray)
              pure (.ok (.message message))
            | .ok .silent => pure (.ok .silent)
            | .ok .ended => pure (.ok .ended)
            | .error error => pure (.error error)
          unsubscribe := do
            events.modify (fun recorded => recorded ++ [.unsubscribe])
            subscription.unsubscribe
        }) }

/-- Take and clear the recorded live host events. -/
private def drainEvents (events : IO.Ref (List LiveEvent)) : IO (List LiveEvent) := do
  let current ← events.get
  events.set []
  pure current

/-- Require a snapshot host frame: subscribe to the delivery subject, one
request on `requestSubject`, optionally only empty acknowledgement publishes
under `ackPrefix`, and one trailing release. -/
private def checkSnapshotFrame (label : String) (events : List LiveEvent)
    (deliverSubject requestSubject : String) (allowAcks : Bool)
    (ackPrefix : String := "$JS.SNAPSHOT.ACK.") : ExceptT String IO Unit := do
  match events with
  | .subscribe subject :: .request actualSubject _ :: rest =>
    checkEq s!"{label} subscribe subject" deliverSubject subject
    checkEq s!"{label} request subject" requestSubject actualSubject
    match rest.reverse with
    | .unsubscribe :: middleReverse =>
      let middle := middleReverse.reverse
      if !allowAcks then
        if !middle.isEmpty then
          throw s!"{label}: expected no host calls between the request and the release, \
            observed {repr middle}"
      else
        for event in middle do
          match event with
          | .publish publishedSubject publishedPayload =>
            if !publishedSubject.startsWith ackPrefix then
              throw s!"{label}: expected an acknowledgement subject under {repr ackPrefix}, \
                observed {repr publishedSubject}"
            if publishedPayload.size != 0 then
              throw s!"{label}: expected an empty acknowledgement payload, \
                observed {publishedPayload.size} bytes"
          | _ =>
            throw s!"{label}: expected only acknowledgement publishes between the request and \
              the release, observed {repr event}"
    | _ =>
      throw s!"{label}: expected the subscription release last, observed {repr events}"
  | _ =>
    throw s!"{label}: expected subscribe, request and release events, observed {repr events}"

/-- The request events of a live restore, as subject and payload size pairs. -/
private def restoreRequests (events : List LiveEvent) : List (String × Nat) :=
  events.filterMap (fun event =>
    match event with
    | .request subject payload => some (subject, payload.size)
    | _ => none)

/-- Require a live restore's recorded host calls to be only requests whose first
is the direct restore request for `stream`. -/
private def checkRestoreOnlyRequests (label : String) (events : List LiveEvent)
    (stream : String) : ExceptT String IO Unit := do
  let nonRequests := events.filter (fun event =>
    match event with
    | .request _ _ => false
    | _ => true)
  if !nonRequests.isEmpty then
    throw s!"{label}: expected only restore requests, observed unexpected calls {repr nonRequests}"
  match restoreRequests events with
  | (subject, _) :: _ =>
    checkEq s!"{label} direct request subject" s!"$JS.API.STREAM.RESTORE.{stream}" subject
  | [] =>
    throw s!"{label}: expected the direct restore request, observed no requests"

/-- The observed server reply path of a failed live restore: which request's
reply carried the error, derived from the recorded request sequence. -/
private def restoreFailurePath (events : List LiveEvent) : String :=
  match (restoreRequests events).reverse with
  | [] => "no request"
  | (subject, size) :: _ =>
    if subject.startsWith "$JS.API.STREAM.RESTORE." then
      "direct request"
    else if size == 0 then
      "final reply"
    else
      "chunk reply"

/-- Require a successful live restore's recorded requests: the direct restore
request, one request per chunk in order on the server-returned deliver subject
with the chunk payload sizes, and the empty terminator request. -/
private def checkRestoreSuccessEvents (label : String) (events : List LiveEvent)
    (stream : String) (chunks : Array ByteArray) : ExceptT String IO Unit := do
  checkRestoreOnlyRequests label events stream
  match restoreRequests events with
  | (_, _) :: rest =>
    checkEq s!"{label} server request count" (chunks.size + 1) rest.length
    let sizes := rest.map (fun pair => pair.2)
    let expectedSizes := (chunks.toList.map (fun chunk => chunk.size)) ++ [0]
    checkEq s!"{label} chunk payload sizes" expectedSizes sizes
    match rest with
    | (deliver, _) :: _ =>
      let deliverPrefix := s!"$JS.SNAPSHOT.RESTORE.{stream}."
      if !deliver.startsWith deliverPrefix then
        throw s!"{label}: expected the server-returned deliver subject to start with \
          {repr deliverPrefix}, observed {repr deliver}"
      if rest.any (fun pair => pair.1 != deliver) then
        throw s!"{label}: expected every chunk and the terminator on {repr deliver}, \
          observed {repr rest}"
    | [] =>
      throw s!"{label}: expected chunk requests after the direct restore request"
  | [] => pure ()

/-- Publish one fixture message through the bridge. -/
private def publishMessage (tcp : TransportBridge.Client) (label subject : String)
    (payload : ByteArray) : ExceptT String IO Unit := do
  match ← TransportBridge.Client.publish tcp subject payload none with
  | .ok () => pure ()
  | .error error => throw s!"{label}: the publish failed: {error.message}"

/-- Check one restored stored message against a fixture subject and payload. -/
private def checkRestoredMessage (client : AdminClient) (label stream : String)
    (seq : Nat) (expectedSubject : String) (expectedPayload : ByteArray) :
    ExceptT String IO Unit := do
  let stored ← getMessageOk client label stream seq
  checkEq s!"{label} subject" expectedSubject stored.subject
  checkEq s!"{label} payload" expectedPayload stored.data

/-- The live scenario: unknown stream, existing stream, corrupt and truncated
chunk sources with their controls, and the subscription release/reuse. -/
private def live (tcp : TransportBridge.Client) : ExceptT String IO Unit := do
  let admin := JetStreamAdmin.client tcp
  let sourceConfig ← decodeStreamConfig "the AD20_SOURCE fixture" sourceConfigJson
  let created ← createStreamOk admin "the AD20_SOURCE create" sourceConfig
  checkEq "the AD20_SOURCE create response name" sourceName created.config.name
  for i in List.range fixtureMessageCount do
    publishMessage tcp s!"the AD20 source message {i} publish" (fixtureSubject i)
      (fixturePayload i)
  match ← TransportBridge.Client.flush tcp with
  | .ok () => pure ()
  | .error error => throw s!"the AD20 publish flush failed: {error.message}"
  let deadline ← IO.monoMsNow
  pollMessageCount admin "the AD20 source count poll" sourceName fixtureMessageCount
    (deadline + 5000) 50 5000
  let sourceInfo ← infoStreamOk admin "the AD20 source info" sourceName
  checkEq "the AD20 source message count" fixtureMessageCount sourceInfo.state.messages

  let existingConfig ← decodeStreamConfig "the AD20_EXISTING fixture" existingConfigJson
  let existingCreated ← createStreamOk admin "the AD20_EXISTING create" existingConfig
  checkEq "the AD20_EXISTING create response name" existingName existingCreated.config.name
  publishMessage tcp "the AD20 existing message publish" existingSubject existingPayload
  match ← TransportBridge.Client.flush tcp with
  | .ok () => pure ()
  | .error error => throw s!"the AD20 existing publish flush failed: {error.message}"
  let existingDeadline ← IO.monoMsNow
  pollMessageCount admin "the AD20 existing count poll" existingName 1
    (existingDeadline + 5000) 50 5000
  let existingInfo ← infoStreamOk admin "the AD20 existing info" existingName
  let existingMessage ← getMessageOk admin "the AD20 existing message" existingName 1
  checkEq "the AD20 existing message subject" existingSubject existingMessage.subject
  checkEq "the AD20 existing message payload" existingPayload existingMessage.data

  let chunks ← IO.mkRef (#[] : Array ByteArray)
  let events ← IO.mkRef ([] : List LiveEvent)
  let snapshotClient : SnapshotClient :=
    { (JetStreamAdmin.snapshotClient tcp) with host := recordingHost tcp chunks events }

  -- Unknown stream: typed API error, release, and reuse of the same delivery
  -- subject for the successful control snapshot.
  let _ ← drainEvents events
  let unknownResult ← Snapshot.snapshotStream snapshotClient unknownName
    { deliver_subject := reuseDeliver }
  let unknownEvents ← drainEvents events
  let unknownError ←
    expectSnapshotApiError "the AD20 unknown-stream snapshot" unknownResult
  checkApiErrorFields "the AD20 unknown-stream snapshot error" unknownError
    404 (some 10059) (some "stream not found")
  checkSnapshotFrame "the AD20 unknown-stream snapshot" unknownEvents reuseDeliver
    "$JS.API.STREAM.SNAPSHOT.AD20_UNKNOWN" false

  let _ ← drainEvents events
  let snapshotOptions : Snapshot.SnapshotOptions :=
    { deliver_subject := reuseDeliver
      chunk_size := some snapshotChunkSize
      window_size := some snapshotChunkSize
      jsck := true }
  let snapshotCompletion ←
    match ← Snapshot.snapshotStream snapshotClient sourceName snapshotOptions with
    | .ok completion => pure completion
    | .error error =>
      throw s!"the AD20 control snapshot failed: {describeSnapshotError error}"
  let controlEvents ← drainEvents events
  checkSnapshotFrame "the AD20 control snapshot" controlEvents reuseDeliver
    "$JS.API.STREAM.SNAPSHOT.AD20_SOURCE" true "$JS.SNAPSHOT.ACK.AD20_SOURCE."
  let captured ← chunks.get
  checkEq "the AD20 control snapshot chunk count" captured.size snapshotCompletion.chunks
  checkAtLeast "the AD20 control snapshot chunk count" 2 snapshotCompletion.chunks
  let capturedBytes := captured.foldl (fun total chunk => total + chunk.size) 0
  checkEq "the AD20 control snapshot byte count" capturedBytes snapshotCompletion.bytes
  checkEq "the AD20 control snapshot config name" sourceName
    snapshotCompletion.config.name
  checkConfigMatches "the AD20 control snapshot config" sourceInfo.config
    snapshotCompletion.config
  checkStateMatches "the AD20 control snapshot state" sourceInfo.state
    snapshotCompletion.state

  -- Restore into an existing stream: typed stream-exists error before any
  -- chunk is sent, with the intact existing stream as control.
  let _ ← drainEvents events
  let existingRestoreResult ← Snapshot.restoreStream snapshotClient existingName
    { config := existingConfig, state := existingInfo.state, chunks := captured }
  let existingRestoreEvents ← drainEvents events
  let existingRestoreError ←
    expectRestoreApiError "the AD20 existing-stream restore" existingRestoreResult
  checkApiErrorFields "the AD20 existing-stream restore error" existingRestoreError
    400 (some 10130) (some "stream name already in use, cannot restore")
  match existingRestoreEvents with
  | .request requestSubject _ :: [] =>
    checkEq "the AD20 existing-stream restore request subject"
      "$JS.API.STREAM.RESTORE.AD20_EXISTING" requestSubject
  | _ =>
    throw s!"the AD20 existing-stream restore: expected one direct restore request and no \
      chunk publication, observed {repr existingRestoreEvents}"
  let afterExistingInfo ←
    infoStreamOk admin "the AD20 existing info after restore refusal" existingName
  checkStateMatches "the AD20 existing stream state after restore refusal"
    existingInfo.state afterExistingInfo.state
  checkConfigMatches "the AD20 existing stream config after restore refusal"
    existingInfo.config afterExistingInfo.config
  let afterExistingMessage ←
    getMessageOk admin "the AD20 existing message after restore refusal" existingName 1
  checkEq "the AD20 existing message subject after restore refusal"
    existingMessage.subject afterExistingMessage.subject
  checkEq "the AD20 existing message payload after restore refusal"
    existingMessage.data afterExistingMessage.data

  -- Delete the source so each renamed restore configuration can reuse its
  -- subjects without overlapping a live stream.
  deleteStreamOk admin "the AD20 source delete" sourceName

  -- Corrupt chunk source: typed API error, no stream created, then a complete
  -- restore control into a fresh stream.
  let corruptConfig : StreamConfig := { sourceConfig with name := corruptName }
  let _ ← drainEvents events
  let corruptResult ← Snapshot.restoreStream snapshotClient corruptName
    { config := corruptConfig, state := snapshotCompletion.state
      chunks := corruptChunks }
  let corruptEvents ← drainEvents events
  let corruptError ← expectRestoreApiError "the AD20 corrupt restore" corruptResult
  checkApiErrorFields "the AD20 corrupt restore error" corruptError 500 (some 10062)
  checkRestoreOnlyRequests "the AD20 corrupt restore" corruptEvents corruptName
  -- Observed with nats-server v2.15.3: the corrupt archive error arrives on the final reply.
  checkEq "the AD20 corrupt restore server reply path" "final reply"
    (restoreFailurePath corruptEvents)
  checkStreamAbsent admin "the AD20 corrupt restore created-stream check" corruptName

  let completeConfig : StreamConfig := { sourceConfig with name := completeName }
  let _ ← drainEvents events
  let completeResult ← Snapshot.restoreStream snapshotClient completeName
    { config := completeConfig, state := snapshotCompletion.state, chunks := captured }
  let completeEvents ← drainEvents events
  let completeCompletion ←
    match completeResult with
    | .ok completion => pure completion
    | .error error =>
      throw s!"the AD20 complete restore failed: {describeSnapshotError error}"
  checkEq "the AD20 complete restore response config name" completeName
    completeCompletion.response.config.name
  checkEq "the AD20 complete restore chunk count" captured.size completeCompletion.chunks
  checkEq "the AD20 complete restore byte count" capturedBytes completeCompletion.bytes
  checkRestoreSuccessEvents "the AD20 complete restore" completeEvents completeName captured
  let completeInfo ← infoStreamOk admin "the AD20 complete restored stream info" completeName
  checkStateMatches "the AD20 complete restored stream state"
    snapshotCompletion.state completeInfo.state
  checkRestoredMessage admin "the AD20 complete restored message 1" completeName 1
    (fixtureSubject 0) (fixturePayload 0)
  deleteStreamOk admin "the AD20 complete restored stream delete" completeName

  -- Truncated chunk source: typed API error, no stream created, then the
  -- complete captured chunks restore into the same name as the control.
  let truncatedChunks := captured.toList.dropLast.toArray
  checkAtLeast "the AD20 truncated chunk source length" 1 truncatedChunks.size
  let truncatedConfig : StreamConfig := { sourceConfig with name := truncatedName }
  let _ ← drainEvents events
  let truncatedResult ← Snapshot.restoreStream snapshotClient truncatedName
    { config := truncatedConfig, state := snapshotCompletion.state
      chunks := truncatedChunks }
  let truncatedEvents ← drainEvents events
  let truncatedError ←
    expectRestoreApiError "the AD20 truncated restore" truncatedResult
  checkApiErrorFields "the AD20 truncated restore error" truncatedError 500 (some 10062)
  checkRestoreOnlyRequests "the AD20 truncated restore" truncatedEvents truncatedName
  -- Observed with nats-server v2.15.3: the truncated archive error arrives on the final reply.
  checkEq "the AD20 truncated restore server reply path" "final reply"
    (restoreFailurePath truncatedEvents)
  checkStreamAbsent admin "the AD20 truncated restore created-stream check" truncatedName

  let _ ← drainEvents events
  let truncatedControlResult ← Snapshot.restoreStream snapshotClient truncatedName
    { config := truncatedConfig, state := snapshotCompletion.state, chunks := captured }
  let truncatedControlEvents ← drainEvents events
  let truncatedControlCompletion ←
    match truncatedControlResult with
    | .ok completion => pure completion
    | .error error =>
      throw s!"the AD20 truncated restore complete control failed: {describeSnapshotError error}"
  checkEq "the AD20 truncated complete control response config name" truncatedName
    truncatedControlCompletion.response.config.name
  checkEq "the AD20 truncated complete control chunk count" captured.size
    truncatedControlCompletion.chunks
  checkEq "the AD20 truncated complete control byte count" capturedBytes
    truncatedControlCompletion.bytes
  checkRestoreSuccessEvents "the AD20 truncated complete control"
    truncatedControlEvents truncatedName captured
  let truncatedInfo ←
    infoStreamOk admin "the AD20 truncated complete control stream info" truncatedName
  checkStateMatches "the AD20 truncated complete control stream state"
    snapshotCompletion.state truncatedInfo.state
  checkRestoredMessage admin "the AD20 truncated complete control message 1" truncatedName 1
    (fixtureSubject 0) (fixturePayload 0)

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_ADMIN_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_ADMIN_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_ADMIN_PORT")

/-- Run the fake-host controls and the live scenario in one process and return
the process status.  A connection or setup failure is its own error, not an
assertion. -/
private def fakeAndLive (tcp : TransportBridge.Client) : ExceptT String IO Unit := do
  fakeHostControls
  live tcp

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamAdmin.withClient port (fun tcp => fakeAndLive tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD20Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD20Contract.run args)
