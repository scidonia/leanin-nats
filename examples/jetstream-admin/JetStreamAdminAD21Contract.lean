/-
  AD21: a domain-configured LeanIn bridge and JetStream snapshot client
  address snapshot and restore requests under `$JS.AD21DOM.API` and the
  server's domain mapping routes them to `$JS.API`, server-returned snapshot
  acknowledgement and restore delivery subjects are used verbatim without the
  domain prefix, a same-run default-prefix control stays on `$JS.API`, and both
  connections round-trip a multi-chunk snapshot into a fresh stream.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations (`createStream`, `infoStream`, `getMessage`, `deleteStream`), the
  public `Nats.JetStream.Snapshot.Client` operations (`snapshotStream`,
  `restoreStream`), and the example bridge's header publish
  (`TransportBridge.Client.publish`) through this driver, reached through
  `JetStreamAdmin.client`, `JetStreamAdmin.snapshotClient` and a recording
  wrapper around `JetStreamAdmin.snapshotHost`.
  Boundary: the live broker's `-DV` protocol trace and the public
  administration and snapshot client outcomes.  The configured connection
  connects with `inboxId := "ad21domain"` and `apiPrefix :=
  ApiPrefix.ofDomain? "AD21DOM"`; the default-prefix control connects with
  `inboxId := "ad21default"` and the default `$JS.API` prefix.  Each runs a
  snapshot/restore round trip over its own file-storage stream.
  Given: an isolated `nats-server v2.15.3` configured with
  `jetstream { domain: AD21DOM }` and `-DV`, whose trace path is passed in
  `NATS_JETSTREAM_ADMIN_BROKER_LOG`; the configured source stream
  `AD21DOM_SOURCE` over `ad21dom.>` and the control source stream
  `AD21CTRL_SOURCE` over `ad21ctrl.>`; four fixture messages per stream on
  `<prefix>.msg.<i>` (i = 0..3), each payload `<prefix>-payload-<i>:` plus
  768 deterministic pseudo-random bytes and carrying `Nats-Msg-Id:
  <prefix>-msg-<i>` and `X-AD21-Fixture: value-<i>`; snapshot options
  `deliver_subject: "ad21dom.snapshot.deliver"` (configured) and
  `"ad21ctrl.snapshot.deliver"` (control), `chunk_size: 1024`,
  `window_size: 1024` and `jsck: true`.
  When: each connection creates its source stream, publishes and flushes the
  fixture messages, reads and snapshots the stream while the recording host
  captures chunks, request subjects/payloads, acknowledgement publications and
  the server's `deliver_subject`, deletes the source stream, restores the
  captured chunks into the renamed stream, and compares the stored messages
  and state; then the driver parses the broker trace row by row.
  Then: the configured snapshot and restore requests are published on
  `$JS.AD21DOM.API.STREAM.SNAPSHOT.AD21DOM_SOURCE` and
  `$JS.AD21DOM.API.STREAM.RESTORE.AD21DOM_RESTORED` on the configured
  connection, each with its server `[MAPPING <subject> -> $JS.API.STREAM...]`
  line on that connection; the default-prefix control's requests are on
  `$JS.API.STREAM.SNAPSHOT.AD21CTRL_SOURCE` and
  `$JS.API.STREAM.RESTORE.AD21CTRL_RESTORED` on its distinct connection with no
  mapping line; every snapshot acknowledgement the client publishes is on the
  exact server-attached chunk reply subject observed on the delivery frame;
  every restore chunk and the empty terminator are published on the exact
  server-returned delivery subject observed in the direct restore response and
  decoded from the trace; both restored streams equal their sources in state,
  config (ignoring server per-request metadata), messages, headers and stored
  times.
  Observed on nats-server v2.15.3: the snapshot chunk acknowledgement reply
  subjects are `$JS.SNAPSHOT.ACK.<stream>.<nuid>.<chunk-bytes>.<index>` and the
  restore delivery subject is `$JS.SNAPSHOT.RESTORE.<stream>.<nuid>`; neither
  carries the configured domain prefix `$JS.AD21DOM`.  The trace asserts the
  observed exact subject equality and records the observed form rather than
  rebuilding it from the API prefix.  A malformed reply, transport failure,
  non-answer or wrong-typed error is a setup failure or failed relation, not a
  claim of the stated outcome.  A failed relation prints one `FAIL` line with
  expected and observed values and exits 1; a passing run prints one `PASS`
  line and exits 0.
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

namespace JetStreamAdminAD21Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: a domain-configured snapshot client addresses snapshot and restore requests under $JS.AD21DOM.API with server mapping to $JS.API, uses the server-returned acknowledgement and restore-deliver subjects verbatim without the domain prefix, a same-run default-prefix control stays on $JS.API on its own connection, and both round trips restore faithfully"

/-- The JetStream domain the broker is configured with and the configured
client addresses. -/
private def domain : String := "AD21DOM"

/-- The configured client's API root. -/
private def configuredApiRoot : String := "$JS.AD21DOM.API"

/-- The default-prefix control's API root. -/
private def defaultApiRoot : String := "$JS.API"

/-- The configured client's inbox namespace. -/
private def configuredInboxId : String := "ad21domain"

/-- The default control's inbox namespace. -/
private def defaultInboxId : String := "ad21default"

/-- The configured client's reply inbox prefix. -/
private def configuredInboxPrefix : String := s!"INBOX.{configuredInboxId}."

/-- The default control's reply inbox prefix. -/
private def defaultInboxPrefix : String := s!"INBOX.{defaultInboxId}."

/-- The number of fixture messages per stream. -/
private def fixtureMessageCount : Nat := 4

/-- The snapshot chunk and window size, small enough to force multiple chunks
for the fixture's payload. -/
private def snapshotChunkSize : Nat := 1024

/-- The extra stored fixture header name. -/
private def fixtureHeaderName : String := "X-AD21-Fixture"

/-- The number of pseudo-random bytes appended to each fixture payload. -/
private def fixturePayloadBytes : Nat := 768

/-- One connection's stream names, fixture subject/data prefix and snapshot
delivery subject. -/
private structure PhaseSpec where
  /-- How assertions name the connection. -/
  label : String
  /-- The connection's reply inbox prefix. -/
  inboxPrefix : String
  /-- The API root the connection's requests address. -/
  apiRoot : String
  /-- The stream that is snapshotted. -/
  sourceName : String
  /-- The fresh stream the snapshot is restored into. -/
  restoredName : String
  /-- The subject and payload prefix of the fixture data. -/
  subjectPrefix : String
  /-- The caller-supplied snapshot delivery subject. -/
  deliverSubject : String
  deriving Repr

/-- The configured connection's fixture. -/
private def configuredSpec : PhaseSpec :=
  { label := "configured"
    inboxPrefix := configuredInboxPrefix
    apiRoot := configuredApiRoot
    sourceName := "AD21DOM_SOURCE"
    restoredName := "AD21DOM_RESTORED"
    subjectPrefix := "ad21dom"
    deliverSubject := "ad21dom.snapshot.deliver" }

/-- The default-prefix control's fixture. -/
private def controlSpec : PhaseSpec :=
  { label := "default control"
    inboxPrefix := defaultInboxPrefix
    apiRoot := defaultApiRoot
    sourceName := "AD21CTRL_SOURCE"
    restoredName := "AD21CTRL_RESTORED"
    subjectPrefix := "ad21ctrl"
    deliverSubject := "ad21ctrl.snapshot.deliver" }

/-- The subject of the `i`-th fixture message of `spec`. -/
private def fixtureSubject (spec : PhaseSpec) (i : Nat) : String :=
  s!"{spec.subjectPrefix}.msg.{i}"

/-- The `Nats-Msg-Id` header of the `i`-th fixture message of `spec`. -/
private def fixtureMessageId (spec : PhaseSpec) (i : Nat) : String :=
  s!"{spec.subjectPrefix}-msg-{i}"

/-- The `X-AD21-Fixture` header value of the `i`-th fixture message. -/
private def fixtureHeaderValue (i : Nat) : String := s!"value-{i}"

/-- The payload of the `i`-th fixture message of `spec`: a distinct prefix and
deterministic pseudo-random bytes, so the server's s2-compressed snapshot
archive spans multiple 1024-byte chunks. -/
private def fixturePayload (spec : PhaseSpec) (i : Nat) : ByteArray :=
  let header := (s!"{spec.subjectPrefix}-payload-{i}:").toUTF8
  let rec build : Nat → UInt64 → ByteArray → ByteArray
    | 0, _, bytes => bytes
    | n + 1, state, bytes =>
      let x := state ^^^ (state <<< 13)
      let x := x ^^^ (x >>> 7)
      let x := x ^^^ (x <<< 17)
      build n x (bytes.push (UInt8.ofNat (x % 256).toNat))
  build fixturePayloadBytes (UInt64.ofNat (i * 2654435761 + 1)) header

/-- The source stream's configuration for `spec`. -/
private def sourceStreamConfig (spec : PhaseSpec) : StreamConfig :=
  { name := spec.sourceName
    subjects := #[s!"{spec.subjectPrefix}.>"]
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
    duplicate_window := 0 }

/-- The transport error type this driver's host reports. -/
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
private def describeSnapshotError : Snapshot.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .protocolStatus code description => s!"protocol status {code}: {description}"
  | .incomplete (.timedOut timeoutMs) =>
    s!"incomplete: the bounded receive elapsed after {timeoutMs} ms"
  | .incomplete .ended => "incomplete: the delivery subscription ended"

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

/-- Fail unless `observed` is at least `minimum`. -/
private def checkAtLeast (label : String) (minimum observed : Nat) :
    ExceptT String IO Unit :=
  if observed >= minimum then
    pure ()
  else
    throw s!"{label}: expected at least {minimum}, observed {observed}"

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

/-- Publish one fixture message with a `Nats-Msg-Id` and an extra header
through the bridge's header publish. -/
private def publishWithHeaders (tcp : TransportBridge.Client) (label subject : String)
    (payload : ByteArray) (messageId headerValue : String) :
    ExceptT String IO Unit := do
  let block : Nats.Headers.HeaderBlock :=
    { fields :=
        [ (Nats.Wire.viewOfString "Nats-Msg-Id", Nats.Wire.viewOfString messageId)
        , (Nats.Wire.viewOfString fixtureHeaderName,
           Nats.Wire.viewOfString headerValue) ] }
  match ← TransportBridge.Client.publish tcp subject payload (some block) with
  | .ok () => pure ()
  | .error error =>
    throw s!"{label}: the header publish failed: {error.message}"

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

/-- Require a stored header block to contain the exact field. -/
private def checkHeaderField (label : String) (hdrs : Option ByteArray)
    (name value : String) : ExceptT String IO Unit := do
  match hdrs with
  | none => throw s!"{label}: expected stored headers, observed none"
  | some bytes =>
    match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes bytes) with
    | .error error => throw s!"{label}: the stored header block did not parse: {repr error}"
    | .ok block =>
      let key := Nats.Wire.viewOfString name
      let expected := Nats.Wire.viewOfString value
      if block.fields.any (fun pair => pair.1 == key && pair.2 == expected) then
        pure ()
      else
        throw s!"{label}: expected header {name}: {value}, observed {repr block.fields}"

/-- Compare two stream configurations ignoring the server's per-request
internal `metadata` entries, which info and snapshot responses stamp per
request rather than storing on the stream. -/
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

/-- Read one source stored message, bind it to the fixture and return it so
the restored message can later be compared with the captured source record. -/
private def readSourceMessage (client : AdminClient) (spec : PhaseSpec)
    (label : String) (seq : Nat) :
    ExceptT String IO Get.StoredMessage := do
  let expectedSubject := fixtureSubject spec (seq - 1)
  let expectedPayload := fixturePayload spec (seq - 1)
  let messageId := fixtureMessageId spec (seq - 1)
  let headerValue := fixtureHeaderValue (seq - 1)
  let source ← getMessageOk client label spec.sourceName seq
  checkEq s!"{label}: source subject" expectedSubject source.subject
  checkEq s!"{label}: source sequence" (UInt64.ofNat seq) source.seq
  checkEq s!"{label}: source payload bytes" expectedPayload source.data
  if source.time.isEmpty then
    throw s!"{label}: expected a nonempty stored message time, observed {repr source.time}"
  checkHeaderField s!"{label}: source Nats-Msg-Id" source.hdrs "Nats-Msg-Id" messageId
  checkHeaderField s!"{label}: source fixture header" source.hdrs fixtureHeaderName headerValue
  pure source

/-- Check one restored stored message against the captured source record. -/
private def checkRestoredMessage (client : AdminClient) (spec : PhaseSpec)
    (label : String) (seq : Nat) (source : Get.StoredMessage) :
    ExceptT String IO Unit := do
  let restored ← getMessageOk client label spec.restoredName seq
  checkEq s!"{label}: restored subject" source.subject restored.subject
  checkEq s!"{label}: restored sequence" source.seq restored.seq
  checkEq s!"{label}: restored payload bytes" source.data restored.data
  match source.hdrs, restored.hdrs with
  | some sourceHdrs, some restoredHdrs =>
    checkEq s!"{label}: restored stored header bytes" sourceHdrs restoredHdrs
  | none, _ =>
    throw s!"{label}: expected source stored headers, observed none"
  | some _, none =>
    throw s!"{label}: expected restored stored headers, observed none"
  checkEq s!"{label}: restored stored time" source.time restored.time

/-! ## The recording host and both live round trips -/

/-- One live host request: subject and exact payload body. -/
private abbrev LiveRequest := String × ByteArray

/-- One live acknowledgement publication: subject and payload size. -/
private abbrev LivePublish := String × Nat

/-- What one live connection's recording host observed. -/
private structure PhaseCapture where
  /-- The connection's fixture. -/
  spec : PhaseSpec
  /-- Every host request in order, with its exact payload. -/
  requests : Array LiveRequest
  /-- Every host publish in order, with its payload size. -/
  publishes : Array LivePublish
  /-- The snapshot delivery subject the host subscribed to. -/
  subscribeSubject : Option String
  /-- The snapshot chunks the host received, in order. -/
  chunks : Array ByteArray
  /-- The server-returned restore delivery subject decoded from the direct
  restore response. -/
  restoreDeliver : Option String

/-- The snapshot host over the LeanIn bridge that records every request and
publish, captures the received data chunks, and records the server-returned
restore delivery subject from the direct restore response. -/
private def recordingHost (tcp : TransportBridge.Client)
    (chunks : IO.Ref (Array ByteArray))
    (requests : IO.Ref (Array LiveRequest))
    (publishes : IO.Ref (Array LivePublish))
    (subscribe : IO.Ref (Option String))
    (restoreDeliver : IO.Ref (Option String)) :
    Snapshot.Host TransportError :=
  let base := JetStreamAdmin.snapshotHost tcp
  { request := fun exchange => do
      requests.modify (fun current => current.push (exchange.subject, exchange.payload))
      match ← base.request exchange with
      | .error error => pure (.error error)
      | .ok (.error error) => pure (.ok (.error error))
      | .ok (.ok message) => do
        if message.payload.size > 0 then
          match String.fromUTF8? message.payload.toByteArray with
          | some text =>
            match Api.Stream.RestoreResult.ofJsonString? text with
            | .ok (.ok response) => restoreDeliver.set (some response.deliver_subject)
            | _ => pure ()
          | none => pure ()
        pure (.ok (.ok message))
    publish := fun subject payload => do
      publishes.modify (fun current => current.push (subject, payload.size))
      base.publish subject payload
    subscribe := fun subject => do
      subscribe.set (some subject)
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
          unsubscribe := subscription.unsubscribe
        })
  }

/-- Require a `Snapshot.Host` request payload to equal its recorded body. -/
private def checkRequestAt (label : String) (requests : Array LiveRequest)
    (index : Nat) (subject : String) (payload : ByteArray) : Except String Unit := do
  match requests[index]? with
  | some (actualSubject, actualPayload) =>
    checkEqIn s!"{label}: subject" subject actualSubject
    checkEqIn s!"{label}: payload bytes" payload actualPayload
  | none =>
    throw s!"{label}: expected a recorded request at index {index}, observed {requests.size} requests"

/-- One connection's live snapshot/restore round trip, with the captured host
record returned for the broker-trace cross-check. -/
private def runRoundTrip (tcp : TransportBridge.Client) (spec : PhaseSpec)
    (apiPrefix : ApiPrefix) : ExceptT String IO PhaseCapture := do
  let admin : AdminClient := JetStreamAdmin.client tcp apiPrefix
  checkEq s!"the {spec.label} admin client prefix" spec.apiRoot admin.apiPrefix.prefix
  let baseSnapshot : SnapshotClient := JetStreamAdmin.snapshotClient tcp apiPrefix
  checkEq s!"the {spec.label} snapshot client prefix" spec.apiRoot baseSnapshot.apiPrefix.prefix

  let sourceConfig := sourceStreamConfig spec
  let created ← createStreamOk admin s!"the {spec.label} source stream create" sourceConfig
  checkEq s!"the {spec.label} source stream create name" spec.sourceName created.config.name

  for i in List.range fixtureMessageCount do
    publishWithHeaders tcp s!"the {spec.label} fixture message {i} publish"
      (fixtureSubject spec i) (fixturePayload spec i)
      (fixtureMessageId spec i) (fixtureHeaderValue i)
  match ← TransportBridge.Client.flush tcp with
  | .ok () => pure ()
  | .error error => throw s!"the {spec.label} publish flush failed: {error.message}"

  let deadline ← IO.monoMsNow
  pollMessageCount admin s!"the {spec.label} source count poll" spec.sourceName
    fixtureMessageCount (deadline + 5000) 50 5000
  let sourceInfo ← infoStreamOk admin s!"the {spec.label} source info" spec.sourceName
  checkEq s!"the {spec.label} source message count" fixtureMessageCount
    sourceInfo.state.messages
  if sourceInfo.state.bytes == 0 then
    throw s!"the {spec.label} source state bytes: expected a positive stored byte count, observed 0"

  let mut sourceStored : Array Get.StoredMessage := #[]
  for i in List.range fixtureMessageCount do
    let stored ← readSourceMessage admin spec s!"the {spec.label} message {i}" (i + 1)
    sourceStored := sourceStored.push stored

  let chunks ← IO.mkRef (#[] : Array ByteArray)
  let requests ← IO.mkRef (#[] : Array LiveRequest)
  let publishes ← IO.mkRef (#[] : Array LivePublish)
  let subscribe ← IO.mkRef (none : Option String)
  let restoreDeliver ← IO.mkRef (none : Option String)
  let snapshotClient : SnapshotClient :=
    { baseSnapshot with
      host := recordingHost tcp chunks requests publishes subscribe restoreDeliver }

  let options : Snapshot.SnapshotOptions :=
    { deliver_subject := spec.deliverSubject
      chunk_size := some snapshotChunkSize
      window_size := some snapshotChunkSize
      jsck := true }
  let completion ←
    match ← Snapshot.snapshotStream snapshotClient spec.sourceName options with
    | .ok completion => pure completion
    | .error error => throw s!"the {spec.label} snapshot failed: {describeSnapshotError error}"

  let subscribed ← subscribe.get
  checkEq s!"the {spec.label} snapshot subscribe subject" (some spec.deliverSubject) subscribed
  let captured ← chunks.get
  checkEq s!"the {spec.label} snapshot chunk count" captured.size completion.chunks
  checkAtLeast s!"the {spec.label} snapshot chunk count" 2 completion.chunks
  let totalBytes := captured.foldl (fun total chunk => total + chunk.size) 0
  checkEq s!"the {spec.label} snapshot byte count" totalBytes completion.bytes
  let fixturePayloadTotal := (List.range fixtureMessageCount).foldl
    (fun total i => total + (fixturePayload spec i).size) 0
  checkAtLeast s!"the {spec.label} snapshot bytes against the fixture payload bytes"
    fixturePayloadTotal completion.bytes
  checkEq s!"the {spec.label} snapshot config name" spec.sourceName completion.config.name
  checkConfigMatches s!"the {spec.label} snapshot config" sourceInfo.config completion.config
  checkStateMatches s!"the {spec.label} snapshot state" sourceInfo.state completion.state

  match ← Nats.JetStream.Admin.Client.deleteStream admin spec.sourceName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw s!"the {spec.label} source delete: expected success, observed {repr response}"
  | .error error => throw s!"the {spec.label} source delete failed: {describeError error}"

  let restoredConfig : StreamConfig := { completion.config with name := spec.restoredName }
  let restoreOptions : Snapshot.RestoreOptions :=
    { config := restoredConfig, state := completion.state, chunks := captured }
  let restoreCompletion ←
    match ← Snapshot.restoreStream snapshotClient spec.restoredName restoreOptions with
    | .ok completion => pure completion
    | .error error => throw s!"the {spec.label} restore failed: {describeSnapshotError error}"
  checkEq s!"the {spec.label} restore response config name" spec.restoredName
    restoreCompletion.response.config.name
  checkConfigMatches s!"the {spec.label} restore response config" restoredConfig
    restoreCompletion.response.config
  checkEq s!"the {spec.label} restore acknowledged chunk count" captured.size
    restoreCompletion.chunks
  checkEq s!"the {spec.label} restore acknowledged byte count" totalBytes
    restoreCompletion.bytes

  let restoredInfo ← infoStreamOk admin s!"the {spec.label} restored stream info"
    spec.restoredName
  checkConfigMatches s!"the {spec.label} restored stream config (source name)"
    sourceInfo.config { restoredInfo.config with name := spec.sourceName }
  checkStateMatches s!"the {spec.label} restored stream state" sourceInfo.state
    restoredInfo.state
  for i in List.range fixtureMessageCount do
    match sourceStored[i]? with
    | some source =>
      checkRestoredMessage admin spec s!"the {spec.label} restored message {i}" (i + 1) source
    | none =>
      throw s!"the {spec.label} restored message {i}: no captured source record"

  -- Live host frame: the direct snapshot and restore requests, then the chunks
  -- and the empty terminator on the exact server-returned delivery subject.
  let snapshotSubject ←
    match Api.Stream.StreamSubject.snapshot? spec.sourceName apiPrefix with
    | .ok subject => pure subject
    | .error message => throw s!"the {spec.label} snapshot subject: {message}"
  let restoreSubject ←
    match Api.Stream.StreamSubject.restore? spec.restoredName apiPrefix with
    | .ok subject => pure subject
    | .error message => throw s!"the {spec.label} restore subject: {message}"
  let expectedSnapshotRequest ←
    match Api.Stream.SnapshotRequest.make? spec.sourceName spec.deliverSubject false
        (some snapshotChunkSize) (some snapshotChunkSize) true apiPrefix with
    | .ok request => pure request
    | .error message => throw s!"the {spec.label} snapshot request fixture: {message}"
  let expectedRestoreRequest ←
    match Api.Stream.RestoreRequest.make? spec.restoredName restoredConfig
        completion.state apiPrefix with
    | .ok request => pure request
    | .error message => throw s!"the {spec.label} restore request fixture: {message}"

  let liveRequests ← requests.get
  let livePublishes ← publishes.get
  let deliverOpt ← restoreDeliver.get
  let deliver ←
    match deliverOpt with
    | some subject => pure subject
    | none =>
      throw s!"the {spec.label} restore: expected the recording host to capture the \
        server-returned deliver_subject, observed none"

  if liveRequests.size != captured.size + 3 then
    throw s!"the {spec.label} host requests: expected {captured.size + 3} requests \
      (snapshot direct, restore direct, {captured.size} chunks, terminator), observed \
      {liveRequests.size}"
  checkRequestAt s!"the {spec.label} snapshot direct request" liveRequests 0
    snapshotSubject (Api.Stream.SnapshotRequest.body expectedSnapshotRequest).compress.toUTF8
  checkRequestAt s!"the {spec.label} restore direct request" liveRequests 1
    restoreSubject (Api.Stream.RestoreRequest.body expectedRestoreRequest).compress.toUTF8
  for i in List.range captured.size do
    match captured[i]? with
    | some chunk =>
      checkRequestAt s!"the {spec.label} restore chunk {i} request" liveRequests (2 + i)
        deliver chunk
    | none =>
      throw s!"the {spec.label} restore chunk {i}: no captured chunk"
  match liveRequests[2 + captured.size]? with
  | some (subject, payload) =>
    checkEq s!"the {spec.label} restore terminator subject" deliver subject
    checkEq s!"the {spec.label} restore terminator payload size" 0 payload.size
  | none =>
    throw s!"the {spec.label} restore terminator: expected a recorded request"

  -- Observed acknowledgement subject form: the server's reply subject
  -- `$JS.SNAPSHOT.ACK.<stream>.<nuid>.<chunk-bytes>.<index>` has no domain
  -- prefix; the exact equality with the server delivery frames is asserted by
  -- the trace check below.
  let ackPrefix := s!"$JS.SNAPSHOT.ACK.{spec.sourceName}."
  for (subject, payloadSize) in livePublishes.toList do
    if payloadSize != 0 then
      throw s!"the {spec.label} acknowledgement {repr subject}: expected an empty \
        payload, observed {payloadSize} bytes"
    if !subject.startsWith ackPrefix then
      throw s!"the {spec.label} acknowledgement: expected a subject under \
        {repr ackPrefix}, observed {repr subject}"
    if subject.startsWith "$JS.AD21DOM." then
      throw s!"the {spec.label} acknowledgement: expected no domain prefix, \
        observed {repr subject}"
  if livePublishes.size == 0 then
    throw s!"the {spec.label} acknowledgements: expected at least one, observed none"
  if livePublishes.size > captured.size then
    throw s!"the {spec.label} acknowledgements: expected at most {captured.size}, \
      observed {livePublishes.size}"

  -- Observed restore delivery subject form: the server returns
  -- `$JS.SNAPSHOT.RESTORE.<stream>.<nuid>` without the domain prefix; the
  -- exact equality with the trace's direct restore response is asserted below.
  let deliverPrefix := s!"$JS.SNAPSHOT.RESTORE.{spec.restoredName}."
  if !deliver.startsWith deliverPrefix then
    throw s!"the {spec.label} restore deliver subject: expected a subject under \
      {repr deliverPrefix}, observed {repr deliver}"
  if deliver.startsWith "$JS.AD21DOM." then
    throw s!"the {spec.label} restore deliver subject: expected no domain prefix, \
      observed {repr deliver}"
  match deliver.splitOn "." with
  | [root, kind, op, streamToken, nuid] =>
    checkEq s!"the {spec.label} restore deliver root" "$JS" root
    checkEq s!"the {spec.label} restore deliver kind" "SNAPSHOT" kind
    checkEq s!"the {spec.label} restore deliver op" "RESTORE" op
    checkEq s!"the {spec.label} restore deliver stream" spec.restoredName streamToken
    if nuid.isEmpty then
      throw s!"the {spec.label} restore deliver subject {repr deliver} has an empty nuid token"
  | _ =>
    throw s!"the {spec.label} restore deliver subject: expected \
      $JS.SNAPSHOT.RESTORE.<stream>.<nuid>, observed {repr deliver}"

  pure { spec, requests := liveRequests, publishes := livePublishes,
         subscribeSubject := subscribed, chunks := captured,
         restoreDeliver := some deliver }

/-- Run `action` against a started bridge client, closing the client on both
the result and exception paths. -/
private def withBridgeClientIO {α : Type} (label : String)
    (config : TransportBridge.Config)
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

/-- The configured connection's phase: a domain-prefixed bridge and snapshot
client round trip. -/
private def configuredPhase (port : UInt16) : IO (Except String PhaseCapture) := do
  match ApiPrefix.ofDomain? domain with
  | .error message => return .error s!"the domain prefix: {message}"
  | .ok domainPrefix =>
    if domainPrefix.prefix != configuredApiRoot then
      return .error s!"the configured domain prefix: expected {repr configuredApiRoot}, \
        observed {repr domainPrefix.prefix}"
    let config : TransportBridge.Config :=
      { host := "127.0.0.1", port, inboxId := configuredInboxId, apiPrefix := domainPrefix }
    withBridgeClientIO "configured" config
      (fun tcp => runRoundTrip tcp configuredSpec domainPrefix)

/-- The same-run default-prefix control: a separate bridge connection with the
default `$JS.API` prefix. -/
private def defaultPhase (port : UInt16) : IO (Except String PhaseCapture) := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := defaultInboxId }
  if config.apiPrefix != ApiPrefix.default then
    return .error s!"the default control's API prefix: expected ApiPrefix.default, \
      observed {repr config.apiPrefix.prefix}"
  withBridgeClientIO "default control" config
    (fun tcp => runRoundTrip tcp controlSpec ApiPrefix.default)

/-! ## The broker's protocol trace -/

/-- One trace line, with its position, the connection id the server named it
by, and the line's text after that id and any client tags. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String
  deriving Repr

/-- Drop every quoted client tag a server line carries after the connection
id, leaving the protocol text. -/
private partial def dropClientTags (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: rest =>
      match rest with
      | [] => text
      | _ =>
        let joined := String.intercalate "\" - " rest
        if joined == text then text else dropClientTags joined
    | [] => text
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
            { ordinal, cid, text := dropClientTags (String.intercalate " - " tail) } ::
              go (ordinal + 1) rest
          | none => go (ordinal + 1) rest
        | [] => go (ordinal + 1) rest
      | _ => go (ordinal + 1) rest
  go 0 (trace.splitOn "\n")

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The trace lines of one connection, in emission order. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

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

/-- The fields of a traced server delivery message frame (`MSG`/`HMSG`). -/
private structure OutboundFrame where
  op : String
  subject : String
  sid : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- Parse a traced outbound `[MSG ...]` or `[HMSG ...]` frame header row. -/
private def outboundFrame? (text : String) : Option OutboundFrame :=
  match text.dropPrefix? "->> [" with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [op, subject, sid, a] =>
        if op == "MSG" then
          match a.toNat? with
          | some totalSize =>
            some { op, subject, sid, reply := none, headerSize := none, totalSize }
          | none => none
        else none
      | [op, subject, sid, a, b] =>
        if op == "MSG" then
          match b.toNat? with
          | some totalSize =>
            some { op, subject, sid, reply := some a, headerSize := none, totalSize }
          | none => none
        else if op == "HMSG" then
          match a.toNat?, b.toNat? with
          | some headerSize, some totalSize =>
            some { op, subject, sid, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        else none
      | [op, subject, sid, reply, a, b] =>
        if op == "HMSG" then
          match a.toNat?, b.toNat? with
          | some headerSize, some totalSize =>
            some { op, subject, sid, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        else none
      | _ => none
    | none => none
  | none => none

/-- The fields of a traced server mapping line. -/
private structure MappingLine where
  source : String
  target : String
  deriving Repr

/-- Parse a `<<- [MAPPING <source> -> <target>]` trace row. -/
private def mappingLine? (text : String) : Option MappingLine :=
  match text.dropPrefix? "<<- [MAPPING " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match inner.toString.splitOn " -> " with
      | [source, target] => some { source, target }
      | _ => none
    | none => none
  | none => none

/-- The quoted payload expression a `MSG_PAYLOAD` trace row records. -/
private def payloadContent? (text : String) : Option String :=
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => some inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => some inner.toString
    | none => none

/-- The numeric value of one hex digit byte. -/
private def hexDigitValue (byte : UInt8) : Option Nat :=
  if 0x30 ≤ byte.toNat ∧ byte.toNat ≤ 0x39 then some (byte.toNat - 0x30)
  else if 0x41 ≤ byte.toNat ∧ byte.toNat ≤ 0x46 then some (byte.toNat - 0x41 + 10)
  else if 0x61 ≤ byte.toNat ∧ byte.toNat ≤ 0x66 then some (byte.toNat - 0x61 + 10)
  else none

/-- The numeric value of one octal digit byte. -/
private def octalDigitValue (byte : UInt8) : Option Nat :=
  if 0x30 ≤ byte.toNat ∧ byte.toNat ≤ 0x37 then some (byte.toNat - 0x30) else none

/-- The byte at `i`, or `none` past the end. -/
private def byteAt? (bytes : ByteArray) (i : Nat) : Option UInt8 :=
  if i < bytes.size then some (bytes.get! i) else none

/-- Parse `count` hex digits from `bytes` starting at `start`. -/
private def parseHexDigits (bytes : ByteArray) (start count : Nat) : Option Nat :=
  if start + count > bytes.size then none
  else
    let rec go : Nat → Nat → Nat → Option Nat
      | 0, _, acc => some acc
      | fuel + 1, i, acc =>
        if i >= count then some acc
        else
          match hexDigitValue (bytes.get! (start + i)) with
          | some value => go fuel (i + 1) (acc * 16 + value)
          | none => none
    go (count + 1) 0 0

/-- Append one Unicode scalar value's UTF-8 encoding to `out`. -/
private def appendRune (out : ByteArray) (code : Nat) : Except String ByteArray :=
  if code < 0x80 then
    pure (out.push (UInt8.ofNat code))
  else if code < 0x800 then
    let b0 := UInt8.ofNat (0xC0 + code / 64)
    let b1 := UInt8.ofNat (0x80 + code % 64)
    pure ((out.push b0).push b1)
  else if code < 0x10000 then
    if 0xD800 ≤ code ∧ code ≤ 0xDFFF then
      throw s!"the traced payload carries the surrogate code point {code}"
    else
      let b0 := UInt8.ofNat (0xE0 + code / 4096)
      let b1 := UInt8.ofNat (0x80 + (code / 64) % 64)
      let b2 := UInt8.ofNat (0x80 + code % 64)
      pure (((out.push b0).push b1).push b2)
  else if code ≤ 0x10FFFF then
    let b0 := UInt8.ofNat (0xF0 + code / 262144)
    let b1 := UInt8.ofNat (0x80 + (code / 4096) % 64)
    let b2 := UInt8.ofNat (0x80 + (code / 64) % 64)
    let b3 := UInt8.ofNat (0x80 + code % 64)
    pure ((((out.push b0).push b1).push b2).push b3)
  else
    throw s!"the traced payload carries the out-of-range code point {code}"

/-- Decode the Go-quoted string the server traced inside `MSG_PAYLOAD`. -/
private def decodeGoQuoted (inner : String) : Except String ByteArray := do
  let bytes := inner.toUTF8
  let n := bytes.size
  let rec go : Nat → Nat → ByteArray → Except String ByteArray
    | 0, _, _ => throw "the traced payload did not finish decoding"
    | fuel + 1, i, out =>
      if i >= n then pure out
      else
        let byte := bytes.get! i
        if byte == 0x5C then
          match byteAt? bytes (i + 1) with
          | none => throw "the traced payload ends with a trailing backslash"
          | some esc =>
            match esc.toNat with
            | 0x61 => go fuel (i + 2) (out.push 0x07)
            | 0x62 => go fuel (i + 2) (out.push 0x08)
            | 0x66 => go fuel (i + 2) (out.push 0x0C)
            | 0x6E => go fuel (i + 2) (out.push 0x0A)
            | 0x72 => go fuel (i + 2) (out.push 0x0D)
            | 0x74 => go fuel (i + 2) (out.push 0x09)
            | 0x76 => go fuel (i + 2) (out.push 0x0B)
            | 0x5C => go fuel (i + 2) (out.push 0x5C)
            | 0x22 => go fuel (i + 2) (out.push 0x22)
            | 0x78 =>
              match byteAt? bytes (i + 2), byteAt? bytes (i + 3) with
              | some h0, some h1 =>
                match hexDigitValue h0, hexDigitValue h1 with
                | some v0, some v1 =>
                  go fuel (i + 4) (out.push (UInt8.ofNat (v0 * 16 + v1)))
                | _, _ => throw "the traced payload has an invalid \\x escape"
              | _, _ => throw "the traced payload has a truncated \\x escape"
            | 0x75 =>
              match parseHexDigits bytes (i + 2) 4 with
              | some code => do
                let out ← appendRune out code
                go fuel (i + 6) out
              | none => throw "the traced payload has an invalid \\u escape"
            | 0x55 =>
              match parseHexDigits bytes (i + 2) 8 with
              | some code => do
                let out ← appendRune out code
                go fuel (i + 10) out
              | none => throw "the traced payload has an invalid \\U escape"
            | value =>
              if 0x30 ≤ value ∧ value ≤ 0x37 then
                match byteAt? bytes (i + 1), byteAt? bytes (i + 2),
                    byteAt? bytes (i + 3) with
                | some d0, some d1, some d2 =>
                  match octalDigitValue d0, octalDigitValue d1, octalDigitValue d2 with
                  | some v0, some v1, some v2 =>
                    go fuel (i + 4) (out.push (UInt8.ofNat (v0 * 64 + v1 * 8 + v2)))
                  | _, _, _ => throw "the traced payload has an invalid octal escape"
                | _, _, _ => throw "the traced payload has a truncated octal escape"
              else
                throw s!"the traced payload has an unknown escape byte {value}"
        else if byte == 0x22 then
          throw "the traced payload carries an unescaped quote"
        else
          go fuel (i + 1) (out.push byte)
  go (4 * n + 16) 0 ByteArray.empty

/-- Decode one `MSG_PAYLOAD: ["..."]` trace line into its exact bytes. -/
private def decodePayloadLine (text : String) : Except String ByteArray := do
  let content ←
    match payloadContent? text with
    | some content => pure content
    | none => throw "the trace row is not a MSG_PAYLOAD line"
  let after ←
    match content.dropPrefix? "[\"" with
    | some after => pure after.toString
    | none => throw s!"the trace payload line does not start with [\": {repr content}"
  let inner ←
    match after.dropSuffix? "\"]" with
    | some inner => pure inner.toString
    | none => throw s!"the trace payload line does not end with \"]: {repr content}"
  decodeGoQuoted inner

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- Whether a trace row records a server mapping line. -/
private def mappingRow (row : TraceRow) : Bool :=
  (row.text.dropPrefix? "<<- [MAPPING ").isSome

/-- The frame a trace header row records, inbound or outbound. -/
private inductive TraceFrame where
  | inbound (publication : InboundPublication)
  | outbound (frame : OutboundFrame)
  deriving Repr

/-- One traced message frame on a connection, with its paired payload line. -/
private structure TraceEntry where
  ordinal : Nat
  cid : Nat
  outbound : Bool
  frame : TraceFrame
  payload : Option ByteArray
  deriving Repr

/-- The frame header a trace row records, if any. -/
private def frameAtRow (row : TraceRow) :
    Option (Bool × TraceFrame) :=
  match inboundPublication? row.text with
  | some publication => some (false, TraceFrame.inbound publication)
  | none =>
    match outboundFrame? row.text with
    | some frame => some (true, TraceFrame.outbound frame)
    | none => none

/-- The payload line paired with a frame header: the next row on the same
connection and direction, skipping mapping lines; another frame header ends the
search without a payload. -/
private def nextPayloadFor (rows : List TraceRow) (header : TraceRow)
    (outbound : Bool) : Except String (Option ByteArray) := do
  let rec scan : List TraceRow → Except String (Option ByteArray)
    | [] => pure none
    | row :: tail =>
      if row.ordinal <= header.ordinal then scan tail
      else if outboundRow row != outbound then scan tail
      else if (payloadContent? row.text).isSome then do
        let bytes ← decodePayloadLine row.text
        pure (some bytes)
      else if mappingRow row then scan tail
      else pure none
  scan rows

/-- Every message frame the trace records on connection `cid`, in emission
order, with its paired payload line decoded to exact bytes. -/
private def entriesFor (rows : List TraceRow) (cid : Nat) :
    Except String (List TraceEntry) := do
  let cidRows := rowsFor rows cid
  let mut entries : List TraceEntry := []
  for row in cidRows do
    match frameAtRow row with
    | some (outbound, frame) =>
      match ← nextPayloadFor cidRows row outbound with
      | payload =>
        entries := entries ++ [{ ordinal := row.ordinal, cid, outbound := outbound,
                                 frame, payload }]
    | none => pure ()
  pure entries

/-- Require a traced frame's paired payload line to carry exactly its declared
size, and its header size to fit within its total size. -/
private def checkEntryShape (entry : TraceEntry) : Except String Unit := do
  let (label, totalSize, headerSize) :=
    match entry.frame with
    | .inbound publication =>
      (s!"inbound {publication.subject}", publication.totalSize, publication.headerSize)
    | .outbound frame =>
      (s!"outbound {frame.op} {frame.subject}", frame.totalSize, frame.headerSize)
  match entry.payload with
  | none =>
    if totalSize != 0 then
      throw s!"the {label} trace frame declares {totalSize} bytes but no payload line follows"
  | some bytes =>
    if bytes.size != totalSize then
      throw s!"the {label} trace payload is {bytes.size} bytes but the frame declares \
        {totalSize} bytes; the trace line is not the complete body"
  match headerSize with
  | some headerBytes =>
    if headerBytes > totalSize then
      throw s!"the {label} trace frame declares {headerBytes} header bytes of \
        {totalSize} total bytes"
  | none => pure ()

/-- The one item a relation expects, failing on none or many. -/
private def expectOne {α : Type} (label : String) (items : List α) :
    Except String α :=
  match items with
  | [item] => pure item
  | [] => throw s!"{label}: expected exactly one, observed none"
  | items => throw s!"{label}: expected exactly one, observed {items.length}"

/-- The inbound publications of a connection, in emission order. -/
private def inboundEntries (entries : List TraceEntry) :
    List (TraceEntry × InboundPublication) :=
  entries.filterMap fun entry =>
    match entry.frame with
    | .inbound publication => some (entry, publication)
    | .outbound _ => none

/-- The outbound delivery frames of a connection, in emission order. -/
private def outboundEntries (entries : List TraceEntry) :
    List (TraceEntry × OutboundFrame) :=
  entries.filterMap fun entry =>
    match entry.frame with
    | .outbound frame => some (entry, frame)
    | .inbound _ => none

/-- Require a mapping line from `fromSubject` to `toSubject`. -/
private def checkMapping (label : String) (mappings : List MappingLine)
    (fromSubject toSubject : String) : Except String Unit :=
  if mappings.any (fun mapping =>
      mapping.source == fromSubject && mapping.target == toSubject) then
    pure ()
  else
    throw s!"{label}: expected the server's mapping line {repr fromSubject} -> \
      {repr toSubject}, observed {repr mappings}"

/-- Check the observed acknowledgement subject form:
`$JS.SNAPSHOT.ACK.<stream>.<nuid>.<chunk-bytes>.<index>` with no domain prefix. -/
private def checkAckSubject (label : String) (stream subject : String)
    (size index : Nat) : Except String Unit := do
  let ackPrefix := s!"$JS.SNAPSHOT.ACK.{stream}."
  if !subject.startsWith ackPrefix then
    throw s!"{label}: expected the acknowledgement subject under {repr ackPrefix}, \
      observed {repr subject}"
  if subject.startsWith "$JS.AD21DOM." then
    throw s!"{label}: expected the acknowledgement subject to carry no domain \
      prefix, observed {repr subject}"
  match subject.splitOn "." with
  | [root, kind, op, streamToken, nuid, sizeText, indexText] =>
    checkEqIn s!"{label}: acknowledgement root" "$JS" root
    checkEqIn s!"{label}: acknowledgement kind" "SNAPSHOT" kind
    checkEqIn s!"{label}: acknowledgement operation" "ACK" op
    checkEqIn s!"{label}: acknowledgement stream" stream streamToken
    if nuid.isEmpty then
      throw s!"{label}: expected a nonempty nuid token in {repr subject}"
    checkEqIn s!"{label}: acknowledgement chunk-size token" (toString size) sizeText
    checkEqIn s!"{label}: acknowledgement index token" (toString index) indexText
  | _ =>
    throw s!"{label}: expected $JS.SNAPSHOT.ACK.<stream>.<nuid>.<len>.<index>, \
      observed {repr subject}"

/-- Check the observed restore delivery subject form:
`$JS.SNAPSHOT.RESTORE.<stream>.<nuid>` with no domain prefix. -/
private def checkDeliverSubject (label : String) (restored subject : String) :
    Except String Unit := do
  let deliverPrefix := s!"$JS.SNAPSHOT.RESTORE.{restored}."
  if !subject.startsWith deliverPrefix then
    throw s!"{label}: expected the restore delivery subject under {repr deliverPrefix}, \
      observed {repr subject}"
  if subject.startsWith "$JS.AD21DOM." then
    throw s!"{label}: expected the restore delivery subject to carry no domain \
      prefix, observed {repr subject}"
  match subject.splitOn "." with
  | [root, kind, op, streamToken, nuid] =>
    checkEqIn s!"{label}: restore delivery root" "$JS" root
    checkEqIn s!"{label}: restore delivery kind" "SNAPSHOT" kind
    checkEqIn s!"{label}: restore delivery operation" "RESTORE" op
    checkEqIn s!"{label}: restore delivery stream" restored streamToken
    if nuid.isEmpty then
      throw s!"{label}: expected a nonempty nuid token in {repr subject}"
  | _ =>
    throw s!"{label}: expected $JS.SNAPSHOT.RESTORE.<stream>.<nuid>, observed {repr subject}"

/-- Require the one inbound publication on `subject`. -/
private def expectInbound (label : String) (entries : List TraceEntry)
    (subject : String) : Except String (TraceEntry × InboundPublication) := do
  let candidates := (inboundEntries entries).filter fun pair => pair.2.subject == subject
  expectOne label candidates

/-- Require the one outbound delivery frame on `subject`. -/
private def expectOutbound (label : String) (entries : List TraceEntry)
    (subject : String) : Except String (TraceEntry × OutboundFrame) := do
  let candidates := (outboundEntries entries).filter fun pair => pair.2.subject == subject
  expectOne label candidates

/-- Check one fixture header publication on a connection: an HPUB on the
unprefixed data subject carrying `Nats-Msg-Id` and `X-AD21-Fixture` and the
exact fixture payload body. -/
private def checkFixturePublication (label : String)
    (entries : List (TraceEntry × InboundPublication))
    (subject messageId headerValue : String) (expectedPayload : ByteArray) :
    Except String Unit := do
  let candidates := entries.filter fun pair => pair.2.subject == subject
  let (entry, publication) ← expectOne label candidates
  if publication.reply.isSome then
    throw s!"{label}: expected a header publish with no reply subject, observed \
      {repr publication.reply}"
  let headerSize ←
    match publication.headerSize with
    | some size => pure size
    | none =>
      throw s!"{label}: expected an HPUB with a header block, observed a headerless PUB"
  let payload ←
    match entry.payload with
    | some bytes => pure bytes
    | none => throw s!"{label}: expected a traced payload line, observed none"
  if payload.size != publication.totalSize then
    throw s!"{label}: the traced payload is {payload.size} bytes but the frame \
      declares {publication.totalSize} bytes"
  let headerBytes := payload.extract 0 headerSize
  match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes headerBytes) with
  | .error error =>
    throw s!"{label}: the traced header block did not parse: {repr error}"
  | .ok block =>
    if block.status.isSome then
      throw s!"{label}: expected a statusless header block, observed {repr block.status}"
    let idKey := Nats.Wire.viewOfString "Nats-Msg-Id"
    let idValue := Nats.Wire.viewOfString messageId
    if !block.fields.any (fun pair => pair.1 == idKey && pair.2 == idValue) then
      throw s!"{label}: expected header Nats-Msg-Id: {messageId}, observed {repr block.fields}"
    let fixtureKey := Nats.Wire.viewOfString fixtureHeaderName
    let fixtureValue := Nats.Wire.viewOfString headerValue
    if !block.fields.any (fun pair => pair.1 == fixtureKey && pair.2 == fixtureValue) then
      throw s!"{label}: expected header {fixtureHeaderName}: {headerValue}, \
        observed {repr block.fields}"
  let body := payload.extract headerSize payload.size
  if body != expectedPayload then
    throw s!"{label}: the traced payload body differs from the fixture payload \
      ({body.size} bytes observed, {expectedPayload.size} bytes expected)"

/-- Check a connection's snapshot chunk deliveries on `deliverSubject`: every
delivery payload equals the captured chunk, the reply-bearing frames carry the
`$JS.SNAPSHOT.ACK.<stream>.<nuid>.<len>.<index>` subjects that the client's
acknowledgement publications and trace PUBs match in order, the reply-less
trailing chunk is last, and the terminal message is an HMSG carrying the empty
`204` header block. -/
private def checkSnapshotDeliveries (label : String) (entries : List TraceEntry)
    (stream deliverSubject : String) (capturedChunks : Array ByteArray)
    (livePublishes : Array LivePublish) : Except String Unit := do
  let deliveries := (outboundEntries entries).filter fun pair =>
    pair.2.subject == deliverSubject
  let reversed := deliveries.reverse
  match reversed with
  | [] =>
    throw s!"{label}: expected snapshot delivery frames on {repr deliverSubject}, \
      observed none"
  | (terminalEntry, terminalFrame) :: restReversed =>
    let dataDeliveries := restReversed.reverse
    if terminalFrame.op != "HMSG" then
      throw s!"{label}: expected the terminal snapshot delivery to be an HMSG, \
        observed {repr terminalFrame}"
    if terminalFrame.reply.isSome then
      throw s!"{label}: expected the terminal snapshot delivery to carry no reply \
        subject, observed {repr terminalFrame.reply}"
    let headerSize ←
      match terminalFrame.headerSize with
      | some size => pure size
      | none => throw s!"{label}: the terminal snapshot HMSG declares no header size"
    if headerSize != terminalFrame.totalSize then
      throw s!"{label}: the terminal snapshot HMSG declares {headerSize} header \
        bytes of {terminalFrame.totalSize} total bytes"
    let terminalPayload ←
      match terminalEntry.payload with
      | some bytes => pure bytes
      | none => throw s!"{label}: the terminal snapshot delivery has no payload line"
    match Nats.Headers.parseHeaders
        (Nats.Wire.viewOfBytes (terminalPayload.extract 0 headerSize)) with
    | .error error =>
      throw s!"{label}: the terminal snapshot header block did not parse: {repr error}"
    | .ok block =>
      match block.status with
      | some status =>
        if status.code != 204 then
          throw s!"{label}: expected the terminal snapshot status 204, observed \
            {status.code}"
        if status.description.size != 0 then
          throw s!"{label}: expected the terminal snapshot status 204 with no \
            description, observed {repr status.description}"
      | none =>
        throw s!"{label}: expected the terminal snapshot status 204, observed no status"
      if !block.fields.isEmpty then
        throw s!"{label}: expected no terminal snapshot header fields, observed \
          {repr block.fields}"
    if dataDeliveries.length != capturedChunks.size then
      throw s!"{label}: expected {capturedChunks.size} snapshot data deliveries on \
        {repr deliverSubject}, observed {dataDeliveries.length}"
    let mut replySubjects : List String := []
    for i in List.range dataDeliveries.length do
      let (entry, frame) ←
        match dataDeliveries[i]? with
        | some pair => pure pair
        | none => throw s!"{label}: missing snapshot data delivery {i}"
      let chunk ←
        match capturedChunks[i]? with
        | some chunk => pure chunk
        | none => throw s!"{label}: missing captured snapshot chunk {i}"
      if frame.op != "MSG" then
        throw s!"{label}: expected snapshot data delivery {i} to be an MSG, \
          observed {repr frame}"
      if frame.headerSize.isSome then
        throw s!"{label}: expected snapshot data delivery {i} to carry no header \
          block, observed {repr frame}"
      if frame.totalSize != chunk.size then
        throw s!"{label}: snapshot data delivery {i} declares {frame.totalSize} \
          bytes but the captured chunk is {chunk.size} bytes"
      let payload ←
        match entry.payload with
        | some bytes => pure bytes
        | none => throw s!"{label}: snapshot data delivery {i} has no payload line"
      if payload != chunk then
        throw s!"{label}: the traced snapshot chunk {i} differs from the captured \
          chunk bytes"
      match frame.reply with
      | some reply =>
        let expectedIndex := replySubjects.length + 1
        checkAckSubject s!"{label} chunk {i}" stream reply frame.totalSize expectedIndex
        replySubjects := replySubjects ++ [reply]
      | none =>
        if i + 1 != dataDeliveries.length then
          throw s!"{label}: expected a reply-less snapshot data chunk only as the \
            last data delivery, observed at index {i}"
    let liveAckSubjects := livePublishes.toList.map (fun pair => pair.1)
    checkEqIn s!"{label} acknowledgement publication subjects" replySubjects
      liveAckSubjects
    let ackEntries := (inboundEntries entries).filter fun pair =>
      pair.2.subject.startsWith "$JS.SNAPSHOT.ACK."
    checkEqIn s!"{label} acknowledgement publication count" replySubjects.length
      ackEntries.length
    for i in List.range replySubjects.length do
      let expected ←
        match replySubjects[i]? with
        | some subject => pure subject
        | none => throw s!"{label}: missing expected acknowledgement {i}"
      let (entry, publication) ←
        match ackEntries[i]? with
        | some pair => pure pair
        | none => throw s!"{label}: missing traced acknowledgement publication {i}"
      checkEqIn s!"{label} acknowledgement publication {i}" expected publication.subject
      if publication.reply.isSome then
        throw s!"{label}: expected acknowledgement publication {i} to carry no \
          reply subject, observed {repr publication.reply}"
      if publication.headerSize.isSome then
        throw s!"{label}: expected acknowledgement publication {i} to carry no \
          header block"
      if publication.totalSize != 0 then
        throw s!"{label}: expected acknowledgement publication {i} to be empty, \
          observed {publication.totalSize} bytes"
      if entry.payload.isSome then
        throw s!"{label}: expected acknowledgement publication {i} to have no \
          payload line"

/-- Check a connection's restore protocol trace: the direct request subject
and exact body, the server's direct response delivery subject decoded from the
trace and equal to the live capture, the chunk and empty terminator
publications on that exact subject in order with the captured chunk bytes, and
the observed `$JS.SNAPSHOT.RESTORE.<stream>.<nuid>` form without domain
prefix. -/
private def checkRestoreProtocol (label : String) (entries : List TraceEntry)
    (directSubject restoredSubject deliverSubject inboxPrefix : String)
    (capturedChunks : Array ByteArray) (liveRequests : Array LiveRequest) :
    Except String Unit := do
  checkDeliverSubject s!"{label} restore delivery subject" restoredSubject deliverSubject
  let (directEntry, directPub) ←
    expectInbound s!"{label} direct restore request" entries directSubject
  if directPub.headerSize.isSome then
    throw s!"{label}: expected the direct restore request to be a headerless PUB"
  let directReply ←
    match directPub.reply with
    | some reply => pure reply
    | none =>
      throw s!"{label}: expected the direct restore request to carry a reply inbox"
  if !directReply.startsWith inboxPrefix then
    throw s!"{label}: expected the direct restore request's reply under \
      {repr inboxPrefix}, observed {repr directReply}"
  let directPayload ←
    match directEntry.payload with
    | some bytes => pure bytes
    | none => throw s!"{label}: the direct restore request has no traced payload"
  match liveRequests[1]? with
  | some (liveSubject, livePayload) =>
    checkEqIn s!"{label} direct restore trace subject" liveSubject directSubject
    checkEqIn s!"{label} direct restore trace body" livePayload directPayload
  | none => throw s!"{label}: expected a recorded direct restore request"
  let (responseEntry, responseFrame) ←
    expectOutbound s!"{label} direct restore response" entries directReply
  if responseFrame.op != "MSG" then
    throw s!"{label}: expected the direct restore response to be an MSG, \
      observed {repr responseFrame}"
  let responseBytes ←
    match responseEntry.payload with
    | some bytes => pure bytes
    | none => throw s!"{label}: the direct restore response has no traced payload"
  let responseText ←
    match String.fromUTF8? responseBytes with
    | some text => pure text
    | none => throw s!"{label}: the direct restore response is not UTF-8 text"
  match Api.Stream.RestoreResult.ofJsonString? responseText with
  | .error message =>
    throw s!"{label}: the direct restore response did not decode: {message}"
  | .ok (.error apiError) =>
    throw s!"{label}: the direct restore response returned an API error: \
      {repr apiError}"
  | .ok (.ok response) =>
    checkEqIn s!"{label} restore deliver subject (trace response against live)"
      response.deliver_subject deliverSubject

  let restoreEntries := (inboundEntries entries).filter fun pair =>
    pair.2.subject == deliverSubject
  checkEqIn s!"{label} restore chunk and terminator publication count"
    (capturedChunks.size + 1) restoreEntries.length
  for i in List.range restoreEntries.length do
    let (entry, publication) ←
      match restoreEntries[i]? with
      | some pair => pure pair
      | none => throw s!"{label}: missing restore publication {i}"
    checkEqIn s!"{label} restore publication {i} subject" deliverSubject publication.subject
    match publication.reply with
    | some reply =>
      if !reply.startsWith inboxPrefix then
        throw s!"{label}: restore publication {i} reply expected under \
          {repr inboxPrefix}, observed {repr reply}"
    | none =>
      throw s!"{label}: restore publication {i} carries no reply subject"
    if publication.headerSize.isSome then
      throw s!"{label}: restore publication {i} carries a header block"
    if i < capturedChunks.size then
      let chunk ←
        match capturedChunks[i]? with
        | some chunk => pure chunk
        | none => throw s!"{label}: missing captured restore chunk {i}"
      if publication.totalSize != chunk.size then
        throw s!"{label}: restore chunk publication {i} declares \
          {publication.totalSize} bytes but the captured chunk is {chunk.size} bytes"
      let payload ←
        match entry.payload with
        | some bytes => pure bytes
        | none => throw s!"{label}: restore chunk publication {i} has no payload line"
      if payload != chunk then
        throw s!"{label}: the traced restore chunk {i} differs from the captured chunk bytes"
      match liveRequests[2 + i]? with
      | some (liveSubject, livePayload) =>
        checkEqIn s!"{label} restore chunk {i} trace subject" deliverSubject liveSubject
        checkEqIn s!"{label} restore chunk {i} trace payload" chunk livePayload
      | none => throw s!"{label}: expected a recorded restore chunk request {i}"
    else
      if publication.totalSize != 0 then
        throw s!"{label}: expected the restore terminator to be empty, observed \
          {publication.totalSize} bytes"
      if entry.payload.isSome then
        throw s!"{label}: expected the restore terminator to have no payload line"
      match liveRequests[2 + capturedChunks.size]? with
      | some (liveSubject, livePayload) =>
        checkEqIn s!"{label} restore terminator trace subject" deliverSubject liveSubject
        if livePayload.size != 0 then
          throw s!"{label}: expected the live restore terminator to be empty, \
            observed {livePayload.size} bytes"
      | none => throw s!"{label}: expected a recorded restore terminator request"

/-- The trace relations across both connections: configured domain requests
and mapping lines, observed verbatim chunk subjects, the default-prefix
control and connection separation, and the fixture data publications. -/
private def traceCheck (rows : List TraceRow)
    (configured control : PhaseCapture) : Except String Unit := do
  let allPerCid ← (traceCids rows).mapM fun cid => entriesFor rows cid
  let allEntries := allPerCid.flatten
  for entry in allEntries do
    checkEntryShape entry

  let configuredSnapshotSubject :=
    s!"{configuredApiRoot}.STREAM.SNAPSHOT.{configured.spec.sourceName}"
  let configuredRestoreSubject :=
    s!"{configuredApiRoot}.STREAM.RESTORE.{configured.spec.restoredName}"
  let controlSnapshotSubject :=
    s!"{defaultApiRoot}.STREAM.SNAPSHOT.{control.spec.sourceName}"
  let controlRestoreSubject :=
    s!"{defaultApiRoot}.STREAM.RESTORE.{control.spec.restoredName}"

  -- Identify each connection from its own snapshot request reply inbox.
  let allInbound := inboundEntries allEntries
  let configuredSnapshots := allInbound.filter fun pair =>
    pair.2.subject == configuredSnapshotSubject &&
      match pair.2.reply with
      | some reply => reply.startsWith configuredInboxPrefix
      | none => false
  let (configuredSnapshotEntry, configuredSnapshotPub) ←
    expectOne "the configured snapshot request publication" configuredSnapshots
  let configuredCid := configuredSnapshotEntry.cid
  let controlSnapshots := allInbound.filter fun pair =>
    pair.2.subject == controlSnapshotSubject &&
      match pair.2.reply with
      | some reply => reply.startsWith defaultInboxPrefix
      | none => false
  let (controlSnapshotEntry, controlSnapshotPub) ←
    expectOne "the default control snapshot request publication" controlSnapshots
  let controlCid := controlSnapshotEntry.cid
  if configuredCid == controlCid then
    throw s!"the configured and default control publications were observed on \
      the same connection {configuredCid}, expected one connection each"

  let configuredEntries := allEntries.filter fun entry => entry.cid == configuredCid
  let configuredInbound := inboundEntries configuredEntries
  let controlEntries := allEntries.filter fun entry => entry.cid == controlCid
  let controlInbound := inboundEntries controlEntries

  -- Every reply subject on each connection belongs to that connection's own
  -- inbox namespace.
  for (_, publication) in configuredInbound do
    match publication.reply with
    | some reply =>
      if !reply.startsWith configuredInboxPrefix then
        throw s!"the configured connection published with a reply outside \
          {repr configuredInboxPrefix}: {repr reply}"
    | none => pure ()
  for (_, publication) in controlInbound do
    match publication.reply with
    | some reply =>
      if !reply.startsWith defaultInboxPrefix then
        throw s!"the default control connection published with a reply outside \
          {repr defaultInboxPrefix}: {repr reply}"
    | none => pure ()

  -- Configured connection: every `$JS.` publication is under the configured
  -- API root or under the server-returned `$JS.SNAPSHOT.*` subjects, and never
  -- under the default `$JS.API` root.
  let configuredApiPrefix := configuredApiRoot ++ "."
  for (_, publication) in configuredInbound do
    if publication.subject.startsWith "$JS." then
      if publication.subject.startsWith configuredApiPrefix then
        pure ()
      else if publication.subject.startsWith "$JS.SNAPSHOT.ACK." then
        pure ()
      else if publication.subject.startsWith "$JS.SNAPSHOT.RESTORE." then
        pure ()
      else
        throw s!"the configured connection published on {repr publication.subject} \
          outside {repr configuredApiRoot} and $JS.SNAPSHOT"
    if publication.subject.startsWith "$JS.API." then
      throw s!"the configured connection published under the default root \
        {repr publication.subject}"
  let configuredApiPubs := configuredInbound.filter fun pair =>
    pair.2.subject.startsWith configuredApiPrefix
  if configuredApiPubs.isEmpty then
    throw "the configured connection: expected JetStream API publications \
      under the configured prefix, observed none"
  let configuredMappings := (rowsFor rows configuredCid).filterMap fun row =>
    mappingLine? row.text
  for (_, publication) in configuredApiPubs do
    match publication.subject.dropPrefix? configuredApiPrefix with
    | some suffix =>
      let expectedTarget := s!"$JS.API.{suffix.toString}"
      if !configuredMappings.any (fun mapping =>
          mapping.source == publication.subject && mapping.target == expectedTarget) then
        throw s!"the configured mapping for {repr publication.subject}: expected a \
          server MAPPING line to {repr expectedTarget}, observed \
          {repr configuredMappings}"
    | none =>
      throw s!"the configured API publication {repr publication.subject} is \
        outside {repr configuredApiRoot}"
  checkMapping "the configured snapshot request mapping" configuredMappings
    configuredSnapshotSubject
    (s!"$JS.API.STREAM.SNAPSHOT.{configured.spec.sourceName}")
  checkMapping "the configured restore request mapping" configuredMappings
    configuredRestoreSubject
    (s!"$JS.API.STREAM.RESTORE.{configured.spec.restoredName}")

  -- The configured snapshot request matches the live request and reply inbox.
  if configuredSnapshotPub.headerSize.isSome then
    throw "the configured snapshot request expected a headerless PUB"
  match configuredSnapshotPub.reply with
  | some reply =>
    if !reply.startsWith configuredInboxPrefix then
      throw s!"the configured snapshot request reply outside \
        {repr configuredInboxPrefix}: {repr reply}"
  | none => throw "the configured snapshot request carries no reply inbox"
  match configuredSnapshotEntry.payload, configured.requests[0]? with
  | some bytes, some (liveSubject, livePayload) =>
    checkEqIn "the configured snapshot trace subject" liveSubject
      configuredSnapshotSubject
    checkEqIn "the configured snapshot trace body" livePayload bytes
  | _, _ =>
    throw "the configured snapshot request: expected a traced body and a live request"

  -- Default control connection: exact default-root requests, no domain prefix
  -- and no server mapping lines.
  let controlApiPrefix := defaultApiRoot ++ "."
  let controlMappings := (rowsFor rows controlCid).filterMap fun row =>
    mappingLine? row.text
  if !controlMappings.isEmpty then
    throw s!"the default control connection expected no server mapping lines, \
      observed {repr controlMappings}"
  for (_, publication) in controlInbound do
    if publication.subject.startsWith "$JS.AD21DOM" then
      throw s!"the default control connection published under the configured \
        domain root: {repr publication.subject}"
    if publication.subject.startsWith "$JS." then
      if publication.subject.startsWith controlApiPrefix then
        pure ()
      else if publication.subject.startsWith "$JS.SNAPSHOT.ACK." then
        pure ()
      else if publication.subject.startsWith "$JS.SNAPSHOT.RESTORE." then
        pure ()
      else
        throw s!"the default control connection published on \
          {repr publication.subject} outside {repr defaultApiRoot} and $JS.SNAPSHOT"
  let controlApiPubs := controlInbound.filter fun pair =>
    pair.2.subject.startsWith controlApiPrefix
  if controlApiPubs.isEmpty then
    throw "the default control connection: expected JetStream API publications \
      under $JS.API, observed none"
  if controlSnapshotPub.headerSize.isSome then
    throw "the default control snapshot request expected a headerless PUB"
  match controlSnapshotPub.reply with
  | some reply =>
    if !reply.startsWith defaultInboxPrefix then
      throw s!"the default control snapshot request reply outside \
        {repr defaultInboxPrefix}: {repr reply}"
  | none => throw "the default control snapshot request carries no reply inbox"
  match controlSnapshotEntry.payload, control.requests[0]? with
  | some bytes, some (liveSubject, livePayload) =>
    checkEqIn "the default control snapshot trace subject" liveSubject
      controlSnapshotSubject
    checkEqIn "the default control snapshot trace body" livePayload bytes
  | _, _ =>
    throw "the default control snapshot request: expected a traced body and a \
      live request"

  -- Chunk acknowledgement and restore delivery subject relations on both
  -- connections.
  checkSnapshotDeliveries "the configured snapshot" configuredEntries
    configured.spec.sourceName configured.spec.deliverSubject configured.chunks
    configured.publishes
  let configuredDeliver ←
    match configured.restoreDeliver with
    | some deliver => pure deliver
    | none => throw "the configured restore: expected a live deliver subject capture"
  checkRestoreProtocol "the configured restore" configuredEntries
    configuredRestoreSubject configured.spec.restoredName configuredDeliver
    configuredInboxPrefix configured.chunks configured.requests

  checkSnapshotDeliveries "the default control snapshot" controlEntries
    control.spec.sourceName control.spec.deliverSubject control.chunks
    control.publishes
  let controlDeliver ←
    match control.restoreDeliver with
    | some deliver => pure deliver
    | none => throw "the default control restore: expected a live deliver subject capture"
  checkRestoreProtocol "the default control restore" controlEntries
    controlRestoreSubject control.spec.restoredName controlDeliver
    defaultInboxPrefix control.chunks control.requests

  -- Fixture data publications stay on the unprefixed data subjects beside the
  -- API-prefix assertions.
  for i in List.range fixtureMessageCount do
    checkFixturePublication s!"the configured fixture message {i}" configuredInbound
      (fixtureSubject configured.spec i) (fixtureMessageId configured.spec i)
      (fixtureHeaderValue i) (fixturePayload configured.spec i)
    checkFixturePublication s!"the default control fixture message {i}" controlInbound
      (fixtureSubject control.spec i) (fixtureMessageId control.spec i)
      (fixtureHeaderValue i) (fixturePayload control.spec i)

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : ExceptT String IO (List TraceRow) := do
  let path ← liftM (IO.getEnv "NATS_JETSTREAM_ADMIN_BROKER_LOG")
  let path ←
    match path with
    | some path => pure path
    | none =>
      throw "no broker trace: set NATS_JETSTREAM_ADMIN_BROKER_LOG (scripts/test.sh AD21 does)"
  let outcome ← liftM (do
    try
      let text ← IO.FS.readFile path
      pure (.ok (traceRows text) : Except String (List TraceRow))
    catch error =>
      pure (.error s!"could not read the broker trace at {repr path}: {error}"))
  match outcome with
  | .ok rows => pure rows
  | .error message => throw message

/-- The live scenario: configured phase, same-run default control, then the
trace relations over the broker's protocol trace. -/
private def scenario (port : Nat) : IO (Except String Unit) := do
  if port > 65535 then
    return .error s!"{port} is not a TCP port: a port is in 0..65535"
  match ← configuredPhase (UInt16.ofNat port) with
  | .error message => return .error message
  | .ok configured =>
    match ← defaultPhase (UInt16.ofNat port) with
    | .error message => return .error message
    | .ok control =>
      ExceptT.run do
        let rows ← readTrace
        match traceCheck rows configured control with
        | .ok () => pure ()
        | .error message => throw message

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

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← scenario port with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD21Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD21Contract.run args)
