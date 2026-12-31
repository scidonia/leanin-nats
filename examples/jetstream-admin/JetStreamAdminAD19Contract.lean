/-
  AD19: a multi-chunk stream snapshot rounds-trip through the public snapshot
  and restore clients and the administration client over the example LeanIn
  bridge into a fresh stream with the same messages, headers, timestamps,
  subjects and sequence state.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations (`createStream`, `infoStream`, `getMessage`), the public
  `Nats.JetStream.Snapshot.Client` operations (`snapshotStream`,
  `restoreStream`), and the example bridge's header publish
  (`TransportBridge.Client.publish`) through this driver, reached through
  `JetStreamAdmin.withClient`, `JetStreamAdmin.client` and
  `JetStreamAdmin.snapshotHost`/`snapshotClient`.
  Boundary: the loopback JetStream broker's
  `$JS.API.STREAM.SNAPSHOT.<stream>` and `$JS.API.STREAM.RESTORE.<stream>`
  routes, the server-streamed snapshot chunk and acknowledgement protocol, and
  the administration routes `$JS.API.STREAM.CREATE.<stream>`,
  `$JS.API.STREAM.INFO.<stream>` and `$JS.API.STREAM.MSG.GET.<stream>`; the
  chunk bytes the snapshot client receives are observed through the public
  `Nats.JetStream.Snapshot.Host` seam wrapped around `JetStreamAdmin.snapshotHost`
  and handed unchanged to `restoreStream`. No mock broker, no external network,
  no fixed clock.
  Given: a fresh broker; file-storage stream `AD19_SOURCE` over `ad19.>`;
  eight messages on `ad19.msg.<i>` (i = 0..7), each carrying a deterministic
  pseudo-random payload of over 768 bytes and the headers
  `Nats-Msg-Id: ad19-msg-<i>` and `X-AD19-Fixture: value-<i>`; snapshot options
  `deliver_subject: "ad19.snapshot.deliver"`, `chunk_size: 1024`,
  `window_size: 1024` and `jsck: true`; and a restore configuration taken
  from the snapshot's reported config with its name replaced by
  `AD19_RESTORED`.
  When: one live invocation creates the source stream, publishes the eight
  messages with headers and flushes the connection, reads the source stream
  info and each stored message by sequence, snapshots the stream through
  `Snapshot.Client.snapshotStream` while collecting the data chunks through
  the public host wrapper, deletes `AD19_SOURCE` through
  `Admin.Client.deleteStream` so the restored stream name can reuse the source's
  subjects, restores the chunks and the snapshot's reported state into
  `AD19_RESTORED` through `Snapshot.Client.restoreStream` with the renamed
  config, and then reads the restored stream info and each restored stored
  message by sequence.
  Then: the snapshot completion reports the source config and state, at least
  two chunks, a chunk count equal to the collected chunks' length and a byte
  count equal to the collected chunks' summed payload sizes and at least the
  summed fixture payload bytes; the restore response's config names
  `AD19_RESTORED`, matches the renamed source config, and acknowledges the same
  chunk count and byte count; the restored stream's `infoStream` state matches the source
  stream's `messages`, `bytes`, `first_seq`, `last_seq`, `first_ts` and
  `last_ts`; and for every fixture sequence the restored stored message equals
  the source stored message in subject, sequence, payload bytes, stored header
  bytes and server-side store time, while the source stored headers parse to
  the fixture `Nats-Msg-Id` and `X-AD19-Fixture` fields. A malformed reply,
  transport failure, non-answer or wrong-typed error is a setup failure or
  failed relation, not a claim of the stated outcome. A failed relation prints
  one `FAIL` line with expected and observed values and exits 1; a passing run
  prints one `PASS` line and exits 0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Get
import Nats.JetStream.Snapshot
import Nats.Headers
import Nats.Wire
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD19Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: a multi-chunk stream snapshot round-trips through the public snapshot and restore clients into a fresh stream with identical subjects, payloads, headers, stored times and sequence state"

/-- The file-storage stream that is snapshotted. -/
private def sourceName : String := "AD19_SOURCE"

/-- The fresh stream the snapshot is restored into. -/
private def restoredName : String := "AD19_RESTORED"

/-- The caller-supplied snapshot delivery subject. -/
private def deliverSubject : String := "ad19.snapshot.deliver"

/-- The number of fixture messages. -/
private def fixtureMessageCount : Nat := 8

/-- The snapshot chunk and window size, small enough to force multiple
chunks for the fixture's payload. -/
private def snapshotChunkSize : Nat := 1024

/-- The extra stored fixture header name. -/
private def fixtureHeaderName : String := "X-AD19-Fixture"

/-- The subject of the `i`-th fixture message. -/
private def fixtureSubject (i : Nat) : String := s!"ad19.msg.{i}"

/-- The `Nats-Msg-Id` header of the `i`-th fixture message. -/
private def fixtureMessageId (i : Nat) : String := s!"ad19-msg-{i}"

/-- The `X-AD19-Fixture` header value of the `i`-th fixture message. -/
private def fixtureHeaderValue (i : Nat) : String := s!"value-{i}"

/-- The number of pseudo-random bytes appended to each fixture payload. -/
private def fixturePayloadBytes : Nat := 768

/-- The payload of the `i`-th fixture message: a distinct prefix and
deterministic pseudo-random bytes, so the server's s2-compressed snapshot
archive does not collapse the eight messages into one 1024-byte chunk. -/
private def fixturePayload (i : Nat) : ByteArray :=
  let header := (s!"ad19-payload-{i}:").toUTF8
  let rec build : Nat → UInt64 → ByteArray → ByteArray
    | 0, _, bytes => bytes
    | n + 1, state, bytes =>
      let x := state ^^^ (state <<< 13)
      let x := x ^^^ (x >>> 7)
      let x := x ^^^ (x <<< 17)
      build n x (bytes.push (UInt8.ofNat (x % 256).toNat))
  build fixturePayloadBytes (UInt64.ofNat (i * 2654435761 + 1)) header

/-- The source stream's configuration JSON. -/
private def sourceConfigJson : String :=
  "{\"name\":\"AD19_SOURCE\",\"subjects\":[\"ad19.>\"],\"storage\":\"file\"}"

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

/-- Decode the source stream fixture through the public stream config JSON
boundary. -/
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
private def readSourceMessage (client : AdminClient) (label : String)
    (seq : Nat) (expectedSubject : String) (expectedPayload : ByteArray)
    (messageId headerValue : String) :
    ExceptT String IO Get.StoredMessage := do
  let source ← getMessageOk client label sourceName seq
  checkEq s!"{label}: source subject" expectedSubject source.subject
  checkEq s!"{label}: source sequence" (UInt64.ofNat seq) source.seq
  checkEq s!"{label}: source payload bytes" expectedPayload source.data
  if source.time.isEmpty then
    throw s!"{label}: expected a nonempty stored message time, observed {repr source.time}"
  checkHeaderField s!"{label}: source Nats-Msg-Id" source.hdrs "Nats-Msg-Id" messageId
  checkHeaderField s!"{label}: source fixture header" source.hdrs fixtureHeaderName headerValue
  pure source

/-- Check one restored stored message against the captured source record. -/
private def checkRestoredMessage (client : AdminClient) (label : String)
    (seq : Nat) (source : Get.StoredMessage) :
    ExceptT String IO Unit := do
  let restored ← getMessageOk client label restoredName seq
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

/-- The snapshot host over the LeanIn bridge that records each data chunk's
payload as the snapshot client receives it, so the same chunks can be handed
to the restore client. -/
private def capturingHost (tcp : TransportBridge.Client)
    (chunks : IO.Ref (Array ByteArray)) :
    Snapshot.Host TransportError :=
  let base := JetStreamAdmin.snapshotHost tcp
  { base with
    subscribe := fun subject => do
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

/-- The live scenario: publish the header-bearing fixture messages, snapshot
the source stream, restore the chunks into a fresh stream, and compare the
source and restored states and stored messages. -/
private def live (tcp : TransportBridge.Client) : ExceptT String IO Unit := do
  let admin := JetStreamAdmin.client tcp
  let baseConfig ← decodeStreamConfig "the AD19_SOURCE fixture" sourceConfigJson
  let created ← createStreamOk admin "the AD19_SOURCE create" baseConfig
  checkEq "the AD19_SOURCE create response name" sourceName created.config.name

  for i in List.range fixtureMessageCount do
    publishWithHeaders tcp s!"the AD19 message {i} publish" (fixtureSubject i)
      (fixturePayload i) (fixtureMessageId i) (fixtureHeaderValue i)
  match ← TransportBridge.Client.flush tcp with
  | .ok () => pure ()
  | .error error => throw s!"the AD19 publish flush failed: {error.message}"

  let deadline ← IO.monoMsNow
  pollMessageCount admin "the AD19 source count poll" sourceName fixtureMessageCount
    (deadline + 5000) 50 5000
  let sourceInfo ← infoStreamOk admin "the AD19 source info" sourceName
  checkEq "the AD19 source message count" fixtureMessageCount sourceInfo.state.messages
  if sourceInfo.state.bytes == 0 then
    throw "the AD19 source state bytes: expected a positive stored byte count, observed 0"

  let mut sourceStored : Array Get.StoredMessage := #[]
  for i in List.range fixtureMessageCount do
    let stored ← readSourceMessage admin s!"the AD19 message {i}" (i + 1)
      (fixtureSubject i) (fixturePayload i) (fixtureMessageId i)
      (fixtureHeaderValue i)
    sourceStored := sourceStored.push stored

  let chunks ← IO.mkRef (#[] : Array ByteArray)
  let snapshotClient : SnapshotClient :=
    { (JetStreamAdmin.snapshotClient tcp) with host := capturingHost tcp chunks }
  let options : Snapshot.SnapshotOptions :=
    { deliver_subject := deliverSubject
      chunk_size := some snapshotChunkSize
      window_size := some snapshotChunkSize
      jsck := true }
  let completion ←
    match ← Snapshot.snapshotStream snapshotClient sourceName options with
    | .ok completion => pure completion
    | .error error => throw s!"the AD19 snapshot failed: {describeSnapshotError error}"

  let captured ← chunks.get
  checkEq "the AD19 snapshot chunk count" captured.size completion.chunks
  checkAtLeast "the AD19 snapshot chunk count" 2 completion.chunks
  let totalBytes := captured.foldl (fun total chunk => total + chunk.size) 0
  checkEq "the AD19 snapshot byte count" totalBytes completion.bytes
  let fixturePayloadTotal := (List.range fixtureMessageCount).foldl
    (fun total i => total + (fixturePayload i).size) 0
  checkAtLeast "the AD19 snapshot bytes against the fixture payload bytes"
    fixturePayloadTotal completion.bytes
  checkEq "the AD19 snapshot config name" sourceName completion.config.name
  checkConfigMatches "the AD19 snapshot config" sourceInfo.config completion.config
  checkStateMatches "the AD19 snapshot state" sourceInfo.state completion.state

  match ← Nats.JetStream.Admin.Client.deleteStream admin sourceName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw s!"the AD19 source delete: expected success, observed {repr response}"
  | .error error => throw s!"the AD19 source delete failed: {describeError error}"

  let restoredConfig : StreamConfig := { completion.config with name := restoredName }
  let restoreOptions : Snapshot.RestoreOptions :=
    { config := restoredConfig, state := completion.state, chunks := captured }
  let restoreCompletion ←
    match ← Snapshot.restoreStream snapshotClient restoredName restoreOptions with
    | .ok completion => pure completion
    | .error error => throw s!"the AD19 restore failed: {describeSnapshotError error}"
  checkEq "the AD19 restore response config name" restoredName
    restoreCompletion.response.config.name
  checkConfigMatches "the AD19 restore response config" restoredConfig
    restoreCompletion.response.config
  checkEq "the AD19 restore acknowledged chunk count" captured.size
    restoreCompletion.chunks
  checkEq "the AD19 restore acknowledged byte count" totalBytes restoreCompletion.bytes

  let restoredInfo ← infoStreamOk admin "the AD19 restored stream info" restoredName
  checkConfigMatches "the AD19 restored stream config (source name)"
    sourceInfo.config { restoredInfo.config with name := sourceName }
  checkStateMatches "the AD19 restored stream state" sourceInfo.state restoredInfo.state

  for i in List.range fixtureMessageCount do
    match sourceStored[i]? with
    | some source =>
      checkRestoredMessage admin s!"the AD19 restored message {i}" (i + 1) source
    | none =>
      throw s!"the AD19 restored message {i}: no captured source record"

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

/-- Run the live scenario and return the process status.  A connection or setup
failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamAdmin.withClient port (fun tcp => live tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD19Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD19Contract.run args)
