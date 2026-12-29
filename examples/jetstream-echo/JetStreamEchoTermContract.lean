/-
  JE2: the JetStream echo worker terminally settles malformed work and keeps
  serving.

  Actor: a caller running `jetstream-echo-client`.
  Boundary: the built example pair, the local broker's durable consumer state,
  and its parsed verbose protocol trace.
  Given: a fresh `nats-server v2.15.3` with a temporary store; a NAK-and-
  redeliver round trip on the durable consumer `echo-worker` observes
  `num_redelivered > 0` while the affirmative control's retry is outstanding,
  then acknowledges it and records the post-acknowledgement settled baseline;
  then one short malformed payload is published as the next work item, its
  stream sequence is recorded, and the normal worker is started and observed to
  settle that item with no pending acknowledgement.
  When: the caller submits one valid work item through
  `jetstream-echo-client`.
  Then: the broker's outgoing `MSG` for the malformed delivery is parsed, its
  reply-to is bound to the inbound `PUB` whose complete body is exactly
  `+TERM`, and the malformed item's post-settlement `num_redelivered` reading
  does not exceed that settled baseline (equality is expected in practice, but
  the asserted proposition is the `≤` relation); the worker echoes the later
  valid item's parsed payload body to the payload's parsed inbox, the client
  prints that body, and the consumer reports no pending acknowledgement with
  its acknowledgement floor at the delivered position.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_ECHO_BROKER_LOG`; a delivery header is paired only with the
  payload line that follows it on the same connection, and a traced body is
  accepted only when its declared byte size equals the parsed body's, so a
  truncated payload line cannot satisfy the `+TERM` relation.  The malformed
  payload and the acknowledgement bodies are short so the trace line is
  complete.  All wait conditions use the consumer description, never the
  expected `+TERM` line.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Fetch
import Nats.JetStream.Ack.Protocol
import Lean.Data.Json

open TransportBridge
open Nats.JetStream
open Std
open Std.Async

namespace JetStreamEchoTermContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream echo: a malformed work item is terminally settled with an exact +TERM on its delivery's reply subject, its post-settlement redelivery reading does not exceed the control's settled baseline, and the worker then echoes and acknowledges a following valid item"

/-- The payload the caller submits: distinctive text that survives a JSON
round trip unchanged. -/
private def payload : String := "JE2 exact payload: 9 × 3 = 27 — after malformed work ✓"

/-- The malformed bytes published as one work item.  Short, so the trace shows
the whole body. -/
private def malformedBody : String := "not-json"

/-- The acknowledgement command a terminally settled malformed delivery
carries. -/
private def termBody : String := "+TERM"

/-- The acknowledgement command a failed echo publication carries. -/
private def nakBody : String := "-NAK"

/-- The subject the malformed item is stored on; the consumer's filter is
`echo.>`. -/
private def malformedSubject : String := "echo.malformed"

/-- The stream and durable consumer the example server ensures. -/
private def streamName : String := "ECHO"

/-- The durable pull consumer the example server drains. -/
private def consumerName : String := "echo-worker"

/-- The example's production worker binary, relative to the package root. -/
private def serverBinary : String := ".lake/build/bin/jetstream-echo-server"

/-- The built client binary. -/
private def clientBinary : String := ".lake/build/bin/jetstream-echo-client"

/-- The control work item published before the malformed one, so the same
consumer's redelivery counter is observed moving. -/
private def controlSubject : String := "echo.control"

/-- The control delivery's body; nothing answers its inbox. -/
private def controlBody : String := "JE2 control: one delivery to NAK and redeliver"

/-- The inbox the control payload names.  No subscription exists on it. -/
private def controlInbox : String := "_INBOX.jetstream.echo.term.control"

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- Poll `ready` until it holds or `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  pollUntil deadline ready

/-- The outcome of waiting for a captured stream task. -/
private inductive Capture where
  /-- The task finished and returned the stream's text. -/
  | text (value : String)
  /-- The task did not finish within the bound. -/
  | timeout
  /-- The task finished with a read error. -/
  | error (message : String)

/-- Wait for a finished captured stream task and return its outcome. -/
private def finishedCapture (task : Task (Except IO.Error String)) : IO Capture := do
  match ← IO.wait task with
  | .ok text => pure (.text text)
  | .error error => pure (.error (toString error))

/-- Wait for both captured stream tasks under one bound. -/
private def awaitCapturePair (outTask errTask : Task (Except IO.Error String))
    (milliseconds : Nat) : IO (Capture × Capture) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  if ← pollUntil deadline (do
      return (← IO.hasFinished outTask) && (← IO.hasFinished errTask)) then
    let out ← finishedCapture outTask
    let err ← finishedCapture errTask
    pure (out, err)
  else
    let out ← if ← IO.hasFinished outTask then finishedCapture outTask else pure .timeout
    let err ← if ← IO.hasFinished errTask then finishedCapture errTask else pure .timeout
    pure (out, err)

/-- Whether a capture wait timed out. -/
private def captureTimedOut : Capture → Bool
  | .timeout => true
  | _ => false

/-- The captured text, or a marker naming a capture failure or timeout. -/
private def captureTextOr (label : String) : Capture → String
  | .text text => text
  | .timeout => s!"<{label} capture timed out>"
  | .error message => s!"<{label} capture failed: {message}>"

/-- The captured text, throwing when the capture failed or timed out. -/
private def captureText (label : String) : Capture → IO String
  | .text text => pure text
  | .timeout => throw (IO.userError s!"{label} capture timed out")
  | .error message => throw (IO.userError s!"{label} capture failed: {message}")

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_ECHO_PORT`. -/
private def brokerPort (args : List String) : IO UInt16 := do
  let portOf : Option String → Option UInt16
    | some text => text.toNat?.map (·.toUInt16)
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_ECHO_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_ECHO_PORT")

/-- Drain every message the transport has already handed to `subscription`. -/
private partial def drain (subscription : Subscription) (messages : Array Nats.Msg) :
    IO (Array Nats.Msg) := do
  match ← subscription.tryNext with
  | some message => drain subscription (messages.push message)
  | none => pure messages

/-- The `reply` and `body` members of a work payload, when the message carries
them as strings. -/
private def workOf (message : Nats.Msg) : Option (String × String) := do
  let text ← Nats.Wire.viewText? message.payload
  let json ← (Json.parse text).toOption
  let replyJson ← (json.getObjVal? "reply").toOption
  let bodyJson ← (json.getObjVal? "body").toOption
  let reply ← replyJson.getStr?.toOption
  let body ← bodyJson.getStr?.toOption
  return (reply, body)

/-! ## The broker's protocol trace -/

/-- One trace line, with the connection id the server named it by and the
line's text after that id. -/
private structure TraceRow where
  /-- The connection id the line names. -/
  cid : Nat
  /-- The line's protocol text after the connection id and, once present, the
  client's tag. -/
  text : String

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself (`"v0.1.0:Lean" - `), leaving the
protocol text the parsers read. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace lines, each bound to the connection id it names. -/
private def traceRows (trace : String) : List TraceRow :=
  (trace.splitOn "\n").filterMap fun line =>
    match line.splitOn " - cid:" with
    | _ :: rest :: _ =>
      match rest.splitOn " - " with
      | cidText :: tail =>
        match cidText.toNat? with
        | some cid => some { cid, text := dropClientTag (String.intercalate " - " tail) }
        | none => none
      | [] => none
    | _ => none

/-- The fields of a traced outbound `MSG` header. -/
private structure MsgFrame where
  /-- The subject the delivery was sent on. -/
  subject : String
  /-- The receiving subscription's sid. -/
  sid : String
  /-- The delivery's reply-to field, when it has one. -/
  reply : Option String
  /-- The declared body size in bytes. -/
  size : Nat

/-- The fields of a traced inbound `PUB` header. -/
private structure PubFrame where
  /-- The publication's subject. -/
  subject : String
  /-- The publication's reply field, when it has one. -/
  reply : Option String
  /-- The declared body size in bytes. -/
  size : Nat

/-- The `MSG` header a trace row records, when it records one. -/
private def outboundMsg? (row : TraceRow) : Option MsgFrame := do
  let inner ← row.text.dropPrefix? "->> [MSG "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, sid, reply, size] =>
    match size.toNat? with
    | some size => pure { subject, sid, reply := some reply, size }
    | none => none
  | [subject, sid, size] =>
    match size.toNat? with
    | some size => pure { subject, sid, reply := none, size }
    | none => none
  | _ => none

/-- The `PUB` header a trace row records, when it records one. -/
private def inboundPub? (row : TraceRow) : Option PubFrame := do
  let inner ← row.text.dropPrefix? "<<- [PUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, size] =>
    match size.toNat? with
    | some size => pure { subject, reply := none, size }
    | none => none
  | [subject, reply, size] =>
    match size.toNat? with
    | some size => pure { subject, reply := some reply, size }
    | none => none
  | _ => none

/-- The body a `MSG_PAYLOAD` trace row records, when it records a complete,
printable body.  The row after the marker is a JSON array whose first element
is the body string, so an escaped payload is decoded and a truncated line is
not accepted; the caller also compares the declared size with the body's byte
length. -/
private def payloadText? (row : TraceRow) : Option String := do
  let inner ←
    match row.text.dropPrefix? "<<- MSG_PAYLOAD: " with
    | some inner => some inner
    | none => row.text.dropPrefix? "->> MSG_PAYLOAD: "
  let json ← (Json.parse inner.toString).toOption
  let array ← json.getArr?.toOption
  let first ← array[0]?
  first.getStr?.toOption

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a header row: the next row on the same connection
in the same direction. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  match rest.find? (fun row => outboundRow row == outboundRow header) with
  | some row => payloadText? row
  | none => none

/-- Every outbound `MSG` the trace records, paired with the payload row that
follows it in the same direction on the same connection. -/
private def msgFrames (rows : List TraceRow) : List (MsgFrame × Option String) :=
  (traceCids rows).flatMap fun cid =>
    let group := rows.filter (fun row => row.cid == cid)
    let rec collect (entries : List TraceRow) : List (MsgFrame × Option String) :=
      match entries with
      | [] => []
      | header :: rest =>
        match outboundMsg? header with
        | some frame =>
          (frame, pairedPayload? header rest) :: collect rest
        | none => collect rest
    collect group

/-- Every inbound `PUB` the trace records, paired with the payload row that
follows it in the same direction on the same connection. -/
private def pubFrames (rows : List TraceRow) : List (PubFrame × Option String) :=
  (traceCids rows).flatMap fun cid =>
    let group := rows.filter (fun row => row.cid == cid)
    let rec collect (entries : List TraceRow) : List (PubFrame × Option String) :=
      match entries with
      | [] => []
      | header :: rest =>
        match inboundPub? header with
        | some frame =>
          (frame, pairedPayload? header rest) :: collect rest
        | none => collect rest
    collect group

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_ECHO_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_ECHO_BROKER_LOG (scripts/test.sh JE2 does)")
  traceRows <$> IO.FS.readFile path

/-! ## The consumer's description -/

/-- Ask the broker for the durable consumer's description. -/
private def consumerInfo (client : Client) : IO (Except String Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← client.request request.subject
      (Api.Consumer.InfoRequest.body request).compress.toUTF8 2000 with
  | .error error => return .error s!"the consumer info request failed: {error}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | none => return .error "the consumer info answer is not UTF-8 text"
    | some text =>
      match Api.Consumer.InfoResult.ofJsonString? text with
      | .ok (.ok info) => return .ok info
      | .ok (.error apiError) =>
        return .error s!"the consumer info request was refused with {apiError.code}"
      | .error message => return .error s!"could not decode the consumer info: {message}"
  | .ok (.error reason) => return .error s!"no consumer info answer: {repr reason}"

/-- Ask the broker for the stream's description. -/
private def streamInfo (client : Client) :
    IO (Except String Api.Stream.StreamInfoResponse) := do
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← client.request request.subject
      (Api.Stream.InfoRequest.body request).compress.toUTF8 2000 with
  | .error error => return .error s!"the stream info request failed: {error}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | none => return .error "the stream info answer is not UTF-8 text"
    | some text =>
      match Api.Stream.InfoResult.ofJsonString? text with
      | .ok (.ok info) => return .ok info
      | .ok (.error apiError) =>
        return .error s!"the stream info request was refused with {apiError.code}"
      | .error message => return .error s!"could not decode the stream info: {message}"
  | .ok (.error reason) => return .error s!"no stream info answer: {repr reason}"

/-- The bounded wait for the durable consumer: retry the broker description
until it exists or the deadline passes, failing early when the server child has
already exited. -/
private partial def awaitConsumerLoop (client : Client) (serverExit : IO (Option UInt32))
    (serverDiagnostics : IO String) (deadline : Nat) :
    IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client with
  | .ok info => return info
  | .error message =>
    match ← serverExit with
    | some code =>
      throw (IO.userError
        s!"the example server exited with status {code} before the broker reported the durable consumer\n{← serverDiagnostics}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the broker did not report the durable consumer {consumerName} on {streamName} within 20000 ms: {message}\n{← serverDiagnostics}")
      sleepMillis 20
      awaitConsumerLoop client serverExit serverDiagnostics deadline

/-- Wait until the broker describes the durable consumer the example server
ensures, failing early when the server child has already exited. -/
private def awaitConsumer (client : Client) (serverExit : IO (Option UInt32))
    (serverDiagnostics : IO String) : IO Api.Consumer.ConsumerInfo := do
  awaitConsumerLoop client serverExit serverDiagnostics ((← IO.monoMsNow) + 20000)

/-- The bounded wait for a consumer description whose acknowledgement floor has
reached its delivered position with nothing pending. -/
private partial def awaitAcknowledgementLoop (client : Client)
    (deadline : Nat) : IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_ack_pending == 0 && info.delivered.consumer_seq > 0
        && info.ack_floor.consumer_seq == info.delivered.consumer_seq then
      return info
    let description :=
      s!"num_ack_pending = {info.num_ack_pending}, \
         delivered.consumer_seq = {info.delivered.consumer_seq}, \
         ack_floor.consumer_seq = {info.ack_floor.consumer_seq}, \
         num_redelivered = {info.num_redelivered}, num_pending = {info.num_pending}"
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the durable consumer {consumerName} on {streamName} reports no settled delivery: \
           {description}")
    sleepMillis 20
    awaitAcknowledgementLoop client deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the durable consumer {consumerName} on {streamName} reports no settled delivery: \
           {message}")
    sleepMillis 20
    awaitAcknowledgementLoop client deadline

/-- Wait until the consumer's acknowledgement floor has reached its delivered
position and no acknowledgement is pending, returning that description. -/
private def awaitAcknowledgement (client : Client) : IO Api.Consumer.ConsumerInfo := do
  awaitAcknowledgementLoop client ((← IO.monoMsNow) + 5000)

/-- The bounded wait for a consumer description that reports the control
delivery as delivered but not acknowledged. -/
private partial def awaitAckPendingPositiveLoop (client : Client) (deadline : Nat) :
    IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_ack_pending > 0 then return info
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the consumer {consumerName} did not report the control delivery as pending: \
           num_ack_pending = {info.num_ack_pending}")
    sleepMillis 10
    awaitAckPendingPositiveLoop client deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"could not observe the control delivery's pending state: {message}")
    sleepMillis 10
    awaitAckPendingPositiveLoop client deadline

/-- The bounded wait for the same consumer description to report no pending
acknowledgement after the control delivery was acknowledged. -/
private partial def awaitAckPendingZeroLoop (client : Client) (deadline : Nat) :
    IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_ack_pending == 0 then return info
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the acknowledged control delivery is still pending: \
           num_ack_pending = {info.num_ack_pending}")
    sleepMillis 10
    awaitAckPendingZeroLoop client deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"could not observe the control delivery's settled state: {message}")
    sleepMillis 10
    awaitAckPendingZeroLoop client deadline

/-- The bounded wait for the consumer's redelivery counter to have moved above
zero, which is the affirmative reading the final baseline comparison rests on. -/
private partial def awaitRedeliveredLoop (client : Client) (deadline : Nat) :
    IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_redelivered > 0 then return info
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the consumer {consumerName} did not report the control delivery as redelivered: \
           num_redelivered = {info.num_redelivered}")
    sleepMillis 10
    awaitRedeliveredLoop client deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"could not observe the control delivery's redelivery: {message}")
    sleepMillis 10
    awaitRedeliveredLoop client deadline

/-- Wait until the paused worker holds no pull request the broker could still
deliver to, so the control publications cannot be grabbed by a stopped worker's
pending request. -/
private partial def awaitNoPullRequestLoop (client : Client) (deadline : Nat) : IO Unit := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_waiting == 0 then return ()
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the paused worker still holds a pull request: num_waiting = {info.num_waiting}")
    sleepMillis 20
    awaitNoPullRequestLoop client deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"could not observe the paused worker's pull state: {message}")
    sleepMillis 20
    awaitNoPullRequestLoop client deadline

/-! ## The scenario's own actions -/

/-- The acknowledgement subject a delivery carries. -/
private def acknowledgementSubject (message : Nats.Msg) : IO String := do
  match message.reply >>= Nats.Wire.viewText? with
  | some subject => pure subject
  | none => throw (IO.userError "the delivery carries no acknowledgement subject")

/-- Publish one acknowledgement command on a delivery's acknowledgement
subject. -/
private def settle (client : Client) (message : Nats.Msg) (kind : Ack.AckKind)
    (label : String) : IO Unit := do
  let subject ← acknowledgementSubject message
  match ← client.publish subject (Ack.AckKind.body kind) with
  | .error error => throw (IO.userError s!"publishing {label} on {subject} failed: {error}")
  | .ok () => pure ()

/-- Fetch one control delivery, retrying only while the consumer reports the
filter's subject has nothing available yet. -/
private partial def awaitControlDeliveryLoop (client : Client) (deadline : Nat) :
    IO Nats.Msg := do
  match ← client.fetch streamName consumerName
      { batch := 1, expires := some 1_000_000_000 } 5000 with
  | .error error => throw (IO.userError s!"the control fetch was refused: {error}")
  | .ok batch =>
    match batch.messages with
    | [message] => return message
    | [] =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"no control delivery was available on {streamName}/{consumerName} within 10000 ms")
      sleepMillis 20
      awaitControlDeliveryLoop client deadline
    | messages =>
      throw (IO.userError
        s!"the control fetch returned {messages.length} messages, expected one")

/-- The control round trip that makes the redelivery detector affirmative: one
delivery is taken unacknowledged, its pending state observed, NAKed, fetched
again as a redelivery, the consumer's `num_redelivered` observed positive, and
the redelivered delivery acknowledged.  Returns the positive baseline. -/
private def observeRedeliveryControl (client : Client) : IO Int := do
  let work : Json :=
    Json.mkObj [("reply", Json.str controlInbox), ("body", Json.str controlBody)]
  match ← client.publish controlSubject work.compress.toUTF8 with
  | .error error => throw (IO.userError s!"could not publish the control delivery: {error}")
  | .ok () => pure ()
  let first ← awaitControlDeliveryLoop client ((← IO.monoMsNow) + 10000)
  match Nats.Wire.viewText? first.subject with
  | some subject =>
    if subject != controlSubject then
      throw (IO.userError
        s!"the control fetch delivered on {repr subject}, expected {repr controlSubject}")
  | none => throw (IO.userError "the control delivery's subject is not text")
  match workOf first with
  | some (reply, body) =>
    if reply != controlInbox then
      throw (IO.userError
        s!"the control delivery names the inbox {repr reply}, expected {repr controlInbox}")
    if body != controlBody then
      throw (IO.userError
        s!"the control delivery carried the body {repr body}, expected {repr controlBody}")
  | none =>
    throw (IO.userError
      s!"the control delivery is not a work payload: \
         {repr ((Nats.Wire.viewText? first.payload).getD "<non-text>")}")
  let _ ← awaitAckPendingPositiveLoop client ((← IO.monoMsNow) + 2000)
  settle client first .nak nakBody
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"could not settle the control NAK: {error}")
  | .ok () => pure ()
  let second ← awaitControlDeliveryLoop client ((← IO.monoMsNow) + 10000)
  match workOf second with
  | some (reply, body) =>
    if reply != controlInbox || body != controlBody then
      throw (IO.userError
        s!"the redelivered control carried {repr (reply, body)}, \
           expected {repr (controlInbox, controlBody)}")
  | none => throw (IO.userError "the redelivered control is not a work payload")
  let redelivered ← awaitRedeliveredLoop client ((← IO.monoMsNow) + 2000)
  -- The broker's `num_redelivered` field reports redelivered deliveries that
  -- are still outstanding: it is positive while the control retry is
  -- unacknowledged and returns to the consumer's settled value once it is
  -- acknowledged.  The positive reading above is the detector's affirmative
  -- control; the value after the acknowledgement is the settled baseline that
  -- the malformed item's own post-settlement reading must not exceed.
  if redelivered.num_redelivered == 0 then
    throw (IO.userError
      "the consumer reported no redelivered message while the control redelivery was outstanding")
  settle client second .ack "+ACK"
  let settled ← awaitAckPendingZeroLoop client ((← IO.monoMsNow) + 2000)
  pure settled.num_redelivered

/-- Require the malformed item's post-settlement redelivery reading not to
exceed the control's settled baseline. -/
private def assertSettledBaseline (client : Client) (baseline : Int) : IO Unit := do
  let info ←
    match ← consumerInfo client with
    | .ok info => pure info
    | .error message =>
      throw (IO.userError
        s!"could not read the consumer's post-settlement redelivery reading: {message}")
  if info.num_redelivered > baseline then
    throw (IO.userError
      s!"the malformed item's post-settlement redelivery reading is \
         {info.num_redelivered}, above the control's settled baseline {baseline}; \
         a terminally settled item must not raise that reading")

/-- Publish the malformed work item and return its recorded stream sequence.

The worker is not running at this point, so the stream's last sequence is the
item's own sequence. -/
private def publishMalformed (client : Client) : IO Nat := do
  let before ←
    match ← streamInfo client with
    | .ok info => pure info.state.last_seq
    | .error message =>
      throw (IO.userError
        s!"could not read the stream state before the malformed publication: {message}")
  match ← client.publish malformedSubject malformedBody.toUTF8 with
  | .error error => throw (IO.userError s!"could not publish the malformed work: {error}")
  | .ok () => pure ()
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"could not settle the malformed publication: {error}")
  | .ok () => pure ()
  let after ←
    match ← streamInfo client with
    | .ok info => pure info.state.last_seq
    | .error message =>
      throw (IO.userError s!"could not read the stream state after the malformed publication: {message}")
  if after != before + 1 then
    throw (IO.userError
      s!"the malformed publication moved the stream's last sequence from {before} to {after}, \
         expected exactly one new item")
  return after

/-- The bounded wait for the worker to settle the malformed item: the consumer's
acknowledgement floor has reached that item's stream sequence with nothing
pending.  The expected `+TERM` trace line is not part of this gate. -/
private partial def awaitMalformedSettlementLoop (client : Client) (sequence : Nat)
    (workerExit : IO (Option UInt32)) (workerDiagnostics : IO String) (deadline : Nat) :
    IO Unit := do
  match ← consumerInfo client with
  | .ok info =>
    if info.delivered.stream_seq ≥ sequence && info.ack_floor.stream_seq ≥ sequence
        && info.num_ack_pending == 0 then
      return ()
    match ← workerExit with
    | some code =>
      throw (IO.userError
        s!"the example worker exited with status {code} before settling the malformed item: \
           delivered.stream_seq = {info.delivered.stream_seq}, \
           ack_floor.stream_seq = {info.ack_floor.stream_seq}, \
           num_ack_pending = {info.num_ack_pending}\n{← workerDiagnostics}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the worker did not settle the malformed item at stream sequence {sequence} within \
             20000 ms: delivered.stream_seq = {info.delivered.stream_seq}, \
             ack_floor.stream_seq = {info.ack_floor.stream_seq}, \
             num_ack_pending = {info.num_ack_pending}")
      sleepMillis 20
      awaitMalformedSettlementLoop client sequence workerExit workerDiagnostics deadline
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"could not observe the malformed item's settlement: {message}")
    sleepMillis 20
    awaitMalformedSettlementLoop client sequence workerExit workerDiagnostics deadline

/-- A started example worker process and the ways to stop it, read its exit
status, and collect its diagnostics. -/
private structure Worker where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote, once it has been stopped. -/
  diagnostics : IO String

/-- Start a worker binary against the broker. -/
private def startWorker (binary : String) (port : UInt16) : IO Worker := do
  let child ← IO.Process.spawn
    { cmd := binary
      args := #[toString port]
      stdout := .piped
      stderr := .piped }
  let outTask ← IO.asTask child.stdout.readToEnd _root_.Task.Priority.dedicated
  let errTask ← IO.asTask child.stderr.readToEnd _root_.Task.Priority.dedicated
  let stopped ← IO.mkRef false
  let exitRef ← IO.mkRef (none : Option UInt32)
  let captureFinished : IO Bool := do
    pure ((← IO.hasFinished outTask) && (← IO.hasFinished errTask))
  let tryExit : IO (Option UInt32) := do
    match ← exitRef.get with
    | some code => return some code
    | none =>
      if ← captureFinished then
        match ← child.tryWait with
        | some code =>
          exitRef.set (some code)
          return some code
        | none => return none
      else
        return none
  let stop : IO Unit := do
    if ← stopped.get then return ()
    stopped.set true
    match ← tryExit with
    | some _ => pure ()
    | none =>
      child.kill
      let _ ← awaitCapturePair outTask errTask 2000
      match ← tryExit with
      | some _ => pure ()
      | none =>
        let code ← child.wait
        exitRef.set (some code)
  let diagnostics : IO String := do
    stop
    let (outResult, errResult) ← awaitCapturePair outTask errTask 3000
    let out := captureTextOr "stdout" outResult
    let err := captureTextOr "stderr" errResult
    pure s!"worker stdout {repr out}, stderr {repr err}"
  return { stop, exitCode := tryExit, diagnostics }

/-- The bounded wait for the client child to exit. -/
private partial def awaitClientExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (deadline : Nat) : IO (Option UInt32) := do
  match ← child.tryWait with
  | some code => return some code
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    sleepMillis 10
    awaitClientExit child deadline

/-- Run the client once with the payload, under a bounded wait, and return its
exit status and captured output. -/
private def runClient (port : UInt16) : IO (UInt32 × String × String) := do
  let child ← IO.Process.spawn
    { cmd := clientBinary
      args := #[payload, toString port]
      stdout := .piped
      stderr := .piped }
  let outTask ← IO.asTask child.stdout.readToEnd _root_.Task.Priority.dedicated
  let errTask ← IO.asTask child.stderr.readToEnd _root_.Task.Priority.dedicated
  let (outResult, errResult) ← awaitCapturePair outTask errTask 20000
  if captureTimedOut outResult || captureTimedOut errResult then
    child.kill
    let (drainedOut, drainedErr) ← awaitCapturePair outTask errTask 2000
    let _ ← child.wait
    let out := captureTextOr "stdout" drainedOut
    let err := captureTextOr "stderr" drainedErr
    throw (IO.userError
      s!"the client did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
  let exitCode ←
    match ← awaitClientExit child ((← IO.monoMsNow) + 20000) with
    | some code => pure code
    | none =>
      child.kill
      let _ ← child.wait
      let out := captureTextOr "stdout" outResult
      let err := captureTextOr "stderr" errResult
      throw (IO.userError
        s!"the client did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
  let out ← captureText "the client stdout" outResult
  let err ← captureText "the client stderr" errResult
  return (exitCode, out, err)

/-- State the trace relation for the malformed item: the one outbound `MSG`
carrying the malformed body has its reply-to bound to an inbound `PUB` whose
complete body is exactly `+TERM`. -/
private def assertMalformedTerminal (rows : List TraceRow) : IO Unit := do
  let deliveries := (msgFrames rows).filter fun (frame, body) =>
    frame.subject == malformedSubject && body == some malformedBody
  let ackSubject ←
    match deliveries with
    | [(frame, _)] =>
      match frame.reply with
      | some reply => pure reply
      | none =>
        throw (IO.userError
          s!"the malformed delivery on {repr malformedSubject} carries no reply-to acknowledgement subject")
    | [] =>
      throw (IO.userError
        s!"the broker trace shows no outbound MSG carrying the malformed body {repr malformedBody} \
           on {repr malformedSubject}")
    | entries =>
      throw (IO.userError
        s!"the broker trace shows {entries.length} outbound MSG(s) carrying the malformed body \
           {repr malformedBody} on {repr malformedSubject}, expected exactly one")
  let terms := (pubFrames rows).filter fun (frame, body) =>
    frame.subject == ackSubject && body == some termBody
  match terms with
  | [(frame, _)] =>
    if frame.size != termBody.toUTF8.size then
      throw (IO.userError
        s!"the inbound PUB on {repr ackSubject} declares {frame.size} bytes for a traced \
           {repr termBody} body of {termBody.toUTF8.size} bytes; \
           the trace line is not a complete body")
  | [] =>
    throw (IO.userError
      s!"the broker trace shows no inbound PUB on the malformed delivery's reply-to \
         {repr ackSubject} with complete body {repr termBody}")
  | entries =>
    throw (IO.userError
      s!"the broker trace shows {entries.length} inbound PUB(s) on {repr ackSubject} with body \
         {repr termBody}; expected exactly one")

/-- Bind the submitted work payload to the echo the broker delivered and the
client printed. -/
private def assertEcho (submissions echoes : Subscription)
    (exitCode : UInt32) (stdoutText stderrText : String) : IO Unit := do
  let submitted := ← drain submissions #[]
  let (inbox, submittedBody) ←
    match submitted.findSome? workOf with
    | some work => pure work
    | none =>
      throw (IO.userError
        s!"the client submitted no work payload on echo.>; it exited {exitCode}, \
           stdout {repr stdoutText}, stderr {repr stderrText}")
  if submittedBody != payload then
    throw (IO.userError
      s!"the client submitted the body {repr submittedBody}, expected the invocation payload \
         {repr payload}")
  let delivered := (← drain echoes #[]).filter (fun message =>
    Nats.Wire.viewText? message.subject == some inbox)
  match delivered[0]? with
  | none =>
    throw (IO.userError
      s!"the client receives the exact submitted payload on the inbox named in that payload: \
         the broker delivered no message on the inbox {repr inbox} named by the submitted \
         payload; the submitted body was {repr submittedBody}, the client exited {exitCode}, \
         stdout {repr stdoutText}, stderr {repr stderrText}")
  | some message =>
    match Nats.Wire.viewText? message.payload with
    | none =>
      throw (IO.userError
        s!"the client receives the exact submitted payload on the inbox named in that payload: \
           the echo on {repr inbox} is not UTF-8 text")
    | some text =>
      if text != submittedBody then
        throw (IO.userError
          s!"the client receives the exact submitted payload on the inbox named in that payload: \
             the echo on {repr inbox} carried {repr text}, but the submitted payload body was \
             {repr submittedBody}")
      if exitCode != 0 then
        throw (IO.userError
          s!"the client receives the exact submitted payload on the inbox named in that payload: \
             the client exited {exitCode}, stdout {repr stdoutText}, stderr {repr stderrText}")
      if !(stdoutText == text || stdoutText == text ++ "\n") then
        throw (IO.userError
          s!"the client receives the exact submitted payload on the inbox named in that payload: \
             the client printed {repr stdoutText}, expected the echo body {repr text}")

/-- The caller's single valid submission and the observations that bind it. -/
private def exercise (client : Client) (port : UInt16) : IO Unit := do
  let submissions ←
    match ← client.subscribe "echo.>" with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"could not watch echo.> for the submission: {error}")
  let echoes ←
    match ← client.subscribe "_INBOX.>" with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"could not watch the delivery inbox space: {error}")
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"could not settle the observation subscriptions: {error}")
  | .ok () => pure ()

  let (exitCode, stdoutText, stderrText) ← runClient port

  -- The malformed item's own assertion, stated against the broker's trace.
  assertMalformedTerminal (← readTrace)

  assertEcho submissions echoes exitCode stdoutText stderrText

  let _ ← awaitAcknowledgement client

/-- Start the observing client against the broker. -/
private def startObserver (port : UInt16) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId := "contracts-jetstream-echo-term" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the observing client could not start: {error}")

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let client ← startObserver port
    try
      let first ← startWorker serverBinary port
      try
        let _ ← awaitConsumer client first.exitCode first.diagnostics
      finally
        first.stop
      awaitNoPullRequestLoop client ((← IO.monoMsNow) + 5000)
      let baseline ← observeRedeliveryControl client
      let malformedSequence ← publishMalformed client
      let worker ← startWorker serverBinary port
      try
        awaitMalformedSettlementLoop client malformedSequence worker.exitCode
          worker.diagnostics ((← IO.monoMsNow) + 20000)
        assertSettledBaseline client baseline
        exercise client port
      finally
        worker.stop
    finally
      let _ ← client.close
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamEchoTermContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamEchoTermContract.run args)
