/-
  JE3: a failed echo publication is NAKed, the same stream message is delivered
  again, and its retry echo is published and acknowledged.

  Actor: a caller running `jetstream-echo-client`.
  Boundary: the built client and the test-only fault-server binaries sharing the
  production receive/settlement path, the local broker's durable consumer
  state, and its parsed verbose protocol trace.
  Given: a fresh `nats-server v2.15.3` with a temporary store and the durable
  pull consumer `echo-worker`; the fault server's one-shot publisher returns a
  deterministic local `ClientError` before the first echo `PUB`, then delegates
  every later echo to the real `Client.publish`.
  When: the caller submits one valid work item through `jetstream-echo-client`.
  Then: the broker's initial outgoing `MSG` for the work is parsed, its reply-to
  is bound to the inbound `PUB` whose complete body is exactly `-NAK`; the one
  stored stream item is delivered twice (`delivered.consumer_seq = 2`,
  `delivered.stream_seq = ack_floor.stream_seq = 1`, `num_ack_pending = 0`),
  with the retry delivery of the identical work payload on a distinct
  acknowledgement subject; the retry echo reaches the inbox and body parsed
  from the work payload, and the client prints that body.  The driver makes no
  post-ACK `num_redelivered = 1` claim: on `nats-server v2.15.3` that field is
  an outstanding-redelivery gauge that resets to `0` once the retry's `+ACK` is
  processed.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_ECHO_BROKER_LOG`; a delivery header is paired only with the
  payload line that follows it on the same connection, and a traced body is
  accepted only when its declared byte size equals the decoded body's, so a
  truncated payload line cannot satisfy the `-NAK` relation.  The
  acknowledgement bodies are short so the trace line is complete.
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

namespace JetStreamEchoNakContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream echo: a failed echo publication is NAKed on the initial delivery's reply subject, the one stored stream item is delivered twice (delivered.consumer_seq = 2, delivered.stream_seq = ack_floor.stream_seq = 1), the retry delivery of the identical work payload on a distinct acknowledgement subject is echoed to the payload inbox, and the consumer settles it with no pending acknowledgement"

/-- The payload the caller submits: distinctive text that survives a JSON
round trip unchanged. -/
private def payload : String := "JE3 exact payload: 8 × 4 = 32 — retried after a failed echo ✓"

/-- The subject the work is submitted on; `ECHO` stores `echo.>`. -/
private def workSubject : String := "echo.requests"

/-- The stream and durable consumer the example server ensures. -/
private def streamName : String := "ECHO"

/-- The durable pull consumer the example server drains. -/
private def consumerName : String := "echo-worker"

/-- The test-only worker whose first echo publication is refused. -/
private def faultBinary : String := ".lake/build/bin/jetstream-echo-fault-server"

/-- The built client binary. -/
private def clientBinary : String := ".lake/build/bin/jetstream-echo-client"

/-- The acknowledgement command a failed echo publication carries. -/
private def nakBody : String := "-NAK"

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
not accepted. -/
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
        "no broker trace: set NATS_JETSTREAM_ECHO_BROKER_LOG (scripts/test.sh JE3 does)")
  traceRows <$> IO.FS.readFile path

/-! ## The consumer's and stream's descriptions -/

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
        s!"the fault server exited with status {code} before the broker reported the durable consumer\n{← serverDiagnostics}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the broker did not report the durable consumer {consumerName} on {streamName} within 20000 ms: {message}\n{← serverDiagnostics}")
      sleepMillis 20
      awaitConsumerLoop client serverExit serverDiagnostics deadline

/-- Wait until the broker describes the durable consumer the worker ensures. -/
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

/-! ## The workers and the caller -/

/-- A started worker process and the ways to stop it, read its exit status, and
collect its diagnostics. -/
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

/-- State the trace relation for the failed echo publication: the initial
delivery of the submitted work is NAKed on its own reply-to subject, and the
same work body is delivered again on a distinct acknowledgement subject. -/
private def assertNakRedelivery (rows : List TraceRow) (submittedBody : String) :
    IO Unit := do
  let deliveries := (msgFrames rows).filter fun (frame, body) =>
    frame.subject == workSubject && body == some submittedBody && frame.reply.isSome
  let initial ←
    match deliveries with
    | (frame, _) :: _ => pure frame
    | [] =>
      throw (IO.userError
        s!"the broker trace shows no outbound delivery of the submitted work body on \
           {repr workSubject}")
  let initialAck ←
    match initial.reply with
    | some reply => pure reply
    | none =>
      throw (IO.userError
        "the initial work delivery carries no reply-to acknowledgement subject")
  let naks := (pubFrames rows).filter fun (frame, body) =>
    frame.subject == initialAck && body == some nakBody
  match naks with
  | [(frame, _)] =>
    if frame.size != nakBody.toUTF8.size then
      throw (IO.userError
        s!"the inbound PUB on the initial delivery's reply-to {repr initialAck} declares \
           {frame.size} bytes for a traced {repr nakBody} body of {nakBody.toUTF8.size} bytes; \
           the trace line is not a complete body")
  | [] =>
    throw (IO.userError
      s!"the broker trace shows no inbound PUB on the initial work delivery's reply-to \
         {repr initialAck} with complete body {repr nakBody}; the failed echo publication was \
         not NAKed")
  | entries =>
    throw (IO.userError
      s!"the broker trace shows {entries.length} inbound PUB(s) on {repr initialAck} with body \
         {repr nakBody}; expected exactly one")
  match deliveries with
  | [(first, _), (second, _)] =>
    let retryAck ←
      match second.reply with
      | some reply => pure reply
      | none =>
        throw (IO.userError
          "the retry work delivery carries no reply-to acknowledgement subject")
    match first.reply with
    | some initialAck =>
      if retryAck == initialAck then
        throw (IO.userError
          "the retry work delivery reuses the initial delivery's acknowledgement subject; \
             a redelivery must be a new delivery")
    | none => pure ()
  | entries =>
    throw (IO.userError
      s!"the broker trace shows {entries.length} outbound delivery MSG(s) of the submitted work \
         body on {repr workSubject}; a failed first echo publication must leave one initial \
         delivery and one retry")

/-- State the redelivery relation from the consumer's own positions: the stream
stores exactly the one submitted item, and the consumer delivered it twice and
settled at the second delivery. -/
private def assertConsumerRedelivered (client : Client) : IO Unit := do
  let info ← awaitAcknowledgement client
  let stream ←
    match ← streamInfo client with
    | .ok info => pure info
    | .error message => throw (IO.userError s!"could not read the stream state: {message}")
  if stream.state.last_seq != 1 then
    throw (IO.userError
      s!"the stream {streamName} stores {stream.state.last_seq} item(s), \
         expected the one item the caller submitted")
  if info.delivered.stream_seq != 1 then
    throw (IO.userError
      s!"the consumer's last delivery is stream sequence {info.delivered.stream_seq}, \
         expected the one stored item at stream sequence 1")
  if info.ack_floor.stream_seq != 1 then
    throw (IO.userError
      s!"the consumer's acknowledgement floor is stream sequence {info.ack_floor.stream_seq}, \
         expected the delivered item at stream sequence 1")
  if info.delivered.consumer_seq != 2 then
    throw (IO.userError
      s!"the consumer delivered the one stored item {info.delivered.consumer_seq} time(s); \
         a failed first echo publication must leave exactly one initial delivery and one retry")

/-- Bind the submitted work payload to the echo the broker delivered and the
client printed. -/
private def assertEcho (echoes : Subscription) (inbox submittedBody : String)
    (exitCode : UInt32) (stdoutText stderrText : String) : IO Unit := do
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

/-- The caller's single submission, the failed echo publication, its redelivery,
and the retry echo. -/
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

  let submitted := ← drain submissions #[]
  let submittedMessage ←
    match submitted.find? (fun message => (workOf message).isSome) with
    | some message => pure message
    | none =>
      throw (IO.userError
        s!"the client submitted no work payload on echo.>; it exited {exitCode}, \
           stdout {repr stdoutText}, stderr {repr stderrText}")
  let submittedPayload ←
    match Nats.Wire.viewText? submittedMessage.payload with
    | some text => pure text
    | none => throw (IO.userError "the submitted work payload is not UTF-8 text")
  let (inbox, submittedBody) ←
    match workOf submittedMessage with
    | some work => pure work
    | none => throw (IO.userError "the submitted work payload is not a work payload")
  if submittedBody != payload then
    throw (IO.userError
      s!"the client submitted the body {repr submittedBody}, expected the invocation payload \
         {repr payload}")

  -- The failed first echo publication, stated against the broker's trace.  The
  -- delivery body is the whole work payload the caller published.
  assertNakRedelivery (← readTrace) submittedPayload

  assertEcho echoes inbox submittedBody exitCode stdoutText stderrText

  assertConsumerRedelivered client

/-- Start the observing client against the broker. -/
private def startObserver (port : UInt16) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId := "contracts-jetstream-echo-nak" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the observing client could not start: {error}")

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let client ← startObserver port
    try
      let worker ← startWorker faultBinary port
      try
        let _ ← awaitConsumer client worker.exitCode worker.diagnostics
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

end JetStreamEchoNakContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamEchoNakContract.run args)
