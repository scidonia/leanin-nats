/-
  JE1: the JetStream echo example's client/server pair answers the caller's
  payload inbox and settles the delivery.

  Actor: a caller running `jetstream-echo-client`.
  Boundary: the built client and server binaries against a local real
  `nats-server` JetStream process; the broker's publications and its consumer
  state.
  Given: an isolated broker with a temporary store directory, the example
  server's durable pull consumer `echo-worker`, and a caller inbox encoded in
  the submitted payload.
  When: the caller invokes `jetstream-echo-client` once with a distinctive
  payload and the broker's port.
  Then: the work payload the client actually published parses to a `body` equal
  to the invocation payload (an affirmative control) and a `reply` inbox; the
  echo arrives on that inbox with a body equal to that parsed `body`; the
  client's printed body equals the observed echo body; and
  `CONSUMER.INFO.ECHO.echo-worker` reports no pending acknowledgement, with its
  acknowledgement floor at the delivered position.  On the same durable
  consumer, before the invocation, a control delivery is taken unacknowledged and
  `num_ack_pending` is observed positive, then observed zero after the control
  is acknowledged.

  The driver starts the built server binary, waits until the broker reports the
  durable consumer, pauses the worker and takes one control delivery with the
  public fetch API without acknowledging it, so the same `num_ack_pending` field
  the final assertion reads is observed positive and then zero after the control
  is acknowledged.  It restarts the worker, watches the wire for the client's
  submission and for the echo on the inbox that submission names, runs the built
  client binary with a bounded wait, and finally reads the consumer's
  acknowledgement position from the broker.  It never decodes the client's
  diagnostics to learn the inbox: the inbox operand is the `reply` member of the
  work payload the client actually published, and the expected echo body is that
  publication's own body.  Every child process and client connection is torn
  down however the run ends.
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

namespace JetStreamEchoContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream echo: the echo arrives on the published payload's reply inbox with that payload's body, the client prints that echo, and the same consumer reports no pending acknowledgement after its control and the invocation"

/-- The payload the caller submits: distinctive text that survives a JSON
round trip unchanged. -/
private def payload : String := "JE1 exact payload: 7 × 3 = 21 — round trip ✓"

/-- The stream and durable consumer the example server ensures. -/
private def streamName : String := "ECHO"

/-- The durable pull consumer the example server drains. -/
private def consumerName : String := "echo-worker"

/-- The example's binaries, relative to the package root this driver runs in. -/
private def serverBinary : String := ".lake/build/bin/jetstream-echo-server"

/-- The built client binary. -/
private def clientBinary : String := ".lake/build/bin/jetstream-echo-client"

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

/-- The bounded wait for the settled delivery: retry the consumer description
until its acknowledgement floor reaches its delivered position with nothing
pending, or the deadline passes. -/
private partial def awaitAcknowledgementLoop (client : Client)
    (deadline : Nat) : IO Unit := do
  match ← consumerInfo client with
  | .ok info =>
    if info.num_ack_pending == 0 && info.delivered.consumer_seq > 0
        && info.ack_floor.consumer_seq == info.delivered.consumer_seq then
      return ()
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
position and no acknowledgement is pending. -/
private def awaitAcknowledgement (client : Client) : IO Unit := do
  awaitAcknowledgementLoop client ((← IO.monoMsNow) + 5000)

/-- The subject the unacknowledged control delivery is published on.  The
consumer's filter is `echo.>`, so the control is eligible for the same durable
consumer the caller's work uses. -/
private def controlSubject : String := "echo.control"

/-- The control delivery's body; nothing answers its inbox. -/
private def controlBody : String := "JE1 unacknowledged control: one delivery"

/-- The inbox the control payload names.  No subscription exists on it. -/
private def controlInbox : String := "_INBOX.jetstream.echo.control"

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

/-- Wait until the paused worker holds no pull request the broker could still
deliver to, so the control publication cannot be grabbed by the worker that was
just stopped.  A killed worker's requests end when the broker notices the closed
connection or when their one-second expiry fires; `num_waiting` is the same
consumer description the other observations read. -/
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

/-- The affirmative control on the consumer's acknowledgement detector: with the
worker paused, one control delivery is taken through the public fetch API and
left unacknowledged, the same `num_ack_pending` field the final assertion reads
is observed positive, the delivery is acknowledged on its own reply subject, and
the same field is observed zero again.  Without the positive observation the
final zero would be an unchecked absence. -/
private def observePendingControl (client : Client) : IO Unit := do
  let work : Json :=
    Json.mkObj [("reply", Json.str controlInbox), ("body", Json.str controlBody)]
  match ← client.publish controlSubject work.compress.toUTF8 with
  | .error error => throw (IO.userError s!"could not publish the control delivery: {error}")
  | .ok () => pure ()
  let batch ←
    match ← client.fetch streamName consumerName
        { batch := 1, expires := some 1_000_000_000 } 5000 with
    | .error error => throw (IO.userError s!"could not fetch the control delivery: {error}")
    | .ok batch => pure batch
  let message ←
    match batch.messages with
    | [message] => pure message
    | [] => throw (IO.userError "the control fetch returned no message")
    | messages =>
      throw (IO.userError
        s!"the control fetch returned {messages.length} messages, expected one")
  match Nats.Wire.viewText? message.subject with
  | some subject =>
    if subject != controlSubject then
      throw (IO.userError
        s!"the control fetch delivered on {repr subject}, expected {repr controlSubject}")
  | none => throw (IO.userError "the control delivery's subject is not text")
  match workOf message with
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
         {repr ((Nats.Wire.viewText? message.payload).getD "<non-text>")}")
  let ackSubject ←
    match message.reply >>= Nats.Wire.viewText? with
    | some subject => pure subject
    | none => throw (IO.userError "the control delivery carries no acknowledgement subject")
  let _ ← awaitAckPendingPositiveLoop client ((← IO.monoMsNow) + 2000)
  match ← client.publish ackSubject (Ack.AckKind.body .ack) with
  | .error error => throw (IO.userError s!"could not acknowledge the control delivery: {error}")
  | .ok () => pure ()
  let _ ← awaitAckPendingZeroLoop client ((← IO.monoMsNow) + 2000)

/-- A started example server process and the ways to stop it, read its exit
status, and collect its diagnostics. -/
private structure Worker where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote, once it has been stopped. -/
  diagnostics : IO String

/-- Start the example server binary against the broker. -/
private def startWorker (port : UInt16) : IO Worker := do
  let child ← IO.Process.spawn
    { cmd := serverBinary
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
    pure s!"example server stdout {repr out}, stderr {repr err}"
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

/-- Drive the scenario against the serving worker and the isolated broker. -/
private def exercise (client : Client) (port : UInt16) : IO Unit := do
  let submissions ←
    match ← client.subscribe "echo.>" with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"could not watch echo.> for the submission: {error}")
  let echoes ←
    match ← client.subscribe "_INBOX.>" with
    | .ok subscription => pure subscription
    | .error error => throw (IO.userError s!"could not watch the delivery inbox space: {error}")
  -- A flush settles both subscriptions at the broker before the client runs.
  match ← client.flush 2000 with
  | .error error => throw (IO.userError s!"could not settle the observation subscriptions: {error}")
  | .ok () => pure ()

  let (exitCode, stdoutText, stderrText) ← runClient port

  let submitted := ← drain submissions #[]
  let (inbox, submittedBody) ←
    match submitted.findSome? workOf with
    | some work => pure work
    | none =>
      throw (IO.userError
        s!"the client submitted no work payload on echo.>; it exited {exitCode}, \
           stdout {repr stdoutText}, stderr {repr stderrText}")
  -- Affirmative control: the publication the broker received from the client
  -- carries the invocation payload.  The response relation below compares the
  -- echo with this parsed body, so a client that published some other body and
  -- a worker that echoed the expected text could not satisfy it together.
  if submittedBody != payload then
    throw (IO.userError
      s!"the client submitted the body {repr submittedBody}, expected the invocation payload \
         {repr payload}")
  let delivered := (← drain echoes #[]).filter (fun message =>
    Nats.Wire.viewText? message.subject == some inbox)

  -- The response relation: the broker delivered the body the client published
  -- on the inbox that publication named, and the client received that body.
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

  -- The broker's acknowledgement state for that delivery.
  awaitAcknowledgement client

/-- Start the observing client against the broker. -/
private def startObserver (port : UInt16) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId := "contracts-jetstream-echo" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the observing client could not start: {error}")

/-- Run the scenario once and return the process status.

One worker lifetime creates the durable consumer and is then paused for the
unacknowledged control delivery; a second lifetime serves the single client
invocation that remains the scenario's `When`. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let client ← startObserver port
    try
      let first ← startWorker port
      try
        let _ ← awaitConsumer client first.exitCode first.diagnostics
        first.stop
        awaitNoPullRequestLoop client ((← IO.monoMsNow) + 5000)
        observePendingControl client
      finally
        first.stop
      let second ← startWorker port
      try
        exercise client port
      finally
        second.stop
    finally
      let _ ← client.close
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamEchoContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamEchoContract.run args)
