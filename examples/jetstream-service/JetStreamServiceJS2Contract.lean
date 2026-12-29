/-
  JS2: two concurrent pull submissions are fetched one delivery at a time,
  each work payload's own inbox receives `pull:` followed by that payload's
  body, and the worker never holds more than one delivery outstanding.

  Actor: two caller processes running `jetstream-service-caller pull` against
  the running `jetstream-service-pull-server` and a local real broker.

  Boundary: the built caller and pull-server executables, the broker's
  publications, deliveries and settlements as its verbose protocol trace
  records them, and the broker's own description of the durable pull consumer
  `pull-worker`.

  Given: a fresh broker with a temporary store; the actual push server runs
  idly as a topology control beside the pull server, ensuring stream `SERVICE`
  and durable consumers `push-worker` and `pull-worker`; the broker describes
  `push-worker` with `deliver_subject` `service.deliver.push` and `pull-worker`
  with `max_waiting` 4 and no `deliver_subject`; the broker trace shows the
  worker's initial pull request; and two callers each submit a distinctive
  body on `service.work.pull`, naming separate application inboxes in their
  payloads.

  When: the two callers submit concurrently.

  Then: every traced pull request on
  `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` parses to `batch` 1; each
  traced work publication's `reply` and `body` bind to an inbound result
  publication on exactly that reply carrying `pull:` followed by that body and
  to that caller's printed stdout; the traced deliveries whose replies decode
  to `SERVICE`/`pull-worker` and their matching `+ACK` publications on the
  delivery's exact raw reply subject give a maximum delivered-but-unacknowledged
  count of at most 1; and the consumer description names `pull-worker` on
  `SERVICE` with `max_waiting` 4 and no `deliver_subject`, while the same run's
  `push-worker` description reports `service.deliver.push` through the same
  `ConsumerInfo.config.deliver_subject` reading.

  The count is computed only from a `+ACK` publication on the exact raw reply
  subject of a traced delivery, so an acknowledgement that matches nothing
  cannot lower it.  Both work publications, both result publications, both
  caller outputs, and the delivery/acknowledgement observations are positive
  controls, so a relation bound to no observed frame fails rather than passes.

  The trace is read from `NATS_JETSTREAM_SERVICE_BROKER_LOG`, which the harness
  sets when it starts the broker with `-DV`.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol

open TransportBridge
open Nats.JetStream
open Std
open Std.Async

namespace JetStreamServiceJS2Contract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service (pull): two concurrent submissions are fetched one delivery at a time, each work payload's own inbox receives pull:<body> and its caller prints it, and the worker never holds more than one delivery outstanding"

/-- The first caller's distinctive body: plain printable ASCII, so it survives
the JSON payload and the broker's quoted payload trace unchanged. -/
private def firstBody : String :=
  "JS2 distinctive body a41c: first pull work item"

/-- The second caller's distinctive body. -/
private def secondBody : String :=
  "JS2 distinctive body 9d02: second pull work item"

/-- The stream the pull server ensures. -/
private def streamName : String := "SERVICE"

/-- The durable pull consumer's name. -/
private def consumerName : String := "pull-worker"

/-- The durable push consumer's name, the same-run positive control for the
`deliver_subject` reading. -/
private def pushConsumerName : String := "push-worker"

/-- The push consumer's configured delivery subject. -/
private def pushDeliverySubject : String := "service.deliver.push"

/-- The work subject the pull consumer filters. -/
private def workSubject : String := "service.work.pull"

/-- The pull request subject the runtime publishes on. -/
private def fetchSubject : String := "$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker"

/-- The acknowledgement command the pull runtime publishes for `.ack`. -/
private def acknowledgement : String := "+ACK"

/-- The prefix the service composes ahead of the body it handled. -/
private def resultPrefix : String := "pull:"

/-- The delivery window bound the current service configures. -/
private def windowBound : Nat := 1

/-- The consumer's bound on waiting pull requests, from its configuration. -/
private def maxWaiting : Int := 4

/-- The built pull server binary, relative to the package root. -/
private def serverBinary : String := ".lake/build/bin/jetstream-service-pull-server"

/-- The built push server binary, run idly as the positive control. -/
private def pushServerBinary : String := ".lake/build/bin/jetstream-service-push-server"

/-- The built caller binary. -/
private def callerBinary : String := ".lake/build/bin/jetstream-service-caller"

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
`NATS_JETSTREAM_SERVICE_PORT`. -/
private def brokerPort (args : List String) : IO UInt16 := do
  let portOf : Option String → Option UInt16
    | some text => text.toNat?.map (·.toUInt16)
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_SERVICE_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_SERVICE_PORT")

/-! ## The broker's protocol trace -/

/-- One trace line, with its position in the trace, the connection id the
server named it by, and the line's text after that id. -/
private structure TraceRow where
  /-- The line's position in the trace, for ordering lines of one connection. -/
  ordinal : Nat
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
            { ordinal, cid, text := dropClientTag (String.intercalate " - " tail) } ::
              go (ordinal + 1) rest
          | none => go (ordinal + 1) rest
        | [] => go (ordinal + 1) rest
      | _ => go (ordinal + 1) rest
  go 0 (trace.splitOn "\n")

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The trace lines of one connection, in the order that connection emitted
them. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  /-- The subject the message was sent on. -/
  subject : String
  /-- The receiving subscription's sid. -/
  sid : String
  /-- The message's reply subject, when it has one. -/
  reply : Option String
  deriving Repr

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  /-- The publication's subject. -/
  subject : String
  /-- The publication's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header publication. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat
  deriving Repr

/-- One outbound message, with its trace position and connection. -/
private structure OutboundEntry where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the message was sent on. -/
  cid : Nat
  /-- The message's fields. -/
  message : OutboundMessage

/-- One inbound publication, with its trace position, connection and the body
the line after it recorded. -/
private structure InboundEntry where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication was received on. -/
  cid : Nat
  /-- The publication's fields. -/
  publication : InboundPublication
  /-- The body the following payload line recorded, when it recorded one. -/
  body : Option String

/-- The tokens of a traced operation's parenthesized argument.  The server
separates them with single spaces; a stray empty token is dropped rather than
shifting a field. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one.

A message with headers uses `HMSG` and declares the header and total byte
counts; a plain message uses `MSG` and declares the body size.  Either form
carries the reply subject, when present, before the size fields. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := none }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := some reply }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "->> [HMSG " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, sid, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some _, some _ => some { subject, sid, reply := none }
          | _, _ => none
        | [subject, sid, reply, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some _, some _ => some { subject, sid, reply := some reply }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The inbound `PUB` or `HPUB` a trace row records, when it records one.

A publication with a header block uses `HPUB` and declares the header and
total byte counts; a plain publication uses `PUB` and declares the body size.
Either form carries the reply subject, when present, before the size fields. -/
private def inboundPublication? (text : String) : Option InboundPublication :=
  match text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, size] =>
        match size.toNat? with
        | some size =>
          some { subject, reply := none, headerSize := none, totalSize := size }
        | none => none
      | [subject, reply, size] =>
        match size.toNat? with
        | some size =>
          some { subject, reply := some reply, headerSize := none, totalSize := size }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, reply, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a `MSG_PAYLOAD` trace row records, when it records a complete,
printable body.  The row after the marker is a JSON array whose first element
is the body string, so an escaped payload is decoded. -/
private def payloadText? (text : String) : Option String :=
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none
where
  payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a header row: the next row on the same connection
in the same direction. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  match rest.find? (fun row => outboundRow row == outboundRow header) with
  | some row => payloadText? row.text
  | none => none

/-- Every inbound publication the trace records, paired with the payload row
that follows it in the same direction on the same connection. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          { ordinal := header.ordinal, cid, publication, body := pairedPayload? header rest } ::
            collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- Every outbound message the trace records. -/
private def outboundEntries (rows : List TraceRow) : List OutboundEntry :=
  (traceCids rows).flatMap fun cid =>
    (rowsFor rows cid).filterMap fun row =>
      (outboundMessage? row.text).map fun message =>
        { ordinal := row.ordinal, cid, message }

/-- Strip a traced header block from a payload, leaving the body.

The broker's quoted payload row carries the header block ahead of the body for
a header publication; the blank line that ends the block is the split point. -/
private def bodyOfPublication (publication : InboundPublication) (traced : String) :
    Except String String := do
  let tracedSize := traced.toUTF8.size
  match publication.headerSize with
  | some headerSize =>
    if tracedSize != publication.totalSize && tracedSize + headerSize != publication.totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {headerSize} header \
        bytes of {publication.totalSize} total; the trace line is not the complete body"
  | none =>
    if tracedSize != publication.totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {publication.totalSize}; \
        the trace line is not the complete body"
  if traced.startsWith "NATS/1.0" then
    match traced.splitOn "\r\n\r\n" with
    | _ :: body :: rest => pure (String.intercalate "\r\n\r\n" (body :: rest))
    | _ => pure traced
  else
    pure traced

/-! ## The published work payloads and the pull requests -/

/-- The work payload a caller published: the inbox to answer on and the body
to handle, read from the JSON members the payload names. -/
private structure PublishedWork where
  /-- The application inbox the payload names. -/
  reply : String
  /-- The body the payload names. -/
  body : String

/-- Read one member of a published payload as a string, naming what is wrong. -/
private def stringMember (subject : String) (json : Json) (name : String) :
    Except String String := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"the publication on {repr subject} is not a JSON object: {json.compress}"
  let value ←
    match json.getObjVal? name with
    | .ok value => pure value
    | .error _ =>
      throw s!"the publication on {repr subject} has no JSON member {repr name}"
  match value.getStr? with
  | .ok text => pure text
  | .error _ =>
    throw s!"the publication on {repr subject} member {repr name} is not a string: \
      {value.compress}"

/-- The two work payloads the callers published on the pull work subject. -/
private def publishedWorks (rows : List TraceRow) : Except String (List PublishedWork) := do
  let publications := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == workSubject
  if publications.length != 2 then
    throw s!"the broker trace shows {publications.length} inbound publications on \
      {repr workSubject}, expected exactly two"
  let mut works : List PublishedWork := []
  for entry in publications do
    let traced ←
      match entry.body with
      | some traced => pure traced
      | none =>
        throw s!"the publication on {repr workSubject} has no traced payload line"
    let text ← bodyOfPublication entry.publication traced
    let json ←
      match Json.parse text with
      | .ok json => pure json
      | .error message =>
        throw s!"the publication on {repr workSubject} is not JSON: {message}"
    let reply ← stringMember workSubject json "reply"
    let body ← stringMember workSubject json "body"
    works := works ++ [{ reply := reply, body := body }]
  pure works

/-- The `batch` member of one traced pull request. -/
private def fetchBatchOf (entry : InboundEntry) : Except String Nat := do
  let traced ←
    match entry.body with
    | some traced => pure traced
    | none =>
      throw s!"the pull request on {repr fetchSubject} has no traced payload line"
  let text ← bodyOfPublication entry.publication traced
  let json ←
    match Json.parse text with
    | .ok json => pure json
    | .error message =>
      throw s!"the pull request on {repr fetchSubject} is not JSON: {message}"
  let value ←
    match json.getObjVal? "batch" with
    | .ok value => pure value
    | .error _ =>
      throw s!"the pull request on {repr fetchSubject} has no JSON member \"batch\""
  match value.getNat? with
  | .ok batch => pure batch
  | .error _ =>
    throw s!"the pull request on {repr fetchSubject} member \"batch\" is not a \
      nonnegative integer: {value.compress}"

/-- Every `batch` the worker asked for, in trace order. -/
private def fetchBatches (rows : List TraceRow) : Except String (List Nat) := do
  let entries := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == fetchSubject
  let mut batches : List Nat := []
  for entry in entries do
    batches := batches ++ [← fetchBatchOf entry]
  pure batches

/-- The distinct strings of a list, in first-appearance order. -/
private def distinctStrings (values : List String) : List String :=
  values.foldl (fun seen value => if seen.contains value then seen else seen ++ [value]) []

/-- The distinct naturals of a list, in first-appearance order. -/
private def distinctNats (values : List Nat) : List Nat :=
  values.foldl (fun seen value => if seen.contains value then seen else seen ++ [value]) []

/-! ## The consumer's description -/

/-- Ask the broker for a durable consumer's description. -/
private def consumerInfo (client : Client) (consumer : String) :
    IO (Except String Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumer with
    | .ok request => pure request
    | .error message => throw (IO.userError message)
  match ← client.request request.subject
      (Api.Consumer.InfoRequest.body request).compress.toUTF8 2000 with
  | .error error => return .error s!"the consumer info request failed: {error.message}"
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

/-- The bounded wait for a durable consumer: retry the broker description
until it exists or the deadline passes, failing early when the server child has
already exited. -/
private partial def awaitConsumerLoop (client : Client) (consumer label : String)
    (serverExit : IO (Option UInt32)) (serverDiagnostics : IO String) (deadline : Nat) :
    IO Api.Consumer.ConsumerInfo := do
  match ← consumerInfo client consumer with
  | .ok info => return info
  | .error message =>
    match ← serverExit with
    | some code =>
      throw (IO.userError
        s!"the {label} exited with status {code} before the broker reported the durable \
           consumer\n{← serverDiagnostics}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the broker did not report the durable consumer {consumer} on {streamName} within \
             20000 ms: {message}\n{← serverDiagnostics}")
      sleepMillis 20
      awaitConsumerLoop client consumer label serverExit serverDiagnostics deadline

/-- Wait until the broker describes the durable consumer the named server
ensures, failing early when the server child has already exited. -/
private def awaitConsumer (client : Client) (consumer label : String)
    (serverExit : IO (Option UInt32)) (serverDiagnostics : IO String) :
    IO Api.Consumer.ConsumerInfo := do
  awaitConsumerLoop client consumer label serverExit serverDiagnostics ((← IO.monoMsNow) + 20000)

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JS2 does)")
  traceRows <$> IO.FS.readFile path

/-- Wait, within a bounded deadline, for the worker's initial pull request to
appear in the trace, so both callers submit into a fetch that is already
outstanding rather than racing its publication. -/
private partial def awaitInitialFetchLoop (deadline : Nat) : IO Unit := do
  let rows ← readTrace
  let requested := (inboundEntries rows).any fun entry =>
    entry.publication.subject == fetchSubject
  if requested then return ()
  if (← IO.monoMsNow) ≥ deadline then
    throw (IO.userError
      s!"the broker trace shows no pull request on {repr fetchSubject} within the deadline; \
         the pull server did not begin fetching")
  sleepMillis 20
  awaitInitialFetchLoop deadline

/-- Wait for the worker's initial pull request before the callers submit. -/
private def awaitInitialFetch : IO Unit := do
  awaitInitialFetchLoop ((← IO.monoMsNow) + 15000)

/-! ## The scenario's own relation -/

/-- One caller's run: the body it submitted, its exit status, and the output it
printed. -/
private structure CallerRun where
  /-- The distinctive body the caller submitted. -/
  body : String
  /-- The caller's exit status. -/
  exitCode : UInt32
  /-- The caller's stdout. -/
  stdout : String
  /-- The caller's stderr. -/
  stderr : String

/-- The problems one caller's own output shows. -/
private def callerProblems (run : CallerRun) : List String :=
  let expected := resultPrefix ++ run.body
  let exitProblems :=
    if run.exitCode == 0 then []
    else
      [s!"the caller that submitted {repr run.body} exited {run.exitCode}; \
          stderr {repr run.stderr}"]
  let stdoutProblems :=
    if run.stdout == expected || run.stdout == expected ++ "\n" then []
    else
      [s!"the caller that submitted {repr run.body} printed {repr run.stdout}, but the result \
          the work payload composes is {repr expected}"]
  exitProblems ++ stdoutProblems

/-- The problems the two work publications show when bound to the two
submissions: both submitted bodies must appear exactly once, with distinct
application inboxes. -/
private def workBindingProblems (callers : List CallerRun)
    (works : List PublishedWork) : List String :=
  let expectedBodies := callers.map fun run => run.body
  let bodies := works.map fun work => work.body
  let missing := callers.filterMap fun run =>
    if bodies.contains run.body then none
    else
      some s!"the broker trace shows no inbound work publication carrying the submitted \
        body {repr run.body}"
  let unexpectedBodies := bodies.filter fun body => !expectedBodies.contains body
  let unexpected :=
    if unexpectedBodies.isEmpty then []
    else
      [s!"the broker trace's work publications carry bodies outside the two submissions: \
          {repr unexpectedBodies}"]
  let duplicated := expectedBodies.filterMap fun body =>
    let count := (bodies.filter fun candidate => candidate == body).length
    if count == 1 then none
    else
      some s!"the broker trace shows {count} work publications carrying the submitted body \
        {repr body}, expected exactly one"
  let replies := works.map fun work => work.reply
  let replyProblems :=
    if (distinctStrings replies).length == replies.length then []
    else
      [s!"the work payloads do not name distinct application inboxes: {repr replies}"]
  missing ++ unexpected ++ duplicated ++ replyProblems

/-- The problems the result publications show: for each parsed work payload, an
inbound publication on exactly its own `reply` inbox carrying `pull:` followed
by exactly its own `body`. -/
private def resultProblems (rows : List TraceRow) (works : List PublishedWork) : List String :=
  (works.map fun work =>
    let expected := resultPrefix ++ work.body
    let entries := (inboundEntries rows).filter fun entry =>
      entry.publication.subject == work.reply && entry.body == some expected
    match entries with
    | [entry] =>
      if entry.publication.headerSize.isSome then
        [s!"the publication on the caller's inbox {repr work.reply} carries a header block, \
            not the service's plain result body"]
      else if entry.publication.totalSize != expected.toUTF8.size then
        [s!"the publication on {repr work.reply} declares {entry.publication.totalSize} bytes \
            but the expected result {repr expected} is {expected.toUTF8.size} bytes"]
      else []
    | [] =>
      [s!"the broker trace shows no inbound publication on the caller's inbox \
          {repr work.reply} carrying the result {repr expected}"]
    | entries =>
      [s!"the broker trace shows {entries.length} inbound publications on {repr work.reply} \
          carrying the result, expected exactly one"]).flatten

/-- The maximum number of deliveries outstanding at once, scanning one
connection's traced lines in order. -/
private def maximumOutstanding (rows : List TraceRow) (workerCid : Nat)
    (deliveryOrdinals ackOrdinals : List Nat) : Nat :=
  let rec go (best current : Nat) : List TraceRow → Nat
    | [] => best
    | row :: rest =>
      if deliveryOrdinals.contains row.ordinal then
        let next := current + 1
        go (if best < next then next else best) next rest
      else if ackOrdinals.contains row.ordinal then
        go best (current - 1) rest
      else go best current rest
  go 0 0 (rowsFor rows workerCid)

/-- The problems the worker's deliveries and settlements show: two deliveries
whose replies decode to `SERVICE`/`pull-worker`, each followed by exactly one
`+ACK` publication on its own raw reply subject on the delivery's own
connection, and never more than one of them outstanding. -/
private def deliveryProblems (rows : List TraceRow) : List String :=
  let deliveries : List (OutboundEntry × String × Ack.AckAddress) :=
    (outboundEntries rows).filterMap fun entry =>
      match entry.message.reply with
      | some subject =>
        match Ack.AckAddress.parse subject with
        | .ok address =>
          if address.stream == streamName && address.consumer == consumerName then
            some (entry, subject, address)
          else none
        | .error _ => none
      | none => none
  let countProblems :=
    if deliveries.length == 2 then []
    else
      [s!"the broker trace shows {deliveries.length} outbound deliveries whose reply decodes \
          to {streamName}/{consumerName}, expected exactly two"]
  let acknowledgementsFor (subject : String) : List InboundEntry :=
    (inboundEntries rows).filter fun entry =>
      entry.publication.subject == subject && entry.body == some acknowledgement
  let acknowledgementProblems := (deliveries.map fun (delivery, subject, _) =>
    match acknowledgementsFor subject with
    | [ack] =>
      let orderProblems :=
        if delivery.ordinal < ack.ordinal then []
        else
          [s!"the inbound {acknowledgement} on {repr subject} (trace position {ack.ordinal}) \
              does not follow the delivery (trace position {delivery.ordinal})"]
      let connectionProblems :=
        if ack.cid == delivery.cid then []
        else
          [s!"the inbound {acknowledgement} on {repr subject} arrived on connection {ack.cid}, \
              not the delivery's own connection {delivery.cid}"]
      let completeBody :=
        if ack.publication.headerSize.isNone
            && ack.publication.totalSize == acknowledgement.toUTF8.size then []
        else
          [s!"the inbound publication on {repr subject} declares \
              {ack.publication.totalSize} bytes, not the complete \
              {acknowledgement.toUTF8.size}-byte {acknowledgement} body"]
      orderProblems ++ connectionProblems ++ completeBody
    | [] =>
      [s!"the broker trace shows no inbound PUB on the delivery's own raw reply subject \
          {repr subject} with the complete body {acknowledgement}"]
    | entries =>
      [s!"the broker trace shows {entries.length} inbound PUBs on {repr subject} with body \
          {acknowledgement}, expected exactly one"]).flatten
  let cids := distinctNats (deliveries.map fun (entry, _, _) => entry.cid)
  let connectionProblems :=
    if cids.length == 1 then []
    else
      [s!"the deliveries arrived on {cids.length} different worker connections: {repr cids}"]
  let sequences := deliveries.map fun (_, _, address) => address.streamSeq
  let sequenceProblems :=
    if (distinctNats sequences).length == sequences.length then []
    else
      [s!"the deliveries do not name distinct stream sequences: {repr sequences}"]
  let ackPairs := deliveries.filterMap fun (delivery, subject, _) =>
    match acknowledgementsFor subject with
    | [ack] => some (ack.ordinal, delivery.ordinal)
    | _ => none
  let workerCid :=
    match cids with
    | cid :: _ => cid
    | [] => 0
  let outstanding :=
    maximumOutstanding rows workerCid
      (deliveries.map fun (entry, _, _) => entry.ordinal)
      (ackPairs.map fun (ackOrdinal, _) => ackOrdinal)
  let outstandingProblems :=
    if outstanding ≤ windowBound then []
    else
      [s!"the worker held {outstanding} deliveries outstanding at once (deliveries at trace \
          positions {repr (deliveries.map fun (entry, _, _) => entry.ordinal)}, matching \
          {acknowledgement} publications at {repr (ackPairs.map fun (ackOrdinal, _) => ackOrdinal)}), \
          but the pull window bound is {windowBound}"]
  countProblems ++ acknowledgementProblems ++ connectionProblems ++ sequenceProblems ++
    outstandingProblems

/-- The problems one consumer's `deliver_subject` reading shows, read through
the same `config.deliver_subject` field for both consumers: a push consumer
names its delivery subject and a pull consumer has none. -/
private def deliverSubjectProblems (consumer : String) (expected : Option String)
    (info : Api.Consumer.ConsumerInfo) : List String :=
  match expected, info.config.deliver_subject with
  | some subject, some observed =>
    if observed == subject then []
    else
      [s!"the {consumer} consumer configures deliver_subject {repr observed}, expected \
          {repr subject}"]
  | some subject, none =>
    [s!"the {consumer} consumer configures no deliver_subject, expected {repr subject}"]
  | none, none => []
  | none, some observed =>
    [s!"the {consumer} consumer configures deliver_subject {repr observed}, but a pull \
        consumer has none"]

/-- The problems the consumer description shows: the durable consumer's name,
its stream, its `max_waiting` bound, and its absent `deliver_subject`. -/
private def consumerProblems (info? : Option Api.Consumer.ConsumerInfo) : List String :=
  match info? with
  | none =>
    [s!"could not read the {consumerName} consumer description from the broker"]
  | some info =>
    let nameProblems :=
      if info.name == consumerName && info.stream_name == streamName then []
      else
        [s!"the broker describes consumer {repr info.name} on stream \
            {repr info.stream_name}, expected {consumerName} on {streamName}"]
    let waitingProblems :=
      match info.config.max_waiting with
      | some waiting =>
        if waiting == maxWaiting then []
        else
          [s!"the {consumerName} consumer's max_waiting is {waiting}, expected {maxWaiting}"]
      | none =>
        [s!"the {consumerName} consumer description carries no max_waiting"]
    nameProblems ++ waitingProblems ++
      deliverSubjectProblems consumerName none info

/-- The same-run positive control for the `deliver_subject` reading: the
broker's description of the push consumer must report a present delivery
subject through the detector whose absence the pull consumer's description
asserts. -/
private def pushControlProblems (info : Api.Consumer.ConsumerInfo) : List String :=
  deliverSubjectProblems pushConsumerName (some pushDeliverySubject) info

/-- The problems the batch the worker asked for shows: at least one pull
request, and every request asks for exactly the window bound. -/
private def fetchProblems (rows : List TraceRow) : List String :=
  match fetchBatches rows with
  | .error message => [message]
  | .ok batches =>
    if batches.isEmpty then
      [s!"the broker trace shows no pull request on {repr fetchSubject}"]
    else if (batches.filter fun batch => batch != windowBound).isEmpty then []
    else
      [s!"the pull requests asked for batches {repr batches}, but the pull window bound is \
          {windowBound}: every request must ask for exactly {windowBound}"]

/-- Every problem the `Then` states, in the planner's terms. -/
private def scenarioProblems (rows : List TraceRow) (callers : List CallerRun)
    (pushInfo : Api.Consumer.ConsumerInfo) (info? : Option Api.Consumer.ConsumerInfo) :
    List String :=
  let (parseProblems, works) :=
    match publishedWorks rows with
    | .ok works => ([], works)
    | .error message => ([message], [])
  let callersProblems := (callers.map callerProblems).flatten
  parseProblems ++ callersProblems ++ workBindingProblems callers works ++
    resultProblems rows works ++ fetchProblems rows ++ deliveryProblems rows ++
    pushControlProblems pushInfo ++ consumerProblems info?

/-- The scenario observations, once the bounded wait has settled. -/
private structure Scenario where
  /-- The problems observed at the last reading; empty when the relation held. -/
  problems : List String

/-- Poll the trace and the consumer description until every stated relation
holds or the deadline passes.  The last reading is returned either way, so a
relation that never holds is reported by the scenario's own assertion rather
than by this wait. -/
private partial def awaitScenarioLoop (client : Client) (callers : List CallerRun)
    (pushInfo : Api.Consumer.ConsumerInfo) (deadline : Nat) : IO Scenario := do
  let rows ← readTrace
  let info? ←
    match ← consumerInfo client consumerName with
    | .ok info => pure (some info)
    | .error _ => pure none
  let problems := scenarioProblems rows callers pushInfo info?
  if problems.isEmpty then return { problems }
  if (← IO.monoMsNow) ≥ deadline then return { problems }
  sleepMillis 50
  awaitScenarioLoop client callers pushInfo deadline

/-- Wait a bounded time for the two submissions' relations to settle. -/
private def awaitScenario (client : Client) (callers : List CallerRun)
    (pushInfo : Api.Consumer.ConsumerInfo) : IO Scenario := do
  awaitScenarioLoop client callers pushInfo ((← IO.monoMsNow) + 15000)

/-! ## The observed executables -/

/-- A started pull server process and the ways to stop it, read its exit
status, and collect its diagnostics. -/
private structure Worker where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote, once it has been stopped. -/
  diagnostics : IO String

/-- Start a service server binary against the broker. -/
private def startWorker (label : String) (binary : String) (port : UInt16) : IO Worker := do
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
    pure s!"{label} stdout {repr out}, stderr {repr err}"
  return { stop, exitCode := tryExit, diagnostics }

/-- The bounded wait for a caller child to exit. -/
private partial def awaitClientExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (deadline : Nat) : IO (Option UInt32) := do
  match ← child.tryWait with
  | some code => return some code
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    sleepMillis 10
    awaitClientExit child deadline

/-- A caller process started against the broker, with the bounded wait that
collects its exit status and output. -/
private structure Caller where
  /-- Wait for the child to exit and collect its observations. -/
  finish : IO CallerRun

/-- Start one caller for one pull work item without waiting for it, so two
callers can submit concurrently. -/
private def startCaller (port : UInt16) (body : String) : IO Caller := do
  let child ← IO.Process.spawn
    { cmd := callerBinary
      args := #["pull", body, toString port]
      stdout := .piped
      stderr := .piped }
  let outTask ← IO.asTask child.stdout.readToEnd _root_.Task.Priority.dedicated
  let errTask ← IO.asTask child.stderr.readToEnd _root_.Task.Priority.dedicated
  let finish : IO CallerRun := do
    let (outResult, errResult) ← awaitCapturePair outTask errTask 20000
    if captureTimedOut outResult || captureTimedOut errResult then
      child.kill
      let (drainedOut, drainedErr) ← awaitCapturePair outTask errTask 2000
      let _ ← child.wait
      let out := captureTextOr "stdout" drainedOut
      let err := captureTextOr "stderr" drainedErr
      throw (IO.userError
        s!"the caller for {repr body} did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
    let exitCode ←
      match ← awaitClientExit child ((← IO.monoMsNow) + 20000) with
      | some code => pure code
      | none =>
        child.kill
        let _ ← child.wait
        let out := captureTextOr "stdout" outResult
        let err := captureTextOr "stderr" errResult
        throw (IO.userError
          s!"the caller for {repr body} did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
    let out ← captureText s!"the caller for {repr body} stdout" outResult
    let err ← captureText s!"the caller for {repr body} stderr" errResult
    pure { body, exitCode, stdout := out, stderr := err }
  return { finish }

/-- Start the observing client against the broker. -/
private def startObserver (port : UInt16) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId := "contracts-jetstream-service-js2" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the observing client could not start: {error.message}")

/-- Run the two concurrent submissions and the relation their trace records. -/
private def exercise (client : Client) (port : UInt16)
    (pushInfo : Api.Consumer.ConsumerInfo) : IO Unit := do
  awaitInitialFetch
  let first ← startCaller port firstBody
  let second ← startCaller port secondBody
  let firstRun ← first.finish
  let secondRun ← second.finish
  let callers := [firstRun, secondRun]
  let scenario ← awaitScenario client callers pushInfo
  if !scenario.problems.isEmpty then
    throw (IO.userError
      s!"the two pull submissions do not satisfy the window and inbox relation: \
         {String.intercalate "; " scenario.problems}")

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let client ← startObserver port
    try
      let push ← startWorker "push server" pushServerBinary port
      try
        let pushInfo ←
          awaitConsumer client pushConsumerName "push server" push.exitCode push.diagnostics
        let worker ← startWorker "pull server" serverBinary port
        try
          let _ ← awaitConsumer client consumerName "pull server" worker.exitCode
            worker.diagnostics
          exercise client port pushInfo
        finally
          worker.stop
      finally
        push.stop
    finally
      let _ ← client.close
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServiceJS2Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceJS2Contract.runScenario args)
