/-
  JS3: a refused push result publication is settled `-NAK`, the same stream
  sequence is redelivered, and the retry's result reaches the caller's inbox
  before that retry's `+ACK`.

  Actor: a caller running `jetstream-service-caller push`.
  Boundary: the built caller executable, the local broker's verbose protocol
  trace, and the caller's printed result.
  Given: a fresh `nats-server` with a temporary store; the test-only
  `jetstream-service-push-fault-server` runs the production push worker with a
  one-shot publisher that refuses its first result publication before any
  `PUB`, then delegates every later result to the client; it ensures stream
  `SERVICE` and durable push consumer `push-worker`; the caller submits one
  work payload carrying a distinctive body and its own application inbox.
  When: the caller submits that one work item through the built executable.
  Then: the work publication parses to a `reply` inbox and a `body`; the same
  `SERVICE`/`push-worker` stream sequence is delivered at `delivery=1`, its
  exact raw acknowledgement reply is settled with the complete body `-NAK`, and
  the same stream sequence is redelivered at `delivery=2`; exactly one result
  publication on the parsed `reply` carries `push:` followed by the parsed
  `body`, after the retried delivery and before the complete `+ACK` on the
  retried delivery's exact raw reply; and the caller prints that result.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  A header line is paired only with the
  payload line that follows it on the same connection, and a traced body is
  accepted only when its declared byte size agrees with the parsed payload, so
  a truncated line cannot satisfy a relation.  The result detector finds its
  positive control — the result on the retry — before asserting that no
  matching result preceded the redelivery.  The trace is polled for less than
  the caller's result deadline, so a first delivery that is acknowledged
  instead of `-NAK`ed is reported from the trace and its missing redelivery,
  not from the caller's timeout.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol

open TransportBridge
open Nats.JetStream
open Std
open Std.Async

namespace JetStreamServiceJS3Contract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service (push): a refused result publication is settled -NAK, the same stream sequence is redelivered, and the retry's result reaches the caller's inbox before that retry's +ACK"

/-- The one body the caller submits: distinctive, and plain printable ASCII so
it survives both the JSON payload and the broker's quoted payload trace
unchanged. -/
private def invocationPayload : String :=
  "JS3 distinctive body 45c1: the refused result is retried and answered"

/-- The stream the fault worker ensures. -/
private def streamName : String := "SERVICE"

/-- The durable push consumer's name. -/
private def consumerName : String := "push-worker"

/-- The work subject the push consumer filters. -/
private def workSubject : String := "service.work.push"

/-- The subject the push consumer's deliveries arrive on. -/
private def deliverySubject : String := "service.deliver.push"

/-- The acknowledgement command the push runtime publishes for `.nak`. -/
private def nakCommand : String := "-NAK"

/-- The acknowledgement command the push runtime publishes for `.ack`. -/
private def ackCommand : String := "+ACK"

/-- The prefix the service composes ahead of the body it handled. -/
private def resultPrefix : String := "push:"

/-- The test-only push worker whose first result publication is refused,
relative to the package root. -/
private def faultServerBinary : String :=
  ".lake/build/bin/jetstream-service-push-fault-server"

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

/-- Wait for a captured stream task for at most `milliseconds`. -/
private def awaitCapture (task : Task (Except IO.Error String)) (milliseconds : Nat) :
    IO Capture := do
  if ← pollUntil ((← IO.monoMsNow) + milliseconds) (do return ← IO.hasFinished task) then
    finishedCapture task
  else
    pure .timeout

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

/-- One inbound subscription line, with its trace position. -/
private structure InboundSubscription where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The subject the subscription was created on. -/
  subject : String

/-- The subscriptions one connection recorded, in trace order. -/
private def inboundSubscriptions (rows : List TraceRow) (cid : Nat) :
    List InboundSubscription :=
  (rowsFor rows cid).filterMap fun row =>
    match row.text.dropPrefix? "<<- [SUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | subject :: _ => some { ordinal := row.ordinal, subject }
        | [] => none
      | none => none
    | none => none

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

/-- The work payload the caller published: the inbox to answer on and the body
to handle, read from the JSON members the payload names. -/
private structure PublishedWork where
  /-- The application inbox the payload names. -/
  reply : String
  /-- The body the payload names. -/
  body : String

/-- The work publication, with the traced line it was read from. -/
private structure WorkPublication where
  /-- The inbound publication the caller submitted. -/
  entry : InboundEntry
  /-- The work payload that publication carried. -/
  work : PublishedWork

/-- Read one member of a work payload as a string, naming what is wrong. -/
private def stringMember (json : Json) (name : String) : Except String String := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"the publication on {repr workSubject} is not a JSON object: {json.compress}"
  let value ←
    match json.getObjVal? name with
    | .ok value => pure value
    | .error _ =>
      throw s!"the publication on {repr workSubject} has no JSON member {repr name}"
  match value.getStr? with
  | .ok text => pure text
  | .error _ =>
    throw s!"the publication on {repr workSubject} member {repr name} is not a string: \
      {value.compress}"

/-- The one work publication the caller made on the push work subject. -/
private def publishedWork (rows : List TraceRow) : Except String WorkPublication := do
  let publications := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == workSubject
  let entry ←
    match publications with
    | [entry] => pure entry
    | [] =>
      throw s!"the broker trace shows no inbound publication on {repr workSubject}"
    | entries =>
      throw s!"the broker trace shows {entries.length} inbound publications on {repr workSubject}, \
        expected exactly one"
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
  let reply ← stringMember json "reply"
  let body ← stringMember json "body"
  pure { entry, work := { reply, body } }

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JS3 does)")
  traceRows <$> IO.FS.readFile path

/-- Wait, within a bounded deadline, for the worker's subscription on the push
delivery subject to appear in the trace, so the caller cannot publish before
the delivery route is held. -/
private partial def awaitSubscribed (deadline : Nat) : IO Unit := do
  let rows ← readTrace
  if rows.any fun row => row.text.startsWith s!"<<- [SUB {deliverySubject}" then
    return ()
  if (← IO.monoMsNow) ≥ deadline then
    throw (IO.userError
      s!"the broker trace shows no subscription on {repr deliverySubject} within the deadline")
  sleepMillis 20
  awaitSubscribed deadline

/-! ## The deliveries and the result -/

/-- One push delivery, with the raw acknowledgement reply it names and the
address the reply decodes to. -/
private structure ObservedDelivery where
  /-- The outbound message the delivery was traced as. -/
  entry : OutboundEntry
  /-- The delivery's exact raw acknowledgement reply subject. -/
  ackSubject : String
  /-- The acknowledgement address the raw reply decodes to. -/
  address : Ack.AckAddress

/-- Every outbound push delivery the trace records for the push consumer,
selected by its acknowledgement reply. -/
private def observedDeliveries (rows : List TraceRow) : List ObservedDelivery :=
  (outboundEntries rows).filterMap fun entry =>
    match entry.message.reply with
    | some subject =>
      match Ack.AckAddress.parse subject with
      | .ok address =>
        if address.stream == streamName && address.consumer == consumerName then
          some { entry, ackSubject := subject, address }
        else none
      | .error _ => none
    | none => none

/-- A delivery in words, for a failure line. -/
private def describeDelivery (delivery : ObservedDelivery) : String :=
  s!"delivery={delivery.address.delivery}, streamSeq={delivery.address.streamSeq}, \
    on {repr delivery.ackSubject}"

/-- The inbound publications on one exact subject. -/
private def settlementsFor (inbound : List InboundEntry) (subject : String) :
    List InboundEntry :=
  inbound.filter fun entry => entry.publication.subject == subject

/-- A settlement's body must be exactly the command, with no header block. -/
private def settlementBodyProblems (command : String) (settlement : InboundEntry) :
    List String :=
  if settlement.publication.headerSize.isNone
      && settlement.publication.totalSize == command.toUTF8.size then
    []
  else
    [s!"the inbound publication on {repr settlement.publication.subject} declares \
        {settlement.publication.totalSize} bytes, not the complete \
        {command.toUTF8.size}-byte {command} body"]

/-- The settlement a delivery must carry on its own exact raw reply. -/
private def settlementProblems (inbound : List InboundEntry) (delivery : ObservedDelivery)
    (command : String) : List String :=
  match settlementsFor inbound delivery.ackSubject with
  | [settlement] =>
    let bodyProblems : List String :=
      if settlement.body == some command then []
      else
        [s!"the push delivery ({describeDelivery delivery}) was settled with \
            {repr settlement.body} on its own acknowledgement subject, not {repr command}"]
    bodyProblems ++ settlementBodyProblems command settlement
  | [] =>
    [s!"the broker trace shows no settlement on the acknowledgement subject \
        {repr delivery.ackSubject} of the push delivery ({describeDelivery delivery})"]
  | entries =>
    [s!"the broker trace shows {entries.length} settlements on {repr delivery.ackSubject}, \
        expected exactly one {repr command}; observed bodies \
        {repr (entries.map (fun entry => entry.body))}"]

/-- The result-publication relation, bound to the retried delivery.

The positive control is the one result on the caller's parsed inbox carrying
the composed body after the retried delivery; only once it is found does the
relation assert that no matching result publication preceded the redelivery and
that it precedes the retried delivery's `+ACK`. -/
private def resultProblems (inbound : List InboundEntry) (workReply expectedResult : String)
    (retry : ObservedDelivery) : List String :=
  let matchingResults := inbound.filter fun entry =>
    entry.publication.subject == workReply && entry.body == some expectedResult
  let afterRetry := matchingResults.filter fun entry => entry.ordinal > retry.entry.ordinal
  let beforeRetry := matchingResults.filter fun entry => entry.ordinal < retry.entry.ordinal
  match afterRetry with
  | [entry] =>
    let sizeProblems : List String :=
      if entry.publication.headerSize.isSome then
        [s!"the result publication on {repr workReply} carries a header block, not the \
            service's plain result body"]
      else if entry.publication.totalSize != expectedResult.toUTF8.size then
        [s!"the result publication on {repr workReply} declares \
            {entry.publication.totalSize} bytes but the traced result body is \
            {expectedResult.toUTF8.size} bytes"]
      else []
    let earlyProblems : List String :=
      if beforeRetry.isEmpty then []
      else
        [s!"{beforeRetry.length} result publication(s) on {repr workReply} carrying \
            {repr expectedResult} were traced before the redelivered delivery at trace position \
            {retry.entry.ordinal}"]
    let acknowledgements :=
      (settlementsFor inbound retry.ackSubject).filter fun entry =>
        entry.body == some ackCommand
    let acknowledgementProblems : List String :=
      match acknowledgements with
      | [ack] =>
        let orderProblems : List String :=
          if entry.ordinal < ack.ordinal then []
          else
            [s!"the result publication on {repr workReply} (trace position {entry.ordinal}) \
                does not precede the {ackCommand} on the retry delivery's acknowledgement \
                subject (trace position {ack.ordinal})"]
        orderProblems ++ settlementBodyProblems ackCommand ack
      | [] =>
        [s!"the broker trace shows no {ackCommand} on the retry delivery's acknowledgement \
            subject {repr retry.ackSubject}"]
      | entries =>
        [s!"the broker trace shows {entries.length} {ackCommand} publications on \
            {repr retry.ackSubject}, expected exactly one"]
    sizeProblems ++ earlyProblems ++ acknowledgementProblems
  | [] =>
    let earlyProblems : List String :=
      if beforeRetry.isEmpty then []
      else
        [s!"{beforeRetry.length} result publication(s) on {repr workReply} carrying \
            {repr expectedResult} were traced before the redelivered delivery at trace position \
            {retry.entry.ordinal}, and none after it"]
    [s!"the broker trace shows no result publication on the caller's inbox {repr workReply} \
        carrying {repr expectedResult} after the redelivered delivery at trace position \
        {retry.entry.ordinal}"] ++ earlyProblems
  | entries =>
    [s!"the broker trace shows {entries.length} result publications on {repr workReply} \
        carrying {repr expectedResult} after the redelivery, expected exactly one"]

/-- The relations the `Then` states, as the problems the run observed. -/
private def relationProblems (rows : List TraceRow) (workReply expectedResult : String) :
    List String :=
  let inbound := inboundEntries rows
  let deliveries := observedDeliveries rows
  match deliveries with
  | [] =>
    [s!"the broker trace shows no outbound push delivery whose reply decodes to the \
        {streamName}/{consumerName} acknowledgement address"]
  | [single] =>
    [s!"the broker trace shows only one push delivery for {streamName}/{consumerName} \
        ({describeDelivery single}); the first delivery must settle {repr nakCommand} and the \
        same stream sequence must be redelivered at delivery=2"]
    ++ settlementProblems inbound single nakCommand
  | [first, second] =>
    let (before, after) :=
      if first.entry.ordinal < second.entry.ordinal then (first, second) else (second, first)
    let deliveryCountProblems : List String :=
      if before.address.delivery == 1 && after.address.delivery == 2 then []
      else
        [s!"the two push deliveries for {streamName}/{consumerName} name delivery counts \
            {before.address.delivery} and {after.address.delivery}, not 1 and 2"]
    let sequenceProblems : List String :=
      if before.address.streamSeq == after.address.streamSeq then []
      else
        [s!"the two push deliveries for {streamName}/{consumerName} name stream sequences \
            {before.address.streamSeq} and {after.address.streamSeq}; a redelivery repeats one \
            stream sequence"]
    deliveryCountProblems ++ sequenceProblems
      ++ settlementProblems inbound before nakCommand
      ++ settlementProblems inbound after ackCommand
      ++ resultProblems inbound workReply expectedResult after
  | entries =>
    [s!"the broker trace shows {entries.length} push deliveries for \
        {streamName}/{consumerName}, expected the first delivery and its one redelivery; \
        observed {repr (entries.map describeDelivery)}"]

/-- The problems observed at the last reading of the trace. -/
private structure Observation where
  /-- The problems observed; empty when the relation held. -/
  problems : List String

/-- Poll the trace until the redelivery relation holds or the deadline passes.
The last reading is returned either way, so a relation that never holds is
reported by the scenario's own assertion rather than by this wait. -/
private partial def awaitRelationLoop (workReply expectedResult : String) (deadline : Nat) :
    IO Observation := do
  let problems := relationProblems (← readTrace) workReply expectedResult
  if problems.isEmpty then return { problems }
  if (← IO.monoMsNow) ≥ deadline then return { problems }
  sleepMillis 20
  awaitRelationLoop workReply expectedResult deadline

/-- Wait a bounded time for the redelivery relation; the last reading either
way. -/
private def awaitRelation (workReply expectedResult : String) (deadline : Nat) :
    IO Observation :=
  awaitRelationLoop workReply expectedResult deadline

/-- Poll the trace until the caller's one work publication is readable or the
deadline passes. -/
private partial def awaitWorkLoop (deadline : Nat) : IO (Except String WorkPublication) := do
  match publishedWork (← readTrace) with
  | .ok publication => return .ok publication
  | .error message =>
    if (← IO.monoMsNow) ≥ deadline then return .error message
    sleepMillis 20
    awaitWorkLoop deadline

/-! ## The observed executables -/

/-- A started worker process and the ways to stop it and collect its
diagnostics. -/
private structure Worker where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote, once it has been stopped. -/
  diagnostics : IO String

/-- Start the fault worker binary against the broker. -/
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
    pure s!"fault worker stdout {repr out}, stderr {repr err}"
  return { stop, exitCode := tryExit, diagnostics }

/-- A started caller whose result is read after the trace relation holds. -/
private structure Caller where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote on stdout, once stopped. -/
  stdoutText : IO String
  /-- Everything the child wrote on stderr, once stopped. -/
  stderrText : IO String

/-- Start the caller once for the one push work item. -/
private def startCaller (port : UInt16) : IO Caller := do
  let child ← IO.Process.spawn
    { cmd := callerBinary
      args := #["push", invocationPayload, toString port]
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
  let stdoutText : IO String := do
    stop
    let outResult ← awaitCapture outTask 3000
    captureText "the caller stdout" outResult
  let stderrText : IO String := do
    stop
    let errResult ← awaitCapture errTask 3000
    captureText "the caller stderr" errResult
  return { stop, exitCode := tryExit, stdoutText, stderrText }

/-- The bounded wait for the caller child to exit. -/
private partial def awaitCallerExit (caller : Caller) (deadline : Nat) :
    IO (Option UInt32) := do
  match ← caller.exitCode with
  | some code => return some code
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    sleepMillis 10
    awaitCallerExit caller deadline

/-- Wait for the caller to exit and return its status and output. -/
private def finishCaller (caller : Caller) (milliseconds : Nat) :
    IO (UInt32 × String × String) := do
  let exitCode ←
    match ← awaitCallerExit caller ((← IO.monoMsNow) + milliseconds) with
    | some code => pure code
    | none =>
      caller.stop
      let out ← caller.stdoutText
      let err ← caller.stderrText
      throw (IO.userError
        s!"the caller did not exit within {milliseconds} ms; stdout {repr out}, stderr {repr err}")
  let out ← caller.stdoutText
  let err ← caller.stderrText
  return (exitCode, out, err)

/-! ## The scenario -/

/-- The caller's one submission and the redelivery relation its trace records:
the work payload's own inbox and body, the caller's subscription on that
inbox, the `-NAK` on the first delivery, the same stream sequence redelivered,
the retry's result, its `+ACK`, and the result the caller printed. -/
private def exercise (caller : Caller) : IO Unit := do
  let deadline := (← IO.monoMsNow) + 3000
  let publication ←
    match ← awaitWorkLoop deadline with
    | .ok publication => pure publication
    | .error message => throw (IO.userError message)
  if publication.work.body != invocationPayload then
    throw (IO.userError
      s!"the caller published the body {repr publication.work.body}, expected the invocation \
         payload {repr invocationPayload}")
  let subscriptions := inboundSubscriptions (← readTrace) publication.entry.cid
  let inboxProblems : List String :=
    match subscriptions.find? fun subscription =>
        subscription.subject == publication.work.reply with
    | some subscription =>
      if subscription.ordinal < publication.entry.ordinal then []
      else
        [s!"the caller subscribed {repr publication.work.reply} at trace position \
            {subscription.ordinal}, not before it published the work at trace position \
            {publication.entry.ordinal}"]
    | none =>
      [s!"the work payload names {repr publication.work.reply} as its reply, but the connection \
          that published the work subscribed \
          {repr (subscriptions.map (fun subscription => subscription.subject))}"]
  if !inboxProblems.isEmpty then
    throw (IO.userError
      s!"the caller's application inbox is not the one the work payload names: \
         {String.intercalate "; " inboxProblems}")
  let expectedResult := resultPrefix ++ publication.work.body
  let observation ← awaitRelation publication.work.reply expectedResult deadline
  if !observation.problems.isEmpty then
    throw (IO.userError
      s!"the refused result publication's retry relation did not hold: \
         {String.intercalate "; " observation.problems}")
  let (exitCode, stdoutText, stderrText) ← finishCaller caller 15000
  if exitCode != 0 then
    throw (IO.userError
      s!"the caller exited {exitCode} after the retry result: stdout {repr stdoutText}, \
         stderr {repr stderrText}")
  if !(stdoutText == expectedResult || stdoutText == expectedResult ++ "\n") then
    throw (IO.userError
      s!"the caller printed {repr stdoutText}, but the result publication on its inbox carried \
         {repr expectedResult}")

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let worker ← startWorker faultServerBinary port
    try
      awaitSubscribed ((← IO.monoMsNow) + 15000)
      let caller ← startCaller port
      try
        exercise caller
      finally
        caller.stop
    finally
      worker.stop
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServiceJS3Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceJS3Contract.runScenario args)
