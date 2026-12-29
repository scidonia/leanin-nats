/-
  JS1: the JetStream push service answers on the application inbox the work
  payload names and acknowledges the delivery only after that answer.

  Actor: a caller running `jetstream-service-caller push`.
  Boundary: the built caller and push-server executables, the local broker's
  verbose protocol trace, and its durable push consumer description.
  Given: a fresh `nats-server` with a temporary store; the push server's
  stream `SERVICE` and durable consumer `push-worker`; one submitted work
  payload carrying a distinctive body and the caller's application inbox.
  When: the caller submits that one work item through the built executable.
  Then: the traced publication on `service.work.push` parses to a `reply`
  inbox and a `body`; the traced result publication on exactly that inbox
  carries `push:` followed by that body; the caller's printed stdout is that
  result; the traced push delivery names an exact raw `$JS.ACK` reply whose
  fields decode to stream `SERVICE`, consumer `push-worker` and a stream
  sequence; on the delivery's own connection the result publication precedes
  an inbound `PUB` on that exact raw reply whose complete body is `+ACK`; and
  the consumer's `ack_floor.stream_seq` reaches that same delivery's parsed
  stream sequence.  A push delivery is selected by its acknowledgement reply,
  because the broker traces the delivered message under the stream's work
  subject and names the delivery route only in the worker's subscription.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  A delivery header is paired only with
  the payload line that follows it on the same connection, and a traced body
  is accepted only when its declared byte size agrees with the parsed payload,
  so a truncated line cannot satisfy a relation.  The acknowledgement floor is
  polled under a bounded deadline shorter than the consumer's acknowledgement
  wait; the scenario fails at its own assertion when the floor never reaches
  the delivery's stream sequence.
-/
import TransportBridge
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol

open TransportBridge
open Nats.JetStream
open Std
open Std.Async

namespace JetStreamServiceJS1Contract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service (push): the result reaches the inbox the work payload names, and the delivery's own +ACK follows it on the worker connection with the consumer's acknowledgement floor reaching that delivery"

/-- The one body the caller submits: distinctive, and plain printable ASCII so
it survives both the JSON payload and the broker's quoted payload trace
unchanged. -/
private def invocationPayload : String :=
  "JS1 distinctive body 7c3e: push completion acknowledged"

/-- The stream the push server ensures. -/
private def streamName : String := "SERVICE"

/-- The durable push consumer's name. -/
private def consumerName : String := "push-worker"

/-- The work subject the push consumer filters. -/
private def workSubject : String := "service.work.push"

/-- The subject the push consumer's deliveries arrive on. -/
private def deliverySubject : String := "service.deliver.push"

/-- The acknowledgement command the push runtime publishes for `.ack`. -/
private def acknowledgement : String := "+ACK"

/-- The prefix the service composes ahead of the body it handled. -/
private def resultPrefix : String := "push:"

/-- The built push server binary, relative to the package root. -/
private def serverBinary : String := ".lake/build/bin/jetstream-service-push-server"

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

/-- The work payload the caller published: the inbox to answer on and the body
to handle, read from the JSON members the payload names. -/
private structure PublishedWork where
  /-- The application inbox the payload names. -/
  reply : String
  /-- The body the payload names. -/
  body : String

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

/-- The one work payload the caller published on the push work subject. -/
private def publishedWork (rows : List TraceRow) : Except String PublishedWork := do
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
  pure { reply, body }

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JS1 does)")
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

/-! ## The consumer's description -/

/-- Ask the broker for the durable push consumer's description. -/
private def consumerInfo (client : Client) :
    IO (Except String Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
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
        s!"the push server exited with status {code} before the broker reported the durable \
           consumer\n{← serverDiagnostics}")
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        throw (IO.userError
          s!"the broker did not report the durable consumer {consumerName} on {streamName} within \
             20000 ms: {message}\n{← serverDiagnostics}")
      sleepMillis 20
      awaitConsumerLoop client serverExit serverDiagnostics deadline

/-- Wait until the broker describes the durable consumer the push server
ensures, failing early when the server child has already exited. -/
private def awaitConsumer (client : Client) (serverExit : IO (Option UInt32))
    (serverDiagnostics : IO String) : IO Api.Consumer.ConsumerInfo := do
  awaitConsumerLoop client serverExit serverDiagnostics ((← IO.monoMsNow) + 20000)

/-! ## The scenario's own relation -/

/-- The relations the `Then` states, as the problems a run observed.  Every
operand is parsed and bound: the work payload's own `reply` and `body`, the
result publication's subject and payload, the delivery's raw acknowledgement
reply and decoded stream sequence, the `+ACK` publication's subject and
payload, and the consumer's acknowledgement floor. -/
private def completionProblems (rows : List TraceRow) (workReply : String)
    (expectedResult : String) (info? : Option Api.Consumer.ConsumerInfo) : List String :=
  let inbound := inboundEntries rows
  let outbound := outboundEntries rows
  let results := inbound.filter fun entry =>
    entry.publication.subject == workReply && entry.body == some expectedResult
  let resultProblems : List String :=
    match results with
    | [entry] =>
      if entry.publication.headerSize.isSome then
        [s!"the publication on the caller's inbox {repr workReply} carries a header block, not the \
            service's plain result body"]
      else if entry.publication.totalSize != expectedResult.toUTF8.size then
        [s!"the publication on {repr workReply} declares {entry.publication.totalSize} bytes but \
            the traced result body is {expectedResult.toUTF8.size} bytes"]
      else []
    | [] =>
      [s!"the broker trace shows no inbound publication on the caller's inbox {repr workReply} \
          carrying the result {repr expectedResult}"]
    | entries =>
      [s!"the broker trace shows {entries.length} inbound publications on {repr workReply} \
          carrying the result, expected exactly one"]
  let resultEntry? : Option InboundEntry :=
    match results with
    | [entry] => some entry
    | _ => none
  let deliveries := outbound.filter fun entry =>
    match entry.message.reply with
    | some subject =>
      match Ack.AckAddress.parse subject with
      | .ok address => address.stream == streamName && address.consumer == consumerName
      | .error _ => false
    | none => false
  let delivery? : Option (OutboundEntry × String × Ack.AckAddress) :=
    match deliveries with
    | [entry] =>
      match entry.message.reply with
      | some subject =>
        match Ack.AckAddress.parse subject with
        | .ok address => some (entry, subject, address)
        | .error _ => none
      | none => none
    | _ => none
  let acknowledgementFrames : List (String × Option String) :=
    (outbound.filter fun entry =>
      match entry.message.reply with
      | some subject =>
        match Ack.AckAddress.parse subject with
        | .ok _ => true
        | .error _ => false
      | none => false).map fun entry => (entry.message.subject, entry.message.reply)
  let deliveryProblems : List String :=
    match deliveries with
    | [] =>
      [s!"the broker trace shows no outbound push delivery whose reply decodes to the \
          {streamName}/{consumerName} acknowledgement address; the outbound messages carrying an \
          acknowledgement reply were {repr acknowledgementFrames}"]
    | [entry] =>
      match entry.message.reply with
      | some subject =>
        match Ack.AckAddress.parse subject with
        | .ok _ => []
        | .error message =>
          [s!"the push delivery's reply subject {repr subject} is not an acknowledgement \
              address: {message}; the delivery line was {repr entry.message}"]
      | none =>
        [s!"the outbound push delivery carries no acknowledgement reply subject; the delivery \
            line was {repr entry.message}"]
    | entries =>
      [s!"the broker trace shows {entries.length} push deliveries for \
          {streamName}/{consumerName}, expected exactly one"]
  match resultEntry?, delivery? with
  | some result, some (delivery, ackSubject, address) =>
    let connectionProblems : List String :=
      if result.cid == delivery.cid then []
      else
        [s!"the result publication and the push delivery are on different broker connections \
            (result cid {result.cid}, delivery cid {delivery.cid})"]
    let acknowledgements := inbound.filter fun entry =>
      entry.publication.subject == ackSubject && entry.body == some acknowledgement
    let ackProblems : List String :=
      match acknowledgements with
      | [ack] =>
        let orderProblems : List String :=
          if result.ordinal < ack.ordinal then []
          else
            [s!"the inbound {acknowledgement} on {repr ackSubject} (trace position {ack.ordinal}) \
                does not follow the result publication on {repr workReply} (trace position \
                {result.ordinal})"]
        let sameConnection : List String :=
          if ack.cid == delivery.cid then []
          else
            [s!"the inbound {acknowledgement} on {repr ackSubject} arrived on connection {ack.cid}, \
                not the delivery's own connection {delivery.cid}"]
        let completeBody : List String :=
          if ack.publication.headerSize.isNone
              && ack.publication.totalSize == acknowledgement.toUTF8.size then []
          else
            [s!"the inbound publication on {repr ackSubject} declares \
                {ack.publication.totalSize} bytes, not the complete {acknowledgement.toUTF8.size}-byte \
                {acknowledgement} body"]
        orderProblems ++ sameConnection ++ completeBody
      | [] =>
        [s!"the broker trace shows no inbound PUB on the delivery's own reply subject \
            {repr ackSubject} with the complete body {acknowledgement}"]
      | entries =>
        [s!"the broker trace shows {entries.length} inbound PUBs on {repr ackSubject} with body \
            {acknowledgement}, expected exactly one"]
    let floorProblems : List String :=
      match info? with
      | none =>
        [s!"could not read the {consumerName} consumer description while waiting for its \
            acknowledgement floor to reach stream sequence {address.streamSeq}"]
      | some info =>
        if info.ack_floor.stream_seq == address.streamSeq then []
        else
          [s!"the {consumerName} ack_floor.stream_seq is {info.ack_floor.stream_seq}, but the \
              delivery {repr ackSubject} names stream sequence {address.streamSeq}"]
    resultProblems ++ deliveryProblems ++ connectionProblems ++ ackProblems ++ floorProblems
  | _, _ => resultProblems ++ deliveryProblems

/-- The completion observations, once the bounded wait has settled. -/
private structure Completion where
  /-- The problems observed at the last reading; empty when the relation held. -/
  problems : List String

/-- Poll the trace and the consumer description until the completion relation
holds or the deadline passes.  The last reading is returned either way, so a
relation that never holds is reported by the scenario's own assertion rather
than by this wait. -/
private partial def awaitCompletionLoop (client : Client) (workReply : String)
    (expectedResult : String) (deadline : Nat) : IO Completion := do
  let rows ← readTrace
  let info? ←
    match ← consumerInfo client with
    | .ok info => pure (some info)
    | .error _ => pure none
  let problems := completionProblems rows workReply expectedResult info?
  if problems.isEmpty then return { problems }
  if (← IO.monoMsNow) ≥ deadline then return { problems }
  sleepMillis 50
  awaitCompletionLoop client workReply expectedResult deadline

/-- Wait a bounded time for the delivery's acknowledgement to follow the
result, well inside the consumer's acknowledgement wait. -/
private def awaitCompletion (client : Client) (workReply : String)
    (expectedResult : String) : IO Completion := do
  awaitCompletionLoop client workReply expectedResult ((← IO.monoMsNow) + 5000)

/-! ## The observed executables -/

/-- A started push server process and the ways to stop it, read its exit
status, and collect its diagnostics. -/
private structure Worker where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- Everything the child wrote, once it has been stopped. -/
  diagnostics : IO String

/-- Start the push server binary against the broker. -/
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
    pure s!"push server stdout {repr out}, stderr {repr err}"
  return { stop, exitCode := tryExit, diagnostics }

/-- The bounded wait for the caller child to exit. -/
private partial def awaitClientExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (deadline : Nat) : IO (Option UInt32) := do
  match ← child.tryWait with
  | some code => return some code
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    sleepMillis 10
    awaitClientExit child deadline

/-- Run the caller once for one push work item, under a bounded wait, and
return its exit status and captured output. -/
private def runCaller (port : UInt16) : IO (UInt32 × String × String) := do
  let child ← IO.Process.spawn
    { cmd := callerBinary
      args := #["push", invocationPayload, toString port]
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
      s!"the caller did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
  let exitCode ←
    match ← awaitClientExit child ((← IO.monoMsNow) + 20000) with
    | some code => pure code
    | none =>
      child.kill
      let _ ← child.wait
      let out := captureTextOr "stdout" outResult
      let err := captureTextOr "stderr" errResult
      throw (IO.userError
        s!"the caller did not exit within 20000 ms; stdout {repr out}, stderr {repr err}")
  let out ← captureText "the caller stdout" outResult
  let err ← captureText "the caller stderr" errResult
  return (exitCode, out, err)

/-- Start the observing client against the broker. -/
private def startObserver (port : UInt16) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId := "contracts-jetstream-service-js1" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the observing client could not start: {error.message}")

/-- The caller's single submission and the relation its trace records. -/
private def exercise (client : Client) (port : UInt16) : IO Unit := do
  let (exitCode, stdoutText, stderrText) ← runCaller port
  let rows ← readTrace
  let work ←
    match publishedWork rows with
    | .ok work => pure work
    | .error message => throw (IO.userError message)
  if work.body != invocationPayload then
    throw (IO.userError
      s!"the caller published the body {repr work.body}, expected the invocation payload \
         {repr invocationPayload}")
  if exitCode != 0 then
    throw (IO.userError
      s!"the caller exited {exitCode}; stdout {repr stdoutText}, stderr {repr stderrText}")
  let expectedResult := resultPrefix ++ work.body
  if !(stdoutText == expectedResult || stdoutText == expectedResult ++ "\n") then
    throw (IO.userError
      s!"the caller printed {repr stdoutText}, but the result the work payload composes is \
         {repr expectedResult}")
  let completion ← awaitCompletion client work.reply expectedResult
  if !completion.problems.isEmpty then
    throw (IO.userError
      s!"the caller's result on {repr work.reply} is not followed by the delivery's own \
         acknowledgement: {String.intercalate "; " completion.problems}")

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let client ← startObserver port
    try
      let worker ← startWorker serverBinary port
      try
        let _ ← awaitConsumer client worker.exitCode worker.diagnostics
        awaitSubscribed ((← IO.monoMsNow) + 15000)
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

end JetStreamServiceJS1Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceJS1Contract.runScenario args)
