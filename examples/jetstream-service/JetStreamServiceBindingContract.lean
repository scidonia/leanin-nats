/-
  JSB1: a library caller binds one handler to a push consumer and to a pull
  consumer through the service binding, and observes each result on the
  payload's inbox before that delivery's own settlement.

  Actor: the example's scenario driver process, acting as a library caller that
  invokes `Nats.JetStream.Service.run` in-process against the harness's real
  `nats-server` on its own broker connections.

  Boundary: `Service.run`'s public entry point and its
  `Except (Failure ClientError) End` result; the observer client's inbox
  subscriptions, a second real connection of this process; the broker's `-DV`
  protocol trace.  No private binding field, runtime internal, or fake loop is
  inspected.

  Given: a fresh broker with a temporary store; the `SERVICE` stream and the
  durable `push-worker` and `pull-worker` consumers ensured through the
  example's administration helpers on a separate setup client; one observer
  client carrying the application inbox subscriptions, flushed once and kept
  open for the mode; one service client per mode that carries the work
  publication, the `Service.run` invocation and the close; one push work item,
  one push term item and one pull work item, each naming a distinct
  application inbox in its payload.

  When: the driver subscribes the answered inbox (and, in push mode, the term
  inbox) on the observer client and flushes it, starts `Service.run` for the
  mode in a task on the service client, reads the service connection's id from
  the broker trace's subscription on the consumer's delivery subject (push) or
  its first fetch request (pull), publishes the work, observes the observer's
  mailboxes and the trace, and closes the service client once the mode's
  settlement is observed; it then awaits the run and closes the observer.

  The observer is a second real client of this process, not a fake.  The
  transport requests `echo:false` once the server announces protocol 1, so a
  connection's own publications are not delivered back to it: the inbox
  subscriptions must live on a different connection than the service client
  that publishes the result, while the result publication and the settlement
  remain on the service connection the trace relations bind.

  Then: for each answered delivery, exactly one result publication on the
  inbox parsed from the work payload's `reply` carries the mode's result
  prefix followed by that payload's parsed `body`, exactly one `+ACK` is
  published on the delivery's exact raw `$JS.ACK` reply (decoding to
  `SERVICE` and the mode's consumer), the result publication precedes that
  `+ACK` on the service client's connection, and the driver's inbox
  subscription received the result; for the push term item, exactly one
  `+TERM` is published on its raw reply and no result publication arrives on
  its named inbox; each run returns `.ok .closed` after the driver's close.

  The trace is read from the broker's `-DV` log at
  `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  A trace header is paired only with the
  payload line that follows it on the same connection, and a traced body is
  accepted only when its declared byte size agrees with the parsed payload, so
  a truncated line cannot satisfy a relation.  The subscription and fetch
  waits are bounded setup controls; a relation that never holds is reported by
  the scenario's own assertions rather than by those waits.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Service
import Lean.Data.Json

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Ack
open Std
open Std.Async

namespace JetStreamServiceBindingContract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service binding: a push caller and a pull caller each receive the handler's result on the payload's inbox before the delivery's own +ACK on the same connection, the term item is terminated without a result, and each run ends cleanly when the caller closes"

/-! ## The fixture's values -/

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- The durable push consumer's name, read from the consumer the setup client
ensures. -/
private def pushConsumerName : String :=
  (JetStreamService.pushConsumer.name).getD ""

/-- The durable pull consumer's name. -/
private def pullConsumerName : String := JetStreamService.pullConsumerName

/-- The subject the push consumer delivers to. -/
private def deliverySubject : String := JetStreamService.pushDeliverySubject

/-- The work subject the push consumer filters, from the example's own routing
table. -/
private def pushWorkSubject : String :=
  (JetStreamService.workSubject? "push").getD ""

/-- The work subject the pull consumer filters. -/
private def pullWorkSubject : String :=
  (JetStreamService.workSubject? "pull").getD ""

/-- The pull runtime's fetch request subject for the example's consumer. -/
private def fetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{pullConsumerName}"

/-- The application inbox the push answered item names. -/
private def pushAnsweredInbox : String := "_INBOX.jsb1.push.answer"

/-- The application inbox the push term item names. -/
private def pushTermInbox : String := "_INBOX.jsb1.push.term"

/-- The application inbox the pull answered item names. -/
private def pullAnsweredInbox : String := "_INBOX.jsb1.pull.answer"

/-- The distinctive body the push answered item carries. -/
private def pushAnsweredBody : String :=
  "JSB1 push answered body 5a1c"

/-- The distinctive body the push term item carries. -/
private def pushTermBody : String :=
  "JSB1 push term body 7e2f"

/-- The distinctive body the pull answered item carries. -/
private def pullAnsweredBody : String :=
  "JSB1 pull answered body 9b3d"

/-- The result the push answer composes ahead of the body it handled. -/
private def pushResultBody (body : String) : String := "push:" ++ body

/-- The result the pull answer composes ahead of the body it handled. -/
private def pullResultBody (body : String) : String := "pull:" ++ body

/-- The acknowledgement command the runtime publishes for `.ack`. -/
private def acknowledgement : String := "+ACK"

/-- The settlement command the runtime publishes for `.term`. -/
private def termination : String := "+TERM"

/-- The explicit-acknowledgement delivery configuration both consumers use,
in the same monotonic millisecond unit as the transport's clock. -/
private def explicitDelivery : Delivery.Config where
  ackPolicy := .explicit
  ackWait := 30_000
  maxDeliver := none
  maxAckPending := none

/-! ## Small waiting and connection helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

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

/-- Start one client against the broker, under its own inbox namespace. -/
private def startClient (port : UInt16) (inboxId : String) : IO Client := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port, inboxId } with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"the client could not start: {error.message}")

/-- Ensure the stream and both durable consumers through the example's
public administration helpers. -/
private def ensureAll (client : Client) : IO Unit := do
  match ← JetStreamService.ensureStream client with
  | .error message =>
    throw (IO.userError s!"could not ensure the {streamName} stream: {message}")
  | .ok () => pure ()
  match ← JetStreamService.ensurePushConsumer client with
  | .error message =>
    throw (IO.userError s!"could not ensure the {pushConsumerName} consumer: {message}")
  | .ok () => pure ()
  match ← JetStreamService.ensurePullConsumer client with
  | .error message =>
    throw (IO.userError s!"could not ensure the {pullConsumerName} consumer: {message}")
  | .ok () => pure ()

/-- Subscribe each inbox on the observer client and flush once, so a result
cannot be published before every inbox is registered.

The observer is a separate real connection: the transport asks the server not
to echo a connection's own publications, so the inbox subscriptions cannot see
the result published by the service client if they shared its connection. -/
private def subscribeObserver (client : Client) (inboxes : List String) :
    IO (List Subscription) := do
  let subscriptions ← inboxes.mapM fun inbox => do
    match ← client.subscribe inbox with
    | .ok subscription => pure subscription
    | .error error =>
      throw (IO.userError s!"the subscription on {repr inbox} was refused: {error.message}")
  match ← client.flush 5000 with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError
      s!"the flush after subscribing the observer's inboxes was refused: {error.message}")
  pure subscriptions

/-- Publish one work item on a work subject, naming the inbox to answer on. -/
private def publishWork (client : Client) (subject inbox body : String) : IO Unit := do
  let work : JetStreamService.Work := { reply := inbox, body }
  match ← client.publish subject (JetStreamService.Work.toJson work).compress.toUTF8 with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the publication on {repr subject} was refused: {error.message}")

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

/-- The trace lines of one connection, in the order that connection emitted
them. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The tokens of a traced operation's parenthesized argument.  The server
separates them with single spaces; a stray empty token is dropped rather than
shifting a field. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced subscription, with the connection that issued it. -/
private structure SubRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection that issued the subscription. -/
  cid : Nat
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The queue group the subscription names, when it names one. -/
  queue : Option String
  /-- The subscription id. -/
  sid : String

/-- The inbound `SUB` a trace row records, when it records one. -/
private def subRow? (row : TraceRow) : Option SubRow :=
  match row.text.dropPrefix? "<<- [SUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := none, sid }
      | [subject, queue, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := some queue, sid }
      | _ => none
    | none => none
  | none => none

/-- Every inbound subscription the trace records. -/
private def subRows (rows : List TraceRow) : List SubRow :=
  rows.filterMap subRow?

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  /-- The subject the message was sent on. -/
  subject : String
  /-- The receiving subscription's sid. -/
  sid : String
  /-- The message's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := none, headerSize := none, totalSize }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some totalSize =>
          some { subject, sid, reply := some reply, headerSize := none, totalSize }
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
          | some headerSize, some totalSize =>
            some { subject, sid, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, sid, reply, headerSize, totalSize] =>
          match headerSize.toNat?, totalSize.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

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

/-- One inbound publication, with its trace position, connection and the body
the next same-direction payload line recorded. -/
private structure InboundEntry where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication was received on. -/
  cid : Nat
  /-- The publication's fields. -/
  publication : InboundPublication
  /-- The body the following payload line recorded, when it recorded one. -/
  body : Option String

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

/-- Strip a traced header block from a payload, leaving the body.

The broker's quoted payload row carries the header block ahead of the body for
a header publication; the blank line that ends the block is the split point.
The declared size must agree with the traced payload before the body is read. -/
private def bodyOf (headerSize : Option Nat) (totalSize : Nat) (traced : String) :
    Except String String := do
  let tracedSize := traced.toUTF8.size
  match headerSize with
  | some headerSize =>
    if tracedSize != totalSize && tracedSize + headerSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {headerSize} header \
        bytes of {totalSize} total; the trace line is not the complete body"
  | none =>
    if tracedSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {totalSize}; \
        the trace line is not the complete body"
  if traced.startsWith "NATS/1.0" then
    match traced.splitOn "\r\n\r\n" with
    | _ :: body :: rest => pure (String.intercalate "\r\n\r\n" (body :: rest))
    | _ => pure traced
  else
    pure traced

/-- One broker delivery: the outbound message that carried an acknowledgement
reply and the payload row that followed it on that connection. -/
private structure DeliveryRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the delivery was sent on. -/
  cid : Nat
  /-- The subject the delivered message was sent on. -/
  subject : String
  /-- The delivery's exact raw acknowledgement reply. -/
  reply : String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat
  /-- The body the following payload line recorded, when it recorded one. -/
  body : Option String

/-- Every outbound message on one connection that carries a reply subject,
paired with the payload row that followed it on that connection. -/
private def deliveryRows (rows : List TraceRow) (cid : Nat) : List DeliveryRow :=
  let rec collect : List TraceRow → List DeliveryRow
    | [] => []
    | header :: rest =>
      match outboundMessage? header.text with
      | some message =>
        match message.reply with
        | some reply =>
          { ordinal := header.ordinal, cid, subject := message.subject, reply,
            headerSize := message.headerSize, totalSize := message.totalSize,
            body := pairedPayload? header rest } ::
            collect rest
        | none => collect rest
      | none => collect rest
  collect (rowsFor rows cid)

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JSB1 does)")
  traceRows <$> IO.FS.readFile path

/-! ## The setup controls -/

/-- Wait, within a bounded deadline, for the push run's subscription on the
consumer's delivery subject, and return the service connection that made it. -/
private partial def awaitDeliverySubscription (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (subRows rows).find? (fun row => row.subject == deliverySubject) with
  | some row => pure row.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the broker trace shows no subscription on {repr deliverySubject} within the deadline")
    sleepMillis 20
    awaitDeliverySubscription deadline

/-- Wait, within a bounded deadline, for the pull run's first fetch request,
and return the service connection that published it. -/
private partial def awaitFetchRequest (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (inboundEntries rows).find? (fun entry =>
      entry.publication.subject == fetchSubject) with
  | some entry => pure entry.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the broker trace shows no fetch request on {repr fetchSubject} within the deadline")
    sleepMillis 20
    awaitFetchRequest deadline

/-! ## Parsing the traced work -/

/-- The body a traced publication carries, with its declared size checked. -/
private def entryBody (entry : InboundEntry) : Except String String := do
  let traced ←
    match entry.body with
    | some text => pure text
    | none =>
      throw s!"the publication on {repr entry.publication.subject} has no traced payload line"
  bodyOf entry.publication.headerSize entry.publication.totalSize traced

/-- Parse a traced work payload through the example's own decoder. -/
private def parseWork (text : String) : Except String JetStreamService.Work := do
  let json ←
    match Json.parse text with
    | .ok json => pure json
    | .error message => throw s!"the traced work payload is not JSON: {message}"
  JetStreamService.Work.ofJson? json

/-- Every work publication on one work subject on the service connection, with
its parsed payload. -/
private def workPublications (rows : List TraceRow) (cid : Nat) (subject : String) :
    Except String (List (InboundEntry × JetStreamService.Work)) := do
  let entries := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  entries.mapM fun entry => do
    let text ← entryBody entry
    let work ← parseWork text
    pure (entry, work)

/-- The one work publication whose payload body is `body`. -/
private def selectWork (works : List (InboundEntry × JetStreamService.Work))
    (body label : String) : Except String (InboundEntry × JetStreamService.Work) := do
  match works.filter (fun (_, work) => work.body == body) with
  | [entry] => pure entry
  | [] =>
    throw s!"the broker trace shows no {label} work publication whose payload body is \
        {repr body}"
  | entries =>
    throw s!"the broker trace shows {entries.length} {label} work publications whose payload \
        body is {repr body}, expected exactly one"

/-- One traced delivery with its decoded acknowledgement address and payload. -/
private structure TracedDelivery where
  /-- The outbound message and its traced payload. -/
  row : DeliveryRow
  /-- The delivery's decoded acknowledgement address. -/
  address : AckAddress
  /-- The delivery's parsed work payload. -/
  work : JetStreamService.Work

/-- Every delivery on the service connection whose acknowledgement reply decodes
to the stream and consumer, with its parsed payload. -/
private def identifyDeliveries (rows : List TraceRow) (cid : Nat) (consumer : String) :
    Except String (List TracedDelivery) := do
  (deliveryRows rows cid).mapM fun row => do
    let address ←
      match Ack.AckAddress.parse row.reply with
      | .ok address => pure address
      | .error message =>
        throw s!"the delivery's reply subject {repr row.reply} is not an acknowledgement \
            address: {message}"
    if address.stream != streamName || address.consumer != consumer then
      throw s!"the delivery's reply {repr row.reply} decodes to \
          {address.stream}/{address.consumer}, not {streamName}/{consumer}"
    if address.streamSeq == 0 then
      throw s!"the delivery's reply {repr row.reply} decodes to the stream sequence 0, not a \
          delivered message's stream sequence"
    let traced ←
      match row.body with
      | some text => pure text
      | none =>
        throw s!"the delivery on {repr row.subject} has no traced payload line"
    let text ← bodyOf row.headerSize row.totalSize traced
    let work ← parseWork text
    pure { row, address, work }

/-- The one delivery whose payload body is `body`. -/
private def selectDelivery (deliveries : List TracedDelivery) (body label : String) :
    Except String TracedDelivery := do
  match deliveries.filter (fun delivery => delivery.work.body == body) with
  | [delivery] => pure delivery
  | [] =>
    throw s!"the broker trace shows no {label} delivery whose payload body is {repr body}"
  | entries =>
    throw s!"the broker trace shows {entries.length} {label} deliveries whose payload body is \
        {repr body}, expected exactly one"

/-! ## The scenario's own relations -/

/-- The result-before-settlement relations for one answered delivery, as the
problems a run observed.

The result publication's subject and body, the delivery's exact raw `$JS.ACK`
reply, the settlement publication's subject and body, and the run's inbox
receipt are all bound to the parsed work payload, not to retyped expectations. -/
private def answeredProblems (rows : List TraceRow) (cid : Nat)
    (work : JetStreamService.Work) (delivery : TracedDelivery) (resultBody : String)
    (receipt : Option String) : Except String Unit := do
  let acknowledgements := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == delivery.row.reply && entry.body == some acknowledgement
  let ack ←
    match acknowledgements with
    | [entry] => pure entry
    | [] =>
      throw s!"the broker trace shows no inbound PUB on the answered delivery's raw reply \
          {repr delivery.row.reply} with the complete body {acknowledgement}"
    | entries =>
      throw s!"the broker trace shows {entries.length} inbound PUBs on \
          {repr delivery.row.reply} with body {acknowledgement}, expected exactly one"
  if ack.cid != cid then
    throw s!"the inbound {acknowledgement} on {repr delivery.row.reply} arrived on connection \
        {ack.cid}, not the service connection {cid}"
  if ack.publication.headerSize.isSome then
    throw s!"the inbound publication on {repr delivery.row.reply} carries a header block, not \
        the complete {acknowledgement} body"
  if ack.publication.totalSize != acknowledgement.toUTF8.size then
    throw s!"the inbound publication on {repr delivery.row.reply} declares \
        {ack.publication.totalSize} bytes, not the complete \
        {acknowledgement.toUTF8.size}-byte {acknowledgement} body"
  let results := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == work.reply && entry.body == some resultBody
  let result ←
    match results with
    | [entry] => pure entry
    | [] =>
      throw s!"the broker trace shows no result publication on the inbox {repr work.reply} \
          carrying {repr resultBody}, although the delivery's {acknowledgement} on \
          {repr delivery.row.reply} was observed at trace position {ack.ordinal}"
    | entries =>
      throw s!"the broker trace shows {entries.length} result publications on {repr work.reply} \
          carrying {repr resultBody}, expected exactly one"
  if result.cid != cid then
    throw s!"the result publication on {repr work.reply} arrived on connection {result.cid}, not \
        the service connection {cid}"
  if result.publication.headerSize.isSome then
    throw s!"the result publication on {repr work.reply} carries a header block, not the \
        service's plain result body"
  if result.publication.totalSize != resultBody.toUTF8.size then
    throw s!"the result publication on {repr work.reply} declares {result.publication.totalSize} \
        bytes, not the {resultBody.toUTF8.size}-byte result body"
  if !(result.ordinal < ack.ordinal) then
    throw s!"the result publication on {repr work.reply} (trace position {result.ordinal}) does \
        not precede the {acknowledgement} on {repr delivery.row.reply} (trace position \
        {ack.ordinal})"
  match receipt with
  | none =>
    throw s!"the observer's inbox subscription on {repr work.reply} received no result"
  | some text =>
    if text != resultBody then
      throw s!"the inbox subscription received {repr text}, but the handler's answer composes \
          {repr resultBody}"
    pure ()

/-- The problems the push run's `Then` observed. -/
private def pushProblems (rows : List TraceRow) (cid : Nat) (receipt : Option String)
    (termReceipt : Option String) : List String :=
  let attempt : Except String Unit := do
    let works ← workPublications rows cid pushWorkSubject
    if works.length != 2 then
      throw s!"the broker trace shows {works.length} work publications on \
          {repr pushWorkSubject} on the service connection, expected the answered item and the \
          term item"
    let answered ← selectWork works pushAnsweredBody "answered"
    let term ← selectWork works pushTermBody "term"
    let deliveries ← identifyDeliveries rows cid pushConsumerName
    if deliveries.length != 2 then
      throw s!"the broker trace shows {deliveries.length} outbound deliveries for \
          {streamName}/{pushConsumerName} on the service connection, expected exactly two"
    let answeredDelivery ← selectDelivery deliveries pushAnsweredBody "answered"
    let termDelivery ← selectDelivery deliveries pushTermBody "term"
    answeredProblems rows cid answered.2 answeredDelivery
      (pushResultBody answered.2.body) receipt
    let terminations := (inboundEntries rows).filter fun entry =>
      entry.publication.subject == termDelivery.row.reply && entry.body == some termination
    let termSettlement ←
      match terminations with
      | [entry] => pure entry
      | [] =>
        throw s!"the broker trace shows no inbound PUB on the term item's raw reply \
            {repr termDelivery.row.reply} with the complete body {termination}"
      | entries =>
        throw s!"the broker trace shows {entries.length} inbound PUBs on \
            {repr termDelivery.row.reply} with body {termination}, expected exactly one"
    if termSettlement.cid != cid then
      throw s!"the inbound {termination} on {repr termDelivery.row.reply} arrived on \
          connection {termSettlement.cid}, not the service connection {cid}"
    if termSettlement.publication.headerSize.isSome then
      throw s!"the inbound publication on {repr termDelivery.row.reply} carries a header block, \
          not the complete {termination} body"
    if termSettlement.publication.totalSize != termination.toUTF8.size then
      throw s!"the inbound publication on {repr termDelivery.row.reply} declares \
          {termSettlement.publication.totalSize} bytes, not the complete \
          {termination.toUTF8.size}-byte {termination} body"
    let termResults := (inboundEntries rows).filter fun entry =>
      entry.publication.subject == term.2.reply
    if !termResults.isEmpty then
      throw s!"the broker trace shows {termResults.length} result publications on the term item's \
          inbox {repr term.2.reply}, expected none"
    match termReceipt with
    | some text =>
      throw s!"the term item's inbox {repr term.2.reply} received {repr text}, expected nothing"
    | none => pure ()
    pure ()
  match attempt with
  | .ok () => []
  | .error message => [message]

/-- The problems the pull run's `Then` observed. -/
private def pullProblems (rows : List TraceRow) (cid : Nat) (receipt : Option String) :
    List String :=
  let attempt : Except String Unit := do
    let works ← workPublications rows cid pullWorkSubject
    if works.length != 1 then
      throw s!"the broker trace shows {works.length} work publications on \
          {repr pullWorkSubject} on the service connection, expected exactly one"
    let answered ← selectWork works pullAnsweredBody "answered"
    let deliveries ← identifyDeliveries rows cid pullConsumerName
    if deliveries.length != 1 then
      throw s!"the broker trace shows {deliveries.length} outbound deliveries for \
          {streamName}/{pullConsumerName} on the service connection, expected exactly one"
    let answeredDelivery ← selectDelivery deliveries pullAnsweredBody "answered"
    answeredProblems rows cid answered.2 answeredDelivery
      (pullResultBody answered.2.body) receipt
    pure ()
  match attempt with
  | .ok () => []
  | .error message => [message]

/-! ## The run tasks and their end -/

/-- One service run's task result. -/
private abbrev RunTask := Task (Except IO.Error (Except (Service.Failure ClientError) Service.End))

/-- Wait, within a bounded deadline, for the run task to finish. -/
private partial def awaitRun (task : RunTask) (deadline : Nat) :
    IO (Option (Except IO.Error (Except (Service.Failure ClientError) Service.End))) := do
  if ← IO.hasFinished task then
    return some (← IO.wait task)
  if (← IO.monoMsNow) ≥ deadline then return none
  sleepMillis 10
  awaitRun task deadline

/-- The problems a run's typed end states: the caller-owned close must reach
`.closed`. -/
private def endProblems (label : String)
    (outcome : Except IO.Error (Except (Service.Failure ClientError) Service.End)) :
    List String :=
  match outcome with
  | .error error =>
    [s!"the {label} run task raised: {error}"]
  | .ok (.ok .closed) => []
  | .ok (.ok .deadline) =>
    [s!"the {label} run ended at its deadline instead of the caller's clean close"]
  | .ok (.ok (.closedWith cause)) =>
    [s!"the {label} run ended with the cause {repr cause} instead of a clean close"]
  | .ok (.error failure) =>
    [s!"the {label} run failed: {repr failure}"]

/-! ## The bound handlers -/

/-- The push handler: answer the answered item on the inbox its payload names
and settle it `.ack`; settle the term item `.term` with no result. -/
private def pushHandler : Service.Handler := fun message _ => do
  match JetStreamService.decodeWork message with
  | .error _ => pure (.settle .term)
  | .ok work =>
    if work.body == pushTermBody then
      pure (.settle .term)
    else
      pure (.answer work.reply (pushResultBody work.body).toUTF8 .ack)

/-- The pull handler: answer each delivery on the inbox its payload names and
settle it `.ack`. -/
private def pullHandler : Service.Handler := fun message _ => do
  match JetStreamService.decodeWork message with
  | .error _ => pure (.settle .term)
  | .ok work =>
    pure (.answer work.reply (pullResultBody work.body).toUTF8 .ack)

/-! ## The mode drivers -/

/-- Poll the trace and the observer's mailboxes until the push relations hold
or the deadline passes.  The answered receipt is the affirmative control that
the observer's connection carries the result; the term mailbox must stay empty.
The last reading is returned either way, so a relation that never holds is
reported by the scenario's own assertion rather than by this wait. -/
private partial def awaitPush (answered : Subscription) (term : Subscription) (cid : Nat)
    (deadline : Nat) (answeredReceipt termReceipt : IO.Ref (Option String)) :
    IO (List String) := do
  match ← answered.tryNext with
  | some message =>
    let text :=
      match Nats.Wire.viewText? message.payload with
      | some text => text
      | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"
    answeredReceipt.set (some text)
  | none => pure ()
  match ← term.tryNext with
  | some message =>
    let text :=
      match Nats.Wire.viewText? message.payload with
      | some text => text
      | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"
    termReceipt.set (some text)
  | none => pure ()
  let rows ← readTrace
  let problems := pushProblems rows cid (← answeredReceipt.get) (← termReceipt.get)
  if problems.isEmpty then return []
  if (← IO.monoMsNow) ≥ deadline then return problems
  sleepMillis 25
  awaitPush answered term cid deadline answeredReceipt termReceipt

/-- Poll the trace and the observer's mailbox until the pull relations hold or
the deadline passes. -/
private partial def awaitPull (subscription : Subscription) (cid : Nat)
    (deadline : Nat) (receipt : IO.Ref (Option String)) : IO (List String) := do
  match ← subscription.tryNext with
  | some message =>
    let text :=
      match Nats.Wire.viewText? message.payload with
      | some text => text
      | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"
    receipt.set (some text)
  | none => pure ()
  let rows ← readTrace
  let problems := pullProblems rows cid (← receipt.get)
  if problems.isEmpty then return []
  if (← IO.monoMsNow) ≥ deadline then return problems
  sleepMillis 25
  awaitPull subscription cid deadline receipt

/-- Run the push binding once: subscribe the answered and term inboxes on a
separate observer client and flush it, start the run on the service client,
derive the service connection from the delivery subscription, publish the
answered item and the term item, observe the observer's mailboxes and the
relations, then close the service client and await the run. -/
private def runPush (port : UInt16) : IO Unit := do
  let observer ← startClient port "jsb1-push-observer"
  try
    let subscriptions ← subscribeObserver observer [pushAnsweredInbox, pushTermInbox]
    let (answeredSubscription, termSubscription) ←
      match subscriptions with
      | [answered, term] => pure (answered, term)
      | _ =>
        throw (IO.userError "the observer's push inbox subscriptions were not created")
    let client ← startClient port "jsb1-push"
    try
      let binding : Service.Binding Client Subscription ClientError :=
        { spec :=
            { delivery := explicitDelivery
              deliverSubject := some deliverySubject
              deliverGroup := none }
          mode := .push JetStreamService.pushOps none
          handler := pushHandler
          publish := fun client inbox body => client.publish inbox body }
      let task ← IO.asTask (Service.run binding client)
      let cid ← awaitDeliverySubscription ((← IO.monoMsNow) + 10000)
      publishWork client pushWorkSubject pushAnsweredInbox pushAnsweredBody
      publishWork client pushWorkSubject pushTermInbox pushTermBody
      let answeredReceipt ← IO.mkRef (none : Option String)
      let termReceipt ← IO.mkRef (none : Option String)
      let observation ← awaitPush answeredSubscription termSubscription cid
        ((← IO.monoMsNow) + 15000) answeredReceipt termReceipt
      match ← client.close with
      | .error error =>
        throw (IO.userError s!"closing the push service client was refused: {error.message}")
      | .ok () => pure ()
      let outcome ←
        match ← awaitRun task ((← IO.monoMsNow) + 10000) with
        | some outcome => pure outcome
        | none =>
          throw (IO.userError
            "the push run did not finish within 10000 ms after the service client closed")
      let problems := observation ++ endProblems "push" outcome
      if !problems.isEmpty then
        throw (IO.userError (String.intercalate "; " problems))
    finally
      let _ ← client.close
  finally
    let _ ← observer.close

/-- Run the pull binding once: subscribe the answered inbox on a separate
observer client and flush it, start the run on the service client, derive the
service connection from its first fetch request, publish the item, observe the
observer's mailbox and the relations, then close the service client and await
the run. -/
private def runPull (port : UInt16) : IO Unit := do
  let observer ← startClient port "jsb1-pull-observer"
  try
    let answeredSubscription ←
      match ← subscribeObserver observer [pullAnsweredInbox] with
      | [subscription] => pure subscription
      | _ =>
        throw (IO.userError "the observer's pull inbox subscription was not created")
    let client ← startClient port "jsb1-pull"
    try
      let now ← IO.monoMsNow
      let binding : Service.Binding Client Subscription ClientError :=
        { spec := { delivery := explicitDelivery }
          mode :=
            .pull (JetStreamService.pullOps streamName pullConsumerName) 1
              (now + 30000)
          handler := pullHandler
          publish := fun client inbox body => client.publish inbox body }
      let task ← IO.asTask (Service.run binding client)
      let cid ← awaitFetchRequest ((← IO.monoMsNow) + 10000)
      publishWork client pullWorkSubject pullAnsweredInbox pullAnsweredBody
      let receipt ← IO.mkRef (none : Option String)
      let observation ← awaitPull answeredSubscription cid ((← IO.monoMsNow) + 15000) receipt
      match ← client.close with
      | .error error =>
        throw (IO.userError s!"closing the pull service client was refused: {error.message}")
      | .ok () => pure ()
      let outcome ←
        match ← awaitRun task ((← IO.monoMsNow) + 10000) with
        | some outcome => pure outcome
        | none =>
          throw (IO.userError
            "the pull run did not finish within 10000 ms after the service client closed")
      let problems := observation ++ endProblems "pull" outcome
      if !problems.isEmpty then
        throw (IO.userError (String.intercalate "; " problems))
    finally
      let _ ← client.close
  finally
    let _ ← observer.close

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let admin ← startClient port "jsb1-admin"
    try
      ensureAll admin
    finally
      let _ ← admin.close
    runPush port
    runPull port
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServiceBindingContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceBindingContract.runScenario args)
