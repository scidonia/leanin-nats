/-
  JS5: a domain-configured LeanIn bridge and service setup address their
  JetStream API and fetch requests under `$JS.JS5DOM.API`, in-process push and
  pull service bindings answer on the payload inboxes and settle on each
  delivery's exact raw acknowledgement reply, a same-run default-prefix fetch
  uses `$JS.API`, and data, delivery and acknowledgement handling stay
  unchanged.

  The live scenario runs against an isolated `nats-server v2.15.3` configured
  with `jetstream { domain: JS5DOM }` and `-DV`, whose protocol trace is read
  from `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  A configured setup client ensures
  the `SERVICE` stream and the durable `push-worker` and `pull-worker`
  consumers with the domain prefix.  A configured push binding serves one
  work item and a configured pull binding serves one work item, each on its
  own connection with its own application-inbox observer.  A default-prefix
  control client then fetches on the existing pull consumer with the same
  parsed request body the configured pull fetch sent.

  The trace assertions parse connection ids, inbound PUB/HPUB and outbound
  MSG/HMSG frames, their declared sizes and their paired payload lines.  Setup
  requests are bound to the configured setup connection under
  `$JS.JS5DOM.API...`.  Each binding's work publication, delivery, result
  publication and `+ACK` settlement are bound to that binding's connection;
  the acknowledgement reply is parsed only for its stream, consumer and stream
  sequence, and the settlement subject is the delivery's exact raw reply
  string.  The configured fetch request is bound to `$JS.JS5DOM.API...` with
  its domain mapping line, while the default control fetch is bound to a
  distinct connection with subject `$JS.API...` and an equal request body.  A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import JetStreamServicePull
import Nats.JetStream.Service
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Fetch.Json
import Lean.Data.Json

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Ack

namespace JetStreamServiceJS5Contract

open Lean

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service (domain): a domain-configured bridge and service bindings address their API and fetch requests under $JS.JS5DOM.API, push and pull results reach their payload inboxes before settlement, a same-run default-prefix fetch uses $JS.API, and data, delivery and ACK handling stay unchanged"

/-! ## The fixture's values -/

/-- The JetStream domain the broker is configured with and the configured
clients address. -/
private def domain : String := "JS5DOM"

/-- The configured clients' API root. -/
private def configuredApiRoot : String := "$JS.JS5DOM.API"

/-- The stream the setup client ensures. -/
private def streamName : String := JetStreamService.serviceStreamName

/-- The durable push consumer's name. -/
private def pushConsumerName : String :=
  (JetStreamService.pushConsumer.name).getD ""

/-- The durable pull consumer's name. -/
private def pullConsumerName : String := JetStreamService.pullConsumerName

/-- The subject the push consumer's deliveries arrive on. -/
private def deliverySubject : String := JetStreamService.pushDeliverySubject

/-- The push consumer's work subject. -/
private def pushWorkSubject : String :=
  (JetStreamService.workSubject? "push").getD ""

/-- The pull consumer's work subject. -/
private def pullWorkSubject : String :=
  (JetStreamService.workSubject? "pull").getD ""

/-- The configured pull binding's fetch request subject. -/
private def configuredFetchSubject : String :=
  s!"{configuredApiRoot}.CONSUMER.MSG.NEXT.{streamName}.{pullConsumerName}"

/-- The default-prefix control's fetch request subject. -/
private def defaultFetchSubject : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{streamName}.{pullConsumerName}"

/-- The server's mapping line for the configured fetch reflects the domain
request subject to the server's unprefixed JetStream API subject. -/
private def configuredFetchMappingText : String :=
  "<<- [MAPPING " ++ configuredFetchSubject ++ " -> " ++ defaultFetchSubject ++ "]"

/-- The distinctive body the push work item carries. -/
private def pushBody : String :=
  "JS5 distinctive push body 4c2a"

/-- The distinctive body the pull work item carries. -/
private def pullBody : String :=
  "JS5 distinctive pull body 8e17"

/-- The result the push handler composes ahead of the body it handled. -/
private def pushResult (body : String) : String := "push:" ++ body

/-- The result the pull handler composes ahead of the body it handled. -/
private def pullResult (body : String) : String := "pull:" ++ body

/-- The push application inbox the work payload names. -/
private def pushInbox : String := "_INBOX.js5.push.answer"

/-- The pull application inbox the work payload names. -/
private def pullInbox : String := "_INBOX.js5.pull.answer"

/-- The configured setup client's inbox namespace. -/
private def setupInboxId : String := "js5setup"

/-- The configured push binding client's inbox namespace. -/
private def pushInboxId : String := "js5push"

/-- The configured pull binding client's inbox namespace. -/
private def pullInboxId : String := "js5pull"

/-- The inbox observer client's inbox namespace. -/
private def observerInboxId : String := "js5observe"

/-- The default-prefix control client's inbox namespace. -/
private def defaultInboxId : String := "js5default"

/-- The configured pull binding's first fetch reply inbox. -/
private def configuredFetchInbox : String :=
  s!"FETCH.{pullInboxId}.0"

/-- The default-prefix control's fetch reply inbox. -/
private def defaultFetchInbox : String :=
  s!"FETCH.{defaultInboxId}.0"

/-- The acknowledgement command the service binding publishes for `.ack`. -/
private def acknowledgement : String := "+ACK"

/-- The configured pull binding's deadline horizon in milliseconds.  A single
work item is delivered and settled immediately; the horizon also bounds the
default control's later fetch with the same request body. -/
private def pullDeadlineMs : Nat := 5000

/-- The explicit-acknowledgement delivery configuration both bindings use, in
the same monotonic millisecond unit as the transport's clock. -/
private def explicitDelivery : Delivery.Config where
  ackPolicy := .explicit
  ackWait := 30_000
  maxDeliver := none
  maxAckPending := none

/-! ## Small waiting and connection helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- Fail unless the condition holds, with the supplied message. -/
private def require (condition : Bool) (message : String) : IO Unit := do
  if condition then pure () else throw (IO.userError message)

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

/-- Start one client with the supplied configuration. -/
private def startClient (label : String) (config : TransportBridge.Config) :
    IO Client := do
  match ← TransportBridge.start config with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"starting the {label} client: {error.message}")

/-- Run one action with a started client, closing it and reporting a close
refusal on the result path and on the exception path. -/
private def withClient {α : Type} (label : String) (config : TransportBridge.Config)
    (action : Client → IO α) : IO α := do
  let client ← startClient label config
  let result ←
    try
      action client
    catch error => do
      let _ ← TransportBridge.Client.close client
      throw error
  match ← TransportBridge.Client.close client with
  | .error error =>
    throw (IO.userError s!"closing the {label} client: {error.message}")
  | .ok () => pure result

/-- Subscribe each inbox on the observer client and flush once, so a result
cannot be published before every inbox is registered. -/
private def subscribeObserver (client : Client) (inboxes : List String) :
    IO (List Subscription) := do
  let subscriptions ← inboxes.mapM fun inbox => do
    match ← client.subscribe inbox with
    | .ok subscription => pure subscription
    | .error error =>
      throw (IO.userError
        s!"the subscription on {repr inbox} was refused: {error.message}")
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

/-- Record one message from the observer's inbox subscription when present. -/
private def readReceipt (subscription : Subscription) (ref : IO.Ref (Option String)) :
    IO Unit := do
  match ← subscription.tryNext with
  | some message =>
    let text :=
      match Nats.Wire.viewText? message.payload with
      | some text => text
      | none => s!"<a payload of {message.payload.size} bytes that is not UTF-8 text>"
    ref.set (some text)
  | none => pure ()

/-! ## The broker's protocol trace -/

/-- One trace line, with its position, the connection id the server named it
by, and the line's text after that id. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String
  deriving Repr

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself. -/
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

/-- The trace lines of one connection, in emission order. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced subscription, with the connection that issued it. -/
private structure SubRow where
  ordinal : Nat
  cid : Nat
  subject : String
  queue : Option String
  sid : String
  deriving Repr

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

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  subject : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat
  deriving Repr

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  subject : String
  sid : String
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
        | [subject, sid, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := none, headerSize := some headerSize, totalSize }
          | _, _ => none
        | [subject, sid, reply, headerSizeText, totalSizeText] =>
          match headerSizeText.toNat?, totalSizeText.toNat? with
          | some headerSize, some totalSize =>
            some { subject, sid, reply := some reply, headerSize := some headerSize, totalSize }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a `MSG_PAYLOAD` trace row records, as the JSON array's first
element. -/
private def payloadText? (text : String) : Option String :=
  let payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a header row: the next payload line on the same
connection in the same direction, skipping a domain mapping line the server
prints between a request and its payload. -/
private def pairedPayload? (header : TraceRow) (rest : List TraceRow) : Option String :=
  let rec find : List TraceRow → Option String
    | [] => none
    | row :: tail =>
      if outboundRow row != outboundRow header then find tail
      else
        match payloadText? row.text with
        | some payload => some payload
        | none =>
          match row.text.dropPrefix? "<<- [" with
          | some inner =>
            if inner.startsWith "MAPPING " then find tail else none
          | none => none
  find rest

/-- One inbound publication, with its trace position, connection and paired
payload line. -/
private structure InboundEntry where
  ordinal : Nat
  cid : Nat
  publication : InboundPublication
  body : Option String
  deriving Repr

/-- One outbound message, with its trace position, connection and paired
payload line. -/
private structure OutboundEntry where
  ordinal : Nat
  cid : Nat
  message : OutboundMessage
  body : Option String
  deriving Repr

/-- Every inbound publication the trace records, paired with the payload row
that follows it on the same connection and direction. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          { ordinal := header.ordinal, cid, publication,
            body := pairedPayload? header rest } :: collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- Every outbound message the trace records, paired with the payload row that
follows it on the same connection and direction. -/
private def outboundEntries (rows : List TraceRow) : List OutboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List OutboundEntry
      | [] => []
      | header :: rest =>
        match outboundMessage? header.text with
        | some message =>
          { ordinal := header.ordinal, cid, message,
            body := pairedPayload? header rest } :: collect rest
        | none => collect rest
    collect (rowsFor rows cid)

/-- Strip a traced header block from a payload, leaving the body, and require
the traced payload's byte size to agree with the declared size. -/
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

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : IO (List TraceRow) := do
  let path ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_LOG" with
    | some path => pure path
    | none =>
      throw (IO.userError
        "no broker trace: set NATS_JETSTREAM_SERVICE_BROKER_LOG (scripts/test.sh JS5 does)")
  let text ← IO.FS.readFile path
  pure (traceRows text)

/-! ## The scenario's own relations -/

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEqIn {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- The one item a relation expects, failing on none or many. -/
private def expectOne {α : Type} (label : String) (items : List α) :
    Except String α :=
  match items with
  | [item] => pure item
  | [] => throw s!"{label}: expected exactly one, observed none"
  | items => throw s!"{label}: expected exactly one, observed {items.length}"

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

/-- Every work publication on one work subject on one connection, with its
parsed payload. -/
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
  entry : OutboundEntry
  address : AckAddress
  work : JetStreamService.Work

/-- Every delivery on one connection whose acknowledgement reply decodes to the
stream and consumer, with its parsed payload. -/
private def deliveriesFor (rows : List TraceRow) (cid : Nat) (consumer : String) :
    Except String (List TracedDelivery) := do
  let entries := (outboundEntries rows).filter fun entry =>
    entry.cid == cid &&
      match entry.message.reply with
      | some reply =>
        match AckAddress.parse reply with
        | .ok address =>
          address.stream == streamName && address.consumer == consumer
        | .error _ => false
      | none => false
  entries.mapM fun entry => do
    let reply ←
      match entry.message.reply with
      | some reply => pure reply
      | none =>
        throw s!"the outbound message on {repr entry.message.subject} carries no reply subject"
    let address ←
      match AckAddress.parse reply with
      | .ok address => pure address
      | .error message =>
        throw s!"the delivery's reply subject {repr reply} is not an acknowledgement \
            address: {message}"
    if address.streamSeq == 0 then
      throw s!"the delivery's reply {repr reply} decodes to the stream sequence 0, not a \
          delivered message's stream sequence"
    let traced ←
      match entry.body with
      | some text => pure text
      | none =>
        throw s!"the delivery on {repr entry.message.subject} has no traced payload line"
    let text ← bodyOf entry.message.headerSize entry.message.totalSize traced
    let work ← parseWork text
    pure { entry, address, work }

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

/-- The one inbound settlement publication on `subject` on connection `cid`
with the complete `+ACK` body. -/
private def acknowledgementEntry (rows : List TraceRow) (cid : Nat) (subject : String) :
    Except String InboundEntry := do
  let found := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject &&
      entry.body == some acknowledgement
  let entry ← expectOne
    s!"the inbound {acknowledgement} on {repr subject} on connection {cid}" found
  if entry.publication.headerSize.isSome then
    throw s!"the inbound publication on {repr subject} carries a header block, not the \
        complete {acknowledgement} body"
  checkEqIn s!"the inbound publication on {repr subject}'s declared payload size"
    acknowledgement.toUTF8.size entry.publication.totalSize
  pure entry

/-- The result-before-settlement relations for one answered delivery.  The
result publication's subject and body, the delivery's exact raw reply, the
settlement publication's subject and body, and the observer's receipt are bound
to the parsed work payload and delivery rather than to retyped expectations. -/
private def answeredProblems (rows : List TraceRow) (cid : Nat)
    (work : JetStreamService.Work) (delivery : TracedDelivery) (resultBody : String)
    (receipt : Option String) : Except String InboundEntry := do
  let rawReply ←
    match delivery.entry.message.reply with
    | some reply => pure reply
    | none => throw "the delivery carries no acknowledgement reply"
  let ack ← acknowledgementEntry rows cid rawReply
  let results := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == work.reply &&
      entry.body == some resultBody
  let result ←
    expectOne s!"the result publication on {repr work.reply} carrying {repr resultBody}" results
  if result.publication.headerSize.isSome then
    throw s!"the result publication on {repr work.reply} carries a header block, not the \
        service's plain result body"
  checkEqIn s!"the result publication on {repr work.reply}'s declared payload size"
    resultBody.toUTF8.size result.publication.totalSize
  if !(result.ordinal < ack.ordinal) then
    throw s!"the result publication on {repr work.reply} (trace position {result.ordinal}) \
        does not precede the {acknowledgement} on {repr rawReply} (trace position {ack.ordinal})"
  match receipt with
  | none =>
    throw s!"the observer's inbox subscription on {repr work.reply} received no result"
  | some text =>
    if text != resultBody then
      throw s!"the inbox subscription received {repr text}, but the handler's answer composes \
          {repr resultBody}"
  pure ack

/-- Parse a traced `CONSUMER.MSG.NEXT` request body as the fetch request. -/
private def parseFetchRequest (label body : String) : Except String Fetch.FetchRequest := do
  let json ←
    match Json.parse body with
    | .ok json => pure json
    | .error message =>
      throw s!"{label}: the traced request body is not JSON: {message}"
  match Fetch.FetchRequest.ofJson? json with
  | .ok request => pure request
  | .error message =>
    throw s!"{label}: the traced request body did not decode: {message}"

/-- Read the body and parsed request of one traced fetch publication, requiring
a headerless publication whose payload size agrees with the declaration. -/
private def inspectFetchEntry (label : String) (entry : InboundEntry) :
    Except String (String × Fetch.FetchRequest) := do
  if entry.publication.headerSize.isSome then
    throw s!"{label}: expected a headerless PUB, observed a header block of \
        {entry.publication.headerSize.getD 0} bytes"
  let traced ←
    match entry.body with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the request"
  let body ← bodyOf entry.publication.headerSize entry.publication.totalSize traced
  let request ← parseFetchRequest label body
  pure (body, request)

/-- The configured pull binding's first fetch publication: subject
`$JS.JS5DOM.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`, reply inbox
`FETCH.js5pull.0`. -/
private def firstConfiguredFetch (rows : List TraceRow) :
    Except String (InboundEntry × String × Fetch.FetchRequest) := do
  let found := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == configuredFetchSubject &&
      entry.publication.reply == some configuredFetchInbox
  let entry ←
    expectOne
      s!"the configured first fetch request on {repr configuredFetchSubject} with reply \
          {repr configuredFetchInbox}" found
  let (body, request) ← inspectFetchEntry "the configured first fetch request" entry
  pure (entry, body, request)

/-- The default-prefix control's fetch publication. -/
private def defaultFetchPublication (rows : List TraceRow) : Except String InboundEntry := do
  let found := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == defaultFetchSubject &&
      entry.publication.reply == some defaultFetchInbox
  expectOne
    s!"the default control fetch request on {repr defaultFetchSubject} with reply \
        {repr defaultFetchInbox}" found

/-- The problems the push binding's relations observed. -/
private def pushProblems (rows : List TraceRow) (cid : Nat) (receipt : Option String) :
    List String :=
  let attempt : Except String Unit := do
    let works ← workPublications rows cid pushWorkSubject
    if works.length != 1 then
      throw s!"the broker trace shows {works.length} work publications on \
          {repr pushWorkSubject} on the push connection, expected exactly one"
    let work ← selectWork works pushBody "push"
    checkEqIn "the push work publication's reply" pushInbox work.2.reply
    let deliveries ← deliveriesFor rows cid pushConsumerName
    if deliveries.length != 1 then
      throw s!"the broker trace shows {deliveries.length} outbound deliveries for \
          {streamName}/{pushConsumerName} on the push connection, expected exactly one"
    let delivery ← selectDelivery deliveries pushBody "push"
    checkEqIn "the push delivery's data subject" pushWorkSubject delivery.entry.message.subject
    let _ ← answeredProblems rows cid work.2 delivery (pushResult work.2.body) receipt
    pure ()
  match attempt with
  | .ok () => []
  | .error message => [message]

/-- Every configured fetch publication on the pull connection, with its body
and parsed request. -/
private def configuredFetches (rows : List TraceRow) (cid : Nat) :
    Except String (List (InboundEntry × String × Fetch.FetchRequest)) := do
  let entries := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && entry.publication.subject == configuredFetchSubject
  entries.mapM fun entry => do
    let (body, request) ← inspectFetchEntry "a configured pull fetch request" entry
    pure (entry, body, request)

/-- The problems the pull binding's relations observed. -/
private def pullProblems (rows : List TraceRow) (cid : Nat) (receipt : Option String) :
    List String :=
  let attempt : Except String Unit := do
    let works ← workPublications rows cid pullWorkSubject
    if works.length != 1 then
      throw s!"the broker trace shows {works.length} work publications on \
          {repr pullWorkSubject} on the pull connection, expected exactly one"
    let work ← selectWork works pullBody "pull"
    checkEqIn "the pull work publication's reply" pullInbox work.2.reply
    let deliveries ← deliveriesFor rows cid pullConsumerName
    if deliveries.length != 1 then
      throw s!"the broker trace shows {deliveries.length} outbound deliveries for \
          {streamName}/{pullConsumerName} on the pull connection, expected exactly one"
    let delivery ← selectDelivery deliveries pullBody "pull"
    checkEqIn "the pull delivery's data subject" pullWorkSubject delivery.entry.message.subject
    let ack ← answeredProblems rows cid work.2 delivery (pullResult work.2.body) receipt
    let fetches ← configuredFetches rows cid
    if fetches.isEmpty then
      throw s!"the broker trace shows no fetch request on {repr configuredFetchSubject} on \
          the pull connection"
    let _ ← fetches.mapM fun (entry, _, request) => do
      checkEqIn "a configured pull fetch request's batch" 1 request.batch
      if request.expires.isNone then
        throw s!"the configured pull fetch request on {repr configuredFetchSubject} has no \
            server-side expiry"
      match entry.publication.reply with
      | some reply =>
        let replyPrefix := s!"FETCH.{pullInboxId}."
        if !reply.startsWith replyPrefix then
          throw s!"the configured pull fetch request reply is {repr reply}, expected under \
              {repr replyPrefix}"
      | none =>
        throw s!"the configured pull fetch request on {repr configuredFetchSubject} carries \
            no reply inbox"
      pure ()
    let first ←
      match firstConfiguredFetch rows with
      | .ok (entry, _, _) => pure entry
      | .error message => throw message
    if !(first.ordinal < delivery.entry.ordinal) then
      throw s!"the pull delivery (trace position {delivery.entry.ordinal}) does not follow \
          the first fetch request (trace position {first.ordinal})"
    let _ ← fetches.mapM fun (entry, _, _) => do
      if entry.ordinal != first.ordinal then
        if !(ack.ordinal < entry.ordinal) then
          throw s!"a later pull fetch request (trace position {entry.ordinal}) precedes the \
              settlement on {repr delivery.entry.message.reply} (trace position {ack.ordinal})"
      pure ()
    pure ()
  match attempt with
  | .ok () => []
  | .error message => [message]

/-- Each expected setup request appears exactly once on the setup connection. -/
private def setupProblems (rows : List TraceRow) (cid : Nat) : Except String Unit := do
  let expected : List String :=
    [ s!"{configuredApiRoot}.STREAM.INFO.{streamName}"
    , s!"{configuredApiRoot}.STREAM.CREATE.{streamName}"
    , s!"{configuredApiRoot}.CONSUMER.INFO.{streamName}.{pushConsumerName}"
    , s!"{configuredApiRoot}.CONSUMER.CREATE.{streamName}.{pushConsumerName}"
    , s!"{configuredApiRoot}.CONSUMER.INFO.{streamName}.{pullConsumerName}"
    , s!"{configuredApiRoot}.CONSUMER.CREATE.{streamName}.{pullConsumerName}" ]
  let _ ← expected.mapM fun subject => do
    let found := (inboundEntries rows).filter fun entry =>
      entry.cid == cid && entry.publication.subject == subject
    let _ ← expectOne s!"the setup publication on {repr subject} on connection {cid}" found
    pure ()
  pure ()

/-- Whether a subject is a JetStream API request subject, leaving `$JS.ACK`
acknowledgement subjects distinct. -/
private def isApiSubject (subject : String) : Bool :=
  subject.startsWith "$JS." && !subject.startsWith "$JS.ACK."

/-- Every JetStream API publication on `cid` starts with `rootPrefix`. -/
private def checkApiRoot (label : String) (rows : List TraceRow) (cid : Nat)
    (rootPrefix : String) : Except String Unit := do
  let entries := (inboundEntries rows).filter fun entry =>
    entry.cid == cid && isApiSubject entry.publication.subject
  let stray := entries.filterMap fun entry =>
    if entry.publication.subject.startsWith rootPrefix then none
    else some entry.publication.subject
  if !stray.isEmpty then
    throw s!"{label}: expected every JetStream API publication under {repr rootPrefix}, \
        observed outside subjects {repr stray}"

/-- The default-prefix control fetch relation: its exact subject, reply and
equal parsed request body compared with the configured first fetch. -/
private def defaultProblems (rows : List TraceRow) : Except String Unit := do
  let (configuredEntry, configuredBody, configuredRequest) ← firstConfiguredFetch rows
  let defaultEntry ← defaultFetchPublication rows
  let (defaultBody, defaultRequest) ←
    inspectFetchEntry "the default control fetch request" defaultEntry
  checkEqIn "the default control fetch reply inbox"
    (some defaultFetchInbox) defaultEntry.publication.reply
  checkEqIn "the default control fetch request's parsed body"
    configuredRequest defaultRequest
  checkEqIn "the default control fetch request's exact body"
    configuredBody defaultBody
  if defaultEntry.cid == configuredEntry.cid then
    throw s!"the configured and default control fetch requests were observed on the same \
        connection {defaultEntry.cid}, expected one connection each"

/-- All trace relations over the finished run: distinct connections, API roots,
setup requests, domain mapping, push/pull bindings and the default control. -/
private def traceCheck (rows : List TraceRow) (expectedPushCid expectedPullCid : Nat)
    (pushReceipt pullReceipt : Option String) : Except String Unit := do
  let inbound := inboundEntries rows

  let setupEntries := inbound.filter fun entry =>
    entry.publication.subject == s!"{configuredApiRoot}.STREAM.INFO.{streamName}"
  let setupEntry ← expectOne "the setup stream info publication" setupEntries
  let setupCid := setupEntry.cid

  let deliverySubs := (subRows rows).filter fun row => row.subject == deliverySubject
  let deliverySub ←
    expectOne s!"the push binding subscription on {repr deliverySubject}" deliverySubs
  let pushCid := deliverySub.cid

  let (firstFetch, _, _) ← firstConfiguredFetch rows
  let pullCid := firstFetch.cid

  let defaultEntry ← defaultFetchPublication rows
  let defaultCid := defaultEntry.cid

  if pushCid != expectedPushCid then
    throw s!"the push binding connection was {expectedPushCid} during the run but the trace \
        binds it to {pushCid}"
  if pullCid != expectedPullCid then
    throw s!"the pull binding connection was {expectedPullCid} during the run but the trace \
        binds it to {pullCid}"

  if setupCid == pushCid then
    throw s!"the setup and push connections share connection id {setupCid}, expected distinct \
        connections"
  if setupCid == pullCid then
    throw s!"the setup and pull connections share connection id {setupCid}, expected distinct \
        connections"
  if setupCid == defaultCid then
    throw s!"the setup and default control connections share connection id {setupCid}, \
        expected distinct connections"
  if pushCid == pullCid then
    throw s!"the push and pull connections share connection id {pushCid}, expected distinct \
        connections"
  if pushCid == defaultCid then
    throw s!"the push and default control connections share connection id {pushCid}, \
        expected distinct connections"
  if pullCid == defaultCid then
    throw s!"the pull and default control connections share connection id {pullCid}, \
        expected distinct connections"

  checkApiRoot "the configured setup connection" rows setupCid (configuredApiRoot ++ ".")
  checkApiRoot "the configured push connection" rows pushCid (configuredApiRoot ++ ".")
  checkApiRoot "the configured pull connection" rows pullCid (configuredApiRoot ++ ".")
  checkApiRoot "the default control connection" rows defaultCid "$JS.API."

  setupProblems rows setupCid

  let mappingRows := rows.filter fun row =>
    row.cid == pullCid && row.text == configuredFetchMappingText
  if mappingRows.isEmpty then
    throw s!"the broker trace shows no domain mapping line {repr configuredFetchMappingText} \
        on the configured pull connection {pullCid}"

  let pushIssues := pushProblems rows pushCid pushReceipt
  if !pushIssues.isEmpty then
    throw (String.intercalate "; " pushIssues)
  let pullIssues := pullProblems rows pullCid pullReceipt
  if !pullIssues.isEmpty then
    throw (String.intercalate "; " pullIssues)
  defaultProblems rows

/-! ## The live phases -/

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

/-- Wait, within a bounded deadline, for the configured pull run's first fetch
request, and return the pull connection that published it. -/
private partial def awaitFirstConfiguredFetch (deadline : Nat) : IO Nat := do
  let rows ← readTrace
  match (inboundEntries rows).find? (fun entry =>
      entry.publication.subject == configuredFetchSubject &&
        entry.publication.reply == some configuredFetchInbox) with
  | some entry => pure entry.cid
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError
        s!"the broker trace shows no fetch request on {repr configuredFetchSubject} with \
            reply {repr configuredFetchInbox} within the deadline")
    sleepMillis 20
    awaitFirstConfiguredFetch deadline

/-- One service run's task result. -/
private abbrev RunTask := Task (Except IO.Error (Except (Service.Failure ClientError) Service.End))

/-- Wait, within a bounded deadline, for a run task to finish. -/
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

/-- Ensure the `SERVICE` stream and both durable consumers exist under the
configured domain prefix. -/
private def setupPhase (port : UInt16) (domainPrefix : ApiPrefix) : IO Unit := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := setupInboxId, apiPrefix := domainPrefix }
  withClient "configured setup" config fun client => do
    match ← JetStreamService.ensureStream client domainPrefix with
    | .ok () => pure ()
    | .error message =>
      throw (IO.userError s!"ensuring the {streamName} stream: {message}")
    match ← JetStreamService.ensurePushConsumer client domainPrefix with
    | .ok () => pure ()
    | .error message =>
      throw (IO.userError s!"ensuring the {pushConsumerName} consumer: {message}")
    match ← JetStreamService.ensurePullConsumer client domainPrefix with
    | .ok () => pure ()
    | .error message =>
      throw (IO.userError s!"ensuring the {pullConsumerName} consumer: {message}")

/-- The push handler: answer the work on the inbox its payload names and settle
it `.ack`. -/
private def pushHandler : Service.Handler := fun message _ => do
  match JetStreamService.decodeWork message with
  | .error _ => pure (.settle .term)
  | .ok work => pure (.answer work.reply (pushResult work.body).toUTF8 .ack)

/-- The pull handler: answer the work on the inbox its payload names and settle
it `.ack`. -/
private def pullHandler : Service.Handler := fun message _ => do
  match JetStreamService.decodeWork message with
  | .error _ => pure (.settle .term)
  | .ok work => pure (.answer work.reply (pullResult work.body).toUTF8 .ack)

/-- Poll the observer's push inbox and the trace until the push relations hold
or the deadline passes. -/
private partial def awaitPush (subscription : Subscription)
    (receiptRef : IO.Ref (Option String)) (cid : Nat) (deadline : Nat) :
    IO (List String) := do
  readReceipt subscription receiptRef
  let rows ← readTrace
  let problems := pushProblems rows cid (← receiptRef.get)
  if problems.isEmpty then return []
  if (← IO.monoMsNow) ≥ deadline then return problems
  sleepMillis 25
  awaitPush subscription receiptRef cid deadline

/-- Poll the observer's pull inbox and the trace until the pull relations hold
or the deadline passes. -/
private partial def awaitPull (subscription : Subscription)
    (receiptRef : IO.Ref (Option String)) (cid : Nat) (deadline : Nat) :
    IO (List String) := do
  readReceipt subscription receiptRef
  let rows ← readTrace
  let problems := pullProblems rows cid (← receiptRef.get)
  if problems.isEmpty then return []
  if (← IO.monoMsNow) ≥ deadline then return problems
  sleepMillis 25
  awaitPull subscription receiptRef cid deadline

/-- Run the configured push binding once and return its connection id. -/
private def pushPhase (port : UInt16) (domainPrefix : ApiPrefix)
    (subscription : Subscription) (receiptRef : IO.Ref (Option String)) : IO Nat := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := pushInboxId, apiPrefix := domainPrefix }
  let client ← startClient "configured push" config
  try
    let binding : Service.Binding Client Subscription ClientError :=
      { spec :=
          { delivery := explicitDelivery
            deliverSubject := JetStreamService.pushConsumer.deliver_subject
            deliverGroup := JetStreamService.pushConsumer.deliver_group }
        mode := .push JetStreamService.pushOps none
        handler := pushHandler
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitDeliverySubscription ((← IO.monoMsNow) + 10000)
    publishWork client pushWorkSubject pushInbox pushBody
    let problems ← awaitPush subscription receiptRef cid ((← IO.monoMsNow) + 15000)
    match ← TransportBridge.Client.close client with
    | .error error =>
      throw (IO.userError s!"closing the configured push client: {error.message}")
    | .ok () => pure ()
    let outcome ←
      match ← awaitRun task ((← IO.monoMsNow) + 10000) with
      | some outcome => pure outcome
      | none =>
        throw (IO.userError
          "the push run did not finish within 10000 ms after the push client closed")
    let all := problems ++ endProblems "push" outcome
    if !all.isEmpty then
      throw (IO.userError (String.intercalate "; " all))
    pure cid
  finally
    let _ ← TransportBridge.Client.close client

/-- Run the configured pull binding once and return its connection id. -/
private def pullPhase (port : UInt16) (domainPrefix : ApiPrefix)
    (subscription : Subscription) (receiptRef : IO.Ref (Option String)) : IO Nat := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := pullInboxId, apiPrefix := domainPrefix }
  let client ← startClient "configured pull" config
  try
    let now ← IO.monoMsNow
    let binding : Service.Binding Client Subscription ClientError :=
      { spec := { delivery := explicitDelivery }
        mode := .pull (JetStreamService.pullOps streamName pullConsumerName)
          JetStreamService.pullWindow (now + pullDeadlineMs)
        handler := pullHandler
        publish := fun client inbox body => client.publish inbox body }
    let task ← IO.asTask (Service.run binding client)
    let cid ← awaitFirstConfiguredFetch ((← IO.monoMsNow) + 10000)
    publishWork client pullWorkSubject pullInbox pullBody
    let problems ← awaitPull subscription receiptRef cid ((← IO.monoMsNow) + 15000)
    match ← TransportBridge.Client.close client with
    | .error error =>
      throw (IO.userError s!"closing the configured pull client: {error.message}")
    | .ok () => pure ()
    let outcome ←
      match ← awaitRun task ((← IO.monoMsNow) + 10000) with
      | some outcome => pure outcome
      | none =>
        throw (IO.userError
          "the pull run did not finish within 10000 ms after the pull client closed")
    let all := problems ++ endProblems "pull" outcome
    if !all.isEmpty then
      throw (IO.userError (String.intercalate "; " all))
    pure cid
  finally
    let _ ← TransportBridge.Client.close client

/-- Run the same-run default-prefix fetch control on the existing pull
consumer, using the parsed request body the configured pull binding sent. -/
private def defaultPhase (port : UInt16) : IO Unit := do
  let rows ← readTrace
  let configuredRequest ←
    match firstConfiguredFetch rows with
    | .ok (_, _, request) => pure request
    | .error message => throw (IO.userError message)
  let timeoutMs :=
    match configuredRequest.expires with
    | some nanos => nanos / 1_000_000 + 5000
    | none => 10000
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := defaultInboxId }
  if config.apiPrefix != ApiPrefix.default then
    throw (IO.userError "the default control client's API prefix is not ApiPrefix.default")
  withClient "default control" config fun client => do
    match ← TransportBridge.Client.fetch client streamName pullConsumerName
        configuredRequest timeoutMs with
    | .error error =>
      throw (IO.userError s!"the default control fetch was refused: {error.message}")
    | .ok batch =>
      if !batch.messages.isEmpty then
        throw (IO.userError
          s!"the default control fetch received {batch.messages.length} deliveries, expected \
              none after the pull work was acknowledged")
      match batch.status with
      | some (.requestTimeout _) => pure ()
      | some (.noMessages _) => pure ()
      | other =>
        throw (IO.userError
          s!"the default control fetch ended with status {repr other}, expected a request \
              timeout or no-messages status")

/-- The live scenario: configured setup, in-process push and pull bindings,
same-run default fetch control, then all trace relations. -/
private def scenario (port : UInt16) : IO Unit := do
  let domainPrefix ←
    match ApiPrefix.ofDomain? domain with
    | .ok apiPrefix => pure apiPrefix
    | .error message => throw (IO.userError s!"the domain prefix: {message}")
  require (domainPrefix.prefix == configuredApiRoot)
    s!"the configured domain prefix: expected {repr configuredApiRoot}, observed \
       {repr domainPrefix.prefix}"
  setupPhase port domainPrefix
  let observer ←
    startClient "observer"
      { host := "127.0.0.1", port, inboxId := observerInboxId }
  try
    let subscriptions ← subscribeObserver observer [pushInbox, pullInbox]
    let (pushSubscription, pullSubscription) ←
      match subscriptions with
      | [push, pull] => pure (push, pull)
      | _ =>
        throw (IO.userError "the observer's push and pull inbox subscriptions were not created")
    let pushReceipt ← IO.mkRef (none : Option String)
    let pullReceipt ← IO.mkRef (none : Option String)
    let pushCid ← pushPhase port domainPrefix pushSubscription pushReceipt
    let pullCid ← pullPhase port domainPrefix pullSubscription pullReceipt
    match ← TransportBridge.Client.close observer with
    | .error error =>
      throw (IO.userError s!"closing the observer client: {error.message}")
    | .ok () => pure ()
    defaultPhase port
    let rows ← readTrace
    let pushText ← pushReceipt.get
    let pullText ← pullReceipt.get
    match traceCheck rows pushCid pullCid pushText pullText with
    | .ok () => pure ()
    | .error message => throw (IO.userError message)
  finally
    let _ ← TransportBridge.Client.close observer

/-- Run the scenario once against the harness's broker and return the process
status. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    scenario port
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServiceJS5Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamServiceJS5Contract.runScenario args)
