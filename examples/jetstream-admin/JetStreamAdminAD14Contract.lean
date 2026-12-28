/-
  AD14: two authenticated applications on a static explicit-accounts broker
  address the JetStream API through an account-local prefix mapping and service
  import.  Account A is configured with `ApiPrefix.ofPrefix? "$JS.MINE.API"`
  and maps `$JS.MINE.API.>` to `$JS.API.>` for its service import from account
  B's JetStream API; account B uses the default `$JS.API` prefix and observes
  the stream and message A created and published.

  Static account configuration only (no operator, JWT or resolver plane):
  `system_account: SYS`; account `A` has a user, the mapping
  `"$JS.MINE.API.>" -> "$JS.API.>"`, a service import from account `B` for
  `"$JS.API.>"`, and a stream import of `"ad14.>"` from `B`; account `B` has
  `jetstream: enabled`, a user, a service export of `"$JS.API.>"` to `A`, and
  a stream export of `"ad14.>"` to `A`.

  A creates `AD14_STREAM`, publishes one acknowledged message on `ad14.msg`,
  creates and inspects a consumer, then cleans up the consumer and stream; B
  inspects the stream before and after A's unmapped-subject control, reads the
  stored message, reads its account info, and observes the stream's deletion.
  The control request through A configured with `ApiPrefix.ofPrefix?
  "$JS.OTHER.API"` has no mapping or import and returns a no-responders
  request failure without changing B's stream.

  The trace assertions parse connection ids, inbound `PUB`/`HPUB` and paired
  payload lines, bind A's publications to its connection and the server's
  `[MAPPING $JS.MINE.API... -> $JS.API...]` lines, bind B's publications to its
  connection under exact `$JS.API` subjects, check no mapping for the unmapped
  control, and check the header and payload bytes of A's stream publish.  A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Account
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream
import Nats.JetStream.Submit
import Nats.Headers
import Nats.Wire
import Lean.Data.Json
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD14Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: an account-local prefix mapped and imported to account B's JetStream API reaches B under $JS.MINE.API from A and $JS.API from B, an unmapped prefix fails without reaching B, and data subjects and payloads stay unchanged"

/-- Account A's configured API prefix. -/
private def mineApiRoot : String := "$JS.MINE.API"

/-- The unmapped prefix the negative control uses on account A. -/
private def otherApiRoot : String := "$JS.OTHER.API"

/-- Account B's default API prefix. -/
private def defaultApiRoot : String := "$JS.API"

/-- The stream account A creates through the mapped API and account B owns. -/
private def streamName : String := "AD14_STREAM"

/-- The consumer account A creates and deletes on the stream. -/
private def consumerName : String := "AD14_CONSUMER"

/-- The subject the fixture message is published on. -/
private def messageSubject : String := "ad14.msg"

/-- The UTF-8 text of the fixture message. -/
private def payloadText : String := "AD14 payload bytes"

/-- The bytes of the fixture message. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The message id of the fixture message. -/
private def messageId : String := "ad14-1"

/-- Account A's user name and password. -/
private def accountAUser : String := "a"
private def accountAPassword : String := "ad14a"

/-- Account B's user name and password. -/
private def accountBUser : String := "b"
private def accountBPassword : String := "ad14b"

/-- Account A's inbox namespace. -/
private def accountAInboxId : String := "ad14a"

/-- Account B's inbox namespace. -/
private def accountBInboxId : String := "ad14b"

/-- Account A's reply inbox prefix. -/
private def accountAInboxPrefix : String := s!"INBOX.{accountAInboxId}."

/-- Account B's reply inbox prefix. -/
private def accountBInboxPrefix : String := s!"INBOX.{accountBInboxId}."

/-- The stream configuration account A submits. -/
private def streamConfig : StreamConfig :=
  { name := streamName
    subjects := #["ad14.>"]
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
    duplicate_window := 0
    metadata := [("owner", "account-A")] }

/-- The durable explicit-ack pull consumer configuration account A submits. -/
private def consumerConfig : ConsumerConfig :=
  { name := some consumerName
    durable_name := some consumerName
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "ad14.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- An administration client over the example's LeanIn host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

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

/-- Require an administration result to be `.ok` and return its value. -/
private def expectOk {α : Type} (label : String)
    (result : Except (Nats.JetStream.Admin.Client.Error TransportError) α) :
    ExceptT String IO α := do
  match result with
  | .ok value => pure value
  | .error error =>
    throw s!"{label}: expected .ok, observed error: {describeError error}"

/-- The canonical header block an acknowledged publish with `messageId`
carries, as the stored message headers report it. -/
private def messageIdHeaderBytes (messageId : String) : Except String (Option ByteArray) := do
  let block := Nats.JetStream.Submit.messageIdHeaders messageId
  match Nats.Headers.HeaderBlock.encode block with
  | .error error =>
    throw s!"the expected Nats-Msg-Id header block did not encode: {repr error}"
  | .ok bytes => pure (some bytes)

/-- Require a stream configuration to carry the named metadata entry. -/
private def checkMetadata (label : String) (config : StreamConfig)
    (key value : String) : ExceptT String IO Unit := do
  if config.metadata.any (fun entry => entry.1 == key && entry.2 == value) then
    pure ()
  else
    throw s!"{label}: expected metadata entry ({repr key}, {repr value}), \
      observed {repr config.metadata}"

/-- Check a stream configuration's name, subjects and metadata. -/
private def checkStreamConfig (label : String) (config : StreamConfig) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: name" streamName config.name
  checkEq s!"{label}: subjects" #["ad14.>"] config.subjects
  checkMetadata label config "owner" "account-A"

/-- Publish one message with an acknowledged publish and return the stored
stream sequence the stream's acknowledgement reports. -/
private def publishStored (tcp : TransportBridge.Client) (label : String) :
    ExceptT String IO Nat := do
  match ← TransportBridge.JetStream.publishWithAck tcp messageSubject payload
      messageId with
  | .acknowledged receipt =>
    match receipt with
    | .stored acknowledgedStream seq =>
      if acknowledgedStream == streamName then
        pure seq
      else
        throw s!"{label}: expected the acknowledgement to name stream \
          {repr streamName}, observed {repr acknowledgedStream}"
    | .duplicate acknowledgedStream seq =>
      throw s!"{label}: expected a newly stored message, observed a duplicate \
        at {repr acknowledgedStream}:{seq}"
    | .refused apiError =>
      throw s!"{label}: the publish was refused: {repr apiError}"
  | .deadline => throw s!"{label}: the acknowledged publish timed out"
  | .noResponders => throw s!"{label}: the publish had no responders"
  | .closed cause =>
    throw s!"{label}: the client closed during the publish: {repr cause}"

/-- Start two bridge clients (account A and account B), run `action` with both,
and close both clients on every path. -/
private def withTwoBridgeClientsIO {α : Type} (labelA labelB : String)
    (configA configB : TransportBridge.Config)
    (action : TransportBridge.Client → TransportBridge.Client → ExceptT String IO α) :
    IO (Except String α) := do
  match ← TransportBridge.start configA with
  | .error error =>
    return .error s!"starting the {labelA} client: {error.message}"
  | .ok aTcp =>
    match ← TransportBridge.start configB with
    | .error error =>
      let _ ← TransportBridge.Client.close aTcp
      return .error s!"starting the {labelB} client: {error.message}"
    | .ok bTcp =>
      let result ←
        try
          ExceptT.run (action aTcp bTcp)
        catch error => do
          let _ ← TransportBridge.Client.close bTcp
          let _ ← TransportBridge.Client.close aTcp
          throw error
      match ← TransportBridge.Client.close bTcp with
      | .error error =>
        let _ ← TransportBridge.Client.close aTcp
        return .error s!"closing the {labelB} client: {error.message}"
      | .ok () =>
        match ← TransportBridge.Client.close aTcp with
        | .error error =>
          return .error s!"closing the {labelA} client: {error.message}"
        | .ok () => return result

/-- The client phase: account A drives the mapped/imported JetStream API,
account B observes it through the default API, A's unmapped control fails
without reaching B, and A cleans up. -/
private def clientPhase (aTcp bTcp : TransportBridge.Client)
    (minePrefix otherPrefix : ApiPrefix) : ExceptT String IO Unit := do
  let aClient : AdminClient := JetStreamAdmin.client aTcp minePrefix
  checkEq "account A admin client prefix" minePrefix aClient.apiPrefix
  let bClient : AdminClient := JetStreamAdmin.client bTcp
  checkEq "account B admin client prefix" ApiPrefix.default bClient.apiPrefix

  -- Account A creates the stream through the mapped prefix.
  let createResult ← Nats.JetStream.Admin.Client.createStream aClient streamConfig
  let created ← expectOk "the account A stream create" createResult
  checkStreamConfig "the account A stream create response" created.config
  checkEq "the account A stream create did_create" true created.did_create

  let infoResult ← Nats.JetStream.Admin.Client.infoStream aClient streamName
  let streamInfo ← expectOk "the account A stream info" infoResult
  checkStreamConfig "the account A stream info response" streamInfo.config
  checkEq "the account A stream info initial message count" 0 streamInfo.state.messages

  -- Account A publishes one acknowledged message.
  let seq ← publishStored aTcp "the account A publish"
  checkEq "the account A stored sequence" 1 seq

  -- Account A creates and inspects a consumer through the mapped prefix.
  let consumerCreateResult ← Nats.JetStream.Admin.Client.createConsumer aClient
    streamName consumerName consumerConfig
  let createdConsumer ← expectOk "the account A consumer create" consumerCreateResult
  checkEq "the account A consumer create stream_name" streamName createdConsumer.stream_name
  checkEq "the account A consumer create name" consumerName createdConsumer.name
  checkEq "the account A consumer create durable_name" (some consumerName)
    createdConsumer.config.durable_name
  checkEq "the account A consumer create deliver_subject" (none : Option String)
    createdConsumer.config.deliver_subject

  let consumerInfoResult ← Nats.JetStream.Admin.Client.infoConsumer aClient
    streamName consumerName
  let consumerInfo ← expectOk "the account A consumer info" consumerInfoResult
  checkEq "the account A consumer info stream_name" streamName consumerInfo.stream_name
  checkEq "the account A consumer info name" consumerName consumerInfo.name
  checkEq "the account A consumer info paused" false consumerInfo.paused

  -- Account B observes the stream before the control.
  let infoBeforeResult ← Nats.JetStream.Admin.Client.infoStream bClient streamName
  let infoBefore ← expectOk "the account B stream info before the control" infoBeforeResult
  checkStreamConfig "the account B stream info before the control response" infoBefore.config
  checkEq "the account B stream info before the control message count" 1
    infoBefore.state.messages
  checkEq "the account B stream info before the control consumer count" 1
    infoBefore.state.consumer_count

  -- The negative control: account A addresses a prefix with no mapping or
  -- import; the request must fail with no responders and leave B unchanged.
  let otherClient : AdminClient := JetStreamAdmin.client aTcp otherPrefix
  let controlResult ← Nats.JetStream.Admin.Client.accountInfo otherClient
  match controlResult with
  | .error (.request .noResponders) => pure ()
  | .error error =>
    throw s!"the unmapped prefix control: expected .error (.request .noResponders), \
      observed error: {describeError error}"
  | .ok _ =>
    throw "the unmapped prefix control: expected .error (.request .noResponders), \
      observed .ok"

  -- Account B is unchanged and reads the published message byte-for-byte.
  let infoAfterResult ← Nats.JetStream.Admin.Client.infoStream bClient streamName
  let infoAfter ← expectOk "the account B stream info after the control" infoAfterResult
  checkStreamConfig "the account B stream info after the control response" infoAfter.config
  checkEq "the account B stream info after the control message count" 1
    infoAfter.state.messages
  checkEq "the account B stream info after the control consumer count" 1
    infoAfter.state.consumer_count

  let getResult ← Nats.JetStream.Admin.Client.getMessage bClient streamName
    { seq := some (UInt64.ofNat seq) }
  let stored ← expectOk "the account B message get" getResult
  let expectedHdrs ← messageIdHeaderBytes messageId
  checkEq "the account B message get subject" messageSubject stored.subject
  checkEq "the account B message get sequence" (UInt64.ofNat seq) stored.seq
  checkEq "the account B message get payload bytes" payload stored.data
  checkEq "the account B message get headers" expectedHdrs stored.hdrs

  let bInfoResult ← Nats.JetStream.Admin.Client.accountInfo bClient
  let bInfo ← expectOk "the account B account info" bInfoResult
  checkEq "the account B account info domain" (none : Option String) bInfo.domain
  checkEq "the account B account info streams" (1 : Int) bInfo.streams
  checkEq "the account B account info consumers" (1 : Int) bInfo.consumers

  -- Account A cleans up through the mapped prefix.
  let deleteConsumerResult ← Nats.JetStream.Admin.Client.deleteConsumer aClient
    streamName consumerName
  let deletedConsumer ← expectOk "the account A consumer delete" deleteConsumerResult
  checkEq "the account A consumer delete success" true deletedConsumer.success

  let deleteStreamResult ← Nats.JetStream.Admin.Client.deleteStream aClient streamName
  let deletedStream ← expectOk "the account A stream delete" deleteStreamResult
  checkEq "the account A stream delete success" true deletedStream.success

  -- Account B observes the deletion through the default API.
  let afterDeleteResult ← Nats.JetStream.Admin.Client.infoStream bClient streamName
  match afterDeleteResult with
  | .error (.apiError apiError) =>
    checkEq "the account B stream info after delete error code" (404 : Int) apiError.code
    checkEq "the account B stream info after delete error err_code"
      (some (10059 : UInt16)) apiError.err_code
    checkEq "the account B stream info after delete error description"
      (some "stream not found") apiError.description
  | .error error =>
    throw s!"the account B stream info after delete: expected .error (.apiError 404/10059), \
      observed error: {describeError error}"
  | .ok _ =>
    throw "the account B stream info after delete: expected .error (.apiError 404/10059), observed .ok"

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
connection in the same direction, skipping a mapping line the server prints
between a request and its payload. -/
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
            if inner.toString.startsWith "MAPPING " then find tail else none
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

/-- Read the broker's protocol trace from the harness-provided path. -/
private def readTrace : ExceptT String IO (List TraceRow) := do
  let path ← liftM (IO.getEnv "NATS_JETSTREAM_ADMIN_BROKER_LOG")
  let path ←
    match path with
    | some path => pure path
    | none =>
      throw "no broker trace: set NATS_JETSTREAM_ADMIN_BROKER_LOG (scripts/test.sh AD14 does)"
  let outcome ← liftM (do
    try
      let text ← IO.FS.readFile path
      pure (.ok (traceRows text) : Except String (List TraceRow))
    catch error =>
      pure (.error s!"could not read the broker trace at {repr path}: {error}"))
  match outcome with
  | .ok rows => pure rows
  | .error message => throw message

/-- The one item a relation expects, failing on none or many. -/
private def expectOne {α : Type} (label : String) (items : List α) :
    Except String α :=
  match items with
  | [item] => pure item
  | [] => throw s!"{label}: expected exactly one, observed none"
  | items => throw s!"{label}: expected exactly one, observed {items.length}"

/-- The payload body of a headerless inbound publication, requiring the
declared size to match the traced text. -/
private def headerlessBody (label : String) (entry : InboundEntry) :
    Except String String := do
  match entry.publication.headerSize with
  | some headerSize =>
    throw s!"{label}: expected a headerless PUB, observed HPUB with {headerSize} header bytes"
  | none => pure ()
  let text ←
    match entry.body with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the request"
  let tracedSize := text.toUTF8.size
  if tracedSize != entry.publication.totalSize then
    throw s!"{label}: the traced payload is {tracedSize} bytes but the line \
      declares {entry.publication.totalSize}; the trace line is not the complete body"
  pure text

/-- One decoded header publication: the parsed header block and the body. -/
private structure DecodedHeaderPublication where
  header : Nats.Headers.HeaderBlock
  body : String
  headerSize : Nat

/-- Decode a traced `HPUB` payload row into its header block and body. -/
private def decodeHeaderPublication (label : String) (entry : InboundEntry) :
    Except String DecodedHeaderPublication := do
  let headerSize ←
    match entry.publication.headerSize with
    | some headerSize => pure headerSize
    | none => throw s!"{label}: expected an HPUB with a header block, observed a headerless PUB"
  let text ←
    match entry.body with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the request"
  let tracedSize := text.toUTF8.size
  if tracedSize != entry.publication.totalSize then
    throw s!"{label}: the traced payload is {tracedSize} bytes but the line \
      declares {entry.publication.totalSize} total bytes"
  if !text.startsWith "NATS/1.0" then
    throw s!"{label}: the traced payload does not carry a header block"
  match text.splitOn "\r\n\r\n" with
  | headerLine :: rest =>
    let blockText := headerLine ++ "\r\n\r\n"
    let blockBytes := blockText.toUTF8.size
    if blockBytes != headerSize then
      throw s!"{label}: the traced header block is {blockBytes} bytes but the \
        line declares {headerSize} header bytes"
    let body := String.intercalate "\r\n\r\n" rest
    if body.toUTF8.size + headerSize != entry.publication.totalSize then
      throw s!"{label}: the traced body is {body.toUTF8.size} bytes with \
        {headerSize} header bytes but the line declares \
        {entry.publication.totalSize} total bytes"
    match Nats.Headers.parseHeaders (Nats.Wire.viewOfString blockText) with
    | .error error =>
      throw s!"{label}: the traced header block did not parse: {repr error}"
    | .ok header => pure { header, body, headerSize }
  | [] =>
    throw s!"{label}: the traced payload has no header separator"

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

/-- Find the exact request publication on `cid` with `subject` and `expectedBody`. -/
private def checkRequest (label : String) (inbound : List InboundEntry)
    (cid : Nat) (subject expectedBody : String) : Except String InboundEntry := do
  let entries := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  let entry ← expectOne label entries
  let body ← headerlessBody label entry
  checkEqIn s!"{label} body" expectedBody body
  pure entry

/-- Check a repeated request subject's exact publication count and ordered
bodies. -/
private def checkRequestBodies (label : String) (inbound : List InboundEntry)
    (cid : Nat) (subject : String) (expectedBodies : List String) :
    Except String Unit := do
  let entries := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  if entries.length != expectedBodies.length then
    throw s!"{label}: expected {expectedBodies.length} publications on \
      {repr subject}, observed {entries.length}"
  let bodies ← entries.mapM fun entry => headerlessBody label entry
  checkEqIn s!"{label} bodies" expectedBodies bodies

/-- Check a header publication carrying `messageId` and `payloadText`, with
reply under `replyPrefix`. -/
private def checkHeaderPublication (label : String) (inbound : List InboundEntry)
    (cid : Nat) (subject replyPrefix messageId payloadText : String) :
    Except String Unit := do
  let entries := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  let entry ← expectOne label entries
  match entry.publication.reply with
  | some reply =>
    if !reply.startsWith replyPrefix then
      throw s!"{label}: expected the reply inbox under {repr replyPrefix}, \
        observed {repr reply}"
  | none => throw s!"{label}: expected a reply inbox under {repr replyPrefix}, observed none"
  let decoded ← decodeHeaderPublication label entry
  checkEqIn s!"{label} header status" (none : Option Nats.Headers.HeaderStatus)
    decoded.header.status
  checkEqIn s!"{label} Nats-Msg-Id" (some messageId)
    (Nats.JetStream.Submit.messageIdOf decoded.header)
  checkEqIn s!"{label} payload body" payloadText decoded.body

/-- Expected request bodies derived from the public request builders. -/
private def expectedCreateBody (apiPrefix : ApiPrefix) (config : StreamConfig) :
    Except String String := do
  let request ← Api.Stream.CreateRequest.make? config.name config apiPrefix
  pure (Api.Stream.CreateRequest.body request).compress

private def expectedConsumerCreateBody (apiPrefix : ApiPrefix) (stream consumer : String)
    (config : ConsumerConfig) : Except String String := do
  let request ← Api.Consumer.CreateRequest.make? stream consumer stream config apiPrefix
  pure (Api.Consumer.CreateRequest.body request).compress

private def expectedGetBody (apiPrefix : ApiPrefix) (stream : String) (seq : Nat) :
    Except String String := do
  let request ← Get.GetRequest.make? stream { seq := some (UInt64.ofNat seq) } apiPrefix
  let json ← Get.GetRequest.body? request
  pure json.compress

private def expectedInfoBody (apiPrefix : ApiPrefix) : Except String String := do
  let request ← Api.Account.InfoRequest.make? apiPrefix
  pure (Api.Account.InfoRequest.body request).compress

/-- The trace relations for both connections: exact subjects, bodies, mapping
lines, no mapping for the unmapped control, header publication and connection
separation. -/
private def traceCheck (rows : List TraceRow) : Except String Unit := do
  let inbound := inboundEntries rows

  -- Identify A's connection by its first mapped publication and B's by its
  -- first default-API stream info publication.
  let aCreateEntries := inbound.filter fun entry =>
    entry.publication.subject == (mineApiRoot ++ ".STREAM.CREATE." ++ streamName) &&
      match entry.publication.reply with
      | some reply => reply.startsWith accountAInboxPrefix
      | none => false
  let aCreate ← expectOne "the account A stream create publication" aCreateEntries
  let aCid := aCreate.cid

  let bInfoEntries := inbound.filter fun entry =>
    entry.publication.subject == (defaultApiRoot ++ ".STREAM.INFO." ++ streamName) &&
      match entry.publication.reply with
      | some reply => reply.startsWith accountBInboxPrefix
      | none => false
  let bInfo ←
    match bInfoEntries with
    | entry :: _ => pure entry
    | [] =>
      throw "the account B stream info publication: expected at least one, observed none"
  let bCid := bInfo.cid
  if aCid == bCid then
    throw s!"the account A and account B publications were observed on the same \
      connection {aCid}, expected one connection each"

  -- Every B publication under a $JS subject stays under the default root.
  let bApiEntries := inbound.filter fun entry =>
    entry.cid == bCid && entry.publication.subject.startsWith "$JS."
  if bApiEntries.isEmpty then
    throw "the account B connection: expected JetStream API publications, observed none"
  let bStray := bApiEntries.filterMap fun entry =>
    if entry.publication.subject.startsWith (defaultApiRoot ++ ".") then none
    else some entry.publication.subject
  if !bStray.isEmpty then
    throw s!"the account B connection: expected every JetStream API publication \
      under {repr (defaultApiRoot ++ ".")}, observed outside subjects {repr bStray}"

  -- Every A publication under a $JS subject is either one of the mapped
  -- `$JS.MINE.API` subjects or the unmapped `$JS.OTHER.API.INFO` control.
  let aApiEntries := inbound.filter fun entry =>
    entry.cid == aCid && entry.publication.subject.startsWith "$JS."
  if aApiEntries.isEmpty then
    throw "the account A connection: expected JetStream API publications, observed none"
  for entry in aApiEntries do
    let subject := entry.publication.subject
    let mapped := subject.startsWith (mineApiRoot ++ ".")
    let unmappedControl := subject == otherApiRoot ++ ".INFO"
    if !mapped && !unmappedControl then
      throw s!"the account A connection: observed unexpected JetStream API subject {repr subject}"
  let directDefault := aApiEntries.filter fun entry =>
    entry.publication.subject.startsWith (defaultApiRoot ++ ".")
  if !directDefault.isEmpty then
    throw s!"the account A connection: expected no direct {repr defaultApiRoot} \
      publications, observed {repr (directDefault.map fun entry => entry.publication.subject)}"

  -- Exact A mapped subjects with derived bodies.
  let minePrefix ←
    match ApiPrefix.ofPrefix? mineApiRoot with
    | .ok apiPrefix => pure apiPrefix
    | .error message => throw s!"the account A prefix: {message}"
  let createBody ← expectedCreateBody minePrefix streamConfig
  let _ ← checkRequest "the account A stream create publication" inbound aCid
    (mineApiRoot ++ ".STREAM.CREATE." ++ streamName) createBody

  let infoBody ← expectedInfoBody minePrefix
  let _ ← checkRequest "the account A stream info publication" inbound aCid
    (mineApiRoot ++ ".STREAM.INFO." ++ streamName) infoBody
  let consumerCreateBody ←
    expectedConsumerCreateBody minePrefix streamName consumerName consumerConfig
  let _ ← checkRequest "the account A consumer create publication" inbound aCid
    (mineApiRoot ++ ".CONSUMER.CREATE." ++ streamName ++ "." ++ consumerName)
    consumerCreateBody
  let _ ← checkRequest "the account A consumer info publication" inbound aCid
    (mineApiRoot ++ ".CONSUMER.INFO." ++ streamName ++ "." ++ consumerName) infoBody
  let _ ← checkRequest "the account A consumer delete publication" inbound aCid
    (mineApiRoot ++ ".CONSUMER.DELETE." ++ streamName ++ "." ++ consumerName) infoBody
  let _ ← checkRequest "the account A stream delete publication" inbound aCid
    (mineApiRoot ++ ".STREAM.DELETE." ++ streamName) infoBody

  -- The unmapped control: exact publication, body and no mapping line.
  let _ ← checkRequest "the account A unmapped control publication" inbound aCid
    (otherApiRoot ++ ".INFO") infoBody

  -- Every mapped publication has a server mapping line to `$JS.API`.
  let mappingRows := rowsFor rows aCid |>.filterMap fun row =>
    match mappingLine? row.text with
    | some mapping => some mapping
    | none => none
  let aMappedEntries := aApiEntries.filter fun entry =>
    entry.publication.subject.startsWith (mineApiRoot ++ ".")
  for entry in aMappedEntries do
    let subject := entry.publication.subject
    match subject.dropPrefix? (mineApiRoot ++ ".") with
    | some suffix =>
      let expectedTo := s!"$JS.API.{suffix.toString}"
      if !mappingRows.any (fun mapping =>
          mapping.source == subject && mapping.target == expectedTo) then
        throw s!"the account A mapping for {repr subject}: expected a server MAPPING \
          line to {repr expectedTo}, observed {repr mappingRows}"
    | none => throw s!"the account A mapped publication outside {repr mineApiRoot}: {repr subject}"
  let unmappedMappings := mappingRows.filter fun mapping =>
    mapping.source.startsWith otherApiRoot
  if !unmappedMappings.isEmpty then
    throw s!"the account A unmapped control: expected no mapping line, observed {repr unmappedMappings}"
  let strayMappings := mappingRows.filter fun mapping =>
    !mapping.source.startsWith (mineApiRoot ++ ".")
  if !strayMappings.isEmpty then
    throw s!"the account A connection: expected mapping lines only for \
      {repr (mineApiRoot ++ ".")}, observed {repr strayMappings}"

  -- B's exact default subjects and bodies.
  let defaultPrefix : ApiPrefix := .default
  let defaultInfoBody ← expectedInfoBody defaultPrefix
  checkRequestBodies "the account B stream info publications" inbound bCid
    (defaultApiRoot ++ ".STREAM.INFO." ++ streamName)
    [defaultInfoBody, defaultInfoBody, defaultInfoBody]
  let defaultGetBody ← expectedGetBody defaultPrefix streamName 1
  let _ ← checkRequest "the account B message get publication" inbound bCid
    (defaultApiRoot ++ ".STREAM.MSG.GET." ++ streamName) defaultGetBody
  let _ ← checkRequest "the account B account info publication" inbound bCid
    (defaultApiRoot ++ ".INFO") defaultInfoBody

  -- B has no mapping lines.
  let bMappingRows := rowsFor rows bCid |>.filter fun row =>
    (mappingLine? row.text).isSome
  if !bMappingRows.isEmpty then
    throw s!"the account B connection: expected no mapping lines, observed {bMappingRows.length}"

  -- A's data publish keeps its unprefixed subject, message id and payload.
  checkHeaderPublication "the account A fixture publish" inbound aCid
    messageSubject accountAInboxPrefix messageId payloadText

/-- The live scenario: start both authenticated clients, run the mapped/import
operations and controls, then read and check the broker trace. -/
private def scenario (port : Nat) : IO (Except String Unit) := do
  if port > 65535 then
    return .error s!"{port} is not a TCP port: a port is in 0..65535"
  let minePrefix ←
    match ApiPrefix.ofPrefix? mineApiRoot with
    | .ok apiPrefix => pure apiPrefix
    | .error message => return .error s!"the account A prefix: {message}"
  let otherPrefix ←
    match ApiPrefix.ofPrefix? otherApiRoot with
    | .ok apiPrefix => pure apiPrefix
    | .error message => return .error s!"the unmapped prefix: {message}"
  if minePrefix.prefix != mineApiRoot then
    return .error s!"the account A prefix: expected {repr mineApiRoot}, observed {repr minePrefix.prefix}"
  if otherPrefix.prefix != otherApiRoot then
    return .error s!"the unmapped prefix: expected {repr otherApiRoot}, observed {repr otherPrefix.prefix}"
  let aConfig : TransportBridge.Config :=
    { host := "127.0.0.1"
      port := UInt16.ofNat port
      credential := some (.userPassword accountAUser (some accountAPassword))
      inboxId := accountAInboxId
      apiPrefix := minePrefix }
  let bConfig : TransportBridge.Config :=
    { host := "127.0.0.1"
      port := UInt16.ofNat port
      credential := some (.userPassword accountBUser (some accountBPassword))
      inboxId := accountBInboxId }
  if bConfig.apiPrefix != ApiPrefix.default then
    return .error s!"the account B prefix: expected ApiPrefix.default, observed {repr bConfig.apiPrefix.prefix}"
  match ← withTwoBridgeClientsIO "account A" "account B" aConfig bConfig
      (fun aTcp bTcp => clientPhase aTcp bTcp minePrefix otherPrefix) with
  | .error message => return .error message
  | .ok () =>
    let rows ← ExceptT.run readTrace
    match rows with
    | .error message => return .error message
    | .ok rows =>
      match traceCheck rows with
      | .ok () => return .ok ()
      | .error message => return .error message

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

end JetStreamAdminAD14Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD14Contract.run args)
