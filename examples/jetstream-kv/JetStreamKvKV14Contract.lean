/-
  KV14: a domain-configured LeanIn bridge and KV client address their JetStream
  API and fetch requests under `$JS.KV14DOM.API`, watchNext returns the stored
  put entry, a same-run default-prefix control fetches the same entry on
  `$JS.API`, and KV data subjects, payloads and headers stay unchanged.

  The live scenario runs against an isolated `nats-server v2.15.3` configured
  with `jetstream { domain: KV14DOM }` and `-DV`, whose protocol trace is read
  from `NATS_JETSTREAM_KV_BROKER_LOG`.  The configured client creates bucket
  `KV14B`, puts one key with fixed payload bytes, reads it back, starts a
  bucket watch at sequence 1, performs `watchNext` (the `CONSUMER.MSG.NEXT`
  fetch through `TransportBridge.Client.fetch`) and stops the watch.  A
  second, default-prefix client on its own connection watches the same bucket,
  performs `watchNext` and stops its watch.

  The trace assertions parse connection ids, inbound PUB/HPUB and outbound
  MSG/HMSG frames, their declared sizes and their paired payload lines.  The
  configured fetch's exact subject, reply inbox and parsed request body are
  bound to the configured client's connection, and the default fetch's exact
  subject, reply inbox and equal request body are bound to the default
  client's connection.  Each connection's JetStream API publications stay
  within its own root (`$JS.KV14DOM.API.` configured, `$JS.API.` default), the
  configured connection publishes the KV put on unprefixed `$KV.KV14B.<key>`
  without headers, and each watch delivery on its own connection decodes its
  `$JS.ACK` reply to the stream, consumer and stored sequence.  A failed
  relation prints one `FAIL` line with expected and observed values and exits
  1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Fetch.Json
import Lean.Data.Json

open Lean
open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV14Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a domain-configured LeanIn bridge and KV client address their API and fetch requests under $JS.KV14DOM.API, watchNext returns the stored put entry, a same-run default-prefix control fetches the same entry on $JS.API, and KV data subjects, payloads and headers stay unchanged"

/-- The JetStream domain the broker is configured with and the configured
client addresses. -/
private def domain : String := "KV14DOM"

/-- The configured client's API root. -/
private def configuredApiRoot : String := "$JS.KV14DOM.API"

/-- The bucket the configured client creates. -/
private def bucketName : String := "KV14B"

/-- The stream a bucket stores in. -/
private def streamName : String := "KV_KV14B"

/-- The key the configured client writes and both watches observe. -/
private def keyName : String := "kv14key"

/-- The unprefixed KV data subject the store writes. -/
private def dataSubject : String := "$KV.KV14B.kv14key"

/-- The UTF-8 text of the stored value. -/
private def payloadText : String := "KV14 payload bytes"

/-- The bytes of the stored value. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The configured client's watch consumer name. -/
private def configuredConsumer : String := "KV14WATCH"

/-- The default-prefix control's watch consumer name. -/
private def defaultConsumer : String := "KV14WATCHD"

/-- The configured client's inbox namespace. -/
private def configuredInboxId : String := "kv14domain"

/-- The default-prefix control's inbox namespace. -/
private def defaultInboxId : String := "kv14default"

/-- The watch start sequence: the fresh stream's first stored message. -/
private def watchStart : Nat := 1

/-- The bucket configuration the configured client requests. -/
private def bucketConfig : BucketConfig :=
  { name := bucketName, history := 4, maxAge := 0, storage := .file }

/-- The configured client's exact wire subjects. -/
private def configuredStreamCreateSubject : String :=
  "$JS.KV14DOM.API.STREAM.CREATE.KV_KV14B"

private def configuredStreamGetSubject : String :=
  "$JS.KV14DOM.API.STREAM.MSG.GET.KV_KV14B"

private def configuredConsumerCreateSubject : String :=
  "$JS.KV14DOM.API.CONSUMER.CREATE.KV_KV14B.KV14WATCH"

private def configuredFetchSubject : String :=
  "$JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH"

private def configuredConsumerDeleteSubject : String :=
  "$JS.KV14DOM.API.CONSUMER.DELETE.KV_KV14B.KV14WATCH"

/-- The configured client's fetch reply inbox. -/
private def configuredFetchInbox : String :=
  s!"FETCH.{configuredInboxId}.0"

/-- The server's domain mapping line for the configured fetch reflects the
request subject to the server's unprefixed JetStream API subject. -/
private def configuredFetchMappingText : String :=
  "<<- [MAPPING $JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH -> $JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH]"

/-- The default-prefix control's exact wire subjects. -/
private def defaultConsumerCreateSubject : String :=
  "$JS.API.CONSUMER.CREATE.KV_KV14B.KV14WATCHD"

private def defaultFetchSubject : String :=
  "$JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCHD"

private def defaultConsumerDeleteSubject : String :=
  "$JS.API.CONSUMER.DELETE.KV_KV14B.KV14WATCHD"

/-- The default-prefix control's fetch reply inbox. -/
private def defaultFetchInbox : String :=
  s!"FETCH.{defaultInboxId}.0"

/-- The fetch request `watchNext` sends with a default 5000 ms client deadline:
one message, server wait half the deadline in nanoseconds, no no-wait flag. -/
private def expectedWatchRequest : Fetch.FetchRequest :=
  { batch := 1, expires := some (5000 * 500000), no_wait := false }

/-- The transport error type the live driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- Why a bucket-create produced no stream description, in words. -/
private def describeCreateError {τ : Type} [Repr τ] :
    Client.CreateError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a write produced no acknowledgement, in words. -/
private def describeMutationError {τ : Type} [Repr τ] :
    Client.MutationError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .conflict error => s!"conflict: {repr error}"

/-- Why a key read produced no stored value, in words. -/
private def describeGetError {τ : Type} [Repr τ] :
    Client.GetError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .streamNotFound error => s!"stream not found: {repr error}"
  | .badRequest error => s!"bad request: {repr error}"
  | .apiError error => s!"API error: {repr error}"
  | .missing (.noMessage error) => s!"no message: {repr error}"
  | .missing (.deleted message) =>
    s!"the key's last message is a delete or purge marker at sequence \
       {message.seq.toNat}"

/-- Why a consumer administration exchange produced no typed result, in
words. -/
private def describeConsumerError {τ : Type} [Repr τ] :
    Client.ConsumerError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why one bounded pull delivered no entry, in words. -/
private def describeNextError {τ : Type} [Repr τ] :
    Client.NextError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed delivery: {message}"
  | .consumerDeleted => "the consumer was deleted"
  | .unexpectedStatus status => s!"unexpected status: {repr status}"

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

/-- Check a watch entry binds its stored value's subject, payload, stream
sequence, put kind and absent header block to the put acknowledgement. -/
private def checkEntry (label : String) (expectedSeq : Nat)
    (entry : Watch.Entry) : ExceptT String IO Unit := do
  checkEq s!"{label}: subject" dataSubject entry.subject
  checkEq s!"{label}: payload bytes" payload entry.payload
  checkEq s!"{label}: stream sequence" expectedSeq entry.streamSeq
  checkEq s!"{label}: kind" Watch.Kind.put entry.kind
  checkEq s!"{label}: headers" (none : Option Nats.Headers.HeaderBlock) entry.headers

/-- Run `action` against a started bridge client, closing the client on both
the result and exception paths. -/
private def withBridgeClientIO (label : String) (config : TransportBridge.Config)
    (action : TransportBridge.Client → ExceptT String IO α) :
    IO (Except String α) := do
  match ← TransportBridge.start config with
  | .error error => return .error s!"starting the {label} client: {error.message}"
  | .ok tcp =>
    let result ←
      try
        ExceptT.run (action tcp)
      catch error => do
        let _ ← TransportBridge.Client.close tcp
        throw error
    match ← TransportBridge.Client.close tcp with
    | .error error => return .error s!"closing the {label} client: {error.message}"
    | .ok () => return result

/-- The configured client's phase: create bucket `KV14B` under the domain API
root, put the stored value on its KV data subject, read it back, watch from
sequence 1, pull it with `watchNext` and stop the watch.  Returns the stored
sequence. -/
private def configuredPhase (port : UInt16) : ExceptT String IO Nat := do
  let domainPrefix ←
    match ApiPrefix.ofDomain? domain with
    | .ok apiPrefix => pure apiPrefix
    | .error message => throw s!"the domain prefix: {message}"
  checkEq "the configured domain prefix" configuredApiRoot domainPrefix.prefix
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := configuredInboxId, apiPrefix := domainPrefix }
  withBridgeClientIO "configured" config (fun tcp => do
    let client : KvClient := JetStreamKv.client tcp domainPrefix

    let response ←
      match ← Client.createBucket client bucketConfig with
      | .ok response => pure response
      | .error error =>
        throw s!"creating the bucket: expected `.ok response`, observed \
                 {describeCreateError error}"
    checkEq "the created bucket's stream name" streamName response.config.name
    checkEq "the created bucket's config subjects"
      #[Key.subjectFilter bucketName] response.config.subjects
    checkEq "the created bucket's max_msgs_per_subject"
      (Int.ofNat 4) response.config.max_msgs_per_subject
    checkEq "the created bucket's max_age" (0 : Nat) response.config.max_age
    checkEq "the created bucket's storage" .file response.config.storage

    let ack ←
      match ← Client.put client bucketName keyName payload with
      | .ok ack => pure ack
      | .error error =>
        throw s!"the put of {keyName}: expected `.ok ack`, observed \
                 {describeMutationError error}"
    checkEq "the put's acknowledgement stream" streamName ack.stream
    if ack.seq == 0 then
      throw s!"the put's acknowledgement sequence: expected a positive \
               sequence, observed 0"

    let stored ←
      match ← Client.get client bucketName keyName with
      | .ok stored => pure stored
      | .error error =>
        throw s!"the read-back of {keyName}: expected `.ok stored`, observed \
                 {describeGetError error}"
    checkEq "the read-back's subject" dataSubject stored.subject
    checkEq "the read-back's sequence" ack.seq stored.seq.toNat
    checkEq "the read-back's payload bytes" payload stored.data
    checkEq "the read-back's headers" (none : Option ByteArray) stored.hdrs

    let handle ←
      match ← Client.watch client bucketName configuredConsumer
          Watch.Target.bucket watchStart with
      | .ok handle => pure handle
      | .error error =>
        throw s!"the configured watch: expected `.ok handle`, observed \
                 {describeConsumerError error}"
    checkEq "the configured watch handle's stream" streamName handle.stream
    checkEq "the configured watch handle's consumer" configuredConsumer handle.consumer
    checkEq "the configured watch handle's target" Watch.Target.bucket handle.target
    checkEq "the configured watch handle's start sequence" watchStart handle.startSequence

    let entry ←
      match ← Client.watchNext client handle with
      | .error error =>
        throw s!"the configured watchNext: expected `.ok (some entry)`, \
                 observed {describeNextError error}"
      | .ok none =>
        throw "the configured watchNext: expected `.ok (some entry)`, \
               observed `.ok none`"
      | .ok (some entry) => pure entry
    checkEntry "the configured watchNext entry" ack.seq entry

    match ← Client.stopWatch client handle with
    | .ok () => pure ()
    | .error error =>
      throw s!"stopping the configured watch: expected `.ok ()`, observed \
               {describeConsumerError error}"
    pure ack.seq)

/-- The same-run default-prefix control: a bridge/client with no configured API
prefix watches the same bucket on its own connection, `watchNext` returns the
same stored put entry, and the watch it created is stopped. -/
private def defaultPhase (port : UInt16) (configuredSeq : Nat) :
    ExceptT String IO Unit := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := defaultInboxId }
  checkEq "the default control's API prefix" ApiPrefix.default config.apiPrefix
  withBridgeClientIO "default" config (fun tcp => do
    let client : KvClient := JetStreamKv.client tcp

    let handle ←
      match ← Client.watch client bucketName defaultConsumer
          Watch.Target.bucket watchStart with
      | .ok handle => pure handle
      | .error error =>
        throw s!"the default control watch: expected `.ok handle`, observed \
                 {describeConsumerError error}"
    checkEq "the default control watch handle's stream" streamName handle.stream
    checkEq "the default control watch handle's consumer" defaultConsumer handle.consumer
    checkEq "the default control watch handle's target" Watch.Target.bucket handle.target
    checkEq "the default control watch handle's start sequence" watchStart handle.startSequence

    let entry ←
      match ← Client.watchNext client handle with
      | .error error =>
        throw s!"the default control watchNext: expected `.ok (some entry)`, \
                 observed {describeNextError error}"
      | .ok none =>
        throw "the default control watchNext: expected `.ok (some entry)`, \
               observed `.ok none`"
      | .ok (some entry) => pure entry
    checkEntry "the default control watchNext entry" configuredSeq entry

    match ← Client.stopWatch client handle with
    | .ok () => pure ()
    | .error error =>
      throw s!"stopping the default control watch: expected `.ok ()`, \
               observed {describeConsumerError error}")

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
prints between a request and its payload.  Another frame header before a
payload line ends the search without a body. -/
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
private def readTrace : ExceptT String IO (List TraceRow) := do
  let path ← liftM (IO.getEnv "NATS_JETSTREAM_KV_BROKER_LOG")
  let path ←
    match path with
    | some path => pure path
    | none =>
      throw "no broker trace: set NATS_JETSTREAM_KV_BROKER_LOG (scripts/test.sh KV14 does)"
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

/-- The one inbound publication on `cid` whose subject is `subject`. -/
private def findOnePublication (label : String) (inbound : List InboundEntry)
    (cid : Nat) (subject : String) : Except String InboundEntry := do
  let found := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject == subject
  expectOne label found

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

/-- Find the one fetch request publication with exact `subject` and
`replyInbox`, return its entry, body text and parsed request. -/
private def traceFetchRequest (label : String) (inbound : List InboundEntry)
    (subject replyInbox : String) :
    Except String (InboundEntry × String × Fetch.FetchRequest) := do
  let found := inbound.filter fun entry =>
    entry.publication.subject == subject &&
      entry.publication.reply == some replyInbox
  let entry ← expectOne label found
  if entry.publication.headerSize.isSome then
    throw s!"{label}: expected a headerless PUB, observed a header block of \
             {entry.publication.headerSize.getD 0} bytes"
  let text ←
    match entry.body with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the request"
  let body ← bodyOf entry.publication.headerSize entry.publication.totalSize text
  let request ← parseFetchRequest label body
  pure (entry, body, request)

/-- Check the configured client's KV put publication is the unprefixed data
subject, headerless and carrying the put payload bytes. -/
private def checkDataPublish (label : String) (inbound : List InboundEntry)
    (cid : Nat) : Except String Unit := do
  let pubs := inbound.filter fun entry =>
    entry.cid == cid &&
      entry.publication.subject == dataSubject &&
      entry.body == some payloadText
  let entry ← expectOne label pubs
  if entry.publication.headerSize.isSome then
    throw s!"{label}: expected a headerless PUB, observed a header block of \
             {entry.publication.headerSize.getD 0} bytes"
  checkEqIn s!"{label}: the declared payload size"
    payload.size entry.publication.totalSize
  match entry.publication.reply with
  | none => throw s!"{label}: the KV put carries no reply subject"
  | some reply =>
    let replyPrefix := s!"INBOX.{configuredInboxId}."
    if !reply.startsWith replyPrefix then
      throw s!"{label}: expected the reply inbox under {repr replyPrefix}, \
               observed {repr reply}"

/-- Check the watch delivery on `cid` for `consumer` carries the stored put
subject and payload and decodes its `$JS.ACK` reply to the stream, consumer
and stored sequence. -/
private def checkDelivery (label : String) (outbound : List OutboundEntry)
    (cid : Nat) (consumer : String) (expectedSeq : Nat) :
    Except String Unit := do
  let deliveries := outbound.filter fun entry =>
    entry.cid == cid &&
      entry.message.subject == dataSubject &&
      match entry.message.reply with
      | some reply =>
        match Ack.AckAddress.parse reply with
        | .ok address =>
          address.stream == streamName && address.consumer == consumer
        | .error _ => false
      | none => false
  let entry ← expectOne label deliveries
  if entry.message.headerSize.isSome then
    throw s!"{label}: expected a headerless MSG, observed a header block of \
             {entry.message.headerSize.getD 0} bytes"
  let text ←
    match entry.body with
    | some text => pure text
    | none => throw s!"{label}: no traced payload line follows the delivery"
  let body ← bodyOf entry.message.headerSize entry.message.totalSize text
  checkEqIn s!"{label}: the delivered payload" payloadText body
  checkEqIn s!"{label}: the declared payload size"
    payload.size entry.message.totalSize
  match entry.message.reply with
  | none => throw s!"{label}: the delivery carries no reply subject"
  | some reply =>
    match Ack.AckAddress.parse reply with
    | .error message =>
      throw s!"{label}: the delivery's reply {repr reply} is not an \
               acknowledgement address: {message}"
    | .ok address => do
      checkEqIn s!"{label}: the acknowledged stream" streamName address.stream
      checkEqIn s!"{label}: the acknowledged consumer" consumer address.consumer
      checkEqIn s!"{label}: the acknowledged stream sequence"
        expectedSeq address.streamSeq

/-- Every JetStream API publication on `cid` must start with `rootPrefix`. -/
private def checkConnectionApiRoot (label : String) (inbound : List InboundEntry)
    (cid : Nat) (rootPrefix : String) : Except String Unit := do
  let entries := inbound.filter fun entry =>
    entry.cid == cid && entry.publication.subject.startsWith "$JS."
  if entries.isEmpty then
    throw s!"{label}: expected the connection's JetStream API publications, \
             observed none carrying a $JS subject"
  let stray := entries.filterMap fun entry =>
    if entry.publication.subject.startsWith rootPrefix then none
    else some entry.publication.subject
  if !stray.isEmpty then
    throw s!"{label}: expected every JetStream API publication under \
             {repr rootPrefix}, observed outside subjects {repr stray}"

/-- The trace relations for both connections: fetch subjects, bodies,
connection separation, API roots, data publish and watch deliveries. -/
private def traceCheck (rows : List TraceRow) (configuredSeq : Nat) :
    Except String Unit := do
  let inbound := inboundEntries rows
  let outbound := outboundEntries rows

  -- The configured fetch request and its parsed body.
  let (configuredFetch, configuredBody, configuredRequest) ←
    traceFetchRequest
      s!"the configured fetch request on {repr configuredFetchSubject} with reply {repr configuredFetchInbox}"
      inbound configuredFetchSubject configuredFetchInbox
  checkEqIn "the configured fetch request body"
    expectedWatchRequest configuredRequest

  -- The default-prefix control's fetch request and its parsed body.
  let (defaultFetch, defaultBody, defaultRequest) ←
    traceFetchRequest
      s!"the default control fetch request on {repr defaultFetchSubject} with reply {repr defaultFetchInbox}"
      inbound defaultFetchSubject defaultFetchInbox
  checkEqIn "the default control fetch request body"
    expectedWatchRequest defaultRequest
  checkEqIn "the configured and default control fetch request bodies"
    configuredBody defaultBody

  let configuredCid := configuredFetch.cid
  let defaultCid := defaultFetch.cid
  if configuredCid == defaultCid then
    throw s!"the configured and default control fetch requests were observed \
             on the same connection {configuredCid}, expected one connection each"

  let mappingRows := rows.filter fun row =>
    row.cid == configuredCid && row.text == configuredFetchMappingText
  let _ ← expectOne "the configured fetch's domain mapping line" mappingRows

  -- The configured connection's API publications all stay under its domain root.
  checkConnectionApiRoot "the configured client connection" inbound configuredCid
    (configuredApiRoot ++ ".")
  let _ ← findOnePublication "the configured stream create publication"
    inbound configuredCid configuredStreamCreateSubject
  let _ ← findOnePublication "the configured stream message get publication"
    inbound configuredCid configuredStreamGetSubject
  let _ ← findOnePublication "the configured consumer create publication"
    inbound configuredCid configuredConsumerCreateSubject
  let _ ← findOnePublication "the configured fetch publication"
    inbound configuredCid configuredFetchSubject
  let _ ← findOnePublication "the configured consumer delete publication"
    inbound configuredCid configuredConsumerDeleteSubject

  -- The default connection's API publications all stay under `$JS.API.`.
  checkConnectionApiRoot "the default control connection" inbound defaultCid
    "$JS.API."
  let _ ← findOnePublication "the default control consumer create publication"
    inbound defaultCid defaultConsumerCreateSubject
  let _ ← findOnePublication "the default control fetch publication"
    inbound defaultCid defaultFetchSubject
  let _ ← findOnePublication "the default control consumer delete publication"
    inbound defaultCid defaultConsumerDeleteSubject

  -- The KV put stays on its unprefixed data subject, headerless and with the
  -- stored payload.
  checkDataPublish "the configured client's KV put" inbound configuredCid

  -- Each watch delivery arrives on its own connection and decodes to the put.
  checkDelivery "the configured watch delivery" outbound configuredCid
    configuredConsumer configuredSeq
  checkDelivery "the default control watch delivery" outbound defaultCid
    defaultConsumer configuredSeq

/-- The live scenario: configured phase, same-run default control, then the
trace relations over the broker's protocol trace. -/
private def scenario (port : Nat) : ExceptT String IO Unit := do
  if port > 65535 then
    throw s!"{port} is not a TCP port: a port is in 0..65535"
  let configuredSeq ← configuredPhase (UInt16.ofNat port)
  defaultPhase (UInt16.ofNat port) configuredSeq
  let rows ← readTrace
  match traceCheck rows configuredSeq with
  | .ok () => pure ()
  | .error message => throw message

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_KV_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_KV_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_KV_PORT")

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← ExceptT.run (scenario port) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV14Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV14Contract.run args)
