/-
  AD13: a domain-configured LeanIn bridge and JetStream administration client
  address every administration, direct-get and acknowledged-publish request
  under `$JS.AD13DOM.API`, a same-run default-prefix control addresses its own
  requests under `$JS.API`, and data subjects and payload bytes stay unchanged.

  The live scenario runs against an isolated `nats-server v2.15.3` configured
  with `jetstream { domain: AD13DOM }` and `-DV`, whose protocol trace is read
  from `NATS_JETSTREAM_ADMIN_BROKER_LOG`.  A configured bridge/client pair
  (`apiPrefix := ApiPrefix.ofDomain? "AD13DOM"`, inbox namespace `ad13domain`)
  runs all eighteen `Nats.JetStream.Admin.Client` operations: stream
  create/info/update/delete/purge/list/names, consumer
  create/info/pause/resume/delete/list/names, account info/limits, and message
  get/delete, plus a direct get through `Nats.JetStream.Api.Direct` and an
  acknowledged publish through `TransportBridge.JetStream.publishWithAck`.
  Stream and consumer fixtures are extended to 1025 entries so `STREAM.LIST`,
  `STREAM.NAMES`, `CONSUMER.LIST` and `CONSUMER.NAMES` cross their second page
  at offsets 256 and 1024.  A same-run default-prefix client on its own
  connection (inbox namespace `ad13default`) creates and inspects its own
  stream, creates its own consumer, reads its account info, publishes one
  acknowledged message and reads it back with `getMessage`.

  The trace assertions parse connection ids, inbound `PUB`/`HPUB` and paired
  payload lines, bind every configured API publication to the configured
  connection and its `[MAPPING $JS.AD13DOM.API... -> $JS.API...]` line, bind
  the default control's publications to its connection under exact `$JS.API`
  subjects, and check paged request bodies, pause/resume bodies, purge filter
  body, message get/delete bodies and the header/payload of the acknowledged
  publications.  A failed relation prints one `FAIL` line with expected and
  observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Account
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Direct
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Msg
import Nats.JetStream.Api.Stream
import Nats.JetStream.Get
import Nats.JetStream.Submit
import Nats.Headers
import Nats.Wire
import Lean.Data.Json
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD13Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: a domain-configured bridge and admin client address all administration, direct-get and publish requests under $JS.AD13DOM.API, a same-run default-prefix control stays on $JS.API, and data subjects and payloads stay unchanged"

/-- The JetStream domain the broker is configured with and the configured
client addresses. -/
private def domain : String := "AD13DOM"

/-- The configured client's API root. -/
private def configuredApiRoot : String := "$JS.AD13DOM.API"

/-- The default-prefix control's API root. -/
private def defaultApiRoot : String := "$JS.API"

/-- The stream the configured client creates and drives. -/
private def streamName : String := "AD13_STREAM"

/-- The main consumer the configured client creates. -/
private def consumerName : String := "AD13_CONSUMER"

/-- The stream the default-prefix control creates. -/
private def controlStreamName : String := "AD13_CTRL_STREAM"

/-- The consumer the default-prefix control creates. -/
private def controlConsumerName : String := "AD13_CTRL_CONSUMER"

/-- The number of padding streams created so stream listings cross a page. -/
private def padStreamCount : Nat := 1024

/-- The number of padding consumers created on the main stream so consumer
listings cross a page. -/
private def padConsumerCount : Nat := 1024

/-- The name of the `i`-th padding stream. -/
private def padStreamName (i : Nat) : String := s!"AD13P{i}"

/-- The subject the `i`-th padding stream owns, disjoint from `ad13.>`. -/
private def padStreamSubject (i : Nat) : String := s!"ad13pad.{i}.>"

/-- The name of the `i`-th padding consumer on the main stream. -/
private def padConsumerName (i : Nat) : String := s!"AD13C{i}"

/-- The subject carrying the configured fixture message. -/
private def messageSubject : String := "ad13.msg"

/-- The subject carrying the configured fixture message removed by the
filtered purge. -/
private def filterSubject : String := "ad13.filter"

/-- The fixed store time the configured fixture message carries. -/
private def configuredPayloadText : String := "AD13 payload bytes"

/-- The bytes of the configured fixture message. -/
private def configuredPayload : ByteArray := configuredPayloadText.toUTF8

/-- The bytes of the configured filtered fixture message. -/
private def filterPayload : ByteArray := "AD13 filter payload".toUTF8

/-- The message id of the configured fixture message. -/
private def configuredMessageId : String := "ad13-1"

/-- The message id of the configured filtered fixture message. -/
private def filterMessageId : String := "ad13-2"

/-- The subject carrying the default control's acknowledged message. -/
private def controlMessageSubject : String := "ad13.ctrl.msg"

/-- The bytes of the default control's acknowledged message. -/
private def controlPayloadText : String := "AD13 control payload"

/-- The bytes of the default control's acknowledged message. -/
private def controlPayload : ByteArray := controlPayloadText.toUTF8

/-- The message id of the default control's acknowledged message. -/
private def controlMessageId : String := "ad13-ctrl-1"

/-- The fixed far-future pause deadline the driver requests. -/
private def pauseUntil : String := "2099-01-01T00:00:00Z"

/-- The fixed zero time the server serializes after a resume. -/
private def resumeUntil : String := "0001-01-01T00:00:00Z"

/-- The configured client's inbox namespace. -/
private def configuredInboxId : String := "ad13domain"

/-- The default control's inbox namespace. -/
private def defaultInboxId : String := "ad13default"

/-- The configured client's reply inbox prefix. -/
private def configuredInboxPrefix : String := s!"INBOX.{configuredInboxId}."

/-- The default control's reply inbox prefix. -/
private def defaultInboxPrefix : String := s!"INBOX.{defaultInboxId}."

/-- The configured fixture stream's full configuration. -/
private def mainStreamConfig : StreamConfig :=
  { name := streamName
    subjects := #["ad13.>"]
    retention := .limits
    storage := .file
    max_consumers := 2000
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 0
    allow_direct := true
    metadata := [("ad13", "domain")] }

/-- The updated configuration the driver submits to `updateStream`. -/
private def updatedStreamConfig : StreamConfig :=
  { mainStreamConfig with max_msgs := 100 }

/-- The default control's stream configuration. -/
private def controlStreamConfig : StreamConfig :=
  { name := controlStreamName
    subjects := #["ad13.ctrl.>"]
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
    duplicate_window := 0 }

/-- A padding stream's configuration: memory storage, one subject, unlimited
limits. -/
private def padStreamConfig (i : Nat) : StreamConfig :=
  { name := padStreamName i
    subjects := #[padStreamSubject i]
    retention := .limits
    storage := .memory
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 0 }

/-- The durable explicit-ack pull consumer configuration the fixture creates on
the main stream. -/
private def mainConsumerConfig : ConsumerConfig :=
  { name := some consumerName
    durable_name := some consumerName
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "ad13.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- A padding consumer's configuration on the main stream. -/
private def padConsumerConfig (i : Nat) : ConsumerConfig :=
  { name := some (padConsumerName i)
    durable_name := some (padConsumerName i)
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "ad13.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- The default control's durable explicit-ack pull consumer configuration. -/
private def controlConsumerConfig : ConsumerConfig :=
  { name := some controlConsumerName
    durable_name := some controlConsumerName
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "ad13.ctrl.>"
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

/-- Check a stream configuration's name, subjects, metadata and direct-get
flag. -/
private def checkStreamConfig (label : String) (config : StreamConfig)
    (name : String) (subjects : Array String) (allowDirect : Bool) :
    ExceptT String IO Unit := do
  checkEq s!"{label}: name" name config.name
  checkEq s!"{label}: subjects" subjects config.subjects
  checkEq s!"{label}: allow_direct" allowDirect config.allow_direct
  checkMetadata label config "ad13" "domain"

/-- Require a raw request through the bridge to settle with a message. -/
private def rawRequest (tcp : TransportBridge.Client) (label subject : String)
    (payload : ByteArray) : ExceptT String IO Nats.Msg := do
  match ← TransportBridge.Client.request tcp subject payload with
  | .error error =>
    throw s!"{label}: the request failed: {repr error}"
  | .ok (.error error) =>
    throw s!"{label}: the request settled without an answer: {repr error}"
  | .ok (.ok message) => pure message

/-- Publish one message with an acknowledged publish and return the stored
stream sequence the stream's acknowledgement reports.  A non-stored outcome, a
refusal or a transport failure is a setup failure, not a scenario assertion. -/
private def publishStored (tcp : TransportBridge.Client) (label stream subject
    payload messageId : String) : ExceptT String IO Nat := do
  match ← TransportBridge.JetStream.publishWithAck tcp subject payload.toUTF8 messageId with
  | .acknowledged receipt =>
    match receipt with
    | .stored acknowledgedStream seq =>
      if acknowledgedStream == stream then
        pure seq
      else
        throw s!"{label}: expected the acknowledgement to name stream \
          {repr stream}, observed {repr acknowledgedStream}"
    | .duplicate acknowledgedStream seq =>
      throw s!"{label}: expected a newly stored message, observed a duplicate \
        at {repr acknowledgedStream}:{seq}"
    | .refused apiError =>
      throw s!"{label}: the publish was refused: {repr apiError}"
  | .deadline => throw s!"{label}: the acknowledged publish timed out"
  | .noResponders => throw s!"{label}: the publish had no responders"
  | .closed cause =>
    throw s!"{label}: the client closed during the publish: {repr cause}"

/-- Create one stream through the public administration client and return its
response. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  let result ← Nats.JetStream.Admin.Client.createStream client config
  expectOk label result

/-- Read one stream's description through the public administration client. -/
private def infoStream (client : AdminClient) (label stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  let result ← Nats.JetStream.Admin.Client.infoStream client stream
  expectOk label result

/-- Create one consumer through the public administration client. -/
private def createConsumer (client : AdminClient) (label stream consumer : String)
    (config : ConsumerConfig) : ExceptT String IO Api.Consumer.ConsumerInfo := do
  let result ← Nats.JetStream.Admin.Client.createConsumer client stream consumer config
  expectOk label result

/-- Read one consumer's description through the public administration client. -/
private def infoConsumer (client : AdminClient) (label stream consumer : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  let result ← Nats.JetStream.Admin.Client.infoConsumer client stream consumer
  expectOk label result

/-- Run `action` against a started bridge client, closing the client on both
the result and exception paths. -/
private def withBridgeClientIO (label : String) (config : TransportBridge.Config)
    (action : TransportBridge.Client → ExceptT String IO Unit) :
    IO (Except String Unit) := do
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

private def configuredClientPhase (domainPrefix : ApiPrefix)
    (tcp : TransportBridge.Client) : ExceptT String IO Unit := do
    let client : AdminClient := JetStreamAdmin.client tcp domainPrefix
    checkEq "the configured admin client prefix" domainPrefix client.apiPrefix

    -- Stream lifecycle: create, info, update.
    let created ← createStream client "the configured stream create" mainStreamConfig
    checkStreamConfig "the configured stream create response" created.config
      streamName #["ad13.>"] true
    checkEq "the configured stream create did_create" true created.did_create
    checkEq "the configured stream create initial message count" 0 created.state.messages

    let streamInfo ← infoStream client "the configured stream info" streamName
    checkStreamConfig "the configured stream info response" streamInfo.config
      streamName #["ad13.>"] true
    checkEq "the configured stream info initial message count" 0 streamInfo.state.messages

    let updateResult ← Nats.JetStream.Admin.Client.updateStream client updatedStreamConfig
    let updated ← expectOk "the configured stream update" updateResult
    checkStreamConfig "the configured stream update response" updated.config
      streamName #["ad13.>"] true
    checkEq "the configured stream update max_msgs" (100 : Int) updated.config.max_msgs

    -- Consumer lifecycle: create, info, pause, resume.
    let createdConsumer ← createConsumer client "the configured consumer create" streamName
      consumerName mainConsumerConfig
    checkEq "the configured consumer create stream_name" streamName createdConsumer.stream_name
    checkEq "the configured consumer create name" consumerName createdConsumer.name
    checkEq "the configured consumer create durable_name"
      (some consumerName) createdConsumer.config.durable_name
    checkEq "the configured consumer create ack_policy"
      AckPolicy.explicit createdConsumer.config.ack_policy
    checkEq "the configured consumer create deliver_subject"
      (none : Option String) createdConsumer.config.deliver_subject

    let consumerInfo ← infoConsumer client "the configured consumer info" streamName consumerName
    checkEq "the configured consumer info stream_name" streamName consumerInfo.stream_name
    checkEq "the configured consumer info name" consumerName consumerInfo.name
    checkEq "the configured consumer info paused" false consumerInfo.paused
    checkEq "the configured consumer info pause_remaining"
      (none : Option Nat) consumerInfo.pause_remaining

    let pauseResult ← Nats.JetStream.Admin.Client.pauseConsumer client streamName
      consumerName pauseUntil
    let paused ← expectOk "the configured consumer pause" pauseResult
    checkEq "the configured consumer pause paused" true paused.paused
    checkEq "the configured consumer pause pause_until" pauseUntil paused.pause_until
    match paused.pause_remaining with
    | some ns =>
      if ns > 0 then pure ()
      else throw s!"the configured consumer pause pause_remaining: expected a \
        positive number of nanoseconds, observed {ns}"
    | none =>
      throw "the configured consumer pause pause_remaining: expected some, observed none"

    let resumeResult ← Nats.JetStream.Admin.Client.resumeConsumer client streamName
      consumerName
    let resumed ← expectOk "the configured consumer resume" resumeResult
    checkEq "the configured consumer resume paused" false resumed.paused
    checkEq "the configured consumer resume pause_until" resumeUntil resumed.pause_until
    checkEq "the configured consumer resume pause_remaining"
      (none : Option Nat) resumed.pause_remaining

    -- Acknowledged publishes on the stream data subjects.
    let firstSeq ← publishStored tcp "the configured first publish" streamName
      messageSubject configuredPayloadText configuredMessageId
    checkEq "the configured first stored sequence" 1 firstSeq
    let secondSeq ← publishStored tcp "the configured second publish" streamName
      filterSubject "AD13 filter payload" filterMessageId
    checkEq "the configured second stored sequence" 2 secondSeq

    -- Stored-message get and direct get bind the first message's subject,
    -- sequence and payload bytes.
    let getResult ← Nats.JetStream.Admin.Client.getMessage client streamName
      { seq := some (UInt64.ofNat firstSeq) }
    let stored ← expectOk "the configured message get" getResult
    let expectedHdrs ← messageIdHeaderBytes configuredMessageId
    checkEq "the configured message get subject" messageSubject stored.subject
    checkEq "the configured message get sequence" (UInt64.ofNat firstSeq) stored.seq
    checkEq "the configured message get payload bytes" configuredPayload stored.data
    checkEq "the configured message get headers" expectedHdrs stored.hdrs

    let directRequest ←
      match Api.Direct.DirectGetRequest.make? streamName
          { seq := some (UInt64.ofNat firstSeq) } domainPrefix with
      | .ok request => pure request
      | .error message => throw s!"the configured direct get request: {message}"
    let directBody ←
      match Api.Direct.DirectGetRequest.body? directRequest with
      | .ok json => pure json
      | .error message => throw s!"the configured direct get body: {message}"
    let directMessage ← rawRequest tcp "the configured direct get"
      directRequest.subject directBody.compress.toUTF8
    match Api.Direct.DirectGetResponse.ofMessage? directMessage with
    | .error message => throw s!"the configured direct get response: {message}"
    | .ok response =>
      match response with
      | .success direct =>
        checkEq "the configured direct get stream" streamName direct.stream
        checkEq "the configured direct get subject" messageSubject direct.subject
        checkEq "the configured direct get sequence" (UInt64.ofNat firstSeq) direct.seq
        checkEq "the configured direct get payload bytes" configuredPayload direct.data
        match direct.headers with
        | some _ => pure ()
        | none => throw "the configured direct get response: expected a header block, observed none"
      | other =>
        throw s!"the configured direct get response: expected .success, observed {repr other}"

    -- Filtered purge removes only the filtered message.
    let purgeResult ← Nats.JetStream.Admin.Client.purgeStream client streamName
      (filter := some filterSubject)
    let purged ← expectOk "the configured filtered purge" purgeResult
    checkEq "the configured filtered purge success" true purged.success
    checkEq "the configured filtered purge count" 1 purged.purged

    -- Message delete removes the remaining stored message.
    let deleteMsgResult ← Nats.JetStream.Admin.Client.deleteMessage client streamName
      (UInt64.ofNat firstSeq)
    let deletedMessage ← expectOk "the configured message delete" deleteMsgResult
    checkEq "the configured message delete success" true deletedMessage.success

    -- Stream/consumer paging fixtures: 1024 padding streams and 1024 padding
    -- consumers make names and lists cross their page limits.
    for i in List.range padStreamCount do
      let response ← createStream client s!"the configured padding stream create {i}"
        (padStreamConfig i)
      checkEq s!"the padding stream {i} create name" (padStreamName i) response.config.name

    for i in List.range padConsumerCount do
      let info ← createConsumer client s!"the configured padding consumer create {i}"
        streamName (padConsumerName i) (padConsumerConfig i)
      checkEq s!"the padding consumer {i} create stream_name" streamName info.stream_name
      checkEq s!"the padding consumer {i} create name" (padConsumerName i) info.name

    -- Listings and names aggregate every page of the 1025 streams and 1025
    -- consumers.
    let streamsResult ← Nats.JetStream.Admin.Client.listStreams client
    let streams ← expectOk "the configured stream list" streamsResult
    checkEq "the configured stream list count" 1025 streams.size
    if !streams.any (fun info => info.config.name == streamName) then
      throw s!"the configured stream list: expected stream {repr streamName}, observed absent"
    if !streams.any (fun info => info.config.name == padStreamName 0) then
      throw s!"the configured stream list: expected padding stream \
        {repr (padStreamName 0)}, observed absent"
    if !streams.any (fun info => info.config.name == padStreamName (padStreamCount - 1)) then
      throw s!"the configured stream list: expected padding stream \
        {repr (padStreamName (padStreamCount - 1))}, observed absent"

    let streamNamesResult ← Nats.JetStream.Admin.Client.streamNames client
    let streamNames ← expectOk "the configured stream names" streamNamesResult
    checkEq "the configured stream names count" 1025 streamNames.size
    for expected in [streamName, padStreamName 0, padStreamName (padStreamCount - 1)] do
      if !streamNames.any (fun name => name == expected) then
        throw s!"the configured stream names: expected {repr expected}, observed absent"

    let consumersResult ← Nats.JetStream.Admin.Client.listConsumers client streamName
    let consumers ← expectOk "the configured consumer list" consumersResult
    checkEq "the configured consumer list count" 1025 consumers.size
    if !consumers.any (fun info =>
        info.stream_name == streamName && info.name == consumerName) then
      throw s!"the configured consumer list: expected consumer {repr consumerName} on \
        stream {repr streamName}, observed absent"
    if !consumers.any (fun info =>
        info.stream_name == streamName && info.name == padConsumerName 0) then
      throw s!"the configured consumer list: expected padding consumer \
        {repr (padConsumerName 0)}, observed absent"
    if !consumers.any (fun info =>
        info.stream_name == streamName && info.name == padConsumerName (padConsumerCount - 1)) then
      throw s!"the configured consumer list: expected padding consumer \
        {repr (padConsumerName (padConsumerCount - 1))}, observed absent"

    let consumerNamesResult ← Nats.JetStream.Admin.Client.consumerNames client streamName
    let consumerNames ← expectOk "the configured consumer names" consumerNamesResult
    checkEq "the configured consumer names count" 1025 consumerNames.size
    for expected in [consumerName, padConsumerName 0, padConsumerName (padConsumerCount - 1)] do
      if !consumerNames.any (fun name => name == expected) then
        throw s!"the configured consumer names: expected {repr expected}, observed absent"

    -- Account info and limits report the domain and the fixture usage.
    let infoResult ← Nats.JetStream.Admin.Client.accountInfo client
    let accountInfo ← expectOk "the configured account info" infoResult
    checkEq "the configured account info domain" (some domain) accountInfo.domain
    checkEq "the configured account info streams" (1025 : Int) accountInfo.streams
    checkEq "the configured account info consumers" (1025 : Int) accountInfo.consumers
    checkEq "the configured account info max_memory" (-1 : Int) accountInfo.limits.max_memory
    checkEq "the configured account info max_storage" (-1 : Int) accountInfo.limits.max_storage
    checkEq "the configured account info max_streams" (-1 : Int) accountInfo.limits.max_streams
    checkEq "the configured account info max_consumers" (-1 : Int) accountInfo.limits.max_consumers

    let limitsResult ← Nats.JetStream.Admin.Client.accountLimits client
    let limits ← expectOk "the configured account limits" limitsResult
    checkEq "the configured account limits equal the account info limits"
      accountInfo.limits limits

    -- Cleanup through the configured prefix: delete the main consumer and the
    -- main stream.
    let deleteConsumerResult ← Nats.JetStream.Admin.Client.deleteConsumer client
      streamName consumerName
    let deletedConsumer ← expectOk "the configured consumer delete" deleteConsumerResult
    checkEq "the configured consumer delete success" true deletedConsumer.success

    let deleteStreamResult ← Nats.JetStream.Admin.Client.deleteStream client streamName
    let deletedStream ← expectOk "the configured stream delete" deleteStreamResult
    checkEq "the configured stream delete success" true deletedStream.success

/-- The configured client's phase: all eighteen administration operations plus
direct get and acknowledged publish, with stream/consumer paging fixtures, then
cleanup of the main consumer and stream. -/
private def configuredPhase (port : UInt16) : IO (Except String Unit) := do
  match ApiPrefix.ofDomain? domain with
  | .error message => return .error s!"the domain prefix: {message}"
  | .ok domainPrefix =>
    if domainPrefix.prefix != configuredApiRoot then
      return .error s!"the configured domain prefix: expected {repr configuredApiRoot}, \
        observed {repr domainPrefix.prefix}"
    let config : TransportBridge.Config :=
      { host := "127.0.0.1", port, inboxId := configuredInboxId, apiPrefix := domainPrefix }
    withBridgeClientIO "configured" config (configuredClientPhase domainPrefix)

private def defaultClientPhase (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
    let client : AdminClient := JetStreamAdmin.client tcp
    checkEq "the default admin client prefix" ApiPrefix.default client.apiPrefix

    let created ← createStream client "the default control stream create"
      controlStreamConfig
    checkEq "the default control stream create name" controlStreamName created.config.name
    checkEq "the default control stream create subjects" #["ad13.ctrl.>"]
      created.config.subjects

    let streamInfo ← infoStream client "the default control stream info" controlStreamName
    checkEq "the default control stream info name" controlStreamName streamInfo.config.name
    checkEq "the default control stream info message count" 0 streamInfo.state.messages

    let createdConsumer ← createConsumer client "the default control consumer create"
      controlStreamName controlConsumerName controlConsumerConfig
    checkEq "the default control consumer create stream_name" controlStreamName
      createdConsumer.stream_name
    checkEq "the default control consumer create name" controlConsumerName
      createdConsumer.name

    let infoResult ← Nats.JetStream.Admin.Client.accountInfo client
    let accountInfo ← expectOk "the default control account info" infoResult
    checkEq "the default control account info domain" (some domain) accountInfo.domain

    let seq ← publishStored tcp "the default control publish" controlStreamName
      controlMessageSubject controlPayloadText controlMessageId
    checkEq "the default control stored sequence" 1 seq

    let getResult ← Nats.JetStream.Admin.Client.getMessage client controlStreamName
      { seq := some (UInt64.ofNat seq) }
    let stored ← expectOk "the default control message get" getResult
    let expectedHdrs ← messageIdHeaderBytes controlMessageId
    checkEq "the default control message get subject" controlMessageSubject stored.subject
    checkEq "the default control message get sequence" (UInt64.ofNat seq) stored.seq
    checkEq "the default control message get payload bytes" controlPayload stored.data
    checkEq "the default control message get headers" expectedHdrs stored.hdrs

/-- The same-run default-prefix control: operations on its own connection under
exact `$JS.API` subjects. -/
private def defaultPhase (port : UInt16) : IO (Except String Unit) := do
  let config : TransportBridge.Config :=
    { host := "127.0.0.1", port, inboxId := defaultInboxId }
  if config.apiPrefix != ApiPrefix.default then
    return .error s!"the default control's API prefix: expected ApiPrefix.default, \
      observed {repr config.apiPrefix.prefix}"
  withBridgeClientIO "default control" config defaultClientPhase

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
      throw "no broker trace: set NATS_JETSTREAM_ADMIN_BROKER_LOG (scripts/test.sh AD13 does)"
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
  deriving Repr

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

-- Expected request-body helpers derived from the public request builders.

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

private def expectedDeleteMessageBody (apiPrefix : ApiPrefix) (stream : String) (seq : Nat) :
    Except String String := do
  let request ← Api.Msg.MsgDeleteRequest.make? stream (UInt64.ofNat seq) false apiPrefix
  pure (Api.Msg.MsgDeleteRequest.body request).compress

private def expectedDirectGetBody (apiPrefix : ApiPrefix) (stream : String) (seq : Nat) :
    Except String String := do
  let request ← Api.Direct.DirectGetRequest.make? stream
    { seq := some (UInt64.ofNat seq) } apiPrefix
  let json ← Api.Direct.DirectGetRequest.body? request
  pure json.compress

private def expectedPurgeBody (apiPrefix : ApiPrefix) (stream : String)
    (filter : String) : Except String String := do
  let request ← Api.Stream.StreamPurgeRequest.make? stream
    (seq := none) (filter := some filter) (keep := none) apiPrefix
  pure (Api.Stream.StreamPurgeRequest.body request).compress

private def expectedPauseBody (apiPrefix : ApiPrefix) (stream consumer : String)
    (pauseUntil : Option String) : Except String String := do
  let request ← Api.Consumer.PauseRequest.make? stream consumer pauseUntil apiPrefix
  pure (Api.Consumer.PauseRequest.body request).compress

private def expectedStreamListBody (apiPrefix : ApiPrefix) (offset : Nat) :
    Except String String := do
  let request ← Api.Stream.ListRequest.make? (some (Int.ofNat offset)) none apiPrefix
  pure (Api.Stream.ListRequest.body request).compress

private def expectedStreamNamesBody (apiPrefix : ApiPrefix) (offset : Nat) :
    Except String String := do
  let request ← Api.Stream.NamesRequest.make? (some (Int.ofNat offset)) none apiPrefix
  pure (Api.Stream.NamesRequest.body request).compress

private def expectedConsumerListBody (apiPrefix : ApiPrefix) (stream : String) (offset : Nat) :
    Except String String := do
  let request ← Api.Consumer.ListRequest.make? stream (some (Int.ofNat offset)) apiPrefix
  pure (Api.Consumer.ListRequest.body request).compress

private def expectedConsumerNamesBody (apiPrefix : ApiPrefix) (stream : String) (offset : Nat) :
    Except String String := do
  let request ← Api.Consumer.NamesRequest.make? stream (some (Int.ofNat offset)) apiPrefix
  pure (Api.Consumer.NamesRequest.body request).compress

private def expectedInfoBody (apiPrefix : ApiPrefix) : Except String String := do
  let request ← Api.Account.InfoRequest.make? apiPrefix
  pure (Api.Account.InfoRequest.body request).compress

/-- The trace relations for both connections: exact subjects, bodies, paging
pages, mapping lines, header publications and connection separation. -/
private def traceCheck (rows : List TraceRow) : Except String Unit := do
  let inbound := inboundEntries rows
  let domainPrefix ←
    match ApiPrefix.ofDomain? domain with
    | .ok apiPrefix => pure apiPrefix
    | .error message => throw s!"the domain prefix: {message}"
  let defaultPrefix : ApiPrefix := .default

  -- Identify the two connections by their own first responses' reply inboxes.
  let configuredCreateEntries := inbound.filter fun entry =>
    entry.publication.subject == (configuredApiRoot ++ ".STREAM.CREATE." ++ streamName) &&
      match entry.publication.reply with
      | some reply => reply.startsWith configuredInboxPrefix
      | none => false
  let configuredCreate ←
    expectOne "the configured stream create publication" configuredCreateEntries
  let configuredCid := configuredCreate.cid

  let defaultCreateEntries := inbound.filter fun entry =>
    entry.publication.subject == (defaultApiRoot ++ ".STREAM.CREATE." ++ controlStreamName) &&
      match entry.publication.reply with
      | some reply => reply.startsWith defaultInboxPrefix
      | none => false
  let defaultCreate ← expectOne "the default control stream create publication"
    defaultCreateEntries
  let defaultCid := defaultCreate.cid
  if configuredCid == defaultCid then
    throw s!"the configured and default control publications were observed on \
      the same connection {configuredCid}, expected one connection each"

  -- The API roots on each connection.
  checkConnectionApiRoot "the configured client connection" inbound configuredCid
    (configuredApiRoot ++ ".")
  checkConnectionApiRoot "the default control connection" inbound defaultCid
    (defaultApiRoot ++ ".")

  -- Exact configured subjects and bodies for every administration operation.
  let createBody ← expectedCreateBody domainPrefix mainStreamConfig
  let _ ← checkRequest "the configured stream create publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.CREATE." ++ streamName) createBody

  let infoBody ← expectedInfoBody domainPrefix
  let _ ← checkRequest "the configured stream info publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.INFO." ++ streamName) infoBody

  let updateBody ← expectedCreateBody domainPrefix updatedStreamConfig
  let _ ← checkRequest "the configured stream update publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.UPDATE." ++ streamName) updateBody

  let consumerCreateBody ←
    expectedConsumerCreateBody domainPrefix streamName consumerName mainConsumerConfig
  let _ ← checkRequest "the configured consumer create publication" inbound configuredCid
    (configuredApiRoot ++ ".CONSUMER.CREATE." ++ streamName ++ "." ++ consumerName)
    consumerCreateBody

  let _ ← checkRequest "the configured consumer info publication" inbound configuredCid
    (configuredApiRoot ++ ".CONSUMER.INFO." ++ streamName ++ "." ++ consumerName)
    infoBody

  let pauseBody ← expectedPauseBody domainPrefix streamName consumerName (some pauseUntil)
  let resumeBody ← expectedPauseBody domainPrefix streamName consumerName none
  checkRequestBodies "the configured consumer pause/resume publications" inbound
    configuredCid
    (configuredApiRoot ++ ".CONSUMER.PAUSE." ++ streamName ++ "." ++ consumerName)
    [pauseBody, resumeBody]

  let getBody ← expectedGetBody domainPrefix streamName 1
  let _ ← checkRequest "the configured message get publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.MSG.GET." ++ streamName) getBody

  let directBody ← expectedDirectGetBody domainPrefix streamName 1
  let _ ← checkRequest "the configured direct get publication" inbound configuredCid
    (configuredApiRoot ++ ".DIRECT.GET." ++ streamName) directBody

  let purgeBody ← expectedPurgeBody domainPrefix streamName filterSubject
  let _ ← checkRequest "the configured filtered purge publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.PURGE." ++ streamName) purgeBody

  let deleteMessageBody ← expectedDeleteMessageBody domainPrefix streamName 1
  let _ ← checkRequest "the configured message delete publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.MSG.DELETE." ++ streamName) deleteMessageBody

  let _ ← checkRequest "the configured consumer delete publication" inbound configuredCid
    (configuredApiRoot ++ ".CONSUMER.DELETE." ++ streamName ++ "." ++ consumerName)
    infoBody

  -- Paging: stream list and consumer list have 1025 entries (offsets 0, 256,
  -- 512, 768, 1024); names have 1025 entries (offsets 0 and 1024).
  let listOffsets : List Nat := [0, 256, 512, 768, 1024]
  let namesOffsets : List Nat := [0, 1024]
  let streamListBodies ← listOffsets.mapM fun offset =>
    expectedStreamListBody domainPrefix offset
  checkRequestBodies "the configured stream list publications" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.LIST") streamListBodies
  let streamNamesBodies ← namesOffsets.mapM fun offset =>
    expectedStreamNamesBody domainPrefix offset
  checkRequestBodies "the configured stream names publications" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.NAMES") streamNamesBodies
  let consumerListBodies ← listOffsets.mapM fun offset =>
    expectedConsumerListBody domainPrefix streamName offset
  checkRequestBodies "the configured consumer list publications" inbound configuredCid
    (configuredApiRoot ++ ".CONSUMER.LIST." ++ streamName) consumerListBodies
  let consumerNamesBodies ← namesOffsets.mapM fun offset =>
    expectedConsumerNamesBody domainPrefix streamName offset
  checkRequestBodies "the configured consumer names publications" inbound configuredCid
    (configuredApiRoot ++ ".CONSUMER.NAMES." ++ streamName) consumerNamesBodies

  -- The 1024 padding creates plus the main create appear on the configured
  -- connection under the configured root; check the first and last padding
  -- subjects and the total create count.
  let streamCreatePrefix := configuredApiRoot ++ ".STREAM.CREATE."
  let allStreamCreates := inbound.filter fun entry =>
    entry.cid == configuredCid &&
      entry.publication.subject.startsWith streamCreatePrefix
  if allStreamCreates.length != 1025 then
    throw s!"the configured stream create publications: expected 1025, \
      observed {allStreamCreates.length}"
  let firstPadBody ← expectedCreateBody domainPrefix (padStreamConfig 0)
  let _ ← checkRequest "the first padding stream create publication" inbound
    configuredCid (streamCreatePrefix ++ padStreamName 0) firstPadBody
  let lastPadBody ← expectedCreateBody domainPrefix (padStreamConfig (padStreamCount - 1))
  let _ ← checkRequest "the last padding stream create publication" inbound
    configuredCid (streamCreatePrefix ++ padStreamName (padStreamCount - 1)) lastPadBody
  let consumerCreatePrefix :=
    configuredApiRoot ++ ".CONSUMER.CREATE." ++ streamName ++ "."
  let allConsumerCreates := inbound.filter fun entry =>
    entry.cid == configuredCid &&
      entry.publication.subject.startsWith consumerCreatePrefix
  if allConsumerCreates.length != 1025 then
    throw s!"the configured consumer create publications: expected 1025, \
      observed {allConsumerCreates.length}"

  -- Account info and account limits are both exchanges on the same INFO
  -- subject with the empty object body.
  checkRequestBodies "the configured account info publications" inbound configuredCid
    (configuredApiRoot ++ ".INFO") [infoBody, infoBody]

  -- The configured stream delete publication is the final configured request.
  let _ ← checkRequest "the configured stream delete publication" inbound configuredCid
    (configuredApiRoot ++ ".STREAM.DELETE." ++ streamName) infoBody

  -- Every configured API publication has its domain mapping line to `$JS.API`.
  let configuredApiSubjects := inbound.filter fun entry =>
    entry.cid == configuredCid &&
      entry.publication.subject.startsWith (configuredApiRoot ++ ".")
  let mappingRows := rowsFor rows configuredCid |>.filterMap fun row =>
    match mappingLine? row.text with
    | some mapping => some mapping
    | none => none
  for entry in configuredApiSubjects do
    let subject := entry.publication.subject
    match subject.dropPrefix? (configuredApiRoot ++ ".") with
    | some suffix =>
      let expectedTo := s!"$JS.API.{suffix.toString}"
      if !mappingRows.any (fun mapping =>
          mapping.source == subject && mapping.target == expectedTo) then
        throw s!"the configured mapping for {repr subject}: expected a server \
          MAPPING line to {repr expectedTo}, observed {repr mappingRows}"
    | none =>
      throw s!"the configured API publication {repr subject} is outside {repr configuredApiRoot}"

  -- The configured data publications: unprefixed subjects with the exact
  -- payload bytes and `Nats-Msg-Id` headers.
  checkHeaderPublication "the configured first publish" inbound configuredCid
    messageSubject configuredInboxPrefix configuredMessageId configuredPayloadText
  checkHeaderPublication "the configured second publish" inbound configuredCid
    filterSubject configuredInboxPrefix filterMessageId "AD13 filter payload"

  -- Default control exact subjects and bodies.
  let controlCreateBody ← expectedCreateBody defaultPrefix controlStreamConfig
  let _ ← checkRequest "the default control stream create publication" inbound defaultCid
    (defaultApiRoot ++ ".STREAM.CREATE." ++ controlStreamName) controlCreateBody
  let defaultInfoBody ← expectedInfoBody defaultPrefix
  let _ ← checkRequest "the default control stream info publication" inbound defaultCid
    (defaultApiRoot ++ ".STREAM.INFO." ++ controlStreamName) defaultInfoBody
  let controlConsumerCreateBody ←
    expectedConsumerCreateBody defaultPrefix controlStreamName controlConsumerName
      controlConsumerConfig
  let _ ← checkRequest "the default control consumer create publication" inbound defaultCid
    (defaultApiRoot ++ ".CONSUMER.CREATE." ++ controlStreamName ++ "." ++ controlConsumerName)
    controlConsumerCreateBody
  let _ ← checkRequest "the default control account info publication" inbound defaultCid
    (defaultApiRoot ++ ".INFO") defaultInfoBody
  let controlGetBody ← expectedGetBody defaultPrefix controlStreamName 1
  let _ ← checkRequest "the default control message get publication" inbound defaultCid
    (defaultApiRoot ++ ".STREAM.MSG.GET." ++ controlStreamName) controlGetBody
  checkHeaderPublication "the default control publish" inbound defaultCid
    controlMessageSubject defaultInboxPrefix controlMessageId controlPayloadText

/-- The live scenario: configured phase, same-run default control, then the
trace relations over the broker's protocol trace. -/
private def scenario (port : Nat) : IO (Except String Unit) := do
  if port > 65535 then
    return .error s!"{port} is not a TCP port: a port is in 0..65535"
  match ← configuredPhase (UInt16.ofNat port) with
  | .error message => return .error message
  | .ok () =>
    match ← defaultPhase (UInt16.ofNat port) with
    | .error message => return .error message
    | .ok () =>
      ExceptT.run do
        let rows ← readTrace
        match traceCheck rows with
        | .ok () => pure ()
        | .error message => throw message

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

end JetStreamAdminAD13Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD13Contract.run args)
