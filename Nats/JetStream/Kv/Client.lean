/-
  The JetStream key-value client: bucket creation, writes, reads, deletes,
  purges, history and watches over a transport-neutral host of bounded
  request/reply exchanges and bounded pulls.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/using-nats/developer/develop_jetstream/model_deep_dive>

  A KV bucket is the stream `KV_<bucket>` over `$KV.<bucket>.>`, so this layer
  sequences the ordinary JetStream exchanges a bucket is made of:

  * a bucket is created with `$JS.API.STREAM.CREATE.KV_<bucket>` and a minimal
    stream configuration;
  * a write is a publish to the key's `$KV.<bucket>.<key>` subject with a
    reply, and the publish acknowledgement on that reply decides whether the
    store accepted it.  A create and an update carry the expected
    last-subject-sequence header, and a delete carries the `KV-Operation: DEL`
    tombstone header;
  * a read is `$JS.API.STREAM.MSG.GET.KV_<bucket>` with `last_by_subj` set to
    the key's subject, and the response's message or its terminal API error
    decides the outcome;
  * a purge is a publish carrying `KV-Operation: PURGE` and `Nats-Rollup: sub`,
    so the stream keeps only the purge marker under the key;
  * history reads a key's retained revisions through a caller-named ephemeral
    pull consumer, bounded by the consumer's `num_pending` at its info
    response, one no-wait single-message pull per revision;
  * a watch reads one key or the whole bucket from a caller-chosen stream
    sequence through a caller-named ephemeral pull consumer, one bounded pull
    per entry.  The stream sequence is the delivered message's acknowledgement
    subject's stream-sequence field, and the operation is its stored
    `KV-Operation` header; a pull delivery carries no stored `time`, and this
    client does not invent one.

  The module is transport-neutral.  A `Host` supplies two bounded callbacks.
  One performs a request/reply exchange — subject, payload, timeout and
  optional header block — and returns the transport's own error type or the
  core's `Nats.RequestResult`.  The other performs a bounded pull — stream,
  consumer, fetch request and timeout — and returns that same transport error
  or the core's `Fetch.Batch`: the deliveries that arrived and the terminal
  status, if any, that ended the wait.  A pull delivery is not a request
  reply; the broker publishes it on the message's stored subject, so the pull
  callback owns that receive path and the client classifies its batch per
  pull.  The client owns the sequencing and the classification; a transport
  adapter owns the socket and the connection lifecycle.

  Every write, read, bucket create and consumer administration request is
  exactly one host exchange: there is no retry, no implicit read before a
  write, and no fallback route.  A history is a bounded sequence of consumer
  administration requests plus single-message no-wait pulls, one per retained
  revision; a watch is a bounded sequence of single-message pulls, one per
  `watchNext`, after its consumer is created.  Neither is ever an unbounded
  pull or a background subscription, and each pull is one host callback whose
  batch decides one entry, no entry, or its typed failure.  A transport
  timeout, a no-responders answer and a closed client stay the request error
  the core reported rather than being turned into a broker outcome, and every
  malformed response is its own outcome rather than being guessed into a
  missing key or a conflict.
-/
import Lean.Data.Json
import Nats.Headers
import Nats.Request
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Stream
import Nats.JetStream.Fetch
import Nats.JetStream.Get
import Nats.JetStream.Ack
import Nats.JetStream.Kv
import Nats.JetStream.Kv.Watch

namespace Nats
namespace JetStream
namespace Kv

open Lean

namespace Client

/-! ## The transport host -/

/-- One bounded request/reply exchange a KV operation hands to its transport
host.

`subject` is the request subject, `payload` the request body, `timeoutMs` the
deadline the host applies to the whole exchange, and `headers` the optional
header block the publish carries.  The header block stays the core's structured
`Headers.HeaderBlock`, so the host encodes it rather than receiving assembled
bytes. -/
structure Exchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body. -/
  payload : ByteArray
  /-- How long the host may wait for the answer, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The header block the request carries, when it carries one. -/
  headers : Option Headers.HeaderBlock := none

/-- The transport a KV client runs over.

The first callback performs one bounded request/reply exchange and returns
either the transport's own error or the core's `Nats.RequestResult`.  The
second performs one bounded pull and returns either that same transport error
or the core's `Fetch.Batch`.  Keeping the transport error a type parameter
lets the client report it unchanged in every operation's outcome without
importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)
  /-- Perform one bounded pull of `stream`'s `consumer` and return its batch.

  `request` is the pull request body, and `timeoutMs` is the deadline the host
  applies to the whole pull.  The batch holds the deliveries that arrived and
  the terminal status that ended the wait, so the client reads the messages
  and the status separately. -/
  pullBatch : String → String → Fetch.FetchRequest → Nat →
    IO (Except transportError Fetch.Batch)

end Client

/-- A KV client: the host it runs over and the deadline its requests carry.

`timeoutMs` is the default every operation passes to the host.  A caller that
needs a different bound builds a client with another value, so the deadline is
client configuration rather than a hidden constant; it is never converted into
a broker outcome. -/
structure Client (transportError : Type) where
  /-- The transport that performs the exchanges. -/
  host : Client.Host transportError
  /-- The deadline every request carries, in milliseconds. -/
  timeoutMs : Nat := 5000

namespace Client

/-! ## Outcomes -/

/-- Why a bucket-create operation produced no stream description. -/
inductive CreateError (transportError : Type) where
  /-- The bucket name could not be made into a stream-create subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable stream-create response. -/
  | malformed (message : String)
  /-- The server refused the stream create. -/
  | apiError (error : ApiError)

/-- Why a write produced no publish acknowledgement. -/
inductive MutationError (transportError : Type) where
  /-- The bucket or key could not be made into a publish subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable publish acknowledgement. -/
  | malformed (message : String)
  /-- The server refused the publish for a reason other than a sequence
  conflict. -/
  | apiError (error : ApiError)
  /-- The server refused the publish because the subject's expected last
  sequence did not match: its exact `(code 400, err_code 10071)` error,
  retained whole. -/
  | conflict (error : ApiError)

/-- Why a get found no value.

A never-written key and a tombstoned key are both absences, but they are
different absences: the first is the server's `(404, 10037)` answer, and the
second is the stored `KV-Operation` marker the get actually returned.  A
delete keeps the key's history under a `DEL` tombstone, and a purge removes
the key's older revisions and leaves only its `PURGE` marker; neither tombstone
is a value, so both are reported as `deleted`. -/
inductive Missing where
  /-- No message exists on the key's subject: the server's `(404, 10037)`. -/
  | noMessage (error : ApiError)
  /-- The subject's last message is a delete or purge tombstone, which is not
  a value. -/
  | deleted (message : Get.StoredMessage)

/-- Why a get produced no value. -/
inductive GetError (transportError : Type) where
  /-- The bucket or key could not be made into a get request. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply or the stored header block was not decodable. -/
  | malformed (message : String)
  /-- The named stream does not exist: the server's `(404, 10059)`. -/
  | streamNotFound (error : ApiError)
  /-- The request was malformed: the server's `(400, 10003)`. -/
  | badRequest (error : ApiError)
  /-- Any other API failure. -/
  | apiError (error : ApiError)
  /-- The key holds no value, for the reason carried. -/
  | missing (reason : Missing)

/-- Why a consumer administration exchange produced no typed result.

`CONSUMER.CREATE`, `CONSUMER.INFO` and `CONSUMER.DELETE` share this outcome
because they share one administration shape: names validated as subject tokens,
one bounded exchange, and a typed response.  `notDeleted` is a delete response
that answered `success: false`, which is not a deletion. -/
inductive ConsumerError (transportError : Type) where
  /-- The stream or consumer name could not be made into an administration
  subject, or an input was refused before an exchange. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable administration response. -/
  | malformed (message : String)
  /-- The server refused the administration request. -/
  | apiError (error : ApiError)
  /-- The server answered a delete with `success: false`. -/
  | notDeleted (message : String)

/-- Why one bounded pull delivered no entry.

A pull is one `Host.pullBatch` call: one `CONSUMER.MSG.NEXT` exchange the host
performs and reports as a `Fetch.Batch`.  Its answer is either a delivered
message that this client could not turn into an entry (`malformed`), a status
that ends the wait (`consumerDeleted` or another `unexpectedStatus`), or a
transport failure.  "No message within this bounded wait" is a successful
`none`, not an error, so it is not a constructor here. -/
inductive NextError (transportError : Type) where
  /-- The pull request could not be built, or an input was refused. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The delivery was not a well-formed acknowledgement-subject delivery for
  this consumer, or its stored header block carried no recognizable operation. -/
  | malformed (message : String)
  /-- The server reported the consumer deleted: `409`. -/
  | consumerDeleted
  /-- A status this one-shot pull cannot continue: an idle heartbeat or an
  unrecognized status. -/
  | unexpectedStatus (status : Fetch.Status)

/-- Why history produced no revision list, or why it left its consumer behind.

`create`, `info` and `cleanup` carry the administration failure they came from;
`read` carries one malformed or failed pull; `incomplete` is a pull that
delivered no message before the `num_pending` bound was reached.  When the read
failed and the cleanup delete also failed, the cleanup failure is what is
returned: the consumer left at the broker is the operation's remaining
observable effect, and a second delete is not attempted. -/
inductive HistoryError (transportError : Type) where
  /-- The key could not be made into a filter subject. -/
  | invalidRequest (message : String)
  /-- The history consumer could not be created. -/
  | create (error : ConsumerError transportError)
  /-- The created consumer's info response could not be read. -/
  | info (error : ConsumerError transportError)
  /-- A bounded pull was malformed or failed. -/
  | read (error : NextError transportError)
  /-- The read delivered fewer entries than the consumer reported pending. -/
  | incomplete (expected received : Nat)
  /-- The consumer could not be deleted after the read. -/
  | cleanup (error : ConsumerError transportError)

/-- The settled exchange results before an operation classifies them.

This is private because it is the shared plumbing of the public outcome types,
not an outcome a caller reads. -/
private inductive ExchangeError (transportError : Type) where
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)

namespace ExchangeError

/-- The exchange outcome as a bucket-create outcome. -/
private def toCreate : ExchangeError transportError → CreateError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a write outcome. -/
private def toMutation : ExchangeError transportError → MutationError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a get outcome. -/
private def toGet : ExchangeError transportError → GetError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a consumer-administration outcome. -/
private def toConsumer : ExchangeError transportError → ConsumerError transportError
  | .transport error => .transport error
  | .request error => .request error

end ExchangeError

/-! ## Request plumbing -/

/-- Perform one request through the client's host.

The host's transport error and the core's request error stay distinct, so a
caller can tell a socket failure from a timeout or a no-responders answer. -/
private def request (client : Client transportError) (subject : String)
    (payload : ByteArray) (headers : Option Headers.HeaderBlock) :
    IO (Except (ExchangeError transportError) Nats.Msg) := do
  match ← client.host.request
      { subject := subject
        payload := payload
        timeoutMs := client.timeoutMs
        headers := headers } with
  | .error error => return .error (.transport error)
  | .ok (.error error) => return .error (.request error)
  | .ok (.ok message) => return .ok message

/-- The reply's payload as text, or a message naming what could not be read.

The JetStream API answers are JSON documents, so a reply that is not UTF-8 text
is a malformed response rather than an empty or failed result. -/
private def responseText (label : String) (message : Nats.Msg) : Except String String :=
  match String.fromUTF8? message.payload.toByteArray with
  | some text => pure text
  | none =>
    throw s!"{label} is not UTF-8 text: {message.payload.size} bytes"

/-! ## Bucket creation -/

/-- The minimal stream-create body a bucket requests.

The members are the bucket's modeled settings: its stream name, its subject
filter, limits retention, the requested storage, the per-subject history as
`max_msgs_per_subject`, the maximum age and `new` discard.  The rollup member
is the server's wire spelling `allow_rollup_hdrs`; `allow_rollup` is not a
stream-config member the server accepts.  Members the bucket does not decide
are omitted so the server applies its own defaults. -/
private def createBody (config : BucketConfig) : Json :=
  let stream := config.streamConfig
  Json.mkObj [
    ("name", Json.str stream.name),
    ("subjects", Lean.toJson stream.subjects),
    ("retention", Lean.toJson stream.retention),
    ("storage", Lean.toJson stream.storage),
    ("max_msgs_per_subject", Lean.toJson stream.max_msgs_per_subject),
    ("max_age", Lean.toJson stream.max_age),
    ("discard", Lean.toJson stream.discard),
    ("allow_rollup_hdrs", Lean.toJson stream.allow_rollup)
  ]

/-- Create a bucket and return the broker's stream-create result.

The exchange is one `$JS.API.STREAM.CREATE.KV_<bucket>` request whose body is
the bucket's minimal stream configuration.  A successful reply is the decoded
`StreamCreateResponse`; a server refusal is `CreateError.apiError`, and a
reply this layer cannot decode is `CreateError.malformed`.  A transport
failure and a request timeout/no-responders/closed outcome stay their own
`CreateError` cases. -/
def createBucket (client : Client transportError) (config : BucketConfig) :
    IO (Except (CreateError transportError) Api.Stream.StreamCreateResponse) := do
  match Api.Stream.StreamSubject.create? config.streamName with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← request client subject (createBody config).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toCreate error)
    | .ok message =>
      match responseText "the stream create response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Stream.CreateResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok response) => return .ok response

/-! ## Writes -/

/-- Classify a publish acknowledgement reply.

A `.ok` acknowledgement carries the stream sequence.  A present API error
decides the failure: exactly `code 400` with `err_code 10071` is the typed
sequence conflict and keeps the whole error; every other error stays
`MutationError.apiError`, including a `400` with another `err_code` and a
`10071` under another `code`. -/
private def classifyAck (message : Nats.Msg) :
    Except (MutationError transportError) Ack.PubAck :=
  match responseText "the publish acknowledgement" message with
  | .error text => .error (.malformed text)
  | .ok text =>
    match Ack.PubAckResult.ofJsonString? text with
    | .error message => .error (.malformed message)
    | .ok (.ok ack) => .ok ack
    | .ok (.error error) =>
      if error.code == 400 && error.err_code == some 10071 then
        .error (.conflict error)
      else
        .error (.apiError error)

/-- Publish one key subject with a reply and classify its acknowledgement. -/
private def publish (client : Client transportError) (subject : String)
    (payload : ByteArray) (headers : Option Headers.HeaderBlock) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match ← request client subject payload headers with
  | .error error => return .error (ExchangeError.toMutation error)
  | .ok message => return classifyAck message

/-- Publish a modeled mutation's subject, payload and header block. -/
private def publishMutation (client : Client transportError) (mutation : Mutation)
    (payload : ByteArray) : IO (Except (MutationError transportError) Ack.PubAck) := do
  match mutation.subject? with
  | .error message => return .error (.invalidRequest message)
  | .ok subject => publish client subject payload (some mutation.headers)

/-- Put bytes under a key unconditionally and return the publish
acknowledgement.

The exchange is one publish with a reply to the key's `$KV.<bucket>.<key>`
subject, with no expected-sequence header: the latest write wins.  The
acknowledgement's `seq` is the stored sequence the server reported.  A
malformed acknowledgement, a server error, a request failure and a transport
failure each keep their own `MutationError` case. -/
def put (client : Client transportError) (bucket key : String) (payload : ByteArray) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match Key.subject? bucket key with
  | .error message => return .error (.invalidRequest message)
  | .ok subject => publish client subject payload none

/-- Create a key only when its subject has no message.

The exchange is one publish to the key's subject carrying
`Nats-Expected-Last-Subject-Sequence: 0`, so the broker accepts it only for a
subject with no stored message.  A publish acknowledgement's `seq` is the
create's stored sequence.  An existing key is the server's exact
`(400, 10071)` refusal, returned as `MutationError.conflict`. -/
def createIfAbsent (client : Client transportError) (bucket key : String)
    (payload : ByteArray) : IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.create bucket key) payload

/-- Update a key only when its subject's last sequence is `revision`.

The exchange is one publish to the key's subject carrying the caller's
revision as `Nats-Expected-Last-Subject-Sequence`.  This layer reads no
current sequence and performs no retry: the revision the caller supplies is
the compare-and-swap operand.  A revision that is no longer the subject's last
sequence is the server's exact `(400, 10071)` refusal, returned as
`MutationError.conflict`; a matching revision returns the publish
acknowledgement with the new sequence. -/
def compareAndUpdate (client : Client transportError) (bucket key : String)
    (revision : Nat) (payload : ByteArray) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.update bucket key revision) payload

/-- Delete a key with a tombstone and return the publish acknowledgement.

The exchange is one publish to the key's subject carrying `KV-Operation: DEL`
and an empty payload.  The tombstone keeps the key's place in the subject and
its history; a later get returns the tombstone, which this client reports as
`GetError.missing` with `Missing.deleted`.  The acknowledgement is the
successful deletion's storage confirmation. -/
def delete (client : Client transportError) (bucket key : String) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.delete bucket key) ByteArray.empty

/-- Purge a key, removing its older revisions and keeping only the marker.

The exchange is one publish to the key's subject carrying
`KV-Operation: PURGE` and `Nats-Rollup: sub` with an empty payload.  The rollup
asks the stream to remove the subject's earlier revisions, so the marker is the
only message left under the key; a later get reports it as `GetError.missing`
with `Missing.deleted` rather than as a value, and history lists it as the
key's sole remaining revision with its `.purge` entry kind.  The
acknowledgement is the purge's storage confirmation. -/
def purge (client : Client transportError) (bucket key : String) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.purge bucket key) ByteArray.empty

/-! ## Reads -/

/-- The stream that stores a bucket's keys: `KV_<bucket>`.

This is the mapping `BucketConfig.streamName` defines, read here from a bucket
name alone because a get needs no other bucket setting. -/
private def streamName (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- Classify a successful get's stored message.

The stored header block is parsed structurally.  A parsed block carrying the
exact `KV-Operation: DEL` field is the delete tombstone, and one carrying the
exact `KV-Operation: PURGE` field is the purge marker; neither is a value, so
both are reported as `Missing.deleted` with the stored message.  A message
without headers, or with headers that carry neither field, is the value.  A
header block that does not parse is a malformed response, never a guessed
deletion. -/
private def classifyStored (message : Get.StoredMessage) :
    Except (GetError transportError) Get.StoredMessage :=
  match message.hdrs with
  | none => .ok message
  | some raw =>
    match Headers.parseHeaders (Wire.viewOfBytes raw) with
    | .error error =>
      .error (.malformed s!"the stored message header block is malformed: {repr error}")
    | .ok block =>
      if block.fields.any (fun field =>
            Wire.viewEqString field.1 operationHeader &&
            Wire.viewEqString field.2 (Operation.toWire Operation.delete)) ||
          block.fields.any (fun field =>
            Wire.viewEqString field.1 operationHeader &&
            Wire.viewEqString field.2 (Operation.toWire Operation.purge)) then
        .error (.missing (.deleted message))
      else
        .ok message

/-- Get the last stored message for a key.

The exchange is one `$JS.API.STREAM.MSG.GET.KV_<bucket>` request with
`last_by_subj` set to `$KV.<bucket>.<key>`.  A stored value is the decoded
`StoredMessage`, carrying its subject, sequence and payload bytes.  The
server's `(404, 10037)` no-message answer is `GetError.missing` with
`Missing.noMessage`; a stored `KV-Operation: DEL` tombstone and a stored
`KV-Operation: PURGE` marker are both `GetError.missing` with
`Missing.deleted`, never a value.
`.streamNotFound`, `.badRequest` and any other API error keep their own cases
with the whole `ApiError`.  Malformed headers/JSON, a request
timeout/no-responders/closed outcome and a transport failure are their own
cases and are never reported as missing. -/
def get (client : Client transportError) (bucket key : String) :
    IO (Except (GetError transportError) Get.StoredMessage) := do
  let prepared : Except String (Get.GetRequest × Json) := do
    let keySubject ← Key.subject? bucket key
    let getRequest ←
      Get.GetRequest.make? (streamName bucket) { last_by_subj := some keySubject }
    let body ← getRequest.body?
    pure (getRequest, body)
  match prepared with
  | .error message => return .error (.invalidRequest message)
  | .ok (getRequest, body) =>
    match ← request client getRequest.subject body.compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toGet error)
    | .ok message =>
      match responseText "the stream message get response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Get.GetResponse.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.noMessageFound error) => return .error (.missing (.noMessage error))
        | .ok (.streamNotFound error) => return .error (.streamNotFound error)
        | .ok (.badRequest error) => return .error (.badRequest error)
        | .ok (.apiError error) => return .error (.apiError error)
        | .ok (.success stored) => return classifyStored stored

/-! ## Consumer administration -/

/-- Create the named ephemeral pull consumer a history read or a watch runs
over.

`config` decides the start policy, filter and acknowledgement policy; this
helper performs one checked `$JS.API.CONSUMER.CREATE.{stream}.{consumer}`
exchange and decodes its typed result.  The subject constructor refuses a
stream or consumer name that is not a single subject token and a configuration
naming another consumer, and the response's consumer description is returned
so a caller reads the settings the server applied. -/
private def createConsumer (client : Client transportError) (stream consumer : String)
    (config : ConsumerConfig) :
    IO (Except (ConsumerError transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.CreateRequest.make? stream consumer stream config with
  | .error message => return .error (.invalidRequest message)
  | .ok createRequest =>
    match ← request client createRequest.subject
        (Api.Consumer.CreateRequest.body createRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer create response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.CreateResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok info) => return .ok info

/-- Read a consumer's typed description.

The exchange is one `$JS.API.CONSUMER.INFO.{stream}.{consumer}` request with an
empty body.  History reads `num_pending` from the answer as its finite bound;
a refusal, a malformed answer and a transport or request failure each keep
their own `ConsumerError` case. -/
private def consumerInfo (client : Client transportError) (stream consumer : String) :
    IO (Except (ConsumerError transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.InfoRequest.make? stream consumer with
  | .error message => return .error (.invalidRequest message)
  | .ok infoRequest =>
    match ← request client infoRequest.subject
        (Api.Consumer.InfoRequest.body infoRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer info response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.InfoResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok info) => return .ok info

/-- Delete a consumer and require the server to report it deleted.

The exchange is one `$JS.API.CONSUMER.DELETE.{stream}.{consumer}` request with
an empty body.  A success `type` carrying `success: true` is the deletion; a
`success: false` answer is `ConsumerError.notDeleted` and an `error` member is
the typed API error, so an undeleted consumer is never reported as stopped. -/
private def deleteConsumer (client : Client transportError) (stream consumer : String) :
    IO (Except (ConsumerError transportError) Unit) := do
  match Api.Consumer.DeleteRequest.make? stream consumer with
  | .error message => return .error (.invalidRequest message)
  | .ok deleteRequest =>
    match ← request client deleteRequest.subject
        (Api.Consumer.DeleteRequest.body deleteRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer delete response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.DeleteResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok response) =>
          if response.success then
            return .ok ()
          else
            return .error (.notDeleted
              "the server answered the consumer delete with success false")

/-! ## Bounded pulls -/

/-- Read one delivered pull message as a watch entry.

The stream sequence is the `$JS.ACK` reply subject's stream-sequence field, and
the reply's stream and consumer names must be the pull's own: a delivery
addressed to another consumer is a malformed answer to this request, not an
entry.  The operation is the delivery's parsed `KV-Operation` header; an
unrecognized or repeated operation is malformed rather than guessed.  A
delivery with no reply subject, a reply that is not an acknowledgement subject,
or a subject that is not UTF-8 text is malformed too.  No stored `time` is
manufactured: a pull delivery does not carry one. -/
private def parseDelivery (stream consumer : String) (message : Nats.Msg) :
    Except (NextError transportError) Watch.Entry := do
  let subject ←
    match String.fromUTF8? message.subject.toByteArray with
    | some text => pure text
    | none =>
      throw (.malformed "a delivered KV message carries a subject that is not UTF-8 text")
  let reply ←
    match message.reply with
    | none =>
      throw (.malformed "a delivered KV message carries no reply subject, \
        so its stream sequence is unknown")
    | some replyView =>
      match String.fromUTF8? replyView.toByteArray with
      | some text => pure text
      | none =>
        throw (.malformed "a delivered KV message carries an acknowledgement \
          subject that is not UTF-8 text")
  let address ←
    match Ack.AckAddress.parse reply with
    | .error text =>
      throw (.malformed s!"a delivered KV message carries a malformed \
        acknowledgement subject: {text}")
    | .ok address => pure address
  if address.stream != stream then
    throw (.malformed s!"a delivered KV message is addressed to stream \
      {repr address.stream}, expected {repr stream}")
  if address.consumer != consumer then
    throw (.malformed s!"a delivered KV message is addressed to consumer \
      {repr address.consumer}, expected {repr consumer}")
  let kind ←
    match Watch.Kind.ofHeaders? message.headers with
    | .error text => throw (.malformed text)
    | .ok kind => pure kind
  pure
    { streamSeq := address.streamSeq
      subject
      payload := message.payload.toByteArray
      headers := message.headers
      kind }

/-- Classify one bounded pull's batch as at most one entry, no entry, or a
typed failure.

A one-message request accepts at most one message: more than one is malformed,
and so is a delivery accompanied by a terminal status, because that status
cannot say what ended a wait that already delivered.  One message alone is the
delivery, parsed as one entry.  With no message, a 404 (no message available)
and a 408 (the request's wait expired) both mean no entry was delivered within
this bounded pull, so they are `none`; a 409 is the consumer's deletion, and
every other status — an idle heartbeat or one this model does not know — is
`unexpectedStatus` rather than a fabricated absence.  A batch with neither a
message nor a terminal status is malformed too: the host's deadline elapsed
with nothing to report, so no broker answer was read. -/
private def classifyBatch (stream consumer : String) (batch : Fetch.Batch) :
    Except (NextError transportError) (Option Watch.Entry) :=
  match batch.messages with
  | [] =>
    match batch.status with
    | none =>
      .error (.malformed
        "a bounded pull returned neither a delivery nor a terminal status")
    | some (.noMessages _) => .ok none
    | some (.requestTimeout _) => .ok none
    | some (.consumerDeleted _) => .error .consumerDeleted
    | some status => .error (.unexpectedStatus status)
  | [message] =>
    match batch.status with
    | none =>
      match parseDelivery stream consumer message with
      | .error error => .error error
      | .ok entry => .ok (some entry)
    | some _ =>
      .error (.malformed
        "a bounded pull returned a delivery and a terminal status: a status \
          cannot end a batch that already delivered")
  | messages =>
    .error (.malformed s!"a single-message pull returned {messages.length} \
      messages, at most one is accepted")

/-- Perform one bounded pull and classify its batch.

The pull is one `client.host.pullBatch` call carrying the stream, the consumer,
`fetchRequest` and the client's deadline, so the batch size, the wait and
`no_wait` are the caller's and the host owns the receive path.  A transport
failure keeps its own error.  A delivered message is parsed as one entry; 404
and 408 from the broker mean no entry was delivered within this bounded pull
and are `none`; 409 is `consumerDeleted`, and any other status or a batch shape
this one-message pull does not accept is its own typed failure, never a
fabricated absence. -/
private def pull (client : Client transportError) (stream consumer : String)
    (fetchRequest : Fetch.FetchRequest) :
    IO (Except (NextError transportError) (Option Watch.Entry)) := do
  match ← client.host.pullBatch stream consumer fetchRequest client.timeoutMs with
  | .error error => return .error (.transport error)
  | .ok batch => return classifyBatch stream consumer batch

/-! ## History -/

/-- The named ephemeral pull consumer a history read or a watch uses.

A history consumer starts at `deliver_policy: all`; a watch consumer starts at
`deliver_policy: by_start_sequence` with the caller's sequence.  Both are
ephemeral (`name` set, no `durable_name`), pull (no `deliver_subject`), replay
`.instant`, acknowledge none, and filter their single subject.
-/
private def consumerConfig (consumer filterSubject : String) (deliverPolicy : DeliverPolicy)
    (startSequence : Option Nat) : ConsumerConfig :=
  { name := some consumer
    durable_name := none
    ack_policy := .none
    deliver_policy := deliverPolicy
    opt_start_seq := startSequence
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some filterSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- Read `remaining` more entries into `entries`, in delivery order.

The consumer's `num_pending` from the info response is the bound: exactly that
many single-message no-wait pulls are made.  A pull that delivered no message
before the bound was reached ends the read as `incomplete`, so a snapshot is
never silently short. -/
private partial def readHistory (client : Client transportError) (stream consumer : String)
    (expected : Nat) :
    Nat → List Watch.Entry → IO (Except (HistoryError transportError) (List Watch.Entry))
  | 0, entries => pure (.ok entries.reverse)
  | remaining + 1, entries => do
    match ← pull client stream consumer { batch := 1, no_wait := true } with
    | .error error => pure (.error (.read error))
    | .ok none => pure (.error (.incomplete expected entries.length))
    | .ok (some entry) =>
      readHistory client stream consumer expected remaining (entry :: entries)

/-- Delete the history consumer after a failure and report what happened.

The delete is attempted after every successful creation, so a failed info read
or a failed pull does not leave the ephemeral consumer behind.  When the delete
itself fails, that failure is returned instead of `failure`: a consumer left at
the broker is the operation's remaining observable effect. -/
private def finishHistory (client : Client transportError) (stream consumer : String)
    (failure : HistoryError transportError) :
    IO (Except (HistoryError transportError) α) := do
  match ← deleteConsumer client stream consumer with
  | .error error => return .error (.cleanup error)
  | .ok () => return .error failure

/-- Read a key's retained revisions in stream sequence order.

The exchange sequence is one `CONSUMER.CREATE`, one `CONSUMER.INFO`, exactly
`num_pending` no-wait single-message pulls, and one `CONSUMER.DELETE`.  The
consumer is the caller's named ephemeral pull consumer with a key filter and
`deliver_policy: all`, so the info response's `num_pending` bounds the snapshot:
later appends are not included, and the read stops at that count.  The entries
are the key's revisions in broker delivery order, each typed as a put, delete
or purge by its stored header.

A client-supplied consumer name is required: the administration API addresses
named consumers and this client has no name generator or mutable identity
source, so the caller owns the name and must not reuse a live one.  A key that
cannot name a filter subject is `HistoryError.invalidRequest`, and a bucket
whose stream name cannot be a subject token is the create's
`ConsumerError.invalidRequest`; a pull that delivered fewer messages than the
bound or a malformed delivery is its own case; the consumer is deleted after
every successful creation, and a delete failure is `HistoryError.cleanup`. -/
def history (client : Client transportError) (bucket key consumer : String) :
    IO (Except (HistoryError transportError) (List Watch.Entry)) := do
  let stream := streamName bucket
  match Key.subject? bucket key with
  | .error message => return .error (.invalidRequest message)
  | .ok filterSubject =>
    match ← createConsumer client stream consumer
        (consumerConfig consumer filterSubject .all none) with
    | .error error => return .error (.create error)
    | .ok _ =>
      match ← consumerInfo client stream consumer with
      | .error error => finishHistory client stream consumer (.info error)
      | .ok info =>
        match ← readHistory client stream consumer info.num_pending
            info.num_pending [] with
        | .error error => finishHistory client stream consumer error
        | .ok entries =>
          match ← deleteConsumer client stream consumer with
          | .error error => return .error (.cleanup error)
          | .ok () => return .ok entries

/-! ## Watches -/

/-- Start watching a target from a caller-chosen stream sequence.

The exchange is one `CONSUMER.CREATE` for the caller's named ephemeral pull
consumer: a key target filters the key's `$KV.<bucket>.<key>` subject, a bucket
target filters `$KV.<bucket>.>`, and the consumer starts at `startSequence`
with `deliver_policy: by_start_sequence`, `.instant` replay and acknowledgements
off.  `startSequence` must be positive: zero is not a stream sequence, and the
server's by-start-sequence consumer starts at one.  The returned `Handle`
carries the stream, consumer, target and start sequence the subsequent
`watchNext` and `stopWatch` calls use. -/
def watch (client : Client transportError) (bucket consumer : String)
    (target : Watch.Target) (startSequence : Nat) :
    IO (Except (ConsumerError transportError) Watch.Handle) := do
  if startSequence == 0 then
    return .error (.invalidRequest
      "a watch needs a positive start sequence: 0 is not a stream sequence")
  let stream := streamName bucket
  match target.filter? bucket with
  | .error message => return .error (.invalidRequest message)
  | .ok filterSubject =>
    match ← createConsumer client stream consumer
        (consumerConfig consumer filterSubject .byStartSequence (some startSequence)) with
    | .error error => return .error error
    | .ok _ => return .ok { stream, consumer, target, startSequence }

/-- Pull at most one entry from a watch, bounded by the client's deadline.

The pull is one `CONSUMER.MSG.NEXT` batch request with `batch: 1`, no idle
heartbeat and `expires` half the client's `timeoutMs` converted from
milliseconds to nanoseconds, so the broker's wait expires before the host's
own deadline and its 408 answer is observable.  The host's bounded pull
performs the exchange and reports its batch.  A 404 or 408 is `none`; a
deleted consumer and any other status are typed failures.  A zero client
deadline cannot bound a pull, so it is invalid input. -/
def watchNext (client : Client transportError) (handle : Watch.Handle) :
    IO (Except (NextError transportError) (Option Watch.Entry)) := do
  if client.timeoutMs == 0 then
    return .error (.invalidRequest
      "a watch needs a positive host deadline: 0 cannot bound a pull")
  return (← pull client handle.stream handle.consumer
    { batch := 1, expires := some (client.timeoutMs * 500000), no_wait := false })

/-- Stop a watch by deleting its consumer.

The exchange is one `CONSUMER.DELETE.{stream}.{consumer}` request; the watch is
stopped only when the response says `success: true`.  A response saying it did
not delete is `ConsumerError.notDeleted`, and a refusal keeps the whole
`ApiError`, so a consumer that remains is never reported as stopped. -/
def stopWatch (client : Client transportError) (handle : Watch.Handle) :
    IO (Except (ConsumerError transportError) Unit) :=
  deleteConsumer client handle.stream handle.consumer

end Client
end Kv
end JetStream
end Nats
